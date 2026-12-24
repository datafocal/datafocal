// Package httpingest provides an opt-in HTTP and OTLP/HTTP push ingest server that
// routes incoming payloads through logformat formats declared in internal/producers
// into collector.Collector.
package httpingest

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"strings"
	"time"

	"golang.org/x/time/rate"

	"github.com/datafocal/datafocal/internal/collector"
	"github.com/datafocal/datafocal/internal/logformat"
	"github.com/datafocal/datafocal/internal/producers"
	"github.com/datafocal/datafocal/internal/segment"
)

const defaultMaxBodyBytes = 4 << 20

// Config configures the HTTP push ingest server; an empty Listen disables it.
type Config struct {
	Listen            string                          `json:"listen" envconfig:"LISTEN"`
	Wrap              func(http.Handler) http.Handler `json:"-" ignored:"true"`
	VercelVerify      string                          `json:"vercel_verify" envconfig:"VERCEL_VERIFY"`
	MaxBodyBytes      int64                           `json:"max_body_bytes" envconfig:"MAX_BODY_BYTES"`
	MaxRequestsPerSec float64                         `json:"max_requests_per_sec" envconfig:"MAX_REQUESTS_PER_SEC"`
	MaxBytesPerSec    int64                           `json:"max_bytes_per_sec" envconfig:"MAX_BYTES_PER_SEC"`
}

// Endpoint declares one HTTP push route under a producer file's "http" section,
// referencing format names from "formats".
type Endpoint struct {
	Path         string   `json:"path"`
	ObjectOnly   bool     `json:"object_only"`
	VerifyHeader string   `json:"verify_header"`
	Expand       []string `json:"expand"`
	Format       string   `json:"format"`
}

// Server serves HTTP and OTLP/HTTP ingest endpoints backed by a collector.
type Server interface {
	Handler() http.Handler
	Run(ctx context.Context) error
}

var endpoints = producers.Cached(loadEndpoints)

func loadEndpoints() ([]Endpoint, error) {
	raw, err := producers.Section[Endpoint]("http")
	if err != nil {
		return nil, err
	}
	byPath := make(map[string]Endpoint, len(raw))
	var order []string
	for _, ep := range raw {
		if !strings.HasPrefix(ep.Path, "/v1/") {
			return nil, fmt.Errorf("endpoint path %q must start with /v1/", ep.Path)
		}
		for _, name := range ep.formatNames() {
			if _, err := logformat.New(logformat.Config{Format: name}); err != nil {
				return nil, fmt.Errorf("endpoint %s: %w", ep.Path, err)
			}
		}
		if _, seen := byPath[ep.Path]; !seen {
			order = append(order, ep.Path)
		}
		byPath[ep.Path] = ep
	}
	out := make([]Endpoint, len(order))
	for i, p := range order {
		out[i] = byPath[p]
	}
	return out, nil
}

type server struct {
	cfg                 Config
	col                 collector.Collector
	logger              *slog.Logger
	reqLimit, byteLimit *rate.Limiter
	handler             http.Handler
}

// New validates cfg, loads declarative HTTP endpoints from internal/producers, and
// returns an HTTP push ingest Server writing to col.
func New(cfg Config, col collector.Collector, logger *slog.Logger) (Server, error) {
	if col == nil {
		return nil, errors.New("httpingest: collector is required")
	}
	if cfg.MaxBodyBytes < 0 || cfg.MaxRequestsPerSec < 0 || cfg.MaxBytesPerSec < 0 {
		return nil, errors.New("httpingest: limits must not be negative")
	}
	eps, err := endpoints()
	if err != nil {
		return nil, fmt.Errorf("httpingest: load endpoints: %w", err)
	}
	if cfg.MaxBodyBytes == 0 {
		cfg.MaxBodyBytes = defaultMaxBodyBytes
	}
	if logger == nil {
		logger = slog.Default()
	}
	s := &server{
		cfg: cfg, col: col, logger: logger,
		reqLimit:  newLimiter(cfg.MaxRequestsPerSec),
		byteLimit: newLimiter(float64(cfg.MaxBytesPerSec)),
	}
	s.handler = s.buildHandler(eps)
	return s, nil
}

func (s *server) Handler() http.Handler { return s.handler }

func (s *server) Run(ctx context.Context) error {
	if s.cfg.Listen == "" {
		return errors.New("httpingest: listen address is required")
	}
	ln, err := net.Listen("tcp", s.cfg.Listen)
	if err != nil {
		return fmt.Errorf("httpingest: listen %s: %w", s.cfg.Listen, err)
	}
	srv := &http.Server{
		Addr: s.cfg.Listen, Handler: s.handler,
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second,
		WriteTimeout: 30 * time.Second, IdleTimeout: 2 * time.Minute,
	}
	s.logger.Info("http ingest listening", "addr", ln.Addr().String())
	errCh := make(chan error, 1)
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("httpingest: serve: %w", err)
		}
	}()
	select {
	case <-ctx.Done():
		s.logger.Info("http ingest stopping", "addr", ln.Addr().String())
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return srv.Shutdown(shutdownCtx)
	case err := <-errCh:
		return err
	}
}

func (s *server) buildHandler(eps []Endpoint) http.Handler {
	v1 := http.NewServeMux()
	for _, ep := range eps {
		v1.HandleFunc("POST "+ep.Path, func(w http.ResponseWriter, r *http.Request) {
			if strings.EqualFold(ep.VerifyHeader, "x-vercel-verify") && s.cfg.VercelVerify != "" {
				w.Header().Set(ep.VerifyHeader, s.cfg.VercelVerify)
			}
			s.ingest(w, r, ep)
		})
	}
	var ingestHandler http.Handler = v1
	if s.cfg.Wrap != nil {
		ingestHandler = s.cfg.Wrap(v1)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, `{"status":"ok"}`) })
	mux.Handle("/v1/", ingestHandler)
	return mux
}

func writeJSON(w http.ResponseWriter, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, body)
}

func (s *server) ingest(w http.ResponseWriter, r *http.Request, ep Endpoint) {
	defer func() { _ = r.Body.Close() }()
	if s.reqLimit != nil && !s.reqLimit.Allow() {
		s.reject(w, ep.Path, http.StatusTooManyRequests, "request rate limit exceeded")
		return
	}
	body, status, reason := s.readBody(r)
	if status != 0 {
		s.reject(w, ep.Path, status, reason)
		return
	}
	if s.byteLimit != nil && !s.byteLimit.AllowN(time.Now(), len(body)) {
		s.reject(w, ep.Path, http.StatusTooManyRequests, "byte rate limit exceeded")
		return
	}
	if len(bytes.TrimSpace(body)) == 0 {
		writeJSON(w, `{}`)
		return
	}
	records, err := ep.parse(body)
	if err != nil {
		s.reject(w, ep.Path, http.StatusBadRequest, err.Error())
		return
	}
	for _, rec := range records {
		if _, err := s.col.Collect(r.Context(), rec); err != nil {
			s.logger.Error("http ingest collect failed", "endpoint", ep.Path, "error", err)
			http.Error(w, "ingest failed", http.StatusInternalServerError)
			return
		}
	}
	s.logger.Debug("http ingest accepted", "endpoint", ep.Path, "records", len(records), "bytes", len(body))
	writeJSON(w, `{}`)
}

func (s *server) reject(w http.ResponseWriter, endpoint string, status int, reason string) {
	s.logger.Warn("http ingest rejected", "endpoint", endpoint, "status", status, "reason", reason)
	http.Error(w, reason, status)
}

func (s *server) readBody(r *http.Request) (body []byte, status int, reason string) {
	var src io.Reader = r.Body
	if strings.EqualFold(strings.TrimSpace(r.Header.Get("Content-Encoding")), "gzip") {
		gz, err := gzip.NewReader(r.Body)
		if err != nil {
			return nil, http.StatusBadRequest, "invalid gzip body"
		}
		defer func() { _ = gz.Close() }()
		src = gz
	}
	data, err := io.ReadAll(io.LimitReader(src, s.cfg.MaxBodyBytes+1))
	if err != nil {
		return nil, http.StatusBadRequest, "read body failed"
	}
	if int64(len(data)) > s.cfg.MaxBodyBytes {
		return nil, http.StatusRequestEntityTooLarge, "body exceeds max size"
	}
	return data, 0, ""
}

func (ep Endpoint) parse(body []byte) ([]segment.Record, error) {
	items, err := decodeObjects(body, ep.ObjectOnly)
	if err != nil {
		return nil, err
	}
	var out []segment.Record
	for _, raw := range items {
		out = append(out, ep.parseItem(string(raw))...)
	}
	return out, nil
}

func (ep Endpoint) formatNames() []string {
	if ep.Format == "" {
		return ep.Expand
	}
	return append(append([]string(nil), ep.Expand...), ep.Format)
}

func (ep Endpoint) parseItem(line string) []segment.Record {
	var out []segment.Record
	for _, name := range ep.Expand {
		p, _ := logformat.New(logformat.Config{Format: name})
		out = append(out, p.ParseAll(line)...)
	}
	if len(out) > 0 || ep.Format == "" {
		return out
	}
	p, _ := logformat.New(logformat.Config{Format: ep.Format})
	return p.ParseAll(line)
}

func decodeObjects(body []byte, objectOnly bool) ([]json.RawMessage, error) {
	t := bytes.TrimSpace(body)
	if len(t) == 0 {
		return nil, nil
	}
	if objectOnly {
		if t[0] != '{' || !json.Valid(t) {
			return nil, errors.New("payload must be a json object")
		}
		return []json.RawMessage{t}, nil
	}
	if t[0] == '[' {
		var items []json.RawMessage
		if err := json.Unmarshal(t, &items); err != nil {
			return nil, err
		}
		return requireObjects(items)
	}
	var items []json.RawMessage
	dec := json.NewDecoder(bytes.NewReader(t))
	for {
		var raw json.RawMessage
		if err := dec.Decode(&raw); errors.Is(err, io.EOF) {
			return requireObjects(items)
		} else if err != nil {
			return nil, err
		}
		items = append(items, raw)
	}
}

func requireObjects(items []json.RawMessage) ([]json.RawMessage, error) {
	for _, item := range items {
		if s := bytes.TrimSpace(item); len(s) == 0 || s[0] != '{' {
			return nil, errors.New("payload must be json object(s)")
		}
	}
	return items, nil
}

func newLimiter(perSec float64) *rate.Limiter {
	if perSec <= 0 {
		return nil
	}
	burst := math.Ceil(perSec)
	if burst >= math.MaxInt {
		return rate.NewLimiter(rate.Limit(perSec), math.MaxInt)
	}
	return rate.NewLimiter(rate.Limit(perSec), max(int(burst), 1))
}
