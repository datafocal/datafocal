package httpingest

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datafocal/datafocal/internal/collector"
	"github.com/datafocal/datafocal/internal/producers"
	"github.com/datafocal/datafocal/internal/segment"
	"github.com/datafocal/datafocal/internal/value"
)

func strCol(name, s string) segment.Column {
	return segment.Column{Name: name, Type: value.TypeString, Value: value.Value{String: s}}
}

func intCol(name string, n int64) segment.Column {
	return segment.Column{Name: name, Type: value.TypeInt, Value: value.Value{Int: n}}
}

func floatCol(name string, f float64) segment.Column {
	return segment.Column{Name: name, Type: value.TypeFloat, Value: value.Value{Float: f}}
}

func boolCol(name string, b bool) segment.Column {
	return segment.Column{Name: name, Type: value.TypeBool, Value: value.Value{Bool: b}}
}

func gzipBytes(t *testing.T, raw []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	_, err := gw.Write(raw)
	require.NoError(t, err)
	require.NoError(t, gw.Close())
	return buf.Bytes()
}

func readFixture(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", name))
	require.NoError(t, err)
	return b
}

func TestIngestEndpoints(t *testing.T) {
	t0 := time.Date(2026, 10, 18, 12, 0, 0, 0, time.UTC)

	tests := []struct {
		name     string
		path     string
		fixture  string
		body     string
		gzip     bool
		cfg      Config
		wantCode int
		wantHdr  map[string]string
		want     []segment.Record
	}{
		{
			name: "otlp logs json", path: "/v1/logs", fixture: "otlp_logs.json", wantCode: http.StatusOK,
			want: []segment.Record{
				{Timestamp: t0, Columns: []segment.Column{
					floatCol("amount", 19.5), strCol("env", "prod"), strCol("level", "error"),
					strCol("message", "card declined"), intCol("retries", 3), boolCol("retryable", false),
					strCol("service", "checkout"), strCol("span_id", "s1"), strCol("trace_id", "t1"),
				}},
				{Timestamp: t0.Add(time.Second), Columns: []segment.Column{
					strCol("env", "prod"), strCol("level", "warn"), strCol("message", "slow db"), strCol("service", "checkout"),
				}},
			},
		},
		{
			name: "generic ndjson logs", path: "/v1/logs", wantCode: http.StatusOK,
			body: "{\"ts\":\"2026-10-18T12:00:00Z\",\"service\":\"api\",\"level\":\"INFO\",\"msg\":\"started\",\"port\":8080}\n" +
				"{\"timestamp\":\"2026-10-18T12:00:01Z\",\"service\":\"api\",\"severity\":\"ERR\",\"message\":\"boom\"}\n",
			want: []segment.Record{
				{Timestamp: t0, Columns: []segment.Column{strCol("level", "info"), strCol("message", "started"), intCol("port", 8080), strCol("service", "api")}},
				{Timestamp: t0.Add(time.Second), Columns: []segment.Column{strCol("level", "error"), strCol("message", "boom"), strCol("service", "api")}},
			},
		},
		{
			name: "generic json array gzipped", path: "/v1/logs", gzip: true, wantCode: http.StatusOK,
			body: `[{"ts":"2026-10-18T12:00:00Z","service":"web","level":"warn","message":"cache miss"}]`,
			want: []segment.Record{{Timestamp: t0, Columns: []segment.Column{strCol("level", "warn"), strCol("message", "cache miss"), strCol("service", "web")}}},
		},
		{
			name: "otlp traces json", path: "/v1/traces", fixture: "otlp_traces.json", wantCode: http.StatusOK,
			want: []segment.Record{
				{Timestamp: t0.Add(50 * time.Millisecond), Columns: []segment.Column{
					floatCol("duration_ms", 50), intCol("http.status_code", 200), strCol("level", "info"),
					strCol("name", "GET /pay"), strCol("service", "gateway"), strCol("span_id", "sp-1"),
					strCol("status", "ok"), strCol("trace_id", "tr-1"),
				}},
				{Timestamp: t0.Add(35500 * time.Microsecond), Columns: []segment.Column{
					floatCol("duration_ms", 25.5), strCol("level", "error"), strCol("message", "deadlock"),
					strCol("name", "db.query"), strCol("parent_span_id", "sp-1"), strCol("service", "gateway"),
					strCol("span_id", "sp-2"), strCol("status", "error"), strCol("trace_id", "tr-1"),
				}},
			},
		},
		{
			name: "vercel log drain with verify header", path: "/v1/logs/vercel", fixture: "vercel.ndjson",
			cfg: Config{VercelVerify: "verify-token-123"}, wantCode: http.StatusOK,
			wantHdr: map[string]string{"x-vercel-verify": "verify-token-123"},
			want: []segment.Record{{Timestamp: t0, Columns: []segment.Column{
				strCol("host", "shop.vercel.app"), strCol("level", "error"), strCol("message", "upstream timeout"),
				strCol("request_id", "req-9"), strCol("service", "storefront"), intCol("statusCode", 502),
			}}},
		},
		{
			name: "vercel verify probe empty body", path: "/v1/logs/vercel",
			cfg: Config{VercelVerify: "verify-only"}, wantCode: http.StatusOK,
			wantHdr: map[string]string{"x-vercel-verify": "verify-only"},
		},
		{
			name: "cloudflare workers tail and http logpush", path: "/v1/logs/cloudflare", fixture: "cloudflare.ndjson", wantCode: http.StatusOK,
			want: []segment.Record{
				{Timestamp: t0.Add(100 * time.Millisecond), Columns: []segment.Column{
					strCol("http.method", "POST"), intCol("http.status_code", 500), strCol("http.url", "https://api.example.com/login"),
					strCol("level", "info"), strCol("message", "checking token"), strCol("outcome", "exception"), strCol("service", "edge-auth"),
				}},
				{Timestamp: t0.Add(200 * time.Millisecond), Columns: []segment.Column{
					strCol("exception.name", "TypeError"), strCol("http.method", "POST"), intCol("http.status_code", 500),
					strCol("http.url", "https://api.example.com/login"), strCol("level", "error"),
					strCol("message", "TypeError: bad token"), strCol("outcome", "exception"), strCol("service", "edge-auth"),
				}},
				{Timestamp: t0.Add(15 * time.Millisecond), Columns: []segment.Column{
					strCol("ClientRequestMethod", "GET"), strCol("ClientRequestURI", "/items"),
					intCol("EdgeResponseStatus", 404), floatCol("duration_ms", 15),
					strCol("host", "api.example.com"), strCol("level", "warn"),
					strCol("message", "GET /items"), strCol("request_id", "ray-7"), strCol("service", "example.com"),
				}},
			},
		},
		{name: "invalid json returns 400", path: "/v1/logs", body: `{not json`, wantCode: http.StatusBadRequest},
		{name: "invalid traces payload returns 400", path: "/v1/traces", body: `[]`, wantCode: http.StatusBadRequest},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var got []segment.Record
			col := collector.Fake{CollectFn: func(r segment.Record) (collector.CollectResult, error) {
				slices.SortFunc(r.Columns, func(a, b segment.Column) int { return strings.Compare(a.Name, b.Name) })
				got = append(got, r)
				return collector.CollectResult{}, nil
			}}
			srv, err := New(tc.cfg, col, nil)
			require.NoError(t, err)
			payload := []byte(tc.body)
			if tc.fixture != "" {
				payload = readFixture(t, tc.fixture)
			}
			if tc.gzip {
				payload = gzipBytes(t, payload)
			}
			req := httptest.NewRequest(http.MethodPost, tc.path, bytes.NewReader(payload))
			if tc.gzip {
				req.Header.Set("Content-Encoding", "gzip")
			}
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)
			assert.Equal(t, tc.wantCode, rec.Code, rec.Body.String())
			for k, v := range tc.wantHdr {
				assert.Equal(t, v, rec.Header().Get(k))
			}
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestWrapAndHealthz(t *testing.T) {
	wrap := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "Bearer secret" {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
	srv, err := New(Config{Wrap: wrap}, collector.Fake{}, nil)
	require.NoError(t, err)

	h := httptest.NewRecorder()
	srv.Handler().ServeHTTP(h, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	assert.Equal(t, http.StatusOK, h.Code)

	for _, path := range []string{"/v1/logs", "/v1/traces", "/v1/logs/vercel", "/v1/logs/cloudflare"} {
		unauth := httptest.NewRecorder()
		srv.Handler().ServeHTTP(unauth, httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{}`)))
		assert.Equal(t, http.StatusUnauthorized, unauth.Code, path)

		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{}`))
		req.Header.Set("Authorization", "Bearer secret")
		authed := httptest.NewRecorder()
		srv.Handler().ServeHTTP(authed, req)
		assert.Equal(t, http.StatusOK, authed.Code, path)
	}
}

func TestLimitsAndRun(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))

	srv, err := New(Config{MaxBodyBytes: 64}, collector.Fake{}, logger)
	require.NoError(t, err)
	big := []byte(`{"message":"` + strings.Repeat("x", 100) + `"}`)
	for _, gz := range []bool{false, true} {
		body := big
		if gz {
			body = gzipBytes(t, big)
		}
		req := httptest.NewRequest(http.MethodPost, "/v1/logs", bytes.NewReader(body))
		if gz {
			req.Header.Set("Content-Encoding", "gzip")
		}
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		assert.Equal(t, http.StatusRequestEntityTooLarge, rec.Code)
	}
	var entry map[string]any
	require.NoError(t, json.Unmarshal(bytes.Split(bytes.TrimSpace(logs.Bytes()), []byte("\n"))[0], &entry))
	assert.Equal(t, "http ingest rejected", entry["msg"])
	assert.Equal(t, "/v1/logs", entry["endpoint"])
	assert.Equal(t, float64(http.StatusRequestEntityTooLarge), entry["status"])

	reqSrv, err := New(Config{MaxRequestsPerSec: 1}, collector.Fake{}, nil)
	require.NoError(t, err)
	r1, r2 := httptest.NewRecorder(), httptest.NewRecorder()
	reqSrv.Handler().ServeHTTP(r1, httptest.NewRequest(http.MethodPost, "/v1/logs", strings.NewReader(`{}`)))
	reqSrv.Handler().ServeHTTP(r2, httptest.NewRequest(http.MethodPost, "/v1/logs", strings.NewReader(`{}`)))
	assert.Equal(t, http.StatusOK, r1.Code)
	assert.Equal(t, http.StatusTooManyRequests, r2.Code)

	byteSrv, err := New(Config{MaxBytesPerSec: 50}, collector.Fake{}, nil)
	require.NoError(t, err)
	payload := `{"service":"a","message":"0123456789"}`
	b1, b2 := httptest.NewRecorder(), httptest.NewRecorder()
	byteSrv.Handler().ServeHTTP(b1, httptest.NewRequest(http.MethodPost, "/v1/logs", strings.NewReader(payload)))
	byteSrv.Handler().ServeHTTP(b2, httptest.NewRequest(http.MethodPost, "/v1/logs", strings.NewReader(payload)))
	assert.Equal(t, http.StatusOK, b1.Code)
	assert.Equal(t, http.StatusTooManyRequests, b2.Code)

	errCol := collector.Fake{CollectFn: func(segment.Record) (collector.CollectResult, error) {
		return collector.CollectResult{}, errors.New("boom")
	}}
	errSrv, err := New(Config{}, errCol, nil)
	require.NoError(t, err)
	eRec := httptest.NewRecorder()
	errSrv.Handler().ServeHTTP(eRec, httptest.NewRequest(http.MethodPost, "/v1/logs", strings.NewReader(`{"msg":"hi"}`)))
	assert.Equal(t, http.StatusInternalServerError, eRec.Code)

	_, err = New(Config{}, nil, nil)
	require.Error(t, err)
	_, err = New(Config{MaxBodyBytes: -1}, collector.Fake{}, nil)
	require.Error(t, err)

	runSrv, err := New(Config{Listen: "127.0.0.1:0"}, collector.Fake{}, nil)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.NoError(t, runSrv.Run(ctx))
}

func TestCustomProducerEndpoint(t *testing.T) {
	producers.Add(fstest.MapFS{"railway.json": {Data: []byte(`{"formats":[{"name":"railway","syntax":"json","explicit":true,"fields":{"time":["timestamp"],"service":["tags.serviceName"],"level":["severity"],"message":["message"]},"set":{"service":"railway"}}],"http":[{"path":"/v1/logs/railway","format":"railway"}]}`)}})
	var got []segment.Record
	col := collector.Fake{CollectFn: func(r segment.Record) (collector.CollectResult, error) {
		slices.SortFunc(r.Columns, func(a, b segment.Column) int { return strings.Compare(a.Name, b.Name) })
		got = append(got, r)
		return collector.CollectResult{}, nil
	}}
	srv, err := New(Config{}, col, nil)
	require.NoError(t, err)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/logs/railway", strings.NewReader(`{"timestamp":"2026-10-18T12:00:00Z","severity":"WARN","message":"restarting","tags":{"serviceName":"worker"}}`)))
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	assert.Equal(t, []segment.Record{{Timestamp: time.Date(2026, 10, 18, 12, 0, 0, 0, time.UTC),
		Columns: []segment.Column{strCol("level", "warn"), strCol("message", "restarting"), strCol("service", "worker")}}}, got)
}
