package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datafocal/datafocal/internal/catalog"
	"github.com/datafocal/datafocal/internal/collector"
	"github.com/datafocal/datafocal/internal/httpingest"
	"github.com/datafocal/datafocal/internal/ingest"
	"github.com/datafocal/datafocal/internal/querier"
	"github.com/datafocal/datafocal/internal/query"
	"github.com/datafocal/datafocal/internal/query/tools"
	"github.com/datafocal/datafocal/internal/selector"
	"github.com/datafocal/datafocal/internal/storage"
	"github.com/datafocal/datafocal/internal/summary"
)

// TestHTTPIngestEndToEnd pushes OTLP logs/traces, generic NDJSON, Vercel and Cloudflare
// payloads through httpingest -> ingest.Sink -> collector -> storage/catalog and verifies
// the querier answers search_logs, get_trace, service_graph and aggregate over them.
func TestHTTPIngestEndToEnd(t *testing.T) {
	dir := t.TempDir()
	store := storage.NewFS(dir)
	cfg := collector.DefaultConfig()
	cfg.Tenant = tenant
	c, err := collector.New(cfg, collector.Dependencies{Store: store, CatalogWriter: catalog.New(store, tenant)})
	require.NoError(t, err)
	in, err := ingest.New(ingest.Config{Host: "collector-1", FlushInterval: time.Hour, PushOnly: true}, c)
	require.NoError(t, err)
	ctx, stopIngest := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- in.Run(ctx) }()

	srv, err := httpingest.New(httpingest.Config{VercelVerify: "v-ok"}, in.Sink(), nil)
	require.NoError(t, err)

	read := func(p string) []byte {
		b, err := os.ReadFile(p)
		require.NoError(t, err)
		return b
	}
	postIngest := func(path string, body []byte) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body)))
		require.Equalf(t, http.StatusOK, rec.Code, "POST %s: %s", path, rec.Body.String())
		return rec
	}

	postIngest("/v1/logs", read(filepath.Join("..", "httpingest", "testdata", "otlp_logs.json")))
	postIngest("/v1/logs", []byte(`{"ts":"2026-10-18T12:00:02Z","service":"api","level":"info","message":"ready"}`+"\n"))
	postIngest("/v1/traces", read(filepath.Join("testdata", "httpingest_trace.json")))
	vRec := postIngest("/v1/logs/vercel", read(filepath.Join("..", "httpingest", "testdata", "vercel.ndjson")))
	assert.Equal(t, "v-ok", vRec.Header().Get("x-vercel-verify"))
	postIngest("/v1/logs/cloudflare", read(filepath.Join("..", "httpingest", "testdata", "cloudflare.ndjson")))

	stopIngest()
	require.NoError(t, <-done)

	app := querier.Open(querier.Options{Catalog: catalog.New(store, tenant), Store: store, Summary: &summary.Config{}})
	require.NoError(t, app.Refresh(context.Background()))

	win := selector.TimeSpec{From: "2026-10-18T11:59:00Z", To: "2026-10-18T12:01:00Z"}

	t.Run("search_logs sees pushed logs with host and ingest tags", func(t *testing.T) {
		env := queryTool[tools.SearchResponse](t, app.Handler(), "search_logs", tools.SearchRequest{
			Selector: selector.Selector{Time: win, Where: []selector.Predicate{{Field: "ingest", Op: selector.OpEq, Value: "http"}}},
			Limit:    20,
		})
		hosts := map[string]string{}
		for _, l := range env.Data.Lines {
			hosts[l.Service] = l.Attributes["host"]
		}
		assert.Equal(t, "gw-node-1", hosts["gateway"])
		assert.Equal(t, "shop.vercel.app", hosts["storefront"])
		assert.Equal(t, "api.example.com", hosts["example.com"])
		assert.Equal(t, "ingest:collector-1", hosts["api"])
		assert.Equal(t, "ingest:collector-1", hosts["checkout"])
		assert.Equal(t, "ingest:collector-1", hosts["edge-auth"])
	})

	t.Run("get_trace reconstructs the pushed OTLP span waterfall", func(t *testing.T) {
		env := queryTool[tools.TraceResponse](t, app.Handler(), "get_trace", tools.TraceRequest{
			Field: "trace_id", Value: "tr-e2e-1", Time: win,
		})
		require.Len(t, env.Data.Spans, 3)
		assert.Equal(t, "GET /checkout", env.Data.Spans[0].Name)
		assert.Equal(t, "gateway", env.Data.Spans[0].Service)
		assert.Equal(t, int64(120), env.Data.Spans[0].DurMs)
		assert.Equal(t, -1, env.Data.Spans[0].Parent)
		assert.False(t, env.Data.Spans[0].Error)

		assert.Equal(t, "charge", env.Data.Spans[1].Name)
		assert.Equal(t, "payments", env.Data.Spans[1].Service)
		assert.Equal(t, int64(45), env.Data.Spans[1].DurMs)
		assert.Equal(t, 0, env.Data.Spans[1].Parent)
		assert.Equal(t, "read", env.Data.Spans[1].ParentMethod)
		assert.Equal(t, "reported", env.Data.Spans[1].DurationMethod)
		assert.True(t, env.Data.Spans[1].Error)

		assert.Equal(t, "reserve", env.Data.Spans[2].Name)
		assert.Equal(t, "inventory", env.Data.Spans[2].Service)
		assert.Equal(t, int64(30), env.Data.Spans[2].DurMs)
		assert.Equal(t, 0, env.Data.Spans[2].Parent)
		assert.False(t, env.Data.Spans[2].Error)
	})

	t.Run("service_graph derives edges from the pushed OTLP trace", func(t *testing.T) {
		env := queryTool[tools.ServiceGraphResponse](t, app.Handler(), "service_graph", tools.ServiceGraphRequest{
			Selector: selector.Selector{Time: win},
		})
		var edges []string
		for _, e := range env.Data.Edges {
			edges = append(edges, e.From+"->"+e.To)
		}
		assert.Contains(t, edges, "gateway->payments")
		assert.Contains(t, edges, "gateway->inventory")
	})

	t.Run("aggregate counts every pushed record per service", func(t *testing.T) {
		env := queryTool[tools.AggregateResponse](t, app.Handler(), "aggregate", tools.AggregateRequest{
			Selector: selector.Selector{Time: win}, Measure: "count", GroupBy: "service", Bins: "all",
		})
		counts := map[string]int{}
		for _, s := range env.Data.Series {
			for _, v := range s.Values {
				if v != nil {
					counts[s.Key] += int(*v)
				}
			}
		}
		assert.Equal(t, map[string]int{
			"api": 1, "checkout": 2, "edge-auth": 2, "example.com": 1,
			"gateway": 1, "inventory": 1, "payments": 1, "storefront": 1,
		}, counts)
	})
}

func queryTool[Resp any](t *testing.T, h http.Handler, tool string, req any) query.Envelope[Resp] {
	t.Helper()
	body, err := json.Marshal(req)
	require.NoError(t, err)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/"+tool, bytes.NewReader(body)))
	require.Equalf(t, http.StatusOK, rec.Code, "/v1/%s: %s", tool, rec.Body.String())
	var env query.Envelope[Resp]
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &env), rec.Body.String())
	return env
}
