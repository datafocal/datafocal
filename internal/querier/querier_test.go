package querier

import (
	"context"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/datafocal/datafocal/internal/alert"
	"github.com/datafocal/datafocal/internal/api"
	"github.com/datafocal/datafocal/internal/catalog"
	"github.com/datafocal/datafocal/internal/query"
	"github.com/datafocal/datafocal/internal/query/tools"
	"github.com/datafocal/datafocal/internal/segment"
	"github.com/datafocal/datafocal/internal/selector"
	"github.com/datafocal/datafocal/internal/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestQueryPastRetentionReadsNoSegment pins that a search over a window wholly past
// retention answers empty without a GET, though a lifecycle rule deleted its segments.
func TestQueryPastRetentionReadsNoSegment(t *testing.T) {
	ctx := t.Context()
	const retention = 7 * 24 * time.Hour
	hour := time.Now().Add(-30 * 24 * time.Hour).Truncate(time.Hour)
	cat := catalog.NewWithRetention(storage.NewFS(t.TempDir()), "acme", retention)
	require.NoError(t, cat.Append(ctx, segment.Descriptor{
		ID:        "expired",
		TimeRange: segment.TimeRange{Min: hour, Max: hour.Add(time.Hour)},
		Object:    segment.ObjectLocation{Provider: "fs", Key: "acme/hour/expired.seg"},
	}))
	gets := 0
	deleted := func() error { gets++; return fs.ErrNotExist }
	store := storage.Fake{
		GetRangeFn:  func(string, int64, int64) ([]byte, error) { return nil, deleted() },
		GetSuffixFn: func(string, int64) ([]byte, error) { return nil, deleted() },
	}

	env, err := Open(Options{Catalog: cat, Store: store}).Tools().SearchLogs(ctx, tools.SearchRequest{
		Selector: selector.Selector{Time: selector.TimeSpec{From: hour.Format(time.RFC3339), To: hour.Add(time.Hour).Format(time.RFC3339)}},
	})
	require.NoError(t, err)
	assert.Empty(t, env.Data.Lines)
	assert.Zero(t, gets, "GETs of segments past retention")
}

// An extension's tool is served at its route beside the built-in ones, answering from the
// built-in tools it was given, and a mount at its pattern; the rest of the API is unchanged.
func TestOpenServesExtensionsAndMounts(t *testing.T) {
	type echoReq struct {
		Say string `json:"say"`
	}
	var given tools.Tools
	extend := func(t tools.Tools) []api.ToolDef {
		given = t
		return []api.ToolDef{api.Tool("echo", "Echo what it is told.",
			func(_ context.Context, r echoReq) (query.Envelope[echoReq], error) {
				return query.Envelope[echoReq]{Data: r}, nil
			})}
	}
	files := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, "file "+r.URL.Path) })
	app := Open(Options{
		Catalog:    catalog.NewWithRetention(storage.NewFS(t.TempDir()), "acme", time.Hour),
		Store:      storage.NewFS(t.TempDir()),
		Extensions: []func(tools.Tools) []api.ToolDef{extend},
		Mounts:     []Mount{{Pattern: "GET /v1/files/", Handler: files}},
	})
	srv := httptest.NewServer(app.Handler())
	defer srv.Close()
	assert.Equal(t, app.Tools(), given)

	for _, tc := range []struct {
		method, path, body string
		status             int
		contains           string
	}{
		{"POST", "/v1/echo", `{"say":"hi"}`, http.StatusOK, `"say":"hi"`},
		{"GET", "/v1/files/a/b.png", "", http.StatusOK, "file /v1/files/a/b.png"},
		{"GET", "/healthz", "", http.StatusOK, ""},
	} {
		req, err := http.NewRequestWithContext(t.Context(), tc.method, srv.URL+tc.path, strings.NewReader(tc.body))
		require.NoError(t, err)
		res, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		body, err := io.ReadAll(res.Body)
		require.NoError(t, err)
		_ = res.Body.Close()
		assert.Equal(t, tc.status, res.StatusCode, tc.path)
		assert.Contains(t, string(body), tc.contains, tc.path)
	}
}

// TestOpenSavesDefinitionsToStore pins that a querier configured with DefinitionsPrefix
// reports writable and persists imported views and SLOs to the object store, so a fresh
// querier over the same store loads them without any local volume.
func TestOpenSavesDefinitionsToStore(t *testing.T) {
	ctx := t.Context()
	store := storage.NewFS(t.TempDir())
	cat := catalog.New(store, "acme")
	opts := Options{Catalog: cat, Store: store, DefinitionsPrefix: "acme/definitions/"}

	app := Open(opts)
	views, err := app.Tools().ListViews(ctx, tools.ListViewsRequest{})
	require.NoError(t, err)
	assert.True(t, views.Data.Writable)
	assert.Empty(t, views.Data.Views)

	const bundle = `apiVersion: openslo/v1
kind: SLO
metadata:
  name: api-avail
spec:
  service: api
  timeWindow:
  - duration: 1d
    isRolling: true
  objectives:
  - target: 0.99
  indicator:
    spec:
      ratioMetric:
        total:
          metricSource: {type: DataFocal, spec: {query: '{service="api"}'}}
        good:
          metricSource: {type: DataFocal, spec: {query: '{service="api"} | status < 500'}}
---
apiVersion: datafocal/v1
kind: View
metadata:
  name: api-overview
spec:
  title: API Overview
  panels:
  - kind: slo
    slo: api-avail
    grid: {x: 0, y: 0, w: 6, h: 4}
`
	dryRun := false
	imported, err := app.Tools().ImportDefinitions(ctx, tools.ImportDefinitionsRequest{Content: bundle, DryRun: &dryRun})
	require.NoError(t, err)
	assert.True(t, imported.Data.Saved)

	keys, err := store.List(ctx, "acme/definitions/", "")
	require.NoError(t, err)
	assert.Equal(t, []string{"acme/definitions/slo/api-avail.yaml", "acme/definitions/view/api-overview.yaml"}, keys)

	// A second querier replica with no local directory loads the saved view and SLO from store.
	restarted := Open(opts)
	views, err = restarted.Tools().ListViews(ctx, tools.ListViewsRequest{})
	require.NoError(t, err)
	require.Len(t, views.Data.Views, 1)
	assert.Equal(t, "api-overview", views.Data.Views[0].Name)
	slos, err := restarted.Tools().ListSLOs(ctx, tools.ListSLOsRequest{})
	require.NoError(t, err)
	require.Len(t, slos.Data.SLOs, 1)
	assert.Equal(t, "api-avail", slos.Data.SLOs[0].Name)
}

// TestOpenAlertsDeliverAndSurfaceFailures pins end-to-end alerting through querier.Open:
// importing an AlertNotificationTarget and AlertRule, evaluating via Refresh, delivering to
// a webhook, and surfacing missing-secret and HTTP failures on list_alerts and list_slos.
func TestOpenAlertsDeliverAndSurfaceFailures(t *testing.T) {
	ctx := t.Context()
	store := storage.NewFS(t.TempDir())
	cat := catalog.New(store, "acme")
	hookSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, "downstream down")
	}))
	defer hookSrv.Close()

	now := time.Date(2027, 1, 2, 15, 0, 0, 0, time.UTC)
	opts := Options{
		Catalog: cat, Store: store, DefinitionsPrefix: "acme/definitions/",
		Alerts: alert.Config{Tenant: "acme", Now: func() time.Time { return now }, SendRetries: 0},
	}
	app := Open(opts)

	bundle := `apiVersion: openslo/v1
kind: AlertNotificationTarget
metadata: {name: ops-hook}
spec:
  target: webhook
  url: ` + hookSrv.URL + `
---
apiVersion: openslo/v1
kind: AlertNotificationTarget
metadata: {name: ops-slack}
spec:
  target: slack
  secretRef: missing-slack
---
apiVersion: datafocal/v1
kind: AlertRule
metadata: {name: silent-service}
spec:
  query: 'sum(count_over_time({service="checkout"} [5m]))'
  window: 5m
  op: eq
  threshold: 0
  noDataState: firing
  severity: page
  targets: [ops-hook, ops-slack]
`
	dryRun := false
	_, err := app.Tools().ImportDefinitions(ctx, tools.ImportDefinitionsRequest{Content: bundle, DryRun: &dryRun})
	require.NoError(t, err)
	require.NoError(t, app.Refresh(ctx))

	// Replica 2 sees both the HTTP 500 failure and the missing secret via list_alerts and list_slos.
	replica := Open(opts)
	alertsResp, err := replica.Tools().ListAlerts(ctx, tools.ListAlertsRequest{})
	require.NoError(t, err)
	assert.Equal(t, 2, alertsResp.Data.DeliveryErrors)
	require.Len(t, alertsResp.Data.Targets, 2)
	assert.Equal(t, alert.TargetFailing, alertsResp.Data.Targets[0].Status)
	assert.Contains(t, alertsResp.Data.Targets[0].LastError, "HTTP 500")
	assert.Equal(t, alert.TargetMisconfigured, alertsResp.Data.Targets[1].Status)
	assert.True(t, alertsResp.Data.Targets[1].MissingSecret)
	require.Len(t, alertsResp.Data.Alerts, 1)
	assert.Equal(t, alert.StateFiring, alertsResp.Data.Alerts[0].State)

	slosResp, err := replica.Tools().ListSLOs(ctx, tools.ListSLOsRequest{})
	require.NoError(t, err)
	assert.Equal(t, 2, slosResp.Data.DeliveryErrors)
	assert.Equal(t, int64(1), app.AlertMetrics().Deliveries)
	assert.Equal(t, int64(1), app.AlertMetrics().DeliveryErrors)
}
