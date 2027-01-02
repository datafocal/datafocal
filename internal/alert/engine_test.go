package alert

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datafocal/datafocal/internal/catalog"
	"github.com/datafocal/datafocal/internal/definitions"
	"github.com/datafocal/datafocal/internal/selector"
	"github.com/datafocal/datafocal/internal/slo"
	"github.com/datafocal/datafocal/internal/storage"
)

type fakeSLOStore struct {
	defs     []definitions.SLO
	targets  []definitions.NotificationTarget
	rules    []definitions.AlertRule
	statuses []slo.Status
}

func (f *fakeSLOStore) Refresh(context.Context) error { return nil }
func (f *fakeSLOStore) Watch(context.Context) error   { return nil }
func (f *fakeSLOStore) List(context.Context, catalog.Version) ([]slo.Status, string, error) {
	return f.statuses, "v1", nil
}
func (f *fakeSLOStore) Detail(context.Context, catalog.Version, string, string, selector.Window) (slo.Detail, error) {
	return slo.Detail{}, nil
}
func (f *fakeSLOStore) Import(context.Context, catalog.Version, []byte, bool) ([]slo.Imported, error) {
	return nil, nil
}
func (f *fakeSLOStore) Export([]string, string) ([]byte, error) { return nil, nil }
func (f *fakeSLOStore) Views() []definitions.View               { return nil }
func (f *fakeSLOStore) View(string) (definitions.Document, error) {
	return definitions.Document{}, nil
}
func (f *fakeSLOStore) Definitions() []definitions.SLO            { return f.defs }
func (f *fakeSLOStore) Targets() []definitions.NotificationTarget { return f.targets }
func (f *fakeSLOStore) AlertRules() []definitions.AlertRule       { return f.rules }
func (f *fakeSLOStore) Writable() bool                            { return true }
func (f *fakeSLOStore) Version() string                           { return "v1" }

type capturedReq struct {
	path    string
	headers http.Header
	body    []byte
}

func newCaptureServer(t *testing.T, status *atomic.Int32) (*httptest.Server, *[]capturedReq, *sync.Mutex) {
	t.Helper()
	var mu sync.Mutex
	var reqs []capturedReq
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		reqs = append(reqs, capturedReq{path: r.URL.Path, headers: r.Header.Clone(), body: body})
		mu.Unlock()
		code := int(status.Load())
		if code == 0 {
			code = http.StatusOK
		}
		w.WriteHeader(code)
		if code >= 400 {
			_, _ = w.Write([]byte("upstream error"))
		}
	}))
	t.Cleanup(srv.Close)
	return srv, &reqs, &mu
}

func ptr[T any](v T) *T { return &v }

func TestDeliverAllFourIntegrationsAndResolve(t *testing.T) {
	var code atomic.Int32
	code.Store(http.StatusOK)
	srv, reqs, mu := newCaptureServer(t, &code)

	secretsDir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(secretsDir, "pd-key"), []byte("pd-secret-routing\n"), 0o600))
	t.Setenv("DATAFOCAL_ALERT_SECRET_SLACK_HOOK", srv.URL+"/slack")
	t.Setenv("DATAFOCAL_ALERT_SECRET_HOOK_HMAC", "signing-secret")

	now := time.Date(2027, 1, 2, 10, 0, 0, 0, time.UTC)
	since := now.Add(-5 * time.Minute)
	sloStore := &fakeSLOStore{
		targets: []definitions.NotificationTarget{
			{Name: "am", Kind: definitions.TargetAlertmanager, URL: srv.URL + "/am", SecretRef: "am-tok"},
			{Name: "hook", Kind: definitions.TargetWebhook, URL: srv.URL + "/hook", SecretRef: "hook-tok", SigningSecretRef: "hook-hmac", Headers: map[string]string{"X-Env": "prod"}},
			{Name: "pd", Kind: definitions.TargetPagerDuty, URL: srv.URL + "/pd", SecretRef: "pd-key"},
			{Name: "slack", Kind: definitions.TargetSlack, SecretRef: "slack-hook"},
		},
		defs: []definitions.SLO{{
			Name: "gateway", Service: "gateway", GroupBy: "endpoint", AlertScope: definitions.AlertScopeOverall,
			Policies: []definitions.Policy{{
				Name: "burn", AlertWhenResolved: true, Targets: []string{"am", "hook", "pd", "slack"},
				Conditions: []definitions.Condition{{Name: "fast", Severity: "page", Op: "gte", Threshold: 14.4}},
			}},
		}},
		statuses: []slo.Status{{
			Name: "gateway", Service: "gateway", State: slo.StateFiring, Since: &since,
			Conditions: []slo.ConditionStatus{{Policy: "burn", Name: "fast", Severity: "page", State: slo.StateFiring, Since: &since, Threshold: 14.4, BurnRate: ptr(18.5)}},
			Groups: []slo.Status{
				{Name: "gateway", Group: "/checkout", State: slo.StateFiring, BurnRate1h: ptr(22.0)},
				{Name: "gateway", Group: "/health", State: slo.StateOK, BurnRate1h: ptr(0.1)},
				{Name: "gateway", Group: "untracked", State: slo.StateFiring, BurnRate1h: ptr(50.0)},
			},
		}},
	}

	curTime := now
	eng := New(Deps{
		Store:   storage.NewFS(t.TempDir()),
		Catalog: catalog.Fake{VersionFn: func() (catalog.Version, error) { return "v1", nil }},
		SLOs:    sloStore,
	}, Config{
		Tenant: "acme", ExternalURL: "https://df.example.com", SecretsDir: secretsDir,
		Secrets: map[string]string{"am-tok": "am-secret", "hook-tok": "hook-secret"},
		Now:     func() time.Time { return curTime }, SendRetries: 0,
	})

	require.NoError(t, eng.Evaluate(t.Context()))

	mu.Lock()
	require.Len(t, *reqs, 4)
	byPath := map[string]capturedReq{}
	for _, r := range *reqs {
		byPath[r.path] = r
	}
	mu.Unlock()

	// Alertmanager v2 payload with Bearer auth.
	amReq := byPath["/am/api/v2/alerts"]
	assert.Equal(t, "Bearer am-secret", amReq.headers.Get("Authorization"))
	var amBody []map[string]any
	require.NoError(t, json.Unmarshal(amReq.body, &amBody))
	require.Len(t, amBody, 1)
	assert.Equal(t, "gateway", amBody[0]["labels"].(map[string]any)["slo"])
	assert.Contains(t, amBody[0]["generatorURL"], "https://df.example.com/ui/slos/slo=gateway")

	// Generic HTTP webhook with Bearer auth, custom header, HMAC signature, and top_groups context.
	hookReq := byPath["/hook"]
	assert.Equal(t, "Bearer hook-secret", hookReq.headers.Get("Authorization"))
	assert.Equal(t, "prod", hookReq.headers.Get("X-Env"))
	mac := hmac.New(sha256.New, []byte("signing-secret"))
	_, _ = mac.Write(hookReq.body)
	assert.Equal(t, "sha256="+hex.EncodeToString(mac.Sum(nil)), hookReq.headers.Get("X-DataFocal-Signature-256"))
	var hookBody map[string]any
	require.NoError(t, json.Unmarshal(hookReq.body, &hookBody))
	assert.Equal(t, "firing", hookBody["status"])
	topGroups := hookBody["top_groups"].([]any)
	require.Len(t, topGroups, 1, "untracked and ok groups excluded")
	assert.Equal(t, "/checkout", topGroups[0].(map[string]any)["group"])

	// PagerDuty Events API v2 trigger from file-mounted secret.
	pdReq := byPath["/pd"]
	var pdBody map[string]any
	require.NoError(t, json.Unmarshal(pdReq.body, &pdBody))
	assert.Equal(t, "pd-secret-routing", pdBody["routing_key"])
	assert.Equal(t, "trigger", pdBody["event_action"])
	assert.Equal(t, "critical", pdBody["payload"].(map[string]any)["severity"])

	// Slack webhook from env var.
	slackReq := byPath["/slack"]
	var slackBody map[string]any
	require.NoError(t, json.Unmarshal(slackReq.body, &slackBody))
	att := slackBody["attachments"].([]any)[0].(map[string]any)
	assert.Contains(t, att["title"], "[FIRING] gateway · fast")
	assert.Contains(t, att["text"], "/checkout (22.0×)")

	// Transition to OK in next slot -> sends resolved notifications to all 4 targets.
	curTime = now.Add(2 * time.Minute)
	sloStore.statuses[0].State = slo.StateOK
	sloStore.statuses[0].Conditions[0].State = slo.StateOK
	require.NoError(t, eng.Evaluate(t.Context()))

	mu.Lock()
	require.Len(t, *reqs, 8)
	var pdResolve map[string]any
	for _, r := range (*reqs)[4:] {
		if r.path == "/pd" {
			require.NoError(t, json.Unmarshal(r.body, &pdResolve))
		}
	}
	mu.Unlock()
	assert.Equal(t, "resolve", pdResolve["event_action"])
}

func TestMultiReplicaDedupAndSharedFailureVisibility(t *testing.T) {
	var code atomic.Int32
	code.Store(http.StatusInternalServerError)
	srv, reqs, mu := newCaptureServer(t, &code)

	var logs bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	sharedStore := storage.NewFS(t.TempDir())
	now := time.Date(2027, 1, 2, 11, 0, 0, 0, time.UTC)
	since := now.Add(-2 * time.Minute)
	curTime := now

	makeStore := func() *fakeSLOStore {
		return &fakeSLOStore{
			targets: []definitions.NotificationTarget{
				{Name: "hook", Kind: definitions.TargetWebhook, URL: srv.URL + "/hook"},
				{Name: "broken-slack", Kind: definitions.TargetSlack, SecretRef: "missing-slack-secret"},
			},
			defs: []definitions.SLO{{
				Name: "api", Service: "api", AlertScope: definitions.AlertScopeOverall,
				Policies: []definitions.Policy{{
					Name: "burn", Targets: []string{"hook", "broken-slack"},
					Conditions: []definitions.Condition{{Name: "fast", Severity: "page", Op: "gte", Threshold: 10}},
				}},
			}},
			statuses: []slo.Status{{
				Name: "api", Service: "api", State: slo.StateFiring, Since: &since,
				Conditions: []slo.ConditionStatus{{Policy: "burn", Name: "fast", Severity: "page", State: slo.StateFiring, Since: &since, Threshold: 10, BurnRate: ptr(15.0)}},
			}},
		}
	}

	makeEngine := func() Engine {
		return New(Deps{
			Store:   sharedStore,
			Catalog: catalog.Fake{VersionFn: func() (catalog.Version, error) { return "v1", nil }},
			SLOs:    makeStore(),
		}, Config{
			Tenant: "acme", Now: func() time.Time { return curTime },
			RetryBackoff: time.Minute, SendRetries: 1, SendRetryDelay: time.Millisecond,
		})
	}

	r1 := makeEngine()
	r2 := makeEngine()

	// Both replicas run in the same slot: only one claims the slot and attempts delivery.
	require.NoError(t, r1.Evaluate(t.Context()))
	require.NoError(t, r2.Evaluate(t.Context()))

	mu.Lock()
	// 1 initial attempt + 1 in-process retry = 2 HTTP calls total (not 4).
	assert.Len(t, *reqs, 2)
	mu.Unlock()

	// Replica 2 sees BOTH delivery failure and missing secret through shared object-storage state.
	snap2, err := r2.Status(t.Context())
	require.NoError(t, err)
	assert.Equal(t, 2, snap2.DeliveryErrors)
	require.Len(t, snap2.Targets, 2)
	assert.Equal(t, TargetMisconfigured, snap2.Targets[0].Status)
	assert.True(t, snap2.Targets[0].MissingSecret)
	assert.Contains(t, snap2.Targets[0].LastError, "DATAFOCAL_ALERT_SECRET_MISSING_SLACK_SECRET")
	assert.Equal(t, TargetFailing, snap2.Targets[1].Status)
	assert.Equal(t, 1, snap2.Targets[1].ConsecutiveFailures)
	assert.Contains(t, snap2.Targets[1].LastError, "HTTP 500")

	// Structured log recorded the failure.
	assert.Contains(t, logs.String(), `"msg":"alert delivery failed"`)

	// Next slot after retry backoff: upstream recovers; r2 delivers retry once, r1 skips.
	code.Store(http.StatusOK)
	curTime = now.Add(2 * time.Minute)
	require.NoError(t, r2.Evaluate(t.Context()))
	require.NoError(t, r1.Evaluate(t.Context()))

	mu.Lock()
	assert.Len(t, *reqs, 3, "exactly one retry delivery across both replicas")
	mu.Unlock()

	snap1, err := r1.Status(t.Context())
	require.NoError(t, err)
	assert.Equal(t, 1, snap1.DeliveryErrors, "hook recovered; only missing-secret target remains in error")
	assert.Equal(t, TargetOK, snap1.Targets[1].Status)
	assert.Equal(t, 0, snap1.Targets[1].ConsecutiveFailures)
}

func TestStandaloneAlertRuleForAndNoData(t *testing.T) {
	var code atomic.Int32
	code.Store(http.StatusOK)
	srv, reqs, mu := newCaptureServer(t, &code)

	now := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	curTime := now
	val := ptr(100.0)

	eng := New(Deps{
		Store:   storage.NewFS(t.TempDir()),
		Catalog: catalog.Fake{VersionFn: func() (catalog.Version, error) { return "v1", nil }},
		SLOs: &fakeSLOStore{
			targets: []definitions.NotificationTarget{{Name: "hook", Kind: definitions.TargetWebhook, URL: srv.URL}},
			rules: []definitions.AlertRule{{
				Name: "high-errors", Severity: "page", Query: `count_over_time({level="error"} [5m])`,
				Window: 5 * time.Minute, Op: "gte", Threshold: 50, For: 2 * time.Minute,
				NoDataState: definitions.NoDataOK, AlertWhenResolved: true, Targets: []string{"hook"},
			}},
		},
		Query: func(context.Context, string, selector.Window, string) ([]RuleSeries, error) {
			if val == nil {
				return nil, nil
			}
			return []RuleSeries{{Group: "checkout", Value: val}}, nil
		},
	}, Config{Tenant: "acme", Now: func() time.Time { return curTime }, SendRetries: 0})

	// t=0: crosses threshold -> pending, no delivery yet.
	require.NoError(t, eng.Evaluate(t.Context()))
	snap, err := eng.Status(t.Context())
	require.NoError(t, err)
	require.Len(t, snap.Alerts, 1)
	assert.Equal(t, StatePending, snap.Alerts[0].State)
	mu.Lock()
	assert.Empty(t, *reqs)
	mu.Unlock()

	// t=2m: held for `for` duration -> firing, delivers once.
	curTime = now.Add(2 * time.Minute)
	require.NoError(t, eng.Evaluate(t.Context()))
	snap, err = eng.Status(t.Context())
	require.NoError(t, err)
	assert.Equal(t, StateFiring, snap.Alerts[0].State)
	mu.Lock()
	assert.Len(t, *reqs, 1)
	mu.Unlock()

	// t=3m: still firing, same epoch -> no duplicate webhook delivery.
	curTime = now.Add(3 * time.Minute)
	require.NoError(t, eng.Evaluate(t.Context()))
	mu.Lock()
	assert.Len(t, *reqs, 1)
	mu.Unlock()

	// t=4m: drops below threshold -> ok and sends resolved.
	val = ptr(5.0)
	curTime = now.Add(4 * time.Minute)
	require.NoError(t, eng.Evaluate(t.Context()))
	snap, err = eng.Status(t.Context())
	require.NoError(t, err)
	assert.Equal(t, StateOK, snap.Alerts[0].State)
	mu.Lock()
	assert.Len(t, *reqs, 2)
	mu.Unlock()
}

func TestSLOGroupScopesAndStormBatching(t *testing.T) {
	var code atomic.Int32
	code.Store(http.StatusOK)
	srv, reqs, mu := newCaptureServer(t, &code)

	now := time.Date(2027, 1, 2, 13, 0, 0, 0, time.UTC)
	since := now.Add(-1 * time.Minute)
	sloStore := &fakeSLOStore{
		targets: []definitions.NotificationTarget{
			{Name: "am", Kind: definitions.TargetAlertmanager, URL: srv.URL + "/am"},
			{Name: "hook", Kind: definitions.TargetWebhook, URL: srv.URL + "/hook"},
		},
		defs: []definitions.SLO{
			{
				Name: "per-grp", Service: "api", GroupBy: "endpoint", AlertScope: definitions.AlertScopePerGroup,
				Policies: []definitions.Policy{{
					Name: "burn", Targets: []string{"am", "hook"},
					Conditions: []definitions.Condition{{Name: "fast", Severity: "page", Op: "gte", Threshold: 10}},
				}},
			},
			{
				Name: "both-inhibit", Service: "web", GroupBy: "endpoint", AlertScope: definitions.AlertScopeBoth,
				Policies: []definitions.Policy{{
					Name: "burn", Targets: []string{"hook"},
					Conditions: []definitions.Condition{{Name: "fast", Severity: "page", Op: "gte", Threshold: 10}},
				}},
			},
		},
		statuses: []slo.Status{
			{
				Name: "per-grp", Service: "api", State: slo.StateFiring,
				Groups: []slo.Status{
					{Name: "per-grp", Group: "/a", State: slo.StateFiring, Conditions: []slo.ConditionStatus{{Policy: "burn", Name: "fast", State: slo.StateFiring, Since: &since, Threshold: 10, BurnRate: ptr(20.0)}}},
					{Name: "per-grp", Group: "/b", State: slo.StateFiring, Conditions: []slo.ConditionStatus{{Policy: "burn", Name: "fast", State: slo.StateFiring, Since: &since, Threshold: 10, BurnRate: ptr(18.0)}}},
				},
			},
			{
				Name: "both-inhibit", Service: "web", State: slo.StateFiring,
				Conditions: []slo.ConditionStatus{{Policy: "burn", Name: "fast", State: slo.StateFiring, Since: &since, Threshold: 10, BurnRate: ptr(16.0)}},
				Groups: []slo.Status{
					{Name: "both-inhibit", Group: "/x", State: slo.StateFiring, BurnRate1h: ptr(16.0), Conditions: []slo.ConditionStatus{{Policy: "burn", Name: "fast", State: slo.StateFiring, Since: &since, Threshold: 10, BurnRate: ptr(16.0)}}},
				},
			},
		},
	}

	eng := New(Deps{
		Store:   storage.NewFS(t.TempDir()),
		Catalog: catalog.Fake{VersionFn: func() (catalog.Version, error) { return "v1", nil }},
		SLOs:    sloStore,
	}, Config{Tenant: "acme", Now: func() time.Time { return now }, SendRetries: 0})

	require.NoError(t, eng.Evaluate(t.Context()))

	mu.Lock()
	var amCount, hookCount int
	var batchHookBody map[string]any
	for _, r := range *reqs {
		switch r.path {
		case "/am/api/v2/alerts":
			amCount++
		case "/hook":
			hookCount++
			var body map[string]any
			require.NoError(t, json.Unmarshal(r.body, &body))
			if body["name"] == "per-grp" {
				batchHookBody = body
			}
		}
	}
	mu.Unlock()

	// Alertmanager gets both per-group alerts individually (2); webhook batches the 2 per-group
	// fires into 1 summary listing all firing groups + gets 1 inhibited overall alert for both-inhibit.
	assert.Equal(t, 2, amCount)
	assert.Equal(t, 2, hookCount)
	require.NotNil(t, batchHookBody)
	assert.Contains(t, batchHookBody["summary"], "2 groups firing — /a (20.0×), /b (18.0×)")
	topGroups := batchHookBody["top_groups"].([]any)
	require.Len(t, topGroups, 2)
	assert.Equal(t, "/a", topGroups[0].(map[string]any)["group"])
	assert.Equal(t, "/b", topGroups[1].(map[string]any)["group"])
}

func TestGroupedRuleResolvesWhenGroupDisappears(t *testing.T) {
	var code atomic.Int32
	code.Store(http.StatusOK)
	srv, reqs, mu := newCaptureServer(t, &code)

	now := time.Date(2027, 1, 2, 14, 0, 0, 0, time.UTC)
	curTime := now
	series := []RuleSeries{
		{Group: "checkout", Value: ptr(80.0)},
		{Group: "api", Value: ptr(5.0)},
	}

	eng := New(Deps{
		Store:   storage.NewFS(t.TempDir()),
		Catalog: catalog.Fake{VersionFn: func() (catalog.Version, error) { return "v1", nil }},
		SLOs: &fakeSLOStore{
			targets: []definitions.NotificationTarget{{Name: "hook", Kind: definitions.TargetWebhook, URL: srv.URL}},
			rules: []definitions.AlertRule{{
				Name: "svc-5xx", Severity: "page", Query: `sum by (service) (count_over_time({} | status >= 500 [5m]))`,
				Window: 5 * time.Minute, Op: "gte", Threshold: 50,
				NoDataState: definitions.NoDataOK, AlertWhenResolved: true, Targets: []string{"hook"},
			}},
		},
		Query: func(context.Context, string, selector.Window, string) ([]RuleSeries, error) {
			return series, nil
		},
	}, Config{Tenant: "acme", Now: func() time.Time { return curTime }, SendRetries: 0})

	// t=0: checkout fires, api is ok.
	require.NoError(t, eng.Evaluate(t.Context()))
	mu.Lock()
	require.Len(t, *reqs, 1)
	mu.Unlock()

	// t=2m: checkout stops emitting errors and disappears from query results -> must resolve.
	series = []RuleSeries{{Group: "api", Value: ptr(2.0)}}
	curTime = now.Add(2 * time.Minute)
	require.NoError(t, eng.Evaluate(t.Context()))

	mu.Lock()
	require.Len(t, *reqs, 2)
	var resolvedBody map[string]any
	require.NoError(t, json.Unmarshal((*reqs)[1].body, &resolvedBody))
	mu.Unlock()
	assert.Equal(t, "resolved", resolvedBody["status"])
	assert.Equal(t, "checkout", resolvedBody["group"])
}

func TestSLONoDataPinsSinceAndResolves(t *testing.T) {
	var code atomic.Int32
	code.Store(http.StatusOK)
	srv, reqs, mu := newCaptureServer(t, &code)

	now := time.Date(2027, 1, 2, 16, 0, 0, 0, time.UTC)
	curTime := now
	sloStore := &fakeSLOStore{
		targets: []definitions.NotificationTarget{{Name: "hook", Kind: definitions.TargetWebhook, URL: srv.URL}},
		defs: []definitions.SLO{{
			Name: "heartbeat", Service: "worker", AlertScope: definitions.AlertScopeOverall,
			Policies: []definitions.Policy{{
				Name: "nodata", AlertWhenNoData: true, AlertWhenResolved: true, Targets: []string{"hook"},
				Conditions: []definitions.Condition{{Name: "burn", Severity: "page", Op: "gt", Threshold: 10}},
			}},
		}},
		statuses: []slo.Status{{
			Name: "heartbeat", Service: "worker", State: slo.StateFiring,
			Conditions: []slo.ConditionStatus{{Policy: "nodata", Name: "burn", Severity: "page", State: slo.StateOK, Threshold: 10}},
		}},
	}

	eng := New(Deps{
		Store:   storage.NewFS(t.TempDir()),
		Catalog: catalog.Fake{VersionFn: func() (catalog.Version, error) { return "v1", nil }},
		SLOs:    sloStore,
	}, Config{Tenant: "acme", Now: func() time.Time { return curTime }, SendRetries: 0})

	// t=0: fires once with pinned Since=t0; non-gte Op ("gt") is preserved on normal condition.
	require.NoError(t, eng.Evaluate(t.Context()))
	snap, err := eng.Status(t.Context())
	require.NoError(t, err)
	require.Len(t, snap.Alerts, 2)
	assert.Equal(t, "no_data", snap.Alerts[0].Condition)
	require.NotNil(t, snap.Alerts[0].Since)
	assert.Equal(t, now, *snap.Alerts[0].Since)
	assert.Equal(t, "gt", snap.Alerts[1].Op)

	// t=2m: still no_data -> must keep the same Since and NOT re-fire.
	curTime = now.Add(2 * time.Minute)
	require.NoError(t, eng.Evaluate(t.Context()))
	mu.Lock()
	assert.Len(t, *reqs, 1, "no_data must not re-fire every minute")
	mu.Unlock()

	// t=4m: data returns -> emits resolved notification once.
	sloStore.statuses[0].State = slo.StateOK
	curTime = now.Add(4 * time.Minute)
	require.NoError(t, eng.Evaluate(t.Context()))
	mu.Lock()
	require.Len(t, *reqs, 2)
	var resolvedBody map[string]any
	require.NoError(t, json.Unmarshal((*reqs)[1].body, &resolvedBody))
	mu.Unlock()
	assert.Equal(t, "resolved", resolvedBody["status"])
	assert.Equal(t, "no_data", resolvedBody["condition"])
}

func TestTestTarget(t *testing.T) {
	var code atomic.Int32
	code.Store(http.StatusAccepted)
	srv, _, _ := newCaptureServer(t, &code)

	eng := New(Deps{
		SLOs: &fakeSLOStore{
			targets: []definitions.NotificationTarget{
				{Name: "ok-hook", Kind: definitions.TargetWebhook, URL: srv.URL},
				{Name: "missing", Kind: definitions.TargetSlack, SecretRef: "nope"},
			},
		},
	}, Config{SendRetries: 0})

	res, err := eng.TestTarget(t.Context(), "ok-hook")
	require.NoError(t, err)
	assert.True(t, res.OK)
	assert.Equal(t, http.StatusAccepted, res.StatusCode)

	bad, err := eng.TestTarget(t.Context(), "missing")
	require.NoError(t, err)
	assert.False(t, bad.OK)
	assert.Contains(t, bad.Error, "DATAFOCAL_ALERT_SECRET_NOPE")

	_, err = eng.TestTarget(t.Context(), "unknown")
	require.Error(t, err)
}
