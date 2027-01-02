package definitions

import (
	"bytes"
	"encoding/json"
	"flag"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datafocal/datafocal/internal/storage"
)

var update = flag.Bool("update", false, "rewrite the normalized goldens under testdata")

var limits = Limits{Retention: 90 * 24 * time.Hour, FineHorizon: 24 * time.Hour}

// TestParseNormalizes pins each file's normalized form, which parses back to the same
// documents, and the rewrites a Loki conversion notes.
func TestParseNormalizes(t *testing.T) {
	for _, tc := range []struct {
		file, golden string
		notes        [][]string
		unbound      bool
	}{
		{file: "event-ratio.yaml", golden: "event-ratio.golden.yaml", notes: [][]string{nil, nil, nil}},
		// Files already normalized, so each is its own golden.
		{file: "latency.yaml", golden: "latency.yaml", notes: [][]string{nil, nil}},
		{file: "timeslices.yaml", golden: "timeslices.yaml", notes: [][]string{nil, nil}},
		{file: "absence.yaml", golden: "absence.yaml", notes: [][]string{nil}},
		{file: "nobl9-loki.yaml", golden: "nobl9-loki.golden.yaml", notes: [][]string{{
			`dropped line_format "{{.log}}" before | json, since ingest already strips a container runtime's JSON wrapper`,
			"dropped the outer count(…) and the range aggregation, counting the log query's events: Loki's count counts series, which as a ratio is no SLI",
			"added the total query's predicates to the good query, so it narrows total",
		}}},
		// A foreign source is kept verbatim, so its file is already normalized.
		{file: "prometheus.yaml", golden: "prometheus.yaml", notes: [][]string{nil}, unbound: true},
		// Every panel kind, variables with and without All, and a hand-set grid that overlaps.
		{file: "view.yaml", golden: "view.golden.yaml", notes: [][]string{nil, nil}},
	} {
		t.Run(tc.file, func(t *testing.T) {
			content, err := os.ReadFile(filepath.Join("testdata", tc.file))
			require.NoError(t, err)
			docs, errs := Parse(content, nil, limits)
			require.Empty(t, errs)
			got, err := Format(docs, FormatYAML)
			require.NoError(t, err)
			golden := filepath.Join("testdata", tc.golden)
			if *update && tc.golden != tc.file {
				require.NoError(t, os.WriteFile(golden, got, 0o644))
			}
			want, err := os.ReadFile(golden)
			require.NoError(t, err)
			assert.Equal(t, string(want), string(got))

			var notes [][]string
			for _, d := range docs {
				notes = append(notes, d.Notes)
			}
			assert.Equal(t, tc.notes, notes)
			assert.Equal(t, tc.unbound, docs[0].SLO.Unbound)

			again, errs := Parse(got, nil, limits)
			require.Empty(t, errs)
			for i := range again {
				again[i].Notes = docs[i].Notes
			}
			assert.Equal(t, docs, again, "the normalized form parses to the same documents")
		})
	}
}

// TestParseRejects: each invalid document is rejected on its own, naming its field, and the
// valid one beside it loads.
func TestParseRejects(t *testing.T) {
	valid, err := os.ReadFile(filepath.Join("testdata", "latency.yaml"))
	require.NoError(t, err)
	slo := func(window, objective, query, extra string) string {
		return `apiVersion: openslo/v1
kind: SLO
metadata: {name: bad}
spec:
  service: checkout
  timeWindow: [` + window + `]
  objectives: [` + objective + `]
  indicator:
    spec:
      thresholdMetric:
        metricSource: {type: DataFocal, spec: {query: '` + query + `'}}
` + extra
	}
	const (
		rolling   = "{duration: 1d, isRolling: true}"
		objective = "{op: lt, value: 300, target: 0.99, timeSliceWindow: 1m}"
		query     = `quantile_over_time(0.99, {service="checkout"} | unwrap duration_ms [1m])`
	)
	timeslices := "  budgetingMethod: Timeslices\n"
	policy := func(lookback string) string {
		return timeslices + "  alertPolicies:\n  - kind: AlertPolicy\n    metadata: {name: burn}\n    spec:\n      conditions:\n      - kind: AlertCondition\n" +
			"        metadata: {name: slow}\n        spec: {condition: {kind: burnrate, op: gte, threshold: 1, lookbackWindow: " + lookback + "}}\n"
	}
	view := func(time, variables, panel string) string {
		return "apiVersion: datafocal/v1\nkind: View\nmetadata: {name: bad}\nspec:\n  time: {from: " + time + "}\n  variables: [" + variables + "]\n  panels: [" + panel + "]\n"
	}
	const (
		service = "{name: service, column: service}"
		grid    = "grid: {x: 0, y: 0, w: 4, h: 4}"
	)
	lines := func(query string) string { return "{kind: lines, query: '" + query + "', " + grid + "}" }
	for _, tc := range []struct {
		name, doc string
		want      Error
	}{
		{"a panel of no kind", view("now-1h", "", "{kind: pie, query: '{service=\"a\"}', "+grid+"}"),
			Error{Name: "bad", Field: "spec.panels[0].kind", Message: `"pie" is not one of slo or [lines patterns stat table timeseries]`}},
		{"a query that does not fit its kind", view("now-1h", "", "{kind: stat, query: '{service=\"a\"}', "+grid+"}"),
			Error{Name: "bad", Field: "spec.panels[0].query", Message: `"{service=\"a\"}" is not an ungrouped aggregate of one measure, which a stat panel draws`}},
		{"a table adding up bins of a max", view("now-1h", "", "{kind: table, query: 'max_over_time({service=\"a\"} | unwrap duration_ms [1h]) by (path)', "+grid+"}"),
			Error{Name: "bad", Field: "spec.panels[0].query", Message: `"max_over_time({service=\"a\"} | unwrap duration_ms [1h]) by (path)" is not a total over the view's range, which a table panel draws: a max over [1h] bins can't be added up; use [all]`}},
		{"a panel query that does not parse", view("now-1h", "", lines(`{service="a"} | line_format "x"`)),
			Error{Name: "bad", Field: "spec.panels[0].query", Message: "at offset 16: the line_format stage is not supported"}},
		{"an slo panel with a query", view("now-1h", "", "{kind: slo, slo: checkout-latency, query: '{service=\"a\"}', "+grid+"}"),
			Error{Name: "bad", Field: "spec.panels[0].query", Message: "an slo panel takes no query"}},
		{"an slo panel naming no SLO", view("now-1h", "", "{kind: slo, "+grid+"}"),
			Error{Name: "bad", Field: "spec.panels[0].slo", Message: "names no SLO"}},
		{"an slo panel naming a missing SLO", view("now-1h", "", "{kind: slo, slo: missing, "+grid+"}"),
			Error{Name: "bad", Field: "spec.panels[0].slo", Message: `names no SLO "missing"`}},
		{"a grid past 12 columns", view("now-1h", "", "{kind: slo, slo: checkout-latency, grid: {x: 10, y: 0, w: 4, h: 4}}"),
			Error{Name: "bad", Field: "spec.panels[0].grid", Message: "falls outside the 12 columns"}},
		{"a grid of no height", view("now-1h", "", "{kind: slo, slo: checkout-latency, grid: {x: 0, y: 0, w: 4, h: 0}}"),
			Error{Name: "bad", Field: "spec.panels[0].grid", Message: "needs a positive w and h"}},
		{"two variables of one name", view("now-1h", service+", "+service, ""),
			Error{Name: "bad", Field: "spec.variables[1].name", Message: `"service" is declared twice`}},
		{"a variable of no column", view("now-1h", "{name: service}", ""),
			Error{Name: "bad", Field: "spec.variables[0].column", Message: "is empty"}},
		{"a $var in a regex", view("now-1h", service, lines(`{service=~"$service"}`)),
			Error{Name: "bad", Field: "spec.panels[0].query", Message: `"{service=~\"$service\"}" uses a $variable other than as the whole value of an = or != predicate`}},
		{"an undeclared $var", view("now-1h", service, lines(`{service="$other"}`)),
			Error{Name: "bad", Field: "spec.panels[0].query", Message: `"{service=\"$other\"}" uses an undeclared variable: $other has no value`}},
		{"a time that does not parse", view("yesterday", "", ""),
			Error{Name: "bad", Field: "spec.time", Message: `time.from: cannot parse time "yesterday" (want RFC3339 or now[±duration])`}},
		{"a forecast that is no duration", strings.Replace(slo(rolling, objective, query, timeslices),
			"metadata: {name: bad}", "metadata: {name: bad, annotations: {datafocal/forecast: soon}}", 1),
			Error{Name: "bad", Field: "metadata.annotations.datafocal/forecast", Message: `"soon" is not a duration such as 30m or 1h`}},
		{"a window longer than retention", slo("{duration: 91d, isRolling: true}", objective, query, timeslices),
			Error{Name: "bad", Field: "spec.timeWindow[0].duration", Message: "91d is longer than the querier's retention of 2160h0m0s"}},
		{"a lookback beyond the fine tier for its resolution", slo(rolling, objective, query, policy("1530m")),
			Error{Name: "bad", Field: "spec.alertPolicies[0].conditions[0].condition.lookbackWindow", Message: "1530m is beyond the 24h0m0s fine horizon and so must be whole hours"}},
		{"a timeSliceWindow that does not divide an hour", slo(rolling, "{op: lt, value: 300, target: 0.99, timeSliceWindow: 7m}", query, timeslices),
			Error{Name: "bad", Field: "spec.objectives[0].timeSliceWindow", Message: `"7m" does not divide an hour`}},
		{"a calendar window outside UTC", slo(`{duration: 1M, calendar: {startTime: "2026-01-01 00:00:00", timeZone: America/New_York}}`, objective, query, timeslices),
			Error{Name: "bad", Field: "spec.timeWindow[0].calendar.timeZone", Message: `"America/New_York" is not UTC, the only calendar time zone`}},
		{"a calendar window starting off the hour", slo(`{duration: 1M, calendar: {startTime: "2026-01-01 00:30:00"}}`, objective, query, timeslices),
			Error{Name: "bad", Field: "spec.timeWindow[0].calendar.startTime", Message: `"2026-01-01 00:30:00" and the window's duration must fall on an hour`}},
		{"a $var", slo(rolling, objective, `quantile_over_time(0.99, {service="$service"} | unwrap duration_ms [1m])`, timeslices),
			Error{Name: "bad", Field: "spec.indicator.spec.thresholdMetric.metricSource.spec.query",
				Message: `"quantile_over_time(0.99, {service=\"$service\"} | unwrap duration_ms [1m])" uses a $variable, which only a view's panel predicate value may`}},
		{"an alertPolicyRef naming nothing", slo(rolling, objective, query, timeslices+"  alertPolicies: [{alertPolicyRef: missing}]\n"),
			Error{Name: "bad", Field: "spec.alertPolicies[0].alertPolicyRef", Message: `names no AlertPolicy "missing"`}},
		{"a query that does not parse", slo(rolling, objective, `{service="checkout"} | line_format "x"`, timeslices),
			Error{Name: "bad", Field: "spec.indicator.spec.thresholdMetric.metricSource.spec.query", Message: "at offset 23: the line_format stage is not supported"}},
		{"a good query not narrowing total", strings.NewReplacer("checkout-latency", "bad", "checkout-fast", "bad-sli",
			`{service="checkout"} | duration_ms`, `{service="cart"} | duration_ms`).Replace(string(valid)),
			Error{Name: "bad", Field: "spec.indicator.spec.ratioMetric", Message: "the good or bad query must hold every predicate of the total query"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			docs, errs := Parse([]byte(string(valid)+"---\n"+tc.doc), nil, limits)
			assert.Equal(t, []Error{tc.want}, errs)
			var names []string
			for _, d := range docs {
				names = append(names, d.Name)
			}
			assert.Contains(t, names, "checkout-fast", "the valid document loads")
		})
	}
}

// TestParseResolvesAgainstDir: a document naming one only the directory holds fails alone
// and imports against the directory.
func TestParseResolvesAgainstDir(t *testing.T) {
	latency, err := os.ReadFile(filepath.Join("testdata", "latency.yaml"))
	require.NoError(t, err)
	policy := "apiVersion: openslo/v1\nkind: AlertPolicy\nmetadata: {name: burn}\nspec: {conditions: []}\n"
	for _, tc := range []struct{ name, dir, doc, field string }{
		{"a view's slo panel", string(latency), "apiVersion: datafocal/v1\nkind: View\nmetadata: {name: v}\nspec:\n  panels: [{kind: slo, slo: checkout-latency, grid: {x: 0, y: 0, w: 4, h: 4}}]\n", "spec.panels[0].slo"},
		{"an SLO's alertPolicyRef", policy, strings.Replace(string(latency), "  service: checkout\n", "  service: checkout\n  alertPolicies: [{alertPolicyRef: burn}]\n", 1), "spec.alertPolicies[0].alertPolicyRef"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, errs := Parse([]byte(tc.doc), nil, limits)
			require.Len(t, errs, 1)
			assert.Equal(t, tc.field, errs[0].Field, "alone, it names something missing")
			dir, errs := Parse([]byte(tc.dir), nil, limits)
			require.Empty(t, errs)
			_, errs = Parse([]byte(tc.doc), dir, limits)
			assert.Empty(t, errs)
		})
	}
}

// TestDirectory: a duplicate across files rejects both, naming both files; a save writes
// <kind>/<name>.yaml that loads back as it was; a change is reported once it settles.
func TestDirectory(t *testing.T) {
	root := t.TempDir()
	content, err := os.ReadFile(filepath.Join("testdata", "prometheus.yaml"))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(root, "a.yaml"), content, 0o644))
	require.NoError(t, os.MkdirAll(filepath.Join(root, "team"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(root, "team", "b.yml"), content, 0o644))
	dir := Open(root, limits)
	docs, errs := dir.Load(t.Context())
	assert.Empty(t, docs)
	message := `SLO api-latency-prometheus is defined in both "a.yaml" and "team/b.yml"`
	assert.Equal(t, []Error{{Path: "a.yaml", Name: "api-latency-prometheus", Field: "metadata.name", Message: message},
		{Path: "team/b.yml", Name: "api-latency-prometheus", Field: "metadata.name", Message: message}}, errs)

	require.NoError(t, os.Remove(filepath.Join(root, "a.yaml")))
	require.NoError(t, os.Remove(filepath.Join(root, "team", "b.yml")))
	parsed, _ := Parse(content, nil, limits)
	changed := make(chan struct{}, 8)
	go func() { _ = dir.Watch(t.Context(), func() { changed <- struct{}{} }) }()
	require.True(t, dir.Writable())
	// Saved until a change is reported, since the watch registers on its own goroutine.
	require.Eventually(t, func() bool {
		require.NoError(t, dir.Save(t.Context(), parsed))
		select {
		case <-changed:
			return true
		default:
			return false
		}
	}, 5*time.Second, 2*settle)
	saved, err := os.ReadFile(filepath.Join(root, "slo", "api-latency-prometheus.yaml"))
	require.NoError(t, err)
	assert.Equal(t, string(content), string(saved))
	docs, errs = dir.Load(t.Context())
	assert.Empty(t, errs)
	parsed[0].Path = filepath.Join("slo", "api-latency-prometheus.yaml")
	assert.Equal(t, parsed, docs)

	// A ConfigMap mount's hidden copies are not read as duplicates.
	require.NoError(t, os.MkdirAll(filepath.Join(root, "..2026_11_14", "slo"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(root, "..2026_11_14", "slo", "api-latency-prometheus.yaml"), content, 0o644))
	require.NoError(t, os.Symlink("..2026_11_14", filepath.Join(root, "..data")))
	docs, errs = dir.Load(t.Context())
	assert.Empty(t, errs)
	assert.Equal(t, parsed, docs)
}

// TestStoreDirectory: OpenStore saves views and SLOs to the object store, layers saved
// objects over a read-only seed directory, refuses multi-doc objects, logs saves and
// reloads, and wakes a second replica's Watch when the store changes.
func TestStoreDirectory(t *testing.T) {
	ctx := t.Context()
	store := storage.NewFS(t.TempDir())
	seedDir := t.TempDir()
	prom, err := os.ReadFile(filepath.Join("testdata", "prometheus.yaml"))
	require.NoError(t, err)
	viewYAML := []byte("apiVersion: datafocal/v1\nkind: View\nmetadata:\n  name: ops\nspec:\n  panels:\n  - grid: {h: 4, w: 6, x: 0, y: 0}\n    kind: slo\n    slo: api-latency-prometheus\n")
	require.NoError(t, os.WriteFile(filepath.Join(seedDir, "seed.yaml"), prom, 0o444))
	require.NoError(t, os.Chmod(seedDir, 0o555))
	t.Cleanup(func() { _ = os.Chmod(seedDir, 0o755) })

	var logs bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	const prefix = "acme/definitions/"
	d1 := OpenStore(store, prefix, seedDir, limits)
	d2 := OpenStore(store, prefix, seedDir, limits).(*storeDirectory)
	d2.poll = 20 * time.Millisecond

	require.True(t, d1.Writable())
	docs, errs := d1.Load(ctx)
	require.Empty(t, errs)
	require.Len(t, docs, 1)
	assert.Equal(t, "api-latency-prometheus", docs[0].Name)
	_, errs = d2.Load(ctx)
	require.Empty(t, errs)

	changed := make(chan struct{}, 4)
	go func() { _ = d2.Watch(ctx, func() { changed <- struct{}{} }) }()

	// Save a View referencing the seed SLO, and an edited copy of the seed SLO that overrides it.
	edited := []byte(strings.ReplaceAll(string(prom), "0.99", "0.95"))
	toSave, errs := Parse(append(append(edited, "\n---\n"...), viewYAML...), docs, limits)
	require.Empty(t, errs)
	require.NoError(t, d1.Save(ctx, toSave))

	// Saved objects live under <prefix><kind>/<name>.yaml and reload cleanly.
	gotSLO, err := store.GetSuffix(ctx, prefix+"slo/api-latency-prometheus.yaml", math.MaxInt64)
	require.NoError(t, err)
	assert.Contains(t, string(gotSLO), "0.95")
	gotView, err := store.GetSuffix(ctx, prefix+"view/ops.yaml", math.MaxInt64)
	require.NoError(t, err)
	assert.Contains(t, string(gotView), "name: ops")

	// Second replica sees the change via Watch and loads the overridden SLO + new View.
	select {
	case <-changed:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for store Watch to report change")
	}
	reloaded, errs := d2.Load(ctx)
	require.Empty(t, errs)
	require.Len(t, reloaded, 2)
	assert.Equal(t, 0.95, reloaded[0].SLO.Target)
	assert.Equal(t, "ops", reloaded[1].View.Name)

	// Refuses overwriting a multi-document object already in the store.
	multiStore := storage.NewFS(t.TempDir())
	require.NoError(t, multiStore.Put(ctx, prefix+"bundle.yaml", append(append(prom, "\n---\n"...), viewYAML...)))
	require.ErrorContains(t, OpenStore(multiStore, prefix, "", limits).Save(ctx, toSave[:1]), "holds other documents too")

	// Structured logs record both the object-store save and the watcher reload.
	var savedLog, reloadedLog map[string]any
	for dec := json.NewDecoder(&logs); dec.More(); {
		var line map[string]any
		require.NoError(t, dec.Decode(&line))
		switch line["msg"] {
		case "saved definitions":
			savedLog = line
		case "reloaded definitions":
			reloadedLog = line
		}
	}
	require.NotNil(t, savedLog)
	assert.Equal(t, "object", savedLog["store"])
	assert.Equal(t, prefix, savedLog["prefix"])
	assert.Equal(t, 2.0, savedLog["count"])
	require.NotNil(t, reloadedLog)
	assert.Equal(t, prefix, reloadedLog["prefix"])
}

// TestAlertDefinitions verifies AlertNotificationTarget secret-safety validation, OpenSLO
// AlertPolicy target/scope compilation, and standalone datafocal/v1 AlertRule compilation.
func TestAlertDefinitions(t *testing.T) {
	targetsYAML := `apiVersion: openslo/v1
kind: AlertNotificationTarget
metadata: {name: ops-am, displayName: Ops Alertmanager}
spec:
  target: alertmanager
  url: http://alertmanager:9093
  secretRef: am-bearer
  repeatInterval: 2m
---
apiVersion: openslo/v1
kind: AlertNotificationTarget
metadata: {name: ops-slack}
spec:
  target: slack
  secretRef: slack-ops
---
apiVersion: openslo/v1
kind: AlertNotificationTarget
metadata: {name: ops-pd}
spec:
  target: pagerduty
  secretRef: pd-routing-key
---
apiVersion: openslo/v1
kind: AlertNotificationTarget
metadata: {name: ops-hook}
spec:
  target: webhook
  url: https://hooks.example.com/alerts
  secretRef: hook-auth
  signingSecretRef: hook-hmac
  headers: {X-Team: platform}
---
apiVersion: datafocal/v1
kind: AlertRule
metadata: {name: high-5xx, displayName: High 5xx count}
spec:
  query: 'sum by (service) (count_over_time({} | status >= 500 [5m]))'
  window: 5m
  op: gte
  threshold: 50
  for: 2m
  severity: page
  noDataState: ok
  targets: [ops-am, ops-slack, ops-pd, ops-hook]
  labels: {team: core}
  annotations: {summary: "High 5xx errors"}
---
apiVersion: openslo/v1
kind: SLO
metadata:
  name: api-avail
  annotations:
    datafocal/group-by: endpoint
    datafocal/alert-scope: per-group
spec:
  service: api
  budgetingMethod: Occurrences
  timeWindow: [{duration: 1d, isRolling: true}]
  objectives: [{target: 0.99}]
  indicator:
    spec:
      ratioMetric:
        total: {metricSource: {type: DataFocal, spec: {query: '{service="api"}'}}}
        good: {metricSource: {type: DataFocal, spec: {query: '{service="api"} | status < 500'}}}
  alertPolicies:
  - kind: AlertPolicy
    metadata: {name: burn}
    spec:
      alertWhenResolved: true
      conditions:
      - kind: AlertCondition
        metadata: {name: fast}
        spec: {severity: page, condition: {kind: burnrate, op: gte, threshold: 14.4, lookbackWindow: 1h}}
      notificationTargets:
      - targetRef: ops-pd
      - targetRef: ops-slack
`
	docs, errs := Parse([]byte(targetsYAML), nil, limits)
	require.Empty(t, errs)
	require.Len(t, docs, 6)

	assert.Equal(t, &NotificationTarget{
		Name: "ops-am", DisplayName: "Ops Alertmanager", Kind: TargetAlertmanager,
		URL: "http://alertmanager:9093", SecretRef: "am-bearer", RepeatInterval: 2 * time.Minute,
	}, docs[0].Target)
	assert.Equal(t, &NotificationTarget{
		Name: "ops-hook", DisplayName: "ops-hook", Kind: TargetWebhook,
		URL: "https://hooks.example.com/alerts", SecretRef: "hook-auth", SigningSecretRef: "hook-hmac",
		Headers: map[string]string{"X-Team": "platform"},
	}, docs[3].Target)
	assert.Equal(t, &AlertRule{
		Name: "high-5xx", Title: "High 5xx count", Severity: "page",
		Query:  `sum by (service) (count_over_time({} | status>=500 [5m]))`,
		Window: 5 * time.Minute, Op: "gte", Threshold: 50, For: 2 * time.Minute,
		NoDataState: NoDataOK, AlertWhenResolved: true,
		Labels: map[string]string{"team": "core"}, Annotations: map[string]string{"summary": "High 5xx errors"},
		Targets: []string{"ops-am", "ops-slack", "ops-pd", "ops-hook"},
	}, docs[4].AlertRule)
	assert.Equal(t, AlertScopePerGroup, docs[5].SLO.AlertScope)
	assert.True(t, docs[5].SLO.Policies[0].AlertWhenResolved)
	assert.Equal(t, []string{"ops-pd", "ops-slack"}, docs[5].SLO.Policies[0].Targets)

	// Rejections: inline secrets, bad target refs, bad alert-scope, bad rule queries.
	for _, tc := range []struct {
		name, doc string
		want      Error
	}{
		{"inline routingKey rejected", "apiVersion: openslo/v1\nkind: AlertNotificationTarget\nmetadata: {name: bad}\nspec: {target: pagerduty, routingKey: raw-secret}\n",
			Error{Name: "bad", Field: "spec.routingKey", Message: "inline secrets are not allowed in definitions; use secretRef instead"}},
		{"slack inline url rejected", "apiVersion: openslo/v1\nkind: AlertNotificationTarget\nmetadata: {name: bad}\nspec: {target: slack, url: https://hooks.slack.com/services/T/B/X, secretRef: s}\n",
			Error{Name: "bad", Field: "spec.url", Message: "slack webhook URLs contain secrets and must be provided via secretRef"}},
		{"url with userinfo rejected", "apiVersion: openslo/v1\nkind: AlertNotificationTarget\nmetadata: {name: bad}\nspec: {target: alertmanager, url: 'https://user:pass@am.local'}\n",
			Error{Name: "bad", Field: "spec.url", Message: "URL must not embed credentials; use secretRef instead"}},
		{"authorization header rejected", "apiVersion: openslo/v1\nkind: AlertNotificationTarget\nmetadata: {name: bad}\nspec: {target: webhook, url: https://hooks.example.com, headers: {Authorization: Bearer xyz}}\n",
			Error{Name: "bad", Field: "spec.headers.Authorization", Message: "secret headers are not allowed in definitions; use secretRef instead"}},
		{"secretRef path traversal rejected", "apiVersion: openslo/v1\nkind: AlertNotificationTarget\nmetadata: {name: bad}\nspec: {target: slack, secretRef: ../etc/passwd}\n",
			Error{Name: "bad", Field: "spec.secretRef", Message: `"../etc/passwd" is not a valid secret reference name`}},
		{"pagerduty missing secretRef", "apiVersion: openslo/v1\nkind: AlertNotificationTarget\nmetadata: {name: bad}\nspec: {target: pagerduty}\n",
			Error{Name: "bad", Field: "spec.secretRef", Message: "is required for pagerduty targets"}},
		{"alertmanager missing url", "apiVersion: openslo/v1\nkind: AlertNotificationTarget\nmetadata: {name: bad}\nspec: {target: alertmanager}\n",
			Error{Name: "bad", Field: "spec.url", Message: "is required for alertmanager targets"}},
		{"rule with non-metric query", "apiVersion: datafocal/v1\nkind: AlertRule\nmetadata: {name: bad}\nspec: {query: '{service=\"api\"}', window: 5m, op: gt, threshold: 1}\n",
			Error{Name: "bad", Field: "spec.query", Message: `"{service=\"api\"}" is not a metric query`}},
		{"rule with missing target", "apiVersion: datafocal/v1\nkind: AlertRule\nmetadata: {name: bad}\nspec: {query: 'count_over_time({service=\"api\"} [5m])', window: 5m, op: gt, threshold: 1, targets: [missing]}\n",
			Error{Name: "bad", Field: "spec.targets[0]", Message: `names no AlertNotificationTarget "missing"`}},
		{"invalid alert-scope annotation", "apiVersion: openslo/v1\nkind: SLO\nmetadata: {name: bad, annotations: {datafocal/alert-scope: every}}\nspec: {service: a, timeWindow: [{duration: 1d, isRolling: true}], objectives: [{target: 0.99}], indicator: {spec: {ratioMetric: {total: {metricSource: {type: DataFocal, spec: {query: '{service=\"a\"}'}}}, good: {metricSource: {type: DataFocal, spec: {query: '{service=\"a\"} | status < 500'}}}}}}}\n",
			Error{Name: "bad", Field: "metadata.annotations.datafocal/alert-scope", Message: `"every" is not one of [overall per-group both]`}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, errs := Parse([]byte(tc.doc), nil, limits)
			assert.Equal(t, []Error{tc.want}, errs)
		})
	}
}
