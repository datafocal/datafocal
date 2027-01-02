package alert

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/datafocal/datafocal/internal/catalog"
	"github.com/datafocal/datafocal/internal/definitions"
	"github.com/datafocal/datafocal/internal/selector"
	"github.com/datafocal/datafocal/internal/slo"
	"github.com/datafocal/datafocal/internal/storage"
)

// Default timing parameters.
const (
	DefaultEvalInterval   = time.Minute
	DefaultRetryBackoff   = time.Minute
	DefaultHTTPTimeout    = 10 * time.Second
	DefaultSendRetries    = 2
	DefaultSendRetryDelay = 250 * time.Millisecond
	statusCacheTTL        = 5 * time.Second
	maxTopGroups          = 5
	untrackedGroup        = "untracked"
)

// Engine evaluates alert policies and standalone rules, deduplicates and delivers
// notifications, and reports alert and delivery health.
type Engine interface {
	Evaluate(ctx context.Context) error
	Status(ctx context.Context) (Snapshot, error)
	TestTarget(ctx context.Context, name string) (TestResult, error)
	Metrics() Metrics
}

// RuleSeries is one evaluated series value returned by QueryFunc for a standalone AlertRule.
type RuleSeries struct {
	Group string
	Value *float64
}

// QueryFunc evaluates a standalone AlertRule's LogQL metric query over w at snapshot.
type QueryFunc func(ctx context.Context, query string, w selector.Window, snapshot string) ([]RuleSeries, error)

// Deps are the packages Engine reads from.
type Deps struct {
	Store   storage.Store
	Catalog catalog.Catalog
	SLOs    slo.Store
	Query   QueryFunc
}

// Config configures alert evaluation, secret resolution, deduplication, and HTTP delivery.
type Config struct {
	Tenant         string
	ExternalURL    string
	SecretsDir     string
	Secrets        map[string]string
	EvalInterval   time.Duration
	RetryBackoff   time.Duration
	SendRetries    int
	SendRetryDelay time.Duration
	HTTPClient     *http.Client
	Now            func() time.Time
	Disabled       bool
}

type engine struct {
	deps    Deps
	cfg     Config
	state   stateStore
	secrets secretResolver
	sender  sender

	mu        sync.Mutex
	cached    Snapshot
	cachedAt  time.Time
	hasCached bool

	deliveries     atomic.Int64
	deliveryErrors atomic.Int64
}

// New constructs an Engine wired to deps and cfg.
func New(deps Deps, cfg Config) Engine {
	cfg.EvalInterval = cmp.Or(cfg.EvalInterval, DefaultEvalInterval)
	cfg.RetryBackoff = cmp.Or(cfg.RetryBackoff, DefaultRetryBackoff)
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: DefaultHTTPTimeout}
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.SendRetries == 0 && cfg.SendRetryDelay == 0 {
		cfg.SendRetries = DefaultSendRetries
		cfg.SendRetryDelay = DefaultSendRetryDelay
	}
	secrets := secretResolver{dir: cfg.SecretsDir, inline: cfg.Secrets}
	return &engine{
		deps:    deps,
		cfg:     cfg,
		state:   newStateStore(deps.Store, cfg.Tenant),
		secrets: secrets,
		sender: sender{
			client:      cfg.HTTPClient,
			secrets:     secrets,
			externalURL: cfg.ExternalURL,
			retries:     cfg.SendRetries,
			retryDelay:  cfg.SendRetryDelay,
		},
	}
}

func (e *engine) Metrics() Metrics {
	return Metrics{
		Deliveries:     e.deliveries.Load(),
		DeliveryErrors: e.deliveryErrors.Load(),
	}
}

// Evaluate evaluates SLO alert policies and standalone AlertRules, delivers due
// notifications under S3-backed deduplication, and saves shared status.
func (e *engine) Evaluate(ctx context.Context) error {
	if e.deps.SLOs == nil || e.deps.Catalog == nil {
		return nil
	}
	targets := e.deps.SLOs.Targets()
	rules := e.deps.SLOs.AlertRules()
	sloDefs := e.deps.SLOs.Definitions()
	if len(targets) == 0 && len(rules) == 0 && !hasTargetedPolicy(sloDefs) {
		return nil
	}

	now := e.cfg.Now().UTC()
	slot := now.Truncate(e.cfg.EvalInterval).Unix()
	claimed, err := e.state.claimSlot(ctx, slot, now)
	if err != nil {
		return err
	}
	if !claimed {
		if snap, ok, err := e.state.loadStatus(ctx); err == nil && ok {
			e.setCached(snap, now)
		}
		return nil
	}

	prior, _, err := e.state.loadStatus(ctx)
	if err != nil {
		return err
	}
	snap, err := e.evaluateAll(ctx, now, targets, sloDefs, rules, prior)
	if err != nil {
		return err
	}
	if err := e.state.saveStatus(ctx, snap); err != nil {
		return err
	}
	e.setCached(snap, now)
	return nil
}

func (e *engine) evaluateAll(
	ctx context.Context,
	now time.Time,
	targets []definitions.NotificationTarget,
	sloDefs []definitions.SLO,
	rules []definitions.AlertRule,
	prior Snapshot,
) (Snapshot, error) {
	v, err := e.deps.Catalog.Version(ctx)
	if err != nil {
		return Snapshot{}, fmt.Errorf("alert: catalog version: %w", err)
	}
	sloStatuses, _, err := e.deps.SLOs.List(ctx, v)
	if err != nil {
		return Snapshot{}, fmt.Errorf("alert: list slos: %w", err)
	}

	priorAlerts := indexAlerts(prior.Alerts)
	targetMap, targetHealth := e.initTargetHealth(targets, prior.Targets)

	var evaluated []evaluatedAlert
	evaluated = append(evaluated, evaluateSLOs(sloDefs, sloStatuses, now.Truncate(time.Minute), priorAlerts)...)
	evaluated = append(evaluated, e.evaluateRules(ctx, rules, v, now, priorAlerts)...)

	cycle := &deliveryCycle{
		now:          now,
		prior:        priorAlerts,
		targetMap:    targetMap,
		targetHealth: targetHealth,
		batchGroups:  collectFiringBatches(evaluated),
		batchSent:    map[string]TargetDelivery{},
	}
	alerts := e.deliverAll(ctx, evaluated, cycle)
	snap := Snapshot{
		EvaluatedAt: now,
		Alerts:      alerts,
		Targets:     valuesSlice(targetHealth),
	}
	sortSnapshot(&snap)
	return snap, nil
}

// Status returns the latest alert and target health snapshot, merging live target
// configuration so newly added targets surface secret errors immediately.
func (e *engine) Status(ctx context.Context) (Snapshot, error) {
	now := e.cfg.Now().UTC()
	snap := e.loadFreshStatus(ctx, now)
	if e.deps.SLOs == nil {
		sortSnapshot(&snap)
		return snap, nil
	}
	_, health := e.initTargetHealth(e.deps.SLOs.Targets(), snap.Targets)
	snap.Targets = valuesSlice(health)
	sortSnapshot(&snap)
	return snap, nil
}

func (e *engine) loadFreshStatus(ctx context.Context, now time.Time) Snapshot {
	e.mu.Lock()
	cached, hasCached, cachedAt := e.cached, e.hasCached, e.cachedAt
	e.mu.Unlock()
	if hasCached && now.Sub(cachedAt) < statusCacheTTL {
		return cloneSnapshot(cached)
	}
	if loaded, ok, err := e.state.loadStatus(ctx); err == nil && ok {
		e.setCached(loaded, now)
		return cloneSnapshot(loaded)
	}
	if hasCached {
		return cloneSnapshot(cached)
	}
	return Snapshot{}
}

// TestTarget validates secret binding and sends a synthetic test notification to name.
func (e *engine) TestTarget(ctx context.Context, name string) (TestResult, error) {
	if e.deps.SLOs == nil {
		return TestResult{}, fmt.Errorf("alert target %q not found", name)
	}
	var target *definitions.NotificationTarget
	for _, t := range e.deps.SLOs.Targets() {
		if t.Name == name {
			copy := t
			target = &copy
			break
		}
	}
	if target == nil {
		return TestResult{}, fmt.Errorf("alert target %q not found", name)
	}

	start := e.cfg.Now()
	now := start.UTC()
	testAlert := AlertStatus{
		Fingerprint: fingerprint("test", name),
		Source:      SourceRule,
		Name:        "datafocal-test",
		Severity:    severityInfo,
		State:       StateFiring,
		Since:       &now,
		Summary:     fmt.Sprintf("DataFocal test notification for target %s", name),
		Targets:     []string{name},
	}
	code, err := e.sender.send(ctx, *target, notification{Event: eventFiring, Alert: testAlert, At: now})
	res := TestResult{
		Target:     name,
		Kind:       target.Kind,
		OK:         err == nil,
		StatusCode: code,
		DurationMS: max(e.cfg.Now().Sub(start).Milliseconds(), 0),
	}
	if err != nil {
		res.Error = err.Error()
		slog.Default().WarnContext(ctx, "test alert target failed", "target", name, "kind", target.Kind, "status", code, "error", err)
	} else {
		slog.Default().InfoContext(ctx, "test alert target delivered", "target", name, "kind", target.Kind, "status", code)
	}
	return res, nil
}

type evaluatedAlert struct {
	alert             AlertStatus
	alertWhenResolved bool
	batchKey          string
}

func evaluateSLOs(defs []definitions.SLO, statuses []slo.Status, at time.Time, prior map[string]AlertStatus) []evaluatedAlert {
	byName := map[string]slo.Status{}
	for _, st := range statuses {
		byName[st.Name] = st
	}
	var out []evaluatedAlert
	for _, def := range defs {
		st, ok := byName[def.Name]
		if !ok || def.Unbound {
			continue
		}
		out = append(out, evaluateOneSLO(def, st, at, prior)...)
	}
	return out
}

type sloPolicyCtx struct {
	def   definitions.SLO
	p     definitions.Policy
	at    time.Time
	prior map[string]AlertStatus
}

func evaluateOneSLO(def definitions.SLO, st slo.Status, at time.Time, prior map[string]AlertStatus) []evaluatedAlert {
	scope := cmp.Or(def.AlertScope, definitions.AlertScopeOverall)
	top := topBurningGroups(st.Groups)
	var out []evaluatedAlert
	for _, p := range def.Policies {
		if len(p.Targets) == 0 {
			continue
		}
		pctx := sloPolicyCtx{def: def, p: p, at: at, prior: prior}
		overallFiring := map[string]bool{}
		if scope == definitions.AlertScopeOverall || scope == definitions.AlertScopeBoth {
			for _, ev := range pctx.alertsFor(st, "", top) {
				overallFiring[ev.alert.Condition] = ev.alert.State == StateFiring
				out = append(out, ev)
			}
		}
		if scope == definitions.AlertScopePerGroup || scope == definitions.AlertScopeBoth {
			out = append(out, pctx.groupedAlerts(st, scope, overallFiring)...)
		}
	}
	return out
}

func (c sloPolicyCtx) groupedAlerts(st slo.Status, scope string, overallFiring map[string]bool) []evaluatedAlert {
	var out []evaluatedAlert
	seen := map[string]bool{}
	for _, g := range st.Groups {
		if g.Group == "" || g.Group == untrackedGroup {
			continue
		}
		for _, ev := range c.alertsFor(g, g.Group, nil) {
			if scope == definitions.AlertScopeBoth && overallFiring[ev.alert.Condition] {
				continue
			}
			seen[ev.alert.Fingerprint] = true
			ev.batchKey = c.def.Name + "\x00" + c.p.Name + "\x00" + ev.alert.Condition
			out = append(out, ev)
		}
	}
	return append(out, c.vanishedGroupAlerts(scope, overallFiring, seen)...)
}

func (c sloPolicyCtx) vanishedGroupAlerts(scope string, overallFiring, seen map[string]bool) []evaluatedAlert {
	var out []evaluatedAlert
	for _, prev := range sortedPrior(c.prior) {
		if prev.Source != SourceSLO || prev.Name != c.def.Name || prev.Policy != c.p.Name || prev.Group == "" || seen[prev.Fingerprint] || prev.State != StateFiring {
			continue
		}
		if scope == definitions.AlertScopeBoth && overallFiring[prev.Condition] {
			continue
		}
		resolved := prev
		resolved.State = StateOK
		resolved.Since = nil
		resolved.Deliveries = nil
		resolved.Targets = slices.Clone(c.p.Targets)
		out = append(out, evaluatedAlert{alert: resolved, alertWhenResolved: c.p.AlertWhenResolved})
	}
	return out
}

func (c sloPolicyCtx) alertsFor(st slo.Status, group string, top []GroupBurn) []evaluatedAlert {
	var out []evaluatedAlert
	anyFiring := false
	for _, cond := range st.Conditions {
		if cond.Policy != c.p.Name {
			continue
		}
		anyFiring = anyFiring || cond.State == slo.StateFiring
		out = append(out, evaluatedAlert{
			alert: AlertStatus{
				Fingerprint: fingerprint(SourceSLO, c.def.Name, c.p.Name, cond.Name, group),
				Source:      SourceSLO,
				Name:        c.def.Name,
				Policy:      c.p.Name,
				Condition:   cond.Name,
				Service:     c.def.Service,
				Group:       group,
				Severity:    cond.Severity,
				State:       cond.State,
				Since:       cond.Since,
				Value:       cond.BurnRate,
				Threshold:   cond.Threshold,
				Op:          conditionOp(c.p.Conditions, cond.Name),
				TopGroups:   top,
				Targets:     slices.Clone(c.p.Targets),
			},
			alertWhenResolved: c.p.AlertWhenResolved,
		})
	}
	if ev, ok := c.noDataAlert(st, group, top, anyFiring); ok {
		out = append(out, ev)
	}
	return out
}

func (c sloPolicyCtx) noDataAlert(st slo.Status, group string, top []GroupBurn, anyFiring bool) (evaluatedAlert, bool) {
	if !c.p.AlertWhenNoData {
		return evaluatedAlert{}, false
	}
	fp := fingerprint(SourceSLO, c.def.Name, c.p.Name, StateNoData, group)
	prev := c.prior[fp]
	firingNoData := st.State == slo.StateFiring && !anyFiring
	if !firingNoData && prev.State != StateFiring {
		return evaluatedAlert{}, false
	}
	a := AlertStatus{
		Fingerprint: fp,
		Source:      SourceSLO,
		Name:        c.def.Name,
		Policy:      c.p.Name,
		Condition:   StateNoData,
		Service:     c.def.Service,
		Group:       group,
		Severity:    "warning",
		State:       StateOK,
		Summary:     fmt.Sprintf("SLO %s has no data", c.def.Name),
		TopGroups:   top,
		Targets:     slices.Clone(c.p.Targets),
	}
	if firingNoData {
		since := c.at
		if prev.State == StateFiring && prev.Since != nil {
			since = *prev.Since
		}
		a.State = StateFiring
		a.Since = &since
	}
	return evaluatedAlert{alert: a, alertWhenResolved: c.p.AlertWhenResolved}, true
}

func conditionOp(conds []definitions.Condition, name string) string {
	for _, c := range conds {
		if c.Name == name && c.Op != "" {
			return c.Op
		}
	}
	return "gte"
}

func topBurningGroups(groups []slo.Status) []GroupBurn {
	var candidates []GroupBurn
	for _, g := range groups {
		if g.Group == "" || g.Group == untrackedGroup {
			continue
		}
		if g.State != slo.StateFiring && !g.Pending && (g.BurnRate1h == nil || *g.BurnRate1h <= 1) {
			continue
		}
		candidates = append(candidates, GroupBurn{Group: g.Group, State: g.State, BurnRate: g.BurnRate1h})
	}
	slices.SortFunc(candidates, compareGroupBurn)
	if len(candidates) > maxTopGroups {
		candidates = candidates[:maxTopGroups]
	}
	return candidates
}

func (e *engine) evaluateRules(
	ctx context.Context,
	rules []definitions.AlertRule,
	v catalog.Version,
	now time.Time,
	prior map[string]AlertStatus,
) []evaluatedAlert {
	if len(rules) == 0 || e.deps.Query == nil {
		return nil
	}
	at := now.Truncate(time.Minute)
	var out []evaluatedAlert
	for _, r := range rules {
		w := selector.Window{From: at.Add(-r.Window), To: at}
		series, err := e.deps.Query(ctx, r.Query, w, string(v))
		if err != nil {
			slog.Default().WarnContext(ctx, "evaluate alert rule failed", "rule", r.Name, "error", err)
			continue
		}
		out = append(out, evalRuleSeries(r, series, at, prior)...)
	}
	return out
}

func evalRuleSeries(r definitions.AlertRule, series []RuleSeries, at time.Time, prior map[string]AlertStatus) []evaluatedAlert {
	var out []evaluatedAlert
	seen := map[string]bool{}
	for _, s := range series {
		fp := fingerprint(SourceRule, r.Name, s.Group)
		seen[fp] = true
		out = append(out, buildRuleAlert(r, fp, s.Group, s.Value, at, prior[fp]))
	}
	// Evaluate previously active groups that disappeared from the query result so they resolve
	// (or remain firing if noDataState is firing).
	for _, prev := range sortedPrior(prior) {
		if prev.Source != SourceRule || prev.Name != r.Name || seen[prev.Fingerprint] {
			continue
		}
		if prev.State != StateFiring && prev.State != StatePending {
			continue
		}
		seen[prev.Fingerprint] = true
		out = append(out, buildRuleAlert(r, prev.Fingerprint, prev.Group, nil, at, prev))
	}
	if len(out) == 0 {
		fp := fingerprint(SourceRule, r.Name, "")
		out = append(out, buildRuleAlert(r, fp, "", nil, at, prior[fp]))
	}
	return out
}

func buildRuleAlert(r definitions.AlertRule, fp, group string, val *float64, at time.Time, prev AlertStatus) evaluatedAlert {
	state, since, pendingSince := decideRuleState(r, val, at, prev)
	summary := r.Description
	if summary == "" && r.Annotations != nil {
		summary = r.Annotations["summary"]
	}
	return evaluatedAlert{
		alert: AlertStatus{
			Fingerprint:  fp,
			Source:       SourceRule,
			Name:         r.Name,
			Group:        group,
			Severity:     r.Severity,
			State:        state,
			Since:        since,
			PendingSince: pendingSince,
			Value:        val,
			Threshold:    r.Threshold,
			Op:           r.Op,
			Summary:      summary,
			Query:        r.Query,
			RunbookURL:   r.RunbookURL,
			Labels:       r.Labels,
			Annotations:  r.Annotations,
			Targets:      slices.Clone(r.Targets),
		},
		alertWhenResolved: r.AlertWhenResolved,
	}
}

func decideRuleState(r definitions.AlertRule, val *float64, at time.Time, prev AlertStatus) (state string, since, pending *time.Time) {
	if val == nil {
		if r.NoDataState == definitions.NoDataFiring {
			if prev.State == StateFiring && prev.Since != nil {
				return StateFiring, prev.Since, nil
			}
			return StateFiring, &at, nil
		}
		return r.NoDataState, nil, nil
	}
	if !meetsOp(r.Op, *val, r.Threshold) {
		return StateOK, nil, nil
	}
	if prev.State == StateFiring && prev.Since != nil {
		return StateFiring, prev.Since, nil
	}
	if r.For <= 0 {
		return StateFiring, &at, nil
	}
	began := at
	if prev.State == StatePending && prev.PendingSince != nil {
		began = *prev.PendingSince
	}
	if at.Sub(began) >= r.For {
		fired := began.Add(r.For)
		return StateFiring, &fired, nil
	}
	return StatePending, nil, &began
}

type deliveryCycle struct {
	now          time.Time
	prior        map[string]AlertStatus
	targetMap    map[string]definitions.NotificationTarget
	targetHealth map[string]*TargetStatus
	batchGroups  map[string][]GroupBurn
	batchSent    map[string]TargetDelivery
}

func (e *engine) deliverAll(ctx context.Context, evaluated []evaluatedAlert, c *deliveryCycle) []AlertStatus {
	out := make([]AlertStatus, 0, len(evaluated))
	for _, ev := range evaluated {
		a := ev.alert
		prev := c.prior[a.Fingerprint]
		prevDeliv := indexDeliveries(prev.Deliveries)
		for _, tName := range a.Targets {
			a.Deliveries = append(a.Deliveries, e.deliverTarget(ctx, ev, prev, prevDeliv[tName], tName, c))
		}
		out = append(out, a)
	}
	return out
}

func (e *engine) deliverTarget(
	ctx context.Context,
	ev evaluatedAlert,
	prev AlertStatus,
	prevTD TargetDelivery,
	tName string,
	c *deliveryCycle,
) TargetDelivery {
	t, ok := c.targetMap[tName]
	if !ok {
		return TargetDelivery{Target: tName, Status: DeliveryMisconfigured, LastError: fmt.Sprintf("unknown target %q", tName)}
	}
	th := c.targetHealth[tName]
	if th != nil && th.MissingSecret {
		return TargetDelivery{
			Target: tName, Kind: t.Kind, Status: DeliveryMisconfigured,
			LastAttemptAt: &c.now, LastError: th.LastError,
		}
	}
	if e.cfg.Disabled {
		return carryDelivery(prevTD, t)
	}

	plan := planDelivery(ev, prev, prevTD, t, c.now, e.cfg.RetryBackoff)
	if !plan.send {
		return carryDelivery(prevTD, t)
	}

	// Collapse multi-group per-group fires on non-Alertmanager targets into one summary send.
	if ev.batchKey != "" && t.Kind != definitions.TargetAlertmanager && plan.event == eventFiring && len(c.batchGroups[ev.batchKey]) > 1 {
		bKey := ev.batchKey + "\x00" + tName
		if cached, done := c.batchSent[bKey]; done {
			return cached
		}
		td := e.executeDelivery(ctx, batchAlert(ev.alert, c.batchGroups[ev.batchKey]), t, plan, prevTD, c)
		c.batchSent[bKey] = td
		return td
	}
	return e.executeDelivery(ctx, ev.alert, t, plan, prevTD, c)
}

type deliveryPlan struct {
	send    bool
	event   string
	kind    string
	sinceMs int64
	seq     int64
	bucket  int64
}

func planDelivery(ev evaluatedAlert, prev AlertStatus, prevTD TargetDelivery, t definitions.NotificationTarget, now time.Time, backoff time.Duration) deliveryPlan {
	if ev.alert.State == StateFiring {
		return planFiringDelivery(ev.alert, prevTD, t, now, backoff)
	}
	return planResolvedDelivery(ev, prev, now)
}

func planFiringDelivery(a AlertStatus, prevTD TargetDelivery, t definitions.NotificationTarget, now time.Time, backoff time.Duration) deliveryPlan {
	since := now
	if a.Since != nil {
		since = *a.Since
	}
	sinceMs := since.UnixMilli()
	rep := repeatIntervalOf(t)
	var bucket int64
	if rep > 0 {
		bucket = now.Unix() / int64(rep.Seconds())
	}
	if prevTD.LastSentSince != nil && prevTD.LastSentSince.UnixMilli() == sinceMs {
		if rep > 0 && bucket != prevTD.LastSentBucket {
			return deliveryPlan{send: true, event: eventFiring, kind: "notify", sinceMs: sinceMs, seq: bucket, bucket: bucket}
		}
		return deliveryPlan{}
	}
	if prevTD.Status == DeliveryFailing && prevTD.LastAttemptAt != nil {
		wait := backoff * time.Duration(min(prevTD.ConsecutiveFailures, 10))
		if now.Sub(*prevTD.LastAttemptAt) < wait {
			return deliveryPlan{}
		}
		return deliveryPlan{send: true, event: eventFiring, kind: "retry", sinceMs: sinceMs, seq: int64(prevTD.ConsecutiveFailures), bucket: bucket}
	}
	return deliveryPlan{send: true, event: eventFiring, kind: eventFiring, sinceMs: sinceMs, seq: 0, bucket: bucket}
}

func planResolvedDelivery(ev evaluatedAlert, prev AlertStatus, now time.Time) deliveryPlan {
	if prev.State != StateFiring || !ev.alertWhenResolved {
		return deliveryPlan{}
	}
	sinceMs := now.UnixMilli()
	if prev.Since != nil {
		sinceMs = prev.Since.UnixMilli()
	}
	return deliveryPlan{send: true, event: eventResolved, kind: eventResolved, sinceMs: sinceMs, seq: 0}
}

func (e *engine) executeDelivery(
	ctx context.Context,
	a AlertStatus,
	t definitions.NotificationTarget,
	plan deliveryPlan,
	prevTD TargetDelivery,
	c *deliveryCycle,
) TargetDelivery {
	claim := deliveryClaim{fp: a.Fingerprint, target: t.Name, kind: plan.kind, sinceMs: plan.sinceMs, seq: plan.seq}
	claimed, err := e.state.claimDelivery(ctx, claim, c.now)
	if err != nil {
		slog.Default().WarnContext(ctx, "claim alert delivery failed", "alert", a.Name, "target", t.Name, "error", err)
		return carryDelivery(prevTD, t)
	}
	if !claimed {
		return carryDelivery(prevTD, t)
	}

	e.deliveries.Add(1)
	code, sendErr := e.sender.send(ctx, t, notification{Event: plan.event, Alert: a, At: c.now})
	th := c.targetHealth[t.Name]
	td := TargetDelivery{Target: t.Name, Kind: t.Kind, LastAttemptAt: &c.now, LastSuccessAt: prevTD.LastSuccessAt}
	if sendErr != nil {
		e.deliveryErrors.Add(1)
		td.Status = DeliveryFailing
		td.LastError = sendErr.Error()
		td.ConsecutiveFailures = prevTD.ConsecutiveFailures + 1
		td.LastSentSince = prevTD.LastSentSince
		td.LastSentBucket = prevTD.LastSentBucket
		recordTargetFailure(th, c.now, sendErr.Error())
		slog.Default().WarnContext(ctx, "alert delivery failed",
			"alert", a.Name, "source", a.Source, "group", a.Group, "event", plan.event,
			"target", t.Name, "kind", t.Kind, "status", code, "error", sendErr)
		return td
	}

	td.Status = DeliveryDelivered
	td.LastSuccessAt = &c.now
	since := time.UnixMilli(plan.sinceMs).UTC()
	if plan.event == eventFiring {
		td.LastSentSince = &since
		td.LastSentBucket = plan.bucket
	}
	recordTargetSuccess(th, c.now)
	slog.Default().InfoContext(ctx, "alert delivered",
		"alert", a.Name, "source", a.Source, "group", a.Group, "event", plan.event,
		"target", t.Name, "kind", t.Kind, "status", code)
	return td
}

func (e *engine) initTargetHealth(targets []definitions.NotificationTarget, prior []TargetStatus) (map[string]definitions.NotificationTarget, map[string]*TargetStatus) {
	prevByName := map[string]TargetStatus{}
	for _, p := range prior {
		prevByName[p.Name] = p
	}
	tMap := make(map[string]definitions.NotificationTarget, len(targets))
	health := make(map[string]*TargetStatus, len(targets))
	for _, t := range targets {
		tMap[t.Name] = t
		ts := TargetStatus{
			Name: t.Name, DisplayName: t.DisplayName, Kind: t.Kind,
			Status: TargetOK, SecretRef: t.SecretRef,
		}
		if prev, ok := prevByName[t.Name]; ok {
			ts.LastAttemptAt = prev.LastAttemptAt
			ts.LastSuccessAt = prev.LastSuccessAt
			ts.LastError = prev.LastError
			ts.ConsecutiveFailures = prev.ConsecutiveFailures
			if prev.ConsecutiveFailures > 0 {
				ts.Status = TargetFailing
			}
		}
		if err := e.checkTargetSecrets(t); err != nil {
			ts.Status = TargetMisconfigured
			ts.MissingSecret = true
			ts.LastError = err.Error()
		}
		health[t.Name] = &ts
	}
	return tMap, health
}

func (e *engine) checkTargetSecrets(t definitions.NotificationTarget) error {
	if t.SecretRef != "" {
		if _, err := e.secrets.Resolve(t.SecretRef); err != nil {
			return err
		}
	}
	if t.SigningSecretRef != "" {
		if _, err := e.secrets.Resolve(t.SigningSecretRef); err != nil {
			return err
		}
	}
	return nil
}

func (e *engine) setCached(snap Snapshot, at time.Time) {
	e.mu.Lock()
	e.cached, e.cachedAt, e.hasCached = cloneSnapshot(snap), at, true
	e.mu.Unlock()
}

func repeatIntervalOf(t definitions.NotificationTarget) time.Duration {
	if t.RepeatInterval > 0 {
		return t.RepeatInterval
	}
	switch t.Kind {
	case definitions.TargetAlertmanager:
		return time.Minute
	case definitions.TargetSlack, definitions.TargetWebhook:
		return 4 * time.Hour
	default:
		return 0
	}
}

func recordTargetFailure(th *TargetStatus, now time.Time, errMsg string) {
	if th == nil {
		return
	}
	th.Status = TargetFailing
	th.LastAttemptAt = &now
	th.LastError = errMsg
	th.ConsecutiveFailures++
}

func recordTargetSuccess(th *TargetStatus, now time.Time) {
	if th == nil {
		return
	}
	th.Status = TargetOK
	th.LastAttemptAt = &now
	th.LastSuccessAt = &now
	th.LastError = ""
	th.ConsecutiveFailures = 0
}

func carryDelivery(prev TargetDelivery, t definitions.NotificationTarget) TargetDelivery {
	if prev.Target == "" {
		return TargetDelivery{Target: t.Name, Kind: t.Kind, Status: DeliveryPending}
	}
	prev.Kind = t.Kind
	return prev
}

func collectFiringBatches(evaluated []evaluatedAlert) map[string][]GroupBurn {
	batches := map[string][]GroupBurn{}
	for _, ev := range evaluated {
		if ev.batchKey != "" && ev.alert.State == StateFiring {
			batches[ev.batchKey] = append(batches[ev.batchKey], GroupBurn{
				Group:    ev.alert.Group,
				State:    ev.alert.State,
				BurnRate: ev.alert.Value,
			})
		}
	}
	for k, groups := range batches {
		slices.SortFunc(groups, compareGroupBurn)
		batches[k] = groups
	}
	return batches
}

func compareGroupBurn(a, b GroupBurn) int {
	av, bv := -1.0, -1.0
	if a.BurnRate != nil {
		av = *a.BurnRate
	}
	if b.BurnRate != nil {
		bv = *b.BurnRate
	}
	return cmp.Or(cmp.Compare(bv, av), strings.Compare(a.Group, b.Group))
}

func batchAlert(a AlertStatus, groups []GroupBurn) AlertStatus {
	top := groups
	if len(top) > maxTopGroups {
		top = top[:maxTopGroups]
	}
	parts := make([]string, 0, len(top))
	for _, g := range top {
		if g.BurnRate != nil {
			parts = append(parts, fmt.Sprintf("%s (%.1f×)", g.Group, *g.BurnRate))
		} else {
			parts = append(parts, g.Group)
		}
	}
	a.Fingerprint = fingerprint(SourceSLO, a.Name, a.Policy, a.Condition, "batch")
	a.Group = ""
	a.TopGroups = slices.Clone(top)
	a.Summary = fmt.Sprintf("%s: %d groups firing — %s", alertTitle(AlertStatus{Name: a.Name, Condition: a.Condition}), len(groups), strings.Join(parts, ", "))
	return a
}

func sortedPrior(prior map[string]AlertStatus) []AlertStatus {
	out := make([]AlertStatus, 0, len(prior))
	for _, a := range prior {
		out = append(out, a)
	}
	slices.SortFunc(out, func(a, b AlertStatus) int { return strings.Compare(a.Fingerprint, b.Fingerprint) })
	return out
}

func hasTargetedPolicy(defs []definitions.SLO) bool {
	for _, d := range defs {
		for _, p := range d.Policies {
			if len(p.Targets) > 0 {
				return true
			}
		}
	}
	return false
}

func meetsOp(op string, v, threshold float64) bool {
	switch op {
	case "lt":
		return v < threshold
	case "lte":
		return v <= threshold
	case "gt":
		return v > threshold
	case "gte":
		return v >= threshold
	case "eq":
		return v == threshold
	case "ne":
		return v != threshold
	default:
		return false
	}
}

func indexAlerts(alerts []AlertStatus) map[string]AlertStatus {
	out := make(map[string]AlertStatus, len(alerts))
	for _, a := range alerts {
		out[a.Fingerprint] = a
	}
	return out
}

func indexDeliveries(ds []TargetDelivery) map[string]TargetDelivery {
	out := make(map[string]TargetDelivery, len(ds))
	for _, d := range ds {
		out[d.Target] = d
	}
	return out
}

func valuesSlice(m map[string]*TargetStatus) []TargetStatus {
	out := make([]TargetStatus, 0, len(m))
	for _, v := range m {
		out = append(out, *v)
	}
	return out
}

func cloneSnapshot(s Snapshot) Snapshot {
	out := s
	out.Alerts = slices.Clone(s.Alerts)
	for i := range out.Alerts {
		out.Alerts[i].Deliveries = slices.Clone(out.Alerts[i].Deliveries)
		out.Alerts[i].Targets = slices.Clone(out.Alerts[i].Targets)
		out.Alerts[i].TopGroups = slices.Clone(out.Alerts[i].TopGroups)
	}
	out.Targets = slices.Clone(s.Targets)
	return out
}
