package tools

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/datafocal/datafocal/internal/alert"
	"github.com/datafocal/datafocal/internal/query"
	"github.com/datafocal/datafocal/internal/slo"
)

// ListAlertsRequest asks for evaluated alerts and notification target health, filtered by
// state, source, target, delivery failures or substring query.
type ListAlertsRequest struct {
	State       string `json:"state,omitempty" jsonschema:"ok|pending|firing|no_data"`
	Source      string `json:"source,omitempty" jsonschema:"slo|rule"`
	Target      string `json:"target,omitempty"`
	FailingOnly bool   `json:"failing_only,omitempty" jsonschema:"return only alerts with failing or misconfigured deliveries"`
	Query       string `json:"query,omitempty" jsonschema:"text the alert's name, service, group or condition contains, ignoring case"`
}

// ListAlertsResponse is the evaluated alerts, target health and delivery error count.
type ListAlertsResponse struct {
	Alerts         []alert.AlertStatus  `json:"alerts"`
	Targets        []alert.TargetStatus `json:"targets"`
	DeliveryErrors int                  `json:"delivery_errors"`
	EvaluatedAt    time.Time            `json:"evaluated_at,omitzero"`
	Writable       bool                 `json:"writable"`
}

// TestAlertTargetRequest sends a synthetic test notification to the named AlertNotificationTarget.
type TestAlertTargetRequest struct {
	Target string `json:"target" jsonschema:"name of the AlertNotificationTarget to test"`
}

// TestAlertTargetResponse carries the target delivery test outcome.
type TestAlertTargetResponse struct {
	Result alert.TestResult `json:"result"`
}

func (req ListAlertsRequest) matches(a alert.AlertStatus) bool {
	if req.State != "" && a.State != req.State {
		return false
	}
	if req.Source != "" && a.Source != req.Source {
		return false
	}
	if req.Target != "" && !slices.Contains(a.Targets, req.Target) {
		return false
	}
	if req.FailingOnly && !hasFailingDelivery(a.Deliveries) {
		return false
	}
	if q := strings.ToLower(req.Query); q != "" {
		return strings.Contains(strings.ToLower(a.Name), q) ||
			strings.Contains(strings.ToLower(a.Service), q) ||
			strings.Contains(strings.ToLower(a.Group), q) ||
			strings.Contains(strings.ToLower(a.Condition), q)
	}
	return true
}

func hasFailingDelivery(ds []alert.TargetDelivery) bool {
	return slices.ContainsFunc(ds, func(d alert.TargetDelivery) bool {
		return d.Status == alert.DeliveryFailing || d.Status == alert.DeliveryMisconfigured
	})
}

func (t toolSet) ListAlerts(ctx context.Context, req ListAlertsRequest) (query.Envelope[ListAlertsResponse], error) {
	const tool = "list_alerts"
	if req.State != "" && !slices.Contains(alert.AlertStates, req.State) {
		return query.Envelope[ListAlertsResponse]{}, query.Invalidf("%s: state %q is not one of %v", tool, req.State, alert.AlertStates)
	}
	if req.Source != "" && !slices.Contains(alert.AlertSources, req.Source) {
		return query.Envelope[ListAlertsResponse]{}, query.Invalidf("%s: source %q is not one of %v", tool, req.Source, alert.AlertSources)
	}
	snap, err := t.resolveSnapshot(ctx, nil, tool, "")
	if err != nil {
		return query.Envelope[ListAlertsResponse]{}, err
	}
	resp := ListAlertsResponse{
		Alerts:   []alert.AlertStatus{},
		Targets:  []alert.TargetStatus{},
		Writable: t.SLOs != nil && t.SLOs.Writable(),
	}
	if err := t.fillAlerts(ctx, req, &resp); err != nil {
		return query.Envelope[ListAlertsResponse]{}, err
	}
	return sloEnvelope(snap, t.definitionsVersion(), 1, resp), nil
}

func (t toolSet) fillAlerts(ctx context.Context, req ListAlertsRequest, resp *ListAlertsResponse) error {
	if t.Alerts == nil {
		return nil
	}
	st, err := t.Alerts.Status(ctx)
	if err != nil {
		return err
	}
	for _, a := range st.Alerts {
		if req.matches(a) {
			resp.Alerts = append(resp.Alerts, a)
		}
	}
	if len(st.Targets) > 0 {
		resp.Targets = st.Targets
	}
	resp.DeliveryErrors = st.DeliveryErrors
	resp.EvaluatedAt = st.EvaluatedAt
	return nil
}

func (t toolSet) definitionsVersion() string {
	if t.SLOs == nil {
		return ""
	}
	return t.SLOs.Version()
}

func (t toolSet) TestAlertTarget(ctx context.Context, req TestAlertTargetRequest) (query.Envelope[TestAlertTargetResponse], error) {
	const tool = "test_alert_target"
	if strings.TrimSpace(req.Target) == "" {
		return query.Envelope[TestAlertTargetResponse]{}, query.Invalidf("%s: target is required", tool)
	}
	snap, err := t.resolveSnapshot(ctx, nil, tool, "")
	if err != nil {
		return query.Envelope[TestAlertTargetResponse]{}, err
	}
	if t.Alerts == nil {
		return query.Envelope[TestAlertTargetResponse]{}, query.Invalidf("%s: alert target %q not found", tool, req.Target)
	}
	res, err := t.Alerts.TestTarget(ctx, req.Target)
	if err != nil {
		return query.Envelope[TestAlertTargetResponse]{}, query.Invalidf("%s: %v", tool, err)
	}
	version := ""
	if t.SLOs != nil {
		version = t.SLOs.Version()
	}
	return sloEnvelope(snap, version, 1, TestAlertTargetResponse{Result: res}), nil
}

// attachListDeliveries enriches list_slos with shared delivery errors and per-condition state.
func (t toolSet) attachListDeliveries(ctx context.Context, resp *ListSLOsResponse) {
	if t.Alerts == nil {
		return
	}
	alertSnap, err := t.Alerts.Status(ctx)
	if err != nil {
		return
	}
	resp.DeliveryErrors = alertSnap.DeliveryErrors
	for i := range resp.SLOs {
		attachSLODeliveries(&resp.SLOs[i], alertSnap.Alerts)
	}
}

// attachSLODeliveries enriches an SLO status and its groups with shared alert delivery state.
func attachSLODeliveries(st *slo.Status, alerts []alert.AlertStatus) {
	if len(alerts) == 0 {
		return
	}
	attachCondDeliveries(st.Name, st.Group, st.Conditions, alerts)
	for i := range st.Groups {
		attachCondDeliveries(st.Name, st.Groups[i].Group, st.Groups[i].Conditions, alerts)
	}
}

func attachCondDeliveries(sloName, group string, conds []slo.ConditionStatus, alerts []alert.AlertStatus) {
	for i := range conds {
		c := &conds[i]
		for _, a := range alerts {
			if a.Source != alert.SourceSLO || a.Name != sloName || a.Policy != c.Policy || a.Condition != c.Name || a.Group != group {
				continue
			}
			c.Deliveries = toConditionDeliveries(a.Deliveries)
			break
		}
	}
}

func toConditionDeliveries(ds []alert.TargetDelivery) []slo.ConditionDelivery {
	if len(ds) == 0 {
		return nil
	}
	out := make([]slo.ConditionDelivery, len(ds))
	for i, d := range ds {
		out[i] = slo.ConditionDelivery{
			Target:              d.Target,
			Kind:                d.Kind,
			Status:              d.Status,
			LastAttemptAt:       d.LastAttemptAt,
			LastSuccessAt:       d.LastSuccessAt,
			LastError:           d.LastError,
			ConsecutiveFailures: d.ConsecutiveFailures,
		}
	}
	return out
}
