package definitions

import (
	"cmp"
	"fmt"
	"maps"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/datafocal/datafocal/internal/selector"
)

// Notification target kinds.
const (
	TargetAlertmanager = "alertmanager"
	TargetWebhook      = "webhook"
	TargetPagerDuty    = "pagerduty"
	TargetSlack        = "slack"
)

// AlertRule no-data states.
const (
	NoDataOK     = "ok"
	NoDataNoData = "no_data"
	NoDataFiring = "firing"
)

// TargetKinds are the supported AlertNotificationTarget target types.
var TargetKinds = []string{TargetAlertmanager, TargetWebhook, TargetPagerDuty, TargetSlack}

// RuleOps are the comparison operators a standalone AlertRule accepts.
var RuleOps = []string{"lt", "lte", "gt", "gte", "eq", "ne"}

// AlertScopes are the datafocal/alert-scope values for grouped SLOs.
var AlertScopes = []string{AlertScopeOverall, AlertScopePerGroup, AlertScopeBoth}

// NotificationTarget is a compiled AlertNotificationTarget, holding only non-secret config
// and references to secrets resolved from the querier's local environment or secret files.
type NotificationTarget struct {
	Name             string            `json:"name"`
	DisplayName      string            `json:"display_name,omitempty"`
	Kind             string            `json:"kind"`
	Description      string            `json:"description,omitempty"`
	URL              string            `json:"url,omitempty"`
	SecretRef        string            `json:"secret_ref,omitempty"`
	SigningSecretRef string            `json:"signing_secret_ref,omitempty"`
	AuthType         string            `json:"auth_type,omitempty"`
	Headers          map[string]string `json:"headers,omitempty"`
	RepeatInterval   time.Duration     `json:"repeat_interval,omitempty"`
}

// AlertRule is a compiled standalone datafocal/v1 AlertRule over a LogQL metric query.
type AlertRule struct {
	Name              string            `json:"name"`
	Title             string            `json:"title"`
	Description       string            `json:"description,omitempty"`
	Severity          string            `json:"severity,omitempty"`
	RunbookURL        string            `json:"runbook_url,omitempty"`
	Query             string            `json:"query"`
	Window            time.Duration     `json:"window"`
	Op                string            `json:"op"`
	Threshold         float64           `json:"threshold"`
	For               time.Duration     `json:"for,omitempty"`
	NoDataState       string            `json:"no_data_state"`
	AlertWhenResolved bool              `json:"alert_when_resolved"`
	Labels            map[string]string `json:"labels,omitempty"`
	Annotations       map[string]string `json:"annotations,omitempty"`
	Targets           []string          `json:"targets,omitempty"`
}

type targetSpec struct {
	Target           string            `json:"target"`
	Description      string            `json:"description"`
	URL              string            `json:"url"`
	SecretRef        string            `json:"secretRef"`
	SigningSecretRef string            `json:"signingSecretRef"`
	AuthType         string            `json:"authType"`
	Headers          map[string]string `json:"headers"`
	RepeatInterval   *duration         `json:"repeatInterval"`
}

type alertRuleSpec struct {
	Description       string            `json:"description"`
	Severity          string            `json:"severity"`
	RunbookURL        string            `json:"runbookUrl"`
	Query             string            `json:"query"`
	Window            duration          `json:"window"`
	Op                string            `json:"op"`
	Threshold         float64           `json:"threshold"`
	For               *duration         `json:"for"`
	NoDataState       string            `json:"noDataState"`
	AlertWhenResolved *bool             `json:"alertWhenResolved"`
	Labels            map[string]string `json:"labels"`
	Annotations       map[string]string `json:"annotations"`
	Targets           []string          `json:"targets"`
}

var (
	secretRefName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)
	// forbiddenSecretKeys are raw credential keys rejected so secrets are never stored in definitions/S3.
	forbiddenSecretKeys = []string{
		"routingkey", "routing_key", "token", "password", "secret",
		"apikey", "api_key", "webhookurl", "webhook_url", "authorization",
	}
	forbiddenHeaders = []string{"authorization", "proxy-authorization", "x-api-key", "cookie"}
)

// alertScopeOf parses the datafocal/alert-scope annotation, defaulting to overall.
func alertScopeOf(text string) (string, *Error) {
	if text == "" {
		return AlertScopeOverall, nil
	}
	if !slices.Contains(AlertScopes, text) {
		return "", invalid("metadata.annotations."+annotationPrefix+"alert-scope", "%q is not one of %v", text, AlertScopes)
	}
	return text, nil
}

// compilePolicyTargets resolves each notification target referenced or inlined on an AlertPolicy.
func compilePolicyTargets(p *Policy, spec policySpec, field string, index map[string]Document) *Error {
	for i, ref := range spec.NotificationTargets {
		tfield := fmt.Sprintf("%s.notificationTargets[%d]", field, i)
		if ref.TargetRef != "" {
			if _, ok := index[kindTarget+"/"+ref.TargetRef]; !ok {
				return invalid(tfield+".targetRef", "names no %s %q", kindTarget, ref.TargetRef)
			}
			p.Targets = append(p.Targets, ref.TargetRef)
			continue
		}
		if ref.Metadata.Name == "" {
			return invalid(tfield, "needs targetRef or an inline AlertNotificationTarget with metadata.name")
		}
		t, err := compileTargetSpec(ref.Metadata, ref.Spec, tfield+".spec")
		if err != nil {
			return err
		}
		p.Targets = append(p.Targets, t.Name)
		p.InlineTargets = append(p.InlineTargets, *t)
	}
	return nil
}

func compileTarget(d Document) (*NotificationTarget, *Error) {
	var doc struct {
		Metadata meta
		Spec     map[string]any
	}
	if err := remarshal(d.Raw, &doc); err != nil {
		return nil, invalid("spec", "%v", err)
	}
	doc.Metadata.Name = d.Name
	return compileTargetSpec(doc.Metadata, doc.Spec, "spec")
}

func compileTargetSpec(m meta, rawSpec map[string]any, field string) (*NotificationTarget, *Error) {
	if err := rejectInlineSecrets(rawSpec, field); err != nil {
		return nil, err
	}
	var spec targetSpec
	if err := remarshal(rawSpec, &spec); err != nil {
		return nil, invalid(field, "%v", err)
	}
	kind := strings.ToLower(strings.TrimSpace(spec.Target))
	if !slices.Contains(TargetKinds, kind) {
		return nil, invalid(field+".target", "%q is not one of %v", spec.Target, TargetKinds)
	}
	if err := validateTargetFields(kind, spec, field); err != nil {
		return nil, err
	}
	t := &NotificationTarget{
		Name:             m.Name,
		DisplayName:      cmp.Or(m.DisplayName, m.Name),
		Kind:             kind,
		Description:      spec.Description,
		URL:              spec.URL,
		SecretRef:        spec.SecretRef,
		SigningSecretRef: spec.SigningSecretRef,
		AuthType:         strings.ToLower(spec.AuthType),
		Headers:          spec.Headers,
	}
	if spec.RepeatInterval != nil {
		d, err := spec.RepeatInterval.spanAt(field + ".repeatInterval")
		if err != nil {
			return nil, err
		}
		t.RepeatInterval = d
	}
	return t, nil
}

// rejectInlineSecrets refuses raw secret keys in a target spec so credentials never enter S3.
func rejectInlineSecrets(raw map[string]any, field string) *Error {
	for _, k := range slices.Sorted(maps.Keys(raw)) {
		if slices.Contains(forbiddenSecretKeys, strings.ToLower(k)) {
			return invalid(field+"."+k, "inline secrets are not allowed in definitions; use secretRef instead")
		}
	}
	return nil
}

func validateTargetFields(kind string, spec targetSpec, field string) *Error {
	if err := validateSecretRefs(spec, field); err != nil {
		return err
	}
	if err := validateTargetURL(kind, spec.URL, field+".url"); err != nil {
		return err
	}
	if err := validateTargetHeaders(spec.Headers, field+".headers"); err != nil {
		return err
	}
	if auth := strings.ToLower(spec.AuthType); auth != "" && auth != "bearer" && auth != "basic" {
		return invalid(field+".authType", "%q is not bearer or basic", spec.AuthType)
	}
	return validateTargetKindReqs(kind, spec, field)
}

func validateSecretRefs(spec targetSpec, field string) *Error {
	for _, pair := range [][2]string{{spec.SecretRef, ".secretRef"}, {spec.SigningSecretRef, ".signingSecretRef"}} {
		if pair[0] != "" && !secretRefName.MatchString(pair[0]) {
			return invalid(field+pair[1], "%q is not a valid secret reference name", pair[0])
		}
	}
	return nil
}

func validateTargetURL(kind, rawURL, field string) *Error {
	if rawURL == "" {
		return nil
	}
	if kind == TargetSlack {
		return invalid(field, "slack webhook URLs contain secrets and must be provided via secretRef")
	}
	u, err := url.Parse(rawURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return invalid(field, "%q is not a valid http or https URL", rawURL)
	}
	if u.User != nil {
		return invalid(field, "URL must not embed credentials; use secretRef instead")
	}
	if strings.Contains(strings.ToLower(u.Host), "hooks.slack.com") {
		return invalid(field, "slack webhook URLs contain secrets and must be provided via secretRef")
	}
	return nil
}

func validateTargetHeaders(headers map[string]string, field string) *Error {
	for _, k := range slices.Sorted(maps.Keys(headers)) {
		if slices.Contains(forbiddenHeaders, strings.ToLower(k)) {
			return invalid(field+"."+k, "secret headers are not allowed in definitions; use secretRef instead")
		}
	}
	return nil
}

func validateTargetKindReqs(kind string, spec targetSpec, field string) *Error {
	switch kind {
	case TargetSlack, TargetPagerDuty:
		if spec.SecretRef == "" {
			return invalid(field+".secretRef", "is required for %s targets", kind)
		}
	case TargetAlertmanager:
		if spec.URL == "" {
			return invalid(field+".url", "is required for alertmanager targets")
		}
	case TargetWebhook:
		if spec.URL == "" && spec.SecretRef == "" {
			return invalid(field, "webhook target needs url or secretRef")
		}
	}
	return nil
}

// normalizeAlertRule formats an AlertRule's query when it parses, leaving compile to reject bad ones.
func normalizeAlertRule(raw map[string]any) {
	spec, _ := raw["spec"].(map[string]any)
	text, _ := spec["query"].(string)
	if q, err := parseQuery(text); text != "" && err == nil {
		spec["query"], _ = logqlLang.Format(q)
	}
}

func compileAlertRule(d Document, index map[string]Document, limits Limits) (*AlertRule, *Error) {
	var doc struct {
		Metadata meta
		Spec     alertRuleSpec
	}
	if err := remarshal(d.Raw, &doc); err != nil {
		return nil, invalid("spec", "%v", err)
	}
	spec := doc.Spec
	if err := validateRuleQuery(spec.Query); err != nil {
		return nil, err
	}
	win, forDur, err := compileRuleSpans(spec, limits)
	if err != nil {
		return nil, err
	}
	noData, err := validateRuleCondition(spec, index)
	if err != nil {
		return nil, err
	}
	resolved := true
	if spec.AlertWhenResolved != nil {
		resolved = *spec.AlertWhenResolved
	}
	return &AlertRule{
		Name: d.Name, Title: cmp.Or(doc.Metadata.DisplayName, d.Name),
		Description: spec.Description, Severity: cmp.Or(spec.Severity, "warning"),
		RunbookURL: spec.RunbookURL, Query: spec.Query, Window: win, Op: spec.Op,
		Threshold: spec.Threshold, For: forDur, NoDataState: noData,
		AlertWhenResolved: resolved, Labels: spec.Labels, Annotations: spec.Annotations,
		Targets: spec.Targets,
	}, nil
}

func validateRuleQuery(text string) *Error {
	if strings.TrimSpace(text) == "" {
		return invalid("spec.query", "is empty")
	}
	q, err := parseQuery(text)
	if err != nil {
		return invalid("spec.query", "%v", err)
	}
	if variable.MatchString(text) {
		return invalid("spec.query", "%q uses a $variable, which an AlertRule cannot take", text)
	}
	stage := shape(q)
	if stage == nil || (stage.Kind != selector.StageAggregate && stage.Kind != selector.StageTop) {
		return invalid("spec.query", "%q is not a metric query", text)
	}
	return nil
}

func compileRuleSpans(spec alertRuleSpec, limits Limits) (win, forDur time.Duration, err *Error) {
	if spec.Window.text == "" {
		return 0, 0, invalid("spec.window", "is required")
	}
	win, err = spec.Window.spanAt("spec.window")
	if err != nil {
		return 0, 0, err
	}
	if win < time.Minute {
		return 0, 0, invalid("spec.window", "%s must be at least 1m", spec.Window.text)
	}
	if limits.Retention > 0 && win > limits.Retention {
		return 0, 0, invalid("spec.window", "%s is longer than the querier's retention of %s", spec.Window.text, limits.Retention)
	}
	if spec.For != nil {
		forDur, err = spec.For.spanAt("spec.for")
		if err != nil {
			return 0, 0, err
		}
	}
	return win, forDur, nil
}

func validateRuleCondition(spec alertRuleSpec, index map[string]Document) (string, *Error) {
	if !slices.Contains(RuleOps, spec.Op) {
		return "", invalid("spec.op", "%q is not one of %v", spec.Op, RuleOps)
	}
	noData := cmp.Or(spec.NoDataState, NoDataNoData)
	if !slices.Contains([]string{NoDataOK, NoDataNoData, NoDataFiring}, noData) {
		return "", invalid("spec.noDataState", "%q is not one of [ok no_data firing]", spec.NoDataState)
	}
	for i, name := range spec.Targets {
		if _, ok := index[kindTarget+"/"+name]; !ok {
			return "", invalid(fmt.Sprintf("spec.targets[%d]", i), "names no %s %q", kindTarget, name)
		}
	}
	return noData, nil
}
