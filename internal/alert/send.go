package alert

import (
	"bytes"
	"cmp"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/datafocal/datafocal/internal/definitions"
)

const (
	defaultPagerDutyURL = "https://events.pagerduty.com/v2/enqueue"
	eventFiring         = "firing"
	eventResolved       = "resolved"
	severityCritical    = "critical"
	severityInfo        = "info"
	maxErrBodyBytes     = 256
)

type amAlertPayload struct {
	Labels       map[string]string `json:"labels"`
	Annotations  map[string]string `json:"annotations"`
	StartsAt     string            `json:"startsAt"`
	EndsAt       string            `json:"endsAt,omitempty"`
	GeneratorURL string            `json:"generatorURL,omitempty"`
}

type webhookPayload struct {
	Version      string            `json:"version"`
	Status       string            `json:"status"`
	Fingerprint  string            `json:"fingerprint"`
	Source       string            `json:"source"`
	Name         string            `json:"name"`
	Policy       string            `json:"policy"`
	Condition    string            `json:"condition"`
	Service      string            `json:"service"`
	Group        string            `json:"group"`
	Severity     string            `json:"severity"`
	Summary      string            `json:"summary"`
	Value        *float64          `json:"value"`
	Threshold    float64           `json:"threshold"`
	Op           string            `json:"op"`
	TopGroups    []GroupBurn       `json:"top_groups"`
	Labels       map[string]string `json:"labels"`
	Annotations  map[string]string `json:"annotations"`
	StartsAt     *time.Time        `json:"starts_at"`
	EvaluatedAt  time.Time         `json:"evaluated_at"`
	ResolvedAt   *time.Time        `json:"resolved_at,omitempty"`
	GeneratorURL string            `json:"generator_url"`
}

type pagerDutyPayload struct {
	RoutingKey  string          `json:"routing_key"`
	EventAction string          `json:"event_action"`
	DedupKey    string          `json:"dedup_key"`
	Payload     pagerDutyBody   `json:"payload"`
	Links       []pagerDutyLink `json:"links,omitempty"`
}

type pagerDutyBody struct {
	Summary       string         `json:"summary"`
	Source        string         `json:"source"`
	Severity      string         `json:"severity"`
	Timestamp     string         `json:"timestamp"`
	CustomDetails map[string]any `json:"custom_details"`
}

type pagerDutyLink struct {
	Href string `json:"href"`
	Text string `json:"text"`
}

type slackPayload struct {
	Attachments []slackAttachment `json:"attachments"`
}

type slackAttachment struct {
	Color     string       `json:"color"`
	Title     string       `json:"title"`
	TitleLink string       `json:"title_link,omitempty"`
	Text      string       `json:"text"`
	Fields    []slackField `json:"fields"`
	Ts        int64        `json:"ts"`
}

type slackField struct {
	Title string `json:"title"`
	Value string `json:"value"`
	Short bool   `json:"short"`
}

// notification is one firing or resolved alert rendered for delivery.
type notification struct {
	Event string
	Alert AlertStatus
	At    time.Time
}

type sender struct {
	client      *http.Client
	secrets     secretResolver
	externalURL string
	retries     int
	retryDelay  time.Duration
}

func (s sender) send(ctx context.Context, target definitions.NotificationTarget, n notification) (int, error) {
	req, err := s.buildRequest(ctx, target, n)
	if err != nil {
		return 0, err
	}
	return s.doWithRetry(ctx, req)
}

func (s sender) buildRequest(ctx context.Context, target definitions.NotificationTarget, n notification) (*http.Request, error) {
	switch target.Kind {
	case definitions.TargetAlertmanager:
		return s.alertmanagerRequest(ctx, target, n)
	case definitions.TargetWebhook:
		return s.webhookRequest(ctx, target, n)
	case definitions.TargetPagerDuty:
		return s.pagerDutyRequest(ctx, target, n)
	case definitions.TargetSlack:
		return s.slackRequest(ctx, target, n)
	default:
		return nil, fmt.Errorf("unsupported target kind %q", target.Kind)
	}
}

func (s sender) alertmanagerRequest(ctx context.Context, target definitions.NotificationTarget, n notification) (*http.Request, error) {
	endpoint := strings.TrimRight(target.URL, "/")
	if !strings.HasSuffix(endpoint, "/api/v2/alerts") {
		endpoint += "/api/v2/alerts"
	}
	startsAt := n.At.UTC().Format(time.RFC3339)
	if n.Alert.Since != nil {
		startsAt = n.Alert.Since.UTC().Format(time.RFC3339)
	}
	item := amAlertPayload{
		Labels:       alertLabels(n.Alert),
		Annotations:  alertAnnotations(n.Alert),
		StartsAt:     startsAt,
		GeneratorURL: s.alertLink(n.Alert),
	}
	if n.Event == eventResolved {
		item.EndsAt = n.At.UTC().Format(time.RFC3339)
	}
	body, err := json.Marshal([]amAlertPayload{item})
	if err != nil {
		return nil, err
	}
	req, err := newJSONRequest(ctx, endpoint, body, target.Headers)
	if err != nil {
		return nil, err
	}
	if target.SecretRef != "" {
		secret, err := s.secrets.Resolve(target.SecretRef)
		if err != nil {
			return nil, err
		}
		applyAuth(req, target.AuthType, secret)
	}
	return req, nil
}

func (s sender) webhookRequest(ctx context.Context, target definitions.NotificationTarget, n notification) (*http.Request, error) {
	endpoint, secret, err := s.resolveWebhookEndpoint(target)
	if err != nil {
		return nil, err
	}
	payload := webhookPayload{
		Version: "1", Status: n.Event, Fingerprint: n.Alert.Fingerprint,
		Source: n.Alert.Source, Name: n.Alert.Name, Policy: n.Alert.Policy,
		Condition: n.Alert.Condition, Service: n.Alert.Service, Group: n.Alert.Group,
		Severity: n.Alert.Severity, Summary: alertSummary(n.Alert),
		Value: n.Alert.Value, Threshold: n.Alert.Threshold, Op: n.Alert.Op,
		TopGroups: n.Alert.TopGroups, Labels: alertLabels(n.Alert),
		Annotations: alertAnnotations(n.Alert), StartsAt: n.Alert.Since,
		EvaluatedAt: n.At.UTC(), GeneratorURL: s.alertLink(n.Alert),
	}
	if n.Event == eventResolved {
		resolvedAt := n.At.UTC()
		payload.ResolvedAt = &resolvedAt
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	req, err := newJSONRequest(ctx, endpoint, body, target.Headers)
	if err != nil {
		return nil, err
	}
	if secret != "" {
		applyAuth(req, target.AuthType, secret)
	}
	if err := s.signWebhook(req, target.SigningSecretRef, body); err != nil {
		return nil, err
	}
	return req, nil
}

func (s sender) resolveWebhookEndpoint(target definitions.NotificationTarget) (endpoint, secret string, err error) {
	endpoint = target.URL
	if target.SecretRef == "" {
		return endpoint, "", nil
	}
	secret, err = s.secrets.Resolve(target.SecretRef)
	if err != nil {
		return "", "", err
	}
	if endpoint == "" {
		return secret, "", nil
	}
	return endpoint, secret, nil
}

func (s sender) signWebhook(req *http.Request, ref string, body []byte) error {
	if ref == "" {
		return nil
	}
	key, err := s.secrets.Resolve(ref)
	if err != nil {
		return err
	}
	mac := hmac.New(sha256.New, []byte(key))
	_, _ = mac.Write(body)
	req.Header.Set("X-DataFocal-Signature-256", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	return nil
}

func (s sender) pagerDutyRequest(ctx context.Context, target definitions.NotificationTarget, n notification) (*http.Request, error) {
	routingKey, err := s.secrets.Resolve(target.SecretRef)
	if err != nil {
		return nil, err
	}
	action := "trigger"
	if n.Event == eventResolved {
		action = "resolve"
	}
	payload := pagerDutyPayload{
		RoutingKey:  routingKey,
		EventAction: action,
		DedupKey:    "datafocal-" + n.Alert.Fingerprint,
		Payload: pagerDutyBody{
			Summary:   truncate(alertSummary(n.Alert), 1024),
			Source:    cmp.Or(n.Alert.Service, n.Alert.Name, "datafocal"),
			Severity:  pagerDutySeverity(n.Alert.Severity),
			Timestamp: n.At.UTC().Format(time.RFC3339),
			CustomDetails: map[string]any{
				"source": n.Alert.Source, "name": n.Alert.Name, "service": n.Alert.Service,
				"group": n.Alert.Group, "policy": n.Alert.Policy, "condition": n.Alert.Condition,
				"value": n.Alert.Value, "threshold": n.Alert.Threshold,
				"top_groups": n.Alert.TopGroups, "labels": alertLabels(n.Alert),
			},
		},
	}
	if link := s.alertLink(n.Alert); link != "" {
		payload.Links = []pagerDutyLink{{Href: link, Text: "Open in DataFocal"}}
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	return newJSONRequest(ctx, cmp.Or(target.URL, defaultPagerDutyURL), body, target.Headers)
}

func (s sender) slackRequest(ctx context.Context, target definitions.NotificationTarget, n notification) (*http.Request, error) {
	webhookURL, err := s.secrets.Resolve(target.SecretRef)
	if err != nil {
		return nil, err
	}
	att := slackAttachment{
		Color:     slackColor(n.Event, n.Alert.Severity),
		Title:     fmt.Sprintf("[%s] %s", strings.ToUpper(n.Event), alertTitle(n.Alert)),
		TitleLink: s.alertLink(n.Alert),
		Text:      alertSummary(n.Alert),
		Fields:    slackFields(n.Alert),
		Ts:        n.At.Unix(),
	}
	body, err := json.Marshal(slackPayload{Attachments: []slackAttachment{att}})
	if err != nil {
		return nil, err
	}
	return newJSONRequest(ctx, webhookURL, body, target.Headers)
}

func (s sender) doWithRetry(ctx context.Context, req *http.Request) (int, error) {
	body, err := readBodyCopy(req)
	if err != nil {
		return 0, err
	}
	attempts := max(s.retries, 0) + 1
	var lastCode int
	var lastErr error
	for attempt := range attempts {
		r := req.Clone(ctx)
		r.Body = io.NopCloser(bytes.NewReader(body))
		r.ContentLength = int64(len(body))
		code, err := s.doOnce(r)
		if err == nil {
			return code, nil
		}
		lastCode, lastErr = code, err
		if !isRetryable(code, err) || attempt+1 >= attempts {
			break
		}
		if err := sleepCtx(ctx, s.retryDelay*time.Duration(attempt+1)); err != nil {
			return lastCode, err
		}
	}
	return lastCode, lastErr
}

func (s sender) doOnce(req *http.Request) (int, error) {
	resp, err := s.client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	snippet, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrBodyBytes))
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return resp.StatusCode, nil
	}
	msg := strings.TrimSpace(string(snippet))
	if msg == "" {
		return resp.StatusCode, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	return resp.StatusCode, fmt.Errorf("HTTP %d: %s", resp.StatusCode, msg)
}

func newJSONRequest(ctx context.Context, endpoint string, body []byte, headers map[string]string) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "DataFocal-Alerting/1.0")
	for _, k := range slices.Sorted(maps.Keys(headers)) {
		req.Header.Set(k, headers[k])
	}
	return req, nil
}

func applyAuth(req *http.Request, authType, secret string) {
	if authType == "basic" {
		req.Header.Set("Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte(secret)))
		return
	}
	req.Header.Set("Authorization", "Bearer "+secret)
}

func readBodyCopy(req *http.Request) ([]byte, error) {
	if req.Body == nil {
		return nil, nil
	}
	body, err := io.ReadAll(req.Body)
	_ = req.Body.Close()
	return body, err
}

func isRetryable(code int, err error) bool {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	return code == 0 || code == http.StatusTooManyRequests || code >= http.StatusInternalServerError
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func (s sender) alertLink(a AlertStatus) string {
	base := strings.TrimRight(s.externalURL, "/")
	if base == "" {
		return ""
	}
	if a.Source == SourceSLO {
		link := base + "/ui/slos/slo=" + url.PathEscape(a.Name)
		if a.Group != "" {
			link += "/group=" + url.PathEscape(a.Group)
		}
		return link
	}
	return base + "/ui/alerts"
}

func alertTitle(a AlertStatus) string {
	parts := []string{a.Name}
	if a.Condition != "" {
		parts = append(parts, a.Condition)
	}
	if a.Group != "" {
		parts = append(parts, a.Group)
	}
	return strings.Join(parts, " · ")
}

func alertSummary(a AlertStatus) string {
	if a.Summary != "" {
		return a.Summary
	}
	var b strings.Builder
	b.WriteString(alertTitle(a))
	if a.Value != nil {
		fmt.Fprintf(&b, " (value %.2f %s %.2f)", *a.Value, cmp.Or(a.Op, ">="), a.Threshold)
	}
	if len(a.TopGroups) > 0 {
		b.WriteString(" — top groups: ")
		for i, g := range a.TopGroups {
			if i > 0 {
				b.WriteString(", ")
			}
			if g.BurnRate != nil {
				fmt.Fprintf(&b, "%s (%.1f×)", g.Group, *g.BurnRate)
			} else {
				b.WriteString(g.Group)
			}
		}
	}
	return b.String()
}

func alertLabels(a AlertStatus) map[string]string {
	out := map[string]string{
		"alertname": a.Name,
		"source":    a.Source,
	}
	for k, v := range a.Labels {
		out[k] = v
	}
	setIf(out, "severity", a.Severity)
	setIf(out, "service", a.Service)
	if a.Source == SourceSLO {
		setIf(out, "slo", a.Name)
	}
	setIf(out, "policy", a.Policy)
	setIf(out, "condition", a.Condition)
	setIf(out, "group", a.Group)
	return out
}

func alertAnnotations(a AlertStatus) map[string]string {
	out := map[string]string{"summary": alertSummary(a)}
	for k, v := range a.Annotations {
		out[k] = v
	}
	setIf(out, "runbook_url", a.RunbookURL)
	return out
}

func setIf(m map[string]string, k, v string) {
	if v != "" {
		m[k] = v
	}
}

func pagerDutySeverity(sev string) string {
	switch strings.ToLower(sev) {
	case "page", severityCritical, "fatal", "p1":
		return severityCritical
	case "error", "high", "p2":
		return "error"
	case severityInfo, "low", "ticket":
		return severityInfo
	default:
		return "warning"
	}
}

func slackColor(event, sev string) string {
	if event == eventResolved {
		return "#1e8e3e"
	}
	if pagerDutySeverity(sev) == severityCritical {
		return "#d93025"
	}
	return "#e37400"
}

func slackFields(a AlertStatus) []slackField {
	var fields []slackField
	add := func(title, val string) {
		if val != "" {
			fields = append(fields, slackField{Title: title, Value: val, Short: true})
		}
	}
	add("Source", a.Source)
	add("Severity", a.Severity)
	add("Service", a.Service)
	add("Group", a.Group)
	if a.Value != nil {
		add("Value", fmt.Sprintf("%.2f (threshold %s %.2f)", *a.Value, cmp.Or(a.Op, ">="), a.Threshold))
	}
	if len(a.TopGroups) > 0 {
		parts := make([]string, 0, len(a.TopGroups))
		for _, g := range a.TopGroups {
			if g.BurnRate != nil {
				parts = append(parts, fmt.Sprintf("%s (%.1f×)", g.Group, *g.BurnRate))
			} else {
				parts = append(parts, g.Group)
			}
		}
		fields = append(fields, slackField{Title: "Top groups", Value: strings.Join(parts, ", "), Short: false})
	}
	return fields
}

func truncate(s string, maxLen int) string {
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen]
}
