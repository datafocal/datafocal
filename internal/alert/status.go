// Package alert evaluates OpenSLO alert policies and standalone AlertRules, deduplicates
// notifications across querier replicas via object-storage conditional writes, delivers to
// Alertmanager, webhooks, PagerDuty and Slack, and records delivery failures.
package alert

import "time"

// Alert states.
const (
	StateOK      = "ok"
	StatePending = "pending"
	StateFiring  = "firing"
	StateNoData  = "no_data"
)

// Alert sources.
const (
	SourceSLO  = "slo"
	SourceRule = "rule"
)

// Delivery states for a single alert-target pair.
const (
	DeliveryDelivered     = "delivered"
	DeliveryFailing       = "failing"
	DeliveryMisconfigured = "misconfigured"
	DeliveryPending       = "pending"
)

// Target health states.
const (
	TargetOK            = "ok"
	TargetFailing       = "failing"
	TargetMisconfigured = "misconfigured"
)

// AlertStates are the states list_alerts filters by.
var AlertStates = []string{StateOK, StatePending, StateFiring, StateNoData}

// AlertSources are the sources list_alerts filters by.
var AlertSources = []string{SourceSLO, SourceRule}

// AlertStatus is one evaluated SLO condition or standalone AlertRule instance and its delivery state.
type AlertStatus struct {
	Fingerprint  string            `json:"fingerprint"`
	Source       string            `json:"source" jsonschema:"slo|rule"`
	Name         string            `json:"name"`
	Policy       string            `json:"policy,omitempty"`
	Condition    string            `json:"condition,omitempty"`
	Service      string            `json:"service,omitempty"`
	Group        string            `json:"group,omitempty"`
	Severity     string            `json:"severity,omitempty"`
	State        string            `json:"state" jsonschema:"ok|pending|firing|no_data"`
	Since        *time.Time        `json:"since,omitempty"`
	PendingSince *time.Time        `json:"pending_since,omitempty"`
	Value        *float64          `json:"value,omitempty"`
	Threshold    float64           `json:"threshold"`
	Op           string            `json:"op,omitempty"`
	Summary      string            `json:"summary,omitempty"`
	Query        string            `json:"query,omitempty"`
	RunbookURL   string            `json:"runbook_url,omitempty"`
	TopGroups    []GroupBurn       `json:"top_groups,omitempty"`
	Labels       map[string]string `json:"labels,omitempty"`
	Annotations  map[string]string `json:"annotations,omitempty"`
	Targets      []string          `json:"targets,omitempty"`
	Deliveries   []TargetDelivery  `json:"deliveries,omitempty"`
}

// GroupBurn summarizes a burning group attached to an overall grouped SLO alert.
type GroupBurn struct {
	Group    string   `json:"group"`
	State    string   `json:"state"`
	BurnRate *float64 `json:"burn_rate,omitempty"`
}

// TargetDelivery is one target's delivery outcome for an alert.
type TargetDelivery struct {
	Target              string     `json:"target"`
	Kind                string     `json:"kind,omitempty"`
	Status              string     `json:"status" jsonschema:"delivered|failing|misconfigured|pending"`
	LastAttemptAt       *time.Time `json:"last_attempt_at,omitempty"`
	LastSuccessAt       *time.Time `json:"last_success_at,omitempty"`
	LastError           string     `json:"last_error,omitempty"`
	ConsecutiveFailures int        `json:"consecutive_failures,omitempty"`
	// LastSentSince tracks which firing epoch was successfully delivered.
	LastSentSince *time.Time `json:"last_sent_since,omitempty"`
	// LastSentBucket tracks the last repeat/heartbeat bucket delivered for LastSentSince.
	LastSentBucket int64 `json:"last_sent_bucket,omitempty"`
}

// TargetStatus is the health of one configured AlertNotificationTarget.
type TargetStatus struct {
	Name                string     `json:"name"`
	DisplayName         string     `json:"display_name,omitempty"`
	Kind                string     `json:"kind"`
	Status              string     `json:"status" jsonschema:"ok|failing|misconfigured"`
	SecretRef           string     `json:"secret_ref,omitempty"`
	MissingSecret       bool       `json:"missing_secret,omitempty"`
	LastAttemptAt       *time.Time `json:"last_attempt_at,omitempty"`
	LastSuccessAt       *time.Time `json:"last_success_at,omitempty"`
	LastError           string     `json:"last_error,omitempty"`
	ConsecutiveFailures int        `json:"consecutive_failures,omitempty"`
}

// TestResult is the outcome of sending a synthetic test notification to a target.
type TestResult struct {
	Target     string `json:"target"`
	Kind       string `json:"kind"`
	OK         bool   `json:"ok"`
	StatusCode int    `json:"status_code,omitempty"`
	Error      string `json:"error,omitempty"`
	DurationMS int64  `json:"duration_ms"`
}

// Snapshot is the shared alert and notification target state across querier replicas.
type Snapshot struct {
	EvaluatedAt    time.Time      `json:"evaluated_at,omitzero"`
	Alerts         []AlertStatus  `json:"alerts"`
	Targets        []TargetStatus `json:"targets"`
	DeliveryErrors int            `json:"delivery_errors"`
}

// Metrics reports cumulative process-local delivery counts for expvar reporting.
type Metrics struct {
	Deliveries     int64
	DeliveryErrors int64
}
