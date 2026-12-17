// Package replay implements the §19.1 deterministic replay harness: historical
// v1 CSV/JSON fixtures, v2 audit JSONL days (forced book.record linked by
// correlation_id + BookSeq), and synthetic calibrated positive-control days.
// Every decision goes through the REAL pipeline.Decide / pipeline.DecideExit
// with explicit RiskState.Now timestamps (I3: no wall-clock reads in decision
// or replay logic). The report is JSON with per-input decisions, the seven
// normative assertions, exposure timeline, and a deterministic SHA-256 golden
// hash covering both Decide and DecideExit.
package replay

import (
	"time"

	"kalshi-v2/internal/calib"
	"kalshi-v2/internal/domain"
	"kalshi-v2/internal/pipeline"
)

// StepKind identifies one deterministic replay input.
type StepKind string

const (
	StepDecide  StepKind = "decide"
	StepExit    StepKind = "exit"
	StepSettle  StepKind = "settle"
	StepRestart StepKind = "restart"
)

// SettleInput is the settle/calibration input for one settlement step.
type SettleInput struct {
	Ticker     string    `json:"ticker,omitempty"`
	Outcome    float64   `json:"outcome"`
	OutcomeStr string    `json:"outcome_str,omitempty"` // optional yes|no form
	SettleTS   time.Time `json:"settle_ts,omitempty"`
	Entry      float64   `json:"entry,omitempty"`
	Size       float64   `json:"size,omitempty"`
	Pnl        float64   `json:"pnl,omitempty"`
	Capital    float64   `json:"capital,omitempty"`

	// Calibration-sample metadata (only recorded when PlacedAt < SettleTS).
	Domain     string    `json:"domain,omitempty"`
	Category   string    `json:"category,omitempty"`
	Series     string    `json:"series,omitempty"`
	Side       string    `json:"side,omitempty"`
	Rules      string    `json:"rules,omitempty"`
	EdgeBucket float64   `json:"edge_bucket,omitempty"`
	ModelProb  float64   `json:"model_prob,omitempty"`
	PlacedAt   time.Time `json:"placed_at,omitempty"`
}

// Step is one explicit replay input. All timestamps are explicit (I3).
type Step struct {
	Kind          StepKind              `json:"kind"`
	At            time.Time             `json:"at"`
	Tag           string                `json:"tag,omitempty"` // e.g. positive_control|noakamara|rsoatm
	CorrelationID string                `json:"correlation_id,omitempty"`
	Ticker        string                `json:"ticker,omitempty"`
	Market        domain.Market         `json:"market,omitempty"`
	Book          domain.Book           `json:"book,omitempty"`
	Signal        domain.Signal         `json:"signal,omitempty"`
	Plan          domain.UnderwritePlan `json:"plan,omitempty"`
	Position      domain.Position       `json:"position,omitempty"`
	ExitRequest   domain.ExitRequest    `json:"exit_request,omitempty"`
	Settle        SettleInput           `json:"settle,omitempty"`
}

// DecisionRecord is one canonical Decide or DecideExit outcome in the replay
// sequence (and therefore in the determinism golden hash).
type DecisionRecord struct {
	Index         int       `json:"index"`
	Kind          string    `json:"kind"` // decide|exit
	At            time.Time `json:"at"`
	CorrelationID string    `json:"correlation_id,omitempty"`
	Ticker        string    `json:"ticker,omitempty"`
	Action        string    `json:"action"`
	Side          string    `json:"side,omitempty"`
	Size          float64   `json:"size,omitempty"`
	MaxPrice      float64   `json:"max_price,omitempty"`
	EdgeNet       float64   `json:"edge_net,omitempty"`
	Reason        string    `json:"reason,omitempty"`
	GateFail      uint8     `json:"gate_fail,omitempty"`
	BookSeq       int64     `json:"book_seq"`
	ProbSource    string    `json:"prob_source,omitempty"`
	Price         float64   `json:"price,omitempty"` // exit decision price
	Banner        string    `json:"banner,omitempty"`
}

// ExposurePoint is one point on the deterministic exposure/loss timeline.
type ExposurePoint struct {
	At                time.Time `json:"at"`
	DailyExposureUsed float64   `json:"daily_exposure_used"`
	RealizedLossToday float64   `json:"realized_loss_today"`
	RiskLocked        bool      `json:"risk_locked"`
	Equity            float64   `json:"equity"`
	Event             string    `json:"event,omitempty"`
}

// RestartCheck records one simulated kill/reload ledger survival comparison.
type RestartCheck struct {
	At     time.Time `json:"at"`
	Equal  bool      `json:"equal"`
	Detail string    `json:"detail,omitempty"`
}

// AssertionResult is one named §19.1 assertion status.
type AssertionResult struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	Pass   bool   `json:"pass"`
	Detail string `json:"detail"`
}

// Report is the structured JSON replay report for one input source.
type Report struct {
	Name              string              `json:"name"`
	Kind              string              `json:"kind"`
	Decisions         []DecisionRecord    `json:"decisions"`
	Assertions        []AssertionResult   `json:"assertions"`
	ExposureTimeline  []ExposurePoint     `json:"exposure_timeline"`
	RestartChecks     []RestartCheck      `json:"restart_checks"`
	GoldenHash        string              `json:"golden_hash"`
	AcceptedOrders    int                 `json:"accepted_orders"`
	AcceptedContracts float64             `json:"accepted_contracts"`
	Calibration       []calib.LaneMetrics `json:"calibration,omitempty"`
}

// ExitInput supplies the DecideExit inputs reconstructed from a v2 audit day
// manifest (positions/exit references are not all present in audit events).
type ExitInput struct {
	Position domain.Position    `json:"position"`
	Request  domain.ExitRequest `json:"request"`
}

// RunConfig is the replay scenario configuration.
type RunConfig struct {
	Name       string                   `json:"name"`
	Kind       string                   `json:"kind"` // v1|audit|synthetic
	Pipeline   pipeline.Options         `json:"-"`
	Initial    domain.RiskState         `json:"-"`
	GoldenHash string                   `json:"golden_hash,omitempty"`
	Markets    map[string]domain.Market `json:"-"`
	Exits      map[string]ExitInput     `json:"-"`
}

// ScenarioDigest pairs a scenario name with its decision-sequence golden hash.
type ScenarioDigest struct {
	Name       string `json:"name"`
	GoldenHash string `json:"golden_hash"`
}

// SuiteReport aggregates the replay scenarios and the seven assertions.
type SuiteReport struct {
	Name       string            `json:"name"`
	Reports    []Report          `json:"reports"`
	Assertions []AssertionResult `json:"assertions"`
	GoldenHash string            `json:"golden_hash"`
	Scenarios  []ScenarioDigest  `json:"scenarios"`
}
