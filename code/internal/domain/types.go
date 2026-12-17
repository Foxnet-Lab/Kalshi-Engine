// Package domain holds the core domain model (§5 of BUILD-SPEC-V2) and the
// event/payload schema (§14). These types are the M0 contract: the decision
// plane, audit stream, memory plane, and replay harness all share them, and
// the replay determinism hash (I3) commits their serialized forms.
package domain

import (
	"fmt"
	"time"
)

// ---------- §5 core domain model ----------

// Market is a Kalshi market, verified from the exchange at boot (§12.6).
// Price-grid fields matter (§12.5 review): Kalshi markets have non-uniform
// price levels — sub-penny grids (deci_cent, tapered_deci_cent, ...) reject
// hardcoded $0.01/2¢/5¢ increments with 400 invalid_price. The write plane
// must size/step orders on PriceRanges, never round to a fixed cent.
type Market struct {
	Ticker   string
	Series   string
	Category string
	Status   string
	CloseAt  time.Time
	Title    string // event/market title (research context, §16)
	Rules    string
	Strike   float64

	PriceRanges              []string // allowed price levels ("0.01", "0.02", ...) — grid-validated
	PriceLevelStructure      string   // grid name, e.g. "centi_cent" / "deci_cent"
	ExchangeIndex            int      // §2.6 exchange sharding — orders must echo exchange_index
	FractionalTradingEnabled bool     // fractional shares allowed on this market
	Verified                 bool     // §12.6 boot-contract verified (Gate 1 — M3-SPEC)
	MakerFeeMultiplier       float64  // per-series fee multiplier (default 0, §9 F1)
}

// Book is one internally-consistent order book state. Seq is the per-subscription
// exchange seq (NOT globally unique — resets on reconnect, §14/V2); At is the
// exchange timestamp. YesBid/NoBid are pointers: nil = absent. Asks are implied:
// yes_ask = 1 − no_bid.
type Book struct {
	YesBid, NoBid      *float64
	YesSize            float64
	NoSize             float64
	YesAsk             float64
	NoAsk              float64
	Seq                int64
	At                 time.Time
	CrossedConflations int // M3 gate 4: crossings tolerated only at >= 2 conflations
	Stale              bool
}

// Signal carries both the raw and calibrated probability so every downstream
// consumer sees the same honest number (§5).
type Signal struct {
	Source             string
	PYesRaw            float64
	PYesCal            float64
	Confidence         float64
	VerifierLevel      float64
	VerifierConf       float64
	ExpiresAt          time.Time
	ResearchPassID     string
	Context            string
	PassTS             time.Time // when the read was produced (I7: research outputs are timestamped)
	ContextFingerprint string    // §14 research.read fingerprint (gate 7 change-detection, §6)
}

// UnderwritePlan is the §10 advisory result consumed by gate 9 (I4): approved
// placements count against the hourly budget; vetoes are diagnostics only and
// never consume it. Veto follows the strict taxonomy; an EMPTY veto means
// "not a diagnostic veto" (e.g. hourly-budget exhaustion has Reason set).
type UnderwritePlan struct {
	Approved     bool
	MaxContracts float64
	MaxPrice     float64
	MinEdge      float64
	Veto         string // illiquid|thin_edge|status_misread|calibration_reject|none|""
	Reason       string
}

// Position is an open lifecycle position (§11).
type Position struct {
	Ticker        string
	Side          string
	Count         float64
	EntryAvg      float64
	LastFillPrice float64
	LastFillAt    time.Time
	OpenedAt      time.Time
}

// Decision is the outcome of the pipeline gate chain (§6).
type Decision struct {
	Action        string // HOLD | SKIP | BUY | SELL | PULL
	Side          string
	Size          float64
	MaxPrice      float64
	EdgeNet       float64
	Reason        string
	CorrelationID string
	GateFail      uint8  // first failed gate (0 = approved)
	BookSeq       int64  // the exact book the gates read (I3/I7)
	ProbSource    string // "classical"|"qpu"
}

// Directive is an operator/copilot steering request (§17). RequestID/Status
// thread proposals across TUI, socket, and --confirm (§17.5, §14/V3).
type Directive struct {
	Scope       string
	Action      string
	Args        map[string]any
	RequestedBy string
	Effective   bool
	RequestID   string // threads a proposal across TUI/socket/--confirm (§17.5)
	Status      string // append-only: proposed|affirmed|expired (§17.5, no mutation)
}

// RiskState is the durable risk ledger view consumed by Decide/DecideExit (§6/§7).
// The authoritative durable truth lives in risk_state.json (risk package); this
// is the immutable snapshot the pure gates read. `Now` is stamped by the caller
// so the pure gates never call time.Now() (I3).
type RiskState struct {
	SchemaVersion     int
	UTCDay            string
	Now               time.Time
	DailyExposureUsed float64
	MaxDailyExposure  float64
	RealizedLossToday float64
	MaxDailyLoss      float64
	RiskLocked        bool
	KillSwitchActive  bool // §18.5.1 KILL_SWITCH file present (halt new entries)
	HardLocks         []string
	ConsecutivePulls  int
	HourlyOrdersUsed  int
	HourWindowStart   time.Time
	UWHourlyBudget    int
	RestingOrders     int
	Equity            float64
	SeenSettlements   []string // dedup (I7: settle events applied once)
	PerTicker         map[string]TickerRisk
	PerSeries         map[string]SeriesRisk
	LaneTiers         map[string]string          // strategy/domain lane -> paper|probation|live (§18.5.1)
	CalibN            map[string]int             // lane -> forward-settled n (Gate 3 / §8.1)
	EdgePolicies      map[string]EdgeSlicePolicy // slice key -> §8.1 verdict (Gate 3)
	QPUSlate          *QPUSlate
	QPULaneMode       string // shadow|active
	QPULaneFrozen     bool
}

// EdgeSliceKey builds the §8.1 slice key: (domain, series, side, edge_bucket).
func EdgeSliceKey(domain, series, side string, bucket float64) string {
	return domain + "|" + series + "|" + side + "|" + fmt.Sprintf("%.2f", bucket)
}

// SeriesRisk is the per-series risk ledger section (§7/I6 gate 7).
type SeriesRisk struct {
	ExposureDollars         float64
	LastFillPrice           float64
	LastFillAt              time.Time
	LastFillPassFingerprint string
}

// TickerRisk is the per-market section of the risk ledger (§7).
type TickerRisk struct {
	Held                    float64
	EntryAvg                float64
	ExposureDollars         float64
	LastFillPrice           float64
	LastFillAt              time.Time
	LastFillPassFingerprint string // gate 7 anti-martingale change-detection
	Side                    string // reconciled side ("yes"/"no") — NO-side hard-locks (M3H1-AUD-02)
}

// ExitRequest is the pure DecideExit input (§6.1/E1-E5). ReferencePrice is an
// INDEPENDENT exit reference (last trade / depth-walk VWAP) the spread guard
// compares against — never derived from the very book being priced (M3-AUD-02).
type ExitRequest struct {
	Reason         string  // take_profit|adverse_stop|dead_money|settle|directive
	Threshold      float64 // take-profit / stop level (dead_money: 0)
	ReferencePrice float64
	Directive      Directive
}

// ExitDecision is the pure DecideExit output.
type ExitDecision struct {
	Action        string // HOLD | LIMIT | MARKET
	Price         float64
	Size          float64
	Reason        string
	GateFail      uint8
	BookSeq       int64
	Banner        string // e.g. exit-max-loss breached
	CorrelationID string
}

// EdgeSlicePolicy is the §8.1 forward-only edge verdict for one
// (domain, series, side, edge_bucket) slice.
type EdgeSlicePolicy struct {
	Domain             string
	Series             string
	Side               string
	EdgeBucket         float64
	N                  int
	CapitalWeightedROI float64
	BrierDelta         float64 // vs entry price
	State              string  // insufficient_sample|frozen|ok
	AllowTrade         bool
}

// Hypothesis is the §15.8 immutable hypothesis row (linking to the pass that
// sized the trade + the operator's thematic claims).
type Hypothesis struct {
	HypID              string
	Ticker             string
	Series             string
	Domain             string
	ClaimText          string
	PredictedProb      float64
	EntryPrice         float64
	CreatedAt          time.Time
	ResolveBy          time.Time
	ResearchPassID     string
	ContextFingerprint string
	SourceTier         string // engine|operator
	SourceFactIDs      []string
}

// HypothesisResolution is the append-only resolution (proposal_status pattern).
type HypothesisResolution struct {
	ResolutionID  string
	HypID         string
	ResolvedAt    time.Time
	Outcome       float64 // 0|1 (scalar clamped)
	OutcomeSource string  // exchange settle|tie-out
	BrierDelta    float64
}

// Reflection is the §15.8 lesson row (injected point-in-time, tied_out only).
type Reflection struct {
	ReflID     string
	HypID      string
	Series     string
	Domain     string
	CreatedAt  time.Time
	ResolvedAt time.Time
	LessonText string
	BrierDelta float64
	TiedOut    bool
}

// ---------- §14 event schema ----------

type EventType string

const (
	EvResearchRead     EventType = "research.read"
	EvVerifierVerdict  EventType = "verifier.verdict"
	EvCommunicatorEst  EventType = "communicator.estimate"
	EvUnderwritePlan   EventType = "underwrite.plan"
	EvDecision         EventType = "pipeline.decision"
	EvExitDecision     EventType = "pipeline.exit" // §6.1 DecideExit outcome
	EvOrderPlaced      EventType = "order.placed"
	EvFill             EventType = "fill"
	EvOrderCancelled   EventType = "order.cancelled"
	EvPositionOpened   EventType = "position.opened"
	EvPositionClosed   EventType = "position.closed"
	EvSettle           EventType = "settle"
	EvRateLimit        EventType = "ratelimit"
	EvGovernorDecision EventType = "governor.decision"
	EvWSState          EventType = "ws.state"
	EvBookUpdate       EventType = "book.update" // observability only, NOT audited (§12.9.4)
	EvBookRecord       EventType = "book.record" // audit + memory record (§12.9.4)
	EvFeedObs          EventType = "feed.observation"
	EvLLMError         EventType = "llm.error"       // per-model failure -> ladder + breaker (§18.7)
	EvBanner           EventType = "banner"          // operator banners: UNDERWRITER_UNAVAILABLE, feed.stale, ...
	EvConfigResolved   EventType = "config.resolved" // effective config dump at boot (redacted, I7)
	EvKillSwitch       EventType = "system.kill_switch"
	EvBreakerState     EventType = "resilience.breaker" // §18.7 per-dependency breaker transition
	EvGraduation       EventType = "strategy.graduation"
	EvHypothesis       EventType = "memory.hypothesis"
	EvReflection       EventType = "memory.reflection"
	EvMemorySnapshot   EventType = "memory.snapshot"
	EvMemoryLabel      EventType = "memory.label"
	EvRiskLock         EventType = "risk.lock"
	EvCopilotRequest   EventType = "copilot.request"
	EvCopilotResponse  EventType = "copilot.response"
	EvCopilotAction    EventType = "copilot.action"
	EvDirectivePropose EventType = "directive.propose"
	EvDirectiveAffirm  EventType = "directive.affirm"
	EvDirective        EventType = "directive"
)

// Event is the envelope on the bus and in the JSONL audit stream (§14).
type Event struct {
	V             int       `json:"v"` // schema version; payload shapes version independently
	TS            time.Time `json:"ts"`
	RunID         string    `json:"run_id"`
	CorrelationID string    `json:"correlation_id"`
	Agent         string    `json:"agent"`
	Type          EventType `json:"type"`
	Ticker        string    `json:"ticker,omitempty"`
	Payload       any       `json:"payload,omitempty"`
}

// ---------- §14 typed payloads ----------

type ResearchReadPayload struct {
	PassID             string  `json:"pass_id"`
	Model              string  `json:"model"`
	PRaw               float64 `json:"p_raw"`
	PromptHash         string  `json:"prompt_hash"`
	ContextFingerprint string  `json:"context_fingerprint"`
}

type VerifierVerdictPayload struct {
	Level      float64 `json:"level"`
	Confidence float64 `json:"confidence"`
	Model      string  `json:"model"`
}

type CommunicatorEstimatePayload struct {
	PassID      string  `json:"pass_id"`
	Probability float64 `json:"probability"`
	Confidence  float64 `json:"confidence"`
	Note        string  `json:"note"`
}

type UnderwritePlanPayload struct {
	Approved     bool    `json:"approved"`
	MaxContracts float64 `json:"max_contracts"`
	MaxPrice     float64 `json:"max_price"`
	MinEdge      float64 `json:"min_edge"`
	Veto         string  `json:"veto"` // illiquid|thin_edge|status_misread|calibration_reject|none
	Reason       string  `json:"reason"`
}

// DecisionPayload — BookSeq links the decision to the exact forced book.record
// the gate chain consumed (capture-and-return, I3/replay, §12.9.4/V1).
type DecisionPayload struct {
	Action   string  `json:"action"`
	Side     string  `json:"side,omitempty"`
	Size     float64 `json:"size,omitempty"`
	MaxPrice float64 `json:"max_price,omitempty"`
	EdgeNet  float64 `json:"edge_net,omitempty"`
	GateFail uint8   `json:"gate_fail,omitempty"`
	Reason   string  `json:"reason,omitempty"`
	BookSeq  int64   `json:"book_seq"`
}

// ExitDecisionPayload — DecideExit outcome, same book-linkage rule as Decide (§14/V1).
type ExitDecisionPayload struct {
	Action   string `json:"action"`
	Reason   string `json:"reason"`
	BookSeq  int64  `json:"book_seq"`
	GateFail string `json:"gate_fail,omitempty"`
}

type OrderEventPayload struct {
	OrderID       string  `json:"order_id"`
	Side          string  `json:"side"`
	Status        string  `json:"status"`
	Price         float64 `json:"price"`
	Count         float64 `json:"count"`
	ExchangeIndex int64   `json:"exchange_index,omitempty"` // §12.1/API-OPP #6 — echoes the shard index on every order event
	ExchangeError string  `json:"exchange_error,omitempty"`
}

type FillPayload struct {
	TradeID       string  `json:"trade_id"`
	OrderID       string  `json:"order_id"`
	Price         float64 `json:"price"`
	Count         float64 `json:"count"`
	ExchangeIndex int64   `json:"exchange_index,omitempty"` // §12.1/API-OPP #6 — shard index echoed on every fill
}

type SettlePayload struct {
	Outcome string  `json:"outcome"`
	Revenue float64 `json:"revenue"`
	Fees    float64 `json:"fees"`
	Pnl     float64 `json:"pnl"`
}

type RateLimitPayload struct {
	Bucket     string  `json:"bucket"`
	Tokens     float64 `json:"tokens"`
	Refill     float64 `json:"refill"`
	ReqPerSec  float64 `json:"req_per_sec"`
	Endpoint   string  `json:"endpoint"`
	StatusCode int     `json:"status_code"`
	BackoffMS  int64   `json:"backoff_ms"`
}

type GovernorDecisionPayload struct {
	Bucket        string             `json:"bucket"`
	FromLevel     string             `json:"from_level"`
	ToLevel       string             `json:"to_level"`
	Headroom60s   float64            `json:"headroom_60s"`
	LeversChanged []string           `json:"levers_changed"`
	ClassMean60s  map[string]float64 `json:"class_mean_60s"`
}

type WSStatePayload struct {
	State     string `json:"state"`
	Markets   int    `json:"markets"`
	BackoffMS int64  `json:"backoff_ms"`
}

// BookUpdatePayload is the observability event (TUI/AGENTS, NOT audited).
// YesBid/NoBid are *float64 (nil = absent) — B4: an absent side must not
// collapse to a real 0¢ level in the record (byte-for-byte capture-and-return,
// §12.9.4 / I7).
type BookUpdatePayload struct {
	Seq    int64    `json:"seq"`
	YesBid *float64 `json:"yes_bid"`
	YesAsk float64  `json:"yes_ask"`
	NoBid  *float64 `json:"no_bid"`
	NoAsk  float64  `json:"no_ask"`
	Mid    float64  `json:"mid"`
	Spread float64  `json:"spread"`
	Depth  float64  `json:"depth"`
	Stale  bool     `json:"stale"`
	Source string   `json:"source"` // ws|rest
}

// BookRecordPayload is the audit + memory record emitted by the hub's single
// sampler (§12.9.4). Sampler distinguishes periodic vs forced (capture-and-return).
type BookRecordPayload struct {
	BookUpdatePayload
	Sampler       string `json:"sampler"` // periodic|forced
	CorrelationID string `json:"correlation_id,omitempty"`
}

type FeedObservationPayload struct {
	FeedID string    `json:"feed_id"`
	Key    string    `json:"key"`
	Value  float64   `json:"value"`
	Text   string    `json:"text,omitempty"`
	Source string    `json:"source"`
	Tier   string    `json:"tier,omitempty"` // web feeds: "news" unless official-allowlisted (§10.4)
	At     time.Time `json:"at,omitempty"`   // fetched timestamp (I9 replay)
}

// BannerPayload is an operator-facing banner (UNDERWRITER_UNAVAILABLE,
// feed.stale:<id>, ex.server lock, ... — §18.7). Text is the literal banner.
type BannerPayload struct {
	Text string `json:"text"`
}

// LLMErrorPayload is the §18.7 llm.error event: per-model failure routed through
// the ladder + circuit breaker. Open reports the breaker state AFTER the failure.
type LLMErrorPayload struct {
	Model     string `json:"model"`
	Error     string `json:"error"`
	BackoffMS int64  `json:"backoff_ms"`
	Open      bool   `json:"open"`
	NextModel string `json:"next_model,omitempty"`
}

// ConfigResolvedPayload is the boot-time effective-config dump (§18.1): fully
// resolved, secrets/keys REDACTED. One entry per tunable key (I7 — a run is
// reproducible from the audit logs alone).
type ConfigResolvedPayload struct {
	Keys map[string]string `json:"keys"`
}

// BreakerStatePayload is the §18.7 per-dependency circuit breaker transition.
type BreakerStatePayload struct {
	Dependency string `json:"dependency"` // exchange.rest|ws|model.<name>|feed.<id>
	Open       bool   `json:"open"`
	Failures   int    `json:"failures"`
	HalfOpenAt string `json:"half_open_at,omitempty"`
}

// GraduationPayload is the §18.5.1 lane graduation event (append-only).
type GraduationPayload struct {
	Lane   string `json:"lane"`
	From   string `json:"from"` // paper|probation
	To     string `json:"to"`   // probation|live
	Reason string `json:"reason"`
}

// HypothesisPayload wraps the §15.8 hypothesis row for the bus.
type HypothesisPayload struct {
	Hypothesis Hypothesis `json:"hypothesis"`
}

// ReflectionPayload wraps the §15.8 reflection row for the bus.
type ReflectionPayload struct {
	Reflection Reflection `json:"reflection"`
}

type MemoryLabelPayload struct {
	Ticker      string  `json:"ticker"`
	Outcome     float64 `json:"outcome"`
	LabelSource string  `json:"label_source"`
	TiedOut     bool    `json:"tied_out"`
}

// Memory view-model payloads (memory plane -> MEMORY tab, §15/§13). Primitive
// shapes only — domain must not depend on internal/memory.

// MemoryFactView is one point-in-time fact row (append-only §15).
type MemoryFactView struct {
	FactID      string  `json:"fact_id"`
	Domain      string  `json:"domain"`
	EntityType  string  `json:"entity_type"`
	EntityID    string  `json:"entity_id"`
	Kind        string  `json:"kind"`
	At          string  `json:"at"` // RFC3339
	Source      string  `json:"source"`
	SourceTier  string  `json:"source_tier"`
	Confidence  float64 `json:"confidence"`
	Supersedes  string  `json:"supersedes,omitempty"`
	PayloadJSON string  `json:"payload_json,omitempty"`
}

// MemoryEntityView is one canonical entity + its aliases (§15.7).
type MemoryEntityView struct {
	EntityID   string   `json:"entity_id"`
	Domain     string   `json:"domain"`
	Type       string   `json:"type"`
	Canonical  string   `json:"canonical_name"`
	MergedInto string   `json:"merged_into,omitempty"`
	Aliases    []string `json:"aliases,omitempty"`
}

// MemoryAnalogEventView is one analog-query log row (§15.5).
type MemoryAnalogEventView struct {
	Domain      string   `json:"domain"`
	Fingerprint string   `json:"fingerprint"`
	At          string   `json:"at"`
	TopK        int      `json:"top_k"`
	BaseRate    float64  `json:"base_rate"`
	Analogs     []string `json:"analogs,omitempty"`
}

// MemorySnapshotPayload is the MEMORY tab view snapshot (memory plane emits it
// on inserts/periodically).
type MemorySnapshotPayload struct {
	Ticker          string                  `json:"ticker,omitempty"`
	Facts           []MemoryFactView        `json:"facts,omitempty"`
	Entities        []MemoryEntityView      `json:"entities,omitempty"`
	AnalogEvents    []MemoryAnalogEventView `json:"analog_events,omitempty"`
	TiedOutWarnings []string                `json:"tied_out_warnings,omitempty"`
	Vectors         int                     `json:"vectors"`
}

type RiskLockPayload struct {
	Locked       bool    `json:"locked"`
	Reason       string  `json:"reason"`
	ExposureUsed float64 `json:"exposure_used"`
}

type CopilotRequestPayload struct {
	SessionID string `json:"session_id"`
	Prompt    string `json:"prompt"`
	Channel   string `json:"channel"` // tui|cli|socket
}

type CopilotInstrument struct {
	Kind       string `json:"kind"` // risk|calib|memory|bank|book|analog|governor
	Ref        string `json:"ref"`
	SnapshotTS string `json:"snapshot_ts"`
	Note       string `json:"note"`
}

type CopilotResponsePayload struct {
	SessionID   string              `json:"session_id"`
	Answer      string              `json:"answer"`
	Instruments []CopilotInstrument `json:"instruments"`
}

type CopilotActionPayload struct {
	SessionID string `json:"session_id"`
	Kind      string `json:"kind"` // query|inject|directive
	Target    string `json:"target"`
	Detail    string `json:"detail"`
	Affirmed  bool   `json:"affirmed"`
}

// DirectivePayload — RequestID threads a proposal across TUI, socket, --confirm;
// Status is append-only (proposed → affirmed | expired) per §17.5 (no mutation).
type DirectivePayload struct {
	Scope       string         `json:"scope"`
	Action      string         `json:"action"`
	Args        map[string]any `json:"args,omitempty"`
	RequestedBy string         `json:"requested_by"`
	Effective   bool           `json:"effective"`
	RequestID   string         `json:"request_id"`
	Status      string         `json:"status"` // proposed|affirmed|expired
}
