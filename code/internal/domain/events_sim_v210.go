package domain

// SIM-A v2.10: simulation / soak-snapshot audit events (matching the
// events_llm_v29.go style). These events are emitted ONLY into the isolated
// SimAuditDir — never into the source soak AuditDir.

const (
	// EvSimStarted marks the start of a sim/soak replay run.
	EvSimStarted EventType = "sim.started"
	// EvSimSummary is the final run summary (deterministic SimHash + totals).
	EvSimSummary EventType = "sim.summary"
	// EvSimBudgetReached marks a live-llm/live-all run hitting its BudgetUSD
	// ceiling (further paid calls stop cleanly).
	EvSimBudgetReached EventType = "sim.budget_reached"
)

// SimStartedPayload is the sim.started record.
type SimStartedPayload struct {
	Mode           string  `json:"mode"`
	SourceDir      string  `json:"source_dir"`
	SnapshotSHA256 string  `json:"snapshot_sha256,omitempty"`
	Speed          float64 `json:"speed,omitempty"`
	BudgetUSD      float64 `json:"budget_usd"`
	DemoOnly       bool    `json:"demo_only"`
}

// SimSummaryPayload is the sim.summary record.
type SimSummaryPayload struct {
	SimHash        string  `json:"sim_hash"`
	EventsReplayed int     `json:"events_replayed"`
	Buys           int     `json:"buys"`
	Fills          int     `json:"fills"`
	SimPnLUSD      float64 `json:"sim_pnl_usd"`
	SimFeesUSD     float64 `json:"sim_fees_usd"`
	BudgetSpentUSD float64 `json:"budget_spent_usd"`
}

// SimBudgetReachedPayload is the sim.budget_reached record.
type SimBudgetReachedPayload struct {
	BudgetUSD      float64 `json:"budget_usd"`
	SpentUSD       float64 `json:"spent_usd"`
	EventsReplayed int     `json:"events_replayed"`
}
