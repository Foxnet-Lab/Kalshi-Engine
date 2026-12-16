package research

// Underwriter v2 (§10, I4): an ADVISOR with a budget. It consumes the real
// exchange close_time and status (never now+2h guesses) and emits
// underwrite.plan. Approved placements count against --uw-hourly-budget
// (default 5/hr, persisted across restarts in uw_budget.json); vetoes
// (illiquid | thin_edge | status_misread | calibration_reject) are diagnostic
// metrics only and NEVER consume budget. On --uw-timeout the underwriter
// fails open to static caps + an UNDERWRITER_UNAVAILABLE banner — the
// pipeline never halts.

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"time"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/domain"
)

const (
	uwBannerUnavailable = "UNDERWRITER_UNAVAILABLE"

	uwVetoIlliquid          = "illiquid"
	uwVetoThinEdge          = "thin_edge"
	uwVetoStatusMisread     = "status_misread"
	uwVetoCalibrationReject = "calibration_reject"
	uwVetoNone              = "none"
)

// Advisor is the injectable advisory core (default is local caps/veto logic;
// tests inject slow advisors to exercise the fail-open path).
type Advisor func(ctx context.Context, m domain.Market, b domain.Book, est domain.CommunicatorEstimatePayload) (domain.UnderwritePlan, error)

// UnderwriterOptions configures the v2 underwriter.
type UnderwriterOptions struct {
	Bus          *audit.Bus
	HourlyBudget int           // --uw-hourly-budget (default 5)
	Timeout      time.Duration // --uw-timeout (default 10s)
	BudgetFile   string        // persistence path (default ~/.kalshi/data/uw_budget.json)
	Advisor      Advisor       // nil = default advisory core
	MinDepth     float64       // liquidity floor (contracts; default 5)
	MinEdge      float64       // edge floor (default 0.02 = 2c)
	CalConfFloor float64       // calibration confidence floor (default 0.9)
	StaticCap    float64       // fail-open MaxContracts cap (default 3)
}

// budgetState is the persisted hourly ledger (atomic tmp+rename+fsync).
type budgetState struct {
	HourlyUsed  int       `json:"hourly_used"`
	WindowStart time.Time `json:"window_start"`
}

// Underwriter is the I4 advisor.
type Underwriter struct {
	bus      *audit.Bus
	budget   int
	timeout  time.Duration
	file     string
	advisor  Advisor
	minDepth float64
	minEdge  float64
	calConf  float64
	static   float64

	mu      sync.Mutex
	hourly  int
	window  time.Time
	vetoes  map[string]int // diagnostic metric (never a throttle)
	loaded  bool
	unavail bool
}

// NewUnderwriter builds the v2 underwriter.
func NewUnderwriter(o UnderwriterOptions) *Underwriter {
	if o.HourlyBudget <= 0 {
		o.HourlyBudget = 5
	}
	if o.Timeout <= 0 {
		o.Timeout = 10 * time.Second
	}
	if o.BudgetFile == "" {
		o.BudgetFile = filepath.Join(uwDataDir(), "uw_budget.json")
	}
	if o.MinDepth <= 0 {
		o.MinDepth = 5
	}
	if o.MinEdge <= 0 {
		o.MinEdge = 0.02
	}
	if o.CalConfFloor <= 0 {
		o.CalConfFloor = 0.9
	}
	if o.StaticCap <= 0 {
		o.StaticCap = 3
	}
	return &Underwriter{
		bus: o.Bus, budget: o.HourlyBudget, timeout: o.Timeout, file: o.BudgetFile,
		advisor: o.Advisor, minDepth: o.MinDepth, minEdge: o.MinEdge, calConf: o.CalConfFloor,
		static: o.StaticCap, window: time.Now().UTC(), vetoes: map[string]int{},
	}
}

func uwDataDir() string {
	if h, err := os.UserHomeDir(); err == nil {
		return filepath.Join(h, ".kalshi", "data")
	}
	return ".kalshi/data"
}

// load reads the persisted budget (rolling hour: a window older than 1h resets).
func (u *Underwriter) load() {
	if u.loaded {
		return
	}
	u.loaded = true
	now := time.Now().UTC()
	raw, err := os.ReadFile(u.file)
	if err != nil {
		u.window = now
		return
	}
	var st budgetState
	if err := json.Unmarshal(raw, &st); err != nil {
		u.window = now
		return
	}
	if st.WindowStart.IsZero() {
		u.window = now
		return
	}
	if now.Sub(st.WindowStart) >= time.Hour {
		u.window = now
		u.hourly = 0
		return
	}
	u.window = st.WindowStart
	u.hourly = st.HourlyUsed
	if u.hourly < 0 {
		u.hourly = 0
	}
}

// persist writes the budget atomically (tmp + rename + fsync — AGENTS.md
// Contract Discipline) and ignores write errors (advisory bookkeeping must
// never halt the pipeline).
func (u *Underwriter) persistLocked() {
	if u.file == "" {
		return
	}
	st := budgetState{HourlyUsed: u.hourly, WindowStart: u.window}
	raw, _ := json.Marshal(st)
	if err := os.MkdirAll(filepath.Dir(u.file), 0o755); err != nil {
		return
	}
	tmp := u.file + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return
	}
	if _, err := f.Write(append(raw, '\n')); err != nil {
		_ = f.Close()
		return
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return
	}
	_ = f.Close()
	_ = os.Rename(tmp, u.file)
}

// HourlyUsed reports approved placements in the current rolling hour.
func (u *Underwriter) HourlyUsed() int {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.load()
	return u.hourly
}

// Vetoes is the diagnostic metric (never a throttle — I4).
func (u *Underwriter) Vetoes() map[string]int {
	u.mu.Lock()
	defer u.mu.Unlock()
	out := make(map[string]int, len(u.vetoes))
	for k, v := range u.vetoes {
		out[k] = v
	}
	return out
}

// Underwrite produces the advisory plan for a market. The budget check is
// local and fast; the ADVISORY core runs under --uw-timeout and fails open to
// static caps + UNDERWRITER_UNAVAILABLE banner on timeout (I4).
func (u *Underwriter) Underwrite(ctx context.Context, m domain.Market, b domain.Book, est domain.CommunicatorEstimatePayload, corr string) (domain.UnderwritePlan, error) {
	u.mu.Lock()
	u.load()
	exhausted := u.hourly >= u.budget
	u.mu.Unlock()

	if exhausted {
		plan := domain.UnderwritePlan{Approved: false, Veto: "", Reason: "hourly_budget_exhausted"}
		u.emit(plan, m.Ticker, corr)
		return plan, nil
	}

	advisor := u.advisor
	if advisor == nil {
		advisor = u.defaultAdvisor
	}
	decCtx, cancel := context.WithTimeout(ctx, u.timeout)
	defer cancel()
	res := make(chan domain.UnderwritePlan, 1)
	errs := make(chan error, 1)
	go func() {
		p, err := advisor(decCtx, m, b, est)
		if err != nil {
			errs <- err
			return
		}
		res <- p
	}()

	var plan domain.UnderwritePlan
	select {
	case plan = <-res:
	case err := <-errs:
		return domain.UnderwritePlan{}, err
	case <-decCtx.Done():
		// Fail-open (§18.7/I4): static caps + banner, pipeline never halts.
		u.banner(uwBannerUnavailable, m.Ticker, corr)
		plan = domain.UnderwritePlan{
			Approved:     true,
			MaxContracts: u.static,
			MaxPrice:     pxyOrAsk(b),
			MinEdge:      u.minEdge,
			Veto:         uwVetoNone,
			Reason:       "static caps (underwriter unavailable)",
		}
	}

	if plan.Veto != uwVetoNone && plan.Veto != "" {
		u.mu.Lock()
		u.vetoes[plan.Veto]++
		u.mu.Unlock()
	}
	// I4 (M2-AUD-03): the advisory pass NEVER meters the budget — the budget
	// counts APPROVED ORDER PLACEMENTS, which only gate 9 knows about. Metering
	// happens in CommitPlacement when an order is actually placed.
	u.emit(plan, m.Ticker, corr)
	return plan, nil
}

// CommitPlacement meters ONE approved order placement against the rolling
// hourly budget (I4, M2-AUD-03). Read-only research sweeps call Underwrite
// without consuming; gate 9 calls CommitPlacement only when an order is
// actually placed. Returns false when the budget is exhausted (placement
// blocked, advisory state unchanged). Persisted across restarts.
func (u *Underwriter) CommitPlacement() bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.load()
	now := time.Now().UTC()
	if now.Sub(u.window) >= time.Hour { // rolling-hour rollover
		u.window = now
		u.hourly = 0
	}
	if u.hourly >= u.budget {
		return false
	}
	u.hourly++
	u.persistLocked()
	return true
}

func pxyOrAsk(b domain.Book) float64 {
	if b.YesAsk > 0 {
		return b.YesAsk
	}
	return 0.5
}

func (u *Underwriter) defaultAdvisor(ctx context.Context, m domain.Market, b domain.Book, est domain.CommunicatorEstimatePayload) (domain.UnderwritePlan, error) {
	// 1) status_misread: never underwrite from now+2h guesses — the real
	// exchange status and close_time must be present and open.
	status := m.Status
	if status != "active" && status != "open" {
		return domain.UnderwritePlan{Approved: false, Veto: uwVetoStatusMisread, Reason: "market status " + status}, nil
	}
	if m.CloseAt.IsZero() {
		return domain.UnderwritePlan{Approved: false, Veto: uwVetoStatusMisread, Reason: "missing close_time"}, nil
	}
	// 2) illiquid: no book depth floor.
	if b.YesSize+b.NoSize < u.minDepth || (b.YesBid == nil && b.YesAsk <= 0) {
		return domain.UnderwritePlan{Approved: false, Veto: uwVetoIlliquid, Reason: "depth below floor"}, nil
	}
	// 3) thin_edge: expected edge vs the resting ask under the floor.
	if b.YesAsk > 0 {
		edge := est.Probability - b.YesAsk
		if edge < u.minEdge {
			return domain.UnderwritePlan{Approved: false, Veto: uwVetoThinEdge, Reason: "edge below floor"}, nil
		}
	}
	// 4) calibration_reject: the estimator must come with calibrated confidence.
	if est.Confidence < u.calConf {
		return domain.UnderwritePlan{Approved: false, Veto: uwVetoCalibrationReject, Reason: "low calibration confidence"}, nil
	}
	// Advisory approval within caps.
	return domain.UnderwritePlan{
		Approved:     true,
		MaxContracts: u.static,
		MaxPrice:     min(pxyOrAsk(b), est.Probability+0.01),
		MinEdge:      u.minEdge,
		Veto:         uwVetoNone,
		Reason:       "approved",
	}, nil
}

func (u *Underwriter) banner(text, ticker, corr string) {
	if u.bus == nil {
		return
	}
	u.mu.Lock()
	u.unavail = text == uwBannerUnavailable
	u.mu.Unlock()
	_ = u.bus.Publish(domain.Event{V: 1, Type: domain.EvBanner, Agent: "underwriter", Ticker: ticker, CorrelationID: corr,
		Payload: domain.BannerPayload{Text: text}})
}

func (u *Underwriter) emit(plan domain.UnderwritePlan, ticker, corr string) {
	if u.bus == nil {
		return
	}
	payload := domain.UnderwritePlanPayload{
		Approved: plan.Approved, MaxContracts: plan.MaxContracts, MaxPrice: plan.MaxPrice,
		MinEdge: plan.MinEdge, Veto: plan.Veto, Reason: plan.Reason,
	}
	_ = u.bus.Publish(domain.Event{V: 1, Type: domain.EvUnderwritePlan, Agent: "underwriter", Ticker: ticker, CorrelationID: corr, Payload: payload})
}

// Unavailable reports whether the fail-open path has been hit (banner state).
func (u *Underwriter) Unavailable() bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.unavail
}
