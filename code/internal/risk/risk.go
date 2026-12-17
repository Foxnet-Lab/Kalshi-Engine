// Package risk implements the durable risk ledger (§7), single-writer atomic
// risk_state.json (schema v2), boot reconcile, UTC-day/hour rollover,
// seen_settlements dedup (§I7), §18.5.1 three-key arming + KILL_SWITCH +
// graduation ladder, and §18.7 per-dependency resilience breakers.
//
// Lock discipline (M3-AUD-03): EVERY mutation method takes l.mu ONCE, applies
// the state change, calls persistLocked() INSIDE the critical section, then
// unlocks — never `defer l.persist()` ahead of `defer l.mu.Unlock()` (LIFO
// ordering lets a second goroutine race l.st and the .tmp rename).
package risk

import (
	"context"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"sync"
	"time"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/domain"
)

// SchemaVersion is the current risk_state.json schema.
const SchemaVersion = 2

// maxSeenSettlements bounds the append-only seen_settlements list (M3-AUD-07).
const maxSeenSettlements = 2000

// Options carries the configured caps the ledger enforces/persists.
type Options struct {
	MaxDailyExposure   float64
	MaxDailyLoss       float64
	MarketCapDollars   float64
	SeriesCapDollars   float64
	EquityFractionCap  float64
	MaxRestingOrders   int
	UWHourlyBudget     int
	MarketCapContracts float64
}

// Ledger is the single-writer durable risk state.
type Ledger struct {
	path string
	bus  *audit.Bus
	opts Options
	dir  []string // KILL_SWITCH search dirs

	mu sync.Mutex
	st domain.RiskState
}

// Open loads risk_state.json (schema v2) or starts a fresh one. A blocked
// boot reconcile (unreadable/writable store) sets RiskLocked=true — read planes
// + copilot stay up (fail-safe, I1).
func Open(path string, bus *audit.Bus, opts Options, dirs ...string) (*Ledger, error) {
	if opts.MaxDailyExposure <= 0 {
		opts.MaxDailyExposure = 5
	}
	if opts.MaxDailyLoss <= 0 {
		opts.MaxDailyLoss = 3
	}
	if opts.MarketCapDollars <= 0 {
		opts.MarketCapDollars = 3
	}
	if opts.SeriesCapDollars <= 0 {
		opts.SeriesCapDollars = 3
	}
	if opts.EquityFractionCap <= 0 {
		opts.EquityFractionCap = 0.15
	}
	if opts.MaxRestingOrders <= 0 {
		opts.MaxRestingOrders = 10
	}
	if opts.UWHourlyBudget <= 0 {
		opts.UWHourlyBudget = 5
	}
	if opts.MarketCapContracts <= 0 {
		opts.MarketCapContracts = 3
	}
	l := &Ledger{path: path, bus: bus, opts: opts, dir: dirs}
	raw, err := os.ReadFile(path)
	if err == nil {
		if err := json.Unmarshal(raw, &l.st); err != nil {
			l.st.RiskLocked = true
			l.st.HardLocks = append(l.st.HardLocks, "risk_state.unreadable")
		}
	}
	if l.st.PerTicker == nil {
		l.st.PerTicker = map[string]domain.TickerRisk{}
	}
	if l.st.PerSeries == nil {
		l.st.PerSeries = map[string]domain.SeriesRisk{}
	}
	if l.st.SeenSettlements == nil {
		l.st.SeenSettlements = []string{}
	}
	if l.st.LaneTiers == nil {
		l.st.LaneTiers = map[string]string{}
	}
	if l.st.SchemaVersion == 0 {
		l.st.SchemaVersion = SchemaVersion
	}
	l.st.MaxDailyExposure, l.st.MaxDailyLoss = opts.MaxDailyExposure, opts.MaxDailyLoss
	l.st.UWHourlyBudget = opts.UWHourlyBudget
	if l.st.Now.IsZero() {
		l.st.Now = time.Now().UTC()
	}
	if err := l.persist(); err != nil {
		l.st.RiskLocked = true
		l.st.HardLocks = append(l.st.HardLocks, "risk_state.unwritable")
	}
	return l, nil
}

// Snapshot returns the immutable ledger view for the pure gates.
func (l *Ledger) Snapshot() domain.RiskState {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.st.Now = time.Now().UTC()
	return cloneRisk(l.st)
}

// SetNow stamps the ledger clock (tests).
func (l *Ledger) SetNow(now time.Time) {
	l.mu.Lock()
	l.st.Now = now
	_ = l.persistLocked()
	l.mu.Unlock()
}

// RiskLocked reports the fail-safe state.
func (l *Ledger) RiskLocked() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.st.RiskLocked
}

// RecordFill applies a filled ENTRY or EXIT to the ledger atomically.
//
// ENTRY (size >= 0): accumulates Held/EntryAvg/ExposureDollars (per-ticker +
// per-series), stamps the entry LastFill*, and adds to DailyExposureUsed.
//
// EXIT (size < 0): releases the pro-rata COST BASIS (EntryAvg*closed, clamped
// >= 0) from per-ticker + per-series exposure, adds max(0, cost - proceeds) to
// RealizedLossToday, ZEROES EntryAvg when fully closed, PRESERVES the entry
// LastFill* (I6 anti-martingale), and NEVER credits DailyExposureUsed intraday
// (M4-AUD-03).
//
// The I4 hourly budget is metered EXCLUSIVELY by CommitPlacement; every caller
// passes budgetOK=false (the param is retained for caller clarity only).
func (l *Ledger) RecordFill(m domain.Market, price, size float64, corr, passFP string, passTS time.Time, budgetOK bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	tr := l.st.PerTicker[m.Ticker]
	sr := l.st.PerSeries[m.Series]
	if size < 0 {
		// ---- EXIT (risk-reducing) ----
		closed := -size
		costBasis := tr.EntryAvg * closed
		proceeds := price * closed
		tr.Held += size
		tr.ExposureDollars = math.Max(0, tr.ExposureDollars-costBasis)
		sr.ExposureDollars = math.Max(0, sr.ExposureDollars-costBasis)
		if tr.Held == 0 {
			tr.EntryAvg = 0
			tr.Side = ""
		}
		if loss := costBasis - proceeds; loss > 0 {
			l.st.RealizedLossToday += loss
			l.maybeBreachDailyLossLocked()
		}
		l.st.PerTicker[m.Ticker] = tr
		l.st.PerSeries[m.Series] = sr
		_ = l.persistLocked()
		return
	}
	// ---- ENTRY ----
	fillCost := price * size
	oldHeld := tr.Held
	tr.Held += size
	tr.LastFillPrice = price
	tr.LastFillAt = passTS
	tr.EntryAvg = (tr.EntryAvg*oldHeld + fillCost) / math.Max(tr.Held, 1)
	tr.ExposureDollars += fillCost
	tr.LastFillPassFingerprint = passFP
	l.st.PerTicker[m.Ticker] = tr
	sr.ExposureDollars += fillCost
	sr.LastFillPrice = price
	sr.LastFillAt = passTS
	sr.LastFillPassFingerprint = passFP
	l.st.PerSeries[m.Series] = sr
	l.st.DailyExposureUsed += fillCost
	// I4 (M4-AUD-03): the hourly placement budget is metered EXCLUSIVELY by
	// CommitPlacement — fills never increment it. The budgetOK parameter is
	// retained for caller clarity only and is deliberately IGNORED.
	_ = budgetOK
	_ = corr
	_ = l.persistLocked()
}

// CommitPlacement meters one approved placement against the rolling-hour
// budget (I4 — placement-only, persists across restarts).
func (l *Ledger) CommitPlacement(now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if now.Sub(l.st.HourWindowStart) >= time.Hour {
		l.st.HourWindowStart = now
		l.st.HourlyOrdersUsed = 0
	}
	if l.st.HourlyOrdersUsed >= l.st.UWHourlyBudget {
		return false
	}
	l.st.HourlyOrdersUsed++
	_ = l.persistLocked()
	return true
}

// RecordSettle applies a settled outcome once (seen_settlements dedup, I7) with
// SIGNED realized loss (M4-AUD-03):
//   - YES (size > 0): loses when outcome < entry; loss = (entry - outcome)*size.
//   - NO  (size < 0): keeps the YES-leg entry price; NO loses when outcome >
//     entry (NO wins on outcome < 0.5, loses on > 0.5): loss = (outcome-entry)*(-size).
//   - scalar (0 < outcome < 1): the same formulas give proportional loss.
//
// Wins never offset (realized-loss-only stop, §7/F14). The settlement ZEROES
// the ticker position (Held/ExposureDollars/EntryAvg) and decrements the
// series exposure (clamped >= 0). Returns true when newly applied.
func (l *Ledger) RecordSettle(ticker, series string, outcome float64, settleTS time.Time, entry, size float64) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	key := ticker + "@" + settleTS.Format(time.RFC3339Nano)
	for _, s := range l.st.SeenSettlements {
		if s == key {
			return false
		}
	}
	l.st.SeenSettlements = append(l.st.SeenSettlements, key)
	l.boundSeenLocked()
	tr := l.st.PerTicker[ticker]
	sr := l.st.PerSeries[series]
	exposure := tr.ExposureDollars

	var loss float64
	contracts := math.Abs(size)
	if contracts > 0 {
		if size >= 0 {
			if per := entry - outcome; per > 0 {
				loss = per * contracts
			}
		} else {
			if per := outcome - entry; per > 0 {
				loss = per * contracts
			}
		}
	}
	if loss > 0 {
		l.st.RealizedLossToday += loss
		l.maybeBreachDailyLossLocked()
	}
	// Position fully settled: zero the ticker, decrement series exposure.
	tr.Held = 0
	tr.ExposureDollars = 0
	tr.EntryAvg = 0
	tr.Side = ""
	l.st.PerTicker[ticker] = tr
	sr.ExposureDollars = math.Max(0, sr.ExposureDollars-exposure)
	l.st.PerSeries[series] = sr
	_ = l.persistLocked()
	return true
}

// maybeBreachDailyLossLocked trips the daily-loss hard lock (caller holds mu).
func (l *Ledger) maybeBreachDailyLossLocked() {
	if l.st.RealizedLossToday > l.st.MaxDailyLoss {
		l.st.RiskLocked = true
		if !containsStr(l.st.HardLocks, "daily_loss_breached") {
			l.st.HardLocks = append(l.st.HardLocks, "daily_loss_breached")
		}
	}
}

// boundSeenLocked evicts the OLDEST seen-selection keys past the cap so
// risk_state.json cannot grow without bound (M3-AUD-07).
func (l *Ledger) boundSeenLocked() {
	if len(l.st.SeenSettlements) > maxSeenSettlements {
		l.st.SeenSettlements = l.st.SeenSettlements[len(l.st.SeenSettlements)-maxSeenSettlements:]
	}
}

// RollDay rolls a fresh UTC day: exposure/loss/hourly reset and the
// daily_loss_breached hard lock CLEARS (audited) — the reset is not silent.
func (l *Ledger) RollDay(now time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	day := now.Format("2006-01-02")
	if l.st.UTCDay == "" {
		l.st.UTCDay = day
		_ = l.persistLocked()
		return
	}
	if l.st.UTCDay != day {
		l.st.UTCDay = day
		l.st.DailyExposureUsed = 0
		l.st.RealizedLossToday = 0
		l.st.HourlyOrdersUsed = 0
		l.st.HourWindowStart = now
		hadLoss := containsStr(l.st.HardLocks, "daily_loss_breached")
		l.st.HardLocks = removeStr(l.st.HardLocks, "daily_loss_breached")
		l.st.RiskLocked = len(l.st.HardLocks) > 0
		_ = l.persistLocked()
		if hadLoss && l.bus != nil {
			_ = l.bus.Publish(domain.Event{V: 1, Type: domain.EvBanner, Agent: "risk",
				Payload: domain.BannerPayload{Text: "daily_loss_breached reset at UTC day rollover"}})
		}
	}
}

// SetEquity updates the ledger equity (from the account balance).
func (l *Ledger) SetEquity(e float64) {
	l.mu.Lock()
	l.st.Equity = e
	_ = l.persistLocked()
	l.mu.Unlock()
}

// AddRevenue records a realized win into equity (no loss offsetting).
func (l *Ledger) AddRevenue(v float64) {
	l.mu.Lock()
	l.st.Equity += v
	_ = l.persistLocked()
	l.mu.Unlock()
}

// SetRestingOrders updates the resting order count from the P0 reconcile.
func (l *Ledger) SetRestingOrders(n int) {
	l.mu.Lock()
	l.st.RestingOrders = n
	_ = l.persistLocked()
	l.mu.Unlock()
}

// AddHardLock / ClearHardLock maintain the §18.7 hard-lock set.
func (l *Ledger) AddHardLock(reason string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !containsStr(l.st.HardLocks, reason) {
		l.st.HardLocks = append(l.st.HardLocks, reason)
	}
	l.st.RiskLocked = true
	_ = l.persistLocked()
}

func (l *Ledger) ClearHardLock(reason string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.st.HardLocks = removeStr(l.st.HardLocks, reason)
	l.st.RiskLocked = len(l.st.HardLocks) > 0 || containsStr(l.st.HardLocks, "daily_loss_breached")
	_ = l.persistLocked()
}

// SetQPUSlate / SetQPULane update the QPU projection state for the gates.
func (l *Ledger) SetQPUSlate(slate *domain.QPUSlate, mode string, frozen bool) {
	l.mu.Lock()
	l.st.QPUSlate = slate
	l.st.QPULaneMode = mode
	l.st.QPULaneFrozen = frozen
	_ = l.persistLocked()
	l.mu.Unlock()
}

// SetLaneCalibration records the forward-settled lane counts + edge policies.
func (l *Ledger) SetLaneCalibration(calibN map[string]int, edges map[string]domain.EdgeSlicePolicy) {
	l.mu.Lock()
	l.st.CalibN = calibN
	l.st.EdgePolicies = edges
	_ = l.persistLocked()
	l.mu.Unlock()
}

// LaneTier reports a lane's graduation tier (default paper).
func (l *Ledger) LaneTier(lane string) string {
	l.mu.Lock()
	defer l.mu.Unlock()
	if t, ok := l.st.LaneTiers[lane]; ok {
		return t
	}
	return "paper"
}

// persistLocked writes risk_state.json atomically (tmp + fsync + rename);
// MUST be called while holding l.mu (M3-AUD-03).
func (l *Ledger) persistLocked() error {
	l.st.SchemaVersion = SchemaVersion
	raw, err := json.MarshalIndent(&l.st, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(l.path), 0o755); err != nil {
		return err
	}
	tmp := l.path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(raw); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	_ = f.Close()
	return os.Rename(tmp, l.path)
}

// persist is the unlocked wrapper (Open/Flush) — takes the lock itself.
func (l *Ledger) persist() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.persistLocked()
}

// Flush persists the current state (5s cadence flush + on change).
func (l *Ledger) Flush() {
	l.mu.Lock()
	_ = l.persistLocked()
	l.mu.Unlock()
}

// Run is the daemon loop: UTC-day rollover, KILL_SWITCH check, 5s flush.
func (l *Ledger) Run(ctx context.Context) {
	tk := time.NewTicker(5 * time.Second)
	defer tk.Stop()
	for {
		select {
		case <-ctx.Done():
			l.Flush()
			return
		case now := <-tk.C:
			l.RollDay(now.UTC())
			l.CheckKillSwitch(l.dir...)
			l.Flush()
		}
	}
}

// Reconcile is the blocking boot reconcile: the P0 exchange reads feed the
// ledger, and any persisted ticker MISSING from the reconciled inventory is
// ZEROED (M3-AUD-01). A failure leaves RiskLocked=true (fail-safe I1).
func (l *Ledger) Reconcile(ctx context.Context, src InventorySource) {
	if src == nil {
		l.AddHardLock("reconcile.unavailable")
		return
	}
	inv, err := src.Inventory(ctx)
	if err != nil {
		l.AddHardLock("reconcile.failed: " + err.Error())
		return
	}
	l.mu.Lock()
	seen := map[string]bool{}
	for _, pos := range inv.Positions {
		tr := l.st.PerTicker[pos.Ticker]
		if pos.Count < 0 {
			// NO-side / short exposure: the engine manages YES-leg contracts
			// ONLY, so a signed count must never enter the gate math — a
			// negative Held*EntryAvg would INFLATE gwCap headroom. Hard-lock
			// trading with a clear reason and keep the position out of the
			// YES-side ledger (M3H1-AUD-02).
			tr.Side = pos.Side
			tr.Held = 0
			tr.EntryAvg = 0
			tr.ExposureDollars = math.Abs(pos.ExposureDollars)
			l.st.PerTicker[pos.Ticker] = tr
			seen[pos.Ticker] = true
			if !containsStr(l.st.HardLocks, "no_side_position:"+pos.Ticker) {
				l.st.HardLocks = append(l.st.HardLocks, "no_side_position:"+pos.Ticker)
			}
			l.st.RiskLocked = true
			continue
		}
		tr.Held = pos.Count
		if pos.ExposureDollars > 0 {
			tr.ExposureDollars = pos.ExposureDollars
		}
		if pos.Count != 0 {
			tr.EntryAvg = pos.EntryCost / math.Abs(pos.Count)
		}
		l.st.PerTicker[pos.Ticker] = tr
		seen[pos.Ticker] = true
	}
	// A ticker absent from live inventory: ZERO the position (Held /
	// ExposureDollars / EntryAvg) but PRESERVE the PerTicker entry so
	// LastFillPrice / LastFillAt / LastFillPassFingerprint survive restart for
	// the I6 anti-martingale re-entry guard (M3H1-AUD-05).
	for tk := range l.st.PerTicker {
		if seen[tk] {
			continue
		}
		tr := l.st.PerTicker[tk]
		tr.Held = 0
		tr.ExposureDollars = 0
		tr.EntryAvg = 0
		l.st.PerTicker[tk] = tr
	}
	resting := 0
	for _, o := range inv.Orders {
		if o.Status == "resting" && o.Remaining > 0 {
			resting++
		}
	}
	l.st.RestingOrders = resting
	for _, f := range inv.Fills {
		if f.TS.IsZero() {
			continue
		}
		key := "recon:" + f.Ticker + "@" + f.TS.UTC().Format(time.RFC3339Nano)
		if !containsStr(l.st.SeenSettlements, key) {
			l.st.SeenSettlements = append(l.st.SeenSettlements, key)
		}
	}
	l.boundSeenLocked()
	_ = l.persistLocked()
	l.mu.Unlock()
}

func cloneRisk(r domain.RiskState) domain.RiskState {
	r.PerTicker = cloneTickers(r.PerTicker)
	r.PerSeries = cloneSeries(r.PerSeries)
	r.SeenSettlements = append([]string(nil), r.SeenSettlements...)
	r.HardLocks = append([]string(nil), r.HardLocks...)
	if len(r.LaneTiers) > 0 {
		cp := make(map[string]string, len(r.LaneTiers))
		for k, v := range r.LaneTiers {
			cp[k] = v
		}
		r.LaneTiers = cp
	}
	if len(r.CalibN) > 0 {
		cp := make(map[string]int, len(r.CalibN))
		for k, v := range r.CalibN {
			cp[k] = v
		}
		r.CalibN = cp
	}
	if len(r.EdgePolicies) > 0 {
		cp := make(map[string]domain.EdgeSlicePolicy, len(r.EdgePolicies))
		for k, v := range r.EdgePolicies {
			cp[k] = v
		}
		r.EdgePolicies = cp
	}
	return r
}

func cloneTickers(m map[string]domain.TickerRisk) map[string]domain.TickerRisk {
	out := map[string]domain.TickerRisk{}
	for k, v := range m {
		out[k] = v
	}
	return out
}

func cloneSeries(m map[string]domain.SeriesRisk) map[string]domain.SeriesRisk {
	out := map[string]domain.SeriesRisk{}
	for k, v := range m {
		out[k] = v
	}
	return out
}

func containsStr(s []string, w string) bool {
	for _, v := range s {
		if v == w {
			return true
		}
	}
	return false
}

func removeStr(s []string, w string) []string {
	out := s[:0]
	for _, v := range s {
		if v != w {
			out = append(out, v)
		}
	}
	return out
}

// --- Inventory DTO (the reconcile seam: exchange maps its wire rows here) ---

type Position struct {
	Ticker          string
	Side            string
	Count           float64 // SIGNED (position_fp)
	EntryCost       float64
	ExposureDollars float64
}

type Order struct {
	OrderID      string
	Ticker       string
	Side         string
	Status       string
	Remaining    float64
	RestingPrice float64 // yes_price_dollars (or 1 - no_price_dollars) — M3-AUD-01
}

type Fill struct {
	Ticker string
	Side   string
	Count  float64
	Price  float64
	TS     time.Time
}

type Inventory struct {
	Positions []Position
	Orders    []Order
	Fills     []Fill
}

// InventorySource is the P0 portfolio read consumed by the boot reconcile.
type InventorySource interface {
	Inventory(ctx context.Context) (Inventory, error)
}
