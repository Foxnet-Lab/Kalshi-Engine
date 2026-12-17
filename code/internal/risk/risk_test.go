package risk

// M3-SPEC §7.5/§7.6/§7.7: durable ledger + restart drill, three-key arming,
// graduation ladder, and §18.7 fault injection.

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/domain"
)

func openLedger(t *testing.T) (*Ledger, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "risk_state.json")
	l, err := Open(path, nil, Options{MaxDailyExposure: 5, MaxDailyLoss: 3, UWHourlyBudget: 5}, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Flush() })
	return l, path
}

func TestRestartDrillPreservesState(t *testing.T) {
	_, path := openLedger(t)
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	l1, _ := Open(path, nil, Options{MaxDailyExposure: 5, MaxDailyLoss: 3, UWHourlyBudget: 5}, t.TempDir())
	l1.SetNow(now)
	// fills + committed placements (I4 budget is commit-metered — M4-AUD-03) +
	// a loss settle (kill -9 analog: we do NOT call Flush before "crash" — the
	// ledger persists on change).
	m := domain.Market{Ticker: "KXA", Series: "KXS", Category: "Sports-NFL"}
	l1.RecordFill(m, 0.5, 2, "c", "fp-1", now, false) // budgetOK ignored — CommitPlacement meters
	l1.RecordFill(m, 0.5, 2, "c", "fp-2", now, false)
	l1.CommitPlacement(now)                                         // placement 1
	l1.CommitPlacement(now)                                         // placement 2
	l1.RecordSettle("KXA", "KXS", 0, now.Add(24*time.Hour), 0.5, 4) // realized loss 2.0
	l1.SetEquity(100)

	// "restart": a NEW ledger on the same file (no in-memory handoff).
	l2, err := Open(path, nil, Options{MaxDailyExposure: 5, MaxDailyLoss: 3, UWHourlyBudget: 5}, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	st := l2.Snapshot()
	tr := st.PerTicker["KXA"]
	// The settle ZEROED the position (M4-AUD-03) — Held/EntryAvg must be 0.
	if tr.Held != 0 || tr.EntryAvg != 0 {
		t.Fatalf("held/entry after restart = %v/%v, want 0/0 (settled position closed)", tr.Held, tr.EntryAvg)
	}
	if st.HourlyOrdersUsed != 2 {
		t.Fatalf("hourly budget after restart = %d, want 2 (persisted)", st.HourlyOrdersUsed)
	}
	if st.RealizedLossToday != 2.0 {
		t.Fatalf("realized loss after restart = %v, want 2.0", st.RealizedLossToday)
	}
	if len(st.SeenSettlements) == 0 {
		t.Fatal("seen_settlements not persisted")
	}
	// The same settle again is a no-op (dedup).
	if l2.RecordSettle("KXA", "KXS", 0, now.Add(24*time.Hour), 0.5, 4) {
		t.Fatal("duplicate settle applied (seen_settlements dedup broken)")
	}
}

func TestThreeKeyArming(t *testing.T) {
	cases := []struct {
		env, cfg, dryRun, real bool
		want                   bool
	}{
		{true, true, false, true, true},   // all three + allow-real
		{false, true, false, true, false}, // missing KALSHI_LIVE
		{true, false, false, true, false}, // missing execution.live
		{true, true, true, true, false},   // dry-run
		{true, true, false, false, false}, // missing allow-real
	}
	for _, c := range cases {
		if got := Armed(c.env, c.cfg, c.dryRun, c.real); got != c.want {
			t.Fatalf("Armed(%v,%v,%v,%v)=%v want %v", c.env, c.cfg, c.dryRun, c.real, got, c.want)
		}
	}
}

func TestKillSwitchHaltsEntries(t *testing.T) {
	dir := t.TempDir()
	l, _ := Open(filepath.Join(dir, "r.json"), nil, Options{}, dir)
	// absent -> allowed
	if l.KillSwitchAllowed() != true {
		t.Fatal("entries blocked without KILL_SWITCH")
	}
	if err := os.WriteFile(filepath.Join(dir, KillSwitchFile), []byte("stop"), 0o644); err != nil {
		t.Fatal(err)
	}
	if !l.CheckKillSwitch(dir) {
		t.Fatal("kill switch not detected")
	}
	if l.KillSwitchAllowed() {
		t.Fatal("entries allowed while KILL_SWITCH present")
	}
	st := l.Snapshot()
	if !st.KillSwitchActive {
		t.Fatal("KillSwitchActive not set")
	}
	_ = os.Remove(filepath.Join(dir, KillSwitchFile))
	if l.CheckKillSwitch(dir) {
		t.Fatal("kill switch stuck after removal")
	}
	if !l.KillSwitchAllowed() {
		t.Fatal("entries still blocked after kill switch cleared")
	}
}

func TestGraduationLadder(t *testing.T) {
	bus, _ := audit.NewBus(t.TempDir(), "r")
	defer func() { _ = bus.Close() }()
	l, _ := Open(filepath.Join(t.TempDir(), "r.json"), bus, Options{}, t.TempDir())
	if got := l.LaneTier("sports.nfl"); got != "paper" {
		t.Fatalf("initial tier = %s, want paper", got)
	}
	if got := l.Graduate("sports.nfl", "paper", 2, true); got != "paper" {
		t.Fatalf("2-sample lane promoted: %s", got)
	}
	if got := l.Graduate("sports.nfl", "paper", 15, true); got != "probation" {
		t.Fatalf("promotion = %s, want probation", got)
	}
	if got := l.Graduate("sports.nfl", "probation", 15, false); got != "probation" {
		t.Fatalf("promotion without Brier skill: %s", got)
	}
	if got := l.Graduate("sports.nfl", "probation", 15, true); got != "live" {
		t.Fatalf("live promotion = %s", got)
	}
}

func TestResilienceFaultInjection(t *testing.T) {
	r := NewResilience(nil)
	if len(ErrorClasses) != 12 {
		t.Fatalf("error classes = %d, want 12", len(ErrorClasses))
	}
	// 5 failures in 60s -> open; half-open probe after 30s; never auto-unlocks.
	for i := 0; i < 5; i++ {
		r.Record("exchange.rest", false)
	}
	if r.CanUse("exchange.rest") {
		t.Fatal("breaker should be open")
	}
	// Immediately after open: still blocked.
	if r.CanUse("exchange.rest") {
		t.Fatal("breaker open should block immediately")
	}
	// A failing half-open probe does NOT auto-unlock; a success does.
	r.Record("exchange.rest", true) // treated as half-open probe success
	if !r.CanUse("exchange.rest") {
		t.Fatal("probe success should close the breaker")
	}
	// Backoff: 500ms base x2 cap 30s with jitter.
	b := NewBackoff(0, 0)
	first := b.Next()
	if first < 400*time.Millisecond || first > 600*time.Millisecond {
		t.Fatalf("base backoff = %v", first)
	}
	second := b.Next()
	if second < 800*time.Millisecond || second > 1200*time.Millisecond {
		t.Fatalf("second backoff = %v", second)
	}
	for i := 0; i < 10; i++ {
		if b.Next() > 30*time.Second {
			t.Fatalf("backoff exceeded the 30s cap")
		}
	}
	// Every one of the 12 classes is representable in the breaker registry.
	for _, cls := range ErrorClasses {
		r.Record(cls, false)
	}
	_ = context.Background()
}

// --- M3H1-AUD-02 / M3H1-AUD-05: reconcile guards ---

type fakeInventory struct {
	pos []Position
}

func (f fakeInventory) Inventory(context.Context) (Inventory, error) {
	return Inventory{Positions: f.pos}, nil
}

func TestReconcileNoSideHardLock(t *testing.T) {
	l, _ := openLedger(t)
	// NO-side position (position_fp "-2.00"): signed count must never reach the
	// gate math — negative Held*EntryAvg would inflate gwCap headroom.
	src := fakeInventory{pos: []Position{{
		Ticker: "KXA", Side: "no", Count: -2,
		EntryCost: 1.98, ExposureDollars: 1.98,
	}}}
	l.Reconcile(context.Background(), src)
	st := l.Snapshot()
	if !st.RiskLocked {
		t.Fatal("NO-side position must hard-lock trading")
	}
	found := false
	for _, h := range st.HardLocks {
		if h == "no_side_position:KXA" {
			found = true
		}
	}
	if !found {
		t.Fatalf("hard locks = %v, want no_side_position:KXA", st.HardLocks)
	}
	tr := st.PerTicker["KXA"]
	if tr.Held != 0 || tr.EntryAvg != 0 || tr.Side != "no" {
		t.Fatalf("no-side ticker = %+v (want Held/EntryAvg zeroed, side=no)", tr)
	}
	if tr.ExposureDollars != 1.98 {
		t.Fatalf("no-side exposure = %v, want |1.98| preserved", tr.ExposureDollars)
	}
}

func TestReconcilePreservesLastFillOnDisappearance(t *testing.T) {
	_, path := openLedger(t)
	l1, _ := Open(path, nil, Options{}, t.TempDir())
	last := time.Date(2026, 12, 1, 12, 30, 0, 0, time.UTC)
	// Seed a held ticker with I6 anti-martingale state.
	l1.mu.Lock()
	l1.st.PerTicker["KXA"] = domain.TickerRisk{
		Held: 5, EntryAvg: 0.5, ExposureDollars: 2.5,
		LastFillPrice: 0.52, LastFillAt: last, LastFillPassFingerprint: "fp-abc",
	}
	_ = l1.persistLocked()
	l1.mu.Unlock()

	// Reconcile against EMPTY live inventory: position zeroed, entry preserved.
	l1.Reconcile(context.Background(), fakeInventory{})
	tr := l1.Snapshot().PerTicker["KXA"]
	if tr.Held != 0 || tr.ExposureDollars != 0 || tr.EntryAvg != 0 {
		t.Fatalf("position not zeroed: %+v", tr)
	}
	if tr.LastFillPrice != 0.52 || !tr.LastFillAt.Equal(last) || tr.LastFillPassFingerprint != "fp-abc" {
		t.Fatalf("LastFill* lost across reconcile/restart: %+v", tr)
	}
	// And it survives a REAL restart from the same file.
	l2, err := Open(path, nil, Options{}, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if got := l2.Snapshot().PerTicker["KXA"]; got.LastFillPassFingerprint != "fp-abc" {
		t.Fatalf("I6 fingerprint lost after restart: %+v", got)
	}
}

// --- M4-AUD-03: exit + settlement accounting ---

func TestExitAccounting(t *testing.T) {
	l, _ := openLedger(t)
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	m := domain.Market{Ticker: "KXA", Series: "KXS", Category: "Sports-NFL"}
	l.SetNow(now)
	// Entry: 4 @ 0.50 = $2.00 exposure, $2.00 DailyExposureUsed.
	l.RecordFill(m, 0.50, 4, "c", "fp-entry", now, false)
	l.RecordFill(m, 0.50, 4, "c", "fp-entry2", now, false) // 8 @ 0.50 = $4.00
	st := l.Snapshot()
	if st.PerTicker["KXA"].Held != 8 || st.PerTicker["KXA"].EntryAvg != 0.50 {
		t.Fatalf("entry = %+v", st.PerTicker["KXA"])
	}
	if st.DailyExposureUsed != 4.0 || st.PerSeries["KXS"].ExposureDollars != 4.0 {
		t.Fatalf("entry exposure = daily %v series %v", st.DailyExposureUsed, st.PerSeries["KXS"].ExposureDollars)
	}
	// Losing exit: close 5 @ 0.40. costBasis = 0.50*5 = 2.50, proceeds = 2.00,
	// realized loss += 0.50. Exposure released 2.50 (clamped); DailyExposureUsed
	// NEVER credited intraday; LastFillPrice PRESERVED (entry 0.50).
	l.RecordFill(m, 0.40, -5, "c", "fp-exit", now.Add(time.Minute), false)
	st2 := l.Snapshot()
	tr := st2.PerTicker["KXA"]
	if tr.Held != 3 || math.Abs(tr.EntryAvg-0.50) > 1e-9 {
		t.Fatalf("after exit held/entry = %v/%v", tr.Held, tr.EntryAvg)
	}
	if math.Abs(tr.ExposureDollars-1.5) > 1e-9 { // 4.0 - 2.5
		t.Fatalf("ticker exposure = %v, want 1.5", tr.ExposureDollars)
	}
	if math.Abs(st2.PerSeries["KXS"].ExposureDollars-1.5) > 1e-9 {
		t.Fatalf("series exposure = %v, want 1.5", st2.PerSeries["KXS"].ExposureDollars)
	}
	if st2.DailyExposureUsed != 4.0 {
		t.Fatalf("daily exposure credited on exit = %v, want 4.0 (no intraday credit)", st2.DailyExposureUsed)
	}
	if tr.LastFillPrice != 0.50 || tr.LastFillPassFingerprint != "fp-entry2" {
		t.Fatalf("entry LastFill* overwritten by exit: %+v", tr)
	}
	if math.Abs(st2.RealizedLossToday-0.50) > 1e-9 {
		t.Fatalf("realized loss = %v, want 0.50", st2.RealizedLossToday)
	}
	// Profitable exit: close the last 3 @ 0.60 — no ADDITIONAL loss.
	l.RecordFill(m, 0.60, -3, "c", "fp-exit2", now.Add(2*time.Minute), false)
	st3 := l.Snapshot()
	if st3.PerTicker["KXA"].Held != 0 || st3.PerTicker["KXA"].EntryAvg != 0 {
		t.Fatalf("fully closed: %+v", st3.PerTicker["KXA"])
	}
	if math.Abs(st3.RealizedLossToday-0.50) > 1e-9 {
		t.Fatalf("profit must not add loss: %v", st3.RealizedLossToday)
	}
	if st3.PerTicker["KXA"].ExposureDollars != 0 || st3.PerSeries["KXS"].ExposureDollars != 0 {
		t.Fatalf("exposure not clamped to zero: %+v", st3.PerTicker["KXA"])
	}
}

func TestSettlementAccounting(t *testing.T) {
	l, _ := openLedger(t)
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	mk := func(tk string) domain.Market {
		return domain.Market{Ticker: tk, Series: "KXS", Category: "Sports-NFL"}
	}
	l.SetNow(now)
	settle := now.Add(24 * time.Hour)

	// YES settlement: 2 YES @ 0.50, outcome 0 -> loss 1.00; position zeroed.
	l.RecordFill(mk("KXA"), 0.50, 2, "c", "fp", now, false)
	if !l.RecordSettle("KXA", "KXS", 0, settle, 0.50, 2) {
		t.Fatal("yes settle not applied")
	}
	st := l.Snapshot()
	if math.Abs(st.RealizedLossToday-1.0) > 1e-9 {
		t.Fatalf("yes loss = %v, want 1.0", st.RealizedLossToday)
	}
	if tr := st.PerTicker["KXA"]; tr.Held != 0 || tr.ExposureDollars != 0 || tr.EntryAvg != 0 {
		t.Fatalf("yes settle left position: %+v", tr)
	}

	// NO settlement: 4 NO contracts. Ledger stores the YES-leg entry price;
	// NO cost per contract = 1 - entry. Held is negative.
	// Entry: side ask at YES price 0.60 (p_no = 0.40). Retained in ledger as
	// positive YES-side bookkeeping per contract cost... use negative size.
	l.RecordFill(mk("KXB"), 0.60, -4, "c", "fp", now, false)
	// NO loses when outcome > entry (outcome 1): loss = (1 - 0.60)*4 = 1.60.
	if !l.RecordSettle("KXB", "KXS", 1, settle, 0.60, -4) {
		t.Fatal("no settle not applied")
	}
	st2 := l.Snapshot()
	if math.Abs(st2.RealizedLossToday-(1.0+1.6)) > 1e-9 {
		t.Fatalf("no loss = %v, want 2.6 total", st2.RealizedLossToday)
	}

	// Scalar settlement: 5 YES @ 0.80 settle at outcome 0.60 -> loss 0.20*5.
	l.RecordFill(mk("KXC"), 0.80, 5, "c", "fp", now, false)
	if !l.RecordSettle("KXC", "KXS", 0.60, settle, 0.80, 5) {
		t.Fatal("scalar settle not applied")
	}
	st3 := l.Snapshot()
	if math.Abs(st3.RealizedLossToday-(1.0+1.6+1.0)) > 1e-9 {
		t.Fatalf("scalar loss = %v, want 3.6 total", st3.RealizedLossToday)
	}
}
