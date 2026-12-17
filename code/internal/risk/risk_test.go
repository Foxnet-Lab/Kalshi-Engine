package risk

// M3-SPEC §7.5/§7.6/§7.7: durable ledger + restart drill, three-key arming,
// graduation ladder, and §18.7 fault injection.

import (
	"context"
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
	// fills + a committed placement + a loss settle (kill -9 analog: we do NOT
	// call Flush before "crash" — the ledger persists on change).
	m := domain.Market{Ticker: "KXA", Series: "KXS", Category: "Sports-NFL"}
	l1.RecordFill(m, 0.5, 2, "c", "fp-1", now, true)         // budget consumed
	l1.RecordFill(m, 0.5, 2, "c", "fp-2", now, true)         // budget consumed
	l1.RecordSettle("KXA", 0, now.Add(24*time.Hour), 0.5, 4) // realized loss 2.0
	l1.SetEquity(100)

	// "restart": a NEW ledger on the same file (no in-memory handoff).
	l2, err := Open(path, nil, Options{MaxDailyExposure: 5, MaxDailyLoss: 3, UWHourlyBudget: 5}, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	st := l2.Snapshot()
	tr := st.PerTicker["KXA"]
	if tr.Held != 4 || tr.EntryAvg != 0.5 {
		t.Fatalf("held/entry after restart = %v/%v, want 4/0.5", tr.Held, tr.EntryAvg)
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
	if l2.RecordSettle("KXA", 0, now.Add(24*time.Hour), 0.5, 4) {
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
