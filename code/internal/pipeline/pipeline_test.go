package pipeline

// M3-SPEC §7.1/§7.2: pure Decide() Gates 1-10 strict order, determinism, QPU
// shadow/active/frozen, crossing tolerance, exact fee math, Gate 6 clamp to 3,
// Gate 7 cross-strike I6, Gate 9 placement-only; and DecideExit() E1-E5.

import (
	"math"
	"strings"
	"testing"
	"time"

	"kalshi-v2/internal/domain"
)

func o() Options {
	o := DefaultOptions()
	return o
}

func state() domain.RiskState {
	return domain.RiskState{
		Now:              time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC),
		MaxDailyExposure: 5, MaxDailyLoss: 3, Equity: 100,
		UWHourlyBudget: 5,
		PerTicker:      map[string]domain.TickerRisk{},
		PerSeries:      map[string]domain.SeriesRisk{},
		CalibN:         map[string]int{"sports.nfl": 20},
		EdgePolicies:   map[string]domain.EdgeSlicePolicy{},
	}
}

func market() domain.Market {
	return domain.Market{
		Ticker: "KXA", Series: "KXS", Category: "Sports-NFL", Status: "active",
		CloseAt: time.Date(2026, 12, 1, 20, 0, 0, 0, time.UTC), Verified: true,
	}
}

func book(bid, ask float64, at time.Time) domain.Book {
	b, a := bid, ask
	return domain.Book{YesBid: &b, NoBid: &a, YesAsk: ask, YesSize: 100, NoSize: 100, At: at, Seq: 7}
}

func sig(p float64, pass string) domain.Signal {
	return domain.Signal{
		Source: "llm", PYesRaw: p, PYesCal: p, Confidence: 0.9,
		ExpiresAt:      time.Date(2026, 12, 1, 13, 0, 0, 0, time.UTC),
		ResearchPassID: pass, PassTS: time.Date(2026, 12, 1, 11, 59, 0, 0, time.UTC),
		ContextFingerprint: "fp-abc",
	}
}

func plan() domain.UnderwritePlan {
	return domain.UnderwritePlan{Approved: true, MaxContracts: 10, MaxPrice: 0.9, Veto: "none"}
}

func TestDecideGateOrderAndApproval(t *testing.T) {
	o := o()
	now := state().Now
	asks := []float64{0.45, 0.5, 0.55, 0.6}
	for _, ask := range asks {
		b := book(ask-0.02, ask, now)
		p := ask + 0.09
		d := Decide(o, state(), market(), b, sig(p, "p1"), plan())
		if d.GateFail != 0 || d.Action != "BUY" {
			t.Fatalf("ask=%v p=%v: gatefail=%d action=%s reason=%s", ask, p, d.GateFail, d.Action, d.Reason)
		}
		// exact fee: ceil(700*P*(1-P))/1e4 (integer ten-thousandths — M3-AUD-07)
		wantFee := math.Ceil(700*ask*(1-ask)) / 10000
		if got := feePerContract(ask); got != wantFee {
			t.Fatalf("fee(%.2f)=%v want %v", ask, got, wantFee)
		}
		if d.ProbSource != "classical" {
			t.Fatalf("probSource=%q", d.ProbSource)
		}
	}
}

func TestDecideGateFailures(t *testing.T) {
	opts := o()
	st := state()
	now := st.Now

	// Gate 1: unverified / closed.
	m := market()
	m.Verified = false
	if d := Decide(opts, st, m, book(0.5, 0.58, now), sig(0.7, "p"), plan()); d.GateFail != 1 {
		t.Fatalf("unverified gate = %d", d.GateFail)
	}
	m = market()
	m.CloseAt = now.Add(2 * time.Minute)
	if d := Decide(opts, st, m, book(0.5, 0.58, now), sig(0.7, "p"), plan()); d.GateFail != 1 {
		t.Fatalf("near-close gate = %d", d.GateFail)
	}
	// Gate 2: expired signal.
	m = market()
	if d := Decide(opts, st, m, book(0.5, 0.58, now), sig(0.7, ""), plan()); d.GateFail != 2 {
		t.Fatalf("missing pass id gate = %d", d.GateFail)
	}
	// Gate 3: under-calibrated lane.
	st2 := state()
	st2.CalibN["sports.nfl"] = 3
	if d := Decide(opts, st2, m, book(0.5, 0.58, now), sig(0.7, "p"), plan()); d.GateFail != 3 {
		t.Fatalf("calibration gate = %d (%s)", d.GateFail, d.Reason)
	}
	// Gate 4: incomplete book.
	if d := Decide(opts, st, m, domain.Book{YesAsk: 0.58}, sig(0.7, "p"), plan()); d.GateFail != 4 {
		t.Fatalf("book gate = %d", d.GateFail)
	}
	// Gate 4: crossing without conflation tolerance.
	crossed := domain.Book{YesBid: ptr(0.62), NoBid: ptr(0.40), YesAsk: 0.58, YesSize: 10, NoSize: 10, At: now}
	if d := Decide(opts, st, m, crossed, sig(0.7, "p"), plan()); d.GateFail != 4 {
		t.Fatalf("crossed gate = %d (want tolerated only at >=2 conflations)", d.GateFail)
	}
	// Crossing IS tolerated at >= 2 conflations (gate 4 passes; later gates run).
	crossed.CrossedConflations = 2
	if d := Decide(opts, st, m, crossed, sig(0.7, "p"), plan()); d.GateFail == 4 {
		t.Fatalf("conflated crossing should pass gate 4: %+v", d)
	}
	// Gate 5: net edge below floor.
	if d := Decide(opts, st, m, book(0.5, 0.97, now), sig(0.97, "p"), plan()); d.GateFail == 0 {
		// p=0.97 ask=0.97 fee=ceil(0.07*.97*.03*1e4)/1e4=ceil(203.7)/1e4=0.0204; net=0.97-0.97-0.0204 < 0
		t.Fatal("edge floor gate should fail")
	}
	// Gate 7: anti-martingale across strikes.
	st7 := state()
	st7.PerSeries["KXS"] = domain.SeriesRisk{LastFillPrice: 0.60, LastFillAt: now.Add(-1 * time.Minute), LastFillPassFingerprint: "fp-old"}
	if d := Decide(opts, st7, m, book(0.50, 0.52, now), sig(0.62, "p"), plan()); d.GateFail != 7 {
		t.Fatalf("anti-martingale gate = %d (want 7)", d.GateFail)
	}
	// ... unless both age + fingerprint changed.
	st7b := state()
	st7b.PerSeries["KXS"] = domain.SeriesRisk{LastFillPrice: 0.60, LastFillAt: now.Add(-30 * time.Minute), LastFillPassFingerprint: "fp-old"}
	s7 := sig(0.62, "p")
	s7.PassTS = now.Add(-15 * time.Minute) // 15m after the 30m-ago fill -> ageOK
	if d := Decide(opts, st7b, m, book(0.50, 0.52, now), s7, plan()); d.GateFail != 0 {
		t.Fatalf("re-entry allowed after age+fingerprint change: %d %s", d.GateFail, d.Reason)
	}
	// Gate 6: cap clamp to 3.
	st6 := state()
	st6.Equity = 1000 // large equity would otherwise size huge
	d := Decide(opts, st6, m, book(0.5, 0.55, now), sig(0.65, "p"), plan())
	if d.GateFail != 0 || d.Size > 3 {
		t.Fatalf("gate 6 clamp: %+v", d)
	}
	// Gate 9: underwriter veto.
	if d := Decide(opts, st, m, book(0.5, 0.55, now), sig(0.65, "p"),
		domain.UnderwritePlan{Approved: false, Veto: "thin_edge"}); d.GateFail != 9 {
		t.Fatalf("underwriter gate = %d", d.GateFail)
	}
	// Gate 10: risk locked / kill switch.
	st10 := state()
	st10.RiskLocked = true
	if d := Decide(opts, st10, m, book(0.5, 0.55, now), sig(0.65, "p"), plan()); d.GateFail != 10 || d.Action != "HOLD" {
		t.Fatalf("risk-lock gate = %d/%s", d.GateFail, d.Action)
	}
	st10b := state()
	st10b.KillSwitchActive = true
	if d := Decide(opts, st10b, m, book(0.5, 0.55, now), sig(0.65, "p"), plan()); d.GateFail != 10 {
		t.Fatalf("kill-switch gate = %d", d.GateFail)
	}
}

func TestDecideQPUProjection(t *testing.T) {
	opts := o()
	st := state()
	now := st.Now
	st.QPUSlate = &domain.QPUSlate{Priors: map[string]domain.QPUPriorEntry{
		"KXA": {Ticker: "KXA", AsOfTS: now.Add(-time.Hour), QPUProb: 0.88},
	}, ExpiresAt: now.Add(time.Hour)}

	// shadow -> classical.
	st.QPULaneMode = "shadow"
	if d := Decide(opts, st, market(), book(0.5, 0.55, now), sig(0.6, "p"), plan()); d.ProbSource != "classical" {
		t.Fatalf("shadow probSource = %q", d.ProbSource)
	}
	// active -> qpu.
	st.QPULaneMode = "active"
	d := Decide(opts, st, market(), book(0.5, 0.55, now), sig(0.6, "p"), plan())
	if d.ProbSource != "qpu" {
		t.Fatalf("active probSource = %q", d.ProbSource)
	}
	// frozen -> classical.
	st.QPULaneFrozen = true
	if d := Decide(opts, st, market(), book(0.5, 0.55, now), sig(0.6, "p"), plan()); d.ProbSource != "classical" {
		t.Fatalf("frozen probSource = %q", d.ProbSource)
	}
}

func TestFeeExactAtHalf(t *testing.T) {
	// M3-AUD-07: ceil(175.00000000000003)/1e4 artifact -> exact 0.0175.
	if got := feePerContract(0.5); got != 0.0175 {
		t.Fatalf("fee(0.5)=%v, want exactly 0.0175", got)
	}
	if got := feePerContract(0.97); got != 0.0021 {
		t.Fatalf("fee(0.97)=%v, want 0.0021", got)
	}
}

func TestDecideDeterminism(t *testing.T) {
	opts := o()
	st := state()
	now := st.Now
	b := book(0.5, 0.55, now)
	first := Decide(opts, st, market(), b, sig(0.65, "p"), plan())
	for i := 0; i < 50; i++ {
		again := Decide(opts, st, market(), b, sig(0.65, "p"), plan())
		if again != first {
			t.Fatalf("non-deterministic Decide: %+v vs %+v", again, first)
		}
	}
}

func TestDecideExitGates(t *testing.T) {
	opts := o()
	st := state()
	now := st.Now
	pos := domain.Position{Ticker: "KXA", Side: "yes", Count: 5, EntryAvg: 0.50}

	// E1: phantom — ledger held < position count.
	if d := DecideExit(opts, st, market(), pos, book(0.55, 0.60, now),
		domain.ExitRequest{Reason: "take_profit"}); d.GateFail != 1 {
		t.Fatalf("phantom E1 = %d", d.GateFail)
	}
	st.PerTicker["KXA"] = domain.TickerRisk{Held: 5, EntryAvg: 0.50}

	// E2: spread guard — no usable bid/impossible cross.
	if d := DecideExit(opts, st, market(), pos, domain.Book{YesAsk: 0.60, YesSize: 1, NoSize: 1, At: now},
		domain.ExitRequest{Reason: "take_profit"}); d.GateFail == 0 && d.Action != "HOLD" {
		t.Fatalf("spread guard failed: %+v", d)
	}

	// E3: discretionary loss floor — entry 0.50, bid 0.46, loss 0.04 < 1.00 ->
	// market (reference = last trade just off the bid).
	bd := book(0.46, 0.50, now)
	d := DecideExit(opts, st, market(), pos, bd, domain.ExitRequest{Reason: "dead_money", ReferencePrice: 0.47})
	if d.GateFail != 0 || d.Action != "MARKET" {
		t.Fatalf("dead-money exit: %+v", d)
	}
	// M3H2-AUD-01: NO independent reference -> NEVER a marketable sell at the
	// bid; E3 runs first, and the fallback is a PASSIVE non-crossing sell
	// LIMIT at max(yes-ask, floor). bid 0.46 / ask 0.50, entry 0.50, count 5,
	// floor = 0.50 - 1.0/5 = 0.30 -> passive LIMIT @ ask 0.50.
	noRef := DecideExit(opts, st, market(), pos, bd, domain.ExitRequest{Reason: "dead_money"})
	if noRef.GateFail != 0 || noRef.Action != "LIMIT" || noRef.Price != 0.50 {
		t.Fatalf("no-reference exit = %+v (want passive LIMIT @ ask 0.50)", noRef)
	}
	// Loss floor breach: entry 0.50, bid 0.20 -> loss 0.30 < 1.00 still fine; use a
	// tighter floor to prove the cap.
	// M3-AUD-02: discretionary loss floor is DOLLARS PER POSITION:
	// (entry - exit) * count. count=5, entry 0.50, bid 0.30 -> loss $1.00.
	opts2 := o()
	opts2.ExitMaxLoss = 0.10
	bd2 := book(0.30, 0.34, now)
	d2 := DecideExit(opts2, st, market(), pos, bd2, domain.ExitRequest{Reason: "dead_money", ReferencePrice: 0.315})
	if d2.GateFail != 3 || d2.Action != "LIMIT" {
		t.Fatalf("loss floor E3 = %d/%s", d2.GateFail, d2.Action)
	}
	// floor = entry - exitMaxLoss/count = 0.50 - 0.10/5 = 0.48.
	if math.Abs(d2.Price-(0.50-0.02)) > 1e-9 {
		t.Fatalf("floor price = %v, want 0.48 (per-position dollar floor)", d2.Price)
	}
	// adverse_stop exempt (no reference needed — I6 lets the stop through) +
	// BookSeq link.
	d3 := DecideExit(opts2, st, market(), pos, bd2, domain.ExitRequest{Reason: "adverse_stop"})
	if d3.GateFail != 0 || d3.Action != "MARKET" || d3.BookSeq != bd2.Seq {
		t.Fatalf("adverse-stop exemption: %+v", d3)
	}
	// --ack-exit-loss escape.
	opts3 := o()
	opts3.AckExitLoss = true
	if d4 := DecideExit(opts3, st, market(), pos, bd2,
		domain.ExitRequest{Reason: "take_profit", ReferencePrice: 0.315}); d4.GateFail == 3 {
		t.Fatalf("ack-exit-loss should escape E3")
	}
	// E2: independent reference (last trade) — wide book vs reference blocks
	// (E3 passes first: floor = 0.50 - 1.0/5 = 0.30, bid 0.40 >= floor).
	ref := 0.70
	wide := book(0.40, 0.44, now) // bid far below the reference ref 0.70
	d5 := DecideExit(opts, st, market(), pos, wide,
		domain.ExitRequest{Reason: "take_profit", ReferencePrice: ref})
	if d5.GateFail != 2 || d5.Action != "LIMIT" {
		t.Fatalf("E2 reference guard = %d/%s (ref 0.70 vs bid 0.40)", d5.GateFail, d5.Action)
	}
	if math.Abs(d5.Price-0.58) > 1e-9 { // ref-maxCross = 0.70 - 3*(0.44-0.40) = 0.58
		t.Fatalf("E2 limit price = %v, want 0.58", d5.Price)
	}
	// E3 precedence: a discretionary dump on a WIDE book with NO reference must
	// GateFail 3 at the floor — never a marketable LIMIT at the bid.
	big := domain.Position{Ticker: "KXA", Side: "yes", Count: 100, EntryAvg: 0.90}
	stBig := state()
	stBig.PerTicker["KXA"] = domain.TickerRisk{Held: 100, EntryAvg: 0.90}
	dumpBook := book(0.02, 0.60, now)
	dump := DecideExit(opts, stBig, market(), big, dumpBook,
		domain.ExitRequest{Reason: "dead_money", ReferencePrice: 0})
	if dump.GateFail != 3 || dump.Action != "LIMIT" || dump.Price < 0.89 {
		t.Fatalf("E3-precedes-zero-ref = %d/%s @ %v (want GateFail 3, Price >= 0.89)", dump.GateFail, dump.Action, dump.Price)
	}
	// E4: unknown reason.
	if d5 := DecideExit(opts, st, market(), pos, book(0.55, 0.60, now),
		domain.ExitRequest{Reason: "bogus"}); d5.GateFail != 4 {
		t.Fatalf("unknown reason E4 = %d", d5.GateFail)
	}
}

func ptr(f float64) *float64 { return &f }

// M4-HOTFIX-1 §5.5: the LANE-WIDE freeze sentinel EdgeSliceKey(lane,"*","*",0)
// blocks unseen series/buckets of a frozen lane at Gate 3.
func TestDecideGate3LaneWideFreeze(t *testing.T) {
	opts := o()
	st := state()
	now := st.Now
	// Calibrated, but the whole lane is frozen via the sentinel key.
	st.CalibN["sports.nfl"] = 30
	st.EdgePolicies[domain.EdgeSliceKey("sports.nfl", "*", "*", 0)] = domain.EdgeSlicePolicy{
		Domain: "sports.nfl", State: "frozen", AllowTrade: false,
	}
	m := market()
	m.Series = "KXS-UNSEEN" // no per-slice policy exists — lane-wide sentinel must still block
	d := Decide(opts, st, m, book(0.5, 0.55, now), sig(0.65, "p"), plan())
	if d.GateFail != 3 || !strings.Contains(d.Reason, "lane-wide") {
		t.Fatalf("lane-wide freeze = %d/%q, want GateFail 3 lane-wide", d.GateFail, d.Reason)
	}
}
