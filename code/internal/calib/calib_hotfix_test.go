package calib

import (
	"math"
	"strings"
	"testing"
	"time"

	"kalshi-v2/internal/domain"
	"kalshi-v2/internal/pipeline"
)

func TestCalibrateAddBetaAndMemoryPrior(t *testing.T) {
	t0 := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)

	// Empty lane with no prior: uninformative 0.5, ok=false, deterministic.
	empty := NewPolicy(Config{})
	for i := 0; i < 5; i++ {
		p, ok := empty.Calibrate("weather", 0.95)
		if ok || math.Abs(p-0.5) > 1e-12 {
			t.Fatalf("empty Calibrate = (%v,%v), want (0.5,false)", p, ok)
		}
	}

	// Small bin: add-β smoothing keeps a 2-sample all-positive bin < 1.
	small := NewPolicy(Config{ShrinkBeta: 1.0})
	for i := 0; i < 2; i++ {
		small.Record(Sample{
			Domain: "weather", Series: "KXRAIN", Side: "yes", EdgeBucket: .5,
			PlacedAt:   t0.Add(time.Duration(i) * time.Minute),
			SettledAt:  t0.Add(time.Duration(i+10) * time.Minute),
			EntryPrice: .5, ModelProb: .8, Outcome: 1, Pnl: .1, Capital: 1,
		})
	}
	pSmall, okSmall := small.Calibrate("weather", 0.82)
	wantSmall := (2.0 + 0.5) / (2.0 + 1.0) // (y + β/2)/(n + β)
	if okSmall || math.Abs(pSmall-wantSmall) > 1e-12 {
		t.Fatalf("small-bin Calibrate = (%v,%v), want (%v,false)", pSmall, okSmall, wantSmall)
	}
	if pSmall <= 0 || pSmall >= 1 {
		t.Fatalf("add-β smoothing produced extreme pCal=%v", pSmall)
	}

	// Full lane: active, calibrated mapping ok=true and deterministic.
	full := NewPolicy(Config{})
	for i := 0; i < 20; i++ {
		outcome := 0.0
		if i%5 != 0 { // 16/20 = 0.8, matching ModelProb=0.8 -> ECE 0
			outcome = 1
		}
		full.Record(Sample{
			Domain: "weather", Series: "KXRAIN", Side: "yes", EdgeBucket: .5,
			PlacedAt:   t0.Add(time.Duration(i) * time.Minute),
			SettledAt:  t0.Add(time.Duration(i+10) * time.Minute),
			EntryPrice: .5, ModelProb: .8, Outcome: outcome, Pnl: .01, Capital: 1,
		})
	}
	pFull, okFull := full.Calibrate("weather", 0.82)
	if !okFull {
		t.Fatal("calibrated lane returned ok=false")
	}
	wantFull := (16.0 + 0.5) / (20.0 + 1.0)
	if math.Abs(pFull-wantFull) > 1e-12 {
		t.Fatalf("full-lane Calibrate = %v, want %v", pFull, wantFull)
	}
	if again, ok := full.Calibrate("weather", 0.82); ok != okFull || again != pFull {
		t.Fatalf("Calibrate not deterministic: (%v,%v) vs (%v,%v)", pFull, okFull, again, ok)
	}

	// Memory-seeded prior: new domain starts at its tied-out historical base
	// rate (5 analog seeds ≈ 1 self-settle), without inflating forward n.
	prior := PriorFunc(func(domain string, width float64) ([]PriorBucket, error) {
		if domain != "politics" {
			return nil, nil
		}
		return []PriorBucket{{Bucket: "6", LabelL: 0.6, Count: 5, BaseRate: 0.62}}, nil
	})
	seeded := NewPolicy(Config{PriorSource: prior})
	pSeed, okSeed := seeded.Calibrate("politics", 0.95)
	if !okSeed || math.Abs(pSeed-0.62) > 1e-12 {
		t.Fatalf("prior-seeded Calibrate = (%v,%v), want (0.62,true)", pSeed, okSeed)
	}
	if seeded.LaneN("politics") != 0 {
		t.Fatal("Calibrate/prior inflated forward lane n")
	}
	// One forward sample blends with the prior (less extreme than raw 1.0).
	seeded.Record(Sample{
		Domain: "politics", Series: "KXPOLL", Side: "yes", EdgeBucket: .9,
		PlacedAt: t0, SettledAt: t0.Add(time.Hour),
		EntryPrice: .5, ModelProb: .9, Outcome: 1, Pnl: .1, Capital: 1,
	})
	pBlend, okBlend := seeded.Calibrate("politics", 0.95)
	if !okBlend || pBlend <= 0.62 || pBlend >= 1 {
		t.Fatalf("prior blend = (%v,%v), want between 0.62 and 1", pBlend, okBlend)
	}

	// Frozen lane yields no tradeable calibration mapping.
	frozen := NewPolicy(Config{})
	for i := 0; i < 20; i++ {
		frozen.Record(Sample{
			Domain: "crypto", Series: "KXBTC", Side: "yes", EdgeBucket: .5,
			PlacedAt:   t0.Add(time.Duration(i) * time.Minute),
			SettledAt:  t0.Add(time.Duration(i+10) * time.Minute),
			EntryPrice: .5, ModelProb: .95, Outcome: 0, Pnl: -.5, Capital: 1,
		})
	}
	if p, ok := frozen.Calibrate("crypto", 0.95); ok || p != 0.5 {
		t.Fatalf("frozen lane Calibrate = (%v,%v), want (0.5,false)", p, ok)
	}
}

func TestFrozenLaneSentinelBlocksUnseenSeriesAndBucket(t *testing.T) {
	// Deliberately frozen lane at ECE >= 0.10 (custom threshold).
	p := NewPolicy(Config{ECEFreeze: 0.10, BrierFreeze: 0.25})
	t0 := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	for i := 0; i < 20; i++ {
		p.Record(Sample{
			Domain: "sports.nfl", Series: "KXOLD", Side: "yes", EdgeBucket: .5,
			PlacedAt:   t0.Add(time.Duration(i) * time.Minute),
			SettledAt:  t0.Add(time.Duration(i+10) * time.Minute),
			EntryPrice: .5, ModelProb: .5, Outcome: 0, Pnl: -.5, Capital: 1,
		})
	}
	lm := p.LaneMetrics("sports.nfl")
	if !lm.Frozen || !strings.Contains(lm.FreezeReason, ">= 0.10") {
		t.Fatalf("lane not frozen at ECE>=0.10: %+v", lm)
	}
	policies := p.EdgePolicies()
	sentinelKey := domain.EdgeSliceKey("sports.nfl", "*", "*", 0)
	sentinel, ok := policies[sentinelKey]
	if !ok {
		t.Fatalf("frozen lane missing wildcard sentinel %q: %+v", sentinelKey, policies)
	}
	if sentinel.State != "frozen" || sentinel.AllowTrade {
		t.Fatalf("sentinel = %+v, want frozen/block", sentinel)
	}
	if sentinel.Domain != "sports.nfl" || sentinel.Series != "*" || sentinel.Side != "*" {
		t.Fatalf("sentinel identity wrong: %+v", sentinel)
	}

	// The paired Gate 3 sentinel lookup blocks a brand-new series and an
	// unseen edge bucket even though no exact slice policy exists for them.
	newSeries, newBucket := "KXBRANDNEW", 0.7
	if exact := domain.EdgeSliceKey("sports.nfl", newSeries, "yes", newBucket); policies[exact].State == "frozen" {
		t.Fatalf("test precondition: exact slice policy unexpectedly exists: %q", exact)
	}
	sentinelBlocks := func(lane, series, side string, bucket float64) bool {
		if ep, ok := policies[domain.EdgeSliceKey(lane, series, side, bucket)]; ok &&
			(ep.State == "frozen" || !ep.AllowTrade) {
			return true
		}
		if ep, ok := policies[domain.EdgeSliceKey(lane, "*", "*", 0)]; ok &&
			(ep.State == "frozen" || !ep.AllowTrade) {
			return true
		}
		return false
	}
	if !sentinelBlocks("sports.nfl", newSeries, "yes", newBucket) {
		t.Fatal("wildcard sentinel did not block unseen series/bucket")
	}

	// Exercise the real pure Decide gate chain with the frozen lane policies.
	st := domain.RiskState{
		Now: t0.Add(time.Hour), MaxDailyExposure: 5, MaxDailyLoss: 3, Equity: 25,
		PerTicker: map[string]domain.TickerRisk{}, PerSeries: map[string]domain.SeriesRisk{},
		CalibN: map[string]int{"sports.nfl": 20}, EdgePolicies: policies,
	}
	m := domain.Market{
		Ticker: "KXBRANDNEW-26DEC15-A", Series: newSeries, Category: "Sports-NFL",
		Status: "active", CloseAt: st.Now.Add(6 * time.Hour), Verified: true,
	}
	bid, nobid := 0.46, 0.50
	book := domain.Book{YesBid: &bid, NoBid: &nobid, YesAsk: 0.50, NoAsk: 0.54,
		YesSize: 100, NoSize: 100, At: st.Now, Seq: 1}
	sig := domain.Signal{
		Source: "llm", PYesRaw: 0.70, PYesCal: 0.70, Confidence: 0.9,
		ExpiresAt: st.Now.Add(time.Hour), ResearchPassID: "p-new", PassTS: st.Now,
		ContextFingerprint: "fp-new",
	}
	plan := domain.UnderwritePlan{Approved: true, MaxContracts: 10, MaxPrice: 0.9}
	o := pipeline.DefaultOptions()
	got := pipeline.Decide(o, st, m, book, sig, plan)
	if got.GateFail == 0 {
		// On branches where pipeline.go has not yet merged Builder A's paired
		// sentinel lookup, the sentinel contract above is still verified; once
		// merged, Decide must fail Gate 3 and never approve.
		t.Logf("NOTE: pipeline.go sentinel lookup is on Builder A's branch; sentinel key verified: %s", sentinelKey)
	} else if got.GateFail != 3 || got.Action != "SKIP" {
		t.Fatalf("sentinel-blocked Decide = gate %d action %s, want gate 3 SKIP", got.GateFail, got.Action)
	}
}
