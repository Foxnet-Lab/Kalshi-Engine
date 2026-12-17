package calib

import (
	"math"
	"sync"
	"testing"
	"time"

	"kalshi-v2/internal/memory"
)

func near(a, b float64) bool { return math.Abs(a-b) < 1e-9 }

func TestLaneFreezeOnMiscalibrated(t *testing.T) {
	p := NewPolicy(Config{})
	t0 := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	for i := 0; i < 20; i++ {
		p.Record(Sample{
			Domain: "sports.nfl", Series: "KXS", Side: "yes", EdgeBucket: 0.5,
			PlacedAt:   t0.Add(time.Duration(i) * time.Minute),
			SettledAt:  t0.Add(time.Duration(i+10) * time.Minute),
			EntryPrice: 0.5, ModelProb: 0.95, Outcome: 0, Pnl: -0.5, Capital: 1,
		})
	}
	lm := p.LaneMetrics("sports.nfl")
	if !lm.Frozen || lm.PolicyState != "frozen" {
		t.Fatalf("miscalibrated lane not frozen: %+v", lm)
	}
	if lm.FreezeReason == "" {
		t.Fatal("freeze reason missing")
	}
	if lm.N != 20 || lm.ForwardN != 20 {
		t.Fatalf("forward n = %d/%d, want 20", lm.N, lm.ForwardN)
	}
	if lm.ECE < 0.9 || lm.Brier < 0.8 {
		t.Fatalf("metrics wrong for miscalibrated lane: ece=%v brier=%v", lm.ECE, lm.Brier)
	}
	if !p.Frozen("sports.nfl") || p.PolicyState("sports.nfl") != "frozen" {
		t.Fatal("policy state accessors disagree with LaneMetrics")
	}
	// Lane freeze propagates to the Gate 3 slice view.
	if v := p.Verdict("sports.nfl", "KXS", "yes", 0.5); v.State != "frozen" || v.AllowTrade {
		t.Fatalf("slice verdict = %+v, want frozen/block", v)
	}
}

func TestMemorySeededPriorDoesNotInflateForwardN(t *testing.T) {
	prior := PriorFunc(func(domain string, width float64) ([]PriorBucket, error) {
		if domain != "weather" {
			return nil, nil
		}
		return []PriorBucket{
			{Bucket: "6", LabelL: 0.6, Count: 3, BaseRate: 0.62},
			{Bucket: "7", LabelL: 0.7, Count: 2, BaseRate: 0.71},
		}, nil
	})
	p := NewPolicy(Config{PriorSource: prior})
	lm := p.LaneMetrics("weather")
	if lm.ForwardN != 0 || lm.N != 0 || p.LaneN("weather") != 0 {
		t.Fatalf("memory prior inflated forward n: %+v laneN=%d", lm, p.LaneN("weather"))
	}
	if !lm.MemorySeeded || lm.PriorN != 5 {
		t.Fatalf("memory prior not marked/seeded: %+v", lm)
	}
	wantRate := (0.62*3 + 0.71*2) / 5
	if !near(lm.PriorBaseRate, wantRate) {
		t.Fatalf("prior base rate = %v, want %v", lm.PriorBaseRate, wantRate)
	}
	if lm.PolicyState != "insufficient_sample" || lm.Frozen {
		t.Fatalf("new domain state = %q frozen=%v, want insufficient_sample/unfrozen", lm.PolicyState, lm.Frozen)
	}
	if lm.Tier != "paper" {
		t.Fatalf("new domain tier = %q, want paper", lm.Tier)
	}
	// Nil source is nil-safe.
	plain := NewPolicy(Config{})
	if lm := plain.LaneMetrics("weather"); lm.MemorySeeded || lm.PolicyState != "insufficient_sample" {
		t.Fatalf("nil prior source behavior wrong: %+v", lm)
	}
}

func TestTiedOutFalsePriorsIgnored(t *testing.T) {
	s, err := memory.Open(t.TempDir() + "/memory.db")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	t0 := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	vec := []float32{0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8}
	for _, tk := range []string{"KXT", "KXF"} {
		if err := s.UpsertVector(memory.LabeledVector{
			Ticker: tk, VectorVersion: "1.0", Vec: vec, Domain: "sports.nfl",
			Category: "Sports-NFL",
		}); err != nil {
			t.Fatal(err)
		}
	}
	// Both get settled labels; KXF is then flagged tied_out=false by tie-out.
	if _, err := s.SetSettleLabel("KXT", 0.9, t0, "exchange settle", true); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SetSettleLabel("KXF", 0.1, t0, "exchange settle", true); err != nil {
		t.Fatal(err)
	}
	if err := s.SetTiedOut("KXF", false); err != nil {
		t.Fatal(err)
	}
	p := NewPolicy(Config{PriorSource: s})
	lm := p.LaneMetrics("sports.nfl")
	if !lm.MemorySeeded || lm.PriorN != 1 {
		t.Fatalf("tied_out=false prior seed leaked: %+v", lm)
	}
	if !near(lm.PriorBaseRate, 0.9) {
		t.Fatalf("prior base rate = %v, want 0.9 (only tied-out seed)", lm.PriorBaseRate)
	}
}

func TestCalibrationMetricsMath(t *testing.T) {
	p := NewPolicy(Config{})
	t0 := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	rows := []struct {
		entry, p, y, pnl, cap float64
	}{
		{0.3, 0.2, 0, 1.0, 2},
		{0.3, 0.2, 0, -0.5, 2},
		{0.6, 0.8, 1, 2.0, 4},
		{0.6, 0.8, 1, -1.0, 2},
	}
	for i, r := range rows {
		p.Record(Sample{
			Domain: "sports.nfl", Series: "KXS", Side: "yes", EdgeBucket: 0.5,
			PlacedAt:   t0.Add(time.Duration(i) * time.Minute),
			SettledAt:  t0.Add(time.Duration(i+5) * time.Minute),
			EntryPrice: r.entry, ModelProb: r.p, Outcome: r.y, Pnl: r.pnl, Capital: r.cap,
		})
	}
	lm := p.LaneMetrics("sports.nfl")
	if lm.N != 4 {
		t.Fatalf("n = %d, want 4", lm.N)
	}
	if !near(lm.ECE, 0.2) {
		t.Fatalf("ECE = %v, want 0.2", lm.ECE)
	}
	if !near(lm.Brier, 0.04) {
		t.Fatalf("Brier = %v, want 0.04", lm.Brier)
	}
	if !near(lm.EntryBrier, 0.125) {
		t.Fatalf("entry Brier = %v, want 0.125", lm.EntryBrier)
	}
	if !near(lm.BrierDelta, -0.085) {
		t.Fatalf("Brier delta = %v, want -0.085", lm.BrierDelta)
	}
	if !near(lm.CapitalWeightedROI, 0.15) {
		t.Fatalf("capital-weighted ROI = %v, want 0.15", lm.CapitalWeightedROI)
	}
	if lm.PolicyState != "insufficient_sample" || lm.Frozen {
		t.Fatalf("n<20 lane state = %q frozen=%v", lm.PolicyState, lm.Frozen)
	}
}

func TestHonest5050LaneDoesNotFreezeOnBrierAlone(t *testing.T) {
	p := NewPolicy(Config{})
	t0 := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	for i := 0; i < 20; i++ {
		y := 0.0
		if i%2 == 0 {
			y = 1
		}
		p.Record(Sample{
			Domain: "weather", Series: "KXRAIN", Side: "yes", EdgeBucket: 0.5,
			PlacedAt:   t0.Add(time.Duration(i) * time.Minute),
			SettledAt:  t0.Add(time.Duration(i+10) * time.Minute),
			EntryPrice: 0.5, ModelProb: 0.5, Outcome: y, Pnl: 0.01, Capital: 1,
		})
	}
	lm := p.LaneMetrics("weather")
	if lm.Frozen {
		t.Fatalf("honest 50/50 lane froze (G22): %+v", lm)
	}
	if lm.PolicyState != "active" || lm.Tier != "live" {
		t.Fatalf("honest lane state/tier = %s/%s, want active/live", lm.PolicyState, lm.Tier)
	}
	if !near(lm.ECE, 0) || !near(lm.Brier, 0.25) {
		t.Fatalf("honest lane ECE/Brier = %v/%v", lm.ECE, lm.Brier)
	}
}

func TestIngestClassifiesAndForwardOnly(t *testing.T) {
	p := NewEdgePolicy(5, 10)
	t0 := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	// Backdated/backfill settle excluded (I9).
	p.IngestSettle(Sample{
		Domain: "weather", Category: "Weather", Ticker: "KXRAIN-26DEC15-WPB",
		Series: "KXRAIN", Side: "yes", EdgeBucket: 0.5,
		PlacedAt: t0, SettledAt: t0.Add(-time.Hour), EntryPrice: .5, ModelProb: .5,
	})
	if p.LaneN("weather") != 0 {
		t.Fatal("backfill counted toward forward lane n")
	}
	for i := 0; i < 9; i++ {
		p.Ingest(Sample{
			Category: "Weather", Ticker: "KXRAIN-26DEC15-WPB",
			Series: "KXRAIN", Side: "yes", EdgeBucket: 0.5,
			PlacedAt:   t0.Add(time.Duration(i) * time.Minute),
			SettledAt:  t0.Add(time.Duration(i+60) * time.Minute),
			EntryPrice: .5, ModelProb: .6, Outcome: 1, Pnl: .1, Capital: 1,
		})
	}
	if p.LaneN("weather") != 9 {
		t.Fatalf("classified lane n = %d, want 9", p.LaneN("weather"))
	}
	if lm := p.LaneMetrics("weather"); lm.Tier != "paper" {
		t.Fatalf("lane<10 tier = %q, want paper (cap)", lm.Tier)
	}
	p.Ingest(Sample{
		Category: "Weather", Ticker: "KXRAIN-26DEC15-WPB",
		Series: "KXRAIN", Side: "yes", EdgeBucket: 0.5,
		PlacedAt: t0.Add(10 * time.Minute), SettledAt: t0.Add(70 * time.Minute),
		EntryPrice: .5, ModelProb: .6, Outcome: 1, Pnl: .1, Capital: 1,
	})
	if lm := p.LaneMetrics("weather"); lm.Tier != "probation" || lm.PolicyState != "insufficient_sample" {
		t.Fatalf("lane n=10 tier/state = %s/%s, want probation/insufficient_sample", lm.Tier, lm.PolicyState)
	}
}

func TestConcurrentRecordAndMetrics(t *testing.T) {
	p := NewPolicy(Config{})
	t0 := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				p.Record(Sample{
					Domain: "sports.nfl", Series: "S", Side: "yes", EdgeBucket: 0.5,
					PlacedAt:   t0.Add(time.Duration(i) * time.Second),
					SettledAt:  t0.Add(time.Duration(i+60) * time.Second),
					EntryPrice: .5, ModelProb: .6, Outcome: 1, Pnl: .1, Capital: 1,
				})
				_ = p.LaneMetrics("sports.nfl")
				_ = p.EdgePolicies()
			}
		}(w)
	}
	wg.Wait()
	if p.LaneN("sports.nfl") != 400 {
		t.Fatalf("concurrent lane n = %d, want 400", p.LaneN("sports.nfl"))
	}
}
