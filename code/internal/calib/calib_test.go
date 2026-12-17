package calib

// M3-SPEC §7.3: §8.1 forward-only edge policy — non-forward settles excluded,
// 5/10 floors, frozen on negative capital-weighted ROI or worse Brier.

import (
	"testing"
	"time"

	"kalshi-v2/internal/domain"
)

func s(placed, settled time.Time, entry, pnl, capital, model, outcome float64) Sample {
	return Sample{
		Domain: "sports.nfl", Series: "KXS", Side: "yes", EdgeBucket: 0.5,
		PlacedAt: placed, SettledAt: settled, EntryPrice: entry,
		ModelProb: model, Outcome: outcome, Pnl: pnl, Capital: capital,
	}
}

func TestEdgePolicyForwardOnly(t *testing.T) {
	ep := NewEdgePolicy(5, 10)
	t0 := time.Now()
	// Backdated settle (settled BEFORE placed) is excluded — backfills never waive.
	ep.Record(s(t0, t0.Add(-time.Hour), 0.5, -1, 1, 0.6, 0))
	if ep.LaneN("sports.nfl") != 0 {
		t.Fatalf("non-forward settle counted (I9/M3-SPEC §4)")
	}
	// 5 forward settles with negative capital-weighted ROI -> frozen.
	for i := 0; i < 5; i++ {
		ep.Record(s(t0.Add(time.Duration(i)*time.Minute), t0.Add(time.Duration(i+30)*time.Minute),
			0.5, -0.05, 1, 0.5, 0))
	}
	v := ep.Verdict("sports.nfl", "KXS", "yes", 0.5)
	if v.State != "frozen" || v.AllowTrade {
		t.Fatalf("negative-ROI slice = %s allow=%v, want frozen/block", v.State, v.AllowTrade)
	}
	if v.CapitalWeightedROI >= 0 {
		t.Fatalf("capital_weighted_roi = %v, want negative", v.CapitalWeightedROI)
	}
	// Sub-5 floor: insufficient_sample (no rule -> gate does not block).
	ep2 := NewEdgePolicy(5, 10)
	for i := 0; i < 3; i++ {
		ep2.Record(s(t0.Add(time.Duration(i)*time.Minute), t0.Add(time.Duration(i+30)*time.Minute), 0.5, 0.02, 1, 0.5, 1))
	}
	v2 := ep2.Verdict("sports.nfl", "KXS", "yes", 0.5)
	if v2.State != "insufficient_sample" || !v2.AllowTrade {
		t.Fatalf("sub-5 slice = %s allow=%v", v2.State, v2.AllowTrade)
	}
	// Lane < 10 floor applies even with 5 slice samples.
	ep3 := NewEdgePolicy(5, 10)
	for i := 0; i < 5; i++ {
		ep3.Record(s(t0.Add(time.Duration(i)*time.Minute), t0.Add(time.Duration(i+30)*time.Minute), 0.5, 0.02, 1, 0.5, 1))
	}
	if v3 := ep3.Verdict("sports.nfl", "KXS", "yes", 0.5); v3.State != "insufficient_sample" {
		t.Fatalf("lane<10 = %s, want insufficient_sample", v3.State)
	}
}

func TestEdgePolicyBrierFrozen(t *testing.T) {
	ep := NewEdgePolicy(5, 10)
	t0 := time.Now()
	// Model Brier worse than entry price (model always 0.5 vs entry 0.8 on
	// settled-yes outcomes) => BrierDelta > 0 => frozen despite positive ROI.
	for i := 0; i < 5; i++ {
		ep.Record(s(t0.Add(time.Duration(i)*time.Minute), t0.Add(time.Duration(i+30)*time.Minute),
			0.8, 0.1, 1, 0.5, 1))
	}
	v := ep.Verdict("sports.nfl", "KXS", "yes", 0.5)
	if v.State != "frozen" {
		t.Fatalf("brier-worse slice = %s (delta %v), want frozen", v.State, v.BrierDelta)
	}
	// Calibrator view: EdgePolicies carries the frozen verdict under the slice key.
	policies := ep.EdgePolicies()
	key := domain.EdgeSliceKey("sports.nfl", "KXS", "yes", 0.5)
	if p, ok := policies[key]; !ok || p.State != "frozen" {
		t.Fatalf("EdgePolicies missing frozen slice: %+v", policies)
	}
}
