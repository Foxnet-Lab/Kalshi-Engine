// Package calib is the §8 calibration / §8.1 forward-only Edge Policy seam the
// pure gates consume (full Platt/bin calibration lands in M5). The EdgePolicy
// counts ONLY strictly forward-settled outcomes (settle_ts > placed_at;
// backfills excluded), enforces the 5/10 sample floors, and freezes a slice at
// n>=5 with negative capital_weighted_roi or Brier worse than entry price.
package calib

import (
	"math"
	"strconv"
	"strings"
	"sync"
	"time"

	"kalshi-v2/internal/domain"
)

// Calibrator is the minimal interface Gate 3 needs (M3-SPEC §4).
type Calibrator interface {
	LaneN(lane string) int
	EdgePolicies() map[string]domain.EdgeSlicePolicy
}

// Sample is one strictly forward-settled trade in a §8.1 slice.
type Sample struct {
	Domain     string
	Series     string
	Side       string
	EdgeBucket float64
	PlacedAt   time.Time
	SettledAt  time.Time
	EntryPrice float64
	ModelProb  float64
	Outcome    float64 // 0|1
	Pnl        float64
	Capital    float64
}

// EdgePolicy tracks per-slice forward-settled samples.
type EdgePolicy struct {
	minSliceN int // <5 slice -> insufficient_sample
	minLaneN  int // <10 lane -> insufficient (cap at paper/probation)

	mu     sync.Mutex
	slices map[string][]Sample
	lanes  map[string][]Sample
}

// NewEdgePolicy builds the §8.1 policy (floors 5 / 10).
func NewEdgePolicy(minSliceN, minLaneN int) *EdgePolicy {
	if minSliceN <= 0 {
		minSliceN = 5
	}
	if minLaneN <= 0 {
		minLaneN = 10
	}
	return &EdgePolicy{minSliceN: minSliceN, minLaneN: minLaneN,
		slices: map[string][]Sample{}, lanes: map[string][]Sample{}}
}

// Record adds a sample ONLY when it is strictly forward-settled
// (settle_ts > placed_at — I9): backfills/historicals never enter the policy.
func (e *EdgePolicy) Record(s Sample) {
	if !s.SettledAt.After(s.PlacedAt) {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	key := domain.EdgeSliceKey(s.Domain, s.Series, s.Side, s.EdgeBucket)
	e.slices[key] = append(e.slices[key], s)
	e.lanes[s.Domain] = append(e.lanes[s.Domain], s)
}

// Verdict returns the §8.1 edge verdict for one slice.
func (e *EdgePolicy) Verdict(domainName, series, side string, bucket float64) domain.EdgeSlicePolicy {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.verdictLocked(domainName, series, side, bucket)
}

// verdictLocked computes a verdict for one slice (caller holds mu). Precedence
// (§8.1): a slice at n>=5 with negative capital-weighted ROI or worse-than-
// entry Brier is FROZEN regardless of the lane floor; otherwise the lane floor
// (< 10 forward-settled) yields insufficient_sample (no rule, tier-capped).
func (e *EdgePolicy) verdictLocked(domainName, series, side string, bucket float64) domain.EdgeSlicePolicy {
	key := domain.EdgeSliceKey(domainName, series, side, bucket)
	ep := domain.EdgeSlicePolicy{Domain: domainName, Series: series, Side: side, EdgeBucket: bucket}
	slice := e.slices[key]
	laneN := len(e.lanes[domainName])
	ep.N = len(slice)
	if ep.N >= e.minSliceN {
		var cw, capSum, modelBrier, entryBrier float64
		for _, s := range slice {
			cw += s.Pnl
			capSum += s.Capital
			db := s.ModelProb - s.Outcome
			modelBrier += db * db
			eb := s.EntryPrice - s.Outcome
			entryBrier += eb * eb
		}
		ep.CapitalWeightedROI = cw / math.Max(capSum, 1e-9)
		ep.BrierDelta = (modelBrier - entryBrier) / float64(len(slice))
		if ep.CapitalWeightedROI < 0 || ep.BrierDelta > 0 {
			ep.State, ep.AllowTrade = "frozen", false
			return ep
		}
	}
	if ep.N < e.minSliceN || laneN < e.minLaneN {
		ep.State, ep.AllowTrade = "insufficient_sample", true // no rule -> gate doesn't block
		return ep
	}
	ep.State, ep.AllowTrade = "ok", true
	return ep
}

// EdgePolicies is the Calibrator view for Gate 3 (slice-keyed verdicts).
func (e *EdgePolicy) EdgePolicies() map[string]domain.EdgeSlicePolicy {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := map[string]domain.EdgeSlicePolicy{}
	for key := range e.slices {
		var domainName, series, side string
		bucket := 0.0
		// key = domain|series|side|bucket — split deterministically
		parts := strings.Split(key, "|")
		if len(parts) == 4 {
			domainName, series, side = parts[0], parts[1], parts[2]
			if f, err := strconv.ParseFloat(parts[3], 64); err == nil {
				bucket = f
			}
		}
		out[key] = e.verdictLocked(domainName, series, side, bucket)
	}
	return out
}

// LaneN is the Calibrator view of the forward-settled lane count.
func (e *EdgePolicy) LaneN(lane string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.lanes[lane])
}
