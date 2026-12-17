// Package calib is the §8 calibration / §8.1 forward-only Edge Policy seam the
// pure gates consume (full Platt/bin calibration lands in M5). The EdgePolicy
// counts ONLY strictly forward-settled outcomes (settle_ts > placed_at;
// backfills excluded), enforces the 5/10 sample floors, and freezes a slice at
// n>=5 with negative capital_weighted_roi or Brier worse than entry price.
//
// M5 adds live paper/fill tracking per domain lane (shared embed.ClassifyDomain
// key), per-lane ECE/Brier/capital-weighted ROI metrics, memory-seeded priors
// (§15.5 — never inflating the forward-only n used by §8.1 floors), and the §8
// lane freeze rule (ECE >= --ece-freeze or Brier >= --brier-freeze relative to
// the domain base-rate baseline).
package calib

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"kalshi-v2/internal/domain"
	"kalshi-v2/internal/embed"
	"kalshi-v2/internal/memory"
)

// PriorBucket is the memory-plane calibration-seed bucket type (§15.5).
// Aliasing memory.PriorBucket keeps *memory.Store directly assignable to
// PriorSource without copying or duplicating the memory-plane struct.
type PriorBucket = memory.PriorBucket

// PriorSource is the optional read-only prior seam matching
// memory.Store.PriorFor(domain, width). Implementations must only return
// settled, tied_out==true historical seeds; memory.Store.PriorFor enforces
// that contract. A nil source is safe and means "no priors".
type PriorSource interface {
	PriorFor(domain string, width float64) ([]PriorBucket, error)
}

// PriorFunc adapts a function to PriorSource (handy for tests/static priors).
type PriorFunc func(domain string, width float64) ([]PriorBucket, error)

func (f PriorFunc) PriorFor(domain string, width float64) ([]PriorBucket, error) {
	return f(domain, width)
}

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

	// Optional market context used to derive the lane with the shared
	// embed.ClassifyDomain key (category + ticker + rules, matching
	// pipeline.laneOf). When empty, Domain is normalized through the same
	// classifier.
	Category string
	Ticker   string
	Rules    string
}

// Config tunes the §8 / §8.1 policy. Zero values fall back to the normative
// defaults (slice floor 5, lane floor 10, min-calibration-n 20, ECE 0.15,
// Brier 0.25).
type Config struct {
	MinSliceN       int
	MinLaneN        int
	MinCalibrationN int
	ECEFreeze       float64
	BrierFreeze     float64
	PriorSource     PriorSource
	PriorWidth      float64
	// ShrinkBeta is the add-β smoothing pseudo-count for §8 p_raw -> p_cal
	// bins (default 1.0). SeedsPerSelfSettle weights memory analog seeds
	// toward self-settles (default 5 analog seeds ≈ 1 self-settle, §8/G2).
	ShrinkBeta         float64
	SeedsPerSelfSettle float64
}

// DefaultConfig returns the §18.3 / §8.1 defaults.
func DefaultConfig() Config {
	return Config{
		MinSliceN:          5,
		MinLaneN:           10,
		MinCalibrationN:    20,
		ECEFreeze:          0.15,
		BrierFreeze:        0.25,
		PriorWidth:         0.1,
		ShrinkBeta:         1.0,
		SeedsPerSelfSettle: 5,
	}
}

// LaneMetrics is the CALIBRATION-tab / live M5 view of one domain lane.
// N/ForwardN count ONLY strictly forward-settled self samples (I9); memory
// priors never inflate them.
type LaneMetrics struct {
	Domain             string        `json:"domain"`
	N                  int           `json:"n"`
	ForwardN           int           `json:"forward_n"`
	ECE                float64       `json:"ece"`
	Brier              float64       `json:"brier"`
	EntryBrier         float64       `json:"entry_brier"`
	BrierDelta         float64       `json:"brier_delta"`
	CapitalWeightedROI float64       `json:"capital_weighted_roi"`
	Frozen             bool          `json:"frozen"`
	FreezeReason       string        `json:"freeze_reason,omitempty"`
	PolicyState        string        `json:"policy_state"` // insufficient_sample|active|frozen
	Tier               string        `json:"tier"`         // paper|probation|live
	MemorySeeded       bool          `json:"memory_seeded"`
	PriorBaseRate      float64       `json:"prior_base_rate,omitempty"`
	PriorN             int           `json:"prior_n,omitempty"`
	PriorBuckets       []PriorBucket `json:"prior_buckets,omitempty"`
}

// EdgePolicy tracks per-slice forward-settled samples and per-lane live
// calibration metrics.
type EdgePolicy struct {
	minSliceN       int // <5 slice -> insufficient_sample
	minLaneN        int // <10 lane -> cap at paper/probation
	minCalibrationN int // <20 forward lane samples -> insufficient_sample (Gate 3)
	eceFreeze       float64
	brierFreeze     float64
	priorWidth      float64
	shrinkBeta      float64
	seedsPerSettle  float64

	mu          sync.Mutex
	slices      map[string][]Sample
	lanes       map[string][]Sample
	priorSource PriorSource
}

// NewEdgePolicy builds the §8.1 policy (floors 5 / 10, defaults for §8).
func NewEdgePolicy(minSliceN, minLaneN int) *EdgePolicy {
	cfg := DefaultConfig()
	cfg.MinSliceN = minSliceN
	cfg.MinLaneN = minLaneN
	return NewPolicy(cfg)
}

// NewPolicy builds an EdgePolicy from Config (zero fields -> defaults).
func NewPolicy(cfg Config) *EdgePolicy {
	def := DefaultConfig()
	if cfg.MinSliceN <= 0 {
		cfg.MinSliceN = def.MinSliceN
	}
	if cfg.MinLaneN <= 0 {
		cfg.MinLaneN = def.MinLaneN
	}
	if cfg.MinCalibrationN <= 0 {
		cfg.MinCalibrationN = def.MinCalibrationN
	}
	if cfg.ECEFreeze <= 0 {
		cfg.ECEFreeze = def.ECEFreeze
	}
	if cfg.BrierFreeze <= 0 {
		cfg.BrierFreeze = def.BrierFreeze
	}
	if cfg.PriorWidth <= 0 {
		cfg.PriorWidth = def.PriorWidth
	}
	if cfg.ShrinkBeta <= 0 {
		cfg.ShrinkBeta = def.ShrinkBeta
	}
	if cfg.SeedsPerSelfSettle <= 0 {
		cfg.SeedsPerSelfSettle = def.SeedsPerSelfSettle
	}
	return &EdgePolicy{
		minSliceN:       cfg.MinSliceN,
		minLaneN:        cfg.MinLaneN,
		minCalibrationN: cfg.MinCalibrationN,
		eceFreeze:       cfg.ECEFreeze,
		brierFreeze:     cfg.BrierFreeze,
		priorWidth:      cfg.PriorWidth,
		shrinkBeta:      cfg.ShrinkBeta,
		seedsPerSettle:  cfg.SeedsPerSelfSettle,
		slices:          map[string][]Sample{},
		lanes:           map[string][]Sample{},
		priorSource:     cfg.PriorSource,
	}
}

// SetPriorSource attaches/replaces the optional read-only memory prior source.
// Nil detaches it safely.
func (e *EdgePolicy) SetPriorSource(src PriorSource) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.priorSource = src
}

// ClassifyLane derives the shared §16 lane key for market metadata, matching
// pipeline.laneOf and memory's backfill/research classifier.
func ClassifyLane(category, ticker, rules string) string {
	c := strings.ToLower(category + " " + ticker + " " + rules)
	return embed.ClassifyDomain(c)
}

// NormalizeLane maps a domain string to the shared classifier key, preserving
// explicit non-taxonomy domain names (useful for tests/custom lanes).
func NormalizeLane(domainName string) string {
	raw := strings.TrimSpace(domainName)
	if raw == "" {
		return "general"
	}
	d := embed.ClassifyDomain(strings.ToLower(raw))
	if d == "general" && !strings.EqualFold(raw, "general") {
		return raw
	}
	return d
}

func laneOfSample(s Sample) string {
	if s.Category != "" || s.Ticker != "" || s.Rules != "" {
		return ClassifyLane(s.Category, s.Ticker, s.Rules)
	}
	return NormalizeLane(s.Domain)
}

// Record adds a sample ONLY when it is strictly forward-settled
// (settle_ts > placed_at — I9): backfills/historicals never enter the policy.
// The lane is grouped under the shared embed.ClassifyDomain key.
func (e *EdgePolicy) Record(s Sample) {
	if !s.SettledAt.After(s.PlacedAt) {
		return
	}
	lane := laneOfSample(s)
	s.Domain = lane
	e.mu.Lock()
	defer e.mu.Unlock()
	key := domain.EdgeSliceKey(lane, s.Series, s.Side, s.EdgeBucket)
	e.slices[key] = append(e.slices[key], s)
	e.lanes[lane] = append(e.lanes[lane], s)
}

// Ingest is an explicit forward-only outcome ingestion alias for Record.
func (e *EdgePolicy) Ingest(s Sample) { e.Record(s) }

// IngestSettle ingests one forward-settled outcome (settle_ts > placed_at).
func (e *EdgePolicy) IngestSettle(s Sample) { e.Record(s) }

// Verdict returns the §8.1 edge verdict for one slice.
func (e *EdgePolicy) Verdict(domainName, series, side string, bucket float64) domain.EdgeSlicePolicy {
	lane := NormalizeLane(domainName)
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.verdictLocked(lane, series, side, bucket)
}

// verdictLocked computes a verdict for one slice (caller holds mu). Precedence
// (§8.1): a slice at n>=5 with negative capital-weighted ROI or worse-than-
// entry Brier is FROZEN regardless of the lane floor; otherwise the lane floor
// (< 10 forward-settled) yields insufficient_sample (no rule, tier-capped),
// and the §8 lane freeze (ECE/Brier) freezes every slice in the lane.
func (e *EdgePolicy) verdictLocked(domainName, series, side string, bucket float64) domain.EdgeSlicePolicy {
	key := domain.EdgeSliceKey(domainName, series, side, bucket)
	ep := domain.EdgeSlicePolicy{Domain: domainName, Series: series, Side: side, EdgeBucket: bucket}
	slice := e.slices[key]
	laneSamples := e.lanes[domainName]
	laneN := len(laneSamples)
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
	if lm := e.laneStatsLocked(domainName, laneSamples, true); lm.Frozen {
		ep.State, ep.AllowTrade = "frozen", false
		return ep
	}
	if ep.N < e.minSliceN || laneN < e.minLaneN {
		ep.State, ep.AllowTrade = "insufficient_sample", true // no rule -> gate doesn't block
		return ep
	}
	ep.State, ep.AllowTrade = "ok", true
	return ep
}

// EdgePolicies is the Calibrator view for Gate 3 (slice-keyed verdicts).
// A lane frozen by the §8 ECE/Brier rule emits a wildcard sentinel keyed by
// domain.EdgeSliceKey(lane, "*", "*", 0) so unseen (series, bucket) slices are
// blocked by Gate 3 as well (paired with the sentinel check in pipeline.go).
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
	for lane, samples := range e.lanes {
		lm := e.laneStatsLocked(lane, samples, true)
		if !lm.Frozen {
			continue
		}
		out[domain.EdgeSliceKey(lane, "*", "*", 0)] = domain.EdgeSlicePolicy{
			Domain: lane, Series: "*", Side: "*", EdgeBucket: 0,
			N: lm.ForwardN, CapitalWeightedROI: lm.CapitalWeightedROI,
			BrierDelta: lm.BrierDelta, State: "frozen", AllowTrade: false,
		}
	}
	return out
}

// Calibrate maps a raw model probability pRaw to a calibrated pCal using §8
// 10-bin add-β shrinkage (plus a weighted memory-prior seed when the lane has
// fewer than min_calibration_n forward-settled samples). It is deterministic:
// the same state and pRaw always produce the same pCal.
//
// ok reports whether a grounded mapping exists: the lane has >= min calibration
// forward samples, or a tied-out memory prior seed is attached (and the lane is
// not frozen). §8.1 Gate 3 still enforces the strict forward-only CalibN floor
// independently — priors never waive that floor.
func (e *EdgePolicy) Calibrate(domainName string, pRaw float64) (pCal float64, ok bool) {
	lane := NormalizeLane(domainName)
	e.mu.Lock()
	samples := append([]Sample(nil), e.lanes[lane]...)
	src := e.priorSource
	beta := e.shrinkBeta
	seedsPer := e.seedsPerSettle
	priorWidth := e.priorWidth
	minN := e.minCalibrationN
	e.mu.Unlock()

	lm := e.laneStatsLocked(lane, samples, true)
	if lm.Frozen {
		return 0.5, false
	}

	var binN [10]int
	var binOut [10]float64
	for _, s := range samples {
		p := clamp01(s.ModelProb)
		y := clamp01(s.Outcome)
		b := int(math.Floor(p * 10))
		if b < 0 {
			b = 0
		}
		if b > 9 {
			b = 9
		}
		binN[b]++
		binOut[b] += y
	}

	hasPrior := false
	priorRate := 0.0
	priorTotal := 0
	if len(samples) < minN && src != nil && seedsPer > 0 {
		if buckets, err := src.PriorFor(lane, priorWidth); err == nil {
			if total, rate, ok := priorStats(buckets); ok {
				hasPrior = true
				priorRate = rate
				priorTotal = total
			}
		}
	}

	b := int(math.Floor(clamp01(pRaw) * 10))
	if b < 0 {
		b = 0
	}
	if b > 9 {
		b = 9
	}
	n := float64(binN[b])
	y := binOut[b]
	if hasPrior {
		// Weighted prior seed: default 5 analog seeds ≈ 1 self-settle. Both
		// the add-β pseudo-count and the weighted seed shrink toward the
		// domain base rate (a new domain therefore starts at its honest prior).
		w := float64(priorTotal) / seedsPer
		pCal = (y + (beta+w)*priorRate) / (n + beta + w)
	} else {
		// Canonical add-β smoothing toward 0.5: a 2-sample bin never reads
		// 0-or-1, and an empty lane returns the uninformative 0.5.
		pCal = (y + beta*0.5) / (n + beta)
	}
	if math.IsNaN(pCal) || math.IsInf(pCal, 0) {
		pCal = 0.5
	}
	if pCal < 0 {
		pCal = 0
	}
	if pCal > 1 {
		pCal = 1
	}
	ok = len(samples) >= minN || hasPrior
	return pCal, ok
}

func priorStats(buckets []PriorBucket) (total int, rate float64, ok bool) {
	sum := 0.0
	for _, b := range buckets {
		if b.Count <= 0 {
			continue
		}
		total += b.Count
		sum += b.BaseRate * float64(b.Count)
	}
	if total == 0 {
		return 0, 0, false
	}
	return total, sum / float64(total), true
}

// LaneN is the Calibrator view of the forward-settled lane count.
func (e *EdgePolicy) LaneN(lane string) int {
	lane = NormalizeLane(lane)
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.lanes[lane])
}

// LaneMetrics computes the live per-lane metrics for one domain lane. A new
// domain (forward n < min_calibration_n) shows its memory-seeded prior marked
// MemorySeeded=true while ForwardN stays 0 and PolicyState stays
// insufficient_sample.
func (e *EdgePolicy) LaneMetrics(domainName string) LaneMetrics {
	lane := NormalizeLane(domainName)
	e.mu.Lock()
	samples := append([]Sample(nil), e.lanes[lane]...)
	src := e.priorSource
	e.mu.Unlock()
	lm := e.laneStatsLocked(lane, samples, true)
	if lm.ForwardN < e.minCalibrationN && src != nil {
		buckets, err := src.PriorFor(lane, e.priorWidth)
		if err == nil && len(buckets) > 0 {
			total, sum := 0, 0.0
			for _, b := range buckets {
				if b.Count <= 0 {
					continue
				}
				total += b.Count
				sum += b.BaseRate * float64(b.Count)
			}
			if total > 0 {
				lm.MemorySeeded = true
				lm.PriorN = total
				lm.PriorBaseRate = sum / float64(total)
				lm.PriorBuckets = append([]PriorBucket(nil), buckets...)
				sort.Slice(lm.PriorBuckets, func(i, j int) bool {
					if lm.PriorBuckets[i].Bucket != lm.PriorBuckets[j].Bucket {
						return lm.PriorBuckets[i].Bucket < lm.PriorBuckets[j].Bucket
					}
					return lm.PriorBuckets[i].LabelL < lm.PriorBuckets[j].LabelL
				})
			}
		}
	}
	return lm
}

// LaneMetricsAll returns deterministic domain-sorted metrics for every lane
// with forward samples.
func (e *EdgePolicy) LaneMetricsAll() []LaneMetrics {
	e.mu.Lock()
	keys := make([]string, 0, len(e.lanes))
	for k := range e.lanes {
		keys = append(keys, k)
	}
	e.mu.Unlock()
	sort.Strings(keys)
	out := make([]LaneMetrics, 0, len(keys))
	for _, k := range keys {
		out = append(out, e.LaneMetrics(k))
	}
	return out
}

// Lanes is an alias for LaneMetricsAll (CALIBRATION tab convenience).
func (e *EdgePolicy) Lanes() []LaneMetrics { return e.LaneMetricsAll() }

// laneStatsLocked computes per-lane calibration metrics from samples. It does
// not touch the prior source and is safe to call with e.mu held.
func (e *EdgePolicy) laneStatsLocked(domainName string, samples []Sample, withMetrics bool) LaneMetrics {
	lm := LaneMetrics{Domain: domainName, N: len(samples), ForwardN: len(samples)}
	n := len(samples)
	if n > 0 && withMetrics {
		var binN [10]int
		var binPred, binOut [10]float64
		var brier, entryBrier, pnl, capital, outSum float64
		for _, s := range samples {
			p := clamp01(s.ModelProb)
			y := clamp01(s.Outcome)
			b := int(math.Floor(p * 10))
			if b < 0 {
				b = 0
			}
			if b > 9 {
				b = 9
			}
			binN[b]++
			binPred[b] += p
			binOut[b] += y
			dp := p - y
			brier += dp * dp
			de := s.EntryPrice - y
			entryBrier += de * de
			pnl += s.Pnl
			capital += s.Capital
			outSum += y
		}
		lm.Brier = brier / float64(n)
		lm.EntryBrier = entryBrier / float64(n)
		lm.BrierDelta = lm.Brier - lm.EntryBrier
		lm.CapitalWeightedROI = pnl / math.Max(capital, 1e-9)
		var ece float64
		for b := 0; b < 10; b++ {
			if binN[b] == 0 {
				continue
			}
			avgPred := binPred[b] / float64(binN[b])
			avgOut := binOut[b] / float64(binN[b])
			ece += (float64(binN[b]) / float64(n)) * math.Abs(avgPred-avgOut)
		}
		lm.ECE = ece
		// Domain baseline = base-rate constant predictor over the same window
		// (§8): Brier freezes only when it also exceeds this baseline (G22).
		baseRate := outSum / float64(n)
		var baselineBrier float64
		for _, s := range samples {
			d := baseRate - clamp01(s.Outcome)
			baselineBrier += d * d
		}
		baselineBrier /= float64(n)
		if n >= e.minCalibrationN {
			switch {
			case ece >= e.eceFreeze:
				lm.Frozen = true
				lm.FreezeReason = fmt.Sprintf("ECE %.4f >= %.2f", ece, e.eceFreeze)
			case lm.Brier >= e.brierFreeze && lm.Brier > baselineBrier+1e-9:
				lm.Frozen = true
				lm.FreezeReason = fmt.Sprintf("Brier %.4f >= %.2f (baseline %.4f)", lm.Brier, e.brierFreeze, baselineBrier)
			}
		}
	}
	if lm.Frozen {
		lm.PolicyState = "frozen"
	} else if n < e.minCalibrationN {
		lm.PolicyState = "insufficient_sample"
	} else {
		lm.PolicyState = "active"
	}
	// §8.1 strict sample floors: <10 lane trades cap allocation at paper;
	// 10..19 stays probation; >=20 and unfrozen may reach live.
	lm.Tier = "paper"
	if n >= e.minLaneN {
		lm.Tier = "probation"
	}
	if n >= e.minCalibrationN && !lm.Frozen {
		lm.Tier = "live"
	}
	return lm
}

// Frozen reports the §8 lane freeze state for a domain lane.
func (e *EdgePolicy) Frozen(domainName string) bool {
	return e.LaneMetrics(domainName).Frozen
}

// PolicyState reports insufficient_sample|active|frozen for a domain lane.
func (e *EdgePolicy) PolicyState(domainName string) string {
	return e.LaneMetrics(domainName).PolicyState
}

// LaneTier reports the lane tier cap (paper|probation|live) per §8.1.
func (e *EdgePolicy) LaneTier(domainName string) string {
	return e.LaneMetrics(domainName).Tier
}

func clamp01(f float64) float64 {
	if f < 0 {
		return 0
	}
	if f > 1 {
		return 1
	}
	return f
}
