package read

import (
	"time"

	"kalshi-v2/internal/domain"
)

// ProjectQPUPrior is the single seam Decide()/DecideExit() call (§4.3.2):
// consult the ingested QPU slate for ticker, apply the lane mode + §8 freeze
// state, and return the probability the gate chain should use. It never touches
// the filesystem (I3) — it only reads the bus-ingested state.
//
// Classical fallback is silent and total: a missing prior, an expired slate, or
// a frozen/Shadow lane produces the classical probability with source
// "classical" — so shadow mode is byte-for-byte identical to a no-QPU run.
func ProjectQPUPrior(
	state *domain.QPUSlate,
	ticker string,
	classicalProb float64,
	bookAt time.Time,
	mode LaneMode,
	qpuLaneFrozen bool, // §8: qpu_kernel lane frozen to research-only?
	calibrate func(entry domain.QPUPriorEntry) float64, // §8 calibration apply + G2 shrinkage; nil => identity
) (prob float64, source string) {
	classical := func() (float64, string) { return classicalProb, "classical" }

	if state == nil || state.Priors == nil {
		return classical()
	}
	entry, ok := state.Priors[ticker]
	if !ok {
		return classical()
	}
	if !bookAt.IsZero() && state.ExpiresAt.Before(bookAt) {
		return classical()
	}
	switch mode {
	case LaneActive:
		if qpuLaneFrozen {
			return classical() // §8 freeze → research-only: never affects sizing
		}
		if calibrate == nil {
			calibrate = func(e domain.QPUPriorEntry) float64 { return e.QPUProb }
		}
		p := calibrate(entry)
		if p > 0 && p < 1 {
			return p, "qpu"
		}
		return classical()
	case LaneShadow:
		// §8 shadows the prior into the qpu_kernel calibration tracker for
		// post-settlement ECE/net-Brier scoring; downstream probability is
		// classical (hence byte-identical to a no-QPU run).
		return classical()
	default:
		return classical()
	}
}
