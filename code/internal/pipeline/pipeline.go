// Package pipeline implements the PURE Decision plane (§6/§6.1): Decide()
// Gates 1–10 and DecideExit() E1–E5. I3: zero network, zero disk, zero
// time.Now() — every clock read comes from RiskState.Now, and QPU priors are
// consumed via the bus-ingested state.QPUSlate projection. The same inputs
// always produce the same Decision (replay-deterministic, §19.1).
package pipeline

import (
	"math"
	"strconv"
	"strings"
	"time"

	"kalshi-v2/internal/domain"
	"kalshi-v2/internal/embed"
	"kalshi-v2/internal/read"
)

// Options carries every tunable the pure gates read (threaded from CLI/flags).
type Options struct {
	MinEdgeCents        float64
	MinCalibrationN     int
	ECEFreeze           float64
	BrierFreeze         float64
	AntiMartingaleCents float64
	ReentryMinAge       time.Duration
	BookStale           time.Duration

	MarketCapContracts float64
	MarketCapDollars   float64
	SeriesCapDollars   float64
	EquityFractionCap  float64
	MaxDailyExposure   float64
	MaxDailyLoss       float64
	MaxRestingOrders   int
	UWHourlyBudget     int
	CapOverride        bool
	AckRisk            bool
	AckExitLoss        bool
	ExitMaxLoss        float64
	ExitCrossMaxSpread int
	MinCloseHorizon    time.Duration
}

// DefaultOptions are the §18.3 defaults.
func DefaultOptions() Options {
	return Options{
		MinEdgeCents: 2, MinCalibrationN: 20, ECEFreeze: 0.15, BrierFreeze: 0.25,
		AntiMartingaleCents: 5, ReentryMinAge: 10 * time.Minute, BookStale: 5 * time.Second,
		MarketCapContracts: 3, MarketCapDollars: 3, SeriesCapDollars: 3, EquityFractionCap: 0.15,
		MaxDailyExposure: 5, MaxDailyLoss: 3, MaxRestingOrders: 10, UWHourlyBudget: 5,
		ExitMaxLoss: 1.0, ExitCrossMaxSpread: 3, MinCloseHorizon: 5 * time.Minute,
	}
}

// fail builds a SKIP/HOLD decision recording the first failed gate.
func fail(gate uint8, action, reason string) domain.Decision {
	return domain.Decision{Action: action, Reason: reason, GateFail: gate}
}

// feePerContract computes the §9 taker fee to $0.0001 with EXACT integer
// ten-thousandths arithmetic (M3-AUD-07): ceil(0.07 * C * P * (1-P) * 1e4) =
// ceil(700*P*(1-P))/1e4 — avoids the ceil(175.00000000000003)/1e4 float
// artifact that produced 0.0176 instead of 0.0175 at P=0.5. M = 1 (taker).
func feePerContract(price float64) float64 {
	if price <= 0 || price >= 1 {
		return 0
	}
	n := math.Ceil(700 * price * (1 - price))
	return n / 10000
}

// Decide runs Gates 1–10 in strict order. p_cal may be QPU-projected (Gate 3)
// via the bus-ingested slate; shadow returns classical byte-identically.
func Decide(o Options, state domain.RiskState, m domain.Market, b domain.Book,
	sig domain.Signal, plan domain.UnderwritePlan) domain.Decision {

	// --- Gate 1: market eligible ---
	switch m.Status {
	case "active", "open":
	default:
		return fail(1, "SKIP", "market not open/active: "+m.Status)
	}
	if !m.Verified {
		return fail(1, "SKIP", "market not contract-verified (§12.6)")
	}
	if !state.Now.Before(m.CloseAt.Add(-o.MinCloseHorizon)) {
		return fail(1, "SKIP", "too close to close")
	}

	// --- Gate 2: signal fresh ---
	if sig.ResearchPassID == "" {
		return fail(2, "SKIP", "signal missing ResearchPassID")
	}
	if !sig.ExpiresAt.IsZero() && !state.Now.Before(sig.ExpiresAt) {
		return fail(2, "SKIP", "signal expired")
	}
	if sig.Source == "" {
		return fail(2, "SKIP", "signal source missing")
	}

	// --- Gate 3: calibrated + §8.1 edge + QPU projection ---
	pCal, probSrc := read.ProjectQPUPrior(state.QPUSlate, m.Ticker, sig.PYesCal, b.At,
		read.LaneMode(state.QPULaneMode), state.QPULaneFrozen, nil)
	if probSrc != "qpu" {
		probSrc = "classical"
	}
	lane := laneOf(m)
	if n := state.CalibN[lane]; n < o.MinCalibrationN {
		return fail(3, "SKIP", "lane under-calibrated (n<min)")
	}
	// M4-AUD-04 (§5.5): the LANE-WIDE sentinel EdgeSliceKey(lane,"*","*",0)
	// freezes an entire lane — unseen series/buckets are blocked too (supports
	// M5-AUD-01). Checked BEFORE the per-slice lookup.
	if ep, ok := state.EdgePolicies[domain.EdgeSliceKey(lane, "*", "*", 0)]; ok && (ep.State == "frozen" || !ep.AllowTrade) {
		return fail(3, "SKIP", "edge policy "+ep.State+" (lane-wide)")
	}
	sliceKey := domain.EdgeSliceKey(lane, m.Series, "yes", edgeBucket(pCal))
	if ep, ok := state.EdgePolicies[sliceKey]; ok && (ep.State == "frozen" || !ep.AllowTrade) {
		return fail(3, "SKIP", "edge policy "+ep.State)
	}

	// --- Gate 4: book sane ---
	if b.YesBid == nil || b.NoBid == nil || b.YesSize <= 0 || b.NoSize <= 0 {
		return fail(4, "SKIP", "book incomplete")
	}
	if !b.At.IsZero() && state.Now.Sub(b.At) > o.BookStale {
		return fail(4, "SKIP", "book stale")
	}
	crossed := b.YesAsk > 0 && *b.YesBid > b.YesAsk
	if crossed && b.CrossedConflations < 2 {
		return fail(4, "SKIP", "crossed book without conflation tolerance")
	}

	// --- Gate 5: fee-aware edge ---
	ask := b.YesAsk
	if ask <= 0 {
		return fail(5, "SKIP", "no ask")
	}
	fee := feePerContract(ask)
	net := pCal - ask - fee
	if net < o.MinEdgeCents/100 {
		return fail(5, "SKIP", "net edge below floor")
	}

	// --- Gate 6: risk caps ---
	capSize := gwCap(o, state, m, ask)
	if capSize <= 0 {
		return fail(6, "SKIP", "caps exhausted")
	}

	// --- Gate 7: anti-martingale (I6, cross-strike via series) ---
	sr := state.PerSeries[m.Series]
	if sr.LastFillPrice > 0 {
		adverse := ask <= sr.LastFillPrice-o.AntiMartingaleCents/100
		if adverse {
			ageOK := !sig.PassTS.IsZero() && sig.PassTS.Sub(sr.LastFillAt) >= o.ReentryMinAge
			fpChanged := sig.ContextFingerprint != "" && sig.ContextFingerprint != sr.LastFillPassFingerprint
			if !(ageOK && fpChanged) {
				return fail(7, "SKIP", "anti-martingale adverse re-entry blocked")
			}
		}
	}

	// --- Gate 8: half-Kelly sizing (§9) ---
	f := 0.5 * (pCal - ask) / (1 - ask)
	if f < 0 {
		return fail(8, "SKIP", "no positive Kelly fraction")
	}
	if f > o.EquityFractionCap {
		f = o.EquityFractionCap
	}
	contracts := f * state.Equity / ask
	if math.IsNaN(contracts) || contracts < 1 {
		return fail(8, "SKIP", "size below 1 contract")
	}
	size := math.Min(contracts, capSize)

	// --- Gate 9: underwriter advisory (I4) ---
	if !plan.Approved {
		return fail(9, "SKIP", "underwriter: "+plan.Reason)
	}
	if plan.MaxContracts > 0 {
		size = math.Min(size, plan.MaxContracts)
	}
	if plan.MaxPrice > 0 && ask > plan.MaxPrice {
		return fail(9, "SKIP", "ask above underwriter MaxPrice")
	}
	if size < 1 {
		return fail(9, "SKIP", "underwriter shrank below 1 contract")
	}

	// --- Gate 10: locks / kill switch (three-key arming is the dispatch gate) ---
	if state.RiskLocked {
		return fail(10, "HOLD", "risk locked")
	}
	if state.KillSwitchActive {
		return fail(10, "HOLD", "kill switch active")
	}
	if len(state.HardLocks) > 0 {
		return fail(10, "HOLD", "hard lock: "+state.HardLocks[0])
	}

	return domain.Decision{
		Action: "BUY", Side: "yes", Size: math.Floor(size),
		MaxPrice: ask, EdgeNet: net, Reason: "approved", GateFail: 0,
		BookSeq: b.Seq, ProbSource: probSrc,
	}
}

// laneOf derives the §8.1 lane via the SHARED classifier
// (embed.ClassifyDomain — M3-AUD-04) so Gate 3's CalibN/EdgePolicies keys
// match calib's LaneN/EdgePolicies and Sample.Domain exactly.
func laneOf(m domain.Market) string {
	return embed.ClassifyDomain(strings.ToLower(m.Category + " " + m.Ticker + " " + m.Rules))
}

// DecideExit runs Gates E1–E5 (§6.1) for a held position. Pure (I3): all
// market state comes from the inputs; entry/exit prices are compared on the
// YES-leg scale (side = yes leg only, §12 F2).
func DecideExit(o Options, state domain.RiskState, m domain.Market, pos domain.Position,
	b domain.Book, req domain.ExitRequest) domain.ExitDecision {

	ed := func(gate uint8, action, reason string) domain.ExitDecision {
		d := domain.ExitDecision{Action: action, Reason: reason, GateFail: gate,
			Size: pos.Count, BookSeq: b.Seq}
		if reason != "" {
			d.Banner = reason
		}
		return d
	}

	// ---- E1: reconciled ownership (phantom fill block) ----
	tr := state.PerTicker[m.Ticker]
	if tr.Held < pos.Count {
		return ed(1, "HOLD", "phantom position: ledger held < position count")
	}

	// ---- E4: reason validity gates BEFORE any book math (a bogus reason must
	// never reach E2/E3 and come back as a LIMIT) ----
	switch req.Reason {
	case "take_profit", "adverse_stop", "dead_money", "settle", "directive":
	default:
		return ed(4, "HOLD", "unknown exit reason "+req.Reason)
	}

	// ---- E2: marketable exit spread guard vs the INDEPENDENT reference ----
	bid := 0.0
	if b.YesBid != nil {
		bid = *b.YesBid
	}
	if bid <= 0 || b.YesAsk <= 0 {
		return ed(2, "HOLD", "no two-sided book")
	}
	spread := b.YesAsk - bid
	if spread <= 0 {
		spread = 0.01
	}
	maxCross := float64(o.ExitCrossMaxSpread) * spread
	exitAt := bid // we SELL the YES leg at the bid

	// ---- E3: discretionary loss floor — ALWAYS enforced BEFORE any E2
	// emission (M3H2-AUD-01): no discretionary exit (take_profit / dead_money
	// / directive) may ever emit below pos.EntryAvg - exitMaxLoss/count,
	// regardless of whether req.ReferencePrice is 0 or > 0. adverse_stop and
	// --ack-exit-loss stay exempt. ----
	discretionary := req.Reason == "take_profit" || req.Reason == "dead_money" || req.Reason == "directive"
	floor := 0.0
	if discretionary && !o.AckExitLoss {
		floor = pos.EntryAvg - o.ExitMaxLoss/pos.Count
		if exitAt < floor {
			return domain.ExitDecision{Action: "LIMIT", Price: floor, Size: pos.Count,
				Reason: "exit-max-loss breached", GateFail: 3, BookSeq: b.Seq,
				Banner: "exit-max-loss breached ($" + fmtPrice((pos.EntryAvg-exitAt)*pos.Count) + "): LIMIT @ " + fmtPrice(floor)}
		}
	}

	// ---- E2 continued: marketability vs the INDEPENDENT reference ----
	// M3-AUD-02: the reference is the LAST TRADE / depth-walk VWAP passed on
	// the request — never `mid - 3*spread` re-derived from the same book.
	// adverse_stop is exempt (I6 lets the stop through regardless).
	if req.Reason != "adverse_stop" {
		ref := req.ReferencePrice
		if ref > 0 {
			if exitAt < ref-maxCross {
				limitPrice := ref - maxCross
				if limitPrice < floor {
					limitPrice = floor // never emit below the E3 floor
				}
				if limitPrice > 0 {
					return domain.ExitDecision{Action: "LIMIT", Price: limitPrice, Size: pos.Count,
						Reason:   "spread guard vs reference: LIMIT @ " + fmtPrice(limitPrice),
						GateFail: 2, BookSeq: b.Seq}
				}
				return ed(2, "HOLD", "spread guard vs reference")
			}
		} else {
			// M3H2-AUD-01: NO independent reference -> NEVER a marketable sell
			// at the bid; emit a PASSIVE NON-CROSSING sell LIMIT at
			// max(yes-ask, floor) AFTER E3 (a caller that wants a market exit
			// must supply last-trade/VWAP).
			price := b.YesAsk
			if price < floor {
				price = floor
			}
			return domain.ExitDecision{Action: "LIMIT", Price: price, Size: pos.Count,
				Reason: "no independent exit reference (passive)", GateFail: 0, BookSeq: b.Seq,
				Banner: "no independent exit reference: passive LIMIT @ " + fmtPrice(price) + " (never crosses)"}
		}
	}

	// ---- E5: directives must pass E1–E4 (they did) ----
	return domain.ExitDecision{
		Action: "MARKET", Price: exitAt, Size: pos.Count, Reason: req.Reason,
		GateFail: 0, BookSeq: b.Seq,
	}
}

func fmtPrice(p float64) string {
	return strconv.FormatFloat(p, 'f', 2, 64)
}

func edgeBucket(p float64) float64 { return math.Floor(p*10) / 10 }

// gwCap computes the Gate-6/8 size cap: contracts bounded by the configured
// cap (clamped to 3 unless --cap-override --ack-risk), the market/series
// dollar caps, the daily exposure headroom, and the equity-fraction-at-risk.
func gwCap(o Options, state domain.RiskState, m domain.Market, ask float64) float64 {
	capC := o.MarketCapContracts
	if !o.CapOverride || !o.AckRisk {
		if capC > 3 {
			capC = 3
		}
	}
	tr := state.PerTicker[m.Ticker]
	sr := state.PerSeries[m.Series]
	// M3H2-AUD-04: per-market dollars used ONCE — ExposureDollars already IS
	// the cost basis; EntryAvg*Held must not be added on top (double count).
	used := tr.ExposureDollars
	if c := tr.EntryAvg * tr.Held; c > used {
		used = c
	}
	markHeadroom := o.MarketCapDollars - used
	serHeadroom := o.SeriesCapDollars - sr.ExposureDollars
	dailyHeadroom := o.MaxDailyExposure - state.DailyExposureUsed
	equityAtRisk := o.EquityFractionCap * state.Equity
	dollarCap := math.Min(markHeadroom, math.Min(serHeadroom, math.Min(dailyHeadroom, equityAtRisk)))
	if ask > 0 {
		if c := math.Floor(dollarCap / ask); c < capC {
			capC = c
		}
	}
	if capC < 1 {
		return 0
	}
	if state.RestingOrders >= o.MaxRestingOrders {
		return 0
	}
	return capC
}
