package app

// M4 write plane wiring: the 6 M3 single-writer boundaries, all driven through
// ONE write.Gateway + ONE risk.Ledger:
//
//	1. pipeline.Decide + pipeline.DecideExit -> write.ExecutionGateway
//	2. calib.EdgePolicy.Record on fills/settles -> Ledger.SetLaneCalibration
//	3. Ledger.Graduate on lane floor checks (n >= 10 + Brier skill)
//	4. Ledger.RecordFill / RecordSettle from the fill/settle stream (settles
//	   deduped via the ledger's seen_settlements — I7)
//	5. memory.Store.RecordHypothesis on entry fills + ResolveHypothesis on the
//	   settle event (the embedder also auto-resolves EvSettle)
//	6. research.Pipeline.BatchRead from a change-gated market watcher (§10.5)

import (
	"context"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/calib"
	"kalshi-v2/internal/domain"
	"kalshi-v2/internal/exchange"
	"kalshi-v2/internal/memory"
	"kalshi-v2/internal/pipeline"
	"kalshi-v2/internal/research"
	"kalshi-v2/internal/risk"
	"kalshi-v2/internal/write"
)

// M4Options carries everything the M4 runtime needs to wire the 6 boundaries.
type M4Options struct {
	Bus           *audit.Bus
	Client        *exchange.Client
	Ledger        *risk.Ledger
	Memory        *memory.Store
	ResearchPl    *research.Plane
	Pipeline      pipeline.Options
	Edge          *calib.EdgePolicy // §8.1 forward-only edge policy (constructed by the caller)
	Armed         bool
	Simulate      bool
	KillDirs      []string
	OrderIDPrefix string
	// DomainOf maps a market to its §16/§8.1 lane name (shared classifier).
	DomainOf     func(m domain.Market) string
	MarketOf     func(ticker string) (domain.Market, bool) // signal loop market lookup (board)
	BookOf       func(ticker string) (domain.Book, bool)   // signal loop book lookup (hub)
	BatchMax     int                                       // §10.5 micro-batch max (default 8)
	BatchWait    time.Duration                             // §10.5 flush window (default 1s)
	MinMoveCents float64                                   // §10.5 change-gate skip threshold (default 2)
}

// M4Runtime is the wired write plane. All mutations flow through the single
// gateway + ledger; the runtime is the driver the orchestrator calls.
type M4Runtime struct {
	bus  *audit.Bus
	gw   *write.Gateway
	led  *risk.Ledger
	edge *calib.EdgePolicy
	mem  *memory.Store
	pl   *research.Plane

	opts M4Options
	gate *research.ChangeGate

	mu            sync.Mutex
	fills         map[string]*fillMemo              // ticker -> last ENTRY fill memo (forward-only §8.1)
	calibPolicies map[string]domain.EdgeSlicePolicy // last-pushed calibration map (throttle)
	recordedPass  map[string]string                 // ticker -> ResearchPassID already recorded (double-record guard)

	batchMax  int
	batchWait time.Duration
	queue     chan research.BatchItem
	done      chan struct{}
	once      sync.Once
}

// fillMemo is the app-level fill record feeding §8.1 samples at settle time
// (the ledger keeps bookkeeping; the memo carries the research model prob).
type fillMemo struct {
	domainName string
	side       string
	modelProb  float64
	entry      float64
	placedAt   time.Time
	capital    float64
}

// WireM4 builds the gateway + runtime and starts the change-gated batcher.
func WireM4(ctx context.Context, o M4Options) *M4Runtime {
	if o.BatchMax <= 0 {
		o.BatchMax = 8
	}
	if o.BatchWait <= 0 {
		o.BatchWait = time.Second
	}
	if o.MinMoveCents <= 0 {
		o.MinMoveCents = 2
	}
	if o.DomainOf == nil {
		o.DomainOf = func(m domain.Market) string { return research.DefaultRegistry().Spec(m).Name }
	}
	gw := write.NewGateway(write.Options{
		Bus: o.Bus, Ledger: o.Ledger, Client: o.Client, Pipeline: o.Pipeline,
		Armed: o.Armed, Simulate: o.Simulate, KillDirs: o.KillDirs,
		OrderIDPrefix: o.OrderIDPrefix,
	})
	if o.Edge == nil {
		o.Edge = calib.NewEdgePolicy(5, 10)
	}
	rt := &M4Runtime{
		bus: o.Bus, gw: gw, led: o.Ledger, edge: o.Edge, mem: o.Memory, pl: o.ResearchPl,
		opts: o, gate: research.NewChangeGate(),
		fills: map[string]*fillMemo{}, calibPolicies: map[string]domain.EdgeSlicePolicy{},
		recordedPass: map[string]string{},
		batchMax:     o.BatchMax, batchWait: o.BatchWait,
		queue: make(chan research.BatchItem, 256), done: make(chan struct{}),
	}
	go rt.batcher(ctx)
	rt.signalLoop(ctx)
	return rt
}

// Gateway exposes the single write boundary (§2) for direct dispatch.
func (rt *M4Runtime) Gateway() *write.Gateway { return rt.gw }

// Close stops the batcher (idempotent).
func (rt *M4Runtime) Close() { rt.once.Do(func() { close(rt.done) }) }

// EvaluateAndDispatch is boundary 1 (entry): run pipeline.Decide (Gates 1–10)
// on the fresh (market, book, signal, plan) tuple, then send the approved
// decision through the gateway. On a live/paper ENTRY the runtime records the
// §15.8 hypothesis (boundary 5).
func (rt *M4Runtime) EvaluateAndDispatch(ctx context.Context, m domain.Market, b domain.Book,
	sig domain.Signal, plan domain.UnderwritePlan, corr string) (domain.Decision, write.Result, error) {
	dd := pipeline.Decide(rt.opts.Pipeline, rt.state(), m, b, sig, plan)
	if rt.bus != nil {
		_ = rt.bus.Publish(domain.Event{V: 1, Type: domain.EvDecision, Agent: "m4",
			Ticker: m.Ticker, CorrelationID: corr,
			Payload: domain.DecisionPayload{Action: dd.Action, Side: dd.Side, Size: dd.Size,
				MaxPrice: dd.MaxPrice, EdgeNet: dd.EdgeNet, GateFail: dd.GateFail,
				Reason: dd.Reason, BookSeq: dd.BookSeq}})
	}
	if dd.GateFail != 0 {
		return dd, write.Result{Blocked: true, BlockReason: "gate_" + itoa(int(dd.GateFail))}, nil
	}
	res, err := rt.gw.DispatchEntry(ctx, m, b, dd, sig, plan, corr)
	if err == nil && !res.Blocked {
		// Boundary 5 + §8.1 memo: record ONCE with the TRUE ResearchPassID
		// (never the context fingerprint), and remember the pass so the WS
		// OnFill path doesn't double-record (M4-AUD-04).
		rt.recordEntryState(m, sig, res.FillPrice, res.FillCount, corr)
	}
	return dd, res, err
}

// recordEntryState applies the entry's §15.8 hypothesis + §8.1 fill memo
// exactly once per research pass.
func (rt *M4Runtime) recordEntryState(m domain.Market, sig domain.Signal, price, size float64, corr string) {
	if size <= 0 {
		return
	}
	rt.mu.Lock()
	if prev := rt.recordedPass[m.Ticker]; prev == sig.ResearchPassID {
		rt.mu.Unlock()
		return // same pass already recorded (immediate fill + WS replay)
	}
	rt.recordedPass[m.Ticker] = sig.ResearchPassID
	if sig.PYesCal > 0 && rt.edge != nil && rt.opts.DomainOf != nil {
		rt.fills[m.Ticker] = &fillMemo{
			domainName: rt.opts.DomainOf(m), side: "yes", modelProb: sig.PYesCal,
			entry: price, placedAt: sig.PassTS, capital: price * size,
		}
	}
	rt.mu.Unlock()
	rt.recordHypothesis(m, sig, price, corr)
}

// EvaluateExit is boundary 1 (exit): exclusively through
// gateway.DispatchExit (which runs pipeline.DecideExit E1–E5).
func (rt *M4Runtime) EvaluateExit(ctx context.Context, m domain.Market, pos domain.Position,
	b domain.Book, req domain.ExitRequest, corr string) (write.Result, error) {
	return rt.gw.DispatchExit(ctx, m, pos, b, req, corr)
}

// OnFill intakes a WS/fill-stream fill (boundaries 2, 4, 5): the ledger is the
// single writer; the app memo feeds the §8.1 sample at settle time.
func (rt *M4Runtime) OnFill(m domain.Market, price, size float64, corr, passFP string,
	passTS time.Time, modelProb float64, side string) {
	rt.OnFillPayload(m, domain.FillPayload{Price: price, Count: size}, corr, passFP, passTS, modelProb, side)
}

// OnFillPayload is the payload-aware fill intake: it threads trade_id/order_id
// into the gateway's partial-fill dedup (M4H1-AUD-02).
func (rt *M4Runtime) OnFillPayload(m domain.Market, p domain.FillPayload, corr, passFP string,
	passTS time.Time, modelProb float64, side string) {
	rt.gw.OnFill(m, p.Price, p.Count, corr, passFP, p.TradeID, p.OrderID)
	if p.Count <= 0 {
		return // exits shrink the position; only ENTRY fills seed edge/hypotheses
	}
	// WS replay of an immediate fill (same pass) must not double-record.
	rt.mu.Lock()
	if rt.recordedPass[m.Ticker] == passFP {
		rt.mu.Unlock()
		return
	}
	rt.recordedPass[m.Ticker] = passFP
	if modelProb > 0 && rt.edge != nil && rt.opts.DomainOf != nil {
		rt.fills[m.Ticker] = &fillMemo{
			domainName: rt.opts.DomainOf(m), side: side, modelProb: modelProb,
			entry: p.Price, placedAt: passTS, capital: p.Price * p.Count,
		}
	}
	rt.mu.Unlock()
	rt.recordHypothesis(m, domain.Signal{ResearchPassID: passFP,
		PassTS: passTS, PYesCal: modelProb}, p.Price, corr)
}

// OnSettle intakes a settle (boundaries 2, 3, 4): the ledger dedups via
// seen_settlements (I7); a NEW settle completes the §8.1 sample, pushes the
// lane calibration, and runs the graduation check. Hypotheses are resolved by
// the embed.Embedder's EvSettle auto-resolution (M4-AUD-04: never resolve here
// — that would double-resolve).
func (rt *M4Runtime) OnSettle(m domain.Market, outcome float64, settleTS time.Time) bool {
	if !rt.gw.OnSettle(m, outcome, settleTS) {
		return false // replayed settle — seen_settlements dedup (I7)
	}
	rt.onSettledRegistration(m, outcome, settleTS)
	return true
}

func (rt *M4Runtime) state() domain.RiskState {
	if rt.led == nil {
		return domain.RiskState{}
	}
	return rt.led.Snapshot()
}

// signalLoop (M4-AUD-04 / M4H1-AUD-03) consumes the research bus and drives
// the write plane end-to-end: research.read + communicator.estimate +
// verifier.verdict + underwrite.plan for one (corr, ticker) assemble a Signal
// then EvaluateAndDispatch; user WS fills (agent != "write") feed
// OnFillPayload; settles feed OnSettle. Accumulators are keyed by
// corr|ticker (ticker stored on the acc), derive pCal from the communicator,
// VerifierLevel/Conf from the verifier, match plans by ticker fallback (the
// per-strike BatchRead underwrite uses a "-uw" corr), and evict stale entries
// (bounded).
func (rt *M4Runtime) signalLoop(ctx context.Context) {
	if rt.bus == nil {
		return
	}
	sub := rt.bus.Subscribe(audit.Lossy, 512)
	type acc struct {
		key, ticker           string
		passID, fp            string
		pRaw, pCal, conf      float64
		verifLevel, verifConf float64
		hasVerdict, hasPlan   bool
		plan                  domain.UnderwritePlan
		ts                    time.Time
	}
	accs := map[string]*acc{}
	var order []string // FIFO eviction of incomplete accs
	const maxAccs = 512
	findByTicker := func(ticker string) *acc {
		for _, a := range accs {
			if a.ticker == ticker {
				return a
			}
		}
		return nil
	}
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-rt.done:
				return
			case ev := <-sub:
				key := ev.CorrelationID + "|" + ev.Ticker
				getAcc := func() *acc {
					a := accs[key]
					if a == nil {
						a = &acc{key: key, ticker: ev.Ticker}
						accs[key] = a
						order = append(order, key)
					}
					return a
				}
				switch ev.Type {
				case domain.EvResearchRead:
					if p, ok := ev.Payload.(domain.ResearchReadPayload); ok {
						a := getAcc()
						a.passID, a.fp, a.pRaw = p.PassID, p.ContextFingerprint, p.PRaw
						a.ts = ev.TS
					}
				case domain.EvCommunicatorEst:
					// M4H1-AUD-03: pCal comes from the COMMUNICATOR (matches
					// Pipeline.llmPass: PYesCal = cp.Probability).
					if p, ok := ev.Payload.(domain.CommunicatorEstimatePayload); ok {
						a := getAcc()
						a.pCal, a.conf = p.Probability, p.Confidence
						if a.passID == "" {
							a.passID = p.PassID
						}
					}
				case domain.EvVerifierVerdict:
					if p, ok := ev.Payload.(domain.VerifierVerdictPayload); ok {
						a := getAcc()
						a.verifLevel, a.verifConf, a.hasVerdict = p.Level, p.Confidence, true
						if a.pCal <= 0 {
							a.pCal = p.Level
						}
						a.conf = p.Confidence
					}
				case domain.EvUnderwritePlan:
					if p, ok := ev.Payload.(domain.UnderwritePlanPayload); ok {
						// BatchRead gives each strike its own "-uw" corr — join
						// by ticker when the exact key has no acc.
						a := accs[key]
						if a == nil {
							a = findByTicker(ev.Ticker)
						}
						if a == nil {
							a = getAcc()
						}
						a.plan = domain.UnderwritePlan{
							Approved: p.Approved, MaxContracts: p.MaxContracts,
							MaxPrice: p.MaxPrice, MinEdge: p.MinEdge, Veto: p.Veto, Reason: p.Reason,
						}
						a.hasPlan = true
					}
				case domain.EvFill:
					// The gateway marks its own fills agent="write"; only
					// exchange/WS fills re-enter here.
					if ev.Agent == "write" {
						continue
					}
					if p, ok := ev.Payload.(domain.FillPayload); ok {
						if m, ok := rt.opts.MarketOf(ev.Ticker); ok {
							rt.OnFillPayload(m, p, ev.CorrelationID, "", ev.TS, 0, yesSide(p))
						}
					}
				case domain.EvSettle:
					if m, ok := rt.opts.MarketOf(ev.Ticker); ok {
						if p, ok := ev.Payload.(domain.SettlePayload); ok {
							outcome, ok := parseOutcome(p.Outcome)
							if !ok {
								continue // void / empty / invalid: skip scoring
							}
							rt.OnSettle(m, outcome, ev.TS)
						}
					}
				}
				// Bounded eviction of stale incomplete accs (FIFO).
				for len(accs) > maxAccs && len(order) > 0 {
					old := order[0]
					order = order[1:]
					if a, ok := accs[old]; ok && !(a.hasVerdict && a.hasPlan) {
						delete(accs, old)
						if len(accs) <= maxAccs {
							break
						}
					}
				}
				// Assemble + dispatch once read+verdict+plan are complete.
				for key, a := range accs {
					if !a.hasVerdict || !a.hasPlan || a.passID == "" {
						continue
					}
					m, ok := rt.opts.MarketOf(a.ticker)
					if !ok {
						delete(accs, key)
						continue
					}
					b, bok := rt.opts.BookOf(m.Ticker)
					sig := domain.Signal{
						Source: "m4.signal", PYesRaw: a.pRaw, PYesCal: a.pCal,
						Confidence: a.conf, VerifierLevel: a.verifLevel, VerifierConf: a.verifConf,
						ExpiresAt:      time.Now().UTC().Add(10 * time.Minute),
						ResearchPassID: a.passID, PassTS: a.ts, ContextFingerprint: a.fp,
					}
					if bok {
						_, _, _ = rt.EvaluateAndDispatch(ctx, m, b, sig, a.plan, a.key)
					}
					delete(accs, key)
				}
			}
		}
	}()
}

// parseOutcome maps SettlePayload.Outcome to a score: "yes" -> 1, "no" -> 0,
// a valid float in [0,1] -> the scalar; "void" / "" / invalid -> not ok
// (M4H1-AUD-03: never score void/empty as 1.0).
func parseOutcome(o string) (float64, bool) {
	switch o {
	case "yes":
		return 1, true
	case "no":
		return 0, true
	case "", "void", "null", "unresolved":
		return 0, false
	}
	if v, err := strconv.ParseFloat(strings.TrimSpace(o), 64); err == nil && v >= 0 && v <= 1 {
		return v, true
	}
	return 0, false
}

func yesSide(p domain.FillPayload) string {
	return "yes" // WS fill stream carries YES-leg fills (V2 side mapping elsewhere)
}

// recordHypothesis is boundary 5 (entry): every research-driven entry fill
// becomes an append-only hypothesis for the §15.8 loop.
func (rt *M4Runtime) recordHypothesis(m domain.Market, sig domain.Signal, price float64, corr string) {
	if rt.mem == nil || sig.ResearchPassID == "" {
		return
	}
	name := ""
	if rt.opts.DomainOf != nil {
		name = rt.opts.DomainOf(m)
	}
	_, _ = rt.mem.RecordHypothesis(domain.Hypothesis{
		Ticker: m.Ticker, Series: m.Series, Domain: name,
		ClaimText:     "entry " + m.Ticker + " @ " + fmtPrice(price),
		PredictedProb: sig.PYesCal, EntryPrice: price, CreatedAt: time.Now().UTC(),
		ResearchPassID: sig.ResearchPassID, ContextFingerprint: sig.ContextFingerprint,
		SourceTier: "engine",
	})
	_ = corr
}

// onSettledRegistration wires boundaries 2+3 on the ledger AFTER the settle
// landed: complete the §8.1 sample, push the calibration map (throttled), and
// run the graduation ladder.
func (rt *M4Runtime) onSettledRegistration(m domain.Market, outcome float64, settleTS time.Time) {
	if rt.edge == nil {
		return
	}
	rt.mu.Lock()
	memo := rt.fills[m.Ticker]
	delete(rt.fills, m.Ticker)
	rt.mu.Unlock()
	if memo == nil {
		return // no entry memo (pre-boot position) — §8.1 forward-only: skip
	}
	side := memo.side
	if side == "" {
		side = "yes"
	}
	rt.edge.Record(calib.Sample{
		Domain: memo.domainName, Series: m.Series, Side: side,
		// M4-AUD-04: bucket by the MODEL prob (the pCal the gate projected) —
		// NEVER the entry price — so the §8.1 slice key matches
		// pipeline.Decide Gate 3's EdgeSliceKey(lane, series, side,
		// edgeBucket(pCal)).
		EdgeBucket: floorBucket(memo.modelProb),
		PlacedAt:   memo.placedAt, SettledAt: settleTS,
		EntryPrice: memo.entry, ModelProb: memo.modelProb,
		Outcome: outcome, Pnl: pnlOf(outcome, memo.entry, memo.capital),
		Capital: memo.capital,
	})
	rt.pushCalibration(m)
	// M4H1-AUD-03: the memo is captured BEFORE delete — graduate on the REAL
	// model prob, never an empty 0.5 fallback bucket.
	rt.graduationCheck(m, side, memo.modelProb)
}

// pushCalibration pushes the current lane counts + edge policies into the
// ledger (boundary 2), throttled: only when the map actually changed.
func (rt *M4Runtime) pushCalibration(m domain.Market) {
	if rt.led == nil {
		return
	}
	policies := rt.edge.EdgePolicies()
	calibN := map[string]int{}
	seen := map[string]bool{}
	for k := range policies {
		p := policies[k]
		if !seen[p.Domain] {
			seen[p.Domain] = true
			calibN[p.Domain] = rt.edge.LaneN(p.Domain)
		}
	}
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if mapsEqual(rt.calibPolicies, policies) {
		return
	}
	rt.calibPolicies = policies
	rt.led.SetLaneCalibration(calibN, policies)
}

// graduationCheck is boundary 3: lane n >= 10 + REAL Brier skill (BrierDelta
// <= 0 on ACTUAL lane metrics with a computed slice — State "ok") advances the
// paper->probation->live ladder. M4H1-AUD-03: `modelProb` is the settle's own
// memo prob (never an empty 0.5 fallback), and "insufficient_sample" never
// counts as skill.
func (rt *M4Runtime) graduationCheck(m domain.Market, side string, modelProb float64) {
	if rt.led == nil || rt.opts.DomainOf == nil {
		return
	}
	domainName := rt.opts.DomainOf(m)
	n := rt.edge.LaneN(domainName)
	if n < 10 {
		return
	}
	v := rt.edge.Verdict(domainName, m.Series, side, floorBucket(modelProb))
	skilled := v.State == "ok" && v.BrierDelta <= 0
	tier := rt.led.LaneTier(domainName)
	_ = rt.led.Graduate(domainName, tier, n, skilled)
}

// QueueMarkets feeds the change-gated §10.5 batcher (boundary 6): markets the
// change gate passed (fingerprint changed / mid moved >= min-move) are queued;
// the batcher flushes every BatchWait with up to BatchMax items, sharing the
// Researcher once per event_ticker via research.Pipeline.BatchRead.
func (rt *M4Runtime) QueueMarkets(items []research.BatchItem) {
	if rt.pl == nil || rt.pl.P == nil {
		return
	}
	for _, it := range items {
		fp := researchFingerprint(it)
		bid, ask := 0.0, it.Book.YesAsk
		if it.Book.YesBid != nil {
			bid = *it.Book.YesBid
		}
		if !rt.gate.Changed(it.Market.Ticker, fp, bid, ask, rt.opts.MinMoveCents) {
			continue // unchanged pass — skip (I7 token economy)
		}
		select {
		case rt.queue <- it:
		default: // queue full: drop (the gate keeps the last state)
		}
	}
}

func (rt *M4Runtime) batcher(ctx context.Context) {
	tk := time.NewTicker(rt.batchWait)
	defer tk.Stop()
	var pending []research.BatchItem
	flush := func() {
		if len(pending) == 0 || rt.pl == nil || rt.pl.P == nil {
			return
		}
		// M4-AUD-04: drain in chunks of batchMax — never slice-and-drop the
		// overflow that already cleared the change gate.
		for len(pending) >= rt.batchMax {
			chunk := pending[:rt.batchMax]
			rt.pl.P.BatchRead(ctx, chunk)
			pending = pending[rt.batchMax:]
		}
		if len(pending) > 0 {
			rt.pl.P.BatchRead(ctx, pending)
		}
		pending = nil
	}
	for {
		select {
		case <-ctx.Done():
			flush()
			return
		case <-rt.done:
			flush()
			return
		case it := <-rt.queue:
			pending = append(pending, it)
			if len(pending) >= rt.batchMax {
				flush()
			}
		case <-tk.C:
			flush() // flush window elapses (§10.5)
		}
	}
}

// researchFingerprint produces a DETERMINISTIC change-gate key for a queued
// market from market/feed/memory state — NEVER the correlation id (M4-AUD-04:
// a random corr would defeat the §10.5 change gate entirely).
func researchFingerprint(it research.BatchItem) string {
	fp := it.Market.Ticker + "|" + it.Market.Series + "|" + it.Market.Category
	fp += "|seq=" + strconv.FormatInt(it.Book.Seq, 10)
	return fp
}

func floorBucket(p float64) float64 {
	if p < 0 {
		p = 0
	}
	if p > 1 {
		p = 1
	}
	return math.Floor(p*10) / 10
}

func pnlOf(outcome, entry, capital float64) float64 {
	if outcome >= 0.5 {
		return capital * (1 - entry) / entry // win: (1-p)/p per $1 at risk
	}
	return -capital
}

func mapsEqual(a, b map[string]domain.EdgeSlicePolicy) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		o, ok := b[k]
		if !ok || v != o {
			return false
		}
	}
	return true
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [8]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}

func fmtPrice(p float64) string {
	return strconv.FormatFloat(p, 'f', 2, 64)
}
