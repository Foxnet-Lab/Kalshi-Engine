// Package write is the M4 write plane: the ExecutionGateway — the SINGLE
// boundary between the pure decision plane (pipeline.Decide / DecideExit) and
// the exchange. It enforces §18.5.1 three-key live arming (KALSHI_LIVE=true
// AND execution.live: true AND dry_run == false + --allow-real), checks
// KILL_SWITCH before every dispatch (halt entries / cancel non-exit intents /
// risk-reducing exits pass), simulates paper/dry-run fills when not armed, and
// drives lifecycle exits exclusively through pipeline.DecideExit (E1–E5).
//
// M4-HOTFIX-1: V2 semantics (M4-AUD-01/02) — writes go to the
// /portfolio/events/orders family; fill size is the SIGNED direction (±1) of
// the intent, never the decision size (no size^2); immediate partial fills are
// deduplicated against later WS fill events (trade_id / cumulative order
// offset); a signed write whose outcome is unknown is NEVER blind-retried —
// reconciled by client_order_id (§12.5) and converged exactly once.
package write

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/domain"
	"kalshi-v2/internal/exchange"
	"kalshi-v2/internal/pipeline"
	"kalshi-v2/internal/risk"
)

// ErrKillSwitch / ErrRiskLocked / ErrBudget are the pre-dispatch gate blocks —
// intent was evaluated, then explicitly refused at the gate (§18.5.1/§18.7).
var (
	ErrKillSwitch = errors.New("write: KILL_SWITCH present — new entries halted")
	ErrRiskLocked = errors.New("write: risk ledger locked — no new entries")
	ErrBudget     = errors.New("write: hourly placement budget exhausted")
)

// Options carves the gateway. Pipeline carries the exact gate tunables the
// exits (E1–E5) read; Armed/Simulate come from risk.Armed (three-key) — when
// Simulate is true every dispatch becomes a paper fill (I8), never a wire call.
type Options struct {
	Bus           *audit.Bus
	Ledger        *risk.Ledger
	Client        *exchange.Client
	Pipeline      pipeline.Options
	Armed         bool // §18.5.1 three-key result
	Simulate      bool // dry-run interception: paper fills (I8)
	KillDirs      []string
	OrderIDPrefix string // client_order_id prefix (per-run uniqueness)
}

// Result is the single-writer outcome of one dispatch.
type Result struct {
	Simulated     bool // paper fill applied (I8), nothing hit the exchange
	OrderID       string
	ExchangeIndex int64
	Status        string
	FillPrice     float64
	FillCount     float64 // SIGNED: + for entry fills, - for exit fills
	Blocked       bool
	BlockReason   string
}

// Gateway is the write boundary. All mutations flow through ONE instance
// (single-writer) — the app wiring subscribes fills/settles and calls back in.
type Gateway struct {
	bus    *audit.Bus
	ledger *risk.Ledger
	cl     *exchange.Client
	opts   pipeline.Options
	armed  atomic.Bool
	sim    atomic.Bool
	dirs   []string
	prefix string
	serial atomic.Int64 // per-boot client_order_id serial (unique per run)

	fillMu        sync.Mutex
	filledByOrder map[string]float64 // order_id -> immediate fills recorded at apply
	orderInitial  map[string]float64 // order_id -> intended total (fill+remaining)
	wsSeenByOrder map[string]float64 // order_id -> cumulative WS contracts observed (§2 dedup)
	tradeSeen     map[string]bool    // WS trade ids already applied (bounded)
	orderRecency  []string           // FIFO eviction for the per-order maps
	tradeRecency  []string           // FIFO eviction for tradeSeen
}

// NewGateway wires the single write boundary. dirs are the KILL_SWITCH search
// directories (repo root / cwd).
func NewGateway(o Options) *Gateway {
	g := &Gateway{
		bus: o.Bus, ledger: o.Ledger, cl: o.Client, opts: o.Pipeline,
		dirs: o.KillDirs, prefix: o.OrderIDPrefix,
		filledByOrder: map[string]float64{}, orderInitial: map[string]float64{},
		wsSeenByOrder: map[string]float64{}, tradeSeen: map[string]bool{},
	}
	g.armed.Store(o.Armed)
	g.sim.Store(o.Simulate)
	return g
}

// SetArmed re-evaluates live arming at runtime (config reload / boot re-check).
func (g *Gateway) SetArmed(armed, simulate bool) {
	g.armed.Store(armed)
	g.sim.Store(simulate)
}

func (g *Gateway) emit(agent string, et domain.EventType, ticker, corr string, payload any) {
	if g.bus == nil {
		return
	}
	_ = g.bus.Publish(domain.Event{V: 1, Type: et, Agent: agent, Ticker: ticker, CorrelationID: corr, Payload: payload})
}

func (g *Gateway) newOrderID() string {
	return fmt.Sprintf("%s_%d", g.prefix, g.serial.Add(1))
}

// preflight blocks new ENTRY intents on KILL_SWITCH / hard locks. Returns an
// error (with a Result) when the intent must be refused before any wire call.
func (g *Gateway) preflight(ctx context.Context, m domain.Market, corr string) (Result, error) {
	if g.ledger != nil {
		// Poll the sentinel each dispatch; the ledger persists the transition
		// and emits system.kill_switch once (Run's 5s loop also polls).
		_ = g.ledger.CheckKillSwitch(g.dirs...)
		if !g.ledger.KillSwitchAllowed() {
			return Result{Blocked: true, BlockReason: "kill_switch_or_locked"}, ErrKillSwitch
		}
		st := g.ledger.Snapshot()
		if st.RiskLocked {
			return Result{Blocked: true, BlockReason: "risk_locked"}, ErrRiskLocked
		}
		// I4 (M4-AUD-03): the hourly budget is charged EXCLUSIVELY here —
		// fills (paper or live) never increment HourlyOrdersUsed.
		if !g.ledger.CommitPlacement(st.Now) {
			return Result{Blocked: true, BlockReason: "hourly_budget"}, ErrBudget
		}
	}
	return Result{}, nil
}

// paperFill simulates a fill (I8): the ledger is the single writer, the bus
// observes a synthetic fill, and NOTHING touches the exchange. budgetOK=false
// (the placement was already metered by CommitPlacement — M4-AUD-03).
func (g *Gateway) paperFill(m domain.Market, price, size float64, corr, passFP string) Result {
	if g.ledger != nil {
		g.ledger.RecordFill(m, price, size, corr, passFP, time.Now().UTC(), false)
	}
	g.emit("write", domain.EvFill, m.Ticker, corr, domain.FillPayload{
		TradeID: "sim_" + g.newOrderID(), Price: price, Count: size,
	})
	return Result{Simulated: true, FillPrice: price, FillCount: size, Status: "simulated_fill"}
}

// DispatchEntry sends one approved Decide() outcome to the exchange. The
// decision must already have passed Gates 1–10 (the caller ran pipeline.Decide);
// this boundary re-checks ONLY the §18.5.1/§18.7 preflight that pure gates
// cannot (kill switch file, live arming, hourly budget) — never re-derives risk.
func (g *Gateway) DispatchEntry(ctx context.Context, m domain.Market, b domain.Book,
	d domain.Decision, sig domain.Signal, plan domain.UnderwritePlan, corr string) (Result, error) {
	// §12 F2 (M4H1-AUD-02): YES-leg-only entries — a non-BUY action (SELL)
	// would open a NO/ask leg with sign=+1; refuse before any wire call.
	if d.GateFail != 0 || d.Action != "BUY" {
		return Result{Blocked: true, BlockReason: "not_approved"}, nil
	}
	if res, err := g.preflight(ctx, m, corr); err != nil {
		return res, err
	}
	if g.sim.Load() || g.cl == nil {
		// Paper/dry-run interception (I8) — also the no-wire fallback.
		return g.paperFill(m, effEntryPrice(b, d), d.Size, corr, sig.ResearchPassID), nil
	}
	// Live dispatch: exactly-once client_order_id (stable across §12.5 retries).
	oid := g.newOrderID()
	req := exchange.CreateOrderV2Request{
		Ticker: m.Ticker, Side: exchange.SideBid, Count: fmt.Sprintf("%.2f", d.Size),
		Price:                   fmt.Sprintf("%.4f", effEntryPrice(b, d)),
		TimeInForce:             exchange.TIFGoodTillCanceled,
		SelfTradePreventionType: exchange.STPTakerAtCross,
		ClientOrderID:           oid,
		CancelOrderOnPause:      true,
	}
	if d.Action == "SELL" {
		req.Side = exchange.SideAsk
	}
	res, err := g.cl.PlaceOrder(ctx, req)
	if err != nil {
		// §12.5 (M4-AUD-02): NEVER blind-retry a signed write — reconcile the
		// intent by client_order_id and converge what actually landed.
		return g.reconcileAfterAmbiguity(ctx, m, oid, corr, sig.ResearchPassID, +1, effEntryPrice(b, d), err)
	}
	return g.applyOrderResult(m, res, corr, sig.ResearchPassID, +1, effEntryPrice(b, d)), nil
}

// DispatchExit drives a lifecycle exit EXCLUSIVELY through pipeline.DecideExit
// (E1–E5). Risk-reducing exits pass the kill switch (the sentinel halts NEW
// entries; exits are always permitted).
func (g *Gateway) DispatchExit(ctx context.Context, m domain.Market, pos domain.Position,
	b domain.Book, req domain.ExitRequest, corr string) (Result, error) {
	st := domain.RiskState{}
	if g.ledger != nil {
		st = g.ledger.Snapshot()
	}
	ed := pipeline.DecideExit(g.opts, st, m, pos, b, req)
	g.emit("write", domain.EvExitDecision, m.Ticker, corr, domain.ExitDecisionPayload{
		Action: ed.Action, Reason: ed.Reason, BookSeq: ed.BookSeq,
		GateFail: fmt.Sprintf("%d", ed.GateFail),
	})
	// M4H1-AUD-02: block ONLY HOLD (no-action) or non-positive size. Protective
	// E2/E3 LIMIT fallbacks (GateFail 2/3) still PLACE — the floor is a bound,
	// not a refusal.
	if ed.Action == "HOLD" || ed.Size <= 0 {
		return Result{Blocked: true, BlockReason: "exit_gate_" + fmt.Sprintf("%d", ed.GateFail)}, nil
	}
	if g.sim.Load() || g.cl == nil {
		// Paper exit: reduce the ledger by the exit size (risk-reducing).
		// budgetOK=false — exits never meter the I4 placement budget.
		if g.ledger != nil {
			g.ledger.RecordFill(m, ed.Price, -ed.Size, corr, "", time.Now().UTC(), false)
		}
		g.emit("write", domain.EvFill, m.Ticker, corr, domain.FillPayload{
			TradeID: "sim_" + g.newOrderID(), Price: ed.Price, Count: -ed.Size,
		})
		return Result{Simulated: true, FillPrice: ed.Price, FillCount: -ed.Size, Status: "simulated_exit"}, nil
	}
	// Live exit: sell the exit size via the V2 family (side "ask" sells YES).
	// M4H1-AUD-02: a LIMIT exit rests at the decided price (GTC, no
	// reduce_only); a MARKET exit is IOC + reduce_only + taker (reduce_only is
	// only valid with immediate_or_cancel).
	oid := g.newOrderID()
	exitTIF := exchange.TIFImmediateOrCancel
	exitSTP := exchange.STPTakerAtCross
	exitReduce := true
	if ed.Action == "LIMIT" {
		exitTIF = exchange.TIFGoodTillCanceled
		exitSTP = exchange.STPMaker
		exitReduce = false
	}
	reqV2 := exchange.CreateOrderV2Request{
		Ticker: m.Ticker, Side: exchange.SideAsk, Count: fmt.Sprintf("%.2f", ed.Size),
		Price:                   fmt.Sprintf("%.4f", ed.Price),
		TimeInForce:             exitTIF,
		SelfTradePreventionType: exitSTP,
		ReduceOnly:              exitReduce,
		ClientOrderID:           oid,
		CancelOrderOnPause:      true,
	}
	res, err := g.cl.PlaceOrder(ctx, reqV2)
	if err != nil {
		return g.reconcileAfterAmbiguity(ctx, m, oid, corr, "", -1, ed.Price, err)
	}
	return g.applyOrderResult(m, res, corr, "", -1, ed.Price), nil
}

// reconcileAfterAmbiguity implements §12.5 (M4-AUD-02): after a signed write
// returned an error, resolve the intent via GET (by client_order_id through
// the list endpoint) and — if the order LANDED — converge the ledger + audit
// events exactly like a normal response (recording any filled quantity once).
func (g *Gateway) reconcileAfterAmbiguity(ctx context.Context, m domain.Market,
	clientOrderID, corr, passFP string, sign float64, price float64, dispatchErr error) (Result, error) {
	if g.cl == nil {
		return Result{Blocked: true, BlockReason: "dispatch_ambiguous"}, dispatchErr
	}
	res, err := g.cl.ReconcileByClientOrderID(ctx, m.Ticker, clientOrderID)
	if err != nil {
		return Result{Blocked: true, BlockReason: "unreconciled"}, dispatchErr
	}
	landed := res.Filled() || res.Resting() || res.Executed() || res.Status == "executed"
	if !landed {
		return Result{Blocked: true, BlockReason: "reconciled_not_found"}, dispatchErr
	}
	// Converge identically to a non-ambiguous response (fills once, deduped).
	r := g.applyOrderResult(m, res, corr, passFP, sign, price)
	r.BlockReason = "reconciled_after_ambiguity"
	return r, nil
}

// effEntryPrice is the marketable entry price (decision max price, else ask).
func effEntryPrice(b domain.Book, d domain.Decision) float64 {
	if d.MaxPrice > 0 {
		return d.MaxPrice
	}
	if b.YesAsk > 0 {
		return b.YesAsk
	}
	return 0.55
}

// applyOrderResult records the exchange's order outcome: resting → order.placed
// (+ fill count); filled → fill recorded to the ledger. sign is +1.0 for an
// ENTRY and -1.0 for an EXIT (M4-AUD-03: NEVER the decision size — that would
// square the fill). Immediate partial fills are deduplicated against later WS
// fill events via cumulative per-order offsets and trade ids.
func (g *Gateway) applyOrderResult(m domain.Market, res exchange.OrderResult, corr, passFP string, sign float64, price float64) Result {
	g.trackOrder(res)
	status := "resting"
	switch {
	case res.Executed():
		status = "executed"
	case res.Filled():
		status = "partial"
	}
	// M4H1-AUD-01: reconciled orders report VWAP from taker/maker fill cost —
	// never 0 (fall back to the decision price).
	evPrice := res.FillVWAP()
	if evPrice <= 0 {
		evPrice = price
	}
	g.emit("write", domain.EvOrderPlaced, m.Ticker, corr, domain.OrderEventPayload{
		OrderID: res.OrderID, Side: exchangeOutcomeSide(res), Status: status,
		Price: evPrice, Count: res.FillCount,
		ExchangeIndex: res.ExchangeIndex,
	})
	if res.Filled() {
		g.recordFillOnce(m, res, sign, corr, passFP, evPrice)
	}
	return Result{OrderID: res.OrderID, ExchangeIndex: res.ExchangeIndex,
		Status: status, FillPrice: evPrice, FillCount: sign * res.FillCount}
}

// maxTrackedOrders bounds the dedup tables so multi-day runs cannot leak
// memory (M4H1-AUD-02: bounded FIFO eviction below).
const maxTrackedOrders = 4096

// trackOrder remembers the order's intended total so WS fill dedup has a cap.
func (g *Gateway) trackOrder(res exchange.OrderResult) {
	if res.OrderID == "" {
		return
	}
	g.fillMu.Lock()
	defer g.fillMu.Unlock()
	if _, ok := g.orderInitial[res.OrderID]; !ok {
		if res.InitialCount > 0 {
			g.orderInitial[res.OrderID] = res.InitialCount
		} else {
			g.orderInitial[res.OrderID] = res.FillCount + res.RemainingCount
		}
		g.orderRecency = append(g.orderRecency, res.OrderID)
		g.evictOrdersLocked()
	}
}

// evictOrdersLocked drops the oldest tracked orders+trades past the cap (FIFO).
func (g *Gateway) evictOrdersLocked() {
	for len(g.orderInitial) > maxTrackedOrders && len(g.orderRecency) > 0 {
		old := g.orderRecency[0]
		g.orderRecency = g.orderRecency[1:]
		delete(g.filledByOrder, old)
		delete(g.orderInitial, old)
		delete(g.wsSeenByOrder, old)
	}
	for len(g.tradeSeen) > maxTrackedOrders && len(g.tradeRecency) > 0 {
		old := g.tradeRecency[0]
		g.tradeRecency = g.tradeRecency[1:]
		delete(g.tradeSeen, old)
	}
}

// recordFillOnce applies the fill to the ledger exactly once per order —
// including the partial-fill case where a later WS fill event re-reports part
// of the same size (cumulative offset dedup).
func (g *Gateway) recordFillOnce(m domain.Market, res exchange.OrderResult, sign float64, corr, passFP string, fillPrice float64) {
	if res.OrderID == "" {
		return
	}
	g.fillMu.Lock()
	cum := g.filledByOrder[res.OrderID]
	delta := res.FillCount - cum
	if delta > 0 {
		g.filledByOrder[res.OrderID] = res.FillCount
	}
	g.fillMu.Unlock()
	if delta <= 0 {
		return // already recorded (WS replay)
	}
	g.ledgerFill(m, sign*delta, fillPrice, corr, passFP, "wt_"+res.OrderID, res.ExchangeIndex)
}

// ledgerFill is the single-writer fill application (budgetOK=false — I4
// placement metering lives in CommitPlacement).
func (g *Gateway) ledgerFill(m domain.Market, size, price float64, corr, passFP, tradeID string, exchangeIndex int64) {
	if g.ledger != nil {
		g.ledger.RecordFill(m, price, size, corr, passFP, time.Now().UTC(), false)
	}
	g.emit("write", domain.EvFill, m.Ticker, corr, domain.FillPayload{
		TradeID: tradeID, OrderID: orderIDOf(tradeID), Price: price, Count: size,
		ExchangeIndex: exchangeIndex,
	})
}

func orderIDOf(tradeID string) string {
	if strings.HasPrefix(tradeID, "wt_") {
		return strings.TrimPrefix(tradeID, "wt_")
	}
	return ""
}

// OnFill is the single-writer fill intake from the WS/fill stream (boundary 4).
// M4H1-AUD-02 partial-fill dedup: trade ids dedup exactly; per order, the
// covered amount is capped at the intended total —
//
//	coveredBefore = min(max(wsPrev, immediate), initial)
//	coveredAfter  = min(max(wsPrev+size, immediate), initial)
//
// and only the delta (when > 0) is forwarded to the ledger, so the immediate
// partial fill + later WS rest-fills + replays sum to EXACTLY the intended
// size.
func (g *Gateway) OnFill(m domain.Market, price, size float64, corr, passFP string, tradeID, orderID string) {
	if size == 0 {
		return
	}
	if tradeID != "" {
		g.fillMu.Lock()
		if g.tradeSeen[tradeID] {
			g.fillMu.Unlock()
			return // exact replay of a known trade
		}
		g.tradeSeen[tradeID] = true
		g.tradeRecency = append(g.tradeRecency, tradeID)
		g.evictOrdersLocked()
		g.fillMu.Unlock()
	}
	if orderID != "" {
		g.fillMu.Lock()
		initial := g.orderInitial[orderID]
		immediate := g.filledByOrder[orderID]
		wsPrev := g.wsSeenByOrder[orderID]
		absSize := math.Abs(size)
		coveredBefore := minOf(maxOf(wsPrev, immediate), initial)
		coveredAfter := minOf(maxOf(wsPrev+absSize, immediate), initial)
		g.wsSeenByOrder[orderID] = wsPrev + absSize
		delta := coveredAfter - coveredBefore
		g.fillMu.Unlock()
		if delta > 0 {
			// M4H2-AUD-02: forward the delta with the ORIGINAL sign so resting
			// LIMIT EXIT fills (size < 0) reduce the position correctly.
			g.ledgerFill(m, math.Copysign(delta, size), price, corr, passFP, tradeID, 0)
		}
		return
	}
	g.ledgerFill(m, size, price, corr, passFP, tradeID, 0)
}

func maxOf(a, b float64) float64 {
	if a > b {
		return a
	}
	return b
}

func minOf(a, b float64) float64 {
	if a < b {
		return a
	}
	return b
}

// OnSettle is the single-writer settle intake: the ledger dedups via
// seen_settlements (I7) — a replayed settle is a no-op. M4-AUD-03: the ledger
// now closes YES/NO/scalar settlements with signed realized loss.
func (g *Gateway) OnSettle(m domain.Market, outcome float64, settleTS time.Time) bool {
	if g.ledger == nil {
		return false
	}
	tr := domain.TickerRisk{}
	st := g.ledger.Snapshot()
	tr = st.PerTicker[m.Ticker]
	return g.ledger.RecordSettle(m.Ticker, m.Series, outcome, settleTS, tr.EntryAvg, tr.Held)
}

// CheckKillSwitchNow scans the sentinel immediately (dispatch + operator use).
func (g *Gateway) CheckKillSwitchNow() bool {
	if g.ledger == nil {
		return risk.IsKillSwitchPresent(g.dirs...)
	}
	return g.ledger.CheckKillSwitch(g.dirs...)
}

// exchangeOutcomeSide maps the V2 write side (bid/ask) to the outcome side for
// event payloads ("yes" for bid buys, "no" for ask sells of YES).
func exchangeOutcomeSide(res exchange.OrderResult) string {
	if res.OutcomeSide != "" {
		return res.OutcomeSide
	}
	if res.BookSide == "ask" || res.Side == "ask" {
		return "no"
	}
	return "yes"
}
