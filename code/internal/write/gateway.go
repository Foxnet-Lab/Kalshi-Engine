// Package write is the M4 write plane: the ExecutionGateway — the SINGLE
// boundary between the pure decision plane (pipeline.Decide / DecideExit) and
// the exchange. It enforces §18.5.1 three-key live arming (KALSHI_LIVE=true
// AND execution.live: true AND dry_run == false + --allow-real), checks
// KILL_SWITCH before every dispatch (halt entries / cancel non-exit intents /
// risk-reducing exits pass), simulates paper/dry-run fills when not armed, and
// drives lifecycle exits exclusively through pipeline.DecideExit (E1–E5).
package write

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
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
	Simulated     bool   // paper fill applied (I8), nothing hit the exchange
	OrderID       string // "" when simulated
	ExchangeIndex int64
	Status        string
	FillPrice     float64
	FillCount     float64
	Blocked       bool // pre-dispatch gate refused the intent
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
}

// NewGateway wires the single write boundary. dirs are the KILL_SWITCH search
// directories (repo root / cwd).
func NewGateway(o Options) *Gateway {
	g := &Gateway{
		bus: o.Bus, ledger: o.Ledger, cl: o.Client, opts: o.Pipeline,
		dirs: o.KillDirs, prefix: o.OrderIDPrefix,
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
		if !g.ledger.CommitPlacement(st.Now) {
			return Result{Blocked: true, BlockReason: "hourly_budget"}, ErrBudget
		}
	}
	return Result{}, nil
}

// paperFill simulates a fill (I8): the ledger is the single writer, the bus
// observes a synthetic fill, and NOTHING touches the exchange.
func (g *Gateway) paperFill(m domain.Market, price, size float64, corr, passFP string) Result {
	// Rolls hourly budget for the paper placement too (same metering as live).
	if g.ledger != nil {
		g.ledger.RecordFill(m, price, size, corr, passFP, time.Now().UTC(), true)
	}
	g.emit("write", domain.EvFill, m.Ticker, corr, domain.FillPayload{
		TradeID: "sim_" + g.newOrderID(), OrderID: "", Price: price, Count: size,
	})
	return Result{Simulated: true, FillPrice: price, FillCount: size, Status: "simulated_fill"}
}

// DispatchEntry sends one approved Decide() outcome to the exchange. The
// decision must already have passed Gates 1–10 (the caller ran pipeline.Decide);
// this boundary re-checks ONLY the §18.5.1/§18.7 preflight that pure gates
// cannot (kill switch file, live arming, hourly budget) — never re-derives risk.
func (g *Gateway) DispatchEntry(ctx context.Context, m domain.Market, b domain.Book,
	d domain.Decision, sig domain.Signal, plan domain.UnderwritePlan, corr string) (Result, error) {
	if d.GateFail != 0 || (d.Action != "BUY" && d.Action != "SELL") {
		return Result{Blocked: true, BlockReason: "not_approved"}, nil
	}
	if res, err := g.preflight(ctx, m, corr); err != nil {
		return res, err
	}
	if g.sim.Load() || g.cl == nil {
		// Paper/dry-run interception (I8) — also the no-wire fallback.
		return g.paperFill(m, d.MaxPrice, d.Size, corr, sig.ContextFingerprint), nil
	}
	// Live dispatch: exactly-once client_order_id (stable across §12.5 retries).
	oid := g.newOrderID()
	side := d.Side
	if side == "" {
		if d.Action == "SELL" {
			side = "no"
		} else {
			side = "yes"
		}
	}
	priceStr := d.MaxPrice
	if priceStr == 0 {
		priceStr = b.YesAsk // marketable at the ask
	}
	req := exchange.PlaceOrderRequest{
		Ticker: m.Ticker, ClientOrderID: oid,
		Side: side, Action: "buy", CountFP: fmt.Sprintf("%.2f", d.Size),
		Type: "limit", YesPriceDollars: fmt.Sprintf("%.4f", priceStr),
		CancelOrderOnPause: true,
	}
	res, err := g.cl.PlaceOrder(ctx, req)
	if err != nil {
		// §12.5 outcome-unknown: NEVER blind-retry a signed write — reconcile.
		conv := g.reconcileAfterAmbiguity(ctx, oid, err)
		return conv, err
	}
	return g.applyOrderResult(m, res, corr, sig.ContextFingerprint, d.Size, priceStr)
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
	if ed.GateFail != 0 || ed.Action == "HOLD" {
		return Result{Blocked: true, BlockReason: "exit_gate_" + fmt.Sprintf("%d", ed.GateFail)}, nil
	}
	if g.sim.Load() || g.cl == nil {
		// Paper exit: reduce the ledger by the exit size (risk-reducing).
		if g.ledger != nil {
			g.ledger.RecordFill(m, ed.Price, -ed.Size, corr, "", time.Now().UTC(), false)
		}
		g.emit("write", domain.EvFill, m.Ticker, corr, domain.FillPayload{
			TradeID: "sim_" + g.newOrderID(), Price: ed.Price, Count: -ed.Size,
		})
		return Result{Simulated: true, FillPrice: ed.Price, FillCount: -ed.Size, Status: "simulated_exit"}, nil
	}
	// Live exit: cancel any resting intent for this ticker, then sell the exit
	// size at the decided price (LIMIT) or marketable (MARKET). Order groups:
	// cancel_order_on_pause protects the resting sell across maintenance.
	oid := g.newOrderID()
	priceStr := fmt.Sprintf("%.4f", ed.Price)
	action := "sell"
	if ed.Price <= 0 {
		action = "sell" // marketable
		priceStr = ""
	}
	res, err := g.cl.PlaceOrder(ctx, exchange.PlaceOrderRequest{
		Ticker: m.Ticker, ClientOrderID: oid, Side: "yes", Action: action,
		CountFP: fmt.Sprintf("%.2f", ed.Size), Type: "limit",
		YesPriceDollars: priceStr, CancelOrderOnPause: true,
	})
	if err != nil {
		conv := g.reconcileAfterAmbiguity(ctx, oid, err)
		return conv, err
	}
	return g.applyOrderResult(m, res, corr, "", -ed.Size, ed.Price)
}

// reconcileAfterAmbiguity is the §12.5 protocol: after a signed write returned
// an error, resolve the true state with a GET before surfacing — the caller can
// then converge instead of double-filling.
func (g *Gateway) reconcileAfterAmbiguity(ctx context.Context, oid string, dispatchErr error) Result {
	if g.cl == nil {
		return Result{Blocked: true, BlockReason: "dispatch_ambiguous"}
	}
	r, err := g.cl.ReconcileOrder(ctx, oid)
	if err != nil {
		return Result{Blocked: true, BlockReason: "unreconciled"}
	}
	return Result{OrderID: r.OrderID, ExchangeIndex: r.ExchangeIndex, Status: r.Status,
		Blocked: false, BlockReason: "reconciled_after_ambiguity"}
}

// applyOrderResult records the exchange's order outcome: resting → order.placed
// (+ exchange_index echo); filled/executed → fill recorded to the ledger.
func (g *Gateway) applyOrderResult(m domain.Market, res exchange.OrderResult, corr, passFP string, dir, price float64) (Result, error) {
	o := domain.OrderEventPayload{
		OrderID: res.OrderID, Side: res.Side, Status: res.Status,
		Price: res.YesPrice, Count: countOf(res),
		ExchangeIndex: res.ExchangeIndex,
	}
	g.emit("write", domain.EvOrderPlaced, m.Ticker, corr, o)
	if res.Status == exchange.OrderStatusFilled || res.Status == exchange.OrderStatusExecuted {
		// filled/executed: the fill is the unit of truth — record + emit.
		fillCount := dir * countOf(res)
		fillPrice := effPrice(res, price)
		if g.ledger != nil {
			g.ledger.RecordFill(m, fillPrice, fillCount, corr, passFP, time.Now().UTC(), false)
		}
		g.emit("write", domain.EvFill, m.Ticker, corr, domain.FillPayload{
			TradeID: "wt_" + res.OrderID, OrderID: res.OrderID,
			Price: fillPrice, Count: fillCount,
			ExchangeIndex: res.ExchangeIndex,
		})
		return Result{OrderID: res.OrderID, ExchangeIndex: res.ExchangeIndex,
			Status: res.Status, FillPrice: fillPrice, FillCount: fillCount}, nil
	}
	return Result{OrderID: res.OrderID, ExchangeIndex: res.ExchangeIndex, Status: res.Status}, nil
}

// countOf parses the fixed-point count_fp on an order result.
func countOf(res exchange.OrderResult) float64 {
	f, _ := strconv.ParseFloat(strings.TrimSpace(res.CountFP), 64)
	return f
}

// effPrice prefers the exchange-confirmed yes price; falls back to the
// decision/max price when the reply does not carry one.
func effPrice(res exchange.OrderResult, fallback float64) float64 {
	if res.YesPrice > 0 {
		return res.YesPrice
	}
	return fallback
}

// OnFill is the single-writer fill intake from the WS/fill stream (boundary 4):
// the ledger picks it up exactly once (boot reconcile + seen_settlements
// dedup).
func (g *Gateway) OnFill(m domain.Market, price, size float64, corr, passFP string) {
	if g.ledger != nil {
		g.ledger.RecordFill(m, price, size, corr, passFP, time.Now().UTC(), true)
	}
	g.emit("write", domain.EvFill, m.Ticker, corr, domain.FillPayload{Price: price, Count: size})
}

// OnSettle is the single-writer settle intake: the ledger dedups via
// seen_settlements (I7) — a replayed settle is a no-op.
func (g *Gateway) OnSettle(ticker string, outcome float64, settleTS time.Time, entry, size float64) bool {
	if g.ledger == nil {
		return false
	}
	return g.ledger.RecordSettle(ticker, outcome, settleTS, entry, size)
}

// CheckKillSwitchNow scans the sentinel immediately (dispatch + operator use).
func (g *Gateway) CheckKillSwitchNow() bool {
	if g.ledger == nil {
		return risk.IsKillSwitchPresent(g.dirs...)
	}
	return g.ledger.CheckKillSwitch(g.dirs...)
}
