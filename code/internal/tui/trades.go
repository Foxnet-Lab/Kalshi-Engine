package tui

// TRADES tab (M5/M6): positions, resting orders, recent decisions, fills,
// exits (DecideExit reason + BookSeq), and settlements from the busy event bus.
// Pure bounded reducer + renderer: OnEvent never blocks producers.

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"kalshi-v2/internal/domain"
)

const tradeHistoryCap = 40

// TradePosition is the TRADES tab view of one open position.
type TradePosition struct {
	Ticker        string    `json:"ticker"`
	Side          string    `json:"side,omitempty"`
	Held          float64   `json:"held"`
	EntryAvg      float64   `json:"entry_avg"`
	Exposure      float64   `json:"exposure"`
	LastFillPrice float64   `json:"last_fill_price,omitempty"`
	LastFillAt    time.Time `json:"last_fill_at,omitempty"`
}

// RestingOrder is one open/resting order row.
type RestingOrder struct {
	OrderID       string    `json:"order_id"`
	Ticker        string    `json:"ticker"`
	Side          string    `json:"side,omitempty"`
	Status        string    `json:"status"`
	Price         float64   `json:"price"`
	Count         float64   `json:"count"`
	ExchangeError string    `json:"exchange_error,omitempty"`
	At            time.Time `json:"at,omitempty"`
}

// TradeFill is one fill row (newest first in the view).
type TradeFill struct {
	At      time.Time `json:"at"`
	Ticker  string    `json:"ticker"`
	TradeID string    `json:"trade_id,omitempty"`
	OrderID string    `json:"order_id,omitempty"`
	Side    string    `json:"side,omitempty"`
	Price   float64   `json:"price"`
	Count   float64   `json:"count"`
}

// TradeDecision is one pipeline.decision row.
type TradeDecision struct {
	At            time.Time `json:"at"`
	Ticker        string    `json:"ticker"`
	CorrelationID string    `json:"correlation_id,omitempty"`
	Action        string    `json:"action"`
	Side          string    `json:"side,omitempty"`
	Size          float64   `json:"size,omitempty"`
	MaxPrice      float64   `json:"max_price,omitempty"`
	EdgeNet       float64   `json:"edge_net,omitempty"`
	GateFail      uint8     `json:"gate_fail,omitempty"`
	Reason        string    `json:"reason,omitempty"`
	BookSeq       int64     `json:"book_seq"`
}

// TradeExit is one DecideExit row (reason + BookSeq).
type TradeExit struct {
	At            time.Time `json:"at"`
	Ticker        string    `json:"ticker"`
	CorrelationID string    `json:"correlation_id,omitempty"`
	Action        string    `json:"action"`
	Reason        string    `json:"reason"`
	GateFail      string    `json:"gate_fail,omitempty"`
	BookSeq       int64     `json:"book_seq"`
}

// TradeSettlement is one settle event row.
type TradeSettlement struct {
	At      time.Time `json:"at"`
	Ticker  string    `json:"ticker"`
	Outcome string    `json:"outcome"`
	Revenue float64   `json:"revenue"`
	Fees    float64   `json:"fees"`
	Pnl     float64   `json:"pnl"`
}

// TradesView is the bounded TRADES tab reducer/renderer.
type TradesView struct {
	mu        sync.Mutex
	positions map[string]*TradePosition
	resting   map[string]RestingOrder
	fills     []TradeFill
	decisions []TradeDecision
	exits     []TradeExit
	settles   []TradeSettlement
}

// NewTradesView builds an empty TRADES view.
func NewTradesView() *TradesView {
	return &TradesView{
		positions: map[string]*TradePosition{},
		resting:   map[string]RestingOrder{},
	}
}

// OnEvent absorbs trade/fill/exit/settle bus events; unknown events are
// ignored. Bounded history is newest-first.
func (v *TradesView) OnEvent(ev domain.Event) {
	if v == nil {
		return
	}
	switch ev.Type {
	case domain.EvOrderPlaced, domain.EvOrderCancelled:
		p, ok := ev.Payload.(domain.OrderEventPayload)
		if !ok {
			return
		}
		v.mu.Lock()
		defer v.mu.Unlock()
		if ev.Type == domain.EvOrderCancelled || isTerminalOrderStatus(p.Status) {
			delete(v.resting, p.OrderID)
			return
		}
		ticker := ev.Ticker
		if ticker == "" {
			ticker = p.OrderID
		}
		v.resting[p.OrderID] = RestingOrder{
			OrderID: p.OrderID, Ticker: ticker, Side: p.Side, Status: p.Status,
			Price: p.Price, Count: p.Count, ExchangeError: p.ExchangeError, At: ev.TS,
		}
	case domain.EvFill:
		p, ok := ev.Payload.(domain.FillPayload)
		if !ok {
			return
		}
		v.mu.Lock()
		defer v.mu.Unlock()
		side := ""
		if o, ok := v.resting[p.OrderID]; ok {
			side = o.Side
			if p.Count >= o.Count {
				delete(v.resting, p.OrderID)
			} else {
				o.Count -= p.Count
				v.resting[p.OrderID] = o
			}
		}
		pos := v.positions[ev.Ticker]
		if pos == nil {
			pos = &TradePosition{Ticker: ev.Ticker, Side: side}
			v.positions[ev.Ticker] = pos
		}
		if side != "" {
			pos.Side = side
		}
		pos.Held += p.Count
		pos.Exposure += p.Price * p.Count
		if pos.Held > 0 {
			pos.EntryAvg = pos.Exposure / pos.Held
		}
		pos.LastFillPrice = p.Price
		pos.LastFillAt = ev.TS
		v.fills = prependCap(v.fills, TradeFill{
			At: ev.TS, Ticker: ev.Ticker, TradeID: p.TradeID, OrderID: p.OrderID,
			Side: side, Price: p.Price, Count: p.Count,
		}, tradeHistoryCap)
	case domain.EvPositionOpened:
		p, ok := ev.Payload.(domain.Position)
		if !ok {
			return
		}
		v.mu.Lock()
		defer v.mu.Unlock()
		tk := p.Ticker
		if tk == "" {
			tk = ev.Ticker
		}
		v.positions[tk] = &TradePosition{
			Ticker: tk, Side: p.Side, Held: p.Count, EntryAvg: p.EntryAvg,
			Exposure: p.EntryAvg * p.Count, LastFillPrice: p.LastFillPrice, LastFillAt: p.LastFillAt,
		}
	case domain.EvPositionClosed:
		v.mu.Lock()
		defer v.mu.Unlock()
		if p, ok := ev.Payload.(domain.Position); ok {
			delete(v.positions, p.Ticker)
		} else if ev.Ticker != "" {
			delete(v.positions, ev.Ticker)
		}
	case domain.EvDecision:
		p, ok := ev.Payload.(domain.DecisionPayload)
		if !ok {
			return
		}
		v.mu.Lock()
		defer v.mu.Unlock()
		v.decisions = prependCap(v.decisions, TradeDecision{
			At: ev.TS, Ticker: ev.Ticker, CorrelationID: ev.CorrelationID,
			Action: p.Action, Side: p.Side, Size: p.Size, MaxPrice: p.MaxPrice,
			EdgeNet: p.EdgeNet, GateFail: p.GateFail, Reason: p.Reason, BookSeq: p.BookSeq,
		}, tradeHistoryCap)
	case domain.EvExitDecision:
		p, ok := ev.Payload.(domain.ExitDecisionPayload)
		if !ok {
			return
		}
		v.mu.Lock()
		defer v.mu.Unlock()
		v.exits = prependCap(v.exits, TradeExit{
			At: ev.TS, Ticker: ev.Ticker, CorrelationID: ev.CorrelationID,
			Action: p.Action, Reason: p.Reason, GateFail: p.GateFail, BookSeq: p.BookSeq,
		}, tradeHistoryCap)
	case domain.EvSettle:
		p, ok := ev.Payload.(domain.SettlePayload)
		if !ok {
			return
		}
		v.mu.Lock()
		defer v.mu.Unlock()
		delete(v.positions, ev.Ticker)
		v.settles = prependCap(v.settles, TradeSettlement{
			At: ev.TS, Ticker: ev.Ticker, Outcome: p.Outcome,
			Revenue: p.Revenue, Fees: p.Fees, Pnl: p.Pnl,
		}, tradeHistoryCap)
	}
}

func isTerminalOrderStatus(s string) bool {
	switch strings.ToLower(s) {
	case "executed", "filled", "canceled", "cancelled", "rejected", "expired":
		return true
	}
	return false
}

func prependCap[T any](ring []T, item T, capN int) []T {
	ring = append([]T{item}, ring...)
	if len(ring) > capN {
		ring = ring[:capN]
	}
	return ring
}

// Positions returns a deterministic ticker-sorted snapshot of open positions.
func (v *TradesView) Positions() []TradePosition {
	v.mu.Lock()
	defer v.mu.Unlock()
	out := make([]TradePosition, 0, len(v.positions))
	for _, p := range v.positions {
		out = append(out, *p)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Ticker < out[j].Ticker })
	return out
}

// RestingOrders returns a deterministic order-id-sorted snapshot.
func (v *TradesView) RestingOrders() []RestingOrder {
	v.mu.Lock()
	defer v.mu.Unlock()
	out := make([]RestingOrder, 0, len(v.resting))
	for _, o := range v.resting {
		out = append(out, o)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].OrderID < out[j].OrderID })
	return out
}

// Fills returns a copy of the newest-first fill history.
func (v *TradesView) Fills() []TradeFill {
	v.mu.Lock()
	defer v.mu.Unlock()
	return append([]TradeFill(nil), v.fills...)
}

// Decisions returns a copy of the newest-first decision history.
func (v *TradesView) Decisions() []TradeDecision {
	v.mu.Lock()
	defer v.mu.Unlock()
	return append([]TradeDecision(nil), v.decisions...)
}

// Exits returns a copy of the newest-first exit decision history.
func (v *TradesView) Exits() []TradeExit {
	v.mu.Lock()
	defer v.mu.Unlock()
	return append([]TradeExit(nil), v.exits...)
}

// Render returns the TRADES tab block (fixed-width, pure).
func (v *TradesView) Render() string {
	v.mu.Lock()
	defer v.mu.Unlock()
	var b strings.Builder
	b.WriteString("┌─ TRADES ────────────────────────────────────────────\n")
	posKeys := make([]string, 0, len(v.positions))
	for k := range v.positions {
		posKeys = append(posKeys, k)
	}
	sort.Strings(posKeys)
	if len(posKeys) == 0 {
		b.WriteString("│ positions: (none)\n")
	} else {
		b.WriteString("│ positions:\n")
		for _, k := range posKeys {
			p := v.positions[k]
			fmt.Fprintf(&b, "│   %s side=%s held=%.0f entry_avg=%.4f exposure=$%.2f\n",
				p.Ticker, orDash(p.Side), p.Held, p.EntryAvg, p.Exposure)
		}
	}
	orderKeys := make([]string, 0, len(v.resting))
	for k := range v.resting {
		orderKeys = append(orderKeys, k)
	}
	sort.Strings(orderKeys)
	if len(orderKeys) == 0 {
		b.WriteString("│ resting orders: (none)\n")
	} else {
		b.WriteString("│ resting orders:\n")
		for _, k := range orderKeys {
			o := v.resting[k]
			line := fmt.Sprintf("│   %s %s %s %.0f @ %.4f (%s)",
				o.OrderID, o.Ticker, orDash(o.Side), o.Count, o.Price, orDash(o.Status))
			if o.ExchangeError != "" {
				line += " err=" + o.ExchangeError
			}
			b.WriteString(line + "\n")
		}
	}
	if len(v.decisions) == 0 {
		b.WriteString("│ decisions: (none)\n")
	} else {
		b.WriteString("│ decisions:\n")
		for _, d := range v.decisions {
			fmt.Fprintf(&b, "│   %s %s %s size=%.0f @ %.4f gate=%d reason=%s book_seq=%d\n",
				d.At.Format("15:04:05"), d.Ticker, d.Action, d.Size, d.MaxPrice,
				d.GateFail, orDash(d.Reason), d.BookSeq)
		}
	}
	if len(v.fills) == 0 {
		b.WriteString("│ fills: (none)\n")
	} else {
		b.WriteString("│ fills:\n")
		for _, f := range v.fills {
			fmt.Fprintf(&b, "│   %s %s %s %.0f @ %.4f trade=%s order=%s\n",
				f.At.Format("15:04:05"), f.Ticker, orDash(f.Side), f.Count, f.Price,
				orDash(f.TradeID), orDash(f.OrderID))
		}
	}
	if len(v.exits) == 0 {
		b.WriteString("│ exits: (none)\n")
	} else {
		b.WriteString("│ exits:\n")
		for _, x := range v.exits {
			fmt.Fprintf(&b, "│   %s %s action=%s reason=%s book_seq=%d gate=%s\n",
				x.At.Format("15:04:05"), x.Ticker, x.Action, x.Reason, x.BookSeq, orDash(x.GateFail))
		}
	}
	if len(v.settles) == 0 {
		b.WriteString("│ settles: (none)\n")
	} else {
		b.WriteString("│ settles:\n")
		for _, s := range v.settles {
			fmt.Fprintf(&b, "│   %s %s outcome=%s pnl=%.2f fees=%.4f\n",
				s.At.Format("15:04:05"), s.Ticker, s.Outcome, s.Pnl, s.Fees)
		}
	}
	b.WriteString("└─────────────────────────────────────────────────────")
	return b.String()
}
