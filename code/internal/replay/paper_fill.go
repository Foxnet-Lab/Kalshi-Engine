package replay

// SIM-A §3 (v2.10): conservative paper-fill simulator (sim-only — NEVER touches
// live risk_state.json).
//
//   - Depth-bounded fills against the recorded top-of-book depth at book_seq:
//     partial fills leave the remainder RESTING until crossed by a later
//     book.update (zero infinite liquidity — depth 0 never fills).
//   - Configurable SlippageCents (default 1) applied adversely on both sides
//     (buys pay ask + slip, sells receive bid - slip, clamped at the order's
//     limit price).
//   - Kalshi taker fee math: ceil(700 * C * P * (1-P)) / 10000 (exact integer
//     ten-thousandths, matching pipeline.feePerContract).
//   - Tracks sim-only realized PnL, fees, max drawdown, peak exposure, and the
//     gate-reject / underwriter-veto histograms fed by the sim driver.

import (
	"math"
	"sort"
	"time"

	"kalshi-v2/internal/domain"
)

// DefaultSimSlippageCents is the conservative default per-contract slippage.
const DefaultSimSlippageCents = 1.0

// SimBook is the top-of-book state the simulator trades against.
type SimBook struct {
	YesBid, YesAsk float64
	NoBid, NoAsk   float64
	Depth          float64 // contracts available at the top of book
	Seq            int64
	At             time.Time
}

// SimPosition is one simulated YES-leg position.
type SimPosition struct {
	Ticker   string
	Count    float64
	EntryAvg float64
	Cost     float64 // Count * EntryAvg (cost basis)
}

// PaperOrder is an unfilled remainder resting at its limit price until a later
// book.update crosses it.
type PaperOrder struct {
	Ticker     string
	Action     string // buy | sell
	LimitPrice float64
	Remaining  float64
	Corr       string
	Seq        int64 // placement book_seq
	PlacedAt   time.Time
}

// SimFill records one simulated execution.
type SimFill struct {
	At       time.Time
	Ticker   string
	Action   string // buy | sell | settle
	Price    float64
	Count    float64
	Fee      float64
	BookSeq  int64
	Corr     string
	Slippage float64 // per-contract slippage actually applied (price points)
	FromRest bool    // filled from a resting order crossed by a later update
}

// PaperBookSim is the sim-only paper execution engine.
type PaperBookSim struct {
	SlippageCents float64

	books     map[string]SimBook
	positions map[string]*SimPosition
	resting   []*PaperOrder
	fills     []SimFill

	realizedPnL  float64
	fees         float64
	peakExposure float64
	maxDrawdown  float64
	equityPeak   float64

	GateRejectsByGate map[uint8]int
	UWVetoesByReason  map[string]int
}

// NewPaperBookSim builds a simulator. slippageCents <= 0 uses the conservative
// default of 1 cent.
func NewPaperBookSim(slippageCents float64) *PaperBookSim {
	if slippageCents <= 0 {
		slippageCents = DefaultSimSlippageCents
	}
	return &PaperBookSim{
		SlippageCents:     slippageCents,
		books:             map[string]SimBook{},
		positions:         map[string]*SimPosition{},
		GateRejectsByGate: map[uint8]int{},
		UWVetoesByReason:  map[string]int{},
	}
}

// simFee is the Kalshi taker fee for a fill of count contracts at price:
// ceil(700 * count * price * (1-price)) / 10000 (integer ten-thousandths).
func simFee(count, price float64) float64 {
	if count <= 0 || price <= 0 || price >= 1 {
		return 0
	}
	return math.Ceil(700*count*price*(1-price)) / 10000
}

func derefF(p *float64) float64 {
	if p == nil {
		return 0
	}
	return *p
}

// SimBookFromUpdate converts a recorded book snapshot into the sim top-of-book.
func SimBookFromUpdate(at time.Time, p domain.BookUpdatePayload) SimBook {
	sb := SimBook{
		YesBid: derefF(p.YesBid), YesAsk: p.YesAsk,
		NoBid: derefF(p.NoBid), NoAsk: p.NoAsk,
		Depth: p.Depth, Seq: p.Seq, At: at,
	}
	if sb.YesAsk <= 0 && sb.NoBid > 0 {
		sb.YesAsk = 1 - sb.NoBid
	}
	if sb.NoAsk <= 0 && sb.YesBid > 0 {
		sb.NoAsk = 1 - sb.YesBid
	}
	return sb
}

// SetBook records the latest top-of-book for ticker and crosses any resting
// orders against it (depth-bounded).
func (s *PaperBookSim) SetBook(at time.Time, ticker string, b SimBook) []SimFill {
	if b.At.IsZero() {
		b.At = at
	}
	s.books[ticker] = b
	return s.crossResting(ticker, b)
}

// SetBookUpdate is the recorded-payload convenience wrapper.
func (s *PaperBookSim) SetBookUpdate(at time.Time, ticker string, p domain.BookUpdatePayload) []SimFill {
	return s.SetBook(at, ticker, SimBookFromUpdate(at, p))
}

func (s *PaperBookSim) slip() float64 { return s.SlippageCents / 100 }

// applyBuyLocked applies a buy fill of c contracts at execPrice.
func (s *PaperBookSim) applyBuy(f SimFill) SimFill {
	f.Fee = simFee(f.Count, f.Price)
	pos := s.positions[f.Ticker]
	if pos == nil {
		pos = &SimPosition{Ticker: f.Ticker}
		s.positions[f.Ticker] = pos
	}
	pos.Cost += f.Count * f.Price
	pos.Count += f.Count
	pos.EntryAvg = pos.Cost / pos.Count
	s.fees += f.Fee
	s.fills = append(s.fills, f)
	s.snapshotLocked()
	return f
}

// applySell reduces pos by c contracts at execPrice and books realized PnL.
func (s *PaperBookSim) applySell(f SimFill, pos *SimPosition) SimFill {
	f.Fee = simFee(f.Count, f.Price)
	s.realizedPnL += (f.Price - pos.EntryAvg) * f.Count
	released := pos.EntryAvg * f.Count
	pos.Count -= f.Count
	pos.Cost -= released
	if pos.Cost < 0 || pos.Count <= 1e-9 {
		pos.Cost = 0
		if pos.Count <= 1e-9 {
			pos.Count = 0
			delete(s.positions, f.Ticker)
		}
	} else {
		pos.EntryAvg = pos.Cost / pos.Count
	}
	s.fees += f.Fee
	s.fills = append(s.fills, f)
	s.snapshotLocked()
	return f
}

// snapshotLocked updates peak exposure / equity peak / max drawdown.
func (s *PaperBookSim) snapshotLocked() {
	exp := 0.0
	for _, p := range s.positions {
		exp += p.Cost
	}
	if exp > s.peakExposure {
		s.peakExposure = exp
	}
	eq := s.realizedPnL - s.fees
	if eq > s.equityPeak {
		s.equityPeak = eq
	}
	if dd := s.equityPeak - eq; dd > s.maxDrawdown {
		s.maxDrawdown = dd
	}
}

// SubmitBuy submits a YES buy for size contracts at limit maxPrice. It fills
// immediately up to the available depth (price = ask + slippage, capped at
// maxPrice) and leaves any remainder resting. Returns the fills produced.
func (s *PaperBookSim) SubmitBuy(at time.Time, ticker string, size, maxPrice float64, corr string, seq int64) []SimFill {
	if size <= 0 {
		return nil
	}
	b, ok := s.books[ticker]
	if !ok {
		return nil // no book: never fabricate liquidity
	}
	if maxPrice <= 0 {
		maxPrice = b.YesAsk
	}
	slip := s.slip()
	var fills []SimFill
	remaining := size
	if b.YesAsk > 0 && b.YesAsk <= maxPrice && b.Depth > 0 {
		filled := math.Min(remaining, b.Depth)
		if filled > 0 {
			exec := b.YesAsk + slip
			if exec > maxPrice {
				exec = maxPrice
			}
			f := s.applyBuy(SimFill{
				At: at, Ticker: ticker, Action: "buy", Price: exec, Count: filled,
				BookSeq: seq, Corr: corr, Slippage: exec - b.YesAsk,
			})
			fills = append(fills, f)
			remaining -= filled
		}
	}
	if remaining > 1e-9 {
		s.resting = append(s.resting, &PaperOrder{
			Ticker: ticker, Action: "buy", LimitPrice: maxPrice, Remaining: remaining,
			Corr: corr, Seq: seq, PlacedAt: at,
		})
	}
	return fills
}

// SubmitSell submits a YES sell for size contracts (capped at the held
// position) at limit minPrice. Marketable against the bid when bid >= minPrice
// (or minPrice <= 0); price = bid - slippage, floored at minPrice. Remainder
// rests until a later book.update crosses it.
func (s *PaperBookSim) SubmitSell(at time.Time, ticker string, size, minPrice float64, corr string, seq int64) []SimFill {
	pos := s.positions[ticker]
	if pos == nil || pos.Count <= 0 {
		return nil
	}
	if size > pos.Count {
		size = pos.Count
	}
	if size <= 0 {
		return nil
	}
	b, ok := s.books[ticker]
	if !ok {
		return nil
	}
	slip := s.slip()
	var fills []SimFill
	remaining := size
	if b.YesBid > 0 && (minPrice <= 0 || b.YesBid >= minPrice) && b.Depth > 0 {
		filled := math.Min(remaining, b.Depth)
		if filled > pos.Count {
			filled = pos.Count
		}
		if filled > 0 {
			exec := b.YesBid - slip
			if minPrice > 0 && exec < minPrice {
				exec = minPrice
			}
			if exec < 0 {
				exec = 0
			}
			if exec > b.YesBid {
				exec = b.YesBid
			}
			f := s.applySell(SimFill{
				At: at, Ticker: ticker, Action: "sell", Price: exec, Count: filled,
				BookSeq: seq, Corr: corr, Slippage: b.YesBid - exec,
			}, pos)
			fills = append(fills, f)
			remaining -= filled
		}
	}
	if remaining > 1e-9 {
		if minPrice <= 0 {
			minPrice = b.YesBid
		}
		if minPrice > 0 {
			s.resting = append(s.resting, &PaperOrder{
				Ticker: ticker, Action: "sell", LimitPrice: minPrice, Remaining: remaining,
				Corr: corr, Seq: seq, PlacedAt: at,
			})
		}
	}
	return fills
}

// crossResting fills resting orders whose limit is crossed by the new book,
// bounded by the book depth (one depth budget per update — no infinite
// liquidity).
func (s *PaperBookSim) crossResting(ticker string, b SimBook) []SimFill {
	if len(s.resting) == 0 || b.Depth <= 0 {
		return nil
	}
	slip := s.slip()
	depthLeft := b.Depth
	var fills []SimFill
	kept := s.resting[:0]
	seen := make([]bool, len(s.resting))
	_ = seen
	for _, o := range s.resting {
		if o.Ticker != ticker {
			kept = append(kept, o)
			continue
		}
		switch o.Action {
		case "buy":
			if b.YesAsk > 0 && b.YesAsk <= o.LimitPrice && depthLeft > 0 {
				filled := math.Min(o.Remaining, depthLeft)
				exec := b.YesAsk + slip
				if exec > o.LimitPrice {
					exec = o.LimitPrice
				}
				if filled > 0 {
					fills = append(fills, s.applyBuy(SimFill{
						At: b.At, Ticker: ticker, Action: "buy", Price: exec, Count: filled,
						BookSeq: b.Seq, Corr: o.Corr, Slippage: exec - b.YesAsk, FromRest: true,
					}))
					depthLeft -= filled
					o.Remaining -= filled
				}
			}
		case "sell":
			pos := s.positions[ticker]
			if pos != nil && pos.Count > 0 && b.YesBid > 0 && b.YesBid >= o.LimitPrice && depthLeft > 0 {
				filled := math.Min(o.Remaining, depthLeft)
				if filled > pos.Count {
					filled = pos.Count
				}
				exec := b.YesBid - slip
				if exec < o.LimitPrice {
					exec = o.LimitPrice
				}
				if exec > b.YesBid {
					exec = b.YesBid
				}
				if exec < 0 {
					exec = 0
				}
				if filled > 0 {
					fills = append(fills, s.applySell(SimFill{
						At: b.At, Ticker: ticker, Action: "sell", Price: exec, Count: filled,
						BookSeq: b.Seq, Corr: o.Corr, Slippage: b.YesBid - exec, FromRest: true,
					}, pos))
					depthLeft -= filled
					o.Remaining -= filled
				}
			}
		}
		if o.Remaining > 1e-9 {
			kept = append(kept, o)
		}
	}
	s.resting = kept
	return fills
}

// Settle settles the ticker's position at outcome (0..1 YES payout) and books
// the realized PnL. Returns the realized PnL contributed.
func (s *PaperBookSim) Settle(at time.Time, ticker string, outcome float64) float64 {
	pos := s.positions[ticker]
	if pos == nil || pos.Count <= 0 {
		return 0
	}
	if outcome < 0 {
		outcome = 0
	}
	if outcome > 1 {
		outcome = 1
	}
	pnl := (outcome - pos.EntryAvg) * pos.Count
	s.realizedPnL += pnl
	s.fills = append(s.fills, SimFill{
		At: at, Ticker: ticker, Action: "settle", Price: outcome, Count: pos.Count,
	})
	delete(s.positions, ticker)
	// settle cancels any resting sells for this ticker.
	kept := s.resting[:0]
	for _, o := range s.resting {
		if o.Ticker == ticker && o.Action == "sell" {
			continue
		}
		kept = append(kept, o)
	}
	s.resting = kept
	s.snapshotLocked()
	return pnl
}

// OnGateReject records a decision that failed a pipeline gate (GateFail != 0).
func (s *PaperBookSim) OnGateReject(gate uint8) { s.GateRejectsByGate[gate]++ }

// OnVeto records an underwriter veto reason (non-"none").
func (s *PaperBookSim) OnVeto(reason string) {
	if reason == "" {
		return
	}
	s.UWVetoesByReason[reason]++
}

// --- accessors -------------------------------------------------------------

// SimPnL returns the realized gross PnL (exits + settles).
func (s *PaperBookSim) SimPnL() float64 { return s.realizedPnL }

// SimFees returns total simulated fees.
func (s *PaperBookSim) SimFees() float64 { return s.fees }

// NetPnL is realized gross PnL minus fees.
func (s *PaperBookSim) NetPnL() float64 { return s.realizedPnL - s.fees }

// MaxDrawdownUSD is the peak-to-trough drawdown of net realized equity.
func (s *PaperBookSim) MaxDrawdownUSD() float64 { return s.maxDrawdown }

// PeakExposureUSD is the highest summed cost basis of open positions.
func (s *PaperBookSim) PeakExposureUSD() float64 { return s.peakExposure }

// FillCount returns the number of simulated fills.
func (s *PaperBookSim) FillCount() int { return len(s.fills) }

// Fills returns a copy of the fill log in chronological order.
func (s *PaperBookSim) Fills() []SimFill {
	out := make([]SimFill, len(s.fills))
	copy(out, s.fills)
	return out
}

// Position returns the current simulated position for ticker (zero when flat).
func (s *PaperBookSim) Position(ticker string) SimPosition {
	if p, ok := s.positions[ticker]; ok {
		return *p
	}
	return SimPosition{Ticker: ticker}
}

// OpenPositions returns the tickers currently held, sorted.
func (s *PaperBookSim) OpenPositions() []string {
	out := make([]string, 0, len(s.positions))
	for tk, p := range s.positions {
		if p.Count > 0 {
			out = append(out, tk)
		}
	}
	sort.Strings(out)
	return out
}

// RestingOrders returns a copy of the resting order book.
func (s *PaperBookSim) RestingOrders() []PaperOrder {
	out := make([]PaperOrder, 0, len(s.resting))
	for _, o := range s.resting {
		out = append(out, *o)
	}
	return out
}
