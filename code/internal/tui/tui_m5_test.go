package tui

import (
	"strings"
	"testing"
	"time"

	"kalshi-v2/internal/calib"
	"kalshi-v2/internal/domain"
)

func tradeEv(et domain.EventType, ticker, corr string, payload any) domain.Event {
	return domain.Event{V: 1, TS: time.Date(2026, 12, 15, 14, 0, 0, 0, time.UTC),
		Type: et, Ticker: ticker, CorrelationID: corr, Payload: payload}
}

func TestTradesTabPositionsOrdersFillsExits(t *testing.T) {
	v := NewTradesView()
	v.OnEvent(tradeEv(domain.EvOrderPlaced, "KXA", "c-1", domain.OrderEventPayload{
		OrderID: "o-1", Side: "yes", Status: "resting", Price: 0.50, Count: 2,
	}))
	v.OnEvent(tradeEv(domain.EvFill, "KXA", "c-1", domain.FillPayload{
		TradeID: "t-1", OrderID: "o-1", Price: 0.50, Count: 2,
	}))
	v.OnEvent(tradeEv(domain.EvDecision, "KXA", "c-1", domain.DecisionPayload{
		Action: "BUY", Side: "yes", Size: 2, MaxPrice: 0.50, EdgeNet: 0.12,
		Reason: "approved", BookSeq: 7,
	}))
	v.OnEvent(tradeEv(domain.EvExitDecision, "KXA", "c-2", domain.ExitDecisionPayload{
		Action: "MARKET", Reason: "take_profit", BookSeq: 9, GateFail: "",
	}))
	v.OnEvent(tradeEv(domain.EvSettle, "KXB", "", domain.SettlePayload{
		Outcome: "yes", Revenue: 1, Fees: 0.01, Pnl: 0.49,
	}))

	out := v.Render()
	for _, want := range []string{
		"TRADES", "KXA", "held=2", "entry_avg=0.5000", "exposure=$1.00",
		"t-1", "take_profit", "book_seq=9", "approved", "book_seq=7", "KXB", "outcome=yes",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("TRADES render missing %q:\n%s", want, out)
		}
	}
	// Fill consumed the resting order.
	if got := v.RestingOrders(); len(got) != 0 {
		t.Fatalf("resting order not cleared after fill: %+v", got)
	}
}

func TestTradesTabNonBlockingCollectorAndConsole(t *testing.T) {
	c := NewConsole("run-t")
	c.OnEvent(tradeEv(domain.EvOrderPlaced, "KXA", "c-1", domain.OrderEventPayload{
		OrderID: "o-rest", Side: "yes", Status: "resting", Price: 0.40, Count: 1,
	}))
	c.SetTab(TabTrades)
	out := c.Render()
	for _, want := range []string{"TRADES", "positions:", "resting orders:", "o-rest"} {
		if !strings.Contains(out, want) {
			t.Fatalf("CONSOLE TRADES tab missing %q:\n%s", want, out)
		}
	}
	// Rapid fire lossy consumption never blocks.
	for i := 0; i < 500; i++ {
		c.OnEvent(tradeEv(domain.EvFill, "KXA", "c-1", domain.FillPayload{
			TradeID: "t", OrderID: "o-rest", Price: 0.4, Count: 1,
		}))
	}
}

func TestCalibrationTabRendersMetricsAndPrior(t *testing.T) {
	c := NewConsole("run-c")
	c.SetCalibration([]calib.LaneMetrics{
		{
			Domain: "sports.nfl", N: 21, ForwardN: 21,
			ECE: 0.031, Brier: 0.182, CapitalWeightedROI: 0.124,
			PolicyState: "active", Tier: "live",
		},
		{
			Domain: "weather", ForwardN: 0,
			PolicyState: "insufficient_sample", Tier: "paper",
			MemorySeeded: true, PriorBaseRate: 0.62, PriorN: 5,
		},
		{
			Domain: "politics", ForwardN: 20,
			ECE: 0.30, Brier: 0.44, CapitalWeightedROI: -0.2,
			Frozen: true, FreezeReason: "ECE 0.3000 >= 0.15",
			PolicyState: "frozen", Tier: "paper",
		},
	})
	c.SetTab(TabCalibration)
	out := c.Render()
	for _, want := range []string{
		"CALIBRATION", "sports.nfl", "21", "0.0310", "0.1820", "0.1240",
		"active", "live", "weather", "insufficient_sample", "MEMORY-SEEDED",
		"base=0.62", "politics", "frozen", "ECE 0.3000",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("CALIBRATION render missing %q:\n%s", want, out)
		}
	}
	// Upsert replaces one lane without dropping the others.
	c.UpsertCalibration(calib.LaneMetrics{Domain: "weather", ForwardN: 3, ECE: 0.02, PolicyState: "insufficient_sample", Tier: "paper"})
	got := c.Calibration().Lanes()
	if len(got) != 3 {
		t.Fatalf("calibration lanes = %d, want 3", len(got))
	}
}

func TestCalibrationViewEmptyRender(t *testing.T) {
	v := NewCalibrationView()
	if out := v.Render(); !strings.Contains(out, "CALIBRATION") || !strings.Contains(out, "no calibration lanes") {
		t.Fatalf("empty calibration render:\n%s", out)
	}
}
