package tui

// Collector merges live bus events into the console Status (M1-BUNDLE-SPEC
// §3.1): consumes ws.state, ratelimit, governor.decision, book.update and
// qpu.priors without blocking producers (the bus is lossy for observers).
// Render(Collector.Snapshot()) is the non-blocking console pane.

import (
	"sync"

	"kalshi-v2/internal/domain"
)

// Collector is the event -> Status reducer for the M1 console plus the
// bounded TRADES tab reducer (non-blocking bus consumption).
type Collector struct {
	mu     sync.Mutex
	st     Status
	trades *TradesView
}

func NewCollector(runID string) *Collector {
	c := &Collector{trades: NewTradesView()}
	c.st.RunID = runID
	c.st.QPUFeed = "off"
	return c
}

// Trades returns the bounded TRADES tab view maintained by the collector.
func (c *Collector) Trades() *TradesView { return c.trades }

func (c *Collector) Snapshot() Status {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.st
}

// OnEvent consumes the events the console cares about; others are ignored.
func (c *Collector) OnEvent(ev domain.Event) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch ev.Type {
	case domain.EvWSState:
		if p, ok := ev.Payload.(domain.WSStatePayload); ok {
			c.st.WSState = p.State
			c.st.BackoffMS = p.BackoffMS
			c.st.Hot = p.Markets
		}
	case domain.EvGovernorDecision:
		if p, ok := ev.Payload.(domain.GovernorDecisionPayload); ok {
			c.st.Choke = p.ToLevel
			c.st.Starved = p.ToLevel == "STARVED"
		}
	case domain.EvRateLimit:
		if p, ok := ev.Payload.(domain.RateLimitPayload); ok && p.StatusCode == 429 {
			c.st.Drops++ // surfaced 429s: an operator-visible pressure signal
		}
	case domain.EvQPUPriors:
		if p, ok := ev.Payload.(domain.QPUPriorsPayload); ok && len(p.Priors) > 0 {
			c.st.QPUFeed = "on: " + p.ArtifactID
		}
	case domain.EvHypothesis:
		c.st.Hypotheses++
	case domain.EvReflection:
		c.st.Reflections++
	case domain.EvEmbedHeartbeat:
		if p, ok := ev.Payload.(domain.EmbedHeartbeatPayload); ok {
			c.st.EmbedPending = p.QueueDepth
			c.st.EmbedInflight = p.Inflight
			c.st.EmbedDropped = p.DroppedTotal
		}
	case domain.EvEmbedDegraded:
		c.st.EmbedDegraded = true
	case domain.EvLLMBatch:
		if p, ok := ev.Payload.(domain.LLMBatchPayload); ok && p.Size > 0 {
			c.st.LLMBatchSize = p.Size
		}
	case domain.EvLLMBatchDegraded:
		c.st.LLMBatchDegraded = true
	case domain.EvKillSwitch:
		c.st.KillSwitch = true
	}
	// TRADES tab consumes decision/exit/fill/order/settle events through the
	// same non-blocking collector path.
	if c.trades != nil {
		c.trades.OnEvent(ev)
	}
}
