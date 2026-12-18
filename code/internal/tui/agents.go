package tui

// AGENTS tab (§13 tab #3 / M2-SPEC §5): per-agent panes (RESEARCH, VERIFIER,
// COMMUNICATOR, UNDERWRITER, FEEDS), newest-first ordering, per-agent color
// styling, and correlation_id filtering. Pure reducer + renderer: the consumer
// goroutine calls OnEvent non-blockingly (the bus is lossy for observers).

import (
	"fmt"
	"strings"
	"sync"

	"kalshi-v2/internal/domain"
)

// AgentID is a pane id.
type AgentID string

const (
	AgentResearch     AgentID = "RESEARCH"
	AgentVerifier     AgentID = "VERIFIER"
	AgentCommunicator AgentID = "COMMUNICATOR"
	AgentUnderwriter  AgentID = "UNDERWRITER"
	AgentFeeds        AgentID = "FEEDS"
	AgentEmbedder     AgentID = "EMBEDDER"
	AgentCopilot      AgentID = "COPILOT"
)

// AgentLine is one newest-first entry of a pane.
type AgentLine struct {
	At     string // hh:mm:ss
	Ticker string
	Corr   string
	Text   string
}

// AgentsView is the AGENTS tab view model (bounded per-pane ring).
type AgentsView struct {
	mu         sync.Mutex
	ring       map[AgentID][]AgentLine // newest first, capped
	filterCorr string
}

const agentPaneCap = 12

// NewAgentsView builds an empty AGENTS view.
func NewAgentsView() *AgentsView {
	return &AgentsView{ring: map[AgentID][]AgentLine{}}
}

// Filter sets the correlation_id filter ("" = show all).
func (v *AgentsView) Filter(corr string) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.filterCorr = corr
}

// OnEvent routes one bus event into its pane (newest-first). Unknown events
// are ignored. Non-blocking reducer.
func (v *AgentsView) OnEvent(ev domain.Event) {
	aid, text, ok := classify(ev)
	if !ok {
		return
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	line := AgentLine{At: ev.TS.Format("15:04:05"), Ticker: ev.Ticker, Corr: shortCorr(ev.CorrelationID), Text: text}
	ring := v.ring[aid]
	ring = append([]AgentLine{line}, ring...)
	if len(ring) > agentPaneCap {
		ring = ring[:agentPaneCap]
	}
	v.ring[aid] = ring
}

func shortCorr(c string) string {
	if len(c) <= 10 {
		return c
	}
	return c
}

// classify maps an event to (pane, text, consumed).
func classify(ev domain.Event) (AgentID, string, bool) {
	switch ev.Type {
	case domain.EvResearchRead:
		if p, ok := ev.Payload.(domain.ResearchReadPayload); ok {
			return AgentResearch, fmt.Sprintf("pass=%s model=%s p_raw=%.3f fp=%s hash=%s",
				orDash(p.PassID), orDash(p.Model), p.PRaw, shortFP(p.ContextFingerprint), shortHash(p.PromptHash)), true
		}
	case domain.EvVerifierVerdict:
		if p, ok := ev.Payload.(domain.VerifierVerdictPayload); ok {
			return AgentVerifier, fmt.Sprintf("level=%.3f conf=%.3f model=%s", p.Level, p.Confidence, orDash(p.Model)), true
		}
	case domain.EvCommunicatorEst:
		if p, ok := ev.Payload.(domain.CommunicatorEstimatePayload); ok {
			return AgentCommunicator, fmt.Sprintf("prob=%.3f conf=%.3f note=%s", p.Probability, p.Confidence, orDash(p.Note)), true
		}
	case domain.EvUnderwritePlan:
		if p, ok := ev.Payload.(domain.UnderwritePlanPayload); ok {
			return AgentUnderwriter, fmt.Sprintf("approved=%v veto=%s max=%.0f@%.3f %s",
				p.Approved, orDash(p.Veto), p.MaxContracts, p.MaxPrice, orDash(p.Reason)), true
		}
	case domain.EvFeedObs:
		if p, ok := ev.Payload.(domain.FeedObservationPayload); ok {
			return AgentFeeds, fmt.Sprintf("%s %s=%.4f %s", p.FeedID, p.Key, p.Value, orDash(p.Text)), true
		}
	case domain.EvLLMError:
		if p, ok := ev.Payload.(domain.LLMErrorPayload); ok {
			return AgentResearch, fmt.Sprintf("llm.error model=%s open=%v next=%s backoff=%dms %s",
				p.Model, p.Open, orDash(p.NextModel), p.BackoffMS, orDash(p.Error)), true
		}
	case domain.EvBanner:
		if p, ok := ev.Payload.(domain.BannerPayload); ok {
			if strings.HasPrefix(p.Text, "feed.stale:") {
				return AgentFeeds, p.Text, true
			}
			return AgentUnderwriter, p.Text, true
		}
	case domain.EvMemorySnapshot:
		return AgentEmbedder, fmt.Sprintf("%s ticker=%s", ev.Type, orDash(ev.Ticker)), true
	case domain.EvMemoryLabel:
		if p, ok := ev.Payload.(domain.MemoryLabelPayload); ok {
			return AgentEmbedder, fmt.Sprintf("label %s=%.2f (%s)", p.Ticker, p.Outcome, orDash(p.LabelSource)), true
		}
		return AgentEmbedder, string(ev.Type), true
	case domain.EvCopilotRequest, domain.EvCopilotResponse, domain.EvCopilotAction, domain.EvDirective:
		return AgentCopilot, classifyCopilot(ev), true
	case domain.EvLLMBatch:
		if p, ok := ev.Payload.(domain.LLMBatchPayload); ok {
			return AgentResearch, fmt.Sprintf("llm.batch id=%s size=%d model=%s hash=%s", orDash(p.BatchID), p.Size, orDash(p.Model), shortHash(p.PromptHash)), true
		}
	case domain.EvLLMBatchDegraded:
		if p, ok := ev.Payload.(domain.LLMBatchDegradedPayload); ok {
			return AgentResearch, fmt.Sprintf("llm.batch.degraded provider=%s fails=%d size=%d", orDash(p.Provider), p.ConsecutiveFailures, p.BatchRequestSize), true
		}
	case domain.EvEmbedHeartbeat:
		if p, ok := ev.Payload.(domain.EmbedHeartbeatPayload); ok {
			return AgentEmbedder, fmt.Sprintf("embed.heartbeat pending=%d inflight=%d dropped=%d", p.QueueDepth, p.Inflight, p.DroppedTotal), true
		}
	case domain.EvEmbedDegraded:
		if p, ok := ev.Payload.(domain.EmbedDegradedPayload); ok {
			return AgentEmbedder, fmt.Sprintf("embed.degraded %s depth=%d", orDash(p.Reason), p.QueueDepth), true
		}
	}
	return "", "", false
}

// classifyCopilot renders one copilot/action line.
func classifyCopilot(ev domain.Event) string {
	switch p := ev.Payload.(type) {
	case domain.CopilotRequestPayload:
		return fmt.Sprintf("req %s: %s", ev.Type, orDash(p.Prompt))
	case domain.CopilotResponsePayload:
		return fmt.Sprintf("answer %s: %s", ev.Type, truncate(p.Answer, 60))
	case domain.CopilotActionPayload:
		return fmt.Sprintf("%s %s %s", p.Kind, orDash(p.Target), orDash(p.Detail))
	case domain.DirectivePayload:
		return fmt.Sprintf("directive %s %s %s", p.RequestID, p.Status, p.Scope+"/"+p.Action)
	case domain.MemoryLabelPayload:
		return fmt.Sprintf("label %s=%.2f (%s)", p.Ticker, p.Outcome, orDash(p.LabelSource))
	}
	return string(ev.Type)
}

func shortFP(s string) string { return truncate(s, 40) }
func shortHash(s string) string {
	if len(s) > 12 {
		return s[:12]
	}
	return s
}
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}
func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

// paneColor is the per-agent ANSI styling (§13 tab #3).
func paneColor(aid AgentID) string {
	switch aid {
	case AgentResearch:
		return "\x1b[36m" // cyan
	case AgentVerifier:
		return "\x1b[33m" // yellow
	case AgentCommunicator:
		return "\x1b[32m" // green
	case AgentUnderwriter:
		return "\x1b[35m" // magenta
	case AgentFeeds:
		return "\x1b[34m" // blue
	case AgentEmbedder:
		return "\x1b[90m" // bright black
	case AgentCopilot:
		return "\x1b[38;5;208m" // orange
	}
	return ""
}

// PaneLines returns up to max newest-first text lines for one pane's cards
// (respecting the correlation filter) — the adaptive AGENTS grid consumer.
func (v *AgentsView) PaneLines(aid AgentID, max int) []string {
	v.mu.Lock()
	defer v.mu.Unlock()
	lines := v.ring[aid]
	out := make([]string, 0, max)
	for _, l := range lines {
		if v.filterCorr != "" && l.Corr != v.filterCorr {
			continue
		}
		out = append(out, fmt.Sprintf("%s %s %s| %s", l.At, l.Ticker, l.Corr, l.Text))
		if max > 0 && len(out) >= max {
			break
		}
	}
	return out
}

// Render returns the multi-pane AGENTS block (fixed-width; pure).
func (v *AgentsView) Render() string {
	v.mu.Lock()
	defer v.mu.Unlock()
	var b strings.Builder
	b.WriteString("┌─ AGENTS ────────────────────────────────────────────\n")
	if v.filterCorr != "" {
		fmt.Fprintf(&b, "│ filter: corr=%s\n", v.filterCorr)
	}
	for _, aid := range []AgentID{AgentResearch, AgentVerifier, AgentCommunicator, AgentUnderwriter, AgentFeeds, AgentEmbedder, AgentCopilot} {
		lines := v.ring[aid]
		if len(lines) == 0 {
			continue
		}
		color := paneColor(aid)
		fmt.Fprintf(&b, "│ %s%s%s (%d)\n", color, aid, "\x1b[0m", len(lines))
		for _, l := range lines {
			if v.filterCorr != "" && l.Corr != v.filterCorr {
				continue
			}
			fmt.Fprintf(&b, "│   %s %s %s| %s\n", l.At, l.Ticker, l.Corr, l.Text)
		}
	}
	b.WriteString("└─────────────────────────────────────────────────────")
	return b.String()
}
