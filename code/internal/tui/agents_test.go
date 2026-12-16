package tui

// M2-SPEC §5: the AGENTS tab — per-agent panes, newest-first ordering, per-agent
// colors, and correlation_id filtering, all from non-blocking bus consumption.

import (
	"strings"
	"testing"
	"time"

	"kalshi-v2/internal/domain"
)

func ev(et domain.EventType, ticker, corr string, payload any) domain.Event {
	return domain.Event{V: 1, TS: time.Now().UTC(), Type: et, Ticker: ticker, CorrelationID: corr, Payload: payload}
}

func TestAgentsTabPanesNewestFirstAndFilter(t *testing.T) {
	v := NewAgentsView()
	// research.read x2 (newest first), verifier, communicator, underwriter, feed.
	v.OnEvent(ev(domain.EvResearchRead, "KXA", "c-1", domain.ResearchReadPayload{PassID: "p-1", Model: "m1", PRaw: 0.6, PromptHash: "ab", ContextFingerprint: "weather:WPB"}))
	v.OnEvent(ev(domain.EvResearchRead, "KXB", "c-1", domain.ResearchReadPayload{PassID: "p-2", Model: "m2", PRaw: 0.7, PromptHash: "cd", ContextFingerprint: "sports:inj"}))
	v.OnEvent(ev(domain.EvVerifierVerdict, "KXB", "c-1", domain.VerifierVerdictPayload{Level: 0.72, Confidence: 0.9, Model: "m2"}))
	v.OnEvent(ev(domain.EvCommunicatorEst, "KXB", "c-1", domain.CommunicatorEstimatePayload{PassID: "p-2", Probability: 0.71, Confidence: 0.85, Note: "ok"}))
	v.OnEvent(ev(domain.EvUnderwritePlan, "KXB", "c-1", domain.UnderwritePlanPayload{Approved: true, Veto: "none", MaxContracts: 3}))
	v.OnEvent(ev(domain.EvFeedObs, "KXB", "c-1", domain.FeedObservationPayload{FeedID: "weather.venue", Key: "temperature_f", Value: 84, Source: "kalshi"}))
	v.OnEvent(ev(domain.EvBanner, "KXB", "c-1", domain.BannerPayload{Text: "feed.stale:weather.venue"}))

	out := v.Render()
	for _, want := range []string{"AGENTS", "RESEARCH", "VERIFIER", "COMMUNICATOR", "UNDERWRITER", "FEEDS", "feed.stale:weather.venue"} {
		if !strings.Contains(out, want) {
			t.Fatalf("render missing %q:\n%s", want, out)
		}
	}
	// Newest-first: p-2 (KXB) precedes p-1 (KXA) in the RESEARCH pane.
	i1 := strings.Index(out, "p-1")
	i2 := strings.Index(out, "p-2")
	if i1 < 0 || i2 < 0 || i2 > i1 {
		t.Fatalf("not newest-first: p-1 at %d, p-2 at %d:\n%s", i1, i2, out)
	}
	// Per-pane colors present (ANSI).
	if !strings.Contains(out, "\x1b[36m") {
		t.Fatal("missing per-agent color styling")
	}

	// correlation_id filter: only c-1-affiliated lines; a foreign ticker's line
	// from another corr disappears.
	v.OnEvent(ev(domain.EvResearchRead, "KXC", "c-9", domain.ResearchReadPayload{PassID: "p-9", Model: "m9", PRaw: 0.1, PromptHash: "zz", ContextFingerprint: "x"}))
	v.Filter("c-1")
	after := v.Render()
	if strings.Contains(after, "p-9") {
		t.Fatalf("filter leaked foreign correlation line:\n%s", after)
	}
	if !strings.Contains(after, "RESEARCH") {
		t.Fatalf("filter dropped matching pane:\n%s", after)
	}
	// Clearing the filter restores everything.
	v.Filter("")
	if !strings.Contains(v.Render(), "p-9") {
		t.Fatal("filter clear did not restore lines")
	}
}
