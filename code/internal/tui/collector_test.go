package tui

import (
	"testing"

	"kalshi-v2/internal/domain"
)

// §3.1: the collector turns live events into the console Status.
func TestCollectorEventsToStatus(t *testing.T) {
	c := NewCollector("r-1")
	c.OnEvent(domain.Event{Type: domain.EvWSState, Payload: domain.WSStatePayload{State: "connected", Markets: 5}})
	c.OnEvent(domain.Event{Type: domain.EvGovernorDecision, Payload: domain.GovernorDecisionPayload{ToLevel: "CONSTRAINED"}})
	c.OnEvent(domain.Event{Type: domain.EvRateLimit, Payload: domain.RateLimitPayload{StatusCode: 429}})
	c.OnEvent(domain.Event{Type: domain.EvQPUPriors, Payload: domain.QPUPriorsPayload{ArtifactID: "qpu-abc", Priors: []domain.QPUPriorEntry{{Ticker: "KXT-1"}}}})

	s := c.Snapshot()
	if s.WSState != "connected" || s.Hot != 5 {
		t.Fatalf("ws state not merged: %+v", s)
	}
	if s.Choke != "CONSTRAINED" || s.Starved {
		t.Fatalf("choke not merged: %+v", s)
	}
	if s.Drops != 1 {
		t.Fatalf("429 drop not counted: %+v", s)
	}
	if s.QPUFeed != "on: qpu-abc" {
		t.Fatalf("qpu feed not merged: %+v", s)
	}
	out := Render(s)
	for _, want := range []string{"CONSTRAINED", "connected", "on: qpu-abc", "r-1"} {
		if !contains(out, want) {
			t.Errorf("render missing %q", want)
		}
	}
}

// STARVED from a governor.decision event flips the I11 banner.
func TestCollectorStarvedBanner(t *testing.T) {
	c := NewCollector("r-x")
	c.OnEvent(domain.Event{Type: domain.EvGovernorDecision, Payload: domain.GovernorDecisionPayload{ToLevel: "STARVED"}})
	if !c.Snapshot().Starved {
		t.Fatal("STARVED not flattened into the banner flag")
	}
	if !contains(Render(c.Snapshot()), "STARVED (I11)") {
		t.Fatal("I11 banner missing")
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
