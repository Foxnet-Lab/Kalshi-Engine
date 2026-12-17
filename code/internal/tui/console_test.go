package tui

// M2BC-SPEC §4.2: CONSOLE / MEMORY / AGENTS tabs render cleanly from bus
// events without blocking producers.

import (
	"strings"
	"testing"
	"time"

	"kalshi-v2/internal/domain"
)

func TestConsoleMultitabRender(t *testing.T) {
	c := NewConsole("run-x")

	// Feed the bus events the tabs care about.
	c.OnEvent(ev(domain.EvWSState, "", "", domain.WSStatePayload{State: "connected", Markets: 3}))
	c.OnEvent(ev(domain.EvMemorySnapshot, "", "", domain.MemorySnapshotPayload{
		Vectors: 42,
		Facts: []domain.MemoryFactView{
			{FactID: "f-1", Kind: "injury", EntityID: "sports.nfl:player:kamara", SourceTier: "official", At: "2026-12-15T10:00:00Z"},
		},
		TiedOutWarnings: []string{"KXB"},
		AnalogEvents: []domain.MemoryAnalogEventView{
			{Domain: "sports.nfl", BaseRate: 0.62, At: "2026-12-15T10:00:00Z", TopK: 3},
		},
	}))
	c.OnEvent(ev(domain.EvCopilotResponse, "", "s-1", domain.CopilotResponsePayload{SessionID: "s-1", Answer: "kamara is out (ankle)"}))
	c.OnEvent(ev(domain.EvDirective, "", "dir-1", domain.DirectivePayload{RequestID: "dir-1", Status: "affirmed", Scope: "risk", Action: "halt"}))
	c.OnEvent(ev(domain.EvResearchRead, "KXA", "c-1", domain.ResearchReadPayload{PassID: "p-1", Model: "m1", PRaw: 0.6, PromptHash: "ab", ContextFingerprint: "x"}))
	c.OnEvent(ev(domain.EvMemoryLabel, "KXA", "", domain.MemoryLabelPayload{Ticker: "KXA", Outcome: 1, LabelSource: "exchange settle", TiedOut: true}))

	// Status header is visible on every tab (6-tab console).
	all := c.Render()
	for _, want := range []string{"KALSHI ENGINE", "run-x", "CONSOLE", "MEMORY", "AGENTS", "STATUS", "TRADES", "CALIBRATION"} {
		if !strings.Contains(all, want) {
			t.Fatalf("header/tab bar missing %q:\n%s", want, all)
		}
	}

	// MEMORY tab.
	c.SetTab(TabMemory)
	mem := c.Render()
	for _, want := range []string{"vectors=42", "injury", "sports.nfl:player:kamara", "analog", "tied_out=false", "KXB"} {
		if !strings.Contains(mem, want) {
			t.Fatalf("MEMORY tab missing %q:\n%s", want, mem)
		}
	}

	// AGENTS tab: EMBEDDER + COPILOT panes alongside RESEARCH.
	c.SetTab(TabAgents)
	ag := c.Render()
	for _, want := range []string{"EMBEDDER", "COPILOT", "RESEARCH", "exchange settle"} {
		if !strings.Contains(ag, want) {
			t.Fatalf("AGENTS tab missing %q:\n%s", want, ag)
		}
	}

	// CONSOLE tab: conversation + directive badge.
	c.SetTab(TabConsole)
	cs := c.Render()
	for _, want := range []string{"prompt>", "kamara is out", "dir-1:affirmed"} {
		if !strings.Contains(cs, want) {
			t.Fatalf("CONSOLE tab missing %q:\n%s", want, cs)
		}
	}

	// STATUS tab renders the health pane.
	c.SetTab(TabStatus)
	st := c.Render()
	if !strings.Contains(st, "connected") {
		t.Fatalf("STATUS tab missing ws state:\n%s", st)
	}

	// Tab cycling is bounded (6 tabs -> full cycle in 6 steps).
	cur := c.Tab()
	for i := 0; i < len(tabNames); i++ {
		c.NextTab()
	}
	if c.Tab() != cur {
		t.Fatalf("NextTab did not wrap: %d -> %d", cur, c.Tab())
	}
	for i := 0; i < len(tabNames); i++ {
		c.PrevTab()
	}
	if c.Tab() != cur {
		t.Fatalf("PrevTab did not wrap back: %d", c.Tab())
	}
	// Rapid-fire non-blocking consumption (never blocks producers).
	for i := 0; i < 200; i++ {
		c.OnEvent(ev(domain.EvRateLimit, "", "", domain.RateLimitPayload{StatusCode: 429}))
	}
	_ = time.Now
}
