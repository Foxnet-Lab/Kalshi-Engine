package tui

// TUI-BT-A §4: responsive breakpoints (140x42 landscape, 90x50 portrait,
// 52x36 mobile) render all 6 tabs with zero horizontal overflow, valid TabAt
// hit testing, and themed KPI/AGENTS/CALIBRATION structures; plus v2.9
// collector events feeding Status + KPI output.

import (
	"strings"
	"testing"
	"time"

	"github.com/charmbracelet/lipgloss"

	"kalshi-v2/internal/calib"
	"kalshi-v2/internal/domain"
)

func feedLayoutConsole(c *Console) {
	ts := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	mk := func(et domain.EventType, ticker, corr string, payload any) domain.Event {
		return domain.Event{V: 1, TS: ts, Type: et, Ticker: ticker, CorrelationID: corr, Payload: payload}
	}
	c.OnEvent(mk(domain.EvWSState, "", "", domain.WSStatePayload{State: "connected", Markets: 42}))
	c.OnEvent(mk(domain.EvGovernorDecision, "", "", domain.GovernorDecisionPayload{ToLevel: "NOMINAL"}))
	c.OnEvent(mk(domain.EvQPUPriors, "", "", domain.QPUPriorsPayload{ArtifactID: "qpu-1", Priors: []domain.QPUPriorEntry{{Ticker: "KXA"}}}))
	c.OnEvent(mk(domain.EvResearchRead, "KXA", "c-1", domain.ResearchReadPayload{PassID: "p-1", Model: "m1", PRaw: 0.6, PromptHash: "ab", ContextFingerprint: "f1"}))
	c.OnEvent(mk(domain.EvVerifierVerdict, "KXA", "c-1", domain.VerifierVerdictPayload{Level: 0.61, Confidence: 0.9, Model: "m1"}))
	c.OnEvent(mk(domain.EvCommunicatorEst, "KXA", "c-1", domain.CommunicatorEstimatePayload{PassID: "p-1", Probability: 0.6, Confidence: 0.8}))
	c.OnEvent(mk(domain.EvUnderwritePlan, "KXA", "c-1", domain.UnderwritePlanPayload{Approved: true, MaxContracts: 3, MaxPrice: 0.55, Veto: "none"}))
	c.OnEvent(mk(domain.EvMemoryLabel, "KXA", "", domain.MemoryLabelPayload{Ticker: "KXA", Outcome: 1, LabelSource: "exchange settle"}))
	c.OnEvent(mk(domain.EvCopilotResponse, "", "s-1", domain.CopilotResponsePayload{SessionID: "s-1", Answer: "ack"}))
	c.OnEvent(mk(domain.EvEmbedHeartbeat, "", "", domain.EmbedHeartbeatPayload{QueueDepth: 7, Inflight: 2, DroppedTotal: 3}))
	c.OnEvent(mk(domain.EvLLMBatch, "", "", domain.LLMBatchPayload{BatchID: "b-1", IDs: []string{"a", "b", "c"}, PromptHash: "h", Model: "m", Size: 3}))
	c.SetCalibration([]calib.LaneMetrics{
		{Domain: "sports.nfl", ForwardN: 21, ECE: 0.031, Brier: 0.182, CapitalWeightedROI: 0.124, PolicyState: "active", Tier: "live"},
		{Domain: "weather", ForwardN: 0, PolicyState: "insufficient_sample", Tier: "paper", MemorySeeded: true, PriorBaseRate: 0.62, PriorN: 5},
		{Domain: "politics", ForwardN: 20, ECE: 0.30, Brier: 0.44, CapitalWeightedROI: -0.2, Frozen: true, FreezeReason: "ECE 0.3000 >= 0.15", PolicyState: "frozen", Tier: "paper"},
	})
}

func TestResponsiveBreakpoints(t *testing.T) {
	sizes := []struct{ w, h int }{{140, 42}, {90, 50}, {52, 36}}
	c := NewConsole("run-layout")
	feedLayoutConsole(c)

	for _, sz := range sizes {
		for tab := TabConsole; tab <= TabCalibration; tab++ {
			c.SetTab(tab)
			out := c.RenderAt(sz.w, sz.h)
			if strings.TrimSpace(out) == "" {
				t.Fatalf("empty frame at %dx%d tab %s", sz.w, sz.h, tabNames[tab])
			}
			for _, ln := range strings.Split(out, "\n") {
				if w := lipgloss.Width(ln); w > sz.w {
					t.Fatalf("horizontal overflow (%d > %d) at %dx%d tab %s: %q", w, sz.w, sz.w, sz.h, tabNames[tab], ln)
				}
			}
			// TabAt hit testing: every tab reachable, only valid indices, and
			// out-of-range cells miss.
			hits := map[TabIndex]bool{}
			for y := 0; y < sz.h; y++ {
				for x := 0; x < sz.w; x++ {
					if idx, ok := c.TabAt(x, y); ok {
						if idx < TabConsole || int(idx) >= len(tabNames) {
							t.Fatalf("TabAt returned invalid index %d", idx)
						}
						hits[idx] = true
					}
				}
			}
			for i := TabConsole; i <= TabCalibration; i++ {
				if !hits[i] {
					t.Fatalf("tab %s has no hit region at %dx%d", tabNames[i], sz.w, sz.h)
				}
			}
			if _, ok := c.TabAt(-1, -1); ok {
				t.Fatal("negative coords must not hit a tab")
			}
			if _, ok := c.TabAt(sz.w+5, 1); ok {
				t.Fatal("x beyond width must not hit a tab")
			}
			if _, ok := c.TabAt(0, sz.h+5); ok {
				t.Fatal("y beyond height must not hit a tab")
			}
		}
	}

	// Landscape (>=120): 5-card KPI strip in ONE row; AGENTS 2x2 grid + aux row.
	c.SetTab(TabAgents)
	land := c.RenderAt(140, 42)
	for _, want := range []string{"ENGINE", "BOOKS/WS", "QPU", "LLM/BATCH", "EMBED",
		"RESEARCH", "VERIFIER", "COMMUNICATOR", "UNDERWRITER", "FEEDS", "EMBEDDER", "COPILOT"} {
		if !strings.Contains(land, want) {
			t.Fatalf("landscape AGENTS missing %q:\n%s", want, land)
		}
	}
	// The 5 KPI titles share ONE row in landscape (all on the same line).
	foundRow := false
	for _, ln := range strings.Split(land, "\n") {
		if strings.Contains(ln, "ENGINE") && strings.Contains(ln, "BOOKS/WS") &&
			strings.Contains(ln, "QPU") && strings.Contains(ln, "LLM/BATCH") && strings.Contains(ln, "EMBED") {
			foundRow = true
			break
		}
	}
	if !foundRow {
		t.Fatalf("landscape KPI strip is not a single 5-card row:\n%s", land)
	}

	// Portrait (72..119): KPI wraps 3+2, AGENTS stacks 2-col pairs.
	port := c.RenderAt(90, 50)
	for _, want := range []string{"ENGINE", "BOOKS/WS", "QPU", "LLM/BATCH", "EMBED", "RESEARCH", "COPILOT"} {
		if !strings.Contains(port, want) {
			t.Fatalf("portrait missing %q:\n%s", want, port)
		}
	}

	// Mobile (<72): compact 2-line header + short tab labels.
	mob := c.RenderAt(52, 36)
	for _, want := range []string{"[1]CON", "[2]MEM", "[3]AGT", "[4]STS", "[5]TRD", "[6]CAL", "ws=", "choke="} {
		if !strings.Contains(mob, want) {
			t.Fatalf("mobile missing %q:\n%s", want, mob)
		}
	}
	// The mobile tab bar sits on the second header line (y=1): [1]CON hit works.
	if idx, ok := c.TabAt(2, 1); !ok || idx != TabConsole {
		t.Fatalf("mobile tab-bar hit at (2,1) = %v/%v, want CONSOLE", idx, ok)
	}

	// CALIBRATION (landscape): 2-col cards with ASCII threshold bars.
	c.SetTab(TabCalibration)
	calOut := c.RenderAt(140, 42)
	for _, want := range []string{"sports.nfl", "ECE", "Brier", "█", "░", "0.15", "0.25", "MEMORY-SEEDED"} {
		if !strings.Contains(calOut, want) {
			t.Fatalf("landscape CALIBRATION missing %q:\n%s", want, calOut)
		}
	}
	// Portrait/mobile CALIBRATION stacks 1-col full-width cards (no overflow).
	for _, sz := range []struct{ w, h int }{{90, 50}, {52, 36}} {
		out := c.RenderAt(sz.w, sz.h)
		for _, ln := range strings.Split(out, "\n") {
			if lipgloss.Width(ln) > sz.w {
				t.Fatalf("CALIBRATION overflow at %dx%d: %q", sz.w, sz.h, ln)
			}
		}
		if !strings.Contains(out, "█") || !strings.Contains(out, "░") {
			t.Fatalf("CALIBRATION bars missing at %dx%d", sz.w, sz.h)
		}
	}

	// SetSize drives Render() through the same adaptive path as RenderAt.
	c.SetSize(140, 42)
	if c.Render() != c.RenderAt(140, 42) {
		t.Fatal("Render() after SetSize must equal RenderAt(stored size)")
	}
}

func TestFlexHelpersAndBars(t *testing.T) {
	row := FlexRow(40, 2, "aaa", "bbb", "ccc")
	for _, ln := range strings.Split(row, "\n") {
		if w := lipgloss.Width(ln); w > 40 {
			t.Fatalf("FlexRow overflow: %d > 40: %q", w, ln)
		}
	}
	if !strings.Contains(row, "aaa") || !strings.Contains(row, "ccc") {
		t.Fatalf("FlexRow content lost: %q", row)
	}
	col := FlexCol(30, 1, "first", "second")
	lines := strings.Split(col, "\n")
	if len(lines) != 3 || lines[0] != "first" || lines[1] != "" || lines[2] != "second" {
		t.Fatalf("FlexCol = %q (want gap blank line between views)", lines)
	}
	if got := thresholdBar(0, 0.15, 8); got != "░░░░░░░░" {
		t.Fatalf("bar(0) = %q", got)
	}
	if got := thresholdBar(0.15, 0.15, 8); got != "████████" {
		t.Fatalf("bar(threshold) = %q", got)
	}
	if got := thresholdBar(0.075, 0.15, 8); got != "████░░░░" {
		t.Fatalf("bar(half) = %q", got)
	}
}

// TUI-BT-A §3: v2.9 events update Collector.Status and the KPI output.
func TestCollectorV29Events(t *testing.T) {
	ts := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	mk := func(et domain.EventType, payload any) domain.Event {
		return domain.Event{V: 1, TS: ts, Type: et, Payload: payload}
	}
	events := []domain.Event{
		mk(domain.EvEmbedHeartbeat, domain.EmbedHeartbeatPayload{QueueDepth: 7, Inflight: 2, DroppedTotal: 3}),
		mk(domain.EvEmbedDegraded, domain.EmbedDegradedPayload{Reason: "timeouts", QueueDepth: 7}),
		mk(domain.EvLLMBatch, domain.LLMBatchPayload{BatchID: "b-1", IDs: []string{"a", "b", "c"}, PromptHash: "h", Model: "m", Size: 3}),
		mk(domain.EvLLMBatchDegraded, domain.LLMBatchDegradedPayload{Provider: "freeinference/m", ConsecutiveFailures: 3, CooldownS: 600, BatchRequestSize: 1}),
		mk(domain.EvKillSwitch, domain.BannerPayload{Text: "KILL_SWITCH present"}),
	}

	col := NewCollector("r-v29")
	for _, ev := range events {
		col.OnEvent(ev)
	}
	st := col.Snapshot()
	if st.EmbedPending != 7 || st.EmbedInflight != 2 || st.EmbedDropped != 3 || !st.EmbedDegraded {
		t.Fatalf("embed status = pending %d inflight %d dropped %d degraded %v",
			st.EmbedPending, st.EmbedInflight, st.EmbedDropped, st.EmbedDegraded)
	}
	if st.LLMBatchSize != 3 || !st.LLMBatchDegraded {
		t.Fatalf("llm batch status = size %d degraded %v", st.LLMBatchSize, st.LLMBatchDegraded)
	}
	if !st.KillSwitch {
		t.Fatal("KillSwitch not set by EvKillSwitch")
	}

	// Console KPI output reflects the v2.9 status fields.
	con := NewConsole("run-v29")
	for _, ev := range events {
		con.OnEvent(ev)
	}
	con.SetTab(TabStatus)
	out := con.RenderAt(140, 42)
	for _, want := range []string{"KILL_SWITCH", "kill=on", "pending=7", "inflight=2", "batch=3", "degraded=on"} {
		if !strings.Contains(out, want) {
			t.Fatalf("KPI output missing %q:\n%s", want, out)
		}
	}
	// AGENTS tab gets the v2.9 lines too (RESEARCH batch, EMBEDDER heartbeat).
	con.SetTab(TabAgents)
	ag := con.RenderAt(140, 42)
	for _, want := range []string{"llm.batch", "embed.heartbeat"} {
		if !strings.Contains(ag, want) {
			t.Fatalf("AGENTS missing v2.9 event %q:\n%s", want, ag)
		}
	}
}
