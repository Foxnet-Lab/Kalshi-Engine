// Package tui renders a lightweight operator status console from engine state
// (M1-BUNDLE-SPEC §3.1 — minimal M1 console; a full multitab lipgloss console
// is the M2c deliverable). Pure function: never writes, never blocks producers.
package tui

import (
	"fmt"
	"strings"
)

// Status is the M1 console view model (app fills it from bus events + stores).
type Status struct {
	RunID         string
	WSState       string // connected | reconnecting | disconnected
	BackoffMS     int64
	Markets       int
	Hot           int
	Dirty         int
	Stale         int
	Drops         int64
	Resnaps       int64
	GapRepairs    int64
	Choke         string // NOMINAL..STARVED
	Starved       bool
	SweepWandered int64
	QPUFeed       string // "on: <path>" or "off"
	Hypotheses    int
	Reflections   int
	Calibration   []LaneTelemetry // optional live per-lane calibration status

	// v2.9 event-fed observability fields (TUI-BT-A §3; zero = idle/healthy).
	EmbedPending     int   // embed.heartbeat queue_depth
	EmbedInflight    int   // embed.heartbeat inflight
	EmbedDropped     int64 // embed.heartbeat dropped_total
	EmbedDegraded    bool  // embed.degraded seen
	LLMBatchSize     int   // llm.batch size (items in the last transport batch)
	LLMBatchDegraded bool  // llm.batch.degraded seen
	KillSwitch       bool  // system.kill_switch active
}

// Render returns the ANSI status pane (single fixed-width block).
func Render(s Status) string {
	var b strings.Builder
	b.WriteString("┌─ KALSHI ENGINE · M1 CONSOLE ─────────────────────────\n")
	fmt.Fprintf(&b, "│ run=%s  ws=%s", s.RunID, stateColor(s.WSState))
	if s.WSState == "reconnecting" && s.BackoffMS > 0 {
		fmt.Fprintf(&b, " (backoff %dms)", s.BackoffMS)
	}
	b.WriteString("\n")
	fmt.Fprintf(&b, "│ books: %d markets · hot=%d · dirty=%d · stale=%d\n", s.Markets, s.Hot, s.Dirty, s.Stale)
	fmt.Fprintf(&b, "│ drops=%d · resnaps=%d · gap-repairs=%d · sweep-walked=%d\n",
		s.Drops, s.Resnaps, s.GapRepairs, s.SweepWandered)
	if s.Starved {
		b.WriteString("│ ⚠ STARVED (I11): P0 demand exceeds tier budget — trading LOCKED\n")
	} else {
		fmt.Fprintf(&b, "│ governor choke level: %s\n", chokeColor(s.Choke))
	}
	fmt.Fprintf(&b, "│ qpu-feed: %s\n", s.QPUFeed)
	fmt.Fprintf(&b, "│ hypotheses=%d · reflections=%d\n", s.Hypotheses, s.Reflections)
	if len(s.Calibration) > 0 {
		b.WriteString("│ calibration lanes:\n")
		for _, l := range s.Calibration {
			badge := "active"
			if l.Frozen {
				badge = "FROZEN"
			}
			line := fmt.Sprintf("│   %s N=%d brier_delta=%s %s",
				l.Lane, l.N, fmtSigned4(l.BrierDelta), badge)
			if l.Reason != "" {
				line += " (" + l.Reason + ")"
			}
			b.WriteString(line + "\n")
		}
	}
	b.WriteString("└─────────────────────────────────────────────────────")
	return b.String()
}

func stateColor(s string) string {
	switch s {
	case "connected":
		return "✅ " + s
	case "reconnecting":
		return "⚠ " + s
	default:
		return "⏸ " + s
	}
}

func chokeColor(l string) string {
	if l == "STARVED" {
		return l + " 🔒"
	}
	return l
}
