package tui

// CALIBRATION tab (M5): per-domain forward-settled n, ECE, Brier,
// capital_weighted_roi, §8/§8.1 policy state + lane tier, and an explicit
// memory-seeded-prior indicator (§15.5). Pure view model fed by the calibration
// owner (or bus snapshots) and never on the write path.

import (
	"fmt"
	"sort"
	"strings"
	"sync"

	"kalshi-v2/internal/calib"
	"kalshi-v2/internal/domain"
)

// CalibrationView is the CALIBRATION tab reducer/renderer.
type CalibrationView struct {
	mu    sync.Mutex
	lanes map[string]calib.LaneMetrics
}

// NewCalibrationView builds an empty CALIBRATION view.
func NewCalibrationView() *CalibrationView {
	return &CalibrationView{lanes: map[string]calib.LaneMetrics{}}
}

// Upsert inserts/replaces one lane's metrics.
func (v *CalibrationView) Upsert(m calib.LaneMetrics) {
	if v == nil {
		return
	}
	key := m.Domain
	if key == "" {
		key = "general"
	}
	m.Domain = key
	v.mu.Lock()
	defer v.mu.Unlock()
	v.lanes[key] = m
}

// Replace swaps the whole lane set (deterministic tab snapshots).
func (v *CalibrationView) Replace(metrics []calib.LaneMetrics) {
	if v == nil {
		return
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	v.lanes = make(map[string]calib.LaneMetrics, len(metrics))
	for _, m := range metrics {
		key := m.Domain
		if key == "" {
			key = "general"
			m.Domain = key
		}
		v.lanes[key] = m
	}
}

// Set is an alias for Replace.
func (v *CalibrationView) Set(metrics []calib.LaneMetrics) { v.Replace(metrics) }

// OnEvent absorbs bus events when present. Calibration metrics are normally
// pushed by the calib owner; unknown events are ignored (non-blocking).
func (v *CalibrationView) OnEvent(ev domain.Event) {
	_ = ev // calibration state is pushed via Upsert/Replace (no domain event type)
}

// Lanes returns a deterministic domain-sorted snapshot.
func (v *CalibrationView) Lanes() []calib.LaneMetrics {
	v.mu.Lock()
	defer v.mu.Unlock()
	keys := make([]string, 0, len(v.lanes))
	for k := range v.lanes {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]calib.LaneMetrics, 0, len(keys))
	for _, k := range keys {
		out = append(out, v.lanes[k])
	}
	return out
}

// Render returns the CALIBRATION tab block (fixed-width, pure).
func (v *CalibrationView) Render() string {
	lanes := v.Lanes()
	var b strings.Builder
	b.WriteString("┌─ CALIBRATION ───────────────────────────────────────\n")
	if len(lanes) == 0 {
		b.WriteString("│ (no calibration lanes yet — forward-settled n=0)\n")
		b.WriteString("└─────────────────────────────────────────────────────")
		return b.String()
	}
	b.WriteString("│ domain                 n    ECE     Brier   ROI       policy_state         tier       prior\n")
	for _, m := range lanes {
		prior := "-"
		if m.MemorySeeded {
			prior = fmt.Sprintf("MEMORY-SEEDED(base=%.2f,n=%d)", m.PriorBaseRate, m.PriorN)
		}
		line := fmt.Sprintf("│ %-22s %-4d %-7.4f %-7.4f %-9.4f %-20s %-10s %s",
			m.Domain, m.ForwardN, m.ECE, m.Brier, m.CapitalWeightedROI,
			m.PolicyState, orDash(m.Tier), prior)
		if m.Frozen && m.FreezeReason != "" {
			line += " frozen=" + m.FreezeReason
		}
		b.WriteString(line + "\n")
	}
	b.WriteString("└─────────────────────────────────────────────────────")
	return b.String()
}
