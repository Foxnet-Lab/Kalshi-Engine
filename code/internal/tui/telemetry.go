package tui

// Live telemetry attachment (M5M6-PREP-1): post-merge cmd/kalshi/main.go can
// wire the console to the runtime Collector and calib.Calibrator in one line:
//
//	view.AttachTelemetry(rt.Console, calibPolicy)
//
// Nil-safe when unattached; all reads are thread-safe for concurrent telemetry
// updates + TUI rendering.

import (
	"math"
	"sort"
	"strings"

	"kalshi-v2/internal/calib"
)

// LaneTelemetry is the STATUS/MEMORY calibration status row for one lane.
type LaneTelemetry struct {
	Lane       string  `json:"lane"`
	N          int     `json:"n"`
	BrierDelta float64 `json:"brier_delta"`
	Frozen     bool    `json:"frozen"`
	Reason     string  `json:"reason,omitempty"`
	Policy     string  `json:"policy,omitempty"`
}

// TelemetrySnapshot is the rendered telemetry projection.
type TelemetrySnapshot struct {
	Calibration []LaneTelemetry `json:"calibration,omitempty"`
	Hypotheses  int             `json:"hypotheses"`
	Reflections int             `json:"reflections"`
}

type laneMetricsSource interface {
	LaneMetricsAll() []calib.LaneMetrics
}

// AttachTelemetry wires telemetry sources to the console. Either or both may be
// nil (unattached consoles keep rendering safely). Thread-safe and idempotent.
func (c *Console) AttachTelemetry(collector *Collector, calibrator calib.Calibrator) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.telemetryCollector = collector
	c.calibrator = calibrator
	c.mu.Unlock()
}

// Telemetry returns a point-in-time telemetry snapshot from the attached
// collector/calibrator (or zero values when unattached).
func (c *Console) Telemetry() TelemetrySnapshot {
	if c == nil {
		return TelemetrySnapshot{}
	}
	c.mu.Lock()
	col, cal := c.telemetryCollector, c.calibrator
	c.mu.Unlock()
	return collectTelemetry(col, cal)
}

func collectTelemetry(col *Collector, cal calib.Calibrator) TelemetrySnapshot {
	var out TelemetrySnapshot
	if col != nil {
		st := col.Snapshot()
		out.Hypotheses = st.Hypotheses
		out.Reflections = st.Reflections
	}
	if cal == nil {
		return out
	}
	if p, ok := cal.(laneMetricsSource); ok {
		for _, lm := range p.LaneMetricsAll() {
			out.Calibration = append(out.Calibration, LaneTelemetry{
				Lane: lm.Domain, N: lm.ForwardN, BrierDelta: lm.BrierDelta,
				Frozen: lm.Frozen, Reason: lm.FreezeReason, Policy: lm.PolicyState,
			})
		}
	} else {
		// Fallback for any Calibrator implementation exposing only the minimal
		// Gate-3 interface (LaneN + EdgePolicies).
		policies := cal.EdgePolicies()
		keys := make([]string, 0, len(policies))
		for k := range policies {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		byLane := map[string]*LaneTelemetry{}
		for _, k := range keys {
			ep := policies[k]
			lane := ep.Domain
			if lane == "" {
				lane = strings.SplitN(k, "|", 2)[0]
			}
			lt := byLane[lane]
			if lt == nil {
				lt = &LaneTelemetry{Lane: lane}
				byLane[lane] = lt
			}
			if ep.Series == "*" || !lt.Frozen {
				if ep.BrierDelta != 0 || !lt.Frozen {
					lt.BrierDelta = ep.BrierDelta
				}
			}
			if ep.State == "frozen" {
				lt.Frozen = true
				if ep.Series == "*" {
					lt.Reason = "lane frozen"
				}
			}
			if ep.N > lt.N {
				lt.N = ep.N
			}
		}
		names := make([]string, 0, len(byLane))
		for name := range byLane {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			lt := byLane[name]
			lt.N = cal.LaneN(name)
			out.Calibration = append(out.Calibration, *lt)
		}
	}
	return out
}

func telemetryLines(tele TelemetrySnapshot) []string {
	var lines []string
	if tele.Hypotheses > 0 || tele.Reflections > 0 {
		lines = append(lines, "│ hypotheses="+itoa(tele.Hypotheses)+" · reflections="+itoa(tele.Reflections))
	}
	for _, l := range tele.Calibration {
		badge := "active"
		if l.Frozen {
			badge = "FROZEN"
		}
		delta := l.BrierDelta
		if math.IsNaN(delta) || math.IsInf(delta, 0) {
			delta = 0
		}
		line := "│   " + l.Lane + " N=" + itoa(l.N) +
			" brier_delta=" + fmtSigned4(delta) + " " + badge
		if l.Reason != "" {
			line += " (" + l.Reason + ")"
		}
		lines = append(lines, line)
	}
	return lines
}

func insertInsideBox(base string, lines []string) string {
	if len(lines) == 0 {
		return base
	}
	const bottom = "└─────────────────────────────────────────────────────"
	idx := strings.LastIndex(base, bottom)
	if idx < 0 {
		return base + "\n" + strings.Join(lines, "\n")
	}
	return base[:idx] + strings.Join(lines, "\n") + "\n" + base[idx:]
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		b[i] = '-'
	}
	return string(b[i:])
}

func fmtSigned4(v float64) string {
	sign := "+"
	if v < 0 {
		sign = "-"
		v = -v
	}
	scaled := int64(v*10000 + 0.5)
	return sign + itoa(int(scaled/10000)) + "." + pad4(scaled%10000)
}

func pad4(v int64) string {
	s := itoa(int(v))
	for len(s) < 4 {
		s = "0" + s
	}
	return s
}
