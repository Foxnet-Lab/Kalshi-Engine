package tui

// M2BC-SPEC §2.2: full multitab lipgloss console. Non-blocking bus
// consumption (lossy observers upstream); the console is a pure reducer +
// renderer. Tabs: CONSOLE (copilot conversation + badges), MEMORY (facts /
// entities / analog events / tied-out warnings), AGENTS (all agent panes incl.
// EMBEDDER/COPILOT), STATUS (M1 health + governor choke header).

import (
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/charmbracelet/lipgloss"

	"kalshi-v2/internal/calib"
	"kalshi-v2/internal/domain"
)

// TabIndex selects the active tab.
type TabIndex int

const (
	TabConsole TabIndex = iota
	TabMemory
	TabAgents
	TabStatus
	TabTrades
	TabCalibration
)

var tabNames = []string{"CONSOLE", "MEMORY", "AGENTS", "STATUS", "TRADES", "CALIBRATION"}

var (
	tabBarStyle    = lipgloss.NewStyle().Padding(0, 1)
	tabActiveStyle = lipgloss.NewStyle().Padding(0, 1).Foreground(lipgloss.Color("0")).Background(lipgloss.Color("57"))
	headerStyle    = lipgloss.NewStyle().Foreground(lipgloss.Color("36")).Padding(0, 1)
	warnStyle      = lipgloss.NewStyle().Foreground(lipgloss.Color("208"))
)

// Console is the multitab view model.
type Console struct {
	mu  sync.Mutex
	run string
	tab TabIndex

	collector *Collector
	agents    *AgentsView
	mem       *MemoryView
	cop       *CopilotView
	cal       *CalibrationView
	conv      []convLine

	telemetryCollector *Collector
	calibrator         calib.Calibrator

	// TUI-BT-A: adaptive themed layout state.
	theme     Theme    // active semantic theme (default foxnet)
	themeName string   // preset name ("" = foxnet)
	width     int      // SetSize width (0 = legacy Render path)
	height    int      // SetSize height (0 = unbounded)
	tabHits   []tabHit // tab-bar column bounds recorded by the last RenderAt
}

type convLine struct {
	at   string
	text string
}

// NewConsole builds the multitab console.
func NewConsole(runID string) *Console {
	return &Console{
		run:       runID,
		tab:       TabAgents,
		collector: NewCollector(runID),
		agents:    NewAgentsView(),
		mem:       NewMemoryView(),
		cop:       NewCopilotView(),
		cal:       NewCalibrationView(),
		theme:     foxnetTheme,
		themeName: foxnetTheme.Name,
	}
}

// OnEvent forwards one bus event to every sub-view (non-blocking reducer).
func (c *Console) OnEvent(ev domain.Event) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.collector.OnEvent(ev)
	c.agents.OnEvent(ev)
	c.mem.OnEvent(ev)
	c.cop.OnEvent(ev)
	if isConversation(ev) {
		line := convLine{at: ev.TS.Format("15:04:05"), text: classifyCopilot(ev)}
		c.conv = append([]convLine{line}, c.conv...)
		if len(c.conv) > 30 {
			c.conv = c.conv[:30]
		}
	}
}

func isConversation(ev domain.Event) bool {
	switch ev.Type {
	case domain.EvCopilotRequest, domain.EvCopilotResponse, domain.EvCopilotAction, domain.EvDirective:
		return true
	}
	return false
}

// SetTab switches the active tab.
func (c *Console) SetTab(t TabIndex) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if t < TabConsole || int(t) >= len(tabNames) {
		return
	}
	c.tab = t
}

// Tab returns the active tab.
func (c *Console) Tab() TabIndex {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.tab
}

// NextTab cycles forward; PrevTab backward.
func (c *Console) NextTab() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.tab = TabIndex((int(c.tab) + 1) % len(tabNames))
}

func (c *Console) PrevTab() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.tab = TabIndex((int(c.tab) + len(tabNames) - 1) % len(tabNames))
}

// Calibration returns the CALIBRATION tab view for direct metrics updates.
func (c *Console) Calibration() *CalibrationView {
	return c.cal
}

// SetCalibration replaces the CALIBRATION tab's lane metrics.
func (c *Console) SetCalibration(metrics []calib.LaneMetrics) {
	c.cal.Replace(metrics)
}

// UpsertCalibration inserts/replaces one lane's metric row.
func (c *Console) UpsertCalibration(m calib.LaneMetrics) {
	c.cal.Upsert(m)
}

// SetLaneMetrics is an alias for SetCalibration.
func (c *Console) SetLaneMetrics(metrics []calib.LaneMetrics) { c.SetCalibration(metrics) }

// Render returns the full console frame. Backward-compatible: without a
// SetSize() the legacy fixed layout is used byte-for-byte (all existing tests
// rely on it); once a size is set it delegates to the adaptive RenderAt path.
func (c *Console) Render() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.width > 0 {
		return c.renderFrameLocked(c.width, c.height)
	}
	return c.renderLegacyLocked()
}

// mergedStatusLocked merges the attached telemetry collector + calibrator into
// the collector Status (c.mu held).
func (c *Console) mergedStatusLocked() (Status, TelemetrySnapshot) {
	st := c.collector.Snapshot()
	if c.telemetryCollector != nil {
		ext := c.telemetryCollector.Snapshot()
		// Prefer the attached collector's status when its fields are populated;
		// keep whichever hypothesis/reflection count is larger (attachment may
		// be fed by a different subscriber in main wiring).
		if ext.WSState != "" {
			st.WSState = ext.WSState
		}
		if ext.Choke != "" {
			st.Choke = ext.Choke
		}
		if ext.Hot > st.Hot {
			st.Hot = ext.Hot
		}
		if ext.Hypotheses > st.Hypotheses {
			st.Hypotheses = ext.Hypotheses
		}
		if ext.Reflections > st.Reflections {
			st.Reflections = ext.Reflections
		}
	}
	tele := TelemetrySnapshot{Hypotheses: st.Hypotheses, Reflections: st.Reflections}
	if c.calibrator != nil {
		tele.Calibration = collectTelemetry(nil, c.calibrator).Calibration
	}
	st.Calibration = tele.Calibration
	return st, tele
}

// renderLegacyLocked is the original fixed-width renderer (c.mu held).
func (c *Console) renderLegacyLocked() string {
	var b strings.Builder
	st, tele := c.mergedStatusLocked()
	head := headerStyle.Render(fmt.Sprintf("KALSHI ENGINE · run=%s · ws=%s · choke=%s · hot=%d",
		c.run, st.WSState, st.Choke, st.Hot))
	b.WriteString(head + "\n")

	// Tab bar with the active tab highlighted.
	var tabs []string
	for i, name := range tabNames {
		style := tabBarStyle
		if TabIndex(i) == c.tab {
			style = tabActiveStyle
		}
		tabs = append(tabs, style.Render(name))
	}
	b.WriteString(strings.Join(tabs, " ") + "\n")

	switch c.tab {
	case TabConsole:
		b.WriteString(c.renderConsole())
	case TabMemory:
		mem := c.mem.RenderWithCounts(tele.Hypotheses, tele.Reflections)
		calLines := telemetryLines(TelemetrySnapshot{Calibration: tele.Calibration})
		b.WriteString(insertInsideBox(mem, calLines))
	case TabAgents:
		b.WriteString(c.agents.Render())
	case TabStatus:
		b.WriteString(Render(st))
	case TabTrades:
		b.WriteString(c.collector.Trades().Render())
	case TabCalibration:
		b.WriteString(c.cal.Render())
	}
	return b.String()
}

// renderConsole renders the CONSOLE tab body (legacy fixed layout).
func (c *Console) renderConsole() string {
	var b strings.Builder
	b.WriteString("┌─ CONSOLE · copilot ────────────────────────────────\n")
	badges := c.cop.Badges()
	if len(badges) > 0 {
		fmt.Fprintf(&b, "│ %s\n", warnStyle.Render(strings.Join(badges, " · ")))
	}
	if len(c.conv) == 0 {
		b.WriteString("│ (no copilot traffic yet — use --ask or the socket)\n")
	}
	for _, l := range c.conv {
		fmt.Fprintf(&b, "│ %s %s\n", l.at, l.text)
	}
	b.WriteString("│ prompt> _\n")
	b.WriteString("└─────────────────────────────────────────────────────")
	return b.String()
}

// CopilotView renders the conversation + directive/injection badges.
type CopilotView struct {
	mu     sync.Mutex
	badges map[string]string // RequestID -> status (proposed|affirmed|expired)
	badgeN int
}

// NewCopilotView builds the CONSOLE copilot sub-view.
func NewCopilotView() *CopilotView {
	return &CopilotView{badges: map[string]string{}}
}

// Badges returns the directive/injection status badges (CONSOLE tab).
func (v *CopilotView) Badges() []string {
	v.mu.Lock()
	defer v.mu.Unlock()
	out := []string{}
	for id, s := range v.badges {
		out = append(out, id+":"+s)
	}
	return out
}

// OnEvent tracks directive proposal_status transitions (§17.5).
func (v *CopilotView) OnEvent(ev domain.Event) {
	switch p := ev.Payload.(type) {
	case domain.DirectivePayload:
		v.mu.Lock()
		v.badges[p.RequestID] = p.Status
		v.badgeN++
		v.mu.Unlock()
	case domain.CopilotActionPayload:
		if p.Kind == "inject" {
			v.mu.Lock()
			v.badges["inject:"+p.Detail] = "done"
			v.badgeN++
			v.mu.Unlock()
		}
	}
}

// MemoryView renders the MEMORY tab (facts, entities, analog events, warnings).
type MemoryView struct {
	mu       sync.Mutex
	snap     domain.MemorySnapshotPayload
	lastSeen time.Time
	hypN     int
	reflN    int
}

// NewMemoryView builds the MEMORY tab sub-view.
func NewMemoryView() *MemoryView {
	return &MemoryView{lastSeen: time.Now().UTC()}
}

// OnEvent absorbs memory.snapshot payloads and counts the §15.8 hypothesis /
// reflection loop events (the memory plane emits them).
func (v *MemoryView) OnEvent(ev domain.Event) {
	switch ev.Type {
	case domain.EvMemorySnapshot:
		if p, ok := ev.Payload.(domain.MemorySnapshotPayload); ok {
			v.mu.Lock()
			v.snap = p
			v.lastSeen = time.Now().UTC()
			v.mu.Unlock()
		}
	case domain.EvHypothesis:
		v.mu.Lock()
		v.hypN++
		v.mu.Unlock()
	case domain.EvReflection:
		v.mu.Lock()
		v.reflN++
		v.mu.Unlock()
	}
}

// Render returns the MEMORY tab text.
func (v *MemoryView) Render() string {
	return v.RenderWithCounts(0, 0)
}

// RenderWithCounts renders the MEMORY tab using the larger of the view's own
// event counts and externally attached telemetry counts (nil-safe).
func (v *MemoryView) RenderWithCounts(extHyp, extRefl int) string {
	v.mu.Lock()
	defer v.mu.Unlock()
	hyp, refl := v.hypN, v.reflN
	if extHyp > hyp {
		hyp = extHyp
	}
	if extRefl > refl {
		refl = extRefl
	}
	var b strings.Builder
	b.WriteString("┌─ MEMORY ────────────────────────────────────────────\n")
	fmt.Fprintf(&b, "│ hypotheses=%d · reflections=%d\n", hyp, refl)
	if v.snap.Vectors > 0 {
		fmt.Fprintf(&b, "│ vectors=%d (last seen %s)\n", v.snap.Vectors, v.lastSeen.Format("15:04:05"))
	}
	if len(v.snap.TiedOutWarnings) > 0 {
		b.WriteString(warnStyle.Render("│ ⚠ tied_out=false (queryable, excluded from calibration seeds):\n"))
		for _, w := range v.snap.TiedOutWarnings {
			fmt.Fprintf(&b, "│   %s\n", w)
		}
	}
	if len(v.snap.Facts) > 0 {
		b.WriteString("│ facts:\n")
		for _, f := range v.snap.Facts {
			fmt.Fprintf(&b, "│   %s %s %s %s tier=%s\n", f.At, f.EntityID, f.Kind, f.Source, f.SourceTier)
		}
	}
	if len(v.snap.Entities) > 0 {
		b.WriteString("│ entities:\n")
		for _, e := range v.snap.Entities {
			line := fmt.Sprintf("│   %s %s (=%s)", e.EntityID, e.Type, e.Canonical)
			if e.MergedInto != "" {
				line += " -> " + e.MergedInto
			}
			b.WriteString(line + "\n")
		}
	}
	if len(v.snap.AnalogEvents) > 0 {
		b.WriteString("│ analog events:\n")
		for _, ae := range v.snap.AnalogEvents {
			fmt.Fprintf(&b, "│   %s domain=%s base=%.2f top_k=%d\n", ae.At, ae.Domain, ae.BaseRate, ae.TopK)
		}
	}
	if v.snap.Vectors == 0 && len(v.snap.Facts) == 0 {
		b.WriteString("│ (memory plane idle — no snapshots yet)\n")
	}
	b.WriteString("└─────────────────────────────────────────────────────")
	return b.String()
}
