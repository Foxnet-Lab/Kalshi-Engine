package tui

// TUI-BT-A §2: adaptive flex layout with 3 breakpoints (driven by
// Console.SetSize / Console.RenderAt):
//   - Landscape (width >= 120): 5-card KPI strip in one row; AGENTS in a 2x2
//     core grid + 3-col aux row; CALIBRATION in 2-col cards with ASCII
//     threshold bars (ECE 0.15 / Brier 0.25).
//   - Portrait (72 <= width < 120): KPI strip wraps 3+2; AGENTS stacks 2-col
//     pairs; CALIBRATION 1-col full-width cards.
//   - Mobile (width < 72): compact 2-line status header, short tab labels
//     ([1]CON ... [6]CAL), all cards/panes stacked at width-2, zero horizontal
//     overflow.
//
// Every rendered line is ANSI-aware clamped so lipgloss.Width(line) <= width
// at every breakpoint. TabAt(x, y) hit-tests the tab bar's exact recorded
// column bounds from the most recent RenderAt.

import (
	"fmt"
	"strings"

	"github.com/charmbracelet/lipgloss"
	"github.com/charmbracelet/x/ansi"

	"kalshi-v2/internal/calib"
)

const (
	// Breakpoints (visible columns).
	bpLandscape = 120
	bpPortrait  = 72

	// ECE / Brier freeze thresholds shown on the CALIBRATION bars.
	eceThreshold   = 0.15
	brierThreshold = 0.25
)

type viewportClass int

const (
	classMobile viewportClass = iota
	classPortrait
	classLandscape
)

func classOf(width int) viewportClass {
	switch {
	case width >= bpLandscape:
		return classLandscape
	case width >= bpPortrait:
		return classPortrait
	default:
		return classMobile
	}
}

// mobileTabLabels are the short tab labels for the mobile breakpoint.
var mobileTabLabels = []string{"[1]CON", "[2]MEM", "[3]AGT", "[4]STS", "[5]TRD", "[6]CAL"}

// tabHit records one tab's exact column span on the tab-bar row.
type tabHit struct {
	tab    TabIndex
	x0, x1 int // inclusive visible columns
	y      int // 0-based row index in the rendered frame
}

// SetSize records the viewport size; subsequent Render() calls use the
// adaptive RenderAt path at this size.
func (c *Console) SetSize(width, height int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.width, c.height = width, height
}

// RenderAt renders the console at an explicit size WITHOUT mutating the
// stored SetSize (the adaptive themed layout for the current tab).
func (c *Console) RenderAt(width, height int) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.renderFrameLocked(width, height)
}

// TabAt reports which tab occupies the visible cell (x, y) in the most recent
// adaptive render (mouse/touch hit-testing). ok=false when the cell is not on
// a tab.
func (c *Console) TabAt(x, y int) (TabIndex, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, h := range c.tabHits {
		if y == h.y && x >= h.x0 && x <= h.x1 {
			return h.tab, true
		}
	}
	return 0, false
}

// ---------------------------------------------------------------------------
// flex helpers

// rowColWidths splits width across n equal columns separated by gap spaces
// (earlier columns take the remainder).
func rowColWidths(width, gap, n int) []int {
	if n <= 0 {
		return nil
	}
	avail := width - gap*(n-1)
	if avail < n {
		avail = n
	}
	base := avail / n
	rem := avail % n
	out := make([]int, n)
	for i := range out {
		out[i] = base
		if i < rem {
			out[i]++
		}
	}
	return out
}

// clampWidth truncates every line of s to at most width visible columns
// (ANSI-aware).
func clampWidth(s string, width int) string {
	if width <= 0 {
		return s
	}
	lines := strings.Split(s, "\n")
	for i, ln := range lines {
		if ansi.StringWidth(ln) > width {
			lines[i] = ansi.Truncate(ln, width, "")
		}
	}
	return strings.Join(lines, "\n")
}

func padRight(s string, width int) string {
	w := ansi.StringWidth(s)
	if w >= width {
		return s
	}
	return s + strings.Repeat(" ", width-w)
}

// splitFit splits a multi-line view into lines clamped/padded to width.
func splitFit(s string, width int) []string {
	lines := strings.Split(s, "\n")
	for i := range lines {
		if width > 0 {
			lines[i] = padRight(ansi.Truncate(lines[i], width, ""), width)
		}
	}
	return lines
}

// FlexRow places views side by side in equal-width columns spanning width,
// with gap blank columns between them. Each view is clamped into its column
// and every output line has visible width <= width (== width when width is
// large enough for the gaps).
func FlexRow(width, gap int, views ...string) string {
	n := len(views)
	if n == 0 {
		return ""
	}
	if gap < 0 {
		gap = 0
	}
	if width <= 0 {
		return strings.Join(views, strings.Repeat(" ", gap))
	}
	cols := rowColWidths(width, gap, n)
	rows := make([][]string, n)
	maxLines := 0
	for i, v := range views {
		rows[i] = splitFit(v, cols[i])
		if len(rows[i]) > maxLines {
			maxLines = len(rows[i])
		}
	}
	sep := strings.Repeat(" ", gap)
	var b strings.Builder
	for r := 0; r < maxLines; r++ {
		if r > 0 {
			b.WriteString("\n")
		}
		lineW := 0
		for i := 0; i < n; i++ {
			if i > 0 {
				b.WriteString(sep)
				lineW += gap
			}
			line := ""
			if r < len(rows[i]) {
				line = rows[i][r]
			}
			if lineW+cols[i] > width {
				// Defensive: never exceed the requested width even if the
				// gap math forced a tighter budget.
				avail := width - lineW
				if avail < 0 {
					avail = 0
				}
				line = padRight(ansi.Truncate(line, avail, ""), avail)
			} else {
				line = padRight(ansi.Truncate(line, cols[i], ""), cols[i])
			}
			b.WriteString(line)
			lineW += cols[i]
		}
	}
	return b.String()
}

// FlexCol stacks views vertically (each clamped to width) with gap blank
// lines between them.
func FlexCol(width, gap int, views ...string) string {
	if gap < 0 {
		gap = 0
	}
	parts := make([]string, 0, len(views))
	for _, v := range views {
		if width > 0 {
			v = clampWidth(v, width)
		}
		parts = append(parts, v)
	}
	return strings.Join(parts, "\n"+strings.Repeat("\n", gap))
}

// ---------------------------------------------------------------------------
// cards + bars

// renderCard builds a width-exact bordered card:
//
//	┌─ TITLE ──────┐
//	│ content line │
//	└──────────────┘
//
// Every line is exactly width visible columns (ANSI styling on the border /
// title / text preserves the visible width).
func renderCard(title string, body []string, width int, th Theme, active bool) string {
	if width <= 0 {
		width = 20
	}
	if width < 8 {
		// Too narrow for a border: one clamped plain line.
		line := title
		if len(body) > 0 {
			line = title + ": " + body[0]
		}
		return ansi.Truncate(line, width, "")
	}
	borderColor := th.Border
	if active {
		borderColor = th.BorderActive
	}
	bOrder := lipgloss.NewStyle().Foreground(borderColor)
	tTitle := lipgloss.NewStyle().Foreground(th.Primary).Bold(true)
	tText := lipgloss.NewStyle().Foreground(th.Text)

	inner := width - 4 // "│ " + inner + " │"
	titlePlain := ansi.Truncate(title, inner, "")
	fill := width - 5 - ansi.StringWidth(titlePlain)
	if fill < 0 {
		fill = 0
	}
	var b strings.Builder
	b.WriteString(bOrder.Render("┌─ "))
	b.WriteString(tTitle.Render(titlePlain))
	b.WriteString(bOrder.Render(" " + strings.Repeat("─", fill) + "┐"))
	for _, ln := range body {
		clamped := ansi.Truncate(ln, inner, "…")
		b.WriteString("\n")
		b.WriteString(bOrder.Render("│ "))
		b.WriteString(tText.Render(padRight(clamped, inner)))
		b.WriteString(bOrder.Render(" │"))
	}
	b.WriteString("\n")
	b.WriteString(bOrder.Render("└" + strings.Repeat("─", width-2) + "┘"))
	return b.String()
}

// thresholdBar renders an ASCII threshold bar: filled proportional to
// value/threshold, e.g. ████░░░░ (value >= threshold fills completely).
func thresholdBar(value, threshold float64, width int) string {
	if width <= 0 {
		width = 8
	}
	frac := 0.0
	if threshold > 0 {
		frac = value / threshold
	}
	if frac < 0 {
		frac = 0
	}
	if frac > 1 {
		frac = 1
	}
	filled := int(frac*float64(width) + 0.5)
	if value > 0 && filled == 0 {
		filled = 1
	}
	if filled > width {
		filled = width
	}
	return strings.Repeat("█", filled) + strings.Repeat("░", width-filled)
}

// ---------------------------------------------------------------------------
// adaptive frame

// renderFrameLocked builds the themed adaptive frame at (width, height) and
// records tab-bar hit bounds (c.mu held).
func (c *Console) renderFrameLocked(width, height int) string {
	if width <= 0 {
		width = 80
	}
	th := c.themeLocked()
	cls := classOf(width)
	st, tele := c.mergedStatusLocked()
	c.tabHits = c.tabHits[:0]

	var lines []string
	add := func(s string) {
		lines = append(lines, strings.Split(s, "\n")...)
	}
	titleStyle := lipgloss.NewStyle().Foreground(th.Primary).Bold(true)
	errStyle := lipgloss.NewStyle().Foreground(th.Error).Bold(true)

	// Header (mobile = compact 2-line status header: status line + short tabs).
	if cls == classMobile {
		h := fmt.Sprintf("KALSHI · ws=%s · choke=%s · hot=%d", orDash(st.WSState), orDash(st.Choke), st.Hot)
		if st.KillSwitch {
			h = "KILL_SWITCH · " + h
		}
		add(errOr(titleStyle, errStyle, st.KillSwitch).Render(ansi.Truncate(h, width, "")))
	} else {
		h := fmt.Sprintf("KALSHI ENGINE · run=%s · ws=%s · choke=%s · hot=%d",
			c.run, orDash(st.WSState), orDash(st.Choke), st.Hot)
		if st.KillSwitch {
			h = "⛔ KILL_SWITCH · " + h
		}
		add(errOr(titleStyle, errStyle, st.KillSwitch).Render(ansi.Truncate(h, width, "")))
	}

	// Tab bar (records exact column bounds for TabAt).
	c.addTabBarLocked(&lines, th, cls, width)

	// 5-card KPI strip.
	c.addKPIsLocked(&lines, th, cls, width, st)

	// Active tab body.
	switch c.tab {
	case TabAgents:
		c.addAgentsTabLocked(&lines, th, cls, width)
	case TabCalibration:
		c.addCalibrationTabLocked(&lines, th, cls, width)
	default:
		add(c.clampBodyLocked(st, tele, cls, width))
	}

	// Final guard: every line <= width, frame <= height.
	out := make([]string, 0, len(lines))
	for _, ln := range lines {
		out = append(out, ansi.Truncate(ln, width, ""))
	}
	if height > 0 && len(out) > height {
		out = out[:height]
	}
	return strings.Join(out, "\n")
}

func errOr(title, err lipgloss.Style, isErr bool) lipgloss.Style {
	if isErr {
		return err
	}
	return title
}

// addTabBarLocked appends the tab bar row and records tabHit bounds.
func (c *Console) addTabBarLocked(lines *[]string, th Theme, cls viewportClass, width int) {
	y := len(*lines)
	labels := tabNames
	pad := 1
	sep := " "
	if cls == classMobile {
		labels = mobileTabLabels
		pad = 0
	}
	active := lipgloss.NewStyle().Foreground(th.Bg).Background(th.Primary).Bold(true).Padding(0, pad)
	inactive := lipgloss.NewStyle().Foreground(th.TextMuted).Padding(0, pad)

	var sb strings.Builder
	x := 0
	for i, lab := range labels {
		style := inactive
		if TabIndex(i) == c.tab {
			style = active
		}
		seg := style.Render(lab)
		segW := ansi.StringWidth(seg)
		if i > 0 {
			sb.WriteString(sep)
			x += len(sep)
		}
		x1 := x + segW - 1
		if x < width && segW > 0 {
			if x1 >= width {
				x1 = width - 1
			}
			c.tabHits = append(c.tabHits, tabHit{tab: TabIndex(i), x0: x, x1: x1, y: y})
		}
		sb.WriteString(seg)
		x += segW
	}
	*lines = append(*lines, ansi.Truncate(sb.String(), width, ""))
}

func i64str(n int64) string { return fmt.Sprintf("%d", n) }
func onOff(b bool) string {
	if b {
		return "on"
	}
	return "off"
}

// addKPIsLocked appends the 5-card KPI strip: ENGINE, BOOKS/WS, QPU,
// LLM/BATCH, EMBED.
func (c *Console) addKPIsLocked(lines *[]string, th Theme, cls viewportClass, width int, st Status) {
	batch := "-"
	if st.LLMBatchSize > 0 {
		batch = itoa(st.LLMBatchSize)
	}
	cards := []func(w int) string{
		func(w int) string {
			return renderCard("ENGINE", []string{
				"ws=" + orDash(st.WSState),
				"choke=" + orDash(st.Choke),
				"kill=" + onOff(st.KillSwitch),
			}, w, th, true)
		},
		func(w int) string {
			return renderCard("BOOKS/WS", []string{
				"hot=" + itoa(st.Hot),
				"mkt=" + itoa(st.Markets),
				"drops=" + i64str(st.Drops),
			}, w, th, false)
		},
		func(w int) string {
			return renderCard("QPU", []string{"feed=" + orDash(st.QPUFeed)}, w, th, false)
		},
		func(w int) string {
			return renderCard("LLM/BATCH", []string{
				"batch=" + batch,
				"degraded=" + onOff(st.LLMBatchDegraded),
			}, w, th, false)
		},
		func(w int) string {
			return renderCard("EMBED", []string{
				"pending=" + itoa(st.EmbedPending),
				"inflight=" + itoa(st.EmbedInflight),
				"degraded=" + onOff(st.EmbedDegraded),
			}, w, th, false)
		},
	}
	switch cls {
	case classLandscape:
		cols := rowColWidths(width, 1, 5)
		vs := make([]string, 5)
		for i := range cards {
			vs[i] = cards[i](cols[i])
		}
		*lines = append(*lines, strings.Split(FlexRow(width, 1, vs...), "\n")...)
	case classPortrait:
		// 3 + 2 wrap.
		cols3 := rowColWidths(width, 1, 3)
		top := make([]string, 3)
		for i := 0; i < 3; i++ {
			top[i] = cards[i](cols3[i])
		}
		*lines = append(*lines, strings.Split(FlexRow(width, 1, top...), "\n")...)
		cols2 := rowColWidths(width, 1, 2)
		bot := []string{cards[3](cols2[0]), cards[4](cols2[1])}
		*lines = append(*lines, strings.Split(FlexRow(width, 1, bot...), "\n")...)
	default: // mobile: stacked at width-2
		w := width - 2
		if w < 8 {
			w = width
		}
		for _, mk := range cards {
			*lines = append(*lines, strings.Split(mk(w), "\n")...)
		}
	}
}

// addAgentsTabLocked renders the AGENTS tab per breakpoint: 2x2 core grid +
// 3-col aux row (landscape), stacked 2-col pairs (portrait), all panes stacked
// at width-2 (mobile).
func (c *Console) addAgentsTabLocked(lines *[]string, th Theme, cls viewportClass, width int) {
	pane := func(aid AgentID) []string {
		ls := c.agents.PaneLines(aid, 4)
		if len(ls) == 0 {
			return []string{"(idle)"}
		}
		return ls
	}
	mkCard := func(aid AgentID, w int) string {
		return renderCard(string(aid), pane(aid), w, th, true)
	}
	addRow := func(ids ...AgentID) {
		cols := rowColWidths(width, 1, len(ids))
		vs := make([]string, len(ids))
		for i, id := range ids {
			vs[i] = mkCard(id, cols[i])
		}
		*lines = append(*lines, strings.Split(FlexRow(width, 1, vs...), "\n")...)
	}
	switch cls {
	case classLandscape:
		addRow(AgentResearch, AgentVerifier)            // 2x2 core grid
		addRow(AgentCommunicator, AgentUnderwriter)     // ...
		addRow(AgentFeeds, AgentEmbedder, AgentCopilot) // 3-col aux row
	case classPortrait:
		addRow(AgentResearch, AgentVerifier)
		addRow(AgentCommunicator, AgentUnderwriter)
		addRow(AgentFeeds, AgentEmbedder)
		addRow(AgentCopilot)
	default:
		w := width - 2
		if w < 8 {
			w = width
		}
		for _, aid := range []AgentID{AgentResearch, AgentVerifier, AgentCommunicator,
			AgentUnderwriter, AgentFeeds, AgentEmbedder, AgentCopilot} {
			*lines = append(*lines, strings.Split(mkCard(aid, w), "\n")...)
		}
	}
}

// addCalibrationTabLocked renders the CALIBRATION tab: 2-col cards with ASCII
// threshold bars (landscape), 1-col full-width cards (portrait/mobile).
func (c *Console) addCalibrationTabLocked(lines *[]string, th Theme, cls viewportClass, width int) {
	lanes := c.cal.Lanes()
	full := width
	if cls == classMobile {
		full = width - 2
		if full < 8 {
			full = width
		}
	}
	if len(lanes) == 0 {
		*lines = append(*lines, strings.Split(renderCard("CALIBRATION",
			[]string{"(no calibration lanes yet — forward-settled n=0)"}, full, th, true), "\n")...)
		return
	}
	cardFor := func(m calib.LaneMetrics, w int) string {
		barW := 8
		if w < 34 {
			barW = 4
		}
		body := []string{
			fmt.Sprintf("n=%d tier=%s", m.ForwardN, orDash(m.Tier)),
			fmt.Sprintf("ECE   %.4f %s <=%.2f", m.ECE, thresholdBar(m.ECE, eceThreshold, barW), eceThreshold),
			fmt.Sprintf("Brier %.4f %s <=%.2f", m.Brier, thresholdBar(m.Brier, brierThreshold, barW), brierThreshold),
			fmt.Sprintf("ROI   %.4f · %s", m.CapitalWeightedROI, orDash(m.PolicyState)),
		}
		if m.MemorySeeded {
			body = append(body, fmt.Sprintf("MEMORY-SEEDED base=%.2f n=%d", m.PriorBaseRate, m.PriorN))
		}
		if m.Frozen && m.FreezeReason != "" {
			body = append(body, "frozen: "+m.FreezeReason)
		}
		return renderCard(m.Domain, body, w, th, true)
	}
	if cls == classLandscape {
		cols := rowColWidths(width, 1, 2)
		for i := 0; i < len(lanes); i += 2 {
			if i+1 < len(lanes) {
				row := FlexRow(width, 1, cardFor(lanes[i], cols[0]), cardFor(lanes[i+1], cols[1]))
				*lines = append(*lines, strings.Split(row, "\n")...)
			} else {
				*lines = append(*lines, strings.Split(cardFor(lanes[i], full), "\n")...)
			}
		}
		return
	}
	for _, m := range lanes {
		*lines = append(*lines, strings.Split(cardFor(m, full), "\n")...)
	}
}

// clampBodyLocked renders the fixed-width legacy tab bodies (CONSOLE, MEMORY,
// STATUS, TRADES) clamped to the available width.
func (c *Console) clampBodyLocked(st Status, tele TelemetrySnapshot, cls viewportClass, width int) string {
	var body string
	switch c.tab {
	case TabConsole:
		body = c.renderConsole()
	case TabMemory:
		mem := c.mem.RenderWithCounts(tele.Hypotheses, tele.Reflections)
		calLines := telemetryLines(TelemetrySnapshot{Calibration: tele.Calibration})
		body = insertInsideBox(mem, calLines)
	case TabStatus:
		body = Render(st)
	case TabTrades:
		body = c.collector.Trades().Render()
	}
	w := width
	if cls == classMobile {
		w = width - 2
		if w < 1 {
			w = width
		}
	}
	return clampWidth(body, w)
}
