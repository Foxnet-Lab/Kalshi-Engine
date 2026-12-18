package tui

// TUI-BT-B: Bubble Tea interactive program wrapping the multitab *Console.
//
// Launch via NewProgram (alt-screen + mouse cell motion, context-cancelable so
// a SIGTERM shuts the TUI down quiescently). The model:
//   - adapts to tea.WindowSizeMsg by pushing the size into Console.SetSize and
//     resizing the bubbles viewport immediately,
//   - routes mouse left-clicks on the tab bar through Console.TabAt and wheel
//     events to viewport scrolling (3 lines/tick),
//   - handles the full navigation keymap (digits 1-6, tab/shift+tab, j/k/arrows/
//     pgup/pgdn/g/G, t theme cycle, / search-or-prompt with a textinput, esc,
//     ? centered help overlay, q/Ctrl+C clean quit),
//   - redraws on a 100ms tea.Tick that re-renders the console WITHOUT blocking
//     the audit bus (the console is a pure reducer + renderer), preserving the
//     scroll offset and auto-following the tail only when already at the bottom
//     (OpenCode pattern).

import (
	"context"
	"fmt"
	"time"

	"github.com/charmbracelet/bubbles/textinput"
	"github.com/charmbracelet/bubbles/viewport"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
)

// refreshInterval is the non-blocking redraw cadence.
const refreshInterval = 100 * time.Millisecond

// wheelLines is the viewport scroll step per mouse wheel tick.
const wheelLines = 3

// focusMode is the active textinput overlay.
type focusMode int

const (
	focusNone   focusMode = iota
	focusPrompt           // CONSOLE tab: copilot prompt
	focusFilter           // AGENTS tab: correlation_id filter
)

// Model is the Bubble Tea interactive model wrapping a *Console.
type Model struct {
	console *Console

	viewport viewport.Model
	width    int
	height   int
	ready    bool

	themeName string // active theme name (refreshed each render; for hint bar)
	helpOpen  bool   // centered keybinding help overlay
	focus     focusMode

	prompt textinput.Model // CONSOLE copilot prompt (submit is post-BT-B)
	filter textinput.Model // AGENTS correlation_id filter

	quit    bool     // set when q/Ctrl+C requested (telegraphs tea.Quit to tests)
	lastTab TabIndex // last tab selected via mouse press (test visibility)
}

// refreshMsg kicks one non-blocking console re-render.
type refreshMsg time.Time

// NewProgram launches the interactive Bubble Tea session bound to ctx. The
// program exits on a system signal (ctx done — clean SIGTERM shutdown) or when
// the operator quits (q / Ctrl+C). Alt-screen + mouse cell motion are enabled;
// the terminal is restored by Bubble Tea on exit.
func NewProgram(ctx context.Context, c *Console) *tea.Program {
	return tea.NewProgram(
		NewModel(c),
		tea.WithAltScreen(),
		tea.WithMouseCellMotion(),
		tea.WithContext(ctx),
	)
}

// NewModel builds the interactive model (tests construct it directly).
func NewModel(c *Console) Model {
	if c == nil {
		c = NewConsole("")
	}
	m := Model{
		console:   c,
		themeName: c.ThemeName(),
		prompt:    textinput.New(),
		filter:    textinput.New(),
	}
	m.prompt.Placeholder = "ask the copilot… (Enter submits, Esc cancels)"
	m.filter.Placeholder = "corr filter"
	return m
}

// Init returns the initial commands: the non-blocking redraw ticker + blink.
func (m Model) Init() tea.Cmd {
	return tea.Batch(refreshCmd(), textinput.Blink)
}

// refreshCmd schedules the next 100ms console re-render.
func refreshCmd() tea.Cmd {
	return tea.Tick(refreshInterval, func(t time.Time) tea.Msg { return refreshMsg(t) })
}

// refresh re-renders the console content into the viewport, preserving the
// scroll offset and auto-following the tail only when the user is already at
// the bottom (or an input overlay is active, so the input row stays visible).
func (m Model) refresh() Model {
	if m.console == nil {
		return m
	}
	atBottom := m.viewport.AtBottom()
	m.viewport.SetContent(m.console.Render())
	if atBottom || m.focus != focusNone {
		m.viewport.GotoBottom()
	}
	m.themeName = m.console.ThemeName()
	return m
}

// Update implements tea.Model.
func (m Model) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		return m.updateSize(msg)
	case refreshMsg:
		return m.refresh(), refreshCmd()
	case tea.KeyMsg:
		if m.focus != focusNone {
			return m.updateInput(msg)
		}
		return m.updateKey(msg)
	case tea.MouseMsg:
		return m.updateMouse(msg)
	}
	return m, nil
}

// updateSize handles adaptive resize: Console.SetSize + viewport resize.
func (m Model) updateSize(msg tea.WindowSizeMsg) (tea.Model, tea.Cmd) {
	w, h := msg.Width, msg.Height
	if w < 20 {
		w = 20
	}
	if h < 8 {
		h = 8
	}
	m.width, m.height = w, h
	m.console.SetSize(w, h)
	// Bottom row is reserved for the hint/input bar.
	if !m.ready {
		m.viewport = viewport.New(w, h-1)
		m.ready = true
	} else {
		m.viewport.Width = w
		m.viewport.Height = h - 1
	}
	return m.refresh(), nil
}

// updateKey handles navigation keys (no input overlay active).
func (m Model) updateKey(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	switch msg.String() {
	case "q", "ctrl+c":
		m.quit = true
		return m, tea.Quit
	case "?", "0":
		m.helpOpen = !m.helpOpen
		return m, nil
	case "esc":
		if m.helpOpen {
			m.helpOpen = false
		}
		return m, nil
	case "t":
		m.themeName = m.console.NextTheme()
		return m.refresh(), nil
	case "1", "2", "3", "4", "5", "6":
		m.console.SetTab(TabIndex(msg.String()[0] - '1'))
		return m.refresh(), nil
	case "tab":
		m.console.NextTab()
		return m.refresh(), nil
	case "shift+tab":
		m.console.PrevTab()
		return m.refresh(), nil
	case "/":
		switch m.console.Tab() {
		case TabAgents:
			m.focus = focusFilter
			m.filter.Focus()
		case TabConsole:
			m.focus = focusPrompt
			m.prompt.Focus()
		default:
			return m, nil // "/" is a no-op outside CONSOLE/AGENTS
		}
		return m.refresh(), textinput.Blink
	}
	// Scroll-only keys: never refresh (the viewport content is unchanged), so
	// the scroll offset is preserved exactly.
	switch msg.String() {
	case "j", "down":
		m.viewport.LineDown(1)
	case "k", "up":
		m.viewport.LineUp(1)
	case "pgdown", " ":
		m.viewport.LineDown(m.height / 2)
	case "pgup":
		m.viewport.LineUp(m.height / 2)
	case "g":
		m.viewport.GotoTop()
	case "G":
		m.viewport.GotoBottom()
	}
	return m, nil
}

// updateInput forwards keys to the active textinput (/ prompt or corr filter).
func (m Model) updateInput(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	switch msg.String() {
	case "esc":
		m.dropInput()
		return m.refresh(), nil
	case "enter":
		if m.focus == focusFilter {
			// Commit the corr filter: unfocus but keep the typed filter active
			// on the AGENTS pane. Esc (below) is the only way to clear it.
			m.focus = focusNone
			m.filter.Blur()
			return m.refresh(), nil
		}
		// TUI-BT-B: CONSOLE prompt capture only — submission over the copilot
		// socket is post-BT-B. Unfocus and clear.
		m.dropInput()
		return m.refresh(), nil
	}
	var cmd tea.Cmd
	if m.focus == focusPrompt {
		m.prompt, cmd = m.prompt.Update(msg)
		return m, cmd
	}
	m.filter, cmd = m.filter.Update(msg)
	// Live corr filter on the AGENTS pane (same package: no extra seam).
	if m.console != nil && m.console.agents != nil {
		m.console.agents.Filter(m.filter.Value())
	}
	return m.refresh(), cmd
}

// dropInput unfocuses + clears any active input overlay.
func (m *Model) dropInput() {
	m.focus = focusNone
	m.prompt.Blur()
	m.prompt.SetValue("")
	m.filter.Blur()
	m.filter.SetValue("")
	if m.console != nil && m.console.agents != nil {
		m.console.agents.Filter("")
	}
}

// updateMouse handles tab-bar clicks + wheel scrolling (mouse & touch).
func (m Model) updateMouse(msg tea.MouseMsg) (tea.Model, tea.Cmd) {
	switch {
	case msg.Action == tea.MouseActionPress && msg.Button == tea.MouseButtonLeft:
		// Convert the screen row to console-content space (viewport may be
		// scrolled); the tab bar lives near the top of the rendered frame.
		y := msg.Y + m.viewport.YOffset
		if m.console != nil {
			if tab, ok := m.console.TabAt(msg.X, y); ok {
				m.console.SetTab(tab)
				m.lastTab = tab
			}
		}
	case msg.Button == tea.MouseButtonWheelUp:
		m.viewport.LineUp(wheelLines)
		return m, nil // scroll only: no content re-render, offset preserved
	case msg.Button == tea.MouseButtonWheelDown:
		m.viewport.LineDown(wheelLines)
		return m, nil // scroll only: no content re-render, offset preserved
	}
	return m.refresh(), nil
}

// View implements tea.Model.
func (m Model) View() string {
	if !m.ready || m.console == nil || m.width <= 0 || m.height <= 0 {
		return ""
	}
	if m.helpOpen {
		return m.helpOverlay()
	}
	body := m.viewport.View()
	body = lipgloss.Place(m.width, m.height-1, lipgloss.Top, lipgloss.Left, body)
	return body + "\n" + m.bottomBar()
}

// bottomBar renders the reserved bottom row: the active input overlay or the
// keybinding/theme hint bar. Never wider than m.width (ANSI-aware clamp).
func (m Model) bottomBar() string {
	th := m.console.Theme()
	var line string
	switch m.focus {
	case focusPrompt:
		line = "prompt> " + m.prompt.View()
	case focusFilter:
		line = "corr> " + m.filter.View()
	default:
		line = fmt.Sprintf("1-6 tabs · Tab cycle · j/k scroll · t theme(%s) · / search · ? help · q quit", m.themeName)
	}
	return lipgloss.NewStyle().MaxWidth(m.width).Foreground(th.Text).Render(line)
}

// helpOverlay is the centered keybinding help box (covers the whole screen).
func (m Model) helpOverlay() string {
	th := m.console.Theme()
	const helpText = `KALSHI ENGINE · TUI KEYS

1-6        jump to tab (CONSOLE MEMORY AGENTS STATUS TRADES CALIBRATION)
Tab        next tab · Shift+Tab previous tab
j / k      scroll down / up · ↑/↓ arrows · PgUp/PgDn · Space page · g/G top/bottom
mouse      click a tab to switch · wheel scrolls 3 lines
t          cycle theme (foxnet → tokyo-night → catppuccin → high-contrast)
/          CONSOLE: copilot prompt · AGENTS: corr filter (Esc clears)
?          toggle this help · 0 also toggles help
q / Ctrl+C quit (restores terminal; engine shuts down cleanly)`
	box := lipgloss.NewStyle().
		Border(lipgloss.RoundedBorder()).
		BorderForeground(th.Primary).
		Foreground(th.Text).
		Padding(1, 2).
		MaxWidth(m.width - 4).
		Render(helpText)
	return lipgloss.Place(m.width, m.height, lipgloss.Center, lipgloss.Center, box)
}
