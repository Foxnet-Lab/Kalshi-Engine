package tui

// TUI-BT-B app_test.go: unit tests for the Bubble Tea Model.Update directly
// (no TTY required — the tea.Program is only used for real terminal I/O).

import (
	"context"
	"fmt"
	"strings"
	"testing"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
)

// TestModelWindowResize: WindowSizeMsg drives Console.SetSize + an immediate
// viewport resize at all three breakpoints, and the rendered frame never
// overflows the requested width.
func TestModelWindowResize(t *testing.T) {
	c := NewConsole("test-run")
	m := NewModel(c)

	sizes := []tea.WindowSizeMsg{
		{Width: 140, Height: 42},
		{Width: 90, Height: 50},
		{Width: 52, Height: 36},
	}
	for _, s := range sizes {
		mm, _ := m.Update(s)
		m = mm.(Model)
		if !m.ready {
			t.Fatalf("model not ready after resize %dx%d", s.Width, s.Height)
		}
		if m.width != s.Width || m.height != s.Height {
			t.Fatalf("model size = %dx%d, want %dx%d", m.width, m.height, s.Width, s.Height)
		}
		if m.viewport.Width != s.Width || m.viewport.Height != s.Height-1 {
			t.Fatalf("viewport = %dx%d, want %dx%d", m.viewport.Width, m.viewport.Height, s.Width, s.Height-1)
		}
		if c.width != s.Width || c.height != s.Height {
			t.Fatalf("console size = %dx%d, want %dx%d", c.width, c.height, s.Width, s.Height)
		}
		// No horizontal overflow on any rendered line.
		for _, line := range strings.Split(m.View(), "\n") {
			if w := lipgloss.Width(line); w > s.Width {
				t.Fatalf("%dx%d: rendered line width %d > %d: %q", s.Width, s.Height, w, s.Width, line)
			}
		}
	}

	// Tiny / zero sizes are clamped, never panic.
	m.Update(tea.WindowSizeMsg{Width: 0, Height: 0})
}

// resized resizes a fresh model to 140x42 and returns it with the console.
func resized(t *testing.T) (Model, *Console) {
	t.Helper()
	c := NewConsole("test-run")
	m := NewModel(c)
	mm, _ := m.Update(tea.WindowSizeMsg{Width: 140, Height: 42})
	return mm.(Model), c
}

// TestModelDigitAndCycleKeys: 1-6 jump to tabs; tab / shift+tab cycle.
func TestModelDigitAndCycleKeys(t *testing.T) {
	m, c := resized(t)
	for i := 0; i < 6; i++ {
		mm, _ := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(string(rune('1' + i)))})
		m = mm.(Model)
		if got := c.Tab(); got != TabIndex(i) {
			t.Fatalf("digit %d -> tab %v, want %v", i+1, got, TabIndex(i))
		}
	}
	// tab cycles forward (wrap), shift+tab cycles backward.
	start := c.Tab()
	mm, _ := m.Update(tea.KeyMsg{Type: tea.KeyTab})
	m = mm.(Model)
	if got := c.Tab(); got != TabIndex((int(start)+1)%6) {
		t.Fatalf("tab from %v -> %v, want %v", start, got, TabIndex((int(start)+1)%6))
	}
	mm, _ = m.Update(tea.KeyMsg{Type: tea.KeyShiftTab})
	m = mm.(Model)
	if got := c.Tab(); got != start {
		t.Fatalf("shift+tab should return to %v, got %v", start, got)
	}
}

// TestModelThemeCycle: t cycles foxnet -> tokyo-night -> catppuccin ->
// high-contrast -> foxnet.
func TestModelThemeCycle(t *testing.T) {
	m, c := resized(t)
	want := []string{"tokyo-night", "catppuccin", "high-contrast", "foxnet"}
	for _, name := range want {
		mm, _ := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("t")})
		m = mm.(Model)
		if m.themeName != name {
			t.Fatalf("theme after t = %q, want %q", m.themeName, name)
		}
		if c.ThemeName() != name {
			t.Fatalf("console theme = %q, want %q", c.ThemeName(), name)
		}
	}
}

// TestModelHelpAndQuit: ? toggles the centered help overlay; q / Ctrl+C
// request a clean quit.
func TestModelHelpAndQuit(t *testing.T) {
	m, _ := resized(t)
	mm, _ := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("?")})
	m = mm.(Model)
	if !m.helpOpen {
		t.Fatal("? did not open the help overlay")
	}
	if !strings.Contains(m.View(), "TUI KEYS") {
		t.Fatalf("help overlay missing from View: %.120q", m.View())
	}
	lines := strings.Split(m.View(), "\n")
	for _, line := range lines {
		if lipgloss.Width(line) > m.width {
			t.Fatalf("help line width %d > %d: %q", lipgloss.Width(line), m.width, line)
		}
	}
	// ? again closes; q quits; ctrl+c quits.
	mm, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("?")})
	m = mm.(Model)
	if m.helpOpen {
		t.Fatal("second ? did not close the help overlay")
	}
	mm, cmd := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("q")})
	m = mm.(Model)
	if !m.quit || cmd == nil {
		t.Fatal("q did not request quit")
	}
	mm, cmd = m.Update(tea.KeyMsg{Type: tea.KeyCtrlC})
	m = mm.(Model)
	if !m.quit || cmd == nil {
		t.Fatal("ctrl+c did not request quit")
	}
	// 0 also toggles help (legacy parity).
	mm, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("0")})
	m = mm.(Model)
	if !m.helpOpen {
		t.Fatal("0 did not toggle the help overlay")
	}
}

// TestModelMouseTabClick: a left press on a recorded tab-bar cell switches the
// tab; presses outside the tab bar are ignored.
func TestModelMouseTabClick(t *testing.T) {
	m, c := resized(t)
	// Render once so tabHits are recorded for the current tab-bar layout.
	m = m.refresh()
	if len(c.tabHits) == 0 {
		t.Fatal("no tab hits recorded after render")
	}
	hit := c.tabHits[1] // e.g. MEMORY
	mm, _ := m.Update(tea.MouseMsg{
		X: (hit.x0 + hit.x1) / 2, Y: hit.y,
		Action: tea.MouseActionPress, Button: tea.MouseButtonLeft,
	})
	m = mm.(Model)
	if c.Tab() != hit.tab {
		t.Fatalf("click on tab %v -> active %v", hit.tab, c.Tab())
	}
	if m.lastTab != hit.tab {
		t.Fatalf("lastTab = %v, want %v", m.lastTab, hit.tab)
	}
	// Out-of-range press changes nothing.
	before := c.Tab()
	mm, _ = m.Update(tea.MouseMsg{
		X: c.width + 5, Y: c.height + 5,
		Action: tea.MouseActionPress, Button: tea.MouseButtonLeft,
	})
	m = mm.(Model)
	if c.Tab() != before {
		t.Fatalf("out-of-range click changed tab to %v", c.Tab())
	}
}

// TestModelMouseWheel: wheel down/up adjust the viewport offset by 3 lines per
// tick on scrollable content.
func TestModelMouseWheel(t *testing.T) {
	m, _ := resized(t)
	// Seed tall content so the viewport can actually scroll.
	m.viewport.SetContent(strings.Repeat("line of content\n", 400))
	if m.viewport.YOffset != 0 {
		t.Fatalf("initial offset = %d, want 0", m.viewport.YOffset)
	}
	mm, _ := m.Update(tea.MouseMsg{X: 5, Y: 5, Action: tea.MouseActionPress, Button: tea.MouseButtonWheelDown})
	m = mm.(Model)
	if got := m.viewport.YOffset; got != wheelLines {
		t.Fatalf("wheel down offset = %d, want %d", got, wheelLines)
	}
	mm, _ = m.Update(tea.MouseMsg{X: 5, Y: 5, Action: tea.MouseActionPress, Button: tea.MouseButtonWheelDown})
	m = mm.(Model)
	if got := m.viewport.YOffset; got != 2*wheelLines {
		t.Fatalf("wheel down x2 offset = %d, want %d", got, 2*wheelLines)
	}
	mm, _ = m.Update(tea.MouseMsg{X: 5, Y: 5, Action: tea.MouseActionPress, Button: tea.MouseButtonWheelUp})
	m = mm.(Model)
	if got := m.viewport.YOffset; got != wheelLines {
		t.Fatalf("wheel up offset = %d, want %d", got, wheelLines)
	}
}

// WIRE-B: CONSOLE prompt dispatch — no handler = local echo/no-op; with a
// handler the reply is rendered asynchronously; handler failures degrade.

func TestModelPromptLocalEchoNoOp(t *testing.T) {
	c := NewConsole("test")
	m := NewModel(c) // no options: local echo/no-op (backward compatible)
	mm, _ := m.Update(tea.WindowSizeMsg{Width: 140, Height: 42})
	m = mm.(Model)
	// CONSOLE tab (digit "1") then open the prompt with "/".
	mm, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("1")})
	m = mm.(Model)
	mm, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("/")})
	m = mm.(Model)
	if m.focus != focusPrompt {
		t.Fatal("/ on CONSOLE did not focus the prompt")
	}
	for _, r := range "hello copilot" {
		mm, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(string(r))})
		m = mm.(Model)
	}
	mm, cmd := m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	m = mm.(Model)
	if cmd != nil {
		t.Fatal("no-op prompt must not dispatch a command")
	}
	if m.focus != focusNone {
		t.Fatalf("enter left focus = %v, want none", m.focus)
	}
	if len(c.conv) == 0 || !strings.Contains(c.conv[0].text, "you> hello copilot") {
		t.Fatalf("user line missing from console: %+v", c.conv)
	}
	for _, l := range c.conv {
		if strings.Contains(l.text, "copilot>") {
			t.Fatalf("no-op prompt produced an assistant line: %q", l.text)
		}
	}
}

func TestModelPromptDispatch(t *testing.T) {
	c := NewConsole("test")
	m := NewModel(c, ModelOptions{OnPrompt: func(_ context.Context, input string) (string, error) {
		return "LLM:" + input, nil
	}})
	mm, _ := m.Update(tea.WindowSizeMsg{Width: 140, Height: 42})
	m = mm.(Model)
	mm, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("1")})
	m = mm.(Model)
	mm, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("/")})
	m = mm.(Model)
	for _, r := range "hi" {
		mm, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(string(r))})
		m = mm.(Model)
	}
	mm, cmd := m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	m = mm.(Model)
	if cmd == nil {
		t.Fatal("prompt dispatch returned no command")
	}
	if !m.prompting {
		t.Fatal("prompt dispatch did not set prompting state")
	}
	// Drive the async handler to completion synchronously.
	msg := cmd()
	mm, _ = m.Update(msg)
	m = mm.(Model)
	if m.prompting {
		t.Fatal("prompting state not cleared after reply")
	}
	foundUser, foundAssistant := false, false
	for _, l := range c.conv {
		if strings.Contains(l.text, "you> hi") {
			foundUser = true
		}
		if strings.Contains(l.text, "copilot> LLM:hi") {
			foundAssistant = true
		}
	}
	if !foundUser || !foundAssistant {
		t.Fatalf("dispatch reply missing from console: %+v", c.conv)
	}
}

func TestModelPromptHandlerError(t *testing.T) {
	c := NewConsole("test")
	m := NewModel(c, ModelOptions{OnPrompt: func(_ context.Context, _ string) (string, error) {
		return "", fmt.Errorf("llm down")
	}})
	mm, _ := m.Update(tea.WindowSizeMsg{Width: 140, Height: 42})
	m = mm.(Model)
	mm, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("1")})
	m = mm.(Model)
	mm, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("/")})
	m = mm.(Model)
	for _, r := range "q?" {
		mm, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(string(r))})
		m = mm.(Model)
	}
	mm, cmd := m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	m = mm.(Model)
	if cmd == nil {
		t.Fatal("expected a prompt command")
	}
	mm, _ = m.Update(cmd())
	m = mm.(Model)
	if m.quit { // q typed into the prompt must NOT quit the TUI
		t.Fatal("prompt text was misrouted as a quit key")
	}
	found := false
	for _, l := range c.conv {
		if strings.Contains(l.text, "copilot unavailable") && strings.Contains(l.text, "llm down") {
			found = true
		}
	}
	if !found {
		t.Fatalf("handler failure did not degrade to unavailable line: %+v", c.conv)
	}
}

// filter (focus drops, filter stays); Esc clears it.
func TestModelCorrFilterEnterPersistsEscClears(t *testing.T) {
	m, c := resized(t)
	// AGENTS tab (index 2 -> digit "3") then open the corr filter with "/".
	mm, _ := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("3")})
	m = mm.(Model)
	if c.Tab() != TabAgents {
		t.Fatalf("tab = %v, want AGENTS", c.Tab())
	}
	mm, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("/")})
	m = mm.(Model)
	if m.focus != focusFilter {
		t.Fatal("/ on AGENTS did not focus the corr filter")
	}
	for _, r := range "c-123" {
		mm, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(string(r))})
		m = mm.(Model)
	}
	if got := c.agents.filterCorr; got != "c-123" {
		t.Fatalf("filter while typing = %q, want c-123", got)
	}
	// Enter: unfocus but keep the filter active.
	mm, _ = m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	m = mm.(Model)
	if m.focus != focusNone {
		t.Fatalf("enter left focus = %v, want none", m.focus)
	}
	if got := c.agents.filterCorr; got != "c-123" {
		t.Fatalf("enter cleared the corr filter: %q", got)
	}
	// Reopen and Esc: clears the filter.
	mm, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("/")})
	m = mm.(Model)
	mm, _ = m.Update(tea.KeyMsg{Type: tea.KeyEsc})
	m = mm.(Model)
	if got := c.agents.filterCorr; got != "" {
		t.Fatalf("esc did not clear the corr filter: %q", got)
	}
	if m.focus != focusNone {
		t.Fatalf("esc left focus = %v, want none", m.focus)
	}
}

// SIM-B (v2.10): TUI playback transport keys — p / [ ] / . drive the optional
// PlaybackController; without one the keys are harmless no-ops.

func TestModelPlaybackKeys(t *testing.T) {
	ctrl := NewPlaybackController(300, PlaybackModeLiveLLM)
	c := NewConsole("test")
	m := NewModel(c, ModelOptions{Playback: ctrl})
	mm, _ := m.Update(tea.WindowSizeMsg{Width: 140, Height: 42})
	m = mm.(Model)

	// Bottom bar shows the sim chip while active.
	if out := m.View(); !strings.Contains(out, "LIVE·LLM") || !strings.Contains(out, "0/300") {
		t.Fatalf("playback chip missing from View: %.300q", out)
	}

	press := func(key string) Model {
		mm, _ := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(key)})
		return mm.(Model)
	}
	m = press("p")
	if s := ctrl.Snapshot(); !s.Paused {
		t.Fatal("p did not pause playback")
	}
	if out := m.View(); !strings.Contains(out, "⏸") {
		t.Fatalf("paused glyph missing: %.200q", out)
	}
	m = press("]")
	if s := ctrl.Snapshot(); s.Speed != 2 {
		t.Fatalf("] speed = %v, want 2", s.Speed)
	}
	m = press("[")
	m = press("[")
	if s := ctrl.Snapshot(); s.Speed != 0.5 {
		t.Fatalf("[/[/ speed = %v, want 0.5", s.Speed)
	}
	m = press(".")
	if s := ctrl.Snapshot(); s.Current != 1 {
		t.Fatalf(". current = %d, want 1", s.Current)
	}
	// Help overlay mentions the playback controls.
	mm, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune("?")})
	m = mm.(Model)
	if !strings.Contains(m.View(), "SIM PLAYBACK") {
		t.Fatalf("help overlay missing SIM PLAYBACK section: %.200q", m.View())
	}
}

func TestModelPlaybackNilSafe(t *testing.T) {
	c := NewConsole("test")
	m := NewModel(c) // no playback controller
	mm, _ := m.Update(tea.WindowSizeMsg{Width: 140, Height: 42})
	m = mm.(Model)
	base := m.View()
	for _, key := range []string{"p", "[", "]", "."} {
		mm, _ := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(key)})
		m = mm.(Model)
	}
	if m.View() != base {
		t.Fatal("playback keys changed the view without a controller")
	}
	if m.playback != nil || m.playState.Active {
		t.Fatal("model acquired playback state without a controller")
	}
}
