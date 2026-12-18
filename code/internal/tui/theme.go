package tui

// TUI-BT-A §1: OpenCode-inspired semantic theme system. Every token is a
// lipgloss.AdaptiveColor (Light/Dark) so the console reads well on dark
// terminals, light terminals, and bright mobile screens (high-contrast preset
// is pure ANSI-16). The legacy Render() path stays byte-compatible; the
// adaptive RenderAt()/SetSize() layout consumes these tokens.

import (
	"strings"

	"github.com/charmbracelet/lipgloss"
)

// Theme is the semantic color token set.
type Theme struct {
	Name         string
	Bg           lipgloss.AdaptiveColor
	BgPanel      lipgloss.AdaptiveColor
	Border       lipgloss.AdaptiveColor
	BorderActive lipgloss.AdaptiveColor
	Primary      lipgloss.AdaptiveColor
	Secondary    lipgloss.AdaptiveColor
	Accent       lipgloss.AdaptiveColor
	Text         lipgloss.AdaptiveColor
	TextMuted    lipgloss.AdaptiveColor
	Success      lipgloss.AdaptiveColor
	Warning      lipgloss.AdaptiveColor
	Error        lipgloss.AdaptiveColor
	Info         lipgloss.AdaptiveColor
}

func ac(light, dark string) lipgloss.AdaptiveColor {
	return lipgloss.AdaptiveColor{Light: light, Dark: dark}
}

// foxnetTheme is the default: cyan primary, violet secondary, deep-navy panel.
var foxnetTheme = Theme{
	Name:         "foxnet",
	Bg:           ac("#f8fafc", "#06090f"),
	BgPanel:      ac("#f1f5f9", "#0b0f17"),
	Border:       ac("#cbd5e1", "#1f2937"),
	BorderActive: ac("#0891b2", "#22d3ee"),
	Primary:      ac("#0891b2", "#22d3ee"), // cyan
	Secondary:    ac("#7c3aed", "#8b5cf6"), // violet
	Accent:       ac("#db2777", "#f472b6"),
	Text:         ac("#0f172a", "#e5e7eb"),
	TextMuted:    ac("#64748b", "#6b7280"),
	Success:      ac("#16a34a", "#22c55e"),
	Warning:      ac("#d97706", "#f59e0b"),
	Error:        ac("#dc2626", "#ef4444"),
	Info:         ac("#0284c7", "#38bdf8"),
}

// tokyoNightTheme: Tokyo Night palette.
var tokyoNightTheme = Theme{
	Name:         "tokyo-night",
	Bg:           ac("#f5f6fa", "#1a1b26"),
	BgPanel:      ac("#eceef5", "#24283b"),
	Border:       ac("#9aa5ce", "#3b4261"),
	BorderActive: ac("#3d59a1", "#7aa2f7"),
	Primary:      ac("#34548a", "#7aa2f7"),
	Secondary:    ac("#5a4a78", "#bb9af7"),
	Accent:       ac("#b15c00", "#ff9e64"),
	Text:         ac("#1a1b26", "#c0caf5"),
	TextMuted:    ac("#565f89", "#565f89"),
	Success:      ac("#33635c", "#9ece6a"),
	Warning:      ac("#8c6c3e", "#e0af68"),
	Error:        ac("#8c4351", "#f7768e"),
	Info:         ac("#0f4b6e", "#7dcfff"),
}

// catppuccinTheme: Catppuccin Mocha (dark) / Latte-leaning light tokens.
var catppuccinTheme = Theme{
	Name:         "catppuccin",
	Bg:           ac("#eff1f5", "#1e1e2e"),
	BgPanel:      ac("#e6e9ef", "#181825"),
	Border:       ac("#bcc0cc", "#45475a"),
	BorderActive: ac("#7287fd", "#b4befe"),
	Primary:      ac("#8839ef", "#cba6f7"),
	Secondary:    ac("#1e66f5", "#89b4fa"),
	Accent:       ac("#ea76cb", "#f5c2e7"),
	Text:         ac("#4c4f69", "#cdd6f4"),
	TextMuted:    ac("#6c6f85", "#a6adc8"),
	Success:      ac("#40a02b", "#a6e3a1"),
	Warning:      ac("#df8e1d", "#f9e2af"),
	Error:        ac("#d20f39", "#f38ba8"),
	Info:         ac("#209fb5", "#89dceb"),
}

// highContrastTheme: ANSI-16 only (bright mobile screens, no 24-bit trust).
var highContrastTheme = Theme{
	Name:         "high-contrast",
	Bg:           ac("15", "0"),
	BgPanel:      ac("15", "0"),
	Border:       ac("8", "8"),
	BorderActive: ac("0", "15"),
	Primary:      ac("6", "14"), // cyan
	Secondary:    ac("5", "13"), // magenta
	Accent:       ac("1", "9"),  // red
	Text:         ac("0", "15"),
	TextMuted:    ac("8", "7"),
	Success:      ac("2", "10"),
	Warning:      ac("3", "11"),
	Error:        ac("1", "9"),
	Info:         ac("6", "14"),
}

// builtinThemes is the deterministic preset order (foxnet default first).
var builtinThemes = []Theme{foxnetTheme, tokyoNightTheme, catppuccinTheme, highContrastTheme}

// Themes returns a copy of the built-in presets in deterministic order.
func Themes() []Theme {
	out := make([]Theme, len(builtinThemes))
	copy(out, builtinThemes)
	return out
}

// ThemeNames returns the preset names in Themes() order.
func ThemeNames() []string {
	out := make([]string, 0, len(builtinThemes))
	for _, t := range builtinThemes {
		out = append(out, t.Name)
	}
	return out
}

// ThemeByName resolves a preset case-insensitively; unknown names fall back to
// the default foxnet theme.
func ThemeByName(name string) Theme {
	n := strings.ToLower(strings.TrimSpace(name))
	for _, t := range builtinThemes {
		if strings.ToLower(t.Name) == n {
			return t
		}
	}
	return foxnetTheme
}

// themeExists reports whether a preset name resolves to a built-in theme.
func themeExists(name string) bool {
	n := strings.ToLower(strings.TrimSpace(name))
	for _, t := range builtinThemes {
		if strings.ToLower(t.Name) == n {
			return true
		}
	}
	return false
}

// SetTheme switches the console theme. Returns false (keeping the current
// theme) when the name is not a built-in preset.
func (c *Console) SetTheme(name string) bool {
	if !themeExists(name) {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.theme = ThemeByName(name)
	c.themeName = c.theme.Name
	return true
}

// NextTheme cycles to the next preset (Themes() order, wraps) and returns the
// new theme name.
func (c *Console) NextTheme() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	cur := strings.ToLower(c.themeName)
	idx := 0
	for i, t := range builtinThemes {
		if strings.ToLower(t.Name) == cur {
			idx = (i + 1) % len(builtinThemes)
			break
		}
	}
	c.theme = builtinThemes[idx]
	c.themeName = c.theme.Name
	return c.themeName
}

// ThemeName returns the active theme's name.
func (c *Console) ThemeName() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.themeName == "" {
		return foxnetTheme.Name
	}
	return c.themeName
}

// Theme returns the active semantic theme (thread-safe).
func (c *Console) Theme() Theme {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.themeLocked()
}

// themeLocked returns the active theme (c.mu held).
func (c *Console) themeLocked() Theme {
	if c.theme.Name == "" {
		return foxnetTheme
	}
	return c.theme
}
