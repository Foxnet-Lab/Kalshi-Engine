package tui

// TUI-BT-A §4: theme presets load cleanly and NextTheme cycles deterministically.

import "testing"

func TestThemeSwitching(t *testing.T) {
	names := []string{"foxnet", "tokyo-night", "catppuccin", "high-contrast"}

	// All 4 presets are registered, in deterministic order.
	themes := Themes()
	if len(themes) != 4 {
		t.Fatalf("Themes() = %d presets, want 4", len(themes))
	}
	for i, want := range names {
		if themes[i].Name != want {
			t.Fatalf("Themes()[%d].Name = %q, want %q", i, themes[i].Name, want)
		}
	}
	if got := ThemeNames(); len(got) != 4 || got[0] != "foxnet" || got[3] != "high-contrast" {
		t.Fatalf("ThemeNames() = %v", got)
	}

	// Every preset loads cleanly with every semantic token populated.
	for _, want := range names {
		th := ThemeByName(want)
		if th.Name != want {
			t.Fatalf("ThemeByName(%q).Name = %q", want, th.Name)
		}
		tokens := map[string][2]string{
			"Bg": {th.Bg.Light, th.Bg.Dark}, "BgPanel": {th.BgPanel.Light, th.BgPanel.Dark},
			"Border": {th.Border.Light, th.Border.Dark}, "BorderActive": {th.BorderActive.Light, th.BorderActive.Dark},
			"Primary": {th.Primary.Light, th.Primary.Dark}, "Secondary": {th.Secondary.Light, th.Secondary.Dark},
			"Accent": {th.Accent.Light, th.Accent.Dark}, "Text": {th.Text.Light, th.Text.Dark},
			"TextMuted": {th.TextMuted.Light, th.TextMuted.Dark}, "Success": {th.Success.Light, th.Success.Dark},
			"Warning": {th.Warning.Light, th.Warning.Dark}, "Error": {th.Error.Light, th.Error.Dark},
			"Info": {th.Info.Light, th.Info.Dark},
		}
		for tok, v := range tokens {
			if v[0] == "" || v[1] == "" {
				t.Fatalf("theme %q token %s missing a Light/Dark color: %v", want, tok, v)
			}
		}
	}
	// Unknown theme names fall back to the foxnet default.
	if th := ThemeByName("does-not-exist"); th.Name != "foxnet" {
		t.Fatalf("ThemeByName(unknown) = %q, want foxnet fallback", th.Name)
	}
	// foxnet preset tokens match the spec (cyan primary, violet secondary, dark panel).
	fox := ThemeByName("foxnet")
	if fox.Primary.Dark != "#22d3ee" || fox.Secondary.Dark != "#8b5cf6" || fox.BgPanel.Dark != "#0b0f17" {
		t.Fatalf("foxnet palette drift: primary=%s secondary=%s panel=%s", fox.Primary.Dark, fox.Secondary.Dark, fox.BgPanel.Dark)
	}

	// Console defaults to foxnet.
	c := NewConsole("run-theme")
	if got := c.ThemeName(); got != "foxnet" {
		t.Fatalf("default theme = %q, want foxnet", got)
	}
	// Unknown names are rejected and keep the current theme.
	if c.SetTheme("nope") {
		t.Fatal("SetTheme(unknown) must return false")
	}
	if c.ThemeName() != "foxnet" {
		t.Fatalf("theme changed on rejected SetTheme: %q", c.ThemeName())
	}
	// Valid SetTheme switches (case-insensitive) and returns true.
	if !c.SetTheme("tokyo-night") || c.ThemeName() != "tokyo-night" {
		t.Fatalf("SetTheme(tokyo-night) failed: %q", c.ThemeName())
	}
	if !c.SetTheme("Catppuccin") || c.ThemeName() != "catppuccin" {
		t.Fatalf("SetTheme case-insensitive failed: %q", c.ThemeName())
	}

	// NextTheme cycles deterministically from foxnet through all presets and wraps.
	c2 := NewConsole("run-cycle")
	wantCycle := []string{"tokyo-night", "catppuccin", "high-contrast", "foxnet"}
	for pass := 0; pass < 2; pass++ {
		for i, want := range wantCycle {
			if got := c2.NextTheme(); got != want {
				t.Fatalf("cycle pass %d step %d: NextTheme() = %q, want %q", pass, i, got, want)
			}
			if c2.ThemeName() != want {
				t.Fatalf("ThemeName() = %q after NextTheme -> %q", c2.ThemeName(), want)
			}
		}
	}
}
