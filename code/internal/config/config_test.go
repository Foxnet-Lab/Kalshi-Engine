package config

// M2-SPEC §1 config tests: §18.1 precedence (CLI > env > file > default),
// unknown-key warnings, and redacted key dump.

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestLoadUnknownKeysWarn(t *testing.T) {
	p := writeConfig(t, `{"config_version":1,"bogus_top":1,"underwriter":{"hourly_budget":3}}`)
	f, err := Load(p)
	if err != nil {
		t.Fatal(err)
	}
	if f.UW.HourlyBudget != 3 {
		t.Fatalf("hourly budget = %d, want 3", f.UW.HourlyBudget)
	}
	if len(f.Warnings) == 0 || !strings.Contains(f.Warnings[0], "bogus_top") {
		t.Fatalf("unknown key warning missing: %+v", f.Warnings)
	}
}

func TestLoadMissingFileDefaults(t *testing.T) {
	f, err := Load(filepath.Join(t.TempDir(), "nope.json"))
	if err != nil {
		t.Fatal(err)
	}
	r := f.Resolve(map[string]string{}, CLIOverrides{})
	if r.UWHourlyBudget != 5 || r.UWTimeout != 10*time.Second {
		t.Fatalf("defaults wrong: budget=%d timeout=%v", r.UWHourlyBudget, r.UWTimeout)
	}
	if r.Models.Primary != "" || r.Models.CooldownS != 300 {
		t.Fatalf("model defaults wrong: %+v", r.Models)
	}
}

func TestResolvePrecedenceAndRedaction(t *testing.T) {
	p := writeConfig(t, `{
		"config_version": 1,
		"tier": "basic",
		"models": {"primary":"cfg-prim","ladder":["a","b"],"cooldown_s":120},
		"underwriter": {"hourly_budget":3,"timeout_s":20},
		"feeds": {"weather.venue":{"kind":"openmeteo","interval_s":900}},
		"domains": {"sports.nfl":{"feeds":["nfl.injuries","nfl.pbp"],"label_source":"league.pbp"}}
	}`)
	f, err := Load(p)
	if err != nil {
		t.Fatal(err)
	}
	env := map[string]string{
		"KALSHI_MODEL_PRIMARY": "env-prim",
		"KALSHI_UW_TIMEOUT":    "5s",
	}
	cli := CLIOverrides{HourlyBudget: 7, UWTimeout: 2 * time.Second, Tier: "expert"}
	r := f.Resolve(env, cli)

	// CLI wins over env/file for the underwriter.
	if r.UWHourlyBudget != 7 {
		t.Fatalf("hourly budget = %d, want 7 (CLI)", r.UWHourlyBudget)
	}
	if r.UWTimeout != 2*time.Second {
		t.Fatalf("uw timeout = %v, want 2s (CLI > env > file)", r.UWTimeout)
	}
	// env wins over file for models.primary; file supplies the rest.
	if r.Models.Primary != "env-prim" {
		t.Fatalf("primary = %q, want env-prim", r.Models.Primary)
	}
	if len(r.Models.Ladder) != 2 || r.Models.Ladder[0] != "a" || r.Models.CooldownS != 120 {
		t.Fatalf("models = %+v", r.Models)
	}
	if r.Tier != "expert" {
		t.Fatalf("tier = %q, want expert (CLI)", r.Tier)
	}
	// domains + feeds from the file.
	if got := r.Domains["sports.nfl"].Feeds; len(got) != 2 || got[1] != "nfl.pbp" {
		t.Fatalf("domain feeds = %v", got)
	}
	if r.Feeds["weather.venue"].IntervalS != 900 || r.Feeds["weather.venue"].Kind != "openmeteo" {
		t.Fatalf("feed cfg = %+v", r.Feeds["weather.venue"])
	}

	// Redacted key dump: resolvable, no secret-shaped values, no credentials.
	kv := r.KeyValues()
	if kv["underwriter.hourly_budget"] != "7" {
		t.Fatalf("dump hourly_budget = %q", kv["underwriter.hourly_budget"])
	}
	for k, v := range kv {
		lk := strings.ToLower(k)
		if strings.Contains(lk, "key") || strings.Contains(lk, "secret") || strings.Contains(lk, "pem") || strings.Contains(lk, "credential") {
			t.Fatalf("dump leaked secret-shaped key %q=%q", k, v)
		}
	}
	raw, _ := json.Marshal(kv)
	if !strings.Contains(string(raw), "env-prim") {
		t.Fatalf("dump missing resolved model: %s", raw)
	}
	// No CLI/env overrides at all -> defaults survive.
	r2 := (&File{ConfigVersion: 1}).Resolve(nil, CLIOverrides{})
	if r2.UWHourlyBudget != 5 || r2.UWTimeout != 10*time.Second {
		t.Fatalf("empty resolve defaults wrong: %+v", r2)
	}
}
