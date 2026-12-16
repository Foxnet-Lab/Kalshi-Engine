// Package config implements §18.1–§18.4 configuration: ONE schema-versioned
// config file (~/.kalshi/config.json, overridable with --config), resolved with
// the precedence chain  CLI flag > env var > config file > built-in default.
//
// Secrets discipline (§18.2): credentials are read ONLY from flags/env/config
// `credentials` block — this package never carries them into Resolved, so the
// boot-time audit dump (EvConfigResolved) is redacted by construction (I7).
package config

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// Models is models.{primary,ladder,cooldown_s} (§18.4).
type Models struct {
	Primary   string   `json:"primary"`
	Ladder    []string `json:"ladder"`
	CooldownS int      `json:"cooldown_s"`
}

// DomainCfg is a §16 registry override: domains.<name>.{feeds,embed_features,
// label_source,fact_kinds}.
type DomainCfg struct {
	Feeds         []string `json:"feeds"`
	EmbedFeatures string   `json:"embed_features"`
	LabelSource   string   `json:"label_source"`
	FactKinds     []string `json:"fact_kinds"`
}

// FeedCfg is a feeds.<name>.{kind,interval_s} entry (§18.4).
type FeedCfg struct {
	Kind      string `json:"kind"`
	IntervalS int    `json:"interval_s"`
}

// UW is the §10 underwriter block (CLI flags win over it).
type UW struct {
	HourlyBudget int `json:"hourly_budget"`
	TimeoutS     int `json:"timeout_s"`
}

// File is the on-disk schema (§18.4, "config_version": 1). Unknown top-level
// keys are collected in Warnings — never silent.
type File struct {
	ConfigVersion int                  `json:"config_version"`
	Tier          string               `json:"tier"`
	Models        Models               `json:"models"`
	Domains       map[string]DomainCfg `json:"domains"`
	Feeds         map[string]FeedCfg   `json:"feeds"`
	UW            UW                   `json:"underwriter"`

	Warnings []string `json:"-"`
}

var knownTop = map[string]bool{
	"config_version": true, "tier": true, "models": true, "domains": true,
	"feeds": true, "underwriter": true, "risk": true, "books": true,
	"governor": true, "memory": true, "credentials": true,
}

// DefaultPath is the §18.1 config file location.
func DefaultPath() string { return filepath.Join(homeDir(), ".kalshi", "config.json") }

func homeDir() string {
	if h, err := os.UserHomeDir(); err == nil {
		return h
	}
	return "."
}

// Load reads and validates the config file. A missing file is NOT an error —
// it resolves entirely from flags/env/defaults. Unknown top-level keys become
// Warnings (§18.1: "unknown keys are a boot warning, never silent").
func Load(path string) (*File, error) {
	if path == "" {
		return &File{ConfigVersion: 1}, nil
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return &File{ConfigVersion: 1}, nil
		}
		return nil, err
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		return &File{ConfigVersion: 1}, nil
	}
	var top map[string]json.RawMessage
	if err := json.Unmarshal(raw, &top); err != nil {
		return nil, fmt.Errorf("config %s: %w", path, err)
	}
	f := &File{Domains: map[string]DomainCfg{}, Feeds: map[string]FeedCfg{}}
	if err := json.Unmarshal(raw, f); err != nil {
		return nil, fmt.Errorf("config %s: %w", path, err)
	}
	if f.ConfigVersion == 0 {
		f.ConfigVersion = 1
	}
	if f.ConfigVersion != 1 {
		return nil, fmt.Errorf("config %s: unsupported config_version %d (want 1)", path, f.ConfigVersion)
	}
	for k := range top {
		if !knownTop[k] {
			f.Warnings = append(f.Warnings, fmt.Sprintf("config: unknown top-level key %q (ignored)", k))
		}
	}
	sort.Strings(f.Warnings)
	return f, nil
}

// Resolved is the effective, fully-resolved configuration (no credentials —
// redacted for the audit dump by construction).
type Resolved struct {
	Tier           string
	Models         Models
	Domains        map[string]DomainCfg
	Feeds          map[string]FeedCfg
	UWHourlyBudget int
	UWTimeout      time.Duration

	Warnings []string
}

// Resolve merges layers in precedence order: CLI > env > config file > default.
// Set values always win over lower layers.
func (f *File) Resolve(env map[string]string, cli CLIOverrides) Resolved {
	r := Resolved{
		Tier:           "basic",
		Domains:        map[string]DomainCfg{},
		Feeds:          map[string]FeedCfg{},
		UWHourlyBudget: 5,                      // §18.3 --uw-hourly-budget default
		UWTimeout:      10 * time.Second,       // §18.3 --uw-timeout default
		Models:         Models{CooldownS: 300}, // §18.4 models.cooldown_s example default
	}
	if f != nil {
		r.Warnings = append(r.Warnings, f.Warnings...)
		if f.Tier != "" {
			r.Tier = f.Tier
		}
		if f.Models.Primary != "" {
			r.Models.Primary = f.Models.Primary
		}
		r.Models.Ladder = append([]string(nil), f.Models.Ladder...)
		if f.Models.CooldownS > 0 {
			r.Models.CooldownS = f.Models.CooldownS
		}
		for k, v := range f.Domains {
			r.Domains[k] = v
		}
		for k, v := range f.Feeds {
			r.Feeds[k] = v
		}
		if f.UW.HourlyBudget > 0 {
			r.UWHourlyBudget = f.UW.HourlyBudget
		}
		if f.UW.TimeoutS > 0 {
			r.UWTimeout = time.Duration(f.UW.TimeoutS) * time.Second
		}
	}
	// env layer
	if v := env["KALSHI_MODEL_PRIMARY"]; v != "" {
		r.Models.Primary = v
	}
	if v := env["KALSHI_MODEL_LADDER"]; v != "" {
		r.Models.Ladder = splitCSV(v)
	}
	if v := env["KALSHI_MODEL_COOLDOWN_S"]; v != "" {
		if n := atoi(v); n > 0 {
			r.Models.CooldownS = n
		}
	}
	if v := env["KALSHI_UW_HOURLY_BUDGET"]; v != "" {
		if n := atoi(v); n > 0 {
			r.UWHourlyBudget = n
		}
	}
	if v := env["KALSHI_UW_TIMEOUT"]; v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			r.UWTimeout = d
		}
	}
	// CLI layer (highest)
	if cli.HourlyBudget > 0 {
		r.UWHourlyBudget = cli.HourlyBudget
	}
	if cli.UWTimeout > 0 {
		r.UWTimeout = cli.UWTimeout
	}
	if cli.Tier != "" {
		r.Tier = cli.Tier
	}
	return r
}

// CLIOverrides carries the CLI-flag layer (0/empty = not set, lower layers win).
type CLIOverrides struct {
	HourlyBudget int
	UWTimeout    time.Duration
	Tier         string
}

func splitCSV(s string) []string {
	parts := strings.Split(s, ",")
	out := parts[:0:0]
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func atoi(s string) int {
	n := 0
	for _, c := range s {
		if c < '0' || c > '9' {
			return 0
		}
		n = n*10 + int(c-'0')
	}
	return n
}

// KeyValues flattens the resolved config into redacted key=value entries for
// the boot audit dump (§18.1/I7). Any key whose path hints at a secret is
// masked — though Resolved never contains credentials, this is belt-and-suspenders.
func (r Resolved) KeyValues() map[string]string {
	kv := map[string]string{}
	safe := func(k, v string) {
		lk := strings.ToLower(k)
		if strings.Contains(lk, "key") || strings.Contains(lk, "secret") ||
			strings.Contains(lk, "pem") || strings.Contains(lk, "credential") {
			v = "***"
		}
		kv[k] = v
	}
	safe("config.tier", r.Tier)
	safe("models.primary", r.Models.Primary)
	safe("models.ladder", strings.Join(r.Models.Ladder, ","))
	safe("models.cooldown_s", fmt.Sprintf("%d", r.Models.CooldownS))
	safe("underwriter.hourly_budget", fmt.Sprintf("%d", r.UWHourlyBudget))
	safe("underwriter.timeout_s", fmt.Sprintf("%d", int(r.UWTimeout.Seconds())))
	names := make([]string, 0, len(r.Domains))
	for k := range r.Domains {
		names = append(names, k)
	}
	sort.Strings(names)
	for _, d := range names {
		safe("domains."+d+".feeds", strings.Join(r.Domains[d].Feeds, ","))
		safe("domains."+d+".embed_features", r.Domains[d].EmbedFeatures)
		safe("domains."+d+".label_source", r.Domains[d].LabelSource)
		safe("domains."+d+".fact_kinds", strings.Join(r.Domains[d].FactKinds, ","))
	}
	fn := make([]string, 0, len(r.Feeds))
	for k := range r.Feeds {
		fn = append(fn, k)
	}
	sort.Strings(fn)
	for _, f := range fn {
		safe("feeds."+f+".kind", r.Feeds[f].Kind)
		safe("feeds."+f+".interval_s", fmt.Sprintf("%d", r.Feeds[f].IntervalS))
	}
	return kv
}
