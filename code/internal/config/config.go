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

// FeedCfg is a feeds.<name>.{kind,interval_s} entry (§18.4). Web-search feeds
// (M3-SPEC §6) add query_template + max_results; the provider (key.gated)
// adapter is chosen by the `web.*` kind prefix.
type FeedCfg struct {
	Kind            string   `json:"kind"`
	IntervalS       int      `json:"interval_s"`
	QueryTemplate   string   `json:"query_template,omitempty"`
	MaxResults      int      `json:"max_results,omitempty"`
	OfficialDomains []string `json:"official_domains,omitempty"` // §10.4 web-feed allowlist (M3H1-AUD-03)
	CacheTTLS       int      `json:"cache_ttl_s,omitempty"`      // per-feed web-search TTL seconds (M3H2-AUD-03)
}

// UW is the §10 underwriter block (CLI flags win over it).
type UW struct {
	HourlyBudget int `json:"hourly_budget"`
	TimeoutS     int `json:"timeout_s"`
}

// Risk is the §18.4 risk/execution block (M3-SPEC §1.2).
type Risk struct {
	MaxDailyExposure   float64 `json:"max_daily_exposure"`
	MaxDailyLoss       float64 `json:"max_daily_loss"`
	MarketCapContracts float64 `json:"market_cap_contracts"`
	MarketCapDollars   float64 `json:"market_cap_dollars"`
	SeriesCapDollars   float64 `json:"series_cap_dollars"`
	EquityFractionCap  float64 `json:"equity_fraction_cap"`
	MaxRestingOrders   int     `json:"max_resting_orders"`
	ExitMaxLoss        float64 `json:"exit_max_loss"`
	ExitCrossMaxSpread int     `json:"exit_cross_max_spread"`
}

// Books is the §18.4 books block (conflate/stale/update ms).
type Books struct {
	ConflateMS int `json:"conflate_ms"`
	StaleMS    int `json:"stale_ms"`
	UpdateMS   int `json:"update_ms"`
}

// Execution is the §18.5.1 three-key arming Key 2.
type Execution struct {
	Live bool `json:"live"`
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
	Risk          Risk                 `json:"risk"`
	Books         Books                `json:"books"`
	Execution     Execution            `json:"execution"`

	Warnings []string `json:"-"`
}

var knownTop = map[string]bool{
	"config_version": true, "tier": true, "models": true, "domains": true,
	"feeds": true, "underwriter": true, "risk": true, "books": true,
	"governor": true, "memory": true, "credentials": true, "execution": true,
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
	ExecutionLive  bool
	Risk           Risk
	Books          Books

	Warnings []string
}

// Resolve merges layers in precedence order: CLI > env > config file > default.
// Set values always win over lower layers.
func (f *File) Resolve(env map[string]string, cli CLIOverrides) Resolved {
	r := Resolved{
		Tier:           "basic",
		Domains:        map[string]DomainCfg{},
		Feeds:          map[string]FeedCfg{},
		UWHourlyBudget: 5,                // §18.3 --uw-hourly-budget default
		UWTimeout:      10 * time.Second, // §18.3 --uw-timeout default
		Models:         Models{CooldownS: 300},
		Risk: Risk{
			MaxDailyExposure: 5, MaxDailyLoss: 3, MarketCapContracts: 3,
			MarketCapDollars: 3, SeriesCapDollars: 3, EquityFractionCap: 0.15,
			MaxRestingOrders: 10, ExitMaxLoss: 1.0, ExitCrossMaxSpread: 3,
		},
		Books: Books{ConflateMS: 150, StaleMS: 5000, UpdateMS: 100},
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
		if f.Execution.Live {
			r.ExecutionLive = true
		}
		applyRisk(&r.Risk, f.Risk)
		applyBooks(&r.Books, f.Books)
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

func applyRisk(dst *Risk, src Risk) {
	if src.MaxDailyExposure > 0 {
		dst.MaxDailyExposure = src.MaxDailyExposure
	}
	if src.MaxDailyLoss > 0 {
		dst.MaxDailyLoss = src.MaxDailyLoss
	}
	if src.MarketCapContracts > 0 {
		dst.MarketCapContracts = src.MarketCapContracts
	}
	if src.MarketCapDollars > 0 {
		dst.MarketCapDollars = src.MarketCapDollars
	}
	if src.SeriesCapDollars > 0 {
		dst.SeriesCapDollars = src.SeriesCapDollars
	}
	if src.EquityFractionCap > 0 {
		dst.EquityFractionCap = src.EquityFractionCap
	}
	if src.MaxRestingOrders > 0 {
		dst.MaxRestingOrders = src.MaxRestingOrders
	}
	if src.ExitMaxLoss > 0 {
		dst.ExitMaxLoss = src.ExitMaxLoss
	}
	if src.ExitCrossMaxSpread > 0 {
		dst.ExitCrossMaxSpread = src.ExitCrossMaxSpread
	}
}

func applyBooks(dst *Books, src Books) {
	if src.ConflateMS > 0 {
		dst.ConflateMS = src.ConflateMS
	}
	if src.StaleMS > 0 {
		dst.StaleMS = src.StaleMS
	}
	if src.UpdateMS > 0 {
		dst.UpdateMS = src.UpdateMS
	}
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
	safe("execution.live", fmt.Sprintf("%t", r.ExecutionLive))
	safe("risk.max_daily_exposure", fmt.Sprintf("%.2f", r.Risk.MaxDailyExposure))
	safe("risk.max_daily_loss", fmt.Sprintf("%.2f", r.Risk.MaxDailyLoss))
	safe("risk.exit_max_loss", fmt.Sprintf("%.2f", r.Risk.ExitMaxLoss))
	safe("books.conflate_ms", fmt.Sprintf("%d", r.Books.ConflateMS))
	safe("books.stale_ms", fmt.Sprintf("%d", r.Books.StaleMS))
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
		if q := r.Feeds[f].QueryTemplate; q != "" {
			safe("feeds."+f+".query_template", q)
		}
	}
	return kv
}
