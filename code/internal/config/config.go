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

// Models is models.{primary,ladder,cooldown_s} + v2.9 batching/fan-out (§18.4).
type Models struct {
	Primary          string                      `json:"primary"`
	Ladder           []string                    `json:"ladder"`
	CooldownS        int                         `json:"cooldown_s"`
	BatchRequestSize int                         `json:"batch_request_size,omitempty"`
	Fanout           int                         `json:"fanout,omitempty"`
	Providers        map[string]ModelProviderCfg `json:"providers,omitempty"`
}

// ModelProviderCfg is one models.providers.<id> entry (v2.9 §18.4,
// PROVIDERS-B extension). APIKey is env-only — never serialized (json:"-")
// and never emitted by the redacted config dump.
type ModelProviderCfg struct {
	MaxInflight int    `json:"max_inflight,omitempty"`
	BaseURL     string `json:"base_url,omitempty"`
	APIKey      string `json:"-"`
}

// ProviderDef is the built-in 5-provider registry spec (PROVIDERS-B). API keys
// come ONLY from environment variables (primary first, fallbacks after);
// base_url can be overridden by env and defaults per provider; max_inflight
// defaults per provider (§18.4 models.providers.<id>).
type ProviderDef struct {
	ID              string
	APIKeyEnvs      []string // primary first; later entries are fallbacks
	BaseURLEnv      string   // env var that overrides base_url (env > file > default)
	DefaultBaseURL  string
	DefaultInflight int
}

// providerRegistry returns the canonical 5-provider registry.
func providerRegistry() []ProviderDef {
	return []ProviderDef{
		{ID: "openrouter",
			APIKeyEnvs:      []string{"OPENROUTER_API_KEY"},
			BaseURLEnv:      "OPENROUTER_BASE_URL",
			DefaultBaseURL:  "https://openrouter.ai/api/v1",
			DefaultInflight: 4},
		{ID: "freeinference",
			APIKeyEnvs:      []string{"FREEINFERENCE_API_KEY"},
			BaseURLEnv:      "FREEINFERENCE_BASE_URL",
			DefaultBaseURL:  "https://freeinference.org/v1",
			DefaultInflight: 1},
		{ID: "google",
			APIKeyEnvs:      []string{"GEMINI_API_KEY", "GOOGLE_API_KEY"},
			BaseURLEnv:      "GOOGLE_AI_BASE_URL",
			DefaultBaseURL:  "https://generativelanguage.googleapis.com/v1beta/openai",
			DefaultInflight: 4},
		{ID: "opencode_zen",
			APIKeyEnvs:      []string{"OPENCODE_API_KEY", "OPENCODE_ZEN_API_KEY"},
			BaseURLEnv:      "OPENCODE_ZEN_BASE_URL",
			DefaultBaseURL:  "https://opencode.ai/inference/openai/v1",
			DefaultInflight: 4},
		{ID: "opencode_go",
			APIKeyEnvs:      []string{"OPENCODE_GO_API_KEY", "OPENCODE_API_KEY"},
			BaseURLEnv:      "OPENCODE_GO_BASE_URL",
			DefaultBaseURL:  "https://opencode.ai/zen/go/v1",
			DefaultInflight: 4},
	}
}

// defaultProviders returns the resolved default provider map: every registry
// provider present with its default base_url + max_inflight and NO API key.
func defaultProviders() map[string]ModelProviderCfg {
	m := make(map[string]ModelProviderCfg, len(providerRegistry()))
	for _, d := range providerRegistry() {
		m[d.ID] = ModelProviderCfg{MaxInflight: d.DefaultInflight, BaseURL: d.DefaultBaseURL}
	}
	return m
}

// EmbedConfig is the v2.9 §18.4 embed.* block. APIKey is env-only (never
// serialized or emitted into the redacted config dump).
type EmbedConfig struct {
	Provider    string `json:"provider,omitempty"`
	Model       string `json:"model,omitempty"`
	BaseURL     string `json:"base_url,omitempty"`
	BatchMax    int    `json:"batch_max,omitempty"`
	BatchTokens int    `json:"batch_tokens,omitempty"`
	FlushMS     int    `json:"flush_ms,omitempty"`
	MaxInflight int    `json:"max_inflight,omitempty"`
	MaxAttempts int    `json:"max_attempts,omitempty"`
	QueueCap    int    `json:"queue_cap,omitempty"`
	HeartbeatS  int    `json:"heartbeat_s,omitempty"`
	APIKey      string `json:"-"`
}

// DefaultEmbedConfig returns the §18.3 v2.9 defaults.
func DefaultEmbedConfig() EmbedConfig {
	return EmbedConfig{
		Provider: "deterministic", Model: "bge-m3",
		BaseURL:  "https://freeinference.org/v1",
		BatchMax: 32, BatchTokens: 8000, FlushMS: 250, MaxInflight: 1,
		MaxAttempts: 5, QueueCap: 1000, HeartbeatS: 15,
	}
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
	Embed         EmbedConfig          `json:"embed"`
	Domains       map[string]DomainCfg `json:"domains"`
	Feeds         map[string]FeedCfg   `json:"feeds"`
	UW            UW                   `json:"underwriter"`
	Risk          Risk                 `json:"risk"`
	Books         Books                `json:"books"`
	Execution     Execution            `json:"execution"`

	Warnings []string `json:"-"`
}

var knownTop = map[string]bool{
	"config_version": true, "tier": true, "models": true, "embed": true, "domains": true,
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
	Embed          EmbedConfig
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
		Models: Models{
			CooldownS: 300, BatchRequestSize: 8, Fanout: 4,
			Providers: defaultProviders(),
		},
		Embed: DefaultEmbedConfig(),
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
		if f.Models.BatchRequestSize > 0 {
			r.Models.BatchRequestSize = f.Models.BatchRequestSize
		}
		if f.Models.Fanout > 0 {
			r.Models.Fanout = f.Models.Fanout
		}
		if len(f.Models.Providers) > 0 {
			if r.Models.Providers == nil {
				r.Models.Providers = map[string]ModelProviderCfg{}
			}
			// File layer merges ON TOP of the defaults: a provider that sets
			// only base_url keeps its default max_inflight (and vice versa);
			// unknown providers materialize only when the file sets something.
			for id, pc := range f.Models.Providers {
				if pc.MaxInflight <= 0 && pc.BaseURL == "" {
					continue
				}
				prev := r.Models.Providers[id]
				if pc.MaxInflight > 0 {
					prev.MaxInflight = pc.MaxInflight
				}
				if pc.BaseURL != "" {
					prev.BaseURL = pc.BaseURL
				}
				r.Models.Providers[id] = prev
			}
		}
		applyEmbed(&r.Embed, f.Embed)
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
	// v2.9 embed env layer (§18.2).
	if v := env["FREEINFERENCE_API_KEY"]; v != "" {
		r.Embed.APIKey = v
	}
	if v := env["KALSHI_EMBED_MODEL"]; v != "" {
		r.Embed.Model = v
	}
	if v := env["KALSHI_EMBED_BASE_URL"]; v != "" {
		r.Embed.BaseURL = v
	}
	if v := env["KALSHI_EMBED_PROVIDER"]; v != "" {
		r.Embed.Provider = v
	}
	// PROVIDERS-B §18.2: 5-provider env layer (env > file > default). API keys
	// are env-only (never from file); base_url env overrides file/default;
	// max_inflight has no env knob (file > default).
	for _, d := range providerRegistry() {
		pc := r.Models.Providers[d.ID]
		if v := env[d.BaseURLEnv]; v != "" {
			pc.BaseURL = v
		}
		for _, ek := range d.APIKeyEnvs {
			if v := env[ek]; v != "" {
				pc.APIKey = v
				break
			}
		}
		r.Models.Providers[d.ID] = pc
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
	applyEmbedCLI(&r, cli)
	// §18.7: no FREEINFERENCE_API_KEY -> embedder disabled; deterministic 1.0
	// fallback without error spam/no mixed index.
	if strings.EqualFold(strings.TrimSpace(r.Embed.Provider), "freeinference") &&
		strings.TrimSpace(r.Embed.APIKey) == "" {
		r.Embed.Provider = "deterministic"
	}
	return r
}

// CLIOverrides carries the CLI-flag layer (0/empty = not set, lower layers win).
type CLIOverrides struct {
	HourlyBudget int
	UWTimeout    time.Duration
	Tier         string

	// v2.9 §18.3 embed / LLM batching flags.
	EmbedProvider       string
	EmbedModel          string
	EmbedBaseURL        string
	EmbedBatchMax       int
	EmbedBatchTokens    int
	EmbedFlushMS        int
	EmbedMaxInflight    int
	EmbedMaxAttempts    int
	EmbedQueueCap       int
	EmbedHeartbeatS     int
	LLMBatchRequestSize int
	LLMFanout           int
}

func applyEmbed(dst *EmbedConfig, src EmbedConfig) {
	if src.Provider != "" {
		dst.Provider = src.Provider
	}
	if src.Model != "" {
		dst.Model = src.Model
	}
	if src.BaseURL != "" {
		dst.BaseURL = src.BaseURL
	}
	if src.BatchMax > 0 {
		dst.BatchMax = src.BatchMax
	}
	if src.BatchTokens > 0 {
		dst.BatchTokens = src.BatchTokens
	}
	if src.FlushMS > 0 {
		dst.FlushMS = src.FlushMS
	}
	if src.MaxInflight > 0 {
		dst.MaxInflight = src.MaxInflight
	}
	if src.MaxAttempts > 0 {
		dst.MaxAttempts = src.MaxAttempts
	}
	if src.QueueCap > 0 {
		dst.QueueCap = src.QueueCap
	}
	if src.HeartbeatS > 0 {
		dst.HeartbeatS = src.HeartbeatS
	}
}

func applyEmbedCLI(r *Resolved, cli CLIOverrides) {
	if cli.EmbedProvider != "" {
		r.Embed.Provider = cli.EmbedProvider
	}
	if cli.EmbedModel != "" {
		r.Embed.Model = cli.EmbedModel
	}
	if cli.EmbedBaseURL != "" {
		r.Embed.BaseURL = cli.EmbedBaseURL
	}
	if cli.EmbedBatchMax > 0 {
		r.Embed.BatchMax = cli.EmbedBatchMax
	}
	if cli.EmbedBatchTokens > 0 {
		r.Embed.BatchTokens = cli.EmbedBatchTokens
	}
	if cli.EmbedFlushMS > 0 {
		r.Embed.FlushMS = cli.EmbedFlushMS
	}
	if cli.EmbedMaxInflight > 0 {
		r.Embed.MaxInflight = cli.EmbedMaxInflight
	}
	if cli.EmbedMaxAttempts > 0 {
		r.Embed.MaxAttempts = cli.EmbedMaxAttempts
	}
	if cli.EmbedQueueCap > 0 {
		r.Embed.QueueCap = cli.EmbedQueueCap
	}
	if cli.EmbedHeartbeatS > 0 {
		r.Embed.HeartbeatS = cli.EmbedHeartbeatS
	}
	if cli.LLMBatchRequestSize > 0 {
		r.Models.BatchRequestSize = cli.LLMBatchRequestSize
	}
	if cli.LLMFanout > 0 {
		r.Models.Fanout = cli.LLMFanout
	}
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
	safe("models.batch_request_size", fmt.Sprintf("%d", r.Models.BatchRequestSize))
	safe("models.fanout", fmt.Sprintf("%d", r.Models.Fanout))
	provIDs := make([]string, 0, len(r.Models.Providers))
	for id := range r.Models.Providers {
		provIDs = append(provIDs, id)
	}
	sort.Strings(provIDs)
	for _, id := range provIDs {
		pc := r.Models.Providers[id]
		safe("models.providers."+id+".max_inflight", fmt.Sprintf("%d", pc.MaxInflight))
		if pc.BaseURL != "" {
			safe("models.providers."+id+".base_url", pc.BaseURL)
		}
	}
	safe("embed.provider", r.Embed.Provider)
	safe("embed.model", r.Embed.Model)
	safe("embed.base_url", r.Embed.BaseURL)
	safe("embed.batch_max", fmt.Sprintf("%d", r.Embed.BatchMax))
	safe("embed.batch_tokens", fmt.Sprintf("%d", r.Embed.BatchTokens))
	safe("embed.flush_ms", fmt.Sprintf("%d", r.Embed.FlushMS))
	safe("embed.max_inflight", fmt.Sprintf("%d", r.Embed.MaxInflight))
	safe("embed.max_attempts", fmt.Sprintf("%d", r.Embed.MaxAttempts))
	safe("embed.queue_cap", fmt.Sprintf("%d", r.Embed.QueueCap))
	safe("embed.heartbeat_s", fmt.Sprintf("%d", r.Embed.HeartbeatS))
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
