package config

// PROVIDERS-B tests (§18.2/§18.4): the canonical 5-provider registry —
// env var resolution (incl. fallbacks), base URL overrides, per-provider
// max_inflight defaults, file-layer merge over defaults, and the hard rule
// that an API key is env-only and NEVER leaks into serialized config.

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// wantProvider is the expected resolved state for one registry provider.
type wantProvider struct {
	apiKeyEnvs  []string // primary first; fallbacks after
	baseURLEnv  string
	defBaseURL  string
	defInflight int
}

var providerExpectations = map[string]wantProvider{
	"openrouter": {
		apiKeyEnvs: []string{"OPENROUTER_API_KEY"}, baseURLEnv: "OPENROUTER_BASE_URL",
		defBaseURL: "https://openrouter.ai/api/v1", defInflight: 4,
	},
	"freeinference": {
		apiKeyEnvs: []string{"FREEINFERENCE_API_KEY"}, baseURLEnv: "FREEINFERENCE_BASE_URL",
		defBaseURL: "https://freeinference.org/v1", defInflight: 1,
	},
	"google": {
		apiKeyEnvs: []string{"GEMINI_API_KEY", "GOOGLE_API_KEY"}, baseURLEnv: "GOOGLE_AI_BASE_URL",
		defBaseURL: "https://generativelanguage.googleapis.com/v1beta/openai", defInflight: 4,
	},
	"opencode_zen": {
		apiKeyEnvs: []string{"OPENCODE_API_KEY", "OPENCODE_ZEN_API_KEY"}, baseURLEnv: "OPENCODE_ZEN_BASE_URL",
		defBaseURL: "https://opencode.ai/inference/openai/v1", defInflight: 4,
	},
	"opencode_go": {
		apiKeyEnvs: []string{"OPENCODE_GO_API_KEY", "OPENCODE_API_KEY"}, baseURLEnv: "OPENCODE_GO_BASE_URL",
		defBaseURL: "https://opencode.ai/zen/go/v1", defInflight: 4,
	},
}

// TestProviderDefaultsAndEnvResolution: every registry provider resolves with
// its default base_url + max_inflight (freeinference == 1, others == 4), no
// API key without env, and per-provider primary env key + base URL override.
func TestProviderDefaultsAndEnvResolution(t *testing.T) {
	f, err := Load("")
	if err != nil {
		t.Fatal(err)
	}
	// No env at all -> defaults, no keys.
	r := f.Resolve(map[string]string{}, CLIOverrides{})
	if len(r.Models.Providers) != len(providerExpectations) {
		t.Fatalf("resolved %d providers, want %d: %v", len(r.Models.Providers), len(providerExpectations), keysOf(r.Models.Providers))
	}
	for id, want := range providerExpectations {
		pc, ok := r.Models.Providers[id]
		if !ok {
			t.Fatalf("provider %q missing from resolved defaults", id)
		}
		if pc.MaxInflight != want.defInflight {
			t.Errorf("%s max_inflight = %d, want %d", id, pc.MaxInflight, want.defInflight)
		}
		if pc.BaseURL != want.defBaseURL {
			t.Errorf("%s base_url = %q, want %q", id, pc.BaseURL, want.defBaseURL)
		}
		if pc.APIKey != "" {
			t.Errorf("%s APIKey set without env: %q", id, pc.APIKey)
		}
	}

	// Primary env keys + base_url overrides for ALL five providers.
	env := map[string]string{}
	for id, want := range providerExpectations {
		env[want.apiKeyEnvs[0]] = "key-" + id
		env[want.baseURLEnv] = "https://example.invalid/" + id
	}
	r2 := f.Resolve(env, CLIOverrides{})
	for id, want := range providerExpectations {
		pc := r2.Models.Providers[id]
		if pc.APIKey != "key-"+id {
			t.Errorf("%s primary env key = %q, want %q", id, pc.APIKey, "key-"+id)
		}
		if pc.BaseURL != "https://example.invalid/"+id {
			t.Errorf("%s env base_url = %q, want override", id, pc.BaseURL)
		}
		if pc.MaxInflight != want.defInflight {
			t.Errorf("%s max_inflight changed by env = %d, want %d", id, pc.MaxInflight, want.defInflight)
		}
	}
}

// TestProviderFallbackEnvKeys: each fallback env var keys its provider when the
// primary is absent (GOOGLE_API_KEY, OPENCODE_ZEN_API_KEY, OPENCODE_API_KEY).
// OPENCODE_API_KEY is primary for opencode_zen and fallback for opencode_go.
func TestProviderFallbackEnvKeys(t *testing.T) {
	f, err := Load("")
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		provider, envVar, want string
	}{
		{"google", "GOOGLE_API_KEY", "fallback-google"},
		{"opencode_zen", "OPENCODE_ZEN_API_KEY", "fallback-zen"},
		{"opencode_go", "OPENCODE_API_KEY", "fallback-go"},
		// Primary-only paths still resolve.
		{"google", "GEMINI_API_KEY", "primary-gemini"},
		{"opencode_go", "OPENCODE_GO_API_KEY", "primary-go"},
	}
	for _, tc := range cases {
		r := f.Resolve(map[string]string{tc.envVar: tc.want}, CLIOverrides{})
		pc := r.Models.Providers[tc.provider]
		if pc.APIKey != tc.want {
			t.Errorf("%s via %s = %q, want %q", tc.provider, tc.envVar, pc.APIKey, tc.want)
		}
	}
	// Primary beats fallback when both are set.
	r := f.Resolve(map[string]string{
		"GEMINI_API_KEY": "p", "GOOGLE_API_KEY": "f",
		"OPENCODE_GO_API_KEY": "pg", "OPENCODE_API_KEY": "fg",
		"OPENCODE_ZEN_API_KEY": "fz",
	}, CLIOverrides{})
	if r.Models.Providers["google"].APIKey != "p" {
		t.Errorf("google primary should beat fallback: %q", r.Models.Providers["google"].APIKey)
	}
	if r.Models.Providers["opencode_go"].APIKey != "pg" {
		t.Errorf("opencode_go primary should beat fallback: %q", r.Models.Providers["opencode_go"].APIKey)
	}
	if r.Models.Providers["opencode_zen"].APIKey != "fg" {
		t.Errorf("opencode_zen primary (OPENCODE_API_KEY) should beat fallback: %q", r.Models.Providers["opencode_zen"].APIKey)
	}
}

// TestProviderFileLayerMergesOverDefaults: a config file that sets only
// base_url (or only max_inflight) keeps the other default; env overrides the
// file for base_url and supplies the key; CLI has no per-provider knobs yet.
func TestProviderFileLayerMergesOverDefaults(t *testing.T) {
	p := filepath.Join(t.TempDir(), "config.json")
	body := `{
		"config_version": 1,
		"models": {
			"providers": {
				"openrouter": {"base_url": "https://cfg.openrouter.example/v1"},
				"google": {"max_inflight": 2}
			}
		}
	}`
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := Load(p)
	if err != nil {
		t.Fatal(err)
	}
	if len(f.Warnings) != 0 {
		t.Fatalf("providers config produced unknown-key warnings: %v", f.Warnings)
	}
	env := map[string]string{
		"OPENROUTER_BASE_URL": "https://env.openrouter.example/v1",
		"OPENROUTER_API_KEY":  "rok",
		"GEMINI_API_KEY":      "gk",
	}
	r := f.Resolve(env, CLIOverrides{})

	or := r.Models.Providers["openrouter"]
	if or.BaseURL != "https://env.openrouter.example/v1" {
		t.Errorf("openrouter base_url = %q, want env override (env > file)", or.BaseURL)
	}
	if or.MaxInflight != 4 {
		t.Errorf("openrouter max_inflight = %d, want default 4 preserved", or.MaxInflight)
	}
	if or.APIKey != "rok" {
		t.Errorf("openrouter APIKey = %q, want env", or.APIKey)
	}
	g := r.Models.Providers["google"]
	if g.MaxInflight != 2 {
		t.Errorf("google max_inflight = %d, want file 2", g.MaxInflight)
	}
	if g.BaseURL != "https://generativelanguage.googleapis.com/v1beta/openai" {
		t.Errorf("google base_url = %q, want default preserved", g.BaseURL)
	}
	if g.APIKey != "gk" {
		t.Errorf("google APIKey = %q, want env", g.APIKey)
	}
}

// TestProvidersJSONNeverLeaksAPIKey: json.Marshal of the config File (and of a
// bare ModelProviderCfg) must never contain an API key, and the resolved
// KeyValues dump must not carry secret-shaped keys or raw key bytes.
func TestProvidersJSONNeverLeaksAPIKey(t *testing.T) {
	const secret = "super-secret-provider-key-42"
	f := &File{ConfigVersion: 1, Models: Models{Providers: map[string]ModelProviderCfg{
		"openrouter":    {BaseURL: "https://x/openrouter/v1", APIKey: secret},
		"google":        {BaseURL: "https://x/google/v1", APIKey: secret},
		"opencode_go":   {APIKey: secret},
		"opencode_zen":  {APIKey: secret},
		"freeinference": {APIKey: secret},
	}}}
	raw, err := json.Marshal(f)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), secret) {
		t.Fatalf("json.Marshal(File) leaked provider API key: %s", raw)
	}
	// Explicitly confirm APIKey has no serialized representation at all.
	for _, k := range []string{"api_key", "apikey", "apikey", "api-key"} {
		if strings.Contains(strings.ToLower(string(raw)), k) {
			t.Fatalf("json.Marshal(File) contains %q: %s", k, raw)
		}
	}
	// Bare ModelProviderCfg: only max_inflight/base_url may serialize.
	pc := ModelProviderCfg{MaxInflight: 4, BaseURL: "https://x/v1", APIKey: secret}
	praw, err := json.Marshal(pc)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(praw), secret) {
		t.Fatalf("json.Marshal(ModelProviderCfg) leaked API key: %s", praw)
	}
	if strings.Contains(strings.ToLower(string(praw)), "api_key") {
		t.Fatalf("json.Marshal(ModelProviderCfg) contains api_key: %s", praw)
	}

	// Resolved KeyValues dump with keys set must still omit/redact them.
	r := f.Resolve(map[string]string{
		"OPENROUTER_API_KEY": secret, "GEMINI_API_KEY": secret,
		"OPENROUTER_BASE_URL": "https://env.openrouter.example/v1",
	}, CLIOverrides{})
	kv := r.KeyValues()
	for k, v := range kv {
		if strings.Contains(strings.ToLower(k), "api_key") {
			t.Fatalf("KeyValues leaked secret-shaped key %q", k)
		}
		if strings.Contains(v, secret) {
			t.Fatalf("KeyValues leaked raw API key under %q", k)
		}
	}
	kraw, _ := json.Marshal(kv)
	if strings.Contains(string(kraw), secret) {
		t.Fatalf("KeyValues JSON leaked provider API key: %s", kraw)
	}
	if kv["models.providers.openrouter.base_url"] != "https://env.openrouter.example/v1" {
		t.Fatalf("base_url not in dump: %v", kv)
	}
}

// TestProvidersRegistryCompleteness: the config registry matches the expected
// 5-provider table exactly (ids + env contract) so a typo on either side fails.
func TestProvidersRegistryCompleteness(t *testing.T) {
	got := map[string]bool{}
	for _, d := range providerRegistry() {
		got[d.ID] = true
		want, ok := providerExpectations[d.ID]
		if !ok {
			t.Fatalf("registry has unexpected provider %q", d.ID)
		}
		if len(d.APIKeyEnvs) != len(want.apiKeyEnvs) {
			t.Errorf("%s api env count = %d, want %d (%v)", d.ID, len(d.APIKeyEnvs), len(want.apiKeyEnvs), d.APIKeyEnvs)
		}
		for i := range want.apiKeyEnvs {
			if i < len(d.APIKeyEnvs) && d.APIKeyEnvs[i] != want.apiKeyEnvs[i] {
				t.Errorf("%s api env[%d] = %q, want %q", d.ID, i, d.APIKeyEnvs[i], want.apiKeyEnvs[i])
			}
		}
		if d.BaseURLEnv != want.baseURLEnv || d.DefaultBaseURL != want.defBaseURL || d.DefaultInflight != want.defInflight {
			t.Errorf("%s registry def mismatch: baseURLEnv=%q defBaseURL=%q inflight=%d want %+v", d.ID, d.BaseURLEnv, d.DefaultBaseURL, d.DefaultInflight, want)
		}
	}
	for id := range providerExpectations {
		if !got[id] {
			t.Fatalf("registry missing provider %q", id)
		}
	}
}

func keysOf(m map[string]ModelProviderCfg) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
