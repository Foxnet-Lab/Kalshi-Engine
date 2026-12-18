package config

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestV29ConfigDefaultsAndEnv(t *testing.T) {
	f, err := Load("")
	if err != nil {
		t.Fatal(err)
	}
	r := f.Resolve(map[string]string{}, CLIOverrides{})
	if r.Embed.Provider != "deterministic" || r.Embed.Model != "bge-m3" ||
		r.Embed.BaseURL != "https://freeinference.org/v1" ||
		r.Embed.BatchMax != 32 || r.Embed.BatchTokens != 8000 ||
		r.Embed.FlushMS != 250 || r.Embed.MaxInflight != 1 ||
		r.Embed.MaxAttempts != 5 || r.Embed.QueueCap != 1000 ||
		r.Embed.HeartbeatS != 15 {
		t.Fatalf("embed defaults wrong: %+v", r.Embed)
	}
	if r.Models.BatchRequestSize != 8 || r.Models.Fanout != 4 {
		t.Fatalf("models v2.9 defaults wrong: %+v", r.Models)
	}
	if got := r.Models.Providers["freeinference"].MaxInflight; got != 1 {
		t.Fatalf("freeinference max_inflight default = %d, want 1", got)
	}

	env := map[string]string{
		"FREEINFERENCE_API_KEY": "secret-free-key",
		"KALSHI_EMBED_MODEL":    "bge-m3",
		"KALSHI_EMBED_BASE_URL": "https://example.invalid/v1",
	}
	r2 := f.Resolve(env, CLIOverrides{})
	if r2.Embed.APIKey != "secret-free-key" || r2.Embed.BaseURL != "https://example.invalid/v1" {
		t.Fatalf("embed env not applied: %+v", r2.Embed)
	}
	kv := r2.KeyValues()
	raw, _ := json.Marshal(kv)
	if strings.Contains(string(raw), "secret-free-key") {
		t.Fatalf("config dump leaked FREEINFERENCE_API_KEY: %s", raw)
	}
	for k := range kv {
		if strings.Contains(strings.ToLower(k), "api_key") {
			t.Fatalf("config dump contains secret-shaped key %q", k)
		}
	}
	if kv["embed.base_url"] != "https://example.invalid/v1" ||
		kv["models.batch_request_size"] != "8" || kv["models.fanout"] != "4" {
		t.Fatalf("v2.9 key values missing: %v", kv)
	}
}

func TestV29ConfigFileAndCLI(t *testing.T) {
	p := writeConfig(t, `{
		"config_version": 1,
		"embed": {
			"provider": "freeinference",
			"model": "bge-m3",
			"batch_max": 16,
			"batch_tokens": 4000,
			"flush_ms": 100,
			"max_inflight": 1
		},
		"models": {
			"batch_request_size": 6,
			"fanout": 2,
			"providers": {"freeinference": {"max_inflight": 1}}
		}
	}`)
	f, err := Load(p)
	if err != nil {
		t.Fatal(err)
	}
	if len(f.Warnings) != 0 {
		t.Fatalf("embed/models v2.9 config produced unknown-key warnings: %v", f.Warnings)
	}
	r := f.Resolve(map[string]string{"FREEINFERENCE_API_KEY": "k"}, CLIOverrides{})
	if r.Embed.Provider != "freeinference" || r.Embed.BatchMax != 16 ||
		r.Embed.BatchTokens != 4000 || r.Embed.FlushMS != 100 {
		t.Fatalf("embed file config not applied: %+v", r.Embed)
	}
	if r.Models.BatchRequestSize != 6 || r.Models.Fanout != 2 {
		t.Fatalf("models file config not applied: %+v", r.Models)
	}
	// CLI beats file/env.
	r2 := f.Resolve(map[string]string{"KALSHI_EMBED_MODEL": "env-model"}, CLIOverrides{
		EmbedProvider: "deterministic", EmbedModel: "cli-model",
		EmbedBatchMax: 8, EmbedBatchTokens: 2000, EmbedFlushMS: 50,
		EmbedQueueCap: 500, EmbedHeartbeatS: 5,
		LLMBatchRequestSize: 4, LLMFanout: 3,
	})
	if r2.Embed.Provider != "deterministic" || r2.Embed.Model != "cli-model" ||
		r2.Embed.BatchMax != 8 || r2.Embed.BatchTokens != 2000 ||
		r2.Embed.FlushMS != 50 || r2.Embed.QueueCap != 500 || r2.Embed.HeartbeatS != 5 {
		t.Fatalf("embed CLI overrides not applied: %+v", r2.Embed)
	}
	if r2.Models.BatchRequestSize != 4 || r2.Models.Fanout != 3 {
		t.Fatalf("LLM CLI overrides not applied: %+v", r2.Models)
	}
}
