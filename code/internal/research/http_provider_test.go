package research

// PROVIDERS-A acceptance tests: the unified OpenAI-compatible HTTP client and
// the 5-provider preset factory. All -race nimble (httptest servers only, no
// real network).

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// chatServer records the last request and replies with a configurable status +
// body (defaults to a valid chat completion echoing `echo:<content>`).
type chatRec struct {
	path   string
	auth   string
	ctype  string
	header http.Header
	body   map[string]any
	model  string
}

func newChatServer(t *testing.T, status int, respBody string, headers map[string]string) (*httptest.Server, *chatRec) {
	t.Helper()
	rec := &chatRec{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec.path = r.URL.Path
		rec.auth = r.Header.Get("Authorization")
		rec.ctype = r.Header.Get("Content-Type")
		rec.header = r.Header.Clone()
		raw, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(raw, &rec.body)
		if m, ok := rec.body["model"].(string); ok {
			rec.model = m
		}
		for k, v := range headers {
			w.Header().Set(k, v)
		}
		w.Header().Set("Content-Type", "application/json")
		if status == 0 {
			status = http.StatusOK
		}
		w.WriteHeader(status)
		if respBody == "" {
			// default: echo the user content in a chat completion
			content := ""
			if msgs, ok := rec.body["messages"].([]any); ok && len(msgs) > 0 {
				if m0, ok := msgs[0].(map[string]any); ok {
					content, _ = m0["content"].(string)
				}
			}
			b, _ := json.Marshal(map[string]any{
				"choices": []map[string]any{{"message": map[string]any{"content": "echo:" + content}}},
			})
			_, _ = w.Write(b)
			return
		}
		_, _ = w.Write([]byte(respBody))
	}))
	t.Cleanup(srv.Close)
	return srv, rec
}

func okResponse(content string) string {
	b, _ := json.Marshal(map[string]any{
		"choices": []map[string]any{{"message": map[string]any{"content": content}}},
	})
	return string(b)
}

// TestProviderPresetsAllFive: all 5 presets (openrouter, freeinference, google,
// opencode_zen, opencode_go) build, send the right path/auth/headers/model, and
// return the completion text.
func TestProviderPresetsAllFive(t *testing.T) {
	cases := []struct {
		id, ref, remote string
		wantHeaders     map[string]string
	}{
		{"openrouter", "openrouter/google/gemma-4-31b-it:free", "google/gemma-4-31b-it:free",
			map[string]string{"HTTP-Referer": "https://github.com/Foxnet-Lab/Kalshi-Engine", "X-Title": "kalshi-engine"}},
		{"freeinference", "freeinference/deepseek-v4-flash", "deepseek-v4-flash", nil},
		{"google", "google/gemini-2.5-pro", "gemini-2.5-pro", nil},
		{"opencode_zen", "opencode_zen/qwen3-coder", "qwen3-coder", nil},
		{"opencode_go", "opencode_go/gpt-5-mini", "gpt-5-mini",
			map[string]string{"x-opencode-client": "kalshi-engine"}},
	}
	// Preset base URLs match the directive exactly.
	if DefaultProviderBaseURLs["opencode_zen"] != "https://opencode.ai/inference/openai/v1" {
		t.Fatalf("opencode_zen base = %q", DefaultProviderBaseURLs["opencode_zen"])
	}
	if DefaultProviderBaseURLs["opencode_go"] != "https://opencode.ai/zen/go/v1" {
		t.Fatalf("opencode_go base = %q", DefaultProviderBaseURLs["opencode_go"])
	}
	for _, c := range cases {
		t.Run(c.id, func(t *testing.T) {
			srv, rec := newChatServer(t, 0, "", nil)
			provs, skipped := BuildProviders([]string{c.ref}, map[string]ProviderEndpoint{
				c.id: {ID: c.id, BaseURL: srv.URL, APIKey: "key-" + c.id},
			})
			if len(skipped) != 0 || len(provs) != 1 {
				t.Fatalf("build: provs=%d skipped=%v", len(provs), skipped)
			}
			p := provs[0]
			if p.Name() != c.ref {
				t.Fatalf("Name() = %q, want full modelRef %q", p.Name(), c.ref)
			}
			// Complete + CompleteBatch work through the Provider/BatchProvider contracts.
			out, err := p.Complete(context.Background(), "hello")
			if err != nil {
				t.Fatal(err)
			}
			if out != "echo:hello" {
				t.Fatalf("out = %q", out)
			}
			if rec.path != "/chat/completions" || rec.auth != "Bearer key-"+c.id || rec.ctype != "application/json" {
				t.Fatalf("wire = path %s auth %q ctype %q", rec.path, rec.auth, rec.ctype)
			}
			if rec.model != c.remote {
				t.Fatalf("remote model = %q, want %q (split on FIRST slash)", rec.model, c.remote)
			}
			for k, v := range c.wantHeaders {
				if got := rec.header.Get(k); got != v {
					t.Fatalf("header %s = %q, want %q", k, got, v)
				}
			}
			// CompleteBatch with ONE prompt sends it as the transport envelope (the
			// provider satisfies BatchProvider).
			bp, ok := p.(BatchProvider)
			if !ok {
				t.Fatalf("provider %T does not implement BatchProvider", p)
			}
			batch, err := bp.CompleteBatch(context.Background(), []string{"envelope-prompt"})
			if err != nil {
				t.Fatal(err)
			}
			if len(batch) != 1 || !strings.Contains(batch[0], "echo:envelope-prompt") {
				t.Fatalf("batch(1) = %v", batch)
			}
		})
	}
}

// TestCompleteBatchMultiPrompt: N prompts -> ONE JSON-array envelope request,
// parsed back to N ordered outputs; missing id is an error.
func TestCompleteBatchMultiPrompt(t *testing.T) {
	srv, rec := newChatServer(t, 0, okResponse(`{"results":[{"id":"0","content":"A"},{"id":"1","content":"B"}]}`), nil)
	p := NewHTTPProvider(HTTPProviderConfig{
		Name: "freeinference/x", BaseURL: srv.URL, APIKey: "k", Model: "x",
	})
	out, err := p.CompleteBatch(context.Background(), []string{"p0", "p1"})
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 2 || out[0] != "A" || out[1] != "B" {
		t.Fatalf("outputs = %v", out)
	}
	// ONE request, whose user message carries a JSON array of labelled prompts.
	msgs, _ := rec.body["messages"].([]any)
	m0, _ := msgs[0].(map[string]any)
	content, _ := m0["content"].(string)
	if !strings.Contains(content, "Prompts:") || !strings.Contains(content, `"id":"0"`) || !strings.Contains(content, `"prompt":"p1"`) {
		t.Fatalf("batch envelope content = %q", content)
	}

	// Missing id -> error, never a silent misalignment.
	srv2, _ := newChatServer(t, 0, okResponse(`{"results":[{"id":"0","content":"A"}]}`), nil)
	p2 := NewHTTPProvider(HTTPProviderConfig{Name: "freeinference/x", BaseURL: srv2.URL, APIKey: "k", Model: "x"})
	if _, err := p2.CompleteBatch(context.Background(), []string{"p0", "p1"}); err == nil {
		t.Fatal("missing id must error")
	}
}

// TestHTTPStatusErrors: 429 (with Retry-After) and 5xx are retryable; 401/400/
// 403/404 are not; errors are structured HTTPStatusError values.
func TestHTTPStatusErrors(t *testing.T) {
	cases := []struct {
		status    int
		ra        string
		retryable bool
	}{
		{429, "2", true},
		{500, "", true},
		{503, "", true},
		{401, "", false},
		{400, "", false},
		{403, "", false},
		{404, "", false},
	}
	for _, c := range cases {
		hdr := map[string]string{}
		if c.ra != "" {
			hdr["Retry-After"] = c.ra
		}
		srv, _ := newChatServer(t, c.status, `{"error":"nope"}`, hdr)
		p := NewHTTPProvider(HTTPProviderConfig{Name: "prov/m", BaseURL: srv.URL, APIKey: "k", Model: "m"})
		_, err := p.Complete(context.Background(), "hi")
		if err == nil {
			t.Fatalf("status %d: want error", c.status)
		}
		var he *HTTPStatusError
		if !errors.As(err, &he) {
			t.Fatalf("status %d: not HTTPStatusError: %T %v", c.status, err, err)
		}
		if he.StatusCode != c.status || he.Provider != "prov/m" {
			t.Fatalf("status %d: err = %+v", c.status, he)
		}
		if he.Retryable() != c.retryable || IsRetryable(err) != c.retryable {
			t.Fatalf("status %d retryable = %v/%v, want %v", c.status, he.Retryable(), IsRetryable(err), c.retryable)
		}
		if c.ra != "" && he.RetryAfter != 2*time.Second {
			t.Fatalf("status %d RetryAfter = %v, want 2s", c.status, he.RetryAfter)
		}
	}
}

// TestTimeoutRetryable: an elapsed request timeout is a retryable error.
func TestTimeoutRetryable(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(2 * time.Second):
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(srv.Close)
	p := NewHTTPProvider(HTTPProviderConfig{
		Name: "slow/m", BaseURL: srv.URL, APIKey: "k", Model: "m", Timeout: 40 * time.Millisecond,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	_, err := p.Complete(ctx, "hi")
	if err == nil {
		t.Fatal("timeout must error")
	}
	if !IsRetryable(err) {
		t.Fatalf("timeout must be retryable: %v", err)
	}
}

// TestQuotaDecoding: usage.quota is decoded when present and ignored when
// omitted (no error).
func TestQuotaDecoding(t *testing.T) {
	body := `{"choices":[{"message":{"content":"ok"}}],"usage":{"quota":{"remaining_usd":3.25,"reset_at":"2026-12-18T00:00:00Z"}}}`
	srv, _ := newChatServer(t, 0, body, nil)
	p := NewHTTPProvider(HTTPProviderConfig{Name: "freeinference/m", BaseURL: srv.URL, APIKey: "k", Model: "m"})
	if _, err := p.Complete(context.Background(), "hi"); err != nil {
		t.Fatal(err)
	}
	q, ok := p.Quota()
	if !ok || q.RemainingUSD != 3.25 || q.ResetAt != "2026-12-18T00:00:00Z" {
		t.Fatalf("quota = %+v ok=%v", q, ok)
	}

	// No usage.quota -> no error, Quota() ok=false.
	srv2, _ := newChatServer(t, 0, okResponse("ok"), nil)
	p2 := NewHTTPProvider(HTTPProviderConfig{Name: "openrouter/m", BaseURL: srv2.URL, APIKey: "k", Model: "m"})
	if _, err := p2.Complete(context.Background(), "hi"); err != nil {
		t.Fatal(err)
	}
	if _, ok := p2.Quota(); ok {
		t.Fatal("quota should be absent for a provider that omits it")
	}
}

// TestBuildProvidersSkipsMissingKeys: missing/empty APIKeys, unknown providers,
// and malformed refs are skipped without crashing; defaults resolve base URLs.
func TestBuildProvidersSkipsMissingKeys(t *testing.T) {
	refs := []string{
		"openrouter/google/gemma-4-31b-it:free", // has key -> built
		"freeinference/deepseek-v4-flash",       // empty key -> skipped
		"google/gemini-2.5-pro",                 // no endpoint entry -> skipped
		"unknown/some-model",                    // unknown provider -> skipped
		"no-slash-ref",                          // malformed -> skipped
	}
	provs, skipped := BuildProviders(refs, map[string]ProviderEndpoint{
		"openrouter":    {ID: "openrouter", APIKey: "or-key"},
		"freeinference": {ID: "freeinference", BaseURL: "https://freeinference.org/v1", APIKey: ""},
	})
	if len(provs) != 1 {
		t.Fatalf("providers = %d, want 1", len(provs))
	}
	if provs[0].Name() != "openrouter/google/gemma-4-31b-it:free" {
		t.Fatalf("name = %q", provs[0].Name())
	}
	if len(skipped) != 4 {
		t.Fatalf("skipped = %v, want 4", skipped)
	}
	// Preset base URL resolved when the endpoint omits BaseURL; headers preset
	// applied for openrouter; default timeout 30s.
	hp, ok := provs[0].(*HTTPProvider)
	if !ok {
		t.Fatalf("provider type = %T", provs[0])
	}
	cfg := hp.Config()
	if cfg.BaseURL != "https://openrouter.ai/api/v1" {
		t.Fatalf("default base = %q", cfg.BaseURL)
	}
	if cfg.Timeout != 30*time.Second {
		t.Fatalf("default timeout = %v", cfg.Timeout)
	}
	if cfg.Headers["HTTP-Referer"] == "" || cfg.Headers["X-Title"] != "kalshi-engine" {
		t.Fatalf("openrouter default headers = %v", cfg.Headers)
	}
	if cfg.Model != "google/gemma-4-31b-it:free" {
		t.Fatalf("remote model = %q", cfg.Model)
	}
	// All 5 default base URLs are present.
	for _, id := range []string{"openrouter", "freeinference", "google", "opencode_zen", "opencode_go"} {
		if u, ok := ProviderDefaultBaseURL(id); !ok || !strings.HasPrefix(u, "https://") {
			t.Fatalf("preset %s base = %q ok=%v", id, u, ok)
		}
	}
	// Endpoint headers override defaults; custom base is honoured.
	provs2, _ := BuildProviders([]string{"opencode_go/x"}, map[string]ProviderEndpoint{
		"opencode_go": {ID: "opencode_go", BaseURL: "https://custom.example/v1", APIKey: "k",
			Headers: map[string]string{"X-Title": "override"}},
	})
	cfg2 := provs2[0].(*HTTPProvider).Config()
	if cfg2.BaseURL != "https://custom.example/v1" || cfg2.Headers["X-Title"] != "override" ||
		cfg2.Headers["x-opencode-client"] != "kalshi-engine" {
		t.Fatalf("overrides = %+v", cfg2)
	}
	_ = fmt.Sprint
}
