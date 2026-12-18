package research

// PROVIDERS-A §1 (v2.9 provider core): unified OpenAI-compatible chat client.
// Pure net/http (CGO_ENABLED=0), zero external SDKs. Implements BOTH Provider
// (Name/Complete) and BatchProvider (CompleteBatch, §10.6.1).
//
// Wire: POST {baseURL}/chat/completions with `Authorization: Bearer <key>` and
// `Content-Type: application/json`, configurable timeout (default 30s) and
// optional extra headers (e.g. HTTP-Referer/X-Title for openrouter,
// x-opencode-client for opencode_go).
//
// Errors are STRUCTURED so ModelRouter can distinguish retryable (429 with
// Retry-After, 5xx, timeout) from non-retryable (400/401/403/404) — see
// HTTPStatusError and IsRetryable.
//
// Optional inline `usage.quota` ({remaining_usd, reset_at}, e.g. freeinference)
// is decoded when present and never fails a provider that omits it.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// DefaultProviderTimeout is the per-request timeout (§ configurable).
const DefaultProviderTimeout = 30 * time.Second

// ProviderQuota is the optional inline usage quota some providers return
// (freeinference: usage.quota.{remaining_usd, reset_at}).
type ProviderQuota struct {
	RemainingUSD float64
	ResetAt      string
}

// HTTPProviderConfig configures one OpenAI-compatible provider.
type HTTPProviderConfig struct {
	// Name is the FULL modelRef (e.g. "freeinference/deepseek-v4-flash") —
	// Provider.Name() returns exactly this so ModelRouter ladder lookup and
	// modelsUseProvider(..., "freeinference") match 1:1.
	Name string
	// BaseURL is the OpenAI-compatible API root (no trailing slash), e.g.
	// https://openrouter.ai/api/v1 — requests go to {BaseURL}/chat/completions.
	BaseURL string
	// APIKey is sent as `Authorization: Bearer <key>` (never logged).
	APIKey string
	// Model is the REMOTE model id (everything after the first "/" in the
	// modelRef — may itself contain slashes, e.g. "google/gemma-4-31b-it:free").
	Model string
	// Headers are extra per-request headers (e.g. HTTP-Referer, X-Title,
	// x-opencode-client).
	Headers map[string]string
	// Timeout defaults to 30s when zero.
	Timeout time.Duration
	// HTTPClient optionally injects a preconfigured client (tests); when nil a
	// client with Timeout is used.
	HTTPClient *http.Client
	// MaxTokens optionally caps the completion (max_tokens), omitted when 0.
	MaxTokens int
}

// HTTPProvider is one OpenAI-compatible chat provider (Provider + BatchProvider).
type HTTPProvider struct {
	name      string
	baseURL   string
	apiKey    string
	model     string
	headers   map[string]string
	timeout   time.Duration
	hc        *http.Client
	maxTokens int
	quota     atomic.Pointer[ProviderQuota]
}

// NewHTTPProvider builds the client. Timeout defaults to 30s; a nil HTTPClient
// is replaced with one carrying that timeout.
func NewHTTPProvider(cfg HTTPProviderConfig) *HTTPProvider {
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = DefaultProviderTimeout
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: timeout}
	}
	headers := map[string]string{}
	for k, v := range cfg.Headers {
		headers[k] = v
	}
	return &HTTPProvider{
		name: strings.TrimSpace(cfg.Name), baseURL: strings.TrimSuffix(strings.TrimSpace(cfg.BaseURL), "/"),
		apiKey: cfg.APIKey, model: cfg.Model, headers: headers,
		timeout: timeout, hc: hc, maxTokens: cfg.MaxTokens,
	}
}

// Name implements Provider — the FULL modelRef (not the bare provider id).
func (p *HTTPProvider) Name() string { return p.name }

// Config returns a copy of the effective configuration (telemetry/tests).
func (p *HTTPProvider) Config() HTTPProviderConfig {
	headers := map[string]string{}
	for k, v := range p.headers {
		headers[k] = v
	}
	return HTTPProviderConfig{
		Name: p.name, BaseURL: p.baseURL, APIKey: p.apiKey, Model: p.model,
		Headers: headers, Timeout: p.timeout, MaxTokens: p.maxTokens,
	}
}

// Quota returns the last decoded usage.quota (ok=false when the provider has
// never returned one — providers that omit it are unaffected).
func (p *HTTPProvider) Quota() (ProviderQuota, bool) {
	q := p.quota.Load()
	if q == nil {
		return ProviderQuota{}, false
	}
	return *q, true
}

// HTTPStatusError is the structured non-2xx failure (distinguishes retryable
// vs non-retryable so ModelRouter can back off or fail over intelligently).
type HTTPStatusError struct {
	Provider   string
	StatusCode int
	Status     string
	Body       string
	RetryAfter time.Duration // parsed from the Retry-After header when present
}

func (e *HTTPStatusError) Error() string {
	msg := fmt.Sprintf("provider %s: HTTP %d %s", e.Provider, e.StatusCode, e.Status)
	if e.RetryAfter > 0 {
		msg += fmt.Sprintf(" (retry-after %s)", e.RetryAfter)
	}
	if e.Body != "" {
		msg += ": " + e.Body
	}
	return msg
}

// Retryable reports whether the status is transient: 429 (rate limited, with
// optional Retry-After) or any 5xx. 400/401/403/404 are NOT retryable.
func (e *HTTPStatusError) Retryable() bool {
	return e.StatusCode == http.StatusTooManyRequests ||
		(e.StatusCode >= 500 && e.StatusCode <= 599)
}

// IsRetryable reports whether a provider error is transient: a retryable
// HTTPStatusError (429/5xx), a context deadline, or a net timeout.
func IsRetryable(err error) bool {
	if err == nil {
		return false
	}
	var he *HTTPStatusError
	if errors.As(err, &he) {
		return he.Retryable()
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return true
	}
	return false
}

// Complete implements Provider: one chat completion for one prompt.
func (p *HTTPProvider) Complete(ctx context.Context, prompt string) (string, error) {
	out, err := p.chat(ctx, prompt)
	return out, err
}

// CompleteBatch implements BatchProvider (§10.6.1). ONE HTTP request:
//   - len(prompts) == 1: the single prompt IS the transport envelope (the
//     pipeline's §10.6.1 batch prompt) — the raw completion is returned as the
//     one result.
//   - len(prompts) > 1: the user message carries a JSON array of labelled
//     prompts demanding {"results":[{"id","content"}]}; outputs are returned in
//     input order (a missing id is an error).
func (p *HTTPProvider) CompleteBatch(ctx context.Context, prompts []string) ([]string, error) {
	if len(prompts) == 0 {
		return nil, nil
	}
	if len(prompts) == 1 {
		out, err := p.chat(ctx, prompts[0])
		if err != nil {
			return nil, err
		}
		return []string{out}, nil
	}
	content := buildMultiPromptContent(prompts)
	out, err := p.chat(ctx, content)
	if err != nil {
		return nil, err
	}
	var env struct {
		Results []struct {
			ID      string `json:"id"`
			Content string `json:"content"`
		} `json:"results"`
	}
	if err := json.Unmarshal([]byte(out), &env); err != nil {
		return nil, fmt.Errorf("provider %s: batch parse: %w", p.name, err)
	}
	byID := map[string]string{}
	for _, r := range env.Results {
		byID[r.ID] = r.Content
	}
	res := make([]string, len(prompts))
	for i := range prompts {
		c, ok := byID[strconv.Itoa(i)]
		if !ok {
			return nil, fmt.Errorf("provider %s: batch response missing id %d", p.name, i)
		}
		res[i] = c
	}
	return res, nil
}

// buildMultiPromptContent renders the JSON-array envelope for N prompts.
func buildMultiPromptContent(prompts []string) string {
	var sb strings.Builder
	sb.WriteString("For EACH labelled prompt below return exactly one response.\n")
	sb.WriteString("Respond ONLY with JSON: {\"results\":[{\"id\":\"0\",\"content\":\"<answer>\"}]}\n")
	sb.WriteString("Rules: every id present, unique, no extra text.\nPrompts: ")
	items := make([]map[string]string, 0, len(prompts))
	for i, pr := range prompts {
		items = append(items, map[string]string{"id": strconv.Itoa(i), "prompt": pr})
	}
	b, _ := json.Marshal(items)
	sb.Write(b)
	return sb.String()
}

// chat performs ONE chat completion request and returns the message content.
func (p *HTTPProvider) chat(ctx context.Context, content string) (string, error) {
	payload := map[string]any{
		"model":    p.model,
		"messages": []map[string]string{{"role": "user", "content": content}},
	}
	if p.maxTokens > 0 {
		payload["max_tokens"] = p.maxTokens
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("provider %s: encode request: %w", p.name, err)
	}
	url := p.baseURL + "/chat/completions"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(raw))
	if err != nil {
		return "", fmt.Errorf("provider %s: request: %w", p.name, err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+p.apiKey)
	for k, v := range p.headers {
		req.Header.Set(k, v)
	}

	resp, err := p.hc.Do(req)
	if err != nil {
		// Preserve context.DeadlineExceeded / net timeout so IsRetryable(err)
		// reports timeout as retryable.
		return "", fmt.Errorf("provider %s: %w", p.name, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return "", fmt.Errorf("provider %s: read response: %w", p.name, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", &HTTPStatusError{
			Provider: p.name, StatusCode: resp.StatusCode, Status: resp.Status,
			Body: truncateBody(string(body), 300), RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After")),
		}
	}

	var out struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
		Usage struct {
			Quota json.RawMessage `json:"quota"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return "", fmt.Errorf("provider %s: decode response: %w", p.name, err)
	}
	// Optional inline quota (freeinference-style) — never required.
	if len(out.Usage.Quota) > 0 && !bytes.Equal(bytes.TrimSpace(out.Usage.Quota), []byte("null")) {
		if q := parseProviderQuota(out.Usage.Quota); q != nil {
			p.quota.Store(q)
		}
	}
	if len(out.Choices) == 0 {
		return "", fmt.Errorf("provider %s: empty completion (no choices)", p.name)
	}
	return out.Choices[0].Message.Content, nil
}

// parseProviderQuota decodes usage.quota when present; malformed quota is
// ignored (nil) — it must never fail a provider response.
func parseProviderQuota(raw json.RawMessage) *ProviderQuota {
	var w struct {
		RemainingUSD float64         `json:"remaining_usd"`
		ResetAt      json.RawMessage `json:"reset_at"`
	}
	if err := json.Unmarshal(raw, &w); err != nil {
		return nil
	}
	q := &ProviderQuota{RemainingUSD: w.RemainingUSD}
	if len(w.ResetAt) > 0 && !bytes.Equal(bytes.TrimSpace(w.ResetAt), []byte("null")) {
		var s string
		if json.Unmarshal(w.ResetAt, &s) == nil {
			q.ResetAt = s
		} else {
			q.ResetAt = strings.TrimSpace(string(w.ResetAt))
		}
	}
	return q
}

// parseRetryAfter parses the Retry-After header (seconds or HTTP-date).
func parseRetryAfter(v string) time.Duration {
	v = strings.TrimSpace(v)
	if v == "" {
		return 0
	}
	if secs, err := strconv.ParseFloat(v, 64); err == nil && secs > 0 {
		return time.Duration(secs * float64(time.Second))
	}
	if t, err := http.ParseTime(v); err == nil {
		if d := time.Until(t); d > 0 {
			return d
		}
	}
	return 0
}

func truncateBody(s string, n int) string {
	s = strings.TrimSpace(s)
	if len(s) > n {
		return s[:n] + "…"
	}
	return s
}
