// v2.9 §15.9 pluggable embedding provider seam.
//
// The existing Embedder type in embed.go remains the durable memory consumer
// (kept for M0-M6 compatibility); this file defines the provider contract and
// its two implementations. Provider is the interface type for the seam.
package embed

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"kalshi-v2/internal/domain"
)

// Provider is the §15.9 embedding provider contract. (Named Provider to avoid
// colliding with the existing durable consumer type Embedder.)
type Provider interface {
	ID() string
	Dim() int
	Version() string
	Embed(ctx context.Context, texts []string) ([][]float32, error)
}

// Compatibility aliases for callers using the longer seam names.
type EmbedderProvider = Provider
type EmbeddingProvider = Provider

// ProviderConfig selects the active embedding provider.
type ProviderConfig struct {
	Provider string // deterministic|freeinference
	Model    string // default bge-m3
	BaseURL  string // default https://freeinference.org/v1
	APIKey   string
	Timeout  time.Duration
}

// NewProvider builds the configured provider. With no FREEINFERENCE_API_KEY
// (or an empty key) a "freeinference" selection falls back to the offline
// deterministic 1.0 provider without error spam.
func NewProvider(cfg ProviderConfig) (Provider, error) {
	p, _, err := NewProviderWithInfo(cfg)
	return p, err
}

// NewProviderWithInfo is NewProvider plus fallback=true when a missing key
// downgraded freeinference to deterministic.
func NewProviderWithInfo(cfg ProviderConfig) (Provider, bool, error) {
	name := strings.ToLower(strings.TrimSpace(cfg.Provider))
	if name == "" {
		name = "deterministic"
	}
	switch name {
	case "deterministic":
		return NewDeterministicProvider(), false, nil
	case "freeinference":
		if strings.TrimSpace(cfg.APIKey) == "" {
			return NewDeterministicProvider(), true, nil
		}
		return NewFreeInferenceProvider(FreeInferenceConfig{
			BaseURL: cfg.BaseURL, APIKey: cfg.APIKey, Model: cfg.Model, Timeout: cfg.Timeout,
		}), false, nil
	default:
		return nil, false, fmt.Errorf("embed: unknown provider %q (deterministic|freeinference)", cfg.Provider)
	}
}

// DeterministicProvider is the offline/replay-safe default provider:
// ID "deterministic", Dim 8, Version "1.0".
type DeterministicProvider struct{}

// DeterministicEmbedder is a convenience alias for the default provider type.
type DeterministicEmbedder = DeterministicProvider

// FreeInferenceClient is a convenience alias for the hosted HTTP client type.
type FreeInferenceClient = FreeInferenceProvider

func NewDeterministicProvider() *DeterministicProvider { return &DeterministicProvider{} }

// NewDeterministicEmbedder is an alias constructor for NewDeterministicProvider.
func NewDeterministicEmbedder() *DeterministicProvider { return NewDeterministicProvider() }

func (*DeterministicProvider) ID() string      { return "deterministic" }
func (*DeterministicProvider) Dim() int        { return VectorDim }
func (*DeterministicProvider) Version() string { return VectorVersion }

func (p *DeterministicProvider) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out := make([][]float32, len(texts))
	for i, text := range texts {
		out[i] = deterministicTextVector(text)
	}
	return out, nil
}

func deterministicTextVector(text string) []float32 {
	// Dynamic slice sized by Dim(); no fixed [8]float32 assumption.
	v := make([]float32, VectorDim)
	v[0] = HashF(text)
	h := fnv.New64a()
	_, _ = h.Write([]byte("len:" + strconv.Itoa(len(text))))
	v[1] = HashF(strconv.FormatUint(h.Sum64(), 16))
	sum := sha256.Sum256([]byte(text))
	for i := 2; i < VectorDim; i++ {
		b := sum[(i-2)%len(sum)]
		v[i] = float32(b) / 255.0
	}
	return v
}

// FreeInferenceConfig configures the pure net/http freeinference client.
type FreeInferenceConfig struct {
	BaseURL    string        // default https://freeinference.org/v1
	APIKey     string        // FREEINFERENCE_API_KEY
	Model      string        // default bge-m3
	Timeout    time.Duration // default 30s
	HTTPClient *http.Client  // optional (tests)
}

const (
	FreeInferenceDefaultBaseURL = "https://freeinference.org/v1"
	FreeInferenceDefaultModel   = "bge-m3"
	FreeInferenceDim            = 1024
	FreeInferenceVersion        = "2.0"
)

// FreeInferenceProvider is the OpenAI-compatible pure net/http client:
// POST {base}/embeddings with model bge-m3, 1024-d, vector_version 2.0. BGE-M3
// is not Matryoshka-trained; any response dim != 1024 is rejected.
type FreeInferenceProvider struct {
	baseURL string
	apiKey  string
	model   string
	hc      *http.Client
}

// NewFreeInference is an alias constructor for NewFreeInferenceProvider.
func NewFreeInference(cfg FreeInferenceConfig) *FreeInferenceProvider {
	return NewFreeInferenceProvider(cfg)
}

func NewFreeInferenceProvider(cfg FreeInferenceConfig) *FreeInferenceProvider {
	base := strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if base == "" {
		base = FreeInferenceDefaultBaseURL
	}
	model := strings.TrimSpace(cfg.Model)
	if model == "" {
		model = FreeInferenceDefaultModel
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: timeout}
	}
	return &FreeInferenceProvider{baseURL: base, apiKey: cfg.APIKey, model: model, hc: hc}
}

func (p *FreeInferenceProvider) ID() string      { return p.model }
func (p *FreeInferenceProvider) Dim() int        { return FreeInferenceDim }
func (p *FreeInferenceProvider) Version() string { return FreeInferenceVersion }

// ProviderError is a classified provider HTTP/transport error used by the
// retry/circuit breaker.
type ProviderError struct {
	StatusCode int
	RetryAfter time.Duration
	Body       string
	Err        error
}

func (e *ProviderError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("embed provider: %v", e.Err)
	}
	return fmt.Sprintf("embed provider: HTTP %d: %s", e.StatusCode, e.Body)
}
func (e *ProviderError) Unwrap() error { return e.Err }

// IsRetryableEmbedError marks 429/5xx/timeout/transport errors retryable; other
// 4xx are immediate failures.
func IsRetryableEmbedError(err error) bool {
	if err == nil {
		return false
	}
	var pe *ProviderError
	if errors.As(err, &pe) {
		if pe.StatusCode == http.StatusTooManyRequests || pe.StatusCode >= 500 || pe.StatusCode == http.StatusRequestTimeout {
			return true
		}
		if pe.StatusCode >= 400 && pe.StatusCode < 500 {
			return false
		}
		if pe.Err != nil {
			return isTimeoutOrTransport(pe.Err)
		}
		return false
	}
	return isTimeoutOrTransport(err)
}

func isTimeoutOrTransport(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return true
	}
	return true // connection reset/DNS/transport: transient
}

// RetryAfterOf extracts an honored Retry-After duration (if any).
func RetryAfterOf(err error) time.Duration {
	var pe *ProviderError
	if errors.As(err, &pe) {
		return pe.RetryAfter
	}
	return 0
}

func parseRetryAfter(v string, now time.Time) time.Duration {
	v = strings.TrimSpace(v)
	if v == "" {
		return 0
	}
	if secs, err := strconv.Atoi(v); err == nil && secs > 0 {
		return time.Duration(secs) * time.Second
	}
	if t, err := http.ParseTime(v); err == nil {
		d := t.Sub(now)
		if d > 0 {
			return d
		}
	}
	return 0
}

type freeInferenceRequest struct {
	Model string   `json:"model"`
	Input []string `json:"input"`
}

type freeInferenceResponse struct {
	Data []struct {
		Index     int       `json:"index"`
		Embedding []float32 `json:"embedding"`
	} `json:"data"`
	Usage struct {
		PromptTokens int `json:"prompt_tokens"`
		TotalTokens  int `json:"total_tokens"`
	} `json:"usage"`
	Error *struct {
		Message string `json:"message"`
	} `json:"error,omitempty"`
}

func (p *FreeInferenceProvider) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	if len(texts) == 0 {
		return [][]float32{}, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, &ProviderError{Err: err}
	}
	endpoint := p.baseURL
	if !strings.HasSuffix(endpoint, "/embeddings") {
		endpoint += "/embeddings"
	}
	body, err := json.Marshal(freeInferenceRequest{Model: p.model, Input: texts})
	if err != nil {
		return nil, &ProviderError{Err: err}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, &ProviderError{Err: err}
	}
	req.Header.Set("Content-Type", "application/json")
	if p.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+p.apiKey)
	}
	resp, err := p.hc.Do(req)
	if err != nil {
		return nil, &ProviderError{Err: err}
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return nil, &ProviderError{Err: err}
	}
	if resp.StatusCode != http.StatusOK {
		return nil, &ProviderError{
			StatusCode: resp.StatusCode,
			RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After"), time.Now().UTC()),
			Body:       truncateBody(string(raw), 300),
		}
	}
	var parsed freeInferenceResponse
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, &ProviderError{Err: fmt.Errorf("decode response: %w", err)}
	}
	if parsed.Error != nil && parsed.Error.Message != "" {
		return nil, &ProviderError{StatusCode: 400, Body: parsed.Error.Message}
	}
	// Strict whole-batch rejection: a partial provider response (fewer/more
	// rows than inputs) is rejected rather than partially mapped by array
	// position. Mapping a partial response risks silently attaching an
	// embedding to the wrong job/text; rejecting the whole batch makes the
	// worker retry it idempotently (job IDs/text hashes are recorded, and
	// embed_jobs keys are UNIQUE) with no silent data loss or mislabeling.
	if len(parsed.Data) != len(texts) {
		return nil, &ProviderError{Err: fmt.Errorf("returned %d embeddings for %d texts (strict whole-batch rejection; retry)", len(parsed.Data), len(texts))}
	}
	out := make([][]float32, len(texts))
	seen := make([]bool, len(texts))
	for _, d := range parsed.Data {
		if d.Index < 0 || d.Index >= len(texts) || seen[d.Index] {
			return nil, &ProviderError{Err: fmt.Errorf("invalid/duplicate embedding index %d", d.Index)}
		}
		if len(d.Embedding) != FreeInferenceDim {
			return nil, &ProviderError{Err: fmt.Errorf("embedding dimension mismatch: got %d, want %d (BGE-M3 Matryoshka truncation prohibited)", len(d.Embedding), FreeInferenceDim)}
		}
		out[d.Index] = append([]float32(nil), d.Embedding...)
		seen[d.Index] = true
	}
	return out, nil
}

func truncateBody(s string, n int) string {
	s = strings.TrimSpace(s)
	if len(s) > n {
		return s[:n] + "…"
	}
	return s
}

// EmbedTextInput carries the point-in-time fields for one market text
// (ticker, context_fingerprint) as of AsOf (I9).
type EmbedTextInput struct {
	Ticker             string
	ContextFingerprint string
	Series             string
	Domain             string
	Category           string
	StrikeBucket       string
	CloseAt            time.Time
	AsOf               time.Time
	Book               domain.Book
	ResearchSummary    string
	ResearchAt         time.Time
	Facts              []TextFact
	MaxTokens          int // hard cap; default 8000
}

// TextFact is one point-in-time fact eligible for embedding text.
type TextFact struct {
	At         time.Time
	Kind       string
	Text       string
	SourceTier string
}

// BuildEmbedText constructs one deterministic public market text per
// (ticker, context_fingerprint) as of AsOf (I9), excludes operator notes /
// account IDs / keys, and enforces the 8,000-token hard cap with
// sentence-boundary truncation. Returns (text, tokenEstimate, truncated).
func BuildEmbedText(in EmbedTextInput) (string, int, bool) {
	maxTokens := in.MaxTokens
	if maxTokens <= 0 {
		maxTokens = 8000
	}
	var b strings.Builder
	b.WriteString("ticker: " + sanitizeEmbedLine(in.Ticker) + "\n")
	b.WriteString("context_fingerprint: " + sanitizeEmbedLine(in.ContextFingerprint) + "\n")
	b.WriteString("series: " + sanitizeEmbedLine(in.Series) + "\n")
	b.WriteString("domain: " + sanitizeEmbedLine(in.Domain) + "\n")
	b.WriteString("category: " + sanitizeEmbedLine(in.Category) + "\n")
	b.WriteString("strike_bucket: " + sanitizeEmbedLine(in.StrikeBucket) + "\n")
	if !in.CloseAt.IsZero() {
		horizon := ""
		if !in.AsOf.IsZero() {
			d := in.CloseAt.Sub(in.AsOf)
			horizon = d.Round(time.Minute).String()
		}
		if horizon == "" {
			horizon = in.CloseAt.UTC().Format(time.RFC3339)
		}
		b.WriteString("close_horizon: " + horizon + "\n")
	}
	b.WriteString("book: " + normalizedBookString(in.Book) + "\n")
	if in.ResearchSummary != "" && (in.ResearchAt.IsZero() || in.AsOf.IsZero() || !in.ResearchAt.After(in.AsOf)) {
		if clean := sanitizeEmbedBlock(in.ResearchSummary); clean != "" {
			b.WriteString("research: " + clean + "\n")
		}
	}
	if len(in.Facts) > 0 {
		facts := append([]TextFact(nil), in.Facts...)
		// Stable chronological order (I9 point-in-time).
		for i := 1; i < len(facts); i++ {
			for j := i; j > 0 && facts[j].At.Before(facts[j-1].At); j-- {
				facts[j], facts[j-1] = facts[j-1], facts[j]
			}
		}
		var kept []string
		for _, f := range facts {
			if !f.At.IsZero() && !in.AsOf.IsZero() && f.At.After(in.AsOf) {
				continue // I9: never embed a fact observed after as_of
			}
			if strings.EqualFold(f.SourceTier, "operator") ||
				strings.Contains(strings.ToLower(f.Kind), "operator") ||
				strings.Contains(strings.ToLower(f.Kind), "note") {
				continue // operator notes excluded
			}
			clean := sanitizeEmbedLine(f.Text)
			if clean == "" {
				continue
			}
			ts := ""
			if !f.At.IsZero() {
				ts = f.At.UTC().Format(time.RFC3339)
			}
			kept = append(kept, ts+" "+f.Kind+": "+clean)
		}
		if len(kept) > 0 {
			b.WriteString("facts: " + strings.Join(kept, " | ") + "\n")
		}
	}
	text := strings.TrimSpace(b.String())
	truncated := false
	if EstimateTokens(text) > maxTokens {
		text, truncated = truncateAtSentence(text, maxTokens)
	}
	return text, EstimateTokens(text), truncated
}

// ConstructEmbedText is an alias for BuildEmbedText.
func ConstructEmbedText(in EmbedTextInput) (string, int, bool) { return BuildEmbedText(in) }

func normalizedBookString(b domain.Book) string {
	ptr := func(p *float64) string {
		if p == nil {
			return "na"
		}
		return strconv.FormatFloat(*p, 'f', 4, 64)
	}
	mid, spread := 0.0, 0.0
	if b.YesBid != nil {
		ask := b.YesAsk
		if ask > 0 {
			mid = (*b.YesBid + ask) / 2
			spread = ask - *b.YesBid
		}
	}
	return fmt.Sprintf("yes_bid=%s yes_ask=%.4f no_bid=%s no_ask=%.4f depth=%.0f mid=%.4f spread=%.4f stale=%t",
		ptr(b.YesBid), b.YesAsk, ptr(b.NoBid), b.NoAsk, b.YesSize, mid, spread, b.Stale)
}

func sanitizeEmbedLine(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	if containsSensitiveMarker(s) {
		return ""
	}
	s = strings.ReplaceAll(s, "\r", " ")
	s = strings.ReplaceAll(s, "\n", " ")
	return s
}

func sanitizeEmbedBlock(s string) string {
	lines := strings.Split(s, "\n")
	var kept []string
	for _, l := range lines {
		if clean := sanitizeEmbedLine(l); clean != "" {
			kept = append(kept, clean)
		}
	}
	return strings.Join(kept, " ")
}

func containsSensitiveMarker(s string) bool {
	ls := strings.ToLower(s)
	for _, m := range []string{
		"kalshi-access-key", "kalshi_key", "kalshi_key_id", "freeinference_api_key",
		"api_key", "api-key", "account_id", "account id", "operator note", "operator_note",
		"password", "secret", "bearer ", "authorization:",
	} {
		if strings.Contains(ls, m) {
			return true
		}
	}
	return false
}

// EstimateTokens is the deterministic token estimate used for the hard cap
// (4 bytes/token, rounded up).
func EstimateTokens(s string) int {
	if s == "" {
		return 0
	}
	return (len([]byte(s)) + 3) / 4
}

func truncateAtSentence(text string, maxTokens int) (string, bool) {
	maxBytes := maxTokens * 4
	if maxBytes >= len(text) {
		return text, false
	}
	cut := text[:maxBytes]
	// Prefer a sentence boundary (. ! ? or newline) in the cut region.
	lastBoundary := -1
	for i := len(cut) - 1; i >= 0; i-- {
		switch cut[i] {
		case '.', '!', '?', '\n':
			if i == len(cut)-1 || cut[i+1] == ' ' || cut[i+1] == '\n' || cut[i] == '\n' {
				lastBoundary = i + 1
			}
		}
		if lastBoundary >= 0 {
			break
		}
	}
	if lastBoundary > 0 {
		cut = cut[:lastBoundary]
	} else {
		// No sentence boundary: trim to the last word boundary.
		if sp := strings.LastIndexAny(cut, " \t\n"); sp > 0 {
			cut = cut[:sp]
		}
	}
	cut = strings.TrimSpace(cut)
	for EstimateTokens(cut) > maxTokens && len(cut) > 0 {
		// Trim back to a rune boundary, then a word if possible.
		cut = cut[:len(cut)-1]
		if !utf8.ValidString(cut) {
			cut = strings.ToValidUTF8(cut, "")
		}
	}
	return cut, true
}

// contentHash returns a stable SHA-256 hex of text (used for job dedupe keys).
func contentHash(text string) string {
	sum := sha256.Sum256([]byte(text))
	return hex.EncodeToString(sum[:])
}
