package research

// §10.4 Pluggable web-search seam: FeedRegistry routes by FeedSpec.Kind prefix
// via RoutingFetcher — kalshi.* -> KalshiFeedClient (P3-governed), web.linkup /
// web.exa / web.tinyfish -> optional net/http adapters ($10.4): strictly
// disabled without the provider API key (zero governor token spend, zero
// fallback spam), per-provider §18.7 breaker + feed.stale, I9 replay snapshots
// cached in memory.db by (entity, topic) with a TTL so sibling tickers share
// one fetch. Web observations are pinned to source_tier news unless the domain
// is official-allowlisted (M3-SPEC §6 / BUILD-SPEC §10.4).

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	"kalshi-v2/internal/domain"
	"kalshi-v2/internal/memory"
)

// WebProvider is one provider adapter (net/http, CGO-free).
type WebProvider interface {
	Kind() string
	Fetch(ctx context.Context, spec FeedSpec, query string) ([]domain.FeedObservationPayload, error)
}

// RoutingFetcher dispatches by FeedSpec.Kind prefix (§10.4).
type RoutingFetcher struct {
	kalshi KalshiFetcher
	web    map[string]WebProvider
	store  *memory.Store
	ttl    time.Duration
}

// NewRoutingFetcher wires the kind router with the optional memory TTL cache.
func NewRoutingFetcher(kalshi KalshiFetcher, web map[string]WebProvider, store *memory.Store, ttl time.Duration) *RoutingFetcher {
	if ttl <= 0 {
		ttl = 300 * time.Second
	}
	return &RoutingFetcher{kalshi: kalshi, web: web, store: store, ttl: ttl}
}

func (r *RoutingFetcher) Fetch(ctx context.Context, spec FeedSpec) ([]domain.FeedObservationPayload, error) {
	switch {
	case strings.HasPrefix(spec.Kind, "kalshi."):
		if r.kalshi != nil {
			return r.kalshi.Fetch(ctx, spec)
		}
		return nil, ErrNoTarget
	case strings.HasPrefix(spec.Kind, "web."):
		p, ok := r.web[spec.Kind]
		if !ok || p == nil {
			return nil, ErrNoTarget // strictly disabled (no provider wired / no key)
		}
		query := renderQuery(spec.QueryTemplate, spec.ID)
		cacheKey := "web:" + spec.ID + ":" + hashQuery(query)
		if r.store != nil {
			if body, ok := r.store.WebSearchCached(cacheKey, r.ttl); ok {
				var cached []domain.FeedObservationPayload
				if json.Unmarshal([]byte(body), &cached) == nil {
					return cached, nil // sibling ticker cache hit (§10.4)
				}
			}
		}
		obs, err := p.Fetch(ctx, spec, query)
		if err != nil {
			return nil, err
		}
		if r.store != nil {
			if b, err := json.Marshal(obs); err == nil {
				_ = r.store.PutWebSearch(cacheKey, string(b))
			}
		}
		return obs, nil
	}
	return nil, ErrNoTarget
}

func renderQuery(tmpl, id string) string {
	if tmpl == "" {
		return id
	}
	return strings.ReplaceAll(tmpl, "{id}", id)
}

func hashQuery(s string) string {
	sum := sha256.Sum256([]byte(s))
	return fmt.Sprintf("%x", sum[:8])
}

// exaAdapter is the §10.4 web.exa adapter (contents.maxAgeHours + highlights,
// never deprecated livecrawl; raw excerpts so the Verifier controls evidence).
type exaAdapter struct {
	apiKey     string
	base       string
	hc         *http.Client
	official   map[string]bool
	maxResults int
}

func NewExaAdapter(apiKey, base string, official []string, maxResults int) *exaAdapter {
	m := map[string]bool{}
	for _, d := range official {
		m[strings.ToLower(d)] = true
	}
	if maxResults <= 0 {
		maxResults = 5
	}
	return &exaAdapter{apiKey: apiKey, base: base, hc: &http.Client{Timeout: 10 * time.Second},
		official: m, maxResults: maxResults}
}

func (a *exaAdapter) Kind() string { return "web.exa" }

type exaReq struct {
	Query    string `json:"query"`
	Contents struct {
		MaxAgeHours int  `json:"maxAgeHours"`
		Highlights  bool `json:"highlights"`
	} `json:"contents"`
	NumResults int `json:"numResults"`
}

func (a *exaAdapter) Fetch(ctx context.Context, spec FeedSpec, query string) ([]domain.FeedObservationPayload, error) {
	if a.apiKey == "" {
		return nil, ErrNoTarget // strictly disabled when EXA_API_KEY absent
	}
	req := exaReq{Query: query, NumResults: a.maxResults}
	req.Contents.MaxAgeHours = 168
	req.Contents.Highlights = true
	body, _ := json.Marshal(req)
	// M3-AUD-05: Exa search endpoint is /search (never /query).
	hreq, err := http.NewRequestWithContext(ctx, http.MethodPost, a.base+"/search", strings.NewReader(string(body)))
	if err != nil {
		return nil, err
	}
	hreq.Header.Set("Content-Type", "application/json")
	hreq.Header.Set("x-api-key", a.apiKey)
	resp, err := a.hc.Do(hreq)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		// Non-2xx -> error so the per-provider circuit breaker trips (§10.4).
		return nil, fmt.Errorf("web.exa: HTTP %d", resp.StatusCode)
	}
	var out struct {
		Results []struct {
			Title         string   `json:"title"`
			URL           string   `json:"url"`
			Highlights    []string `json:"highlights"`
			Text          string   `json:"text"`
			PublishedDate string   `json:"publishedDate"`
		} `json:"results"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	var obs []domain.FeedObservationPayload
	for _, r := range out.Results {
		excerpt := ""
		if len(r.Highlights) > 0 {
			excerpt = r.Highlights[0]
		} else if r.Text != "" {
			excerpt = r.Text
		}
		if len(excerpt) > 240 {
			excerpt = excerpt[:240]
		}
		tier := "news"
		if isOfficial(r.URL, a.official) {
			tier = "official"
		}
		obs = append(obs, domain.FeedObservationPayload{
			FeedID: spec.ID, Key: "web", Value: 0, Text: excerpt, Source: r.URL, Tier: tier,
			At: time.Now().UTC(),
		})
	}
	return obs, nil
}

func isOfficial(raw string, official map[string]bool) bool {
	for d := range official {
		if strings.Contains(strings.ToLower(raw), d) {
			return true
		}
	}
	return false
}

// genericWebAdapter is web.linkup / web.tinyfish: one POST wire with either
// provider's header; kept minimal for §10.4 parity (structured excerpts).
type genericWebAdapter struct {
	kind, apiKey, base, keyHeader string
	hc                            *http.Client
	maxResults                    int
}

func NewGenericWebAdapter(kind, apiKey, base, keyHeader string, maxResults int) *genericWebAdapter {
	if maxResults <= 0 {
		maxResults = 5
	}
	return &genericWebAdapter{kind: kind, apiKey: apiKey, base: base, keyHeader: keyHeader,
		hc: &http.Client{Timeout: 10 * time.Second}, maxResults: maxResults}
}

func (a *genericWebAdapter) Kind() string { return a.kind }

func (a *genericWebAdapter) Fetch(ctx context.Context, spec FeedSpec, query string) ([]domain.FeedObservationPayload, error) {
	if a.apiKey == "" {
		return nil, ErrNoTarget
	}
	req, _ := json.Marshal(map[string]any{"query": query, "max_results": a.maxResults})
	hreq, err := http.NewRequestWithContext(ctx, http.MethodPost, a.base, strings.NewReader(string(req)))
	if err != nil {
		return nil, err
	}
	hreq.Header.Set("Content-Type", "application/json")
	hreq.Header.Set(a.keyHeader, a.apiKey)
	resp, err := a.hc.Do(hreq)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("web.%s: HTTP %d", a.kind, resp.StatusCode)
	}
	var m map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&m); err != nil {
		return nil, err
	}
	// lenient: websearch-style {results:[{title,url,text}]} or {data:[...]}
	var obs []domain.FeedObservationPayload
	collect := func(items []any) {
		for _, it := range items {
			row, _ := it.(map[string]any)
			text, _ := row["text"].(string)
			title, _ := row["title"].(string)
			u, _ := row["url"].(string)
			if text == "" {
				text = title
			}
			if len(text) > 240 {
				text = text[:240]
			}
			obs = append(obs, domain.FeedObservationPayload{
				FeedID: spec.ID, Key: "web", Value: 0, Text: text, Source: u, Tier: "news",
				At: time.Now().UTC(),
			})
		}
	}
	if rows, ok := m["results"].([]any); ok {
		collect(rows)
	}
	if len(obs) == 0 {
		if rows, ok := m["data"].([]any); ok {
			collect(rows)
		}
	}
	return obs, nil
}

// ApiKey is the §18.2 env lookup helper (never logged).
func ApiKey(env string) string { return os.Getenv(env) }
