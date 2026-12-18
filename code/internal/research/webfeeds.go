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
	"net/url"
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
		query := renderQuery(spec.QueryTemplate, spec.ID)
		cacheKey := "web:" + spec.ID + ":" + hashQuery(query)
		// Per-feed cache TTL (feeds.<id>.cache_ttl_s) overrides the global.
		ttl := r.ttl
		if spec.CacheTTLS > 0 {
			ttl = time.Duration(spec.CacheTTLS) * time.Second
		}
		if r.store != nil {
			if body, ok := r.store.WebSearchCached(cacheKey, ttl); ok {
				var cached []domain.FeedObservationPayload
				if json.Unmarshal([]byte(body), &cached) == nil {
					return cached, nil // sibling ticker cache hit (§10.4)
				}
			}
		}
		// WIRE-A §2: web.auto delegates through the deterministic priority
		// order; a specific web.* kind tries its provider first, then falls
		// back across other keyed web.* providers (unkeyed / 429 / 5xx /
		// timeout).
		obs, err := r.fetchWebWithFallback(ctx, spec, query)
		if err != nil {
			return nil, err
		}
		// Stamp the fetch timestamp ONCE here: the cached copy keeps this
		// ORIGINAL time, so a sibling cache hit still reports real fetch age
		// for the I9 staleness policy (M3H1-AUD-05).
		now := time.Now().UTC()
		for i := range obs {
			if obs[i].At.IsZero() {
				obs[i].At = now
			}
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
	if maxResults <= 0 {
		maxResults = 5
	}
	return &exaAdapter{apiKey: apiKey, base: base, hc: &http.Client{Timeout: 10 * time.Second},
		official: lowerSet(official), maxResults: maxResults}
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
	n := a.maxResults
	if spec.MaxResults > 0 {
		n = spec.MaxResults // per-feed feeds.<id>.max_results wins
	}
	official := a.official
	if len(spec.OfficialDomains) > 0 {
		official = lowerSet(spec.OfficialDomains) // per-feed official_domains wins
	}
	req := exaReq{Query: query, NumResults: n}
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
		obs = append(obs, webObservation(spec, r.URL, excerpt, r.PublishedDate, official))
	}
	// Belt-and-braces: providers may over-return; never exceed the requested cap.
	if len(obs) > n {
		obs = obs[:n]
	}
	return obs, nil
}

func isOfficial(raw string, official map[string]bool) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return false
	}
	// M3H1-AUD-04: STRICT host matching — never substring. Port stripped,
	// lowercase; only the exact host or a real subdomain (host == d or
	// strings.HasSuffix(host, "."+d)) counts as official.
	host := strings.ToLower(u.Hostname())
	for d := range official {
		d = strings.ToLower(d)
		if host == d || strings.HasSuffix(host, "."+d) {
			return true
		}
	}
	return false
}

// linkupAdapter is the DEDICATED §10.4 web.linkup adapter (M3H1-AUD-03):
// POST https://api.linkup.so/v1/search with Authorization: Bearer <key> and
// body {"q", "depth", "outputType"}, parsing Linkup's actual searchResults
// response schema (answers[0].results[] with name/url/content).
type linkupAdapter struct {
	apiKey     string
	base       string
	hc         *http.Client
	official   map[string]bool
	maxResults int
}

func NewLinkupAdapter(apiKey, base string, official []string, maxResults int) *linkupAdapter {
	if maxResults <= 0 {
		maxResults = 5
	}
	return &linkupAdapter{apiKey: apiKey, base: base, official: lowerSet(official),
		hc: &http.Client{Timeout: 10 * time.Second}, maxResults: maxResults}
}

func (a *linkupAdapter) Kind() string { return "web.linkup" }

// linkupResp mirrors Linkup's documented top-level POST /v1/search
// (outputType "searchResults") envelope — results[] sits at the TOP level
// (M3H2-AUD-02), each row carrying name/url/content/type/publishedAt.
type linkupResp struct {
	Results []struct {
		Name        string `json:"name"`
		URL         string `json:"url"`
		Content     string `json:"content"`
		Type        string `json:"type"`
		PublishedAt string `json:"publishedAt"`
	} `json:"results"`
}

func (a *linkupAdapter) Fetch(ctx context.Context, spec FeedSpec, query string) ([]domain.FeedObservationPayload, error) {
	if a.apiKey == "" {
		return nil, ErrNoTarget // strictly disabled without LINKUP_API_KEY
	}
	n := a.maxResults
	if spec.MaxResults > 0 {
		n = spec.MaxResults // per-feed feeds.<id>.max_results wins
	}
	official := a.official
	if len(spec.OfficialDomains) > 0 {
		official = lowerSet(spec.OfficialDomains) // per-feed official_domains wins
	}
	body, _ := json.Marshal(map[string]any{
		"q": query, "depth": "standard",
		"outputType": "searchResults", // structured results (never chat/stream)
		"maxResults": n,
	})
	hreq, err := http.NewRequestWithContext(ctx, http.MethodPost, a.base, strings.NewReader(string(body)))
	if err != nil {
		return nil, err
	}
	hreq.Header.Set("Content-Type", "application/json")
	hreq.Header.Set("Authorization", "Bearer "+a.apiKey)
	resp, err := a.hc.Do(hreq)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("web.linkup: HTTP %d", resp.StatusCode)
	}
	var out linkupResp
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	var obs []domain.FeedObservationPayload
	for _, r := range out.Results {
		excerpt := strings.TrimSpace(r.Content)
		if excerpt == "" {
			excerpt = strings.TrimSpace(r.Name)
		}
		if excerpt == "" || r.URL == "" {
			continue
		}
		obs = append(obs, webObservation(spec, r.URL, excerpt, r.PublishedAt, official))
	}
	if len(obs) > n {
		obs = obs[:n]
	}
	return obs, nil
}

// tinyFishAdapter is the DEDICATED §10.4 web.tinyfish adapter (M3H1-AUD-03):
// GET https://api.search.tinyfish.ai?query=... with X-API-Key: <key>, parsing
// TinyFish's actual response schema ({results:[{title,url,snippet}]}).
type tinyFishAdapter struct {
	apiKey     string
	base       string
	hc         *http.Client
	official   map[string]bool
	maxResults int
}

func NewTinyFishAdapter(apiKey, base string, official []string, maxResults int) *tinyFishAdapter {
	if maxResults <= 0 {
		maxResults = 5
	}
	return &tinyFishAdapter{apiKey: apiKey, base: base, official: lowerSet(official),
		hc: &http.Client{Timeout: 10 * time.Second}, maxResults: maxResults}
}

func (a *tinyFishAdapter) Kind() string { return "web.tinyfish" }

// tinyFishResp mirrors api.search.tinyfish.ai results.
type tinyFishResp struct {
	Results []struct {
		Title   string `json:"title"`
		URL     string `json:"url"`
		Snippet string `json:"snippet"`
	} `json:"results"`
}

func (a *tinyFishAdapter) Fetch(ctx context.Context, spec FeedSpec, query string) ([]domain.FeedObservationPayload, error) {
	if a.apiKey == "" {
		return nil, ErrNoTarget // strictly disabled without TINYFISH_API_KEY
	}
	n := a.maxResults
	if spec.MaxResults > 0 {
		n = spec.MaxResults // per-feed feeds.<id>.max_results wins
	}
	official := a.official
	if len(spec.OfficialDomains) > 0 {
		official = lowerSet(spec.OfficialDomains) // per-feed official_domains wins
	}
	q := url.Values{"query": {query}}
	hreq, err := http.NewRequestWithContext(ctx, http.MethodGet, a.base+"?"+q.Encode(), nil)
	if err != nil {
		return nil, err
	}
	hreq.Header.Set("X-API-Key", a.apiKey)
	resp, err := a.hc.Do(hreq)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("web.tinyfish: HTTP %d", resp.StatusCode)
	}
	var out tinyFishResp
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	var obs []domain.FeedObservationPayload
	for _, r := range out.Results {
		excerpt := strings.TrimSpace(r.Snippet)
		if excerpt == "" {
			excerpt = strings.TrimSpace(r.Title)
		}
		if excerpt == "" || r.URL == "" {
			continue
		}
		obs = append(obs, webObservation(spec, r.URL, excerpt, "", official))
	}
	if len(obs) > n {
		obs = obs[:n]
	}
	return obs, nil
}

// webObservation builds one tier-pinned observation (source_tier news unless
// official-allowlisted) with the fetch timestamp stamped.
func webObservation(spec FeedSpec, source, excerpt, published string, official map[string]bool) domain.FeedObservationPayload {
	if len(excerpt) > 240 {
		excerpt = excerpt[:240]
	}
	tier := "news"
	if isOfficial(source, official) {
		tier = "official"
	}
	return domain.FeedObservationPayload{
		FeedID: spec.ID, Key: "web", Value: 0, Text: excerpt, Source: source, Tier: tier,
		At: time.Now().UTC(),
	}
}

func lowerSet(domains []string) map[string]bool {
	m := map[string]bool{}
	for _, d := range domains {
		m[strings.ToLower(d)] = true
	}
	return m
}

// ApiKey is the §18.2 env lookup helper (never logged).
func ApiKey(env string) string { return os.Getenv(env) }
