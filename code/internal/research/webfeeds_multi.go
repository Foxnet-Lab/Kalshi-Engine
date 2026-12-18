package research

// WIRE-A §1/§2: additional web-search adapters (web.brave / web.tavily /
// web.serper — pure net/http, CGO_ENABLED=0, zero external SDKs) following the
// exact webfeeds.go conventions (strictly disabled / ErrNoTarget when the API
// key is empty; per-feed spec.MaxResults + spec.OfficialDomains override
// defaults; source_tier pinned to news unless the host matches
// official_domains; 10s HTTP timeout) plus the MultiWebSearcher failover
// router (deterministic priority order + sequence timeout behavior).

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"kalshi-v2/internal/domain"
	"kalshi-v2/internal/memory"
)

// Default base URLs for the additional web providers.
const (
	defaultBraveBase  = "https://api.search.brave.com"
	defaultTavilyBase = "https://api.tavily.com"
	defaultSerperBase = "https://google.serper.dev"
	webAdapterTimeout = 10 * time.Second
	webDefaultMaxRes  = 5
)

// webPriority is the deterministic failover order across the 6 web providers.
var webPriority = []string{"web.exa", "web.linkup", "web.brave", "web.tavily", "web.serper", "web.tinyfish"}

func webBaseOr(base, def string) string {
	b := strings.TrimSuffix(strings.TrimSpace(base), "/")
	if b == "" {
		return def
	}
	return b
}

// ---------------------------------------------------------------------------
// web.brave — GET {base}/res/v1/web/search?q=...&count=..., X-Subscription-Token

type braveAdapter struct {
	apiKey     string
	base       string
	hc         *http.Client
	official   map[string]bool
	maxResults int
}

// NewBraveAdapter builds the web.brave adapter (empty base -> default).
func NewBraveAdapter(apiKey, base string, official []string, maxResults int) *braveAdapter {
	if maxResults <= 0 {
		maxResults = webDefaultMaxRes
	}
	return &braveAdapter{apiKey: apiKey, base: webBaseOr(base, defaultBraveBase),
		hc: &http.Client{Timeout: webAdapterTimeout}, official: lowerSet(official), maxResults: maxResults}
}

func (a *braveAdapter) Kind() string { return "web.brave" }

type braveResp struct {
	Web struct {
		Results []struct {
			Title       string `json:"title"`
			URL         string `json:"url"`
			Description string `json:"description"`
			Age         string `json:"age"`
			PageAge     string `json:"page_age"`
		} `json:"results"`
	} `json:"web"`
}

func (a *braveAdapter) Fetch(ctx context.Context, spec FeedSpec, query string) ([]domain.FeedObservationPayload, error) {
	if a.apiKey == "" {
		return nil, ErrNoTarget // strictly disabled without BRAVE_API_KEY
	}
	n := a.maxResults
	if spec.MaxResults > 0 {
		n = spec.MaxResults
	}
	official := a.official
	if len(spec.OfficialDomains) > 0 {
		official = lowerSet(spec.OfficialDomains)
	}
	q := url.Values{}
	q.Set("q", query)
	q.Set("count", fmt.Sprintf("%d", n))
	hreq, err := http.NewRequestWithContext(ctx, http.MethodGet, a.base+"/res/v1/web/search?"+q.Encode(), nil)
	if err != nil {
		return nil, err
	}
	hreq.Header.Set("X-Subscription-Token", a.apiKey)
	hreq.Header.Set("Accept", "application/json")
	resp, err := a.hc.Do(hreq)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("web.brave: HTTP %d", resp.StatusCode)
	}
	var out braveResp
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	var obs []domain.FeedObservationPayload
	for _, r := range out.Web.Results {
		excerpt := strings.TrimSpace(r.Description)
		if excerpt == "" {
			excerpt = strings.TrimSpace(r.Title)
		}
		if excerpt == "" || r.URL == "" {
			continue
		}
		obs = append(obs, webObservation(spec, r.URL, excerpt, r.PageAge, official))
	}
	if len(obs) > n {
		obs = obs[:n]
	}
	return obs, nil
}

// ---------------------------------------------------------------------------
// web.tavily — POST {base}/search {"api_key","query","max_results","search_depth":"basic"}

type tavilyAdapter struct {
	apiKey     string
	base       string
	hc         *http.Client
	official   map[string]bool
	maxResults int
}

// NewTavilyAdapter builds the web.tavily adapter (empty base -> default).
func NewTavilyAdapter(apiKey, base string, official []string, maxResults int) *tavilyAdapter {
	if maxResults <= 0 {
		maxResults = webDefaultMaxRes
	}
	return &tavilyAdapter{apiKey: apiKey, base: webBaseOr(base, defaultTavilyBase),
		hc: &http.Client{Timeout: webAdapterTimeout}, official: lowerSet(official), maxResults: maxResults}
}

func (a *tavilyAdapter) Kind() string { return "web.tavily" }

type tavilyResp struct {
	Results []struct {
		Title         string `json:"title"`
		URL           string `json:"url"`
		Content       string `json:"content"`
		PublishedDate string `json:"published_date"`
	} `json:"results"`
}

func (a *tavilyAdapter) Fetch(ctx context.Context, spec FeedSpec, query string) ([]domain.FeedObservationPayload, error) {
	if a.apiKey == "" {
		return nil, ErrNoTarget // strictly disabled without TAVILY_API_KEY
	}
	n := a.maxResults
	if spec.MaxResults > 0 {
		n = spec.MaxResults
	}
	official := a.official
	if len(spec.OfficialDomains) > 0 {
		official = lowerSet(spec.OfficialDomains)
	}
	body, _ := json.Marshal(map[string]any{
		"api_key":      a.apiKey,
		"query":        query,
		"max_results":  n,
		"search_depth": "basic",
	})
	hreq, err := http.NewRequestWithContext(ctx, http.MethodPost, a.base+"/search", strings.NewReader(string(body)))
	if err != nil {
		return nil, err
	}
	hreq.Header.Set("Content-Type", "application/json")
	resp, err := a.hc.Do(hreq)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("web.tavily: HTTP %d", resp.StatusCode)
	}
	var out tavilyResp
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	var obs []domain.FeedObservationPayload
	for _, r := range out.Results {
		excerpt := strings.TrimSpace(r.Content)
		if excerpt == "" {
			excerpt = strings.TrimSpace(r.Title)
		}
		if excerpt == "" || r.URL == "" {
			continue
		}
		obs = append(obs, webObservation(spec, r.URL, excerpt, r.PublishedDate, official))
	}
	if len(obs) > n {
		obs = obs[:n]
	}
	return obs, nil
}

// ---------------------------------------------------------------------------
// web.serper — POST {base}/search {"q","num"} with X-API-KEY

type serperAdapter struct {
	apiKey     string
	base       string
	hc         *http.Client
	official   map[string]bool
	maxResults int
}

// NewSerperAdapter builds the web.serper adapter (empty base -> default).
func NewSerperAdapter(apiKey, base string, official []string, maxResults int) *serperAdapter {
	if maxResults <= 0 {
		maxResults = webDefaultMaxRes
	}
	return &serperAdapter{apiKey: apiKey, base: webBaseOr(base, defaultSerperBase),
		hc: &http.Client{Timeout: webAdapterTimeout}, official: lowerSet(official), maxResults: maxResults}
}

func (a *serperAdapter) Kind() string { return "web.serper" }

type serperResp struct {
	Organic []struct {
		Title   string `json:"title"`
		Link    string `json:"link"`
		Snippet string `json:"snippet"`
		Date    string `json:"date"`
	} `json:"organic"`
}

func (a *serperAdapter) Fetch(ctx context.Context, spec FeedSpec, query string) ([]domain.FeedObservationPayload, error) {
	if a.apiKey == "" {
		return nil, ErrNoTarget // strictly disabled without SERPER_API_KEY
	}
	n := a.maxResults
	if spec.MaxResults > 0 {
		n = spec.MaxResults
	}
	official := a.official
	if len(spec.OfficialDomains) > 0 {
		official = lowerSet(spec.OfficialDomains)
	}
	body, _ := json.Marshal(map[string]any{"q": query, "num": n})
	hreq, err := http.NewRequestWithContext(ctx, http.MethodPost, a.base+"/search", strings.NewReader(string(body)))
	if err != nil {
		return nil, err
	}
	hreq.Header.Set("Content-Type", "application/json")
	hreq.Header.Set("X-API-KEY", a.apiKey)
	resp, err := a.hc.Do(hreq)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("web.serper: HTTP %d", resp.StatusCode)
	}
	var out serperResp
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	var obs []domain.FeedObservationPayload
	for _, r := range out.Organic {
		excerpt := strings.TrimSpace(r.Snippet)
		if excerpt == "" {
			excerpt = strings.TrimSpace(r.Title)
		}
		if excerpt == "" || r.Link == "" {
			continue
		}
		obs = append(obs, webObservation(spec, r.Link, excerpt, r.Date, official))
	}
	if len(obs) > n {
		obs = obs[:n]
	}
	return obs, nil
}

// ---------------------------------------------------------------------------
// MultiWebSearcher — deterministic failover across the six providers

// DefaultWebSearchPriority returns the deterministic priority order.
func DefaultWebSearchPriority() []string {
	out := make([]string, len(webPriority))
	copy(out, webPriority)
	return out
}

// MultiWebSearcher tries keyed web providers in deterministic priority order,
// returning the first non-empty success; skips unkeyed providers (ErrNoTarget)
// and fails over on transient errors (429/5xx/timeout). Optional TTL cache.
type MultiWebSearcher struct {
	providers map[string]WebProvider
	order     []string
	store     *memory.Store
	ttl       time.Duration
}

// NewMultiWebSearcher wires the failover searcher. The failover order is the
// deterministic webPriority list restricted to wired providers, with any
// additional provider kinds appended in sorted order.
func NewMultiWebSearcher(providers map[string]WebProvider, store *memory.Store, ttl time.Duration) *MultiWebSearcher {
	if ttl <= 0 {
		ttl = 300 * time.Second
	}
	return &MultiWebSearcher{providers: providers, order: webOrderFor(providers, ""), store: store, ttl: ttl}
}

// Order returns the deterministic provider order this searcher will try.
func (m *MultiWebSearcher) Order() []string {
	out := make([]string, len(m.order))
	copy(out, m.order)
	return out
}

// webOrderFor builds the deterministic failover order for a provider map:
// preferred (when wired) first, then webPriority order, then any extra wired
// kinds sorted.
func webOrderFor(providers map[string]WebProvider, preferred string) []string {
	seen := map[string]bool{}
	var out []string
	add := func(kind string) {
		if seen[kind] || providers[kind] == nil {
			return
		}
		seen[kind] = true
		out = append(out, kind)
	}
	if preferred != "" && preferred != "web.auto" {
		add(preferred)
	}
	for _, kind := range webPriority {
		add(kind)
	}
	var extras []string
	for kind, p := range providers {
		if p != nil && !seen[kind] {
			extras = append(extras, kind)
		}
	}
	sort.Strings(extras)
	for _, kind := range extras {
		add(kind)
	}
	return out
}

// Search tries keyed providers in priority order. Returns the first non-empty
// success. Skips unkeyed adapters (ErrNoTarget) and fails over on transient
// errors (429/5xx/timeout — any Fetch error). Returns ErrNoTarget when NO
// provider is keyed; when a keyed provider errored and none produced results,
// the last error is returned.
func (m *MultiWebSearcher) Search(ctx context.Context, query string, maxResults int) ([]domain.FeedObservationPayload, error) {
	cacheKey := fmt.Sprintf("web:auto:%s:%d", hashQuery(query), maxResults)
	if m.store != nil {
		if body, ok := m.store.WebSearchCached(cacheKey, m.ttl); ok {
			var cached []domain.FeedObservationPayload
			if json.Unmarshal([]byte(body), &cached) == nil {
				return cached, nil // cache hit preserves original At timestamps
			}
		}
	}
	keyedSeen := false
	var lastErr error
	for _, kind := range m.order {
		p := m.providers[kind]
		if p == nil {
			continue
		}
		spec := FeedSpec{ID: "web.auto", Kind: kind, MaxResults: maxResults}
		obs, err := p.Fetch(ctx, spec, query)
		if errors.Is(err, ErrNoTarget) {
			continue // unkeyed / disabled — skip silently
		}
		keyedSeen = true
		if err != nil {
			lastErr = err // transient (429/5xx/timeout) -> fail over
			continue
		}
		if len(obs) > 0 {
			now := time.Now().UTC()
			for i := range obs {
				if obs[i].At.IsZero() {
					obs[i].At = now
				}
			}
			if m.store != nil {
				if b, err := json.Marshal(obs); err == nil {
					_ = m.store.PutWebSearch(cacheKey, string(b))
				}
			}
			return obs, nil
		}
		// empty success -> try the next provider for a non-empty result
	}
	if !keyedSeen {
		return nil, ErrNoTarget
	}
	if lastErr != nil {
		return nil, lastErr
	}
	return nil, nil
}

// fetchWebWithFallback is RoutingFetcher's cross-provider failover: the
// requested provider (preferred kind) is tried first; unkeyed (ErrNoTarget) or
// transient failures fall back across the remaining wired web.* providers in
// deterministic order. Returns the first non-empty success. ErrNoTarget when
// no wired provider is keyed; the last keyed error when all keyed providers
// failed.
func (r *RoutingFetcher) fetchWebWithFallback(ctx context.Context, spec FeedSpec, query string) ([]domain.FeedObservationPayload, error) {
	order := webOrderFor(r.web, spec.Kind)
	keyedSeen := false
	var lastErr error
	for _, kind := range order {
		p := r.web[kind]
		if p == nil {
			continue
		}
		sp := spec
		sp.Kind = kind
		obs, err := p.Fetch(ctx, sp, query)
		if errors.Is(err, ErrNoTarget) {
			continue
		}
		keyedSeen = true
		if err != nil {
			lastErr = err // fail over on 429/5xx/timeout
			continue
		}
		if len(obs) > 0 {
			return obs, nil
		}
	}
	if !keyedSeen {
		return nil, ErrNoTarget
	}
	if lastErr != nil {
		return nil, lastErr
	}
	return nil, nil
}
