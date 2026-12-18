package research

// WIRE-A §4: the three new web-search adapters (web.brave / web.tavily /
// web.serper) + MultiWebSearcher failover + RoutingFetcher web.auto and
// cross-provider fallback (all httptest — zero live network).

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"kalshi-v2/internal/domain"
	"kalshi-v2/internal/memory"
)

func TestBraveAdapterWire(t *testing.T) {
	var gotPath, gotQuery, gotToken, gotCount string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotQuery = r.URL.Query().Get("q")
		gotCount = r.URL.Query().Get("count")
		gotToken = r.Header.Get("X-Subscription-Token")
		_, _ = w.Write([]byte(`{"web":{"results":[
			{"title":"Saints report","url":"https://www.nfl.com/news/inj","description":"Kamara questionable","page_age":"2026-12-18"},
			{"title":"Odds","url":"https://www.espn.com/nfl/odds","description":"line move","page_age":"2026-12-18"},
			{"title":"Third","url":"https://example.com/3","description":"extra"}
		]}}`))
	}))
	t.Cleanup(srv.Close)
	a := NewBraveAdapter("brave-key", srv.URL, []string{"nfl.com"}, 5)
	obs, err := a.Fetch(context.Background(), FeedSpec{ID: "web.nfl", Kind: "web.brave", MaxResults: 2}, "saints injury")
	if err != nil {
		t.Fatal(err)
	}
	if gotPath != "/res/v1/web/search" || gotToken != "brave-key" {
		t.Fatalf("wire = path %q token %q", gotPath, gotToken)
	}
	if gotQuery != "saints injury" || gotCount != "2" {
		t.Fatalf("query/count = %q/%q (per-feed max_results must win)", gotQuery, gotCount)
	}
	if len(obs) != 2 {
		t.Fatalf("obs = %d, want 2 (max_results cap)", len(obs))
	}
	if obs[0].Source != "https://www.nfl.com/news/inj" || obs[0].Text != "Kamara questionable" || obs[0].Tier != "official" {
		t.Fatalf("obs[0] = %+v", obs[0])
	}
	if obs[1].Tier != "news" {
		t.Fatalf("obs[1] tier = %q, want news", obs[1].Tier)
	}
	// Default base when base is empty.
	if d := NewBraveAdapter("k", "", nil, 0); d.base != "https://api.search.brave.com" {
		t.Fatalf("brave default base = %q", d.base)
	}
	// Missing key -> ErrNoTarget, provider never called.
	noKey := NewBraveAdapter("", "http://127.0.0.1:1", nil, 5)
	if _, err := noKey.Fetch(context.Background(), FeedSpec{ID: "x", Kind: "web.brave"}, "q"); !errors.Is(err, ErrNoTarget) {
		t.Fatalf("missing-key brave err = %v, want ErrNoTarget", err)
	}
}

func TestTavilyAdapterWire(t *testing.T) {
	var gotPath string
	var gotBody map[string]any
	var raw string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.Method + " " + r.URL.Path
		b, _ := io.ReadAll(r.Body)
		raw = string(b)
		_ = json.Unmarshal(b, &gotBody)
		_, _ = w.Write([]byte(`{"results":[
			{"title":"Tavily one","url":"https://www.nfl.com/t1","content":"content one","published_date":"2026-12-18"},
			{"title":"Tavily two","url":"https://blog.example.com/t2","content":"content two"}
		]}`))
	}))
	t.Cleanup(srv.Close)
	a := NewTavilyAdapter("tav-key", srv.URL, []string{"nfl.com"}, 5)
	obs, err := a.Fetch(context.Background(), FeedSpec{ID: "web.nfl", Kind: "web.tavily", OfficialDomains: []string{"example.com"}}, "saints injury")
	if err != nil {
		t.Fatal(err)
	}
	if gotPath != "POST /search" {
		t.Fatalf("method/path = %q", gotPath)
	}
	if gotBody["api_key"] != "tav-key" || gotBody["query"] != "saints injury" ||
		gotBody["max_results"] != float64(5) || gotBody["search_depth"] != "basic" {
		t.Fatalf("tavily body = %s", raw)
	}
	if len(obs) != 2 || obs[0].Text != "content one" {
		t.Fatalf("obs = %+v", obs)
	}
	// Per-feed official_domains OVERRIDES the constructor allowlist:
	// nfl.com is now news; example.com is official.
	if obs[0].Tier != "news" || obs[1].Tier != "official" {
		t.Fatalf("tiers = %q/%q (per-feed official_domains override)", obs[0].Tier, obs[1].Tier)
	}
	if d := NewTavilyAdapter("k", "", nil, 0); d.base != "https://api.tavily.com" {
		t.Fatalf("tavily default base = %q", d.base)
	}
	noKey := NewTavilyAdapter("", "http://127.0.0.1:1", nil, 5)
	if _, err := noKey.Fetch(context.Background(), FeedSpec{ID: "x", Kind: "web.tavily"}, "q"); !errors.Is(err, ErrNoTarget) {
		t.Fatalf("missing-key tavily err = %v, want ErrNoTarget", err)
	}
}

func TestSerperAdapterWire(t *testing.T) {
	var gotPath, gotKey string
	var gotBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.Method + " " + r.URL.Path
		gotKey = r.Header.Get("X-API-KEY")
		b, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(b, &gotBody)
		_, _ = w.Write([]byte(`{"organic":[
			{"title":"Serper one","link":"https://www.nfl.com/s1","snippet":"snippet one","date":"2026-12-18"},
			{"title":"Serper two","link":"https://other.example.org/s2","snippet":"snippet two"}
		]}`))
	}))
	t.Cleanup(srv.Close)
	a := NewSerperAdapter("ser-key", srv.URL, []string{"nfl.com"}, 5)
	obs, err := a.Fetch(context.Background(), FeedSpec{ID: "web.nfl", Kind: "web.serper", MaxResults: 1}, "saints injury")
	if err != nil {
		t.Fatal(err)
	}
	if gotPath != "POST /search" || gotKey != "ser-key" {
		t.Fatalf("wire = %q key %q", gotPath, gotKey)
	}
	if gotBody["q"] != "saints injury" || gotBody["num"] != float64(1) {
		t.Fatalf("serper body = %v", gotBody)
	}
	if len(obs) != 1 || obs[0].Source != "https://www.nfl.com/s1" || obs[0].Text != "snippet one" || obs[0].Tier != "official" {
		t.Fatalf("obs = %+v", obs)
	}
	if d := NewSerperAdapter("k", "", nil, 0); d.base != "https://google.serper.dev" {
		t.Fatalf("serper default base = %q", d.base)
	}
	noKey := NewSerperAdapter("", "http://127.0.0.1:1", nil, 5)
	if _, err := noKey.Fetch(context.Background(), FeedSpec{ID: "x", Kind: "web.serper"}, "q"); !errors.Is(err, ErrNoTarget) {
		t.Fatalf("missing-key serper err = %v, want ErrNoTarget", err)
	}
}

func multiStore(t *testing.T) *memory.Store {
	t.Helper()
	st, err := memory.Open(filepath.Join(t.TempDir(), "m.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

// linkupOK starts an httptest server returning one linkup row (200).
func webOKServer(t *testing.T, hits *atomic.Int64, kind string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits != nil {
			hits.Add(1)
		}
		switch kind {
		case "web.exa":
			_, _ = w.Write([]byte(`{"results":[{"title":"Exa","url":"https://www.nfl.com/exa","highlights":["exa excerpt"]}]}`))
		case "web.linkup":
			_, _ = w.Write([]byte(`{"results":[{"name":"Linkup","url":"https://www.nfl.com/linkup","content":"linkup excerpt"}]}`))
		case "web.brave":
			_, _ = w.Write([]byte(`{"web":{"results":[{"title":"Brave","url":"https://www.nfl.com/brave","description":"brave excerpt"}]}}`))
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func webFailServer(t *testing.T, status int, hits *atomic.Int64) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits != nil {
			hits.Add(1)
		}
		http.Error(w, "busy", status)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestMultiWebSearcherFailoverAndCache(t *testing.T) {
	var exaHits, linkupHits atomic.Int64
	exaFail := webFailServer(t, http.StatusTooManyRequests, &exaHits) // 429 -> failover
	linkupOK := webOKServer(t, &linkupHits, "web.linkup")

	store := multiStore(t)
	searcher := NewMultiWebSearcher(map[string]WebProvider{
		"web.exa":    NewExaAdapter("exa-key", exaFail.URL, nil, 5),
		"web.linkup": NewLinkupAdapter("lu-key", linkupOK.URL, nil, 5),
	}, store, time.Minute)

	// Deterministic priority order.
	ord := searcher.Order()
	if len(ord) != 2 || ord[0] != "web.exa" || ord[1] != "web.linkup" {
		t.Fatalf("Order() = %v, want [web.exa web.linkup]", ord)
	}

	obs, err := searcher.Search(context.Background(), "saints injury", 3)
	if err != nil {
		t.Fatal(err)
	}
	if exaHits.Load() != 1 || linkupHits.Load() != 1 {
		t.Fatalf("failover hits exa=%d linkup=%d, want 1/1", exaHits.Load(), linkupHits.Load())
	}
	if len(obs) != 1 || obs[0].Source != "https://www.nfl.com/linkup" {
		t.Fatalf("failover obs = %+v", obs)
	}
	firstAt := obs[0].At
	if firstAt.IsZero() {
		t.Fatal("observation At not stamped")
	}
	time.Sleep(5 * time.Millisecond)

	// Cache hit: preserves the ORIGINAL fetch timestamp, no provider re-call.
	obs2, err := searcher.Search(context.Background(), "saints injury", 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(obs2) != 1 || !obs2[0].At.Equal(firstAt) {
		t.Fatalf("cache hit At = %v, want original %v", obs2[0].At, firstAt)
	}
	if exaHits.Load() != 1 || linkupHits.Load() != 1 {
		t.Fatalf("cache hit re-called providers: exa=%d linkup=%d", exaHits.Load(), linkupHits.Load())
	}

	// All providers unkeyed -> ErrNoTarget.
	none := NewMultiWebSearcher(map[string]WebProvider{
		"web.exa":   NewExaAdapter("", "http://127.0.0.1:1", nil, 5),
		"web.brave": NewBraveAdapter("", "http://127.0.0.1:1", nil, 5),
	}, nil, time.Minute)
	if _, err := none.Search(context.Background(), "q", 3); !errors.Is(err, ErrNoTarget) {
		t.Fatalf("all-unkeyed Search err = %v, want ErrNoTarget", err)
	}

	// All keyed providers fail -> the last error surfaces (not ErrNoTarget).
	allFail := NewMultiWebSearcher(map[string]WebProvider{
		"web.exa": NewExaAdapter("k", webFailServer(t, 503, nil).URL, nil, 5),
	}, nil, time.Minute)
	if _, err := allFail.Search(context.Background(), "q", 3); err == nil || errors.Is(err, ErrNoTarget) {
		t.Fatalf("all-failing Search err = %v, want a transient provider error", err)
	}
}

func TestRoutingFetcherWebAutoAndCrossProviderFallback(t *testing.T) {
	var exaHits, braveHits, linkupHits atomic.Int64
	exaFail := webFailServer(t, http.StatusTooManyRequests, &exaHits)
	braveOK := webOKServer(t, &braveHits, "web.brave")
	linkupOK := webOKServer(t, &linkupHits, "web.linkup")
	store := multiStore(t)

	rf := NewRoutingFetcher(nil, map[string]WebProvider{
		"web.exa":    NewExaAdapter("exa-key", exaFail.URL, nil, 5),
		"web.brave":  NewBraveAdapter("brave-key", braveOK.URL, nil, 5),
		"web.linkup": NewLinkupAdapter("lu-key", linkupOK.URL, nil, 5),
	}, store, time.Minute)

	// web.auto delegates through the deterministic priority order:
	// exa (429) -> linkup (200) wins (priority: exa, linkup, brave, ...).
	autoSpec := FeedSpec{ID: "web.auto.nfl", Kind: "web.auto", QueryTemplate: "{id} injury"}
	obs, err := rf.Fetch(context.Background(), autoSpec)
	if err != nil {
		t.Fatal(err)
	}
	if len(obs) != 1 || !strings.Contains(obs[0].Source, "/linkup") {
		t.Fatalf("web.auto obs = %+v (want linkup after exa 429, priority exa->linkup)", obs)
	}
	if exaHits.Load() != 1 || linkupHits.Load() != 1 || braveHits.Load() != 0 {
		t.Fatalf("auto hits exa=%d linkup=%d brave=%d, want 1/1/0", exaHits.Load(), linkupHits.Load(), braveHits.Load())
	}
	firstAt := obs[0].At
	time.Sleep(5 * time.Millisecond)
	// Cached repeat keeps the ORIGINAL timestamp.
	obs2, err := rf.Fetch(context.Background(), autoSpec)
	if err != nil {
		t.Fatal(err)
	}
	if !obs2[0].At.Equal(firstAt) || exaHits.Load() != 1 || linkupHits.Load() != 1 {
		t.Fatalf("web.auto cache miss: at=%v want %v hits=%d/%d", obs2[0].At, firstAt, exaHits.Load(), linkupHits.Load())
	}

	// Specific web.* kind: requested provider fails (429) -> falls back to the
	// next keyed provider in deterministic priority order (web.exa -> linkup).
	exaSpec := FeedSpec{ID: "web.exa.nfl", Kind: "web.exa"}
	obs3, err := rf.Fetch(context.Background(), exaSpec)
	if err != nil {
		t.Fatal(err)
	}
	if len(obs3) != 1 || !strings.Contains(obs3[0].Source, "/linkup") {
		t.Fatalf("web.exa fallback obs = %+v", obs3)
	}

	// Failover continues past a second failing provider: with exa AND linkup
	// failing, the specific web.exa kind lands on brave (3rd in priority).
	rfAB := NewRoutingFetcher(nil, map[string]WebProvider{
		"web.exa":    NewExaAdapter("exa-key", webFailServer(t, 503, nil).URL, nil, 5),
		"web.linkup": NewLinkupAdapter("lu-key", webFailServer(t, 429, nil).URL, nil, 5),
		"web.brave":  NewBraveAdapter("brave-key", braveOK.URL, nil, 5),
	}, nil, time.Minute)
	obs3b, err := rfAB.Fetch(context.Background(), FeedSpec{ID: "web.exa.nfl2", Kind: "web.exa"})
	if err != nil {
		t.Fatal(err)
	}
	if len(obs3b) != 1 || !strings.Contains(obs3b[0].Source, "/brave") {
		t.Fatalf("multi-fail fallback obs = %+v (want brave)", obs3b)
	}

	// Specific kind UNKEYED: requested provider returns ErrNoTarget -> fallback
	// to another keyed provider.
	var serHit atomic.Int64
	serOK := webOKServer(t, &serHit, "web.linkup") // any 200 server; serper parser expects organic
	_ = serOK
	// Use a real serper server instead:
	serSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		serHit.Add(1)
		_, _ = w.Write([]byte(`{"organic":[{"title":"S","link":"https://www.nfl.com/serp","snippet":"serp excerpt"}]}`))
	}))
	t.Cleanup(serSrv.Close)
	rf2 := NewRoutingFetcher(nil, map[string]WebProvider{
		"web.tavily": NewTavilyAdapter("", "http://127.0.0.1:1", nil, 5), // unkeyed
		"web.serper": NewSerperAdapter("ser-key", serSrv.URL, nil, 5),
	}, nil, time.Minute)
	obs4, err := rf2.Fetch(context.Background(), FeedSpec{ID: "web.tav.nfl", Kind: "web.tavily"})
	if err != nil {
		t.Fatal(err)
	}
	if len(obs4) != 1 || !strings.Contains(obs4[0].Source, "/serp") {
		t.Fatalf("unkeyed fallback obs = %+v", obs4)
	}
	if serHit.Load() != 1 {
		t.Fatalf("serper hits = %d, want 1", serHit.Load())
	}

	// All providers unkeyed -> ErrNoTarget (registry skips gracefully).
	rf3 := NewRoutingFetcher(nil, map[string]WebProvider{
		"web.exa":   NewExaAdapter("", "http://127.0.0.1:1", nil, 5),
		"web.brave": NewBraveAdapter("", "http://127.0.0.1:1", nil, 5),
	}, nil, time.Minute)
	if _, err := rf3.Fetch(context.Background(), FeedSpec{ID: "web.x", Kind: "web.exa"}); !errors.Is(err, ErrNoTarget) {
		t.Fatalf("all-unkeyed RoutingFetcher err = %v, want ErrNoTarget", err)
	}

	// web.auto with all keyed providers failing surfaces an error.
	rf4 := NewRoutingFetcher(nil, map[string]WebProvider{
		"web.exa": NewExaAdapter("k", webFailServer(t, 500, nil).URL, nil, 5),
	}, nil, time.Minute)
	if _, err := rf4.Fetch(context.Background(), FeedSpec{ID: "web.auto.x", Kind: "web.auto"}); err == nil || errors.Is(err, ErrNoTarget) {
		t.Fatalf("all-failing web.auto err = %v", err)
	}

	var _ = domain.FeedObservationPayload{}
	_ = fmt.Sprint
}
