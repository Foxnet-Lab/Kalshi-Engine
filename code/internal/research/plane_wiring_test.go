package research

// M3H2-AUD-03: a config.json-defined web.* feed (feeds.<id>) must survive
// NewPlane next to a LIVE board resolver (PlaneOptions.Fetcher) WITHOUT
// clobbering the RoutingFetcher, and the registered FeedSpec must carry the
// per-feed official_domains / max_results / cache_ttl_s all the way into the
// adapter and the TTL cache.

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/config"
	"kalshi-v2/internal/memory"
)

func TestPlaneWebFeedFromConfigWithLiveResolver(t *testing.T) {
	var calls atomic.Int64
	linkup := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_, _ = w.Write([]byte(`{"results":[
			{"name":"Injury report","url":"https://www.nfl.com/news/inj","content":"Kamara questionable","type":"web","publishedAt":"2026-12-15T13:00:00Z"},
			{"name":"Weather","url":"https://www.weather.com/sports","content":"Rain expected","type":"web","publishedAt":"2026-12-15T13:00:00Z"},
			{"name":"Spoof","url":"https://nfl.com.evil.io/a","content":"fake","type":"web","publishedAt":"2026-12-15T13:00:00Z"}
		]}`))
	}))
	t.Cleanup(linkup.Close)

	bus, _ := audit.NewBus(t.TempDir(), "t")
	defer func() { _ = bus.Close() }()
	store, err := memory.Open(t.TempDir() + "/m.db")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()

	cfg := config.Resolved{
		Feeds: map[string]config.FeedCfg{
			"web.nfl": {
				Kind: "web.linkup", IntervalS: 60, QueryTemplate: "{team} injury",
				MaxResults:      2,
				OfficialDomains: []string{"nfl.com"},
				CacheTTLS:       60,
			},
		},
	}

	// A "live" board resolver: kalshi.* feeds resolve targets (never reached
	// here — web.nfl routes through the web seam); web.* never hit it.
	resolver := func(spec FeedSpec) (string, url.Values, bool) { return "", nil, false }

	pl := NewPlane(PlaneOptions{
		Bus:      bus,
		Conf:     cfg,
		Fetcher:  NewKalshiFeedClient(nil, resolver),
		Web:      map[string]WebProvider{"web.linkup": NewLinkupAdapter("key-123", linkup.URL, nil, 5)},
		WebStore: store,
		WebTTL:   300 * time.Second,
	})

	// The config-defined feed must be REGISTERED (MergedSpecs picks up ids the
	// defaults don't have) and the RoutingFetcher must route web.nfl -> linkup.
	if err := pl.Feeds.Refresh(context.Background(), "web.nfl"); err != nil {
		t.Fatalf("config web.nfl refresh: %v", err)
	}
	obs := pl.Feeds.Latest("web.nfl")
	if len(obs) != 2 {
		t.Fatalf("web.nfl obs = %d, want 2 (per-feed max_results)", len(obs))
	}
	if obs[0].Tier != "official" || obs[1].Tier != "news" {
		t.Fatalf("tiers = %q/%q, want official/news (spec.official_domains)", obs[0].Tier, obs[1].Tier)
	}
	// cache_ttl_s honored: a second refresh within the TTL is served from the
	// cache — the provider is not re-invoked.
	if err := pl.Feeds.Refresh(context.Background(), "web.nfl"); err != nil {
		t.Fatalf("second refresh: %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("linkup provider calls = %d, want 1 (cache_ttl_s honored)", calls.Load())
	}
}

func TestMergedSpecsRegistersConfigFeedsSorted(t *testing.T) {
	reg := NewFeedRegistry(nil, nil, DefaultFeedSpecs())
	specs := reg.MergedSpecs(map[string]config.FeedCfg{
		"web.nfl":       {Kind: "web.linkup", IntervalS: 60, QueryTemplate: "x {team}", MaxResults: 3, CacheTTLS: 120, OfficialDomains: []string{"nfl.com"}},
		"weather.venue": {Kind: "kalshi.weather", IntervalS: 15}, // overlays a default
	})
	var ids []string
	byID := map[string]FeedSpec{}
	for _, s := range specs {
		ids = append(ids, s.ID)
		byID[s.ID] = s
	}
	for i := 1; i < len(ids); i++ {
		if ids[i-1] > ids[i] {
			t.Fatalf("specs not sorted: %v", ids)
		}
	}
	if s, ok := byID["web.nfl"]; !ok {
		t.Fatal("config-defined web.nfl not registered")
	} else if s.Kind != "web.linkup" || s.MaxResults != 3 || s.CacheTTLS != 120 || len(s.OfficialDomains) != 1 {
		t.Fatalf("web.nfl spec knobs = %+v", s)
	}
	if s, ok := byID["weather.venue"]; !ok || s.IntervalS != 15 {
		t.Fatalf("default feed override lost: %+v", s)
	}
}
