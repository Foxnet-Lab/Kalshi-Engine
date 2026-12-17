package research

// M3-SPEC §7.8 / §10.4-10.5: web-search seam (disabled without keys, mock
// adapters, TTL cache sibling hits) + change-gated batching with event-level
// Researcher sharing.

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/domain"
	"kalshi-v2/internal/memory"
)

func TestWebFeedDisabledWithoutKey(t *testing.T) {
	bus, _ := audit.NewBus(t.TempDir(), "t")
	defer func() { _ = bus.Close() }()
	// No key -> the adapter returns ErrNoTarget; the registry marks the feed
	// skipped (never stale/banner, zero Kalshi governor spend).
	adapter := NewExaAdapter("", "https://example.invalid", nil, 5)
	reg := NewFeedRegistry(bus, NewRoutingFetcher(nil, map[string]WebProvider{"web.exa": adapter}, nil, 0),
		[]FeedSpec{{ID: "web.nfl", Kind: "web.exa", IntervalS: 60, QueryTemplate: "{team} injury"}})
	if err := reg.Refresh(context.Background(), "web.nfl"); err != nil {
		t.Fatalf("disabled web feed must not error: %v", err)
	}
	if reg.Stats()[0].Skipped != true {
		t.Fatalf("disabled web feed not skipped: %+v", reg.Stats())
	}
}

func TestExaAdapterParityAndTTLCache(t *testing.T) {
	var calls int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		var req struct {
			Query    string `json:"query"`
			Contents struct {
				MaxAgeHours int  `json:"maxAgeHours"`
				Highlights  bool `json:"highlights"`
			} `json:"contents"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.Contents.MaxAgeHours != 168 || !req.Contents.Highlights {
			t.Fatalf("exa must use maxAgeHours + highlights (never livecrawl): %+v", req.Contents)
		}
		if req.Query != "saints injury" {
			t.Fatalf("query template not rendered: %q", req.Query)
		}
		_, _ = w.Write([]byte(`{"results":[
			{"title":"Saints injury report","url":"https://nfl.com/inj","highlights":["Kamara is questionable"],"publishedDate":"2026-12-01"}
		]}`))
	}))
	t.Cleanup(srv.Close)

	store, err := memory.Open(t.TempDir() + "/m.db")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()
	bus, _ := audit.NewBus(t.TempDir(), "t")
	defer func() { _ = bus.Close() }()

	adapter := NewExaAdapter("key-123", srv.URL, []string{"nfl.com"}, 5)
	fetcher := NewRoutingFetcher(nil, map[string]WebProvider{"web.exa": adapter}, store, time.Minute)
	reg := NewFeedRegistry(bus, fetcher,
		[]FeedSpec{{ID: "web.nfl", Kind: "web.exa", IntervalS: 60, QueryTemplate: "saints injury"}})

	// First fetch hits the provider; the sibling (same entity+topic) is cached.
	if err := reg.Refresh(context.Background(), "web.nfl"); err != nil {
		t.Fatal(err)
	}
	obs := reg.Latest("web.nfl")
	if len(obs) != 1 || !strings.Contains(obs[0].Text, "questionable") {
		t.Fatalf("exa obs = %+v", obs)
	}
	if obs[0].Tier != "official" { // nfl.com allowlisted
		t.Fatalf("tier = %q, want official (allowlist)", obs[0].Tier)
	}
	// Cache hit: another registry on the SAME store shares the fetch.
	if err := reg.Refresh(context.Background(), "web.nfl"); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("provider calls = %d, want 1 (TTL cache sibling hit)", calls)
	}
	// A second registry (same store + key) also hits the cache.
	reg2 := NewFeedRegistry(bus, NewRoutingFetcher(nil, map[string]WebProvider{"web.exa": adapter}, store, time.Minute),
		[]FeedSpec{{ID: "web.nfl", Kind: "web.exa", IntervalS: 60, QueryTemplate: "saints injury"}})
	_ = reg2.Refresh(context.Background(), "web.nfl")
	if calls != 1 {
		t.Fatalf("cross-registry cache miss: calls = %d", calls)
	}
}

func TestExaAdapterHTTPErrorTripsBreaker(t *testing.T) {
	// A 4xx must come back as an ERROR (never empty observations) so the
	// per-provider §18.7 circuit breaker trips — silent empties would look
	// like a healthy "no results" feed (M3-AUD-05).
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/search" {
			t.Fatalf("exa path = %q, want /search (never /query)", r.URL.Path)
		}
		http.Error(w, `{"error":"rate limited"}`, http.StatusTooManyRequests)
	}))
	t.Cleanup(srv.Close)
	adapter := NewExaAdapter("key-123", srv.URL, nil, 5)
	_, err := adapter.Fetch(context.Background(), FeedSpec{ID: "web.x", Kind: "web.exa"}, "q")
	if err == nil {
		t.Fatal("4xx must propagate an error")
	}
	if !strings.Contains(err.Error(), "web.exa: HTTP 429") {
		t.Fatalf("error = %v, want HTTP 429 surfaced", err)
	}
}

func TestExaAdapterNoKeyDisabled(t *testing.T) {
	call := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		call++
		_, _ = w.Write([]byte(`{"results":[]}`))
	}))
	t.Cleanup(srv.Close)
	adapter := NewExaAdapter("", srv.URL, nil, 5)
	if _, err := adapter.Fetch(context.Background(), FeedSpec{ID: "web.x", Kind: "web.exa"}, "q"); err != ErrNoTarget {
		t.Fatalf("key-absent fetch err = %v, want ErrNoTarget (zero provider calls)", err)
	}
	if call != 0 {
		t.Fatalf("provider called %d times with no key", call)
	}
}

func TestChangeGateSkipsUnchangedPasses(t *testing.T) {
	g := NewChangeGate()
	if !g.Changed("KXA", "fp-1", 0.50, 0.52, 2) {
		t.Fatal("first sighting must be changed")
	}
	// same fp + mid moved 1c (< 2c) -> unchanged.
	if g.Changed("KXA", "fp-1", 0.50, 0.51, 2) {
		t.Fatal("sub-floor move must skip")
	}
	// same fp + mid moved 2c (0.50/0.52 -> 0.52/0.54) -> changed.
	if !g.Changed("KXA", "fp-1", 0.52, 0.54, 2) {
		t.Fatal("2c move must pass")
	}
	// fp changed -> changed regardless of price.
	if !g.Changed("KXA", "fp-2", 0.52, 0.54, 2) {
		t.Fatal("fingerprint change must pass")
	}
}

func TestBatchReadSharesResearcherPerEvent(t *testing.T) {
	bus, _ := audit.NewBus(t.TempDir(), "t")
	defer func() { _ = bus.Close() }()
	sub := bus.Subscribe(audit.Lossy, 256)
	var researcherCalls, commCalls int
	router := NewModelRouter(RouterConfig{Primary: "m1", Cooldown: time.Hour}, bus)
	router.Register(&mockLLM{name: "m1", f: func(prompt string) (string, error) {
		switch {
		case strings.Contains(prompt, "role=researcher"):
			researcherCalls++
			return `{"p_raw":0.66}`, nil
		case strings.Contains(prompt, "role=communicator"):
			commCalls++
			return `{"probability":0.65,"confidence":0.9,"note":"ok"}`, nil
		case strings.Contains(prompt, "role=verifier"):
			return `{"level":0.64,"confidence":0.85}`, nil
		}
		return "", errorsNew("bad role")
	}})
	p := NewPipeline(PipeOptions{Bus: bus, Router: router})

	bid := 0.60
	// Two sibling strikes of the SAME series (event-level sharing).
	items := []BatchItem{
		{Market: domain.Market{Ticker: "KXS-1", Series: "KXS", Category: "Sports-NFL", Status: "active",
			CloseAt: time.Now().Add(2 * time.Hour)}, Book: domain.Book{YesBid: &bid, YesAsk: 0.64}, Corr: "c-1"},
		{Market: domain.Market{Ticker: "KXS-2", Series: "KXS", Category: "Sports-NFL", Status: "active",
			CloseAt: time.Now().Add(2 * time.Hour)}, Book: domain.Book{YesBid: &bid, YesAsk: 0.66}, Corr: "c-2"},
	}
	p.BatchRead(context.Background(), items)

	if researcherCalls != 1 {
		t.Fatalf("Researcher calls = %d, want 1 (shared per event_ticker)", researcherCalls)
	}
	if commCalls != 2 {
		t.Fatalf("communicator calls = %d, want 2 (per strike)", commCalls)
	}
	// One research.read per ticker with a UNIQUE pass id (I7).
	passes := map[string]bool{}
	reads := 0
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		select {
		case ev := <-sub:
			if ev.Type != domain.EvResearchRead {
				continue
			}
			reads++
			if pl, ok := ev.Payload.(domain.ResearchReadPayload); ok {
				passes[pl.PassID] = true
			}
		default:
			time.Sleep(5 * time.Millisecond)
		}
	}
	if reads != 2 || len(passes) != 2 {
		t.Fatalf("reads=%d unique_passes=%d, want 2/2", reads, len(passes))
	}
}

func errorsNew(s string) error { return contextError{s} }

type contextError struct{ msg string }

func (e contextError) Error() string { return e.msg }
