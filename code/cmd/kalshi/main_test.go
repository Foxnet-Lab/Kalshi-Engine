package main

// M2-HOTFIX-1 tests: the /events?status=open board walk (M2-AUD-02) and the
// live-data target resolver (M2-AUD-01) against openapi.yaml-shaped fixtures.

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"kalshi-v2/internal/domain"
	"kalshi-v2/internal/exchange"
	"kalshi-v2/internal/research"
)

const eventsFixture = `{
  "events": [
    {
      "event_ticker": "KXWPTEMP-MIAMI-1", "series_ticker": "KXWPTEMP",
      "title": "Will the Miami temperature at 2pm be at least 80F?", "category": "Weather",
      "markets": [
        {"ticker":"KXWPTEMP-MIAMI-1-80","title":"Miami 80F","status":"active",
         "close_time":"2026-12-17T18:00:00Z",
         "rules_primary":"Resolves Yes if the Miami temperature index is at least 80F.","rules_secondary":"sec"}
      ]
    },
    {
      "event_ticker": "KXNFL-GAME-1", "series_ticker": "KXNFL", "title": "NFL Game 1", "category": "Sports",
      "markets": [
        {"ticker":"KXNFL-GAME-1-HOME","title":"Home wins","status":"open",
         "close_time":"2026-12-16T20:00:00Z","rules_primary":"Resolves Yes if the home team wins.","rules_secondary":""}
      ]
    },
    {
      "event_ticker": "KXDJIA-1", "series_ticker": "KXDJIA", "title": "Dow Jones close", "category": "Finance",
      "markets": [
        {"ticker":"KXDJIA-1-UP","title":"DJIA up","status":"active","close_time":"2026-12-16T21:00:00Z","rules_primary":""}
      ]
    }
  ],
  "milestones": [{"id":"ms-456"},{"id":"ms-123"}],
  "cursor": ""
}`

func testExchangeClient(t *testing.T, base string) *exchange.Client {
	t.Helper()
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, _ := x509.MarshalPKCS8PrivateKey(priv)
	p := filepath.Join(t.TempDir(), "k.pem")
	if err := os.WriteFile(p, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	cl, err := exchange.New(exchange.Config{BaseURL: base, KeyID: "k", KeyFile: p})
	if err != nil {
		t.Fatal(err)
	}
	return cl
}

func TestBoardEventsWalkAndLiveDataResolver(t *testing.T) {
	var gotQuery url.Values
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotQuery = r.URL.Query()
		if strings.HasSuffix(r.URL.Path, "/trade-api/v2/events") {
			_, _ = fmt.Fprint(w, eventsFixture)
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(srv.Close)

	cl := testExchangeClient(t, srv.URL)
	b := newBoard(cl)
	b.walk(context.Background())

	// The walk queried /events with the canonical open-events params (M2-AUD-02).
	if gotQuery.Get("status") != "open" || gotQuery.Get("with_nested_markets") != "true" ||
		gotQuery.Get("with_milestones") != "true" {
		t.Fatalf("events walk params = %v, want status=open&with_nested_markets&with_milestones", gotQuery)
	}

	// Market metadata: real close_time/status + Series/Category/Title/Rules.
	ms := b.Markets()
	if len(ms) != 3 {
		t.Fatalf("board markets = %d, want 3: %+v", len(ms), ms)
	}
	var wm *domain.Market
	for i := range ms {
		if ms[i].Ticker == "KXWPTEMP-MIAMI-1-80" {
			wm = &ms[i]
		}
		if ms[i].Ticker == "KXDJIA-1-UP" {
			if ms[i].Series != "KXDJIA" || ms[i].Category != "Finance" {
				t.Fatalf("KXDJIA market = %+v (finance index, not deterministic)", ms[i])
			}
		}
	}
	if wm == nil {
		t.Fatal("weather market missing from board")
	}
	if wm.Series != "KXWPTEMP" || wm.Category != "Weather" || wm.Title != "Miami 80F" {
		t.Fatalf("weather market fields = %+v", *wm)
	}
	if !strings.Contains(wm.Rules, "80F") {
		t.Fatalf("rules_primary not populated: %q", wm.Rules)
	}
	wantClose := time.Date(2026, 12, 17, 18, 0, 0, 0, time.UTC)
	if !wm.CloseAt.Equal(wantClose) {
		t.Fatalf("close_time = %v, want %v (real exchange close_time)", wm.CloseAt, wantClose)
	}

	// Weather target: the active city (from event titles) with last_sec=600.
	spec := research.FeedSpec{ID: "weather.venue", Kind: "kalshi.weather", Path: "/trade-api/v2/live_data/weather/{city}"}
	path, q, ok := b.Resolve(spec)
	if !ok {
		t.Fatal("weather feed not resolved despite active Miami event")
	}
	if !strings.Contains(path, "/weather/miami") {
		t.Fatalf("weather path = %q, want /weather/miami", path)
	}
	if q.Get("last_sec") != "600" {
		t.Fatalf("weather params missing last_sec=600: %v", q)
	}

	// Milestone targets (sorted: ms-123 first) for game_stats + batch.
	if path, _, ok := b.Resolve(research.FeedSpec{ID: "sports.game_stats", Kind: "kalshi.milestone", Path: "/trade-api/v2/live_data/milestone/{milestone_id}/game_stats"}); !ok || !strings.Contains(path, "/ms-123/") {
		t.Fatalf("game_stats path = %q ok=%v", path, ok)
	}
	if path, q, ok := b.Resolve(research.FeedSpec{ID: "live_data.batch", Kind: "kalshi.live_data.batch", Path: "/trade-api/v2/live_data/batch"}); !ok ||
		!reflect.DeepEqual(q["milestone_ids"], []string{"ms-123", "ms-456"}) {
		t.Fatalf("batch = %q milestone_ids=%v ok=%v (want repeated explode:true keys)", path, q["milestone_ids"], ok)
	}

	// Forecast enrichment: series/event pair with required params.
	path, q, ok = b.Resolve(research.FeedSpec{ID: "sports.forecast", Kind: "kalshi.events.forecast", Path: "/trade-api/v2/series/{series_ticker}/events/{event_ticker}/forecast_percentile_history"})
	if !ok || !strings.Contains(path, "/series/") || !strings.Contains(path, "/forecast_percentile_history") {
		t.Fatalf("forecast path = %q ok=%v", path, ok)
	}
	if q.Get("percentiles") != "5000" || q.Get("period_interval") != "60" || q.Get("start_ts") == "" || q.Get("end_ts") == "" {
		t.Fatalf("forecast params = %v", q)
	}

	// Unresolvable / no-target -> skip (never literal "{...}").
	if _, _, ok := b.Resolve(research.FeedSpec{ID: "x", Kind: "nope", Path: "/trade-api/v2/live_data/weather/{city}"}); ok {
		t.Fatal("unknown kind resolved a target")
	}
}

// M2-AUD-06: /live_data/batch caps milestone_ids to maxItems: 100 and keeps
// the explode:true repeated-key encoding.
func TestBoardBatchMilestoneCap(t *testing.T) {
	ids := make([]string, 150)
	for i := range ids {
		ids[i] = fmt.Sprintf("ms-%03d", i)
	}
	b := &board{}
	b.mu.Lock()
	b.milestones = ids
	b.mu.Unlock()

	path, q, ok := b.Resolve(research.FeedSpec{ID: "live_data.batch", Kind: "kalshi.live_data.batch", Path: "/trade-api/v2/live_data/batch"})
	if !ok {
		t.Fatal("batch resolve failed with milestones present")
	}
	if path != "/trade-api/v2/live_data/batch" {
		t.Fatalf("batch path = %q", path)
	}
	if got := q["milestone_ids"]; len(got) != 100 {
		t.Fatalf("milestone_ids count = %d, want 100 (openapi maxItems)", len(got))
	}
	if got := q["milestone_ids"]; got[0] != "ms-000" || got[99] != "ms-099" {
		t.Fatalf("milestone_ids = %v, want the first 100 in order", got)
	}
	// The >100 overflow is deterministically dropped, not app-broken.
	if got := q.Encode(); len(got) == 0 {
		t.Fatal("empty batch query")
	}
}

// M2-AUD-07: Markets() triggers a PERIODIC board refresh (transient boot
// failures recover; newly opened events update targets).
func TestBoardPeriodicRefresh(t *testing.T) {
	var calls int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		_, _ = fmt.Fprint(w, eventsFixture)
	}))
	t.Cleanup(srv.Close)

	cl := testExchangeClient(t, srv.URL)
	b := newBoard(cl)
	b.walk(context.Background())
	base := calls

	// Within the interval: no re-walk.
	_ = b.Markets()
	if calls != base {
		t.Fatalf("Markets() re-walked inside the interval (calls=%d want %d)", calls, base)
	}
	// Aged past the interval: Markets() re-walks once.
	b.mu.Lock()
	b.lastWalk = time.Now().Add(-(boardWalkInterval + time.Second))
	b.mu.Unlock()
	_ = b.Markets()
	if calls != base+1 {
		t.Fatalf("Markets() did not refresh after the interval (calls=%d want %d)", calls, base+1)
	}
	// Concurrent refresh is single-flight: back-to-back Markets() calls walk once.
	b.mu.Lock()
	b.lastWalk = time.Now().Add(-(boardWalkInterval + time.Second))
	b.mu.Unlock()
	_ = b.Markets()
	_ = b.Markets()
	if calls != base+2 {
		t.Fatalf("single-flight walk broken (calls=%d want %d)", calls, base+2)
	}
}
