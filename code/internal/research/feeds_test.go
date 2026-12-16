package research

// M2-SPEC §2/§7 feed tests: I9 point-in-time discipline — a feed with no update
// in > 2x its interval_s is excluded from the context bundle and surfaces a
// feed.stale banner; EvFeedObs flows for injected context.

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/domain"
	"kalshi-v2/internal/exchange"
)

type fakeFetcher struct {
	obs   []domain.FeedObservationPayload
	err   error
	calls atomic.Int64
}

func (f *fakeFetcher) Fetch(_ context.Context, _ FeedSpec) ([]domain.FeedObservationPayload, error) {
	f.calls.Add(1)
	if f.err != nil {
		return nil, f.err
	}
	return f.obs, nil
}

func TestFeedObservationEventAndContextInjection(t *testing.T) {
	bus := mustBus(t)
	sub := bus.Subscribe(audit.Lossy, 64)
	faker := &fakeFetcher{obs: []domain.FeedObservationPayload{
		{FeedID: "weather.venue", Key: "city", Value: 59, Text: "WPB", Source: "kalshi"},
	}}
	reg := NewFeedRegistry(bus, faker, DefaultFeedSpecs())
	if err := reg.Refresh(context.Background(), "weather.venue"); err != nil {
		t.Fatal(err)
	}

	// Feed observations are injected into the context bundle (I7).
	dom := DefaultRegistry().specs["weather"]
	bid := 0.5
	c := buildContext(domain.Market{Ticker: "KXWPB-1", Category: "Weather", Status: "active"},
		domain.Book{YesBid: &bid, YesAsk: 0.55}, dom, reg, nil, time.Now().UTC())
	found := false
	for _, o := range c.Obs {
		if o.FeedID == "weather.venue" && o.Value == 59 {
			found = true
		}
	}
	if !found {
		t.Fatalf("context missing weather observation: %+v", c.Obs)
	}
	if !strings.Contains(c.Fingerprint, "WPB") {
		t.Fatalf("fingerprint missing feed value: %q", c.Fingerprint)
	}
	// Emit EvFeedObs for the injected context (I7).
	_ = bus.Publishf("research", domain.EvFeedObs, "KXWPB-1", "", c.Obs[0])
	seen := false
	deadline := time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) {
		select {
		case ev := <-sub:
			if ev.Type == domain.EvFeedObs {
				if pl, ok := ev.Payload.(domain.FeedObservationPayload); ok && pl.FeedID == "weather.venue" {
					seen = true
				}
			}
		default:
			time.Sleep(2 * time.Millisecond)
		}
	}
	if !seen {
		t.Fatal("EvFeedObs not delivered")
	}
}

// M2-AUD-01: parseFeedObs decodes the EXACT openapi.yaml live_data envelopes.
func TestParseFeedObsLiveEnvelopes(t *testing.T) {
	cases := []struct {
		kind  string
		body  string
		key   string
		value float64
		text  string
	}{
		{
			// GetWeatherIndexResponse: latest non-`incomplete` timeseries point.
			kind: "kalshi.weather",
			body: `{"city":"miami","units":"fahrenheit","config_version":"miami-temperature-v1.0","timeseries":[
				{"t":1736000000000,"status":"incomplete","contributors":2},
				{"t":1736000060000,"v":74.23,"status":"normal","contributors":5},
				{"t":1736000120000,"v":74.25,"status":"degraded","contributors":4}]}`,
			key: "temperature_f", value: 74.25,
		},
		{
			// One point with v absent (incomplete) -> no complete point.
			kind: "kalshi.weather",
			body: `{"city":"miami","units":"fahrenheit","timeseries":[{"t":1,"status":"incomplete"}]}`,
			key:  "temperature_f", value: 0,
		},
		{
			// GetWeatherIndexCalibrationsResponse: tail calibration entry.
			kind: "kalshi.weather.calibrations",
			body: `{"city":"miami","units":"celsius","calibrations":[
				{"config_version":"miami-temperature-v1.0","effective_at_ms":1735000000000,"city_reference_c":25.1,"stations":[]},
				{"config_version":"miami-temperature-v1.0-cal-20260831","effective_at_ms":1736000000000,"city_reference_c":24.8,"stations":[]}]}`,
			key: "city_reference_c", value: 24.8,
		},
		{
			// GetEventLiveDataResponse: nested live_data.details.
			kind: "kalshi.events",
			body: `{"live_data":{"type":"crypto.price","details":{"price":99123.45,"status":"live"},"is_historical":false}}`,
			key:  "price", value: 99123.45,
		},
		{
			// GetGameStatsResponse with pbp.periods.
			kind: "kalshi.milestone",
			body: `{"pbp":{"periods":[{"events":[{"play":"TD"}]},{"events":[]}]}}`,
			key:  "pbp_periods", value: 2,
		},
		{
			// GetGameStatsResponse EMPTY object ({} with pbp omitted) — clean.
			kind: "kalshi.milestone",
			body: `{}`,
			key:  "pbp", value: 0,
		},
		{
			// GetLiveDatasResponse: live_datas[], {} details entries skipped.
			kind: "kalshi.live_data.batch",
			body: `{"live_datas":[
				{"type":"football.game","details":{"score":17},"milestone_id":"m1"},
				{"type":"football.game","details":{},"milestone_id":"m2"}]}`,
			key: "milestone:m1", value: 17,
		},
		{
			// GetEventForecastPercentilesHistoryResponse: tail p50.
			kind: "kalshi.events.forecast",
			body: `{"forecast_history":[{"event_ticker":"KX-1","end_period_ts":1736000000,"period_interval":60,
				"percentile_points":[{"percentile":5000,"raw_numerical_forecast":75.5,"numerical_forecast":75.5,"formatted_forecast":"75.5F"}]}]}`,
			key: "p50", value: 75.5,
		},
	}
	for i, tc := range cases {
		spec := FeedSpec{ID: "f" + itoa(i), Kind: tc.kind}
		obs := parseFeedObs(spec, []byte(tc.body))
		if len(obs) == 0 {
			t.Fatalf("case %d (%s): no observations", i, tc.kind)
		}
		got := obs[0]
		if got.Key != tc.key || math.Abs(got.Value-tc.value) > 1e-9 {
			t.Fatalf("case %d (%s): obs = %+v, want key=%s value=%v", i, tc.kind, got, tc.key, tc.value)
		}
	}
}

func itoa(n int) string { return fmt.Sprintf("%d", n) }

// M2-AUD-01: a feed with NO active live target is SKIPPED — never stale, never
// an error streak, never a banner; the literal "{...}" path is never requested.
func TestFeedNoActiveTargetSkipped(t *testing.T) {
	bus := mustBus(t)
	sub := bus.Subscribe(audit.Lossy, 64)
	reg := NewFeedRegistry(bus, &fakeFetcher{err: ErrNoTarget},
		[]FeedSpec{{ID: "sports.game_stats", Kind: "kalshi.milestone", IntervalS: 60, Path: "/trade-api/v2/live_data/milestone/{milestone_id}/game_stats"}})
	if err := reg.Refresh(context.Background(), "sports.game_stats"); err != nil {
		t.Fatalf("skip must not surface an error: %v", err)
	}
	if reg.Stale("sports.game_stats") {
		t.Fatal("skipped feed reported stale (no target is not a stall)")
	}
	if obs := reg.Latest("sports.game_stats"); len(obs) != 0 {
		t.Fatalf("skipped feed served observations: %+v", obs)
	}
	select {
	case ev := <-sub:
		t.Fatalf("skipped feed emitted a banner: %+v", ev)
	default:
	}
	st := reg.Stats()
	if len(st) == 0 || !st[0].Skipped || st[0].Stale {
		t.Fatalf("stats wrong for skipped feed: %+v", st)
	}
}

// M2-AUD-01: the KalshiFeedClient appends last_sec=600 on weather, and skips a
// literal placeholder path when nothing resolves.
func TestKalshiFeedClientWeatherLastSecAndPathSkip(t *testing.T) {
	var gotPath string
	var gotQuery url.Values
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotQuery = r.URL.Query()
		_, _ = fmt.Fprint(w, `{"city":"miami","units":"fahrenheit","timeseries":[{"t":1,"v":74.2,"status":"normal"}]}`)
	}))
	t.Cleanup(srv.Close)

	cl := feedTestClient(t, srv.URL)
	resolve := func(spec FeedSpec) (string, url.Values, bool) {
		switch spec.ID {
		case "weather.venue":
			return "/trade-api/v2/live_data/weather/miami", nil, true
		case "unresolvable":
			return "", nil, false
		}
		return spec.Path, nil, true
	}
	fc := NewKalshiFeedClient(cl, resolve)

	obs, err := fc.Fetch(context.Background(), FeedSpec{ID: "weather.venue", Kind: "kalshi.weather", Path: "/trade-api/v2/live_data/weather/{city}"})
	if err != nil {
		t.Fatal(err)
	}
	if gotPath != "/trade-api/v2/live_data/weather/miami" {
		t.Fatalf("path = %q, want resolved city path", gotPath)
	}
	if gotQuery.Get("last_sec") != "600" {
		t.Fatalf("weather query missing last_sec=600: %v", gotQuery)
	}
	if len(obs) != 1 || obs[0].Value != 74.2 {
		t.Fatalf("weather obs = %+v", obs)
	}

	// No resolver -> literal placeholder refusenik.
	noRes := NewKalshiFeedClient(cl, nil)
	if _, err := noRes.Fetch(context.Background(), FeedSpec{ID: "sports.game_stats", Kind: "kalshi.milestone", Path: "/trade-api/v2/live_data/milestone/{milestone_id}/game_stats"}); !errors.Is(err, ErrNoTarget) {
		t.Fatalf("literal placeholder path not refused: %v", err)
	}
	// Resolver reports no active target -> skip.
	if _, err := fc.Fetch(context.Background(), FeedSpec{ID: "unresolvable", Path: "/x"}); !errors.Is(err, ErrNoTarget) {
		t.Fatalf("no-target feed not skipped: %v", err)
	}
}

// feedTestClient builds a signing exchange client pointed at a local server.
func feedTestClient(t *testing.T, base string) *exchange.Client {
	t.Helper()
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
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

// M2-AUD-07: a feed skipped for ErrNoTarget is RE-CHECKED every interval and
// transitions to active once a target appears (never latched permanently).
func TestSkippedFeedRecoversWhenTargetAppears(t *testing.T) {
	bus := mustBus(t)
	sub := bus.Subscribe(audit.Lossy, 64)
	faker := &fakeFetcher{err: ErrNoTarget}
	reg := NewFeedRegistry(bus, faker, []FeedSpec{{ID: "sports.game_stats", Kind: "kalshi.milestone", IntervalS: 1, Path: "/trade-api/v2/live_data/milestone/{milestone_id}/game_stats"}})

	if err := reg.Refresh(context.Background(), "sports.game_stats"); err != nil {
		t.Fatalf("skip must not surface an error: %v", err)
	}
	if !reg.Stats()[0].Skipped {
		t.Fatal("feed not marked skipped")
	}
	if obs := reg.Latest("sports.game_stats"); len(obs) != 0 {
		t.Fatalf("skipped feed served observations: %+v", obs)
	}

	// A target appears: the in-memory resolver now has observations.
	faker.err = nil
	faker.obs = []domain.FeedObservationPayload{{FeedID: "sports.game_stats", Key: "pbp_periods", Value: 2, Source: "kalshi"}}

	// Inside the feed's interval the skip persists...
	now := time.Now().UTC()
	if due := reg.due(now); contains(due, "sports.game_stats") {
		t.Fatalf("feed re-checked before its interval: %v", due)
	}
	// ...and after the interval the feed is re-checked, un-latching.
	reg.mu.Lock()
	reg.lastAttempt["sports.game_stats"] = now.Add(-2 * time.Second)
	reg.mu.Unlock()
	if due := reg.due(time.Now().UTC()); !contains(due, "sports.game_stats") {
		t.Fatalf("feed not scheduled for re-check after interval: %v", due)
	}
	if err := reg.Refresh(context.Background(), "sports.game_stats"); err != nil {
		t.Fatal(err)
	}
	if reg.Stale("sports.game_stats") || len(reg.Latest("sports.game_stats")) != 1 {
		t.Fatalf("feed did not un-skip: stats=%+v", reg.Stats())
	}
	select {
	case ev := <-sub:
		if ev.Type != domain.EvFeedObs {
			t.Fatalf("unexpected event during recovery: %+v", ev)
		}
	default: // no banner expected on recovery
	}
}

func contains(s []string, want string) bool {
	for _, v := range s {
		if v == want {
			return true
		}
	}
	return false
}

// M2-AUD-04: Refresh publishes EvFeedObs on success (I7 + the FEEDS pane).
func TestRefreshPublishesFeedObservations(t *testing.T) {
	bus := mustBus(t)
	sub := bus.Subscribe(audit.Lossy, 64)
	faker := &fakeFetcher{obs: []domain.FeedObservationPayload{
		{FeedID: "weather.venue", Key: "temperature_f", Value: 84, Source: "kalshi"},
	}}
	reg := NewFeedRegistry(bus, faker, []FeedSpec{{ID: "weather.venue", Kind: "kalshi.weather", IntervalS: 1, Path: "/x"}})
	if err := reg.Refresh(context.Background(), "weather.venue"); err != nil {
		t.Fatal(err)
	}
	seen := false
	deadline := time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) {
		select {
		case ev := <-sub:
			if ev.Type == domain.EvFeedObs {
				if pl, ok := ev.Payload.(domain.FeedObservationPayload); ok && pl.FeedID == "weather.venue" && pl.Value == 84 {
					seen = true
				}
			}
		default:
			time.Sleep(2 * time.Millisecond)
		}
	}
	if !seen {
		t.Fatal("Refresh did not publish EvFeedObs")
	}
}

// I9: > 2x interval_s old -> stale -> excluded from the bundle + feed.stale banner.
func TestStaleFeedExcludedWithBanner(t *testing.T) {
	bus := mustBus(t)
	sub := bus.Subscribe(audit.Lossy, 64)
	reg := NewFeedRegistry(bus, &fakeFetcher{obs: []domain.FeedObservationPayload{
		{FeedID: "weather.venue", Key: "temperature_f", Value: 84, Source: "kalshi"},
	}}, []FeedSpec{{ID: "weather.venue", Kind: "kalshi.weather", IntervalS: 1, Path: "/x"}})

	if err := reg.Refresh(context.Background(), "weather.venue"); err != nil {
		t.Fatal(err)
	}
	if reg.Stale("weather.venue") || len(reg.Latest("weather.venue")) != 1 {
		t.Fatal("fresh feed reported stale/empty")
	}

	// Backdate the fetch past 2x interval (1s -> 2s) to simulate a stalled feed.
	reg.mu.Lock()
	reg.lastFetch["weather.venue"] = reg.lastFetch["weather.venue"].Add(-3 * time.Second)
	reg.mu.Unlock()

	if !reg.Stale("weather.venue") {
		t.Fatal("stale feed not detected (I9)")
	}
	if obs := reg.Latest("weather.venue"); len(obs) != 0 {
		t.Fatalf("stale feed served observations: %+v", obs)
	}
	// feed.stale banner emitted once.
	seenStale := false
	deadline := time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) {
		select {
		case ev := <-sub:
			if ev.Type == domain.EvBanner {
				if pl, ok := ev.Payload.(domain.BannerPayload); ok && pl.Text == "feed.stale:weather.venue" {
					seenStale = true
				}
			}
		default:
			time.Sleep(2 * time.Millisecond)
		}
	}
	if !seenStale {
		t.Fatal("feed.stale banner not emitted")
	}

	// The context assembler must EXCLUDE the stale feed (I9).
	dom := DefaultRegistry().specs["weather"]
	c := buildContext(domain.Market{Ticker: "KXWPB-1", Category: "Weather", Status: "active"},
		domain.Book{}, dom, reg, nil, time.Now().UTC())
	for _, o := range c.Obs {
		if o.FeedID == "weather.venue" {
			t.Fatalf("context bundle contains a stale feed observation: %+v", o)
		}
	}
	if strings.Contains(c.Fingerprint, "temperature_f") {
		t.Fatalf("stale feed tagged into the fingerprint: %q", c.Fingerprint)
	}

	// A successful refresh clears the stale flag (and permits a future banner).
	reg.mu.Lock()
	reg.lastFetch["weather.venue"] = time.Now().UTC()
	reg.mu.Unlock()
	if reg.Stale("weather.venue") {
		t.Fatal("refresh did not clear staleness")
	}
}
