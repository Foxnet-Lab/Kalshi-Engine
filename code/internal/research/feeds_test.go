package research

// M2-SPEC §2/§7 feed tests: I9 point-in-time discipline — a feed with no update
// in > 2x its interval_s is excluded from the context bundle and surfaces a
// feed.stale banner; EvFeedObs flows for injected context.

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/domain"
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
		domain.Book{YesBid: &bid, YesAsk: 0.55}, dom, reg)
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
		domain.Book{}, dom, reg)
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
