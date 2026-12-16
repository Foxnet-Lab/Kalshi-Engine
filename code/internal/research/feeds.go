package research

// Feeds: canonical Kalshi /live_data/ plane (docs/API-OPPORTUNITIES.md #5),
// governor-gated (P3 = research & feeds class, §12.10), point-in-time (I9):
// a feed with no update in > 2x its configured interval_s is marked stale,
// excluded from the context bundle, and surfaced via a feed.stale banner.

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/config"
	"kalshi-v2/internal/domain"
	"kalshi-v2/internal/exchange"
)

// FeedSpec is one registered feed source. Path references the canonical REST
// path (placeholder tokens are resolved by the client's PathResolver).
type FeedSpec struct {
	ID        string
	Kind      string
	IntervalS int
	Path      string
}

// DefaultFeedSpecs are the §18.4/API-OPPORTUNITIES #5 canonical feeds.
func DefaultFeedSpecs() []FeedSpec {
	return []FeedSpec{
		{ID: "weather.venue", Kind: "kalshi.weather", IntervalS: 300, Path: "/trade-api/v2/live_data/weather/{city}"},
		{ID: "weather.calibrations", Kind: "kalshi.weather.calibrations", IntervalS: 3600, Path: "/trade-api/v2/live_data/weather/{city}/calibrations"},
		{ID: "sports.game_stats", Kind: "kalshi.milestone", IntervalS: 60, Path: "/trade-api/v2/live_data/milestone/{id}/game_stats"},
		{ID: "sports.events", Kind: "kalshi.events", IntervalS: 60, Path: "/trade-api/v2/live_data/events/{event_ticker}"},
	}
}

// KalshiFetcher fetches one feed. Implementations may be governor-gated REST
// (KalshiFeedClient) or deterministic mocks in tests.
type KalshiFetcher interface {
	Fetch(ctx context.Context, spec FeedSpec) ([]domain.FeedObservationPayload, error)
}

// KalshiFeedClient is the governor-gated /live_data REST client (§12.10: P3).
type KalshiFeedClient struct {
	cl      *exchange.Client
	resolve func(spec FeedSpec) string // path template substitution (nil = as-is)
}

// NewKalshiFeedClient wires the feed client to the signed exchange client.
func NewKalshiFeedClient(cl *exchange.Client, resolve func(FeedSpec) string) *KalshiFeedClient {
	return &KalshiFeedClient{cl: cl, resolve: resolve}
}

// Fetch performs ONE signed GET through the governor's P3 class.
func (k *KalshiFeedClient) Fetch(ctx context.Context, spec FeedSpec) ([]domain.FeedObservationPayload, error) {
	path := spec.Path
	if k.resolve != nil {
		path = k.resolve(spec)
	}
	body, err := k.cl.AuthedGetClass(ctx, exchange.P3, path, nil)
	if err != nil {
		return nil, err
	}
	return parseFeedObs(spec, body), nil
}

// parseFeedObs extracts observations leniently — the live /live_data response
// shapes are probed per §12.6 (the numeric/text pick list covers the canonical
// weather/index + game_stats fields).
func parseFeedObs(spec FeedSpec, body []byte) []domain.FeedObservationPayload {
	var m map[string]any
	if err := json.Unmarshal(body, &m); err != nil {
		return []domain.FeedObservationPayload{{FeedID: spec.ID, Source: "kalshi", Text: clip(string(body), 160)}}
	}
	var out []domain.FeedObservationPayload
	numKeys := []string{"value", "temperature_f", "temperature", "price", "points", "total"}
	textKeys := []string{"city", "condition", "status", "text", "event_ticker"}
	var val float64
	var key, text string
	for _, k := range numKeys {
		if n, ok := num(m[k]); ok {
			val = n
			key = k
			break
		}
	}
	for _, k := range textKeys {
		if s, ok := m[k].(string); ok && s != "" {
			text = s
			if key == "" {
				key = k
			}
			break
		}
	}
	if key == "" {
		key = "value"
	}
	out = append(out, domain.FeedObservationPayload{FeedID: spec.ID, Key: key, Value: val, Text: text, Source: "kalshi"})
	return out
}

// num parses a JSON number or numeric string ("0.5").
func num(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case string:
		var f float64
		if _, err := fmt.Sscanf(strings.TrimSpace(n), "%f", &f); err == nil {
			return f, true
		}
	}
	return 0, false
}

func clip(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

// FeedRegistry owns feed freshness and observations (I9). Refresh is
// goroutine-safe; Start runs the per-interval fetch loop.
type FeedRegistry struct {
	bus     *audit.Bus
	fetcher KalshiFetcher

	mu         sync.Mutex
	specs      map[string]FeedSpec
	lastFetch  map[string]time.Time
	lastObs    map[string][]domain.FeedObservationPayload
	lastErr    map[string]string
	inFlight   map[string]bool
	staleShown map[string]bool
}

func NewFeedRegistry(bus *audit.Bus, fetcher KalshiFetcher, specs []FeedSpec) *FeedRegistry {
	r := &FeedRegistry{
		bus:        bus,
		fetcher:    fetcher,
		specs:      map[string]FeedSpec{},
		lastFetch:  map[string]time.Time{},
		lastObs:    map[string][]domain.FeedObservationPayload{},
		lastErr:    map[string]string{},
		inFlight:   map[string]bool{},
		staleShown: map[string]bool{},
	}
	for _, s := range specs {
		r.specs[s.ID] = s
	}
	return r
}

// MergedSpecs returns the built-in specs overridden by config.feeds
// (kind + interval_s), keeping order deterministic.
func (r *FeedRegistry) MergedSpecs(cfgFeeds map[string]config.FeedCfg) []FeedSpec {
	out := make([]FeedSpec, 0, len(r.specs))
	for id, s := range r.specs {
		if c, ok := cfgFeeds[id]; ok {
			if c.Kind != "" {
				s.Kind = c.Kind
			}
			if c.IntervalS > 0 {
				s.IntervalS = c.IntervalS
			}
		}
		out = append(out, s)
	}
	return out
}

// Refresh fetches one feed (no-op while an identical refresh is in flight).
// On success the observation + timestamp are recorded (I9 freshness); the
// stale banner (if any) is cleared.
func (r *FeedRegistry) Refresh(ctx context.Context, id string) error {
	r.mu.Lock()
	if r.inFlight[id] {
		r.mu.Unlock()
		return nil
	}
	r.inFlight[id] = true
	spec, ok := r.specs[id]
	r.mu.Unlock()
	if !ok || r.fetcher == nil {
		r.mu.Lock()
		delete(r.inFlight, id)
		r.mu.Unlock()
		return fmt.Errorf("feed %s: not registered", id)
	}
	obs, err := r.fetcher.Fetch(ctx, spec)
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.inFlight, id)
	if err != nil {
		r.lastErr[id] = err.Error()
		return err
	}
	r.lastObs[id] = obs
	r.lastFetch[id] = time.Now().UTC()
	delete(r.lastErr, id)
	delete(r.staleShown, id) // fresh again — allow a future stale banner
	return nil
}

// Start fetches all feeds immediately ("immediate-first", like the sweeper),
// then refreshes each feed at its own interval.
func (r *FeedRegistry) Start(ctx context.Context) {
	for _, id := range r.ids() {
		go func(f string) { _ = r.Refresh(ctx, f) }(id)
	}
	tk := time.NewTicker(time.Second)
	defer tk.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-tk.C:
			due := r.due(now.UTC())
			for _, id := range due {
				go func(f string) { _ = r.Refresh(ctx, f) }(id)
			}
		}
	}
}

func (r *FeedRegistry) ids() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, 0, len(r.specs))
	for id := range r.specs {
		out = append(out, id)
	}
	return out
}

func (r *FeedRegistry) due(now time.Time) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for id, s := range r.specs {
		if r.inFlight[id] {
			continue
		}
		iv := time.Duration(s.IntervalS) * time.Second
		last, ok := r.lastFetch[id]
		if !ok || now.Sub(last) >= iv {
			out = append(out, id)
		}
	}
	return out
}

// Interval returns a feed's configured interval (stats/TUI).
func (r *FeedRegistry) Interval(id string) time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	if s, ok := r.specs[id]; ok {
		return time.Duration(s.IntervalS) * time.Second
	}
	return 0
}

// Stale reports I9 staleness: no update in > 2x the configured interval.
func (r *FeedRegistry) Stale(id string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.staleLocked(id, time.Now().UTC())
}

func (r *FeedRegistry) staleLocked(id string, now time.Time) bool {
	s, ok := r.specs[id]
	if !ok {
		return true
	}
	last, ok := r.lastFetch[id]
	if !ok { // never fetched / fetch failed
		return true
	}
	return now.Sub(last) > 2*time.Duration(s.IntervalS)*time.Second
}

// Latest returns current non-stale observations; a stale feed returns nil and
// emits a feed.stale banner once per stale transition (I9).
func (r *FeedRegistry) Latest(id string) []domain.FeedObservationPayload {
	now := time.Now().UTC()
	r.mu.Lock()
	stale := r.staleLocked(id, now)
	obs := r.lastObs[id]
	banner := ""
	if stale && !r.staleShown[id] {
		r.staleShown[id] = true
		banner = "feed.stale:" + id
	}
	r.mu.Unlock()
	if banner != "" && r.bus != nil {
		_ = r.bus.Publishf("feeds", domain.EvBanner, id, "", domain.BannerPayload{Text: banner})
	}
	if stale {
		return nil
	}
	return obs
}

// Stats is the FEEDS pane view model.
type FeedStats struct {
	ID           string
	Kind         string
	Interval     time.Duration
	Observations int
	Stale        bool
	LastFetch    time.Time
	LastErr      string
}

func (r *FeedRegistry) Stats() []FeedStats {
	now := time.Now().UTC()
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]FeedStats, 0, len(r.specs))
	for id, s := range r.specs {
		out = append(out, FeedStats{
			ID: id, Kind: s.Kind, Interval: time.Duration(s.IntervalS) * time.Second,
			Observations: len(r.lastObs[id]),
			Stale:        r.staleLocked(id, now),
			LastFetch:    r.lastFetch[id],
			LastErr:      r.lastErr[id],
		})
	}
	return out
}
