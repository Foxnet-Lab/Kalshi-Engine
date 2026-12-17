package research

// Feeds: canonical Kalshi /live_data/ plane (docs/API-OPPORTUNITIES.md #5,
// Foxnet-Lab/kalshi specs/openapi.yaml), governor-gated (P3 = research & feeds
// class, §12.10), point-in-time (I9): a feed with no update in > 2x its
// configured interval_s is marked stale, excluded from the context bundle, and
// surfaced via a feed.stale banner. Placeholder targets ({city}, {id},
// {event_ticker}, series/event pairs) resolve through the live board resolver;
// a feed with NO active target is SKIPPED — never requested with literal
// "{...}" paths (M2-AUD-01).

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/config"
	"kalshi-v2/internal/domain"
	"kalshi-v2/internal/exchange"
)

// FeedSpec is one registered feed source. Kind selects the wire envelope
// decoder (§ openapi.yaml, M2-AUD-01); web.* kinds carry their query template
// and per-feed search knobs (M3H2-AUD-03).
type FeedSpec struct {
	ID              string
	Kind            string
	IntervalS       int
	Path            string   // canonical REST path (placeholder tokens resolved by the client)
	QueryTemplate   string   // web-search query template (§10.4)
	MaxResults      int      // web-search result cap (default 5)
	OfficialDomains []string // per-feed §10.4 official-domain allowlist
	CacheTTLS       int      // per-feed web-search TTL seconds (0 = global default)
}

// DefaultFeedSpecs are the canonical feeds (openapi.yaml live_data section +
// API-OPPORTUNITIES #5, M2-AUD-01/05).
func DefaultFeedSpecs() []FeedSpec {
	return []FeedSpec{
		{ID: "weather.venue", Kind: "kalshi.weather", IntervalS: 300, Path: "/trade-api/v2/live_data/weather/{city}"},
		{ID: "weather.calibrations", Kind: "kalshi.weather.calibrations", IntervalS: 3600, Path: "/trade-api/v2/live_data/weather/{city}/calibrations"},
		{ID: "sports.game_stats", Kind: "kalshi.milestone", IntervalS: 60, Path: "/trade-api/v2/live_data/milestone/{milestone_id}/game_stats"},
		{ID: "sports.events", Kind: "kalshi.events", IntervalS: 60, Path: "/trade-api/v2/live_data/events/{event_ticker}"},
		{ID: "sports.forecast", Kind: "kalshi.events.forecast", IntervalS: 300, Path: "/trade-api/v2/series/{series_ticker}/events/{event_ticker}/forecast_percentile_history"},
		{ID: "live_data.batch", Kind: "kalshi.live_data.batch", IntervalS: 60, Path: "/trade-api/v2/live_data/batch"},
	}
}

// KalshiFetcher fetches one feed. Implementations may be governor-gated REST
// (KalshiFeedClient) or deterministic mocks in tests.
type KalshiFetcher interface {
	Fetch(ctx context.Context, spec FeedSpec) ([]domain.FeedObservationPayload, error)
}

// ErrNoTarget is returned when a feed has no ACTIVE live target — the registry
// treats it as a graceful skip (never a stale banner, never an error streak).
var ErrNoTarget = errors.New("feed: no active live target")

// FeedTargetResolver maps a feed spec to a concrete REST path + query params.
// The second return is false when the feed has no active target (skip).
// Implemented by live board resolvers (cmd/kalshi) and test doubles.
type FeedTargetResolver func(spec FeedSpec) (path string, params url.Values, ok bool)

// KalshiFeedClient is the governor-gated /live_data REST client (§12.10: P3).
// It resolves placeholder targets through the resolver and refuses literal
// "{...}" paths (M2-AUD-01).
type KalshiFeedClient struct {
	cl      *exchange.Client
	resolve FeedTargetResolver
}

// NewKalshiFeedClient wires the feed client to the signed exchange client.
// resolve may be nil (feeds with placeholders will be skipped).
func NewKalshiFeedClient(cl *exchange.Client, resolve FeedTargetResolver) *KalshiFeedClient {
	return &KalshiFeedClient{cl: cl, resolve: resolve}
}

// Fetch performs ONE signed GET through the governor's P3 class.
func (k *KalshiFeedClient) Fetch(ctx context.Context, spec FeedSpec) ([]domain.FeedObservationPayload, error) {
	path := spec.Path
	var params url.Values
	if k.resolve != nil {
		p, q, ok := k.resolve(spec)
		if !ok {
			return nil, ErrNoTarget
		}
		path, params = p, q
	}
	if strings.Contains(path, "{") {
		// No resolver / no target resolved: NEVER request a literal placeholder.
		return nil, ErrNoTarget
	}
	// M2-AUD-01: trailing 10-minute window on the weather index.
	if spec.Kind == "kalshi.weather" && params == nil {
		params = url.Values{}
	}
	if spec.Kind == "kalshi.weather" {
		if params.Get("last_sec") == "" {
			params.Set("last_sec", "600")
		}
	}
	body, err := k.cl.AuthedGetClass(ctx, exchange.P3, path, params)
	if err != nil {
		return nil, err
	}
	return parseFeedObs(spec, body), nil
}

// parseFeedObs decodes the exact openapi.yaml envelopes by Kind (M2-AUD-01).
func parseFeedObs(spec FeedSpec, body []byte) []domain.FeedObservationPayload {
	switch spec.Kind {
	case "kalshi.weather":
		return parseWeatherObs(spec, body)
	case "kalshi.weather.calibrations":
		return parseCalibrationsObs(spec, body)
	case "kalshi.events":
		return parseEventLiveObs(spec, body)
	case "kalshi.events.forecast":
		return parseForecastObs(spec, body)
	case "kalshi.milestone":
		return parseGameStatsObs(spec, body)
	case "kalshi.live_data.batch":
		return parseBatchObs(spec, body)
	default:
		return genericObs(spec, body)
	}
}

// parseWeatherObs: latest non-`incomplete` entry of timeseries[] (t, v, status)
// — GetWeatherIndexResponse.
func parseWeatherObs(spec FeedSpec, body []byte) []domain.FeedObservationPayload {
	var resp struct {
		City       string `json:"city"`
		Units      string `json:"units"`
		Timeseries []struct {
			T      int64    `json:"t"`
			V      *float64 `json:"v"`
			Status string   `json:"status"`
		} `json:"timeseries"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return genericObs(spec, body)
	}
	for i := len(resp.Timeseries) - 1; i >= 0; i-- {
		p := resp.Timeseries[i]
		if p.Status == "incomplete" || p.V == nil {
			continue
		}
		text := fmt.Sprintf("%s°F @ %s", f2(*p.V), time.UnixMilli(p.T).UTC().Format("15:04:05Z"))
		return []domain.FeedObservationPayload{{
			FeedID: spec.ID, Key: "temperature_f", Value: *p.V, Text: text, Source: "kalshi",
		}}
	}
	return []domain.FeedObservationPayload{{FeedID: spec.ID, Key: "temperature_f", Source: "kalshi", Text: "no complete point"}}
}

// parseCalibrationsObs: tail entry of calibrations[] — GetWeatherIndexCalibrationsResponse.
func parseCalibrationsObs(spec FeedSpec, body []byte) []domain.FeedObservationPayload {
	var resp struct {
		Calibrations []struct {
			ConfigVersion  string  `json:"config_version"`
			EffectiveAtMS  int64   `json:"effective_at_ms"`
			CityReferenceC float64 `json:"city_reference_c"`
		} `json:"calibrations"`
	}
	if err := json.Unmarshal(body, &resp); err != nil || len(resp.Calibrations) == 0 {
		return genericObs(spec, body)
	}
	c := resp.Calibrations[len(resp.Calibrations)-1]
	return []domain.FeedObservationPayload{{
		FeedID: spec.ID, Key: "city_reference_c", Value: c.CityReferenceC,
		Text: c.ConfigVersion + " @ " + time.UnixMilli(c.EffectiveAtMS).UTC().Format("2006-01-02"), Source: "kalshi",
	}}
}

// parseEventLiveObs: nested live_data.details — GetEventLiveDataResponse
// {live_data: {type, details{...}}}.
func parseEventLiveObs(spec FeedSpec, body []byte) []domain.FeedObservationPayload {
	var resp struct {
		LiveData struct {
			Type    string          `json:"type"`
			Details json.RawMessage `json:"details"`
		} `json:"live_data"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return genericObs(spec, body)
	}
	if len(resp.LiveData.Details) == 0 || string(resp.LiveData.Details) == "null" || string(resp.LiveData.Details) == "{}" {
		return []domain.FeedObservationPayload{{FeedID: spec.ID, Key: "live_data", Source: "kalshi", Text: resp.LiveData.Type + ":empty"}}
	}
	var det map[string]any
	_ = json.Unmarshal(resp.LiveData.Details, &det)
	value := 0.0
	key := "value"
	for _, k := range []string{"price", "value", "temperature", "points"} {
		if n, ok := num(det[k]); ok {
			value, key = n, k
			break
		}
	}
	text := resp.LiveData.Type
	if s, ok := det["status"].(string); ok && s != "" {
		text += ":" + s
	}
	return []domain.FeedObservationPayload{{FeedID: spec.ID, Key: key, Value: value, Text: text, Source: "kalshi"}}
}

// parseForecastObs: tail of forecast_history[].percentile_points, median (p50)
// — GetEventForecastPercentilesHistoryResponse.
func parseForecastObs(spec FeedSpec, body []byte) []domain.FeedObservationPayload {
	var resp struct {
		ForecastHistory []struct {
			EndPeriodTS      int64 `json:"end_period_ts"`
			PercentilePoints []struct {
				Percentile        int     `json:"percentile"`
				NumericalForecast float64 `json:"numerical_forecast"`
				FormattedForecast string  `json:"formatted_forecast"`
			} `json:"percentile_points"`
		} `json:"forecast_history"`
	}
	if err := json.Unmarshal(body, &resp); err != nil || len(resp.ForecastHistory) == 0 {
		return genericObs(spec, body)
	}
	last := resp.ForecastHistory[len(resp.ForecastHistory)-1]
	value := 0.0
	text := ""
	for _, p := range last.PercentilePoints {
		if p.Percentile == 5000 || (p.Percentile > 0 && value == 0) {
			value, text = p.NumericalForecast, p.FormattedForecast
		}
	}
	return []domain.FeedObservationPayload{{
		FeedID: spec.ID, Key: "p50", Value: value, Text: text,
		Source: "kalshi",
	}}
}

// parseGameStatsObs: pbp.periods[] — GetGameStatsResponse. The response is an
// EMPTY object ({}) with pbp omitted when no play-by-play exists: handle {} cleanly.
func parseGameStatsObs(spec FeedSpec, body []byte) []domain.FeedObservationPayload {
	var resp struct {
		PBP struct {
			Periods []json.RawMessage `json:"periods"`
		} `json:"pbp"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return genericObs(spec, body)
	}
	if len(resp.PBP.Periods) == 0 {
		return []domain.FeedObservationPayload{{FeedID: spec.ID, Key: "pbp", Source: "kalshi", Text: "unavailable"}}
	}
	return []domain.FeedObservationPayload{{
		FeedID: spec.ID, Key: "pbp_periods", Value: float64(len(resp.PBP.Periods)), Source: "kalshi", Text: "pbp",
	}}
}

// parseBatchObs: live_datas[] — GetLiveDatasResponse; one observation per
// milestone entry with a non-empty details payload.
func parseBatchObs(spec FeedSpec, body []byte) []domain.FeedObservationPayload {
	var resp struct {
		LiveDatas []struct {
			Type        string          `json:"type"`
			Details     json.RawMessage `json:"details"`
			MilestoneID string          `json:"milestone_id"`
		} `json:"live_datas"`
	}
	if err := json.Unmarshal(body, &resp); err != nil || len(resp.LiveDatas) == 0 {
		return genericObs(spec, body)
	}
	var out []domain.FeedObservationPayload
	for _, ld := range resp.LiveDatas {
		if len(ld.Details) == 0 || string(ld.Details) == "{}" {
			continue
		}
		var det map[string]any
		_ = json.Unmarshal(ld.Details, &det)
		value := 0.0
		for _, k := range []string{"score", "price", "value"} {
			if n, ok := num(det[k]); ok {
				value = n
				break
			}
		}
		out = append(out, domain.FeedObservationPayload{
			FeedID: spec.ID, Key: "milestone:" + ld.MilestoneID, Value: value, Text: ld.Type, Source: "kalshi",
		})
	}
	return out
}

// genericObs is the lenient fallback for unknown kinds (probe-mode).
func genericObs(spec FeedSpec, body []byte) []domain.FeedObservationPayload {
	var m map[string]any
	if err := json.Unmarshal(body, &m); err != nil {
		return []domain.FeedObservationPayload{{FeedID: spec.ID, Source: "kalshi", Text: clip(string(body), 160)}}
	}
	numKeys := []string{"value", "temperature_f", "temperature", "price", "points", "total"}
	textKeys := []string{"city", "condition", "status", "text", "event_ticker"}
	val, key, text := 0.0, "value", ""
	for _, k := range numKeys {
		if n, ok := num(m[k]); ok {
			val, key = n, k
			break
		}
	}
	for _, k := range textKeys {
		if s, ok := m[k].(string); ok && s != "" {
			text = s
			break
		}
	}
	return []domain.FeedObservationPayload{{FeedID: spec.ID, Key: key, Value: val, Text: text, Source: "kalshi"}}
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

func f2(v float64) string { return fmt.Sprintf("%.2f", v) }

func clip(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

// FeedRegistry owns feed freshness and observations (I9). Refresh is
// goroutine-safe; Start runs the per-interval fetch loop at the (lever-scaled)
// cadence. A feed with no active target (ErrNoTarget) is SKIPPED: never stale,
// never banner, never an error streak — but it is RE-CHECKED every interval so
// a feed transitions to active the moment a target appears (M2-AUD-07).
type FeedRegistry struct {
	bus     *audit.Bus
	fetcher KalshiFetcher

	mu          sync.Mutex
	specs       map[string]FeedSpec
	lastFetch   map[string]time.Time
	lastAttempt map[string]time.Time // skip re-check pacing (M2-AUD-07)
	lastObs     map[string][]domain.FeedObservationPayload
	lastErr     map[string]string
	inFlight    map[string]bool
	staleShown  map[string]bool
	skipped     map[string]bool

	cadence atomic.Int64 // P3 loop cadence nanos (0 = paused); default 1s
}

func NewFeedRegistry(bus *audit.Bus, fetcher KalshiFetcher, specs []FeedSpec) *FeedRegistry {
	r := &FeedRegistry{
		bus:         bus,
		fetcher:     fetcher,
		specs:       map[string]FeedSpec{},
		lastFetch:   map[string]time.Time{},
		lastAttempt: map[string]time.Time{},
		lastObs:     map[string][]domain.FeedObservationPayload{},
		lastErr:     map[string]string{},
		inFlight:    map[string]bool{},
		staleShown:  map[string]bool{},
		skipped:     map[string]bool{},
	}
	r.cadence.Store(int64(time.Second))
	for _, s := range specs {
		r.specs[s.ID] = s
	}
	return r
}

// SetCadence adjusts the P3 feed loop cadence (§12.10 levers). 0 = paused
// (feeds stop refreshing but the registry keeps serving last-known).
func (r *FeedRegistry) SetCadence(d time.Duration) { r.cadence.Store(int64(d)) }

// Cadence returns the current feed loop cadence (telemetry/tests).
func (r *FeedRegistry) Cadence() time.Duration { return time.Duration(r.cadence.Load()) }

// SetFetcher swaps the fetch backend atomically (live resolver wiring).
func (r *FeedRegistry) SetFetcher(f KalshiFetcher) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.fetcher = f
}

// SetSpecs replaces the registered specs atomically (config.feeds merges).
func (r *FeedRegistry) SetSpecs(specs []FeedSpec) {
	r.mu.Lock()
	defer r.mu.Unlock()
	keep := map[string]bool{}
	for _, s := range specs {
		r.specs[s.ID] = s
		keep[s.ID] = true
	}
	for id := range r.specs {
		if !keep[id] {
			delete(r.specs, id)
		}
	}
}

// MergedSpecs returns the built-in specs overridden by config.feeds (kind +
// interval_s + web knobs), PLUS any feed id that config defines and the
// defaults don't (web.* feeds are config-defined), in deterministic sorted
// id order (M3H2-AUD-03).
func (r *FeedRegistry) MergedSpecs(cfgFeeds map[string]config.FeedCfg) []FeedSpec {
	r.mu.Lock()
	defer r.mu.Unlock()
	merged := make(map[string]FeedSpec, len(r.specs)+len(cfgFeeds))
	for id, s := range r.specs {
		if c, ok := cfgFeeds[id]; ok {
			if c.Kind != "" {
				s.Kind = c.Kind
			}
			if c.IntervalS > 0 {
				s.IntervalS = c.IntervalS
			}
			if c.QueryTemplate != "" {
				s.QueryTemplate = c.QueryTemplate
			}
			if c.MaxResults > 0 {
				s.MaxResults = c.MaxResults
			}
			if len(c.OfficialDomains) > 0 {
				s.OfficialDomains = c.OfficialDomains
			}
			if c.CacheTTLS > 0 {
				s.CacheTTLS = c.CacheTTLS
			}
		}
		merged[id] = s
	}
	// Config-defined feeds with no built-in default (web.* search feeds).
	for id, c := range cfgFeeds {
		if _, ok := merged[id]; ok {
			continue
		}
		merged[id] = FeedSpec{
			ID: id, Kind: c.Kind, IntervalS: c.IntervalS,
			QueryTemplate: c.QueryTemplate, MaxResults: c.MaxResults,
			OfficialDomains: c.OfficialDomains, CacheTTLS: c.CacheTTLS,
		}
	}
	ids := make([]string, 0, len(merged))
	for id := range merged {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	out := make([]FeedSpec, 0, len(ids))
	for _, id := range ids {
		out = append(out, merged[id])
	}
	return out
}

// ApplyConfig merges config.feeds overrides into the live registry (called by
// NewPlane so config.json feeds.* apply — M2-AUD-04).
func (r *FeedRegistry) ApplyConfig(cfgFeeds map[string]config.FeedCfg) {
	r.SetSpecs(r.MergedSpecs(cfgFeeds))
}

// Refresh fetches one feed (no-op while an identical refresh is in flight).
// On success the observation + timestamp are recorded (I9 freshness), the
// stale banner (if any) is cleared, and EvFeedObs is published per observation
// (I7 + the FEEDS pane — M2-AUD-04). ErrNoTarget marks the feed SKIPPED.
func (r *FeedRegistry) Refresh(ctx context.Context, id string) error {
	r.mu.Lock()
	if r.inFlight[id] {
		r.mu.Unlock()
		return nil
	}
	r.inFlight[id] = true
	spec, ok := r.specs[id]
	fetcher := r.fetcher
	r.mu.Unlock()
	if !ok || fetcher == nil {
		r.mu.Lock()
		delete(r.inFlight, id)
		r.mu.Unlock()
		return fmt.Errorf("feed %s: not registered", id)
	}
	obs, err := fetcher.Fetch(ctx, spec)
	r.mu.Lock()
	delete(r.inFlight, id)
	if errors.Is(err, ErrNoTarget) {
		// Graceful skip: no banner, no error streak — but the feed is
		// RE-CHECKED every interval so it un-skips once a target appears
		// (M2-AUD-07).
		r.skipped[id] = true
		r.lastAttempt[id] = time.Now().UTC()
		r.mu.Unlock()
		return nil
	}
	delete(r.skipped, id)
	if err != nil {
		r.lastErr[id] = err.Error()
		r.mu.Unlock()
		return err
	}
	r.lastObs[id] = obs
	r.lastFetch[id] = time.Now().UTC()
	delete(r.lastErr, id)
	delete(r.staleShown, id) // fresh again — allow a future stale banner
	obsCopy := append([]domain.FeedObservationPayload(nil), obs...)
	feedID := id
	r.mu.Unlock()
	if r.bus != nil {
		for _, o := range obsCopy {
			_ = r.bus.Publish(domain.Event{V: 1, Type: domain.EvFeedObs, Agent: "feeds", Ticker: feedID, Payload: o})
		}
	}
	return nil
}

// Start fetches all feeds immediately ("immediate-first", like the sweeper),
// then refreshes at the (lever-scaled) cadence; 0 = paused (rechecked).
func (r *FeedRegistry) Start(ctx context.Context) {
	for _, id := range r.ids() {
		go func(f string) { _ = r.Refresh(ctx, f) }(id)
	}
	for {
		d := time.Duration(r.cadence.Load())
		if d <= 0 {
			select {
			case <-ctx.Done():
				return
			case <-time.After(500 * time.Millisecond):
				continue // paused; recheck cadence (mirrors the sweeper)
			}
		}
		tk := time.NewTicker(d)
		select {
		case <-ctx.Done():
			tk.Stop()
			return
		case now := <-tk.C:
			tk.Stop()
			for _, id := range r.due(now.UTC()) {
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
		if r.skipped[id] {
			// Skipped (no active target): re-check the in-memory resolver every
			// interval so the feed un-skips the moment a target appears
			// (M2-AUD-07).
			last, ok := r.lastAttempt[id]
			if !ok || now.Sub(last) < iv {
				continue
			}
			out = append(out, id)
			continue
		}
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

// Stale reports I9 staleness: no update in > 2x the configured interval. A
// SKIPPED feed (no active target) is never stale — it is inactive, not stalled.
func (r *FeedRegistry) Stale(id string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.skipped[id] {
		return false
	}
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
	stale := !r.skipped[id] && r.staleLocked(id, now)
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
	Skipped      bool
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
			Stale:        r.skipped[id] == false && r.staleLocked(id, now),
			LastFetch:    r.lastFetch[id],
			LastErr:      r.lastErr[id],
			Skipped:      r.skipped[id],
		})
	}
	return out
}
