package research

// Plane assembles the complete Research runtime: config-merged §16 registry,
// the I9 feed registry (canonical /live_data specs via config.feeds merges),
// the §18.7 model router, the I4 underwriter, and the pipeline. Run() drives
// passes over a market source at a cadence; passes execute CONCURRENTLY
// (bounded) so the sweep never blocks. §12.10 P3 levers (SetCadence /
// SetPublishOnly) scale or pause the plane atomically from the governor.

import (
	"context"
	"sync/atomic"
	"time"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/config"
	"kalshi-v2/internal/domain"
	"kalshi-v2/internal/exchange"
	"kalshi-v2/internal/memory"
)

// Plane is the wired research runtime handle (telemetry + tests).
type Plane struct {
	Bus      *audit.Bus
	Registry *Registry
	Feeds    *FeedRegistry
	Router   *ModelRouter
	UW       *Underwriter
	P        *Pipeline

	workers     chan struct{}
	cadence     atomic.Int64 // research cadence nanos (0 = parked/P3 paused)
	publishOnly atomic.Bool  // P3 publish-only: research passes skipped (§18.7)
	changeGate  *ChangeGate  // §10.5 change-gating (mid-move threshold)
}

// PlaneOptions wires the plane. Fetcher nil + no HTTPClient => feeds are
// offline (registry still tracks staleness); no Models => publish-only.
type PlaneOptions struct {
	Bus          *audit.Bus
	Conf         config.Resolved
	Fetcher      KalshiFetcher // nil = offline / deterministic
	HTTPClient   *exchange.Client
	FeedSpecs    []FeedSpec
	Models       []Provider
	BudgetFile   string
	Advisor      Advisor
	MinDepth     float64
	MinEdge      float64
	CalConfFloor float64
	StaticCap    float64
	Mem          MemoryProvider // nil-safe memory plane (M2BC-SPEC §3)
	Workers      int
	Web          map[string]WebProvider // §10.4 web.linkup/exa/tinyfish adapters (nil = disabled)
	WebStore     *memory.Store          // web-search TTL cache
	WebTTL       time.Duration          // cache_ttl_s (default 300s)
	MinMoveCents float64                // §10.5 change-gate skip threshold (default 2)
	BatchMax     int                    // §10.5 LLM micro-batch max (default 8)
	BatchWaitMS  int                    // §10.5 flush window ms (default 1000)
	// V2.9 §10.6: transport batching + per-provider fan-out knobs (defaults in
	// NewPipeline/NewModelRouter; 1 disables transport batching).
	BatchRequestSize    int            // §10.6.1 batch size (default 8, 1–16)
	LLMFanout           int            // §10.6.2 outer fan-out bound (default 4, max 8)
	ProviderMaxInflight map[string]int // provider.name -> max_inflight (default 1)
	// V2.9 §15.10.4 shared-slot arbitration with the embed worker.
	Arbiter        *SlotArbiter // nil = router-private per-provider semaphores only
	SharedProvider string       // provider name sharing the arbiter slot (e.g. freeinference)
	// WIRE-MERGE: engage the I4 LLM underwriter advisor (a router-backed second
	// opinion that can tighten/veto but never exceed deterministic caps) when
	// models are registered and no explicit Advisor was supplied. Defaults
	// false — zero behavior change for existing callers/tests.
	EnableLLMAdvisor bool
}

// NewPlane assembles the research runtime.
func NewPlane(o PlaneOptions) *Plane {
	bus := o.Bus
	reg := DefaultRegistry().Merge(o.Conf.Domains)

	specs := o.FeedSpecs
	if specs == nil {
		specs = DefaultFeedSpecs()
	}
	fetcher := o.Fetcher
	if fetcher == nil && o.HTTPClient != nil {
		fetcher = NewKalshiFeedClient(o.HTTPClient, nil)
	}
	if len(o.Web) > 0 {
		kc, _ := fetcher.(KalshiFetcher)
		fetcher = NewRoutingFetcher(kc, o.Web, o.WebStore, o.WebTTL)
	}
	feeds := NewFeedRegistry(bus, fetcher, specs)
	feeds.ApplyConfig(o.Conf.Feeds) // config.json feeds.* overrides apply (M2-AUD-04)

	router := NewModelRouter(RouterConfig{
		Primary:        o.Conf.Models.Primary,
		Ladder:         o.Conf.Models.Ladder,
		MaxInflight:    o.ProviderMaxInflight,
		Cooldown:       time.Duration(o.Conf.Models.CooldownS) * time.Second,
		Arbiter:        o.Arbiter,
		SharedProvider: o.SharedProvider,
	}, bus)
	for _, m := range o.Models {
		router.Register(m)
	}

	// WIRE-MERGE §1: opt-in LLM underwriter advisor (I4 second opinion). Only
	// engages when models are registered and no explicit Advisor was supplied;
	// the router is never nil here (NewModelRouter always returns one).
	advisor := o.Advisor
	if advisor == nil && o.EnableLLMAdvisor && len(o.Models) > 0 {
		advisor = NewLLMAdvisor(router, nil)
	}

	uw := NewUnderwriter(UnderwriterOptions{
		Bus: bus, HourlyBudget: o.Conf.UWHourlyBudget, Timeout: o.Conf.UWTimeout,
		BudgetFile: o.BudgetFile, Advisor: advisor, MinDepth: o.MinDepth, MinEdge: o.MinEdge,
		CalConfFloor: o.CalConfFloor, StaticCap: o.StaticCap,
	})

	workers := o.Workers
	if workers <= 0 {
		workers = 4
	}
	pipe := NewPipeline(PipeOptions{
		Bus: bus, Router: router, Feeds: feeds, UW: uw, Mem: o.Mem,
		BatchRequestSize: o.BatchRequestSize, Fanout: o.LLMFanout,
	})
	pipe.WithRegistry(reg)
	pl := &Plane{
		Bus: bus, Registry: reg, Feeds: feeds, Router: router, UW: uw, P: pipe,
		workers:    make(chan struct{}, workers),
		changeGate: NewChangeGate(),
	}
	pl.cadence.Store(int64(30 * time.Second))
	return pl
}

// SetCadence adjusts the research pass cadence (§12.10 P3 levers; 0 = parked).
func (pl *Plane) SetCadence(d time.Duration) { pl.cadence.Store(int64(d)) }

// Cadence returns the current research cadence (telemetry/tests).
func (pl *Plane) Cadence() time.Duration { return time.Duration(pl.cadence.Load()) }

// SetPublishOnly switches the plane to publish-only (research passes skipped —
// §18.7/§12.10 CHOKE). Feeds keep serving per their own cadence.
func (pl *Plane) SetPublishOnly(b bool) { pl.publishOnly.Store(b) }

// PublishOnly reports the publish-only state (telemetry).
func (pl *Plane) PublishOnly() bool { return pl.publishOnly.Load() }

// Run drives research passes at cadence (immediate first pass), never blocking
// the caller: each market pass runs in a bounded worker goroutine. markets()
// supplies metadata (close_time/status — the underwriter uses REAL values),
// books() the current book, corr() a fresh correlation id PER PASS (M2-AUD-03).
func (pl *Plane) Run(ctx context.Context, markets func() []domain.Market, books func(string) (domain.Book, bool), corr func(string) string) {
	go pl.Feeds.Start(ctx)
	pl.pass(ctx, markets, books, corr) // immediate first pass
	for {
		d := time.Duration(pl.cadence.Load())
		if d <= 0 {
			select {
			case <-ctx.Done():
				return
			case <-time.After(500 * time.Millisecond):
				continue // parked (P3 paused); recheck cadence
			}
		}
		tk := time.NewTicker(d)
		select {
		case <-ctx.Done():
			tk.Stop()
			return
		case <-tk.C:
			tk.Stop()
			pl.pass(ctx, markets, books, corr)
		}
	}
}

func (pl *Plane) pass(ctx context.Context, markets func() []domain.Market, books func(string) (domain.Book, bool), corr func(string) string) {
	if markets == nil || books == nil || pl.publishOnly.Load() {
		return // §18.7 publish-only: no research passes (feeds unaffected)
	}
	for _, m := range markets() {
		book, ok := books(m.Ticker)
		if !ok {
			continue
		}
		select {
		case pl.workers <- struct{}{}:
			go func(mkt domain.Market, b domain.Book) {
				defer func() { <-pl.workers }()
				_, _, _ = pl.P.Research(ctx, mkt, b, corr(mkt.Ticker))
			}(m, book)
		default: // workers saturated — drop this pass (never block the sweep)
		}
	}
}
