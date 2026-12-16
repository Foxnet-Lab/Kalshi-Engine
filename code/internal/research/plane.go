package research

// Plane assembles the complete Research runtime: config-merged §16 registry,
// the I9 feed registry (canonical /live_data specs), the §18.7 model router,
// the I4 underwriter, and the pipeline. Run() drives passes over a market
// source at a cadence; passes execute CONCURRENTLY (bounded) so the sweep
// never blocks (research is P3, publish-only under choke — §12.10).

import (
	"context"
	"time"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/config"
	"kalshi-v2/internal/domain"
	"kalshi-v2/internal/exchange"
)

// Plane is the wired research runtime handle (telemetry + tests).
type Plane struct {
	Bus      *audit.Bus
	Registry *Registry
	Feeds    *FeedRegistry
	Router   *ModelRouter
	UW       *Underwriter
	P        *Pipeline

	workers chan struct{}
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
	Workers      int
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
	feeds := NewFeedRegistry(bus, fetcher, specs)

	router := NewModelRouter(RouterConfig{
		Primary:  o.Conf.Models.Primary,
		Ladder:   o.Conf.Models.Ladder,
		Cooldown: time.Duration(o.Conf.Models.CooldownS) * time.Second,
	}, bus)
	for _, m := range o.Models {
		router.Register(m)
	}

	uw := NewUnderwriter(UnderwriterOptions{
		Bus: bus, HourlyBudget: o.Conf.UWHourlyBudget, Timeout: o.Conf.UWTimeout,
		BudgetFile: o.BudgetFile, Advisor: o.Advisor, MinDepth: o.MinDepth, MinEdge: o.MinEdge,
		CalConfFloor: o.CalConfFloor, StaticCap: o.StaticCap,
	})

	workers := o.Workers
	if workers <= 0 {
		workers = 4
	}
	pipe := NewPipeline(PipeOptions{Bus: bus, Router: router, Feeds: feeds, UW: uw})
	pipe.WithRegistry(reg)
	return &Plane{
		Bus: bus, Registry: reg, Feeds: feeds, Router: router, UW: uw, P: pipe,
		workers: make(chan struct{}, workers),
	}
}

// Run drives research passes at cadence (immediate first pass), never blocking
// the caller: each market pass runs in a bounded worker goroutine. markets()
// supplies metadata (close_time/status — the underwriter uses REAL values),
// books() the current book, corr() a correlation id per pass.
func (pl *Plane) Run(ctx context.Context, markets func() []domain.Market, books func(string) (domain.Book, bool), corr func(string) string, cadence time.Duration) {
	go pl.Feeds.Start(ctx)
	if cadence <= 0 {
		cadence = 30 * time.Second
	}
	pl.pass(markets, books, corr) // immediate first pass
	tk := time.NewTicker(cadence)
	defer tk.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tk.C:
			pl.pass(markets, books, corr)
		}
	}
}

func (pl *Plane) pass(markets func() []domain.Market, books func(string) (domain.Book, bool), corr func(string) string) {
	if markets == nil || books == nil {
		return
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
				_, _ = pl.P.Research(context.Background(), mkt, b, corr(mkt.Ticker))
			}(m, book)
		default: // workers saturated — drop this pass (never block the sweep)
		}
	}
}
