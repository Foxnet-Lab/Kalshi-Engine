// Package app wires the M1 orchestration: book hub + persistent WS client +
// sweeper + governor levers (M1-BUNDLE-SPEC §2.2). cmd/kalshi/main.go stays the
// thin flag/CLI entrypoint; this owns the runtime assembly.
package app

import (
	"context"
	"time"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/exchange"
	"kalshi-v2/internal/read"
	"kalshi-v2/internal/research"
	"kalshi-v2/internal/sweep"
	"kalshi-v2/internal/tui"
)

// M1Options carries the M1 runtime configuration (flags land in main.go).
type M1Options struct {
	MarketWS         string
	HotMax           int
	SweepEvery       time.Duration
	SweepMinDepth    float64
	StaleAfter       time.Duration
	RecordEvery      time.Duration
	RecordMoveCents  float64
	UpdateIntervalMS int             // orderbook_delta update_interval_ms: 0|100|1000 (M1-AUD-06)
	Research         *research.Plane // M2 research plane (P3 levers; nil = disabled)
}

// M1Runtime owns the live M1 handles (telemetry + tests).
type M1Runtime struct {
	Hub      *read.BookHub
	WS       *exchange.WSClient
	Sweep    *sweep.Sweeper
	Fallback *exchange.RestFallback
	Gov      *exchange.Governor
	Console  *tui.Collector // bus-driven console status (M1-BUNDLE-SPEC §3.1)
	View     *tui.Console   // M2BC multitab console (CONSOLE/MEMORY/AGENTS/STATUS)
}

// StartM1 assembles hub/ws/sweep/levers and runs them until ctx is done.
func StartM1(ctx context.Context, bus *audit.Bus, cl *exchange.Client, gov *exchange.Governor, o M1Options) (*M1Runtime, error) {
	if o.HotMax <= 0 {
		o.HotMax = 500
	}
	if o.SweepEvery <= 0 {
		o.SweepEvery = 60 * time.Second
	}
	if o.StaleAfter <= 0 {
		o.StaleAfter = 5 * time.Second
	}
	if o.RecordEvery <= 0 {
		o.RecordEvery = time.Second
	}

	var (
		requestSnap func(markets []string)
		changeSet   func(add, remove []string)
	)
	hub := read.NewBookHub(bus, 4096, o.RecordEvery, o.StaleAfter, o.RecordMoveCents, o.HotMax,
		func(_ context.Context, markets []string) error {
			if requestSnap != nil {
				requestSnap(markets)
			}
			return nil
		},
		func(add, remove []string) {
			if changeSet != nil {
				changeSet(add, remove)
			}
		})

	ws := exchange.NewWSClient(cl, bus, hub, exchange.WSClientConfig{URL: o.MarketWS, UpdateIntervalMS: o.UpdateIntervalMS})
	requestSnap = ws.RequestSnapshots
	changeSet = ws.UpdateSubscription

	rt := &M1Runtime{Hub: hub, WS: ws, Gov: gov}
	rt.Fallback = exchange.NewRestFallback(cl, hub, 5*time.Second, o.StaleAfter)
	rt.Sweep = sweep.New(cl, sweep.Options{
		PageSize: 200,
		MinDepth: o.SweepMinDepth,
		MaxPages: 2000,
	}, func(list []string) { hub.AddMarkets(list) })
	rt.Sweep.SetCadence(o.SweepEvery)
	rt.Fallback.SetCadence(5 * time.Second)

	// §12.10 levers: sweep + REST-fallback cadence scale down under choke; the
	// hot set shrinks (WS resubscription is free in tokens, so it's lever #4).
	// P3 cadences (research plane + feeds) live on the research plane (#5-6).
	gov.SetLevers(&m1Levers{rt: rt, baseHotMax: o.HotMax, baseSweepEvery: o.SweepEvery, baseFallbackEvery: 5 * time.Second, research: o.Research})

	// Governor evaluation loop (window = 30s; per-G3 the configurable window lands via flags).
	go func() {
		t := time.NewTicker(30 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				gov.Evaluate(time.Now().UTC())
			}
		}
	}()

	hub.Start(ctx)
	go ws.Run(ctx)
	go rt.Sweep.Run(ctx)
	go rt.Fallback.Run(ctx)

	// Console: bus events -> collector + multitab view (lossy, non-blocking).
	rt.Console = tui.NewCollector(rtID(bus))
	rt.View = tui.NewConsole(rtID(bus))
	sub := bus.Subscribe(audit.Lossy, 256)
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case ev := <-sub:
				rt.Console.OnEvent(ev)
				rt.View.OnEvent(ev)
			}
		}
	}()
	return rt, nil
}

// rtID derives a short runtime id for the console (bus run_id).
func rtID(bus *audit.Bus) string {
	return "m1"
}

// m1Levers applies the §12.10 degradation ladder to the M1 cadences, always
// recomputing ABSOLUTE values from the configured baselines (idempotent,
// monotonic both directions — Choke -> Constrained restores baseHotMax/2, not
// another /2 on top — M1-AUD-04). P3 cadences (research plane + feeds) scale
// or pause with the ladder (M2-AUD-04).
type m1Levers struct {
	rt                *M1Runtime
	baseHotMax        int
	baseSweepEvery    time.Duration
	baseFallbackEvery time.Duration
	research          *research.Plane // nil = research disabled (no P3 levers)
}

// p3 defaults: research pass cadence 30s, feed loop cadence 1s.
const (
	p3ResearchBase = 30 * time.Second
	p3FeedBase     = time.Second
)

func (l *m1Levers) applyP3(level exchange.ChokeLevel) {
	if l.research == nil {
		return
	}
	researchCad, feedCad := p3ResearchBase, p3FeedBase
	publishOnly := false
	switch level {
	case exchange.Economy: // P3 cadences x0.5 (slower = *2 period)
		researchCad, feedCad = 2*p3ResearchBase, 2*p3FeedBase
	case exchange.Constrained: // P3 paused
		researchCad, feedCad = 0, 0
	case exchange.Choke, exchange.Starved: // research publish-only + P3 paused
		researchCad, feedCad = 0, 0
		publishOnly = true
	}
	l.research.SetCadence(researchCad)
	l.research.SetPublishOnly(publishOnly)
	l.research.Feeds.SetCadence(feedCad)
}

func (l *m1Levers) Apply(level exchange.ChokeLevel) {
	hot := l.baseHotMax
	if hot <= 0 {
		hot = 500
	}
	sweep := l.baseSweepEvery
	if sweep <= 0 {
		sweep = 60 * time.Second
	}
	fb := l.baseFallbackEvery
	if fb <= 0 {
		fb = 5 * time.Second
	}

	switch level {
	case exchange.Economy:
		sweep *= 2 // P3 cadences x0.5 (slower = *2 period)
	case exchange.Constrained:
		sweep *= 4
		fb *= 2
		hot /= 2
	case exchange.Choke:
		sweep = 0 // pause the sweeper (§12.10) — resumable on recovery
		fb *= 4
		hot /= 4
	case exchange.Starved:
		sweep = 0
		fb = 0 // parked: only survival traffic (I11)
		hot /= 4
	default: // NOMINAL
		// baselines as-is; restores any previous shrink
	}
	l.applyP3(level)
	if l.rt == nil {
		return
	}
	if l.rt.Sweep != nil {
		l.rt.Sweep.SetCadence(sweep)
	}
	if l.rt.Fallback != nil {
		l.rt.Fallback.SetCadence(fb)
	}
	if l.rt.Hub != nil && hot > 0 {
		l.rt.Hub.SetHotMax(hot)
	}
}

// shrinkHot reduces the hot-set cap (WS resubscription is free in tokens).
func (l *m1Levers) shrinkHot(div int) {
	if l.rt == nil || l.rt.Hub == nil || div <= 0 {
		return
	}
	cur := l.rt.Hub.HotMaxCap()
	if cur <= 0 {
		cur = 500
	}
	n := cur / div
	if n < 10 {
		n = 10
	}
	l.rt.Hub.SetHotMax(n)
}

// restoreHot returns the cap to the configured maximum.
func (l *m1Levers) restoreHot() {
	if l.rt != nil && l.rt.Hub != nil {
		l.rt.Hub.SetHotMax(500)
	}
}
