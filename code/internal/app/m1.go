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
	"kalshi-v2/internal/sweep"
	"kalshi-v2/internal/tui"
)

// M1Options carries the M1 runtime configuration (flags land in main.go).
type M1Options struct {
	MarketWS        string
	HotMax          int
	SweepEvery      time.Duration
	SweepMinDepth   float64
	StaleAfter      time.Duration
	RecordEvery     time.Duration
	RecordMoveCents float64
}

// M1Runtime owns the live M1 handles (telemetry + tests).
type M1Runtime struct {
	Hub             *read.BookHub
	WS              *exchange.WSClient
	Sweep           *sweep.Sweeper
	Fallback        *exchange.RestFallback
	Gov             *exchange.Governor
	Console         *tui.Collector // bus-driven console status (M1-BUNDLE-SPEC §3.1)
	sweepCadence    *time.Duration
	fallbackCadence *time.Duration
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

	ws := exchange.NewWSClient(cl, bus, hub, exchange.WSClientConfig{URL: o.MarketWS})
	requestSnap = ws.RequestSnapshots
	changeSet = ws.UpdateSubscription

	cadence := o.SweepEvery
	fallbackCadence := 5 * time.Second
	rt := &M1Runtime{Hub: hub, WS: ws, Gov: gov, sweepCadence: &cadence, fallbackCadence: &fallbackCadence}
	rt.Fallback = exchange.NewRestFallback(cl, hub, fallbackCadence, o.StaleAfter)
	rt.Sweep = sweep.New(cl, sweep.Options{
		PageSize: 200,
		MinDepth: o.SweepMinDepth,
		MaxPages: 2000,
	}, func(list []string) { hub.AddMarkets(list) })

	// §12.10 levers: sweep + REST-fallback cadence scale down under choke; the
	// hot set shrinks (WS resubscription is free in tokens, so it's lever #4).
	gov.SetLevers(&m1Levers{rt: rt})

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
	go rt.Sweep.Run(ctx, rt.sweepCadence)
	go rt.Fallback.Run(ctx)

	// Console: bus events -> collector (lossy, non-blocking producers).
	rt.Console = tui.NewCollector(rtID(bus))
	sub := bus.Subscribe(audit.Lossy, 256)
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case ev := <-sub:
				rt.Console.OnEvent(ev)
			}
		}
	}()
	return rt, nil
}

// rtID derives a short runtime id for the console (bus run_id).
func rtID(bus *audit.Bus) string {
	return "m1"
}

// m1Levers applies the §12.10 degradation ladder to the M1 cadences.
type m1Levers struct{ rt *M1Runtime }

func (l *m1Levers) Apply(level exchange.ChokeLevel) {
	switch level {
	case exchange.Economy:
		l.scaleSweep(2)
		l.scaleFallback(1)
	case exchange.Constrained:
		l.scaleSweep(4)
		l.scaleFallback(2)
		l.shrinkHot(2)
	case exchange.Choke:
		l.scaleSweep(8)
		l.scaleFallback(4)
		l.shrinkHot(4)
	case exchange.Starved:
		l.scaleSweep(0)
		l.scaleFallback(0) // parked: only survival traffic (I11)
	default:
		l.scaleSweep(1)
		l.scaleFallback(1)
		l.restoreHot()
	}
}

// scaleSweep: 60s base * mult; 0 = parked.
func (l *m1Levers) scaleSweep(mult int) {
	if l.rt == nil || l.rt.sweepCadence == nil {
		return
	}
	if mult <= 0 {
		*l.rt.sweepCadence = 0
		return
	}
	*l.rt.sweepCadence = 60 * time.Second * time.Duration(mult)
}

// scaleFallback: 5s base * mult; 0 = parked (books go stale → gate 4 SKIPs).
func (l *m1Levers) scaleFallback(mult int) {
	if l.rt == nil || l.rt.fallbackCadence == nil {
		return
	}
	if mult <= 0 {
		*l.rt.fallbackCadence = 0
		return
	}
	*l.rt.fallbackCadence = 5 * time.Second * time.Duration(mult)
}

// shrinkHot reduces the hot-set cap (WS resubscription is free in tokens).
func (l *m1Levers) shrinkHot(div int) {
	if l.rt == nil || l.rt.Hub == nil || div <= 0 {
		return
	}
	cur := l.rt.Hub.Stats().Hot
	if cur == 0 {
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
