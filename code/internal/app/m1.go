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
	Hub     *read.BookHub
	WS      *exchange.WSClient
	Sweep   *sweep.Sweeper
	Gov     *exchange.Governor
	cadence *time.Duration // shared with levers (sweep cadence scaling, §12.10)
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
	rt := &M1Runtime{Hub: hub, WS: ws, Gov: gov, cadence: &cadence}
	rt.Sweep = sweep.New(cl, sweep.Options{
		PageSize: 200,
		MinDepth: o.SweepMinDepth,
		MaxPages: 2000,
	}, func(list []string) { hub.AddMarkets(list) })

	// §12.10 levers: sweep cadence scales down under choke; hot set shrinks.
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
	go rt.Sweep.Run(ctx, rt.cadence)
	return rt, nil
}

// m1Levers applies the §12.10 degradation ladder to the M1 cadences.
type m1Levers struct{ rt *M1Runtime }

func (l *m1Levers) Apply(level exchange.ChokeLevel) {
	switch level {
	case exchange.Economy:
		// P3 cadences x0.5.
		l.setSweep(2)
	case exchange.Constrained:
		l.setSweep(4)
	case exchange.Choke:
		l.setSweep(8)
	case exchange.Starved:
		l.setSweep(0) // parked; only P0/P1 traffic (I11 banner raised by governor)
	default:
		l.setSweep(1)
	}
}

func (l *m1Levers) setSweep(mult int) {
	if l.rt == nil || l.rt.cadence == nil {
		return
	}
	base := 60 * time.Second
	if mult <= 0 {
		*l.rt.cadence = 0 // effectively paused (ticker resets to 0 hammer — see Run)
		return
	}
	*l.rt.cadence = base * time.Duration(mult)
}
