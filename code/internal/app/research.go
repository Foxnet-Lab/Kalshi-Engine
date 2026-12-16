package app

// M2-SPEC §5: internal/research wired into the runtime behind clean interfaces
// (deterministic mock providers in tests; --no-net safe). StartResearch runs
// the feed loop and research passes in goroutines and feeds the AGENTS tab
// from the bus — never blocking the sweep.

import (
	"context"
	"time"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/domain"
	"kalshi-v2/internal/research"
	"kalshi-v2/internal/tui"
)

// ResearchWiring carries the research plane into the runtime.
type ResearchWiring struct {
	Plane   *research.Plane
	Markets func() []domain.Market // live metadata (close_time/status — I4)
	Books   func(string) (domain.Book, bool)
	Corr    func(string) string // correlation id per pass
	Cadence time.Duration       // research poll cadence (0 = 30s)
}

// ResearchRuntime is the wired research handle (telemetry + tests).
type ResearchRuntime struct {
	Agents *tui.AgentsView
	Plane  *research.Plane
}

// StartResearch wires the research plane: bus -> AGENTS tab consumption plus
// the plane's feed loop and research passes. Returns immediately; goroutines
// run until ctx is done.
func StartResearch(ctx context.Context, bus *audit.Bus, w ResearchWiring) *ResearchRuntime {
	if w.Cadence <= 0 {
		w.Cadence = 30 * time.Second
	}
	ag := tui.NewAgentsView()
	sub := bus.Subscribe(audit.Lossy, 256)
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case ev := <-sub:
				ag.OnEvent(ev) // non-blocking reducer
			}
		}
	}()
	go w.Plane.Run(ctx, w.Markets, w.Books, w.Corr, w.Cadence)
	return &ResearchRuntime{Agents: ag, Plane: w.Plane}
}
