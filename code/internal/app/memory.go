package app

// M2BC-SPEC §3 wiring: memory plane (embedder durable consumer + MEMORY tab
// snapshots) and the operator copilot (socket serve). Non-blocking — each runs
// in its own goroutine until ctx is done.

import (
	"context"
	"time"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/copilot"
	"kalshi-v2/internal/domain"
	"kalshi-v2/internal/embed"
	"kalshi-v2/internal/memory"
	"kalshi-v2/internal/tui"
)

// MemoryRuntime is the wired memory plane handle (telemetry + tests).
type MemoryRuntime struct {
	Store    *memory.Store
	Embedder *embed.Embedder
}

// StartMemory starts the embedder (durable EvBookRecord capture + vector
// building) and a MEMORY-tab snapshot loop. The durable subscriber is
// registered synchronously so no early event is lost.
func StartMemory(ctx context.Context, bus *audit.Bus, store *memory.Store, emb *embed.Embedder) *MemoryRuntime {
	ch := bus.Subscribe(audit.Durable, 2048)
	go emb.Run(ctx, ch)
	go snapshotLoop(ctx, bus, store)
	return &MemoryRuntime{Store: store, Embedder: emb}
}

// snapshotLoop emits EvMemorySnapshot every 10s for the MEMORY tab.
func snapshotLoop(ctx context.Context, bus *audit.Bus, store *memory.Store) {
	emitMemorySnapshot(bus, store)
	tk := time.NewTicker(10 * time.Second)
	defer tk.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tk.C:
			emitMemorySnapshot(bus, store)
		}
	}
}

// emitMemorySnapshot builds + publishes the MEMORY-tab view payload.
func emitMemorySnapshot(bus *audit.Bus, store *memory.Store) {
	if store == nil {
		return
	}
	now := time.Now().UTC()
	snap := domain.MemorySnapshotPayload{Vectors: store.VectorCount()}
	if facts, err := store.Facts("", now, 12); err == nil {
		for _, f := range facts {
			snap.Facts = append(snap.Facts, domain.MemoryFactView{
				FactID: f.FactID, Domain: f.Domain, EntityType: f.EntityType, EntityID: f.EntityID,
				Kind: f.Kind, At: f.At.Format(time.RFC3339), Source: f.Source,
				SourceTier: string(f.SourceTier), Confidence: f.Confidence, Supersedes: f.Supersedes,
			})
		}
	}
	seen := map[string]bool{}
	for _, f := range snap.Facts {
		if seen[f.EntityID] || len(snap.Entities) >= 8 {
			continue
		}
		seen[f.EntityID] = true
		if e, err := store.Entity(f.Domain, f.EntityID); err == nil {
			snap.Entities = append(snap.Entities, domain.MemoryEntityView{
				EntityID: e.EntityID, Domain: e.Domain, Type: e.Type, Canonical: e.CanonicalName,
				MergedInto: e.MergedInto, Aliases: e.Aliases,
			})
		}
	}
	if rows, err := store.AnalogEvents(6); err == nil {
		for _, ae := range rows {
			view := domain.MemoryAnalogEventView{
				Domain: ae.Domain, Fingerprint: ae.Fingerprint, At: ae.At.Format(time.RFC3339),
				TopK: ae.TopK, BaseRate: ae.BaseRate,
			}
			for _, h := range ae.Analogs {
				view.Analogs = append(view.Analogs, h.Ticker)
			}
			snap.AnalogEvents = append(snap.AnalogEvents, view)
		}
	}
	snap.TiedOutWarnings = store.TiedOutTickers()
	if bus != nil {
		_ = bus.Publish(domain.Event{V: 1, Type: domain.EvMemorySnapshot, Agent: "embedder", Payload: snap})
	}
}

// CopilotRuntime is the wired copilot handle.
type CopilotRuntime struct {
	Cop  *copilot.Copilot
	View *tui.CopilotView // CONSOLE badges are fed from the shared bus
}

// StartCopilot listens on the Unix socket and serves the accept loop in a
// goroutine; listens errors are returned synchronously.
func StartCopilot(ctx context.Context, cop *copilot.Copilot, sockPath string) (*CopilotRuntime, error) {
	ln, err := cop.Listen(sockPath)
	if err != nil {
		return nil, err
	}
	go func() { _ = cop.ServeListener(ctx, ln) }()
	return &CopilotRuntime{Cop: cop, View: tui.NewCopilotView()}, nil
}
