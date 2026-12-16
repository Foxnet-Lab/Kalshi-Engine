// Package audit implements the event bus and the append-only JSONL audit
// stream (§14). The bus is the single source of agent communication: one event,
// fans out to the JSONL writer, the TUI, the memory plane, and the copilot.
// One append-only JSONL per UTC day: audit/2026-12-14.jsonl.
//
// Delivery classes (review D-item): LOSSY subscribers (TUI/observers) get a
// drop-if-full send — their lag must never block the bus. DURABLE subscribers
// (memory plane, copilot trail) are delivered synchronously: Publish blocks on
// a durable consumer, so a book.record/fill can never be dropped (I7/I9
// completeness). Durable consumers must be fast (WAL writes, not queries).
package audit

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"kalshi-v2/internal/domain"
)

// SubKind selects the delivery contract for a subscriber.
type SubKind int

const (
	// Lossy: drop-if-full; for TUI/observability (a stale frame is fine).
	Lossy SubKind = iota
	// Durable: synchronous delivery (publisher blocks); for memory/copilot trail.
	Durable
)

type subscriber struct {
	ch   chan domain.Event
	kind SubKind
}

// Bus fans every event to registered subscribers and the day JSONL writer.
type Bus struct {
	mu        sync.Mutex
	subs      []subscriber
	dir       string // audit dir, e.g. ~/.kalshi/logs/audit
	runID     string
	files     map[string]*os.File // day -> handle (small LRU: current + previous)
	order     []string            // LRU order, oldest first; kept in sync with files
	writes    int                 // fsync cadence counter
	closed    bool
	closeOnce sync.Once
}

func NewBus(dir, runID string) (*Bus, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	b := &Bus{dir: dir, runID: runID, files: map[string]*os.File{}}
	if err := b.openDay(time.Now().UTC()); err != nil {
		return nil, err
	}
	return b, nil
}

// openDay returns the JSONL handle for the given UTC day, caching current +
// previous so an out-of-order event timestamp cannot churn the fd cache.
func (b *Bus) openDay(t time.Time) error {
	day := t.Format("2006-01-02")
	if _, ok := b.files[day]; ok {
		return nil
	}
	for len(b.files) >= 2 {
		oldest := b.order[0]
		b.order = b.order[1:]
		if f := b.files[oldest]; f != nil {
			_ = f.Sync()
			_ = f.Close()
			delete(b.files, oldest)
		}
	}
	path := filepath.Join(b.dir, day+".jsonl")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	b.files[day] = f
	b.order = append(b.order, day)
	return nil
}

func (b *Bus) Close() error {
	b.closeOnce.Do(func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		b.closed = true
		for _, f := range b.files {
			_ = f.Sync()
			_ = f.Close()
		}
		b.files = map[string]*os.File{}
		b.order = nil
	})
	return nil
}

// Subscribe registers a subscriber channel with a delivery class (Lossy vs
// Durable, §12.9.4/§17 — see package doc).
func (b *Bus) Subscribe(kind SubKind, buf int) chan domain.Event {
	ch := make(chan domain.Event, buf)
	b.mu.Lock()
	b.subs = append(b.subs, subscriber{ch: ch, kind: kind})
	b.mu.Unlock()
	return ch
}

// Publish writes the event to the day JSONL (fsync-batched), then delivers:
// Durable subscribers block (never drop); Lossy subscribers drop-if-full.
// Delivery happens OUTSIDE the mutex so a slow durable consumer cannot stall
// the audit write or other subscribers; the blocked publisher is the
// backpressure (agents publish from their own goroutines; the durable consumer
// — memory plane / copilot trail — must be reading continuously).
// Consumer code must tolerate schema v bumps (skip unknown fields, log raw).
//
// EvBookUpdate (§12.9.4) is observability-only: it still fans out to in-memory
// Lossy/Durable subscribers but NEVER hits the JSONL audit file (M1-AUD-08) —
// the audit stream stays a replayable record of persisted state, not
// high-frequency feed telemetry.
func (b *Bus) Publish(ev domain.Event) error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return fmt.Errorf("audit: publish on closed bus")
	}
	if ev.V == 0 {
		ev.V = 1
	}
	if ev.TS.IsZero() {
		ev.TS = time.Now().UTC()
	}
	if ev.RunID == "" {
		ev.RunID = b.runID
	}
	if ev.Type == domain.EvBookUpdate {
		subs := make([]subscriber, len(b.subs))
		copy(subs, b.subs)
		b.mu.Unlock()
		b.deliver(subs, ev)
		return nil
	}
	if err := b.openDay(ev.TS); err != nil {
		b.mu.Unlock()
		return fmt.Errorf("audit day-open: %w", err)
	}
	line, err := json.Marshal(ev)
	if err != nil {
		b.mu.Unlock()
		return err
	}
	f := b.files[ev.TS.Format("2006-01-02")]
	if _, err := f.Write(append(line, '\n')); err != nil {
		b.mu.Unlock()
		return fmt.Errorf("audit write: %w", err)
	}
	b.writes++
	// §18.6 crash-story expects the audit to survive a kill -9; batch-fsync
	// UNDER THE SAME LOCK as the write, on the SAME handle — no re-lookup
	// after unlock (a concurrent Close/eviction could make it a silent no-op).
	if b.writes%64 == 0 {
		_ = f.Sync()
	}
	subs := make([]subscriber, len(b.subs))
	copy(subs, b.subs)
	b.mu.Unlock()
	b.deliver(subs, ev)
	return nil
}

// deliver fans one event out to subscribers (must be called without holding b.mu).
func (b *Bus) deliver(subs []subscriber, ev domain.Event) {
	for _, s := range subs {
		if s.kind == Durable {
			s.ch <- ev // synchronous; publisher blocks until a durable consumer takes it
			continue
		}
		select {
		case s.ch <- ev:
		default: // lossy: drop, never block the bus
		}
	}
}

// Publishf is a convenience for agents: type + payload, zero-fill envelope fields.
func (b *Bus) Publishf(agent string, et domain.EventType, ticker, corr string, payload any) error {
	return b.Publish(domain.Event{
		Agent:         agent,
		Type:          et,
		Ticker:        ticker,
		CorrelationID: corr,
		Payload:       payload,
	})
}
