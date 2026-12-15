// Package audit implements the event bus and the append-only JSONL audit
// stream (§14). The bus is the single source of agent communication: one event,
// fans out to the JSONL writer, the TUI, the memory plane, and the copilot.
// One append-only JSONL per UTC day: audit/2026-12-14.jsonl.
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

// Bus fans every event to registered subscribers and the day JSONL writer.
type Bus struct {
	mu      sync.RWMutex
	subs    []chan domain.Event
	dir     string // audit dir, e.g. ~/.kalshi/logs/audit
	runID   string
	dayFile string
	day     string
	f       *os.File
}

func NewBus(dir, runID string) (*Bus, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	b := &Bus{dir: dir, runID: runID}
	if err := b.openDay(time.Now().UTC()); err != nil {
		return nil, err
	}
	return b, nil
}

// openDay (re)opens the JSONL for the given UTC day; rolls over at UTC midnight.
func (b *Bus) openDay(t time.Time) error {
	day := t.Format("2006-01-02")
	if b.f != nil && b.day == day {
		return nil
	}
	if b.f != nil {
		_ = b.f.Close()
	}
	path := filepath.Join(b.dir, day+".jsonl")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	b.f = f
	b.day = day
	b.dayFile = path
	return nil
}

func (b *Bus) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.f != nil {
		return b.f.Close()
	}
	return nil
}

// Subscribe registers a subscriber channel (buffered); the bus never blocks on
// a slow subscriber — oversized buffers drop the event (TUI/observers).
func (b *Bus) Subscribe(buf int) chan domain.Event {
	ch := make(chan domain.Event, buf)
	b.mu.Lock()
	b.subs = append(b.subs, ch)
	b.mu.Unlock()
	return ch
}

// Publish writes the event to the day JSONL and fans out to subscribers.
// Consumer code must tolerate schema v bumps (skip unknown fields, log raw).
func (b *Bus) Publish(ev domain.Event) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if ev.V == 0 {
		ev.V = 1
	}
	if ev.TS.IsZero() {
		ev.TS = time.Now().UTC()
	}
	if ev.RunID == "" {
		ev.RunID = b.runID
	}
	// Roll the day file at UTC midnight.
	if err := b.openDay(ev.TS); err != nil {
		return fmt.Errorf("audit rollover: %w", err)
	}
	line, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	// Envelope + payload to the JSONL; memory persists the same event.
	if _, err := b.f.Write(append(line, '\n')); err != nil {
		return err
	}
	for _, ch := range b.subs {
		select {
		case ch <- ev:
		default: // slow consumer: drop, never block the bus
		}
	}
	return nil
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
