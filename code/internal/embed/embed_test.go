package embed

// M2BC-SPEC §4.1: verbatim EvBookRecord persistence matching the audit JSONL
// bytes (I7), settled-outcome labeling (I9), and index rebuild from the
// append-only log.

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/domain"
	"kalshi-v2/internal/memory"
)

func mustStore(t *testing.T) *memory.Store {
	t.Helper()
	s, err := memory.Open(t.TempDir() + "/memory.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func sampleBookEvent(ticker string) domain.Event {
	bid := 0.62
	return domain.Event{
		V: 1, TS: time.Date(2026, 12, 15, 10, 30, 0, 0, time.UTC),
		RunID: "run-1", Agent: "bookhub", Type: domain.EvBookRecord, Ticker: ticker,
		Payload: domain.BookRecordPayload{
			BookUpdatePayload: domain.BookUpdatePayload{Seq: 5, YesBid: &bid, YesAsk: 0.63, Depth: 100},
			Sampler:           "forced", CorrelationID: "c-1",
		},
	}
}

// I7: the persisted market_record payload reproduces the audit JSONL line
// byte-for-byte (the memory plane is rebuildable from logs alone).
func TestVerbatimPersistenceMatchesAudit(t *testing.T) {
	dir := t.TempDir()
	s, err := memory.Open(dir + "/memory.db")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	bus, err := audit.NewBus(dir, "r")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = bus.Close() }()
	emb := NewEmbedder(bus, s, nil)

	ev := sampleBookEvent("KXA")
	if err := bus.Publish(ev); err != nil {
		t.Fatal(err)
	}
	emb.OnEvent(ev)

	rows, err := s.MarketRecords("KXA", time.Now().UTC().Add(time.Hour), 5)
	if err != nil || len(rows) != 1 {
		t.Fatalf("market_records = %+v err=%v", rows, err)
	}
	day := ev.TS.Format("2006-01-02")
	data, err := os.ReadFile(filepath.Join(dir, day+".jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	line := strings.TrimSpace(string(data))
	if rows[0].PayloadJSON != line {
		t.Fatalf("I7 verbatim mismatch:\n stored=%s\n audit =%s", rows[0].PayloadJSON, line)
	}
	if rows[0].Kind != "book" {
		t.Fatalf("kind = %q", rows[0].Kind)
	}
}

// I9: labels come ONLY from settled outcomes; settle also emits EvMemoryLabel.
func TestSettleLabeling(t *testing.T) {
	dir := t.TempDir()
	s, _ := memory.Open(dir + "/memory.db")
	defer s.Close()
	bus, _ := audit.NewBus(dir, "r")
	defer func() { _ = bus.Close() }()
	sub := bus.Subscribe(audit.Lossy, 16)
	emb := NewEmbedder(bus, s, nil)

	emb.OnEvent(sampleBookEvent("KXA"))
	emb.OnEvent(domain.Event{V: 1, TS: time.Now().UTC(), Type: domain.EvSettle, Ticker: "KXA",
		Payload: domain.SettlePayload{Outcome: "yes"}})

	// Wait for the memory-label event (async via the bus).
	deadline := time.Now().Add(500 * time.Millisecond)
	seen := false
	for time.Now().Before(deadline) {
		select {
		case ev := <-sub:
			if ev.Type == domain.EvMemoryLabel {
				if p, ok := ev.Payload.(domain.MemoryLabelPayload); ok && p.Ticker == "KXA" && p.Outcome == 1 && p.LabelSource == "exchange settle" {
					seen = true
				}
			}
		default:
			time.Sleep(5 * time.Millisecond)
		}
	}
	if !seen {
		t.Fatal("EvMemoryLabel not emitted on settle")
	}
}

// I7: RebuildIndex re-derives vectors + labels from the append-only log.
func TestRebuildIndexFromLog(t *testing.T) {
	dir := t.TempDir()
	s, _ := memory.Open(dir + "/memory.db")
	defer s.Close()
	bus, _ := audit.NewBus(dir, "r")
	defer func() { _ = bus.Close() }()
	emb := NewEmbedder(bus, s, nil)

	emb.OnEvent(sampleBookEvent("KXA"))
	emb.OnEvent(sampleBookEvent("KXB"))
	emb.OnEvent(domain.Event{V: 1, TS: time.Now().UTC(), Type: domain.EvSettle, Ticker: "KXA",
		Payload: domain.SettlePayload{Outcome: "yes"}})
	if got := s.VectorCount(); got != 2 {
		t.Fatalf("vectors before rebuild = %d, want 2", got)
	}
	if err := emb.RebuildIndex(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := s.VectorCount(); got != 2 {
		t.Fatalf("vectors after rebuild = %d, want 2", got)
	}
	buckets, err := s.PriorFor("", 0.5)
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, b := range buckets {
		count += b.Count
	}
	if count != 1 { // only KXA settled
		t.Fatalf("rebuilt seed count = %d, want 1 (settle label re-applied)", count)
	}
}
