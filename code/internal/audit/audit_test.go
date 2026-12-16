package audit

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"kalshi-v2/internal/domain"
)

func TestBusWritesJSONLAndFansOut(t *testing.T) {
	dir := t.TempDir()
	b, err := NewBus(dir, "test-run")
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	sub := b.Subscribe(Lossy, 4)
	ev := domain.Event{
		Type:    domain.EvBookRecord,
		Ticker:  "KXT-1",
		Payload: domain.BookRecordPayload{Sampler: "forced"},
	}
	if err := b.Publish(ev); err != nil {
		t.Fatal(err)
	}

	// Fan-out: subscriber sees it; envelope defaults stamped.
	select {
	case got := <-sub:
		if got.Type != domain.EvBookRecord {
			t.Fatalf("subscriber got type %s", got.Type)
		}
		if got.RunID != "test-run" {
			t.Fatalf("run_id not stamped: %q", got.RunID)
		}
		if got.V != 1 {
			t.Fatalf("schema version not defaulted: %d", got.V)
		}
	default:
		t.Fatal("subscriber did not receive event")
	}

	// JSONL: one line, valid JSON, correct type (I7: memory rebuildable from audit).
	day := time.Now().UTC().Format("2006-01-02")
	data, err := os.ReadFile(filepath.Join(dir, day+".jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	var line map[string]any
	if err := json.Unmarshal(data, &line); err != nil {
		t.Fatalf("JSONL line is not valid JSON: %v", err)
	}
	if line["type"] != "book.record" {
		t.Fatalf("JSONL type = %v, want book.record", line["type"])
	}
	if line["v"] != float64(1) {
		t.Fatalf("JSONL schema version = %v, want 1", line["v"])
	}
}

func TestBusDurableBlocksAndLossyDrops(t *testing.T) {
	dir := t.TempDir()
	b, err := NewBus(dir, "r")
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	// Durable with a CONCURRENT consumer (production usage: memory plane reads
	// continuously). Every published event must arrive — none dropped.
	durable := b.Subscribe(Durable, 1)
	got := make(chan string, 4)
	go func() {
		for ev := range durable {
			got <- ev.Payload.(string)
		}
	}()
	for _, p := range []string{"a", "b", "c"} {
		if err := b.Publish(domain.Event{Type: domain.EvRiskLock, Payload: p}); err != nil {
			t.Fatal(err)
		}
	}
	seen := map[string]bool{}
	deadline := time.After(2 * time.Second)
	for len(seen) < 3 {
		select {
		case p := <-got:
			seen[p] = true
		case <-deadline:
			t.Fatalf("durable consumer lost an event; seen=%v", seen)
		}
	}

	// Lossy with a full, unread channel: Publish must NOT block.
	lossy := b.Subscribe(Lossy, 1)
	if err := b.Publish(domain.Event{Type: domain.EvRiskLock, Payload: "x"}); err != nil {
		t.Fatal(err)
	}
	if err := b.Publish(domain.Event{Type: domain.EvRiskLock, Payload: "y"}); err != nil {
		t.Fatal(err)
	}
	select {
	case _ = <-lossy:
	default:
		t.Log("lossy second event dropped as expected (channel full)")
	}
}

// M1-AUD-08: EvBookUpdate fans out to in-memory subscribers but NEVER reaches
// the JSONL audit file; book.record is still persisted verbatim.
func TestEvBookUpdateNotPersistedButDelivered(t *testing.T) {
	dir := t.TempDir()
	b, err := NewBus(dir, "r")
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	sub := b.Subscribe(Lossy, 4)
	if err := b.Publish(domain.Event{Type: domain.EvBookUpdate, Ticker: "KXT-1"}); err != nil {
		t.Fatal(err)
	}
	if err := b.Publish(domain.Event{Type: domain.EvBookRecord, Ticker: "KXT-1"}); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-sub:
		if got.Type != domain.EvBookUpdate {
			t.Fatalf("subscriber got %s, want book.update", got.Type)
		}
	default:
		t.Fatal("book.update not delivered in-memory")
	}
	// JSONL: exactly ONE line — the record; the update never persisted.
	day := time.Now().UTC().Format("2006-01-02")
	data, err := os.ReadFile(filepath.Join(dir, day+".jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != 1 {
		t.Fatalf("JSONL lines = %d, want 1 (book.update must not persist): %s", len(lines), data)
	}
	if !strings.Contains(lines[0], `"type":"book.record"`) {
		t.Fatalf("JSONL line = %s, want book.record", lines[0])
	}
}

func TestBusRollsDayFile(t *testing.T) {
	dir := t.TempDir()
	b, err := NewBus(dir, "r")
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	// Force a different UTC day via the event timestamp.
	yesterday := time.Now().UTC().AddDate(0, 0, -1)
	if err := b.Publish(domain.Event{TS: yesterday, Type: domain.EvRiskLock}); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, yesterday.Format("2006-01-02")+".jsonl")
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("expected rolled day file %s: %v", path, err)
	}
}
