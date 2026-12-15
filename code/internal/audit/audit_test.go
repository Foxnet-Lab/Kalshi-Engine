package audit

import (
	"encoding/json"
	"os"
	"path/filepath"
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

	sub := b.Subscribe(4)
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
