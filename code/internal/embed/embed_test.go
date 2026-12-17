package embed

// M2BC-SPEC §4.1: verbatim EvBookRecord persistence matching the audit JSONL
// bytes (I7), settled-outcome labeling (I9), and index rebuild from the
// append-only log.

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/domain"
	"kalshi-v2/internal/exchange"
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

// M2BC-AUD-04: offline --rebuild-index — an EMPTY store recovers from the
// audit JSONL (replaying research/communicator/settle in timestamp order),
// then RebuildIndex reproduces vectors + settle labels.
func TestRebuildFromAuditJSONLRecovery(t *testing.T) {
	dir := t.TempDir()
	auditDir := filepath.Join(dir, "audit")
	if err := os.MkdirAll(auditDir, 0o755); err != nil {
		t.Fatal(err)
	}
	// Build an audit JSONL with book + settle + research events (out of order:
	// settle BEFORE the book is intentional — label must survive).
	bid := 0.6
	book := domain.Event{V: 1, TS: time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC), RunID: "r", Agent: "x",
		Type: domain.EvBookRecord, Ticker: "KXA",
		Payload: domain.BookRecordPayload{BookUpdatePayload: domain.BookUpdatePayload{Seq: 1, YesBid: &bid, YesAsk: 0.62, Depth: 5}}}
	settle := domain.Event{V: 1, TS: time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC), RunID: "r", Agent: "x",
		Type: domain.EvSettle, Ticker: "KXA", Payload: domain.SettlePayload{Outcome: "yes"}}
	var lines []string
	for _, ev := range []domain.Event{settle, book} { // deliberately shuffled
		b, _ := json.Marshal(ev)
		lines = append(lines, string(b))
	}
	// Book 2 with a research.read so the replay cache feeds the rebuild.
	book2 := book
	book2.Ticker = "KXB"
	bb, _ := json.Marshal(book2)
	lines = append(lines, string(bb))
	rr := domain.Event{V: 1, TS: time.Date(2026, 12, 1, 9, 50, 0, 0, time.UTC), RunID: "r", Agent: "r",
		Type: domain.EvResearchRead, Ticker: "KXB",
		Payload: domain.ResearchReadPayload{PRaw: 0.7, ContextFingerprint: "sports:inj"}}
	rb, _ := json.Marshal(rr)
	lines = append(lines, string(rb))
	if err := os.WriteFile(filepath.Join(auditDir, "2026-12-01.jsonl"), []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	s, err := memory.Open(dir + "/memory.db")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	bus, _ := audit.NewBus(dir, "r")
	defer func() { _ = bus.Close() }()
	emb := NewEmbedder(bus, s, nil)

	ingested, err := emb.RebuildFromAudit(context.Background(), auditDir)
	if err != nil {
		t.Fatal(err)
	}
	if ingested != 4 {
		t.Fatalf("ingested %d events, want 4", ingested)
	}
	if err := emb.RebuildIndex(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := s.VectorCount(); got != 2 {
		t.Fatalf("vectors after offline rebuild = %d, want 2", got)
	}
	// The settle label (which arrived BEFORE the book in the log) survived: KXA
	// is a prior seed.
	priors, _ := s.PriorFor("", 0.5)
	count := 0
	for _, b := range priors {
		count += b.Count
	}
	if count != 1 {
		t.Fatalf("offline rebuild seeds = %d, want 1 (KXA settled — label retained even though settle preceded book)", count)
	}
}

// M2BC-AUD-05: cold-start /historical/* backfill labels settled markets with
// kalshi.historical + settlement_ts (I9 no-lookahead preserved).
func TestBackfillHistoricalSeeds(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/historical/cutoff"):
			_, _ = fmt.Fprint(w, `{"cutoff":"2025-01-01T00:00:00Z"}`)
		case strings.HasSuffix(r.URL.Path, "/historical/markets"):
			_, _ = fmt.Fprint(w, `{"markets":[
				{"ticker":"KXH-1","status":"settled","result":"yes","close_time":"2026-01-02T02:00:00Z",
				 "settlement_ts":"1767376800"},
				{"ticker":"KXH-2","status":"settled","result":"no","close_time":"2026-01-02T03:00:00Z",
				 "settlement_ts":"1767380400"},
				{"ticker":"KXH-3","status":"open","result":"","settlement_ts":""}
			],"cursor":""}`)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)

	s := mustStore(t)
	cl := feedTestClient(t, srv.URL)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n, err := BackfillHistorical(ctx, cl, s, VectorVersion, 2)
	if err != nil {
		t.Fatal(err)
	}
	if n != 2 {
		t.Fatalf("backfill seeded %d, want 2 (open market skipped)", n)
	}
	if s.VectorCount() != 2 {
		t.Fatalf("vectors = %d, want 2", s.VectorCount())
	}
	// Label source + label_ts drive no-lookahead: a query BEFORE settlement
	// sees nothing; after settlement it sees the analog.
	settledAt := time.Unix(1767376800, 0).UTC()
	early := settledAt.Add(-time.Hour)
	if res, _ := s.AnalogQuery(ctx, "", []float32{0.5, 0.5, 0.5, 0.5, 0.5, 0.5, 0.5, 0.5}, early, 5); len(res.Hits) != 0 {
		t.Fatalf("lookahead: analog served before settlement_ts (I9)")
	}
	after := settledAt.Add(time.Hour)
	res, _ := s.AnalogQuery(ctx, "", []float32{0.5, 0.5, 0.5, 0.5, 0.5, 0.5, 0.5, 0.5}, after, 5)
	if len(res.Hits) == 0 {
		t.Fatal("historical analog not queryable after settlement")
	}
}

func feedTestClient(t *testing.T, base string) *exchange.Client {
	t.Helper()
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, _ := x509.MarshalPKCS8PrivateKey(priv)
	p := filepath.Join(t.TempDir(), "k.pem")
	if err := os.WriteFile(p, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	cl, err := exchange.New(exchange.Config{BaseURL: base, KeyID: "k", KeyFile: p})
	if err != nil {
		t.Fatal(err)
	}
	return cl
}
