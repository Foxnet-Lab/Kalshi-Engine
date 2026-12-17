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
	"reflect"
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

// M2BC-AUD-05/06: cold-start /historical/* backfill decodes the EXACT
// openapi.yaml payloads (market_settled_ts + finalized Market rows), maps
// outcomes I9 (yes/no/scalar; "" skipped — never 0.5), populates Domain via
// the shared classifier, and feeds AnalogQuery/PriorFor.
func TestBackfillHistoricalSeeds(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/historical/cutoff"):
			_, _ = fmt.Fprint(w, `{"market_settled_ts":"2026-01-01T00:00:00.000000000Z","foo":"bar"}`)
		case strings.HasSuffix(r.URL.Path, "/historical/markets"):
			_, _ = fmt.Fprint(w, `{"markets":[
				{"ticker":"KXNFLX","event_ticker":"KXNFL-SEASON-26","title":"NFL game winner",
				 "rules_primary":"Resolves Yes if...","status":"finalized","result":"yes",
				 "settlement_value_dollars":"","last_price_dollars":"0.55",
				 "close_time":"2026-01-02T02:00:00.000000000Z","settlement_ts":"2026-01-02T03:00:00.000000000Z"},
				{"ticker":"KXWX","event_ticker":"KXWX-1","title":"Will Miami hit 80F?",
				 "rules_primary":"","status":"finalized","result":"scalar",
				 "settlement_value_dollars":"1.0","last_price_dollars":"0.5",
				 "close_time":"2026-01-02T03:00:00.000000000Z","settlement_ts":"2026-01-02T04:00:00.000000000Z"},
				{"ticker":"KXV","event_ticker":"KXV-1","title":"v","rules_primary":"","status":"finalized",
				 "result":"","settlement_value_dollars":"","last_price_dollars":"",
				 "close_time":"2026-01-01T00:00:00Z","settlement_ts":"2026-01-01T01:00:00.000000000Z"},
				{"ticker":"KXOPEN","event_ticker":"KX-2","title":"x","rules_primary":"","status":"open",
				 "result":"yes","settlement_value_dollars":"","last_price_dollars":"",
				 "close_time":"2026-01-03T00:00:00Z","settlement_ts":"2026-01-03T01:00:00.000000000Z"}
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
	// KXNFLX (nfl, 1.0) + KXWX (weather scalar 1.0) seeded; KXV ("" result) and
	// KXOPEN (status open) skipped — the 0.5 is NEVER fabricated.
	if n != 2 {
		t.Fatalf("backfill seeded %d, want 2 (void + open rows skipped, I9)", n)
	}
	if s.VectorCount() != 2 {
		t.Fatalf("vectors = %d, want 2", s.VectorCount())
	}
	// Domain populated via the shared classifier: KXNFLX -> sports.nfl, and the
	// same-domain analog ranks FIRST (cross-domain fallback may still appear).
	if res, _ := s.AnalogQuery(ctx, "sports.nfl", []float32{0.5, 0.5, 0.5, 0.5, 0.5, 0.5, 0.5, 0.5}, time.Now().UTC().Add(time.Hour), 5); len(res.Hits) == 0 || res.Hits[0].Ticker != "KXNFLX" {
		t.Fatalf("sports.nfl analog hits = %+v, want KXNFLX first (backfilled domain match)", res.Hits)
	}
	priors, _ := s.PriorFor("sports.nfl", 0.5)
	count := 0
	for _, b := range priors {
		count += b.Count
	}
	if count != 1 {
		t.Fatalf("sports.nfl prior seeds = %d, want 1", count)
	}
	// I9 no-lookahead: nothing before the settlement_ts.
	settledAt, _ := time.Parse(time.RFC3339Nano, "2026-01-02T03:00:00.000000000Z")
	early := settledAt.Add(-time.Hour)
	if res, _ := s.AnalogQuery(ctx, "sports.nfl", []float32{0.5, 0.5, 0.5, 0.5, 0.5, 0.5, 0.5, 0.5}, early, 5); len(res.Hits) != 0 {
		t.Fatalf("lookahead: analog served before settlement_ts (I9)")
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

// M2BC-AUD-08: rebuild fidelity — typed replay reproduces the LIVE vector
// bit-for-bit (vec[4..7] research/context channels), re-running is idempotent
// (MarketRecordCount guard), pre-book settles keep label_source, and
// SetTiedOut(tk,false) + UpsertVector never fabricates a label.
func TestRebuildFidelityAndTiedOut(t *testing.T) {
	dir := t.TempDir()
	auditDir := filepath.Join(dir, "audit")
	if err := os.MkdirAll(auditDir, 0o755); err != nil {
		t.Fatal(err)
	}
	bid := 0.6
	bookTS := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	book := domain.Event{V: 1, TS: bookTS, Agent: "x", Type: domain.EvBookRecord, Ticker: "KXA",
		Payload: domain.BookRecordPayload{BookUpdatePayload: domain.BookUpdatePayload{Seq: 1, YesBid: &bid, YesAsk: 0.62, Depth: 5}}}
	read := domain.Event{V: 1, TS: bookTS.Add(-10 * time.Minute), Agent: "r", Type: domain.EvResearchRead, Ticker: "KXA",
		Payload: domain.ResearchReadPayload{PRaw: 0.7, ContextFingerprint: "sports:inj"}}
	settle := domain.Event{V: 1, TS: bookTS.Add(24 * time.Hour), Agent: "x", Type: domain.EvSettle, Ticker: "KXA",
		Payload: domain.SettlePayload{Outcome: "yes"}}

	// LIVE embedding (typed OnEvent with the research cache).
	sLive := mustStore(t)
	busLive, _ := audit.NewBus(t.TempDir(), "r")
	defer func() { _ = busLive.Close() }()
	embLive := NewEmbedder(busLive, sLive, nil)
	embLive.OnEvent(read)
	embLive.OnEvent(book)
	live, _ := sLive.Vector("KXA")
	liveBeforeSettle := append([]float32(nil), live.Vec...)

	// Separate store rebuilt from the JSONL (typed replay in TS order).
	var lines []string
	for _, ev := range []domain.Event{settle, book, read} { // shuffled on disk
		b, _ := json.Marshal(ev)
		lines = append(lines, string(b))
	}
	if err := os.WriteFile(filepath.Join(auditDir, "2026-12-01.jsonl"), []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	sReb := mustStore(t)
	busReb, _ := audit.NewBus(t.TempDir(), "r")
	defer func() { _ = busReb.Close() }()
	embReb := NewEmbedder(busReb, sReb, nil)
	if n, err := embReb.RebuildFromAudit(context.Background(), auditDir); err != nil || n != 3 {
		t.Fatalf("ingest = %d err=%v, want 3", n, err)
	}
	if err := embReb.RebuildIndex(context.Background()); err != nil {
		t.Fatal(err)
	}
	rebuilt, _ := sReb.Vector("KXA")
	if !reflect.DeepEqual(liveBeforeSettle, rebuilt.Vec) {
		t.Fatalf("rebuilt vec != live vec (M2BC-AUD-08):\n live=%v\n rebl=%v", liveBeforeSettle, rebuilt.Vec)
	}
	// vec[4..7] (bid/depth/p_raw/conf) equal explicitly.
	for i := 4; i < 8; i++ {
		if liveBeforeSettle[i] != rebuilt.Vec[i] {
			t.Fatalf("vec[%d] = %v (rebuilt) vs %v (live): research/context channels drifted", i, rebuilt.Vec[i], liveBeforeSettle[i])
		}
	}
	// Pre-book settle label: preserved with label_source == exchange settle.
	if rebuilt.Label == nil || *rebuilt.Label != 1 || rebuilt.LabelSource != "exchange settle" {
		t.Fatalf("pre-book settle label = %v src=%q, want 1 / exchange settle", rebuilt.Label, rebuilt.LabelSource)
	}

	// Idempotency: re-running never duplicates market_records.
	countBefore, _ := sReb.MarketRecordCount("")
	if n, _ := embReb.RebuildFromAudit(context.Background(), auditDir); n != 0 {
		t.Fatalf("re-ingest on populated store = %d, want 0 (M2BC-AUD-08 guard)", n)
	}
	countAfter, _ := sReb.MarketRecordCount("")
	if countAfter != countBefore {
		t.Fatalf("market_records grew %d -> %d after idempotent re-ingest", countBefore, countAfter)
	}

	// SetTiedOut(tk, false) via the embedder (persists kind "memory.label" so a
	// populated-db RebuildIndex can replay it) — flag only, NEVER a 0.0 label.
	embReb.OnEvent(domain.Event{V: 1, Type: domain.EvMemoryLabel, Ticker: "KXA",
		Payload: domain.MemoryLabelPayload{Ticker: "KXA", LabelSource: "tieout.verify", TiedOut: false}})
	if found, _ := sReb.MarketRecordCount("memory.label"); found != 1 {
		t.Fatalf("external memory.label not persisted (M2BC-AUD-09): count=%d", found)
	}
	_ = sReb.UpsertVector(memory.LabeledVector{Ticker: "KXA", VectorVersion: "1.0", Vec: rebuilt.Vec, TiedOut: true})
	got, _ := sReb.Vector("KXA")
	if got.TiedOut {
		t.Fatal("tied_out flag not applied (SetTiedOut(false) must flag = tied_out 0)")
	}
	if got.Label == nil || *got.Label != 1 {
		t.Fatalf("label drifted after tied_out override: %v", got.Label)
	}
	// A fresh unsettled ticker: SetTiedOut(false) must NOT create a label.
	_ = sReb.UpsertVector(memory.LabeledVector{Ticker: "KXFRESH", VectorVersion: "1.0", Vec: rebuilt.Vec, TiedOut: true})
	_ = sReb.SetTiedOut("KXFRESH", false)
	_ = sReb.UpsertVector(memory.LabeledVector{Ticker: "KXFRESH", VectorVersion: "1.0", Vec: rebuilt.Vec, TiedOut: true})
	fresh, _ := sReb.Vector("KXFRESH")
	if fresh.Label != nil {
		t.Fatalf("SetTiedOut fabricated a label on an unsettled market: %v (M2BC-AUD-08)", *fresh.Label)
	}

	// A SECOND, brand-new Embedder (nil bus) on the ALREADY-POPULATED db:
	// RebuildFromAudit ingests 0 rows, RebuildIndex replays the log
	// chronologically and reproduces vec[0..7] + tied_out bit-for-bit
	// (M2BC-AUD-09) — no RebuildFromAudit needed.
	emb2 := NewEmbedder(nil, sReb, nil)
	if n, err := emb2.RebuildFromAudit(context.Background(), auditDir); err != nil || n != 0 {
		t.Fatalf("fresh embedder re-ingest = %d err=%v, want 0 (populated db guard)", n, err)
	}
	if err := emb2.RebuildIndex(context.Background()); err != nil {
		t.Fatal(err)
	}
	again, _ := sReb.Vector("KXA")
	if !reflect.DeepEqual(liveBeforeSettle, again.Vec) {
		t.Fatalf("populated-db rebuild vec != live vec (M2BC-AUD-09):\n live=%v\n rebl=%v", liveBeforeSettle, again.Vec)
	}
	if again.TiedOut {
		t.Fatal("tied_out=false must survive a populated-db RebuildIndex (M2BC-AUD-09)")
	}
	if again.Label == nil || *again.Label != 1 || again.LabelSource != "exchange settle" {
		t.Fatalf("populated-db rebuild label = %v src=%q, want 1 / exchange settle", again.Label, again.LabelSource)
	}
}
