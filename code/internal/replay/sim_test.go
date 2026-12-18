package replay

// SIM-A §5 (v2.10): acceptance tests — zero live network, -race safe.
//   - TestCaptureSnapshotConcurrentWAL
//   - TestRunSimOfflineDeterministicHash
//   - TestPaperBookSimPartialFillAndFees
//   - TestRunSimBudgetCeiling

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"kalshi-v2/internal/domain"
)

func approx(t *testing.T, got, want, eps float64, what string) {
	t.Helper()
	if math.Abs(got-want) > eps {
		t.Fatalf("%s = %.10f, want %.10f (eps %g)", what, got, want, eps)
	}
}

// writeAuditFile writes events as v2 audit JSONL (one per line) plus an
// optional trailing raw fragment (partial line).
func writeAuditFile(t *testing.T, path string, events []domain.Event, trailing string) {
	t.Helper()
	var sb strings.Builder
	for _, ev := range events {
		if ev.V == 0 {
			ev.V = 1
		}
		if ev.RunID == "" {
			ev.RunID = "r-sim"
		}
		if ev.Agent == "" {
			ev.Agent = "test"
		}
		raw, err := json.Marshal(ev)
		if err != nil {
			t.Fatal(err)
		}
		sb.Write(raw)
		sb.WriteString("\n")
	}
	if trailing != "" {
		sb.WriteString(trailing)
	}
	if err := os.WriteFile(path, []byte(sb.String()), 0o644); err != nil {
		t.Fatal(err)
	}
}

func readSimAuditEvents(t *testing.T, dir string) []domain.Event {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var out []domain.Event
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".jsonl") {
			continue
		}
		evs, err := LoadAuditJSONL(filepath.Join(dir, e.Name()))
		if err != nil {
			t.Fatalf("parse sim audit %s: %v", e.Name(), err)
		}
		out = append(out, evs...)
	}
	return out
}

func TestCaptureSnapshotConcurrentWAL(t *testing.T) {
	base := t.TempDir()
	auditDir := filepath.Join(base, "audit")
	memDir := filepath.Join(base, "data")
	if err := os.MkdirAll(auditDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(memDir, 0o755); err != nil {
		t.Fatal(err)
	}
	ts := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	writeAuditFile(t, filepath.Join(auditDir, "2026-12-18.jsonl"), []domain.Event{
		{V: 1, TS: ts, RunID: "run-soak", CorrelationID: "c-1", Agent: "bookhub", Type: domain.EvBookRecord, Ticker: "KXA",
			Payload: domain.BookRecordPayload{BookUpdatePayload: domain.BookUpdatePayload{Seq: 1, YesAsk: 0.55, Depth: 10}, Sampler: "forced", CorrelationID: "c-1"}},
		{V: 1, TS: ts.Add(time.Second), RunID: "run-soak", CorrelationID: "c-1", Agent: "executor", Type: domain.EvDecision, Ticker: "KXA",
			Payload: domain.DecisionPayload{Action: "BUY", Side: "yes", Size: 2, MaxPrice: 0.55, BookSeq: 1}},
	}, `{"v":1,"ts":"2026-12-18T10:00:02Z","type":"book.up` /* partial trailing line */)

	// WAL-mode SQLite source with a concurrent writer goroutine.
	memPath := filepath.Join(memDir, "memory.db")
	db, err := sql.Open("sqlite", memPath)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	for _, q := range []string{
		"PRAGMA journal_mode=WAL",
		"CREATE TABLE vector_records(id INTEGER PRIMARY KEY AUTOINCREMENT, domain TEXT)",
		"INSERT INTO vector_records(domain) VALUES ('sports.nfl'), ('weather'), ('politics')",
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("setup %q: %v", q, err)
		}
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var writes atomic.Int64
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := db.Exec("INSERT INTO vector_records(domain) VALUES ('concurrent')"); err == nil {
				writes.Add(1)
			}
			time.Sleep(2 * time.Millisecond)
		}
	}()

	baseline := filepath.Join(base, "baseline.json")
	_ = os.WriteFile(baseline, []byte(`{"source_run_id":"run-baseline","source_commit":"deadbeef"}`), 0o644)
	outDir := filepath.Join(base, "snapshot")
	time.Sleep(10 * time.Millisecond) // let the writer commit some WAL frames

	man, err := CaptureSnapshot(context.Background(), SnapshotOptions{
		FromAuditDir: auditDir, FromMemoryDB: memPath, FromBaseline: baseline, OutDir: outDir,
	})
	close(stop)
	wg.Wait()
	_ = db.Close()

	if err != nil {
		t.Fatalf("CaptureSnapshot: %v", err)
	}
	if man.SchemaVersion != "v2.10" {
		t.Fatalf("SchemaVersion = %q, want v2.10", man.SchemaVersion)
	}
	if !man.DemoOnly {
		t.Fatal("DemoOnly must be true")
	}
	if man.EventCount != 2 { // the partial trailing line is skipped
		t.Fatalf("EventCount = %d, want 2 (partial line skipped)", man.EventCount)
	}
	if len(man.AuditSHA256) != 64 || len(man.MemoryDBSHA256) != 64 {
		t.Fatalf("hashes not populated: audit=%q db=%q", man.AuditSHA256, man.MemoryDBSHA256)
	}
	if man.VectorCount < 3 {
		t.Fatalf("VectorCount = %d, want >= 3", man.VectorCount)
	}
	if man.SourceRunID != "run-soak" {
		t.Fatalf("SourceRunID = %q, want run-soak (audit first event)", man.SourceRunID)
	}
	if man.SourceCommit != "deadbeef" {
		t.Fatalf("SourceCommit = %q, want deadbeef (baseline)", man.SourceCommit)
	}

	// Output DB integrity_check == ok.
	outDB, err := sql.Open("sqlite", filepath.Join(outDir, "memory.db"))
	if err != nil {
		t.Fatal(err)
	}
	var ic string
	if err := outDB.QueryRow("PRAGMA integrity_check").Scan(&ic); err != nil {
		t.Fatal(err)
	}
	_ = outDB.Close()
	if !strings.EqualFold(strings.TrimSpace(ic), "ok") {
		t.Fatalf("integrity_check = %q, want ok", ic)
	}
	// Copied audit has only the valid lines (parseable, 2 events).
	copied, err := LoadAuditJSONL(filepath.Join(outDir, "audit", "2026-12-18.jsonl"))
	if err != nil || len(copied) != 2 {
		t.Fatalf("copied audit = %d events, err=%v", len(copied), err)
	}
	// Manifest exists on disk and round-trips.
	rawMan, err := os.ReadFile(filepath.Join(outDir, "snapshot_manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var diskMan SnapshotManifest
	if err := json.Unmarshal(rawMan, &diskMan); err != nil {
		t.Fatal(err)
	}
	if diskMan.SchemaVersion != "v2.10" || !diskMan.DemoOnly || diskMan.MemoryDBSHA256 != man.MemoryDBSHA256 {
		t.Fatalf("manifest on disk = %+v", diskMan)
	}

	// Path-overlap refusal cases.
	overlaps := []SnapshotOptions{
		{FromAuditDir: auditDir, OutDir: auditDir},                        // OutDir == FromAuditDir
		{FromAuditDir: auditDir, OutDir: filepath.Join(auditDir, "snap")}, // OutDir inside FromAuditDir
		{FromAuditDir: auditDir, OutDir: base},                            // OutDir contains FromAuditDir
		{FromMemoryDB: memPath, OutDir: filepath.Join(memDir, "snap")},    // OutDir inside memory db's dir
		{FromBaseline: baseline, OutDir: filepath.Join(base, "snap2")},    // OutDir inside baseline's dir
	}
	for i, o := range overlaps {
		if _, err := CaptureSnapshot(context.Background(), o); err == nil {
			t.Fatalf("overlap case %d: expected refusal error, got nil (%+v)", i, o)
		}
	}
	// Live default dirs (~/.kalshi/data, ~/.kalshi/logs) refused via HOME.
	fakeHome := t.TempDir()
	t.Setenv("HOME", fakeHome)
	if _, err := CaptureSnapshot(context.Background(), SnapshotOptions{
		FromAuditDir: auditDir, OutDir: filepath.Join(fakeHome, ".kalshi", "data", "snap"),
	}); err == nil {
		t.Fatal("OutDir inside live ~/.kalshi/data must be refused")
	}
}

// --- RunSim offline determinism --------------------------------------------

func simTape(t *testing.T, dir string) {
	t.Helper()
	t0 := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	evs := []domain.Event{
		{V: 1, TS: t0, RunID: "r-sim", CorrelationID: "c-1", Agent: "bookhub", Type: domain.EvBookRecord, Ticker: "KXA",
			Payload: domain.BookRecordPayload{BookUpdatePayload: domain.BookUpdatePayload{Seq: 1, YesAsk: 0.50, Depth: 2}, Sampler: "forced", CorrelationID: "c-1"}},
		// Written OUT OF ORDER (t+1 appears after t+2) to prove strict TS sort.
		{V: 1, TS: t0.Add(2 * time.Second), RunID: "r-sim", CorrelationID: "c-1", Agent: "executor", Type: domain.EvDecision, Ticker: "KXA",
			Payload: domain.DecisionPayload{Action: "BUY", Side: "yes", Size: 3, MaxPrice: 0.55, GateFail: 0, Reason: "approved", BookSeq: 1}},
		{V: 1, TS: t0.Add(3 * time.Second), RunID: "r-sim", CorrelationID: "c-2", Agent: "bookhub", Type: domain.EvBookRecord, Ticker: "KXA",
			Payload: domain.BookRecordPayload{BookUpdatePayload: domain.BookUpdatePayload{Seq: 2, YesAsk: 0.55, Depth: 2}, Sampler: "periodic", CorrelationID: "c-2"}},
		{V: 1, TS: t0.Add(time.Second), RunID: "r-sim", CorrelationID: "c-1", Agent: "underwriter", Type: domain.EvUnderwritePlan, Ticker: "KXA",
			Payload: domain.UnderwritePlanPayload{Approved: true, MaxContracts: 10, MaxPrice: 0.55, MinEdge: 0.02, Veto: "none", Reason: "ok"}},
		{V: 1, TS: t0.Add(4 * time.Second), RunID: "r-sim", CorrelationID: "c-3", Agent: "executor", Type: domain.EvDecision, Ticker: "KXB",
			Payload: domain.DecisionPayload{Action: "SKIP", Reason: "net edge below floor", GateFail: 5}},
		{V: 1, TS: t0.Add(5 * time.Second), RunID: "r-sim", CorrelationID: "c-4", Agent: "underwriter", Type: domain.EvUnderwritePlan, Ticker: "KXA",
			Payload: domain.UnderwritePlanPayload{Approved: false, Veto: "thin_edge", Reason: "edge below floor"}},
		{V: 1, TS: t0.Add(6 * time.Second), RunID: "r-sim", CorrelationID: "c-2", Agent: "executor", Type: domain.EvExitDecision, Ticker: "KXA",
			Payload: domain.ExitDecisionPayload{Action: "MARKET", Reason: "take_profit", BookSeq: 2}},
		{V: 1, TS: t0.Add(7 * time.Second), RunID: "r-sim", CorrelationID: "c-5", Agent: "executor", Type: domain.EvSettle, Ticker: "KXA",
			Payload: domain.SettlePayload{Outcome: "yes", Revenue: 2, Fees: 0.01, Pnl: 0.9}},
	}
	writeAuditFile(t, filepath.Join(dir, "2026-12-18.jsonl"), evs, "")
}

func TestRunSimOfflineDeterministicHash(t *testing.T) {
	base := t.TempDir()
	auditDir := filepath.Join(base, "audit")
	if err := os.MkdirAll(auditDir, 0o755); err != nil {
		t.Fatal(err)
	}
	simTape(t, auditDir)

	// Offline must NEVER call EvalHook / make network calls.
	var evalCalls atomic.Int64
	evalHook := func(ctx context.Context, ev domain.Event) (float64, error) {
		evalCalls.Add(1)
		return 0.01, nil
	}
	var seen atomic.Int64

	cfg := SimConfig{
		Mode: SimModeOffline, AuditDir: auditDir, EnableWeb: false,
		EvalHook: evalHook,
		OnEvent:  func(domain.Event) { seen.Add(1) },
	}
	r1, err := RunSim(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	r2, err := RunSim(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if len(r1.SimHash) != 64 || r1.SimHash != r2.SimHash {
		t.Fatalf("SimHash not deterministic: %q vs %q", r1.SimHash, r2.SimHash)
	}
	if evalCalls.Load() != 0 {
		t.Fatalf("offline mode called EvalHook %d times (must be zero network/paid calls)", evalCalls.Load())
	}
	if r1.EventsReplayed != 8 {
		t.Fatalf("EventsReplayed = %d, want 8", r1.EventsReplayed)
	}
	if seen.Load() != 2*8 {
		t.Fatalf("OnEvent calls = %d, want 16 (2 runs x 8)", seen.Load())
	}
	if r1.Buys != 1 {
		t.Fatalf("Buys = %d, want 1 (only the approved BUY)", r1.Buys)
	}
	if r1.Fills < 3 {
		t.Fatalf("Fills = %d, want >= 3 (partial depth fills + rest cross + exit fill)", r1.Fills)
	}
	if r1.SimFeesUSD <= 0 || r1.SimPnLUSD <= 0 {
		t.Fatalf("expected positive fees and PnL: pnl=%v fees=%v", r1.SimPnLUSD, r1.SimFeesUSD)
	}
	if r1.GateRejectsByGate[5] != 1 {
		t.Fatalf("GateRejectsByGate = %v, want gate 5 -> 1", r1.GateRejectsByGate)
	}
	if r1.UWVetoesByReason["thin_edge"] != 1 {
		t.Fatalf("UWVetoesByReason = %v, want thin_edge -> 1", r1.UWVetoesByReason)
	}

	// MaxEvents slicing.
	rMax, err := RunSim(context.Background(), SimConfig{Mode: SimModeOffline, AuditDir: auditDir, MaxEvents: 3})
	if err != nil {
		t.Fatal(err)
	}
	if rMax.EventsReplayed != 3 || rMax.SimHash == r1.SimHash {
		t.Fatalf("MaxEvents=3: replayed=%d hashSame=%v", rMax.EventsReplayed, rMax.SimHash == r1.SimHash)
	}
	// From / To window slicing.
	t0 := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	rTo, err := RunSim(context.Background(), SimConfig{Mode: SimModeOffline, AuditDir: auditDir, To: t0.Add(2 * time.Second)})
	if err != nil {
		t.Fatal(err)
	}
	if rTo.EventsReplayed != 3 { // t0, t+1, t+2
		t.Fatalf("To=t+2 replayed = %d, want 3", rTo.EventsReplayed)
	}
	rFrom, err := RunSim(context.Background(), SimConfig{Mode: SimModeOffline, AuditDir: auditDir, From: t0.Add(5 * time.Second)})
	if err != nil {
		t.Fatal(err)
	}
	if rFrom.EventsReplayed != 3 { // t+5, t+6, t+7
		t.Fatalf("From=t+5 replayed = %d, want 3", rFrom.EventsReplayed)
	}
	if rFrom.SimHash == r1.SimHash || rTo.SimHash == r1.SimHash {
		t.Fatal("sliced runs must have different SimHashes")
	}

	// Isolated SimAuditDir gets sim.started + sim.summary (and NOT AuditDir).
	simDir := filepath.Join(base, "sim-audit")
	rr, err := RunSim(context.Background(), SimConfig{Mode: SimModeOffline, AuditDir: auditDir, SimAuditDir: simDir})
	if err != nil {
		t.Fatal(err)
	}
	simEvs := readSimAuditEvents(t, simDir)
	var started, summary bool
	for _, ev := range simEvs {
		if ev.Type == domain.EvSimStarted {
			started = true
			if p, ok := ev.Payload.(domain.SimStartedPayload); ok {
				if p.Mode != "offline" || !p.DemoOnly || p.SnapshotSHA256 == "" {
					t.Fatalf("sim.started payload = %+v", p)
				}
			}
		}
		if ev.Type == domain.EvSimSummary {
			summary = true
			raw, _ := json.Marshal(ev.Payload)
			var p domain.SimSummaryPayload
			_ = json.Unmarshal(raw, &p)
			if p.SimHash != rr.SimHash || p.EventsReplayed != 8 || p.Buys != 1 || p.Fills != rr.Fills {
				t.Fatalf("sim.summary payload = %+v (hash %s)", p, rr.SimHash)
			}
		}
	}
	if !started || !summary {
		t.Fatalf("sim audit missing started=%v summary=%v", started, summary)
	}
	// The SOURCE AuditDir must never receive sim events.
	srcEvs := readSimAuditEvents(t, auditDir)
	for _, ev := range srcEvs {
		if ev.Type == domain.EvSimStarted || ev.Type == domain.EvSimSummary || ev.Type == domain.EvSimBudgetReached {
			t.Fatalf("sim event leaked into source AuditDir: %s", ev.Type)
		}
	}
	// SimAuditDir overlapping AuditDir is refused.
	if _, err := RunSim(context.Background(), SimConfig{Mode: SimModeOffline, AuditDir: auditDir, SimAuditDir: auditDir}); err == nil {
		t.Fatal("SimAuditDir == AuditDir must be refused")
	}
}

// --- PaperBookSim ----------------------------------------------------------

func TestPaperBookSimPartialFillAndFees(t *testing.T) {
	t0 := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	sim := NewPaperBookSim(1) // 1 cent slippage

	// Depth 2 at ask 0.50: a 5-contract buy fills only 2 at 0.51 (ask+slip),
	// leaving 3 resting.
	sim.SetBook(t0, "KXA", SimBook{YesBid: 0.45, YesAsk: 0.50, Depth: 2, Seq: 1})
	f := sim.SubmitBuy(t0, "KXA", 5, 0.55, "c-1", 1)
	if len(f) != 1 || f[0].Count != 2 || math.Abs(f[0].Price-0.51) > 1e-9 {
		t.Fatalf("partial buy fill = %+v (want 2 @ 0.51)", f)
	}
	// fee = ceil(700*2*0.51*0.49)/1e4 = ceil(349.86)/1e4 = 0.035
	approx(t, f[0].Fee, 0.035, 1e-9, "partial buy fee")
	approx(t, f[0].Slippage, 0.01, 1e-9, "partial buy slippage")
	if pos := sim.Position("KXA"); pos.Count != 2 || math.Abs(pos.EntryAvg-0.51) > 1e-9 {
		t.Fatalf("position after partial = %+v", pos)
	}
	rest := sim.RestingOrders()
	if len(rest) != 1 || rest[0].Remaining != 3 || rest[0].LimitPrice != 0.55 {
		t.Fatalf("resting = %+v, want 1 order remaining 3 @ 0.55", rest)
	}

	// Later book.update crosses the resting remainder: depth 2 @ ask 0.54
	// fills 2 at min(0.54+0.01, 0.55) = 0.55.
	crossed := sim.SetBook(t0.Add(time.Second), "KXA", SimBook{YesBid: 0.50, YesAsk: 0.54, Depth: 2, Seq: 2})
	if len(crossed) != 1 || crossed[0].Count != 2 || !crossed[0].FromRest || math.Abs(crossed[0].Price-0.55) > 1e-9 {
		t.Fatalf("resting cross = %+v (want 2 @ 0.55 from rest)", crossed)
	}
	// fee = ceil(700*2*0.55*0.45)/1e4 = ceil(346.5)/1e4 = 0.0347
	approx(t, crossed[0].Fee, 0.0347, 1e-9, "cross fee")
	if pos := sim.Position("KXA"); pos.Count != 4 {
		t.Fatalf("position after cross = %+v, want count 4", pos)
	}
	// Final remainder fills 1 @ ask 0.55 (+slip capped at limit 0.55).
	last := sim.SetBook(t0.Add(2*time.Second), "KXA", SimBook{YesBid: 0.50, YesAsk: 0.55, Depth: 10, Seq: 3})
	if len(last) != 1 || last[0].Count != 1 || math.Abs(last[0].Price-0.55) > 1e-9 {
		t.Fatalf("final rest fill = %+v", last)
	}
	pos := sim.Position("KXA")
	if pos.Count != 5 {
		t.Fatalf("position count = %v, want 5", pos.Count)
	}
	// avg = (2*0.51 + 2*0.55 + 1*0.55)/5 = 0.534
	approx(t, pos.EntryAvg, 0.534, 1e-9, "entry avg")
	approx(t, sim.PeakExposureUSD(), 2.67, 1e-9, "peak exposure")

	// Zero depth = zero liquidity: never fills.
	sim.SetBook(t0.Add(3*time.Second), "KXA", SimBook{YesBid: 0.40, YesAsk: 0.40, Depth: 0, Seq: 4})
	if got := sim.SubmitBuy(t0.Add(3*time.Second), "KXA", 1, 0.50, "c-zero", 4); len(got) != 0 {
		t.Fatalf("zero-depth book filled: %+v", got)
	}

	// Exit at bid 0.60 (slip 1c -> 0.59), depth 10: realize (0.59-0.534)*5.
	sim.SetBook(t0.Add(4*time.Second), "KXA", SimBook{YesBid: 0.60, YesAsk: 0.62, Depth: 10, Seq: 5})
	ex := sim.SubmitSell(t0.Add(4*time.Second), "KXA", 5, 0.57, "c-2", 5)
	if len(ex) != 1 || ex[0].Count != 5 || math.Abs(ex[0].Price-0.59) > 1e-9 {
		t.Fatalf("exit fill = %+v (want 5 @ 0.59)", ex)
	}
	// sell fee = ceil(700*5*0.59*0.41)/1e4 = ceil(846.65)/1e4 = 0.0847
	approx(t, ex[0].Fee, 0.0847, 1e-9, "sell fee")
	approx(t, sim.SimPnL(), (0.59-0.534)*5, 1e-9, "realized PnL")
	approx(t, sim.SimFees(), 0.035+0.0347+0.0174+0.0847, 1e-9, "total fees")
	approx(t, sim.NetPnL(), (0.59-0.534)*5-(0.035+0.0347+0.0174+0.0847), 1e-9, "net PnL")
	if pos := sim.Position("KXA"); pos.Count != 0 {
		t.Fatalf("position not closed: %+v", pos)
	}

	// Drawdown: buy at 0.61 then sell at 0.39 -> negative net equity drop.
	sim2 := NewPaperBookSim(1)
	sim2.SetBook(t0, "KXB", SimBook{YesBid: 0.60, YesAsk: 0.60, Depth: 10, Seq: 1})
	sim2.SubmitBuy(t0, "KXB", 1, 0.65, "c-1", 1) // fills @ 0.61
	sim2.SetBook(t0.Add(time.Second), "KXB", SimBook{YesBid: 0.40, YesAsk: 0.42, Depth: 10, Seq: 2})
	sim2.SubmitSell(t0.Add(time.Second), "KXB", 1, 0, "c-2", 2) // fills @ 0.39
	if dd := sim2.MaxDrawdownUSD(); dd < 0.21 {
		t.Fatalf("MaxDrawdown = %v, want >= ~0.22 (0.61->0.39 + fees)", dd)
	}
	if sim2.SimPnL() >= 0 {
		t.Fatalf("expected a losing trade: pnl=%v", sim2.SimPnL())
	}

	// Settlement accounting: 2 YES @ 0.51 settle at outcome 1 -> (1-0.51)*2.
	sim3 := NewPaperBookSim(1)
	sim3.SetBook(t0, "KXC", SimBook{YesBid: 0.50, YesAsk: 0.50, Depth: 10, Seq: 1})
	sim3.SubmitBuy(t0, "KXC", 2, 0.55, "c-1", 1)
	pnl := sim3.Settle(t0.Add(time.Hour), "KXC", 1.0)
	approx(t, pnl, (1.0-0.51)*2, 1e-9, "settle pnl")
	approx(t, sim3.SimPnL(), (1.0-0.51)*2, 1e-9, "settle realized pnl")
}

// --- Budget ceiling --------------------------------------------------------

func TestRunSimBudgetCeiling(t *testing.T) {
	base := t.TempDir()
	auditDir := filepath.Join(base, "audit")
	if err := os.MkdirAll(auditDir, 0o755); err != nil {
		t.Fatal(err)
	}
	// 5-event tape (book + 4 decisions).
	t0 := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	evs := []domain.Event{
		{V: 1, TS: t0, RunID: "r-sim", CorrelationID: "c-0", Agent: "bookhub", Type: domain.EvBookRecord, Ticker: "KXA",
			Payload: domain.BookRecordPayload{BookUpdatePayload: domain.BookUpdatePayload{Seq: 1, YesAsk: 0.50, Depth: 10}, Sampler: "forced"}},
	}
	for i := 1; i <= 4; i++ {
		evs = append(evs, domain.Event{
			V: 1, TS: t0.Add(time.Duration(i) * time.Second), RunID: "r-sim", CorrelationID: fmt.Sprintf("c-%d", i),
			Agent: "executor", Type: domain.EvDecision, Ticker: "KXA",
			Payload: domain.DecisionPayload{Action: "BUY", Side: "yes", Size: 1, MaxPrice: 0.55, BookSeq: 1},
		})
	}
	writeAuditFile(t, filepath.Join(auditDir, "2026-12-18.jsonl"), evs, "")

	simDir := filepath.Join(base, "sim-audit")
	var calls atomic.Int64
	cfg := SimConfig{
		Mode: SimModeLiveLLM, AuditDir: auditDir, SimAuditDir: simDir,
		BudgetUSD: 0.10, SlippageCents: 1,
		EvalHook: func(ctx context.Context, ev domain.Event) (float64, error) {
			calls.Add(1)
			return 0.04, nil
		},
	}
	rep, err := RunSim(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	// spent: 0.04, 0.08, 0.12 (>= 0.10 -> breach) -> exactly 3 paid calls.
	if calls.Load() != 3 {
		t.Fatalf("paid eval calls = %d, want 3 (stopped immediately at the ceiling)", calls.Load())
	}
	if !rep.BudgetReached {
		t.Fatal("BudgetReached must be true")
	}
	approx(t, rep.BudgetSpentUSD, 0.12, 1e-9, "budget spent")
	// Replay itself continues (all 5 events processed) without further paid calls.
	if rep.EventsReplayed != 5 {
		t.Fatalf("EventsReplayed = %d, want 5", rep.EventsReplayed)
	}

	simEvs := readSimAuditEvents(t, simDir)
	budgetEvents := 0
	var bp domain.SimBudgetReachedPayload
	for _, ev := range simEvs {
		if ev.Type == domain.EvSimBudgetReached {
			budgetEvents++
			raw, _ := json.Marshal(ev.Payload)
			_ = json.Unmarshal(raw, &bp)
		}
	}
	if budgetEvents != 1 {
		t.Fatalf("sim.budget_reached emissions = %d, want exactly 1", budgetEvents)
	}
	approx(t, bp.BudgetUSD, 0.10, 1e-9, "budget_reached.BudgetUSD")
	approx(t, bp.SpentUSD, 0.12, 1e-9, "budget_reached.SpentUSD")
	if bp.EventsReplayed != 3 {
		t.Fatalf("budget_reached.EventsReplayed = %d, want 3", bp.EventsReplayed)
	}

	// Under-budget run: all 5 paid calls, no breach event.
	var calls2 atomic.Int64
	simDir2 := filepath.Join(base, "sim-audit2")
	rep2, err := RunSim(context.Background(), SimConfig{
		Mode: SimModeLiveAll, AuditDir: auditDir, SimAuditDir: simDir2,
		BudgetUSD: 1.00, EnableWeb: true,
		EvalHook: func(ctx context.Context, ev domain.Event) (float64, error) {
			calls2.Add(1)
			return 0.04, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if calls2.Load() != 5 || rep2.BudgetReached {
		t.Fatalf("under-budget run: calls=%d reached=%v, want 5/false", calls2.Load(), rep2.BudgetReached)
	}
	for _, ev := range readSimAuditEvents(t, simDir2) {
		if ev.Type == domain.EvSimBudgetReached {
			t.Fatal("unexpected sim.budget_reached under budget")
		}
	}
}
