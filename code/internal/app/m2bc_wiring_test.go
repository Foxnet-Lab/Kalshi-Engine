package app

// M2BC-SPEC §3/§4.2 wiring: copilot injection visible to the next research
// ContextBundle (§17.4), and StartMemory/StartCopilot end-to-end.

import (
	"context"
	"strings"
	"testing"
	"time"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/copilot"
	"kalshi-v2/internal/domain"
	"kalshi-v2/internal/embed"
	"kalshi-v2/internal/exchange"
	"kalshi-v2/internal/memory"
	"kalshi-v2/internal/research"
)

// §17.4: an operator fact injected via the copilot is immediately visible to
// the NEXT research context bundle (point-in-time via the memory provider).
func TestCopilotInjectVisibleToNextContextBundle(t *testing.T) {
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

	cop := copilot.New(copilot.Config{Bus: bus, Store: s, Gov: fakeZeroGate{},
		Policy: copilot.Policy{AllowSocket: true, AllowInject: true, AllowDirectives: true}})
	if _, err := cop.Inject(context.Background(), "sports.nfl", "team", "saints",
		"lineup", map[string]any{"text": "kamara active"}, "lineup"); err != nil {
		t.Fatal(err)
	}

	prov := NewMemoryProvider(s, func(string) string { return "sports.nfl" })
	// The fixed research clock must be AFTER the injection time so the fact is
	// visible at the query instant (I9 no-lookahead is deterministic here).
	fixed := time.Now().UTC().Add(time.Hour)
	pipe := research.NewPipeline(research.PipeOptions{Bus: bus, Mem: prov}).WithClock(func() time.Time { return fixed })

	// A deterministic domain still assembles context BEFORE the rule solver:
	// the injected fact must land in the fingerprint (nil-safe elsewhere).
	bid := 0.60
	sig, _, err := pipe.Research(context.Background(),
		domain.Market{Ticker: "KXMATH-1", Category: "Math", Status: "active", CloseAt: fixed.Add(2 * time.Hour), Rules: "1+1=2"},
		domain.Book{YesBid: &bid, YesAsk: 0.65}, "c-1")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(sig.ContextFingerprint, "fact:lineup") {
		t.Fatalf("copilot injection not visible to ContextBundle: %q", sig.ContextFingerprint)
	}
	if !strings.Contains(sig.ContextFingerprint, "kamara") {
		t.Fatalf("injection detail missing from fingerprint: %q", sig.ContextFingerprint)
	}
}

// fakeZeroGate: P4 reads always allowed (level NOMINAL).
type fakeZeroGate struct{}

func (fakeZeroGate) Level() exchange.ChokeLevel { return exchange.Nominal }
func (fakeZeroGate) Acquire(context.Context, exchange.GovClass, bool, int) (time.Duration, error) {
	return 0, nil
}

// StartMemory/StartCopilot end-to-end: the durable embedder captures an
// EvBookRecord into memory.db and the copilot socket answers.
func TestStartMemoryAndCopilotWiring(t *testing.T) {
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

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	emb := embed.NewEmbedder(bus, s, nil)
	StartMemory(ctx, bus, s, emb)

	bid := 0.62
	ev := domain.Event{V: 1, TS: time.Now().UTC(), Agent: "bookhub", Type: domain.EvBookRecord, Ticker: "KXA",
		Payload: domain.BookRecordPayload{BookUpdatePayload: domain.BookUpdatePayload{Seq: 1, YesBid: &bid, YesAsk: 0.63, Depth: 10}}}
	if err := bus.Publish(ev); err != nil {
		t.Fatal(err)
	}

	// The durable embedder persisted it (poll).
	deadline := time.Now().Add(3 * time.Second)
	persisted := 0
	for time.Now().Before(deadline) {
		rows, _ := s.MarketRecords("KXA", time.Now().UTC().Add(time.Minute), 5)
		persisted = len(rows)
		if persisted >= 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if persisted != 1 {
		t.Fatalf("durable embedder captured %d records, want 1", persisted)
	}

	// Copilot socket serves (memory plane wired).
	cop := copilot.New(copilot.Config{Bus: bus, Store: s, Gov: fakeZeroGate{},
		Policy: copilot.Policy{AllowSocket: true, AllowInject: true, AllowDirectives: true}})
	sock := dir + "/copilot.sock"
	rt, err := StartCopilot(ctx, cop, sock)
	if err != nil {
		t.Fatal(err)
	}
	if rt.Cop == nil {
		t.Fatal("copilot runtime not wired")
	}
	cl, err := copilot.Dial(sock)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	r, err := cl.Send(copilot.Msg{Kind: "inform", Text: "inform:sports.nfl"})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(r.Text, "P4") && !strings.Contains(r.Text, "No memory facts") && !strings.Contains(r.Text, "fact ") && !strings.Contains(r.Text, "analog") && r.Text == "" {
		t.Fatalf("empty copilot answer: %q", r.Text)
	}
}
