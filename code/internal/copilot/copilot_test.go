package copilot

// M2BC-SPEC §4.2: socket round-trip (inform / inject / directive status
// lifecycle persisted in copilot_actions), and P4 reads pausing at Economy.

import (
	"context"
	"net"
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

func waitSocket(t *testing.T, path string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := net.Dial("unix", path); err == nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("copilot socket never came up")
}

// fakeGate is a deterministic p4gate (P4 reads pause at Economy+).
type fakeGate struct {
	level exchange.ChokeLevel
}

func (f fakeGate) Level() exchange.ChokeLevel { return f.level }
func (f fakeGate) Acquire(context.Context, exchange.GovClass, bool, int) (time.Duration, error) {
	if f.level >= exchange.Economy {
		return 0, context.Canceled
	}
	return 0, nil
}

func TestSocketRoundTripInformInjectDirective(t *testing.T) {
	dir := t.TempDir()
	s := mustStore(t)
	bus, err := audit.NewBus(dir, "r")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = bus.Close() }()
	cop := New(Config{Bus: bus, Store: s, Gov: fakeGate{level: exchange.Nominal}})
	sock := filepath.Join(dir, "copilot.sock")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = cop.Serve(ctx, sock) }()
	waitSocket(t, sock)

	cl, err := Dial(sock)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()

	// inform with an empty store: a grounded no-answer.
	r, err := cl.Send(Msg{Kind: "inform", Text: "sports.nfl injury report?"})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(r.Text, "No memory facts") {
		t.Fatalf("inform(empty) = %q", r.Text)
	}

	// inject an operator fact (§17.4).
	r, err = cl.Send(Msg{Kind: "inject", Domain: "sports.nfl", EntityType: "player",
		EntityID: "kamara", FactKind: "injury", Payload: map[string]any{"text": "ankle"}, Note: "ankle"})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(r.Text, "injected fact") {
		t.Fatalf("inject = %q", r.Text)
	}

	// inform again — the injection is visible.
	r, err = cl.Send(Msg{Kind: "inform", Text: "inform:sports.nfl"})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(r.Text, "injury") || !strings.Contains(r.Text, "ankle") {
		t.Fatalf("injection not visible to inform: %q", r.Text)
	}

	// directive proposal + affirmed transition (§17.5, append-only statuses).
	r, err = cl.Send(Msg{Kind: "directive", Directive: domain.DirectivePayload{
		Scope: "risk", Action: "halt", RequestID: "dir-1", RequestedBy: "op", Status: "proposed"}})
	if err != nil || !strings.Contains(r.Text, "dir-1") {
		t.Fatalf("directive propose = %q err=%v", r.Text, err)
	}
	r, err = cl.Send(Msg{Kind: "directive", Directive: domain.DirectivePayload{
		RequestID: "dir-1", Status: "affirmed"}})
	if err != nil || !strings.Contains(r.Text, "affirmed") {
		t.Fatalf("directive affirm = %q err=%v", r.Text, err)
	}

	// Everything persisted in copilot_actions.
	actions, err := s.CopilotActions(50)
	if err != nil {
		t.Fatal(err)
	}
	kinds := map[string]int{}
	for _, a := range actions {
		kinds[a.Kind]++
	}
	for _, want := range []string{"request.inform", "request.inject", "directive.proposed", "directive.affirmed"} {
		if kinds[want] == 0 {
			t.Fatalf("copilot_actions missing %q: %+v", want, kinds)
		}
	}
}

// §12.10: P4 reads pause at Economy choke — memory-less inform degrades
// gracefully instead of attempting the exchange.
func TestInformP4PausedAtEconomy(t *testing.T) {
	s := mustStore(t)
	bus, _ := audit.NewBus(t.TempDir(), "r")
	defer func() { _ = bus.Close() }()
	cop := New(Config{Bus: bus, Store: s, Gov: fakeGate{level: exchange.Economy}})

	answer, err := cop.Inform(context.Background(), "inform:what is the weather in miami?", "tui")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(answer, "P4 reads paused") {
		t.Fatalf("economy inform = %q, want P4-pause note", answer)
	}
}
