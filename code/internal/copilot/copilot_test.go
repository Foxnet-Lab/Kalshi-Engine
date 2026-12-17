package copilot

// M2BC-HOTFIX-1 §2: two-phase directive protocol (propose -> affirm with lazy
// TTL) + the five §17.7 scenarios (dormancy, read-only, injection gate,
// gate-integrity, audit) — M2BC-AUD-02.

import (
	"context"
	"net"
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

func openPolicy() Policy {
	return Policy{AllowSocket: true, AllowInject: true, AllowDirectives: true, ProposeTTL: time.Minute}
}

// Two-phase round trip over the socket: propose -> affirm (Effective) with the
// append-only proposal_status transitions persisted in copilot_actions.
func TestSocketRoundTripTwoPhaseDirective(t *testing.T) {
	dir := t.TempDir()
	s := mustStore(t)
	bus, _ := audit.NewBus(dir, "r")
	defer func() { _ = bus.Close() }()
	cop := New(Config{Bus: bus, Store: s, Gov: fakeGate{level: exchange.Nominal}, Policy: openPolicy()})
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

	// inform with an empty store: grounded no-answer.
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
	if err != nil || !strings.Contains(r.Text, "injected fact") {
		t.Fatalf("inject = %q err=%v", r.Text, err)
	}
	// inform again — the injection is visible.
	r, err = cl.Send(Msg{Kind: "inform", Text: "inform:sports.nfl"})
	if err != nil || !strings.Contains(r.Text, "ankle") {
		t.Fatalf("injection not visible: %q err=%v", r.Text, err)
	}

	// Two-phase: propose then affirm (both over the socket).
	proposal := domain.DirectivePayload{Scope: "risk", Action: "halt", RequestID: "dir-1", RequestedBy: "op"}
	r, err = cl.Send(Msg{Kind: "directive", Directive: proposal})
	if err != nil || !strings.Contains(r.Text, "proposed") {
		t.Fatalf("directive propose = %q err=%v", r.Text, err)
	}
	r, err = cl.Send(Msg{Kind: "affirm", ActionID: "dir-1"})
	if err != nil || !strings.Contains(r.Text, "affirmed") {
		t.Fatalf("directive affirm = %q err=%v", r.Text, err)
	}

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

// §17.7-1 dormancy: with AllowSocket=false the copilot never binds a socket.
func TestDormancyNoSocket(t *testing.T) {
	s := mustStore(t)
	bus, _ := audit.NewBus(t.TempDir(), "r")
	defer func() { _ = bus.Close() }()
	cop := New(Config{Bus: bus, Store: s, Policy: Policy{}}) // everything off
	if _, err := cop.Listen(filepath.Join(t.TempDir(), "nope.sock")); err == nil {
		t.Fatal("socket bound despite AllowSocket=false (dormancy violated)")
	}
}

// §17.7-2 read-only / §17.7-3 injection gate: policy-gated actions are
// rejected engine-wide (TUI and socket share the gate).
func TestReadOnlyAndInjectionGated(t *testing.T) {
	s := mustStore(t)
	bus, _ := audit.NewBus(t.TempDir(), "r")
	defer func() { _ = bus.Close() }()
	// read-only: inform allowed, inject + directives gated.
	cop := New(Config{Bus: bus, Store: s, Policy: Policy{AllowSocket: true}})
	if _, err := cop.Inform(context.Background(), "inform:nfl", "tui"); err != nil {
		t.Fatalf("read-only inform rejected: %v", err)
	}
	if _, err := cop.Inject(context.Background(), "sports.nfl", "player", "kamara", "injury", nil, "x"); err != ErrGateClosed {
		t.Fatalf("inject not gated: %v", err)
	}
	if err := cop.Directive(context.Background(), domain.DirectivePayload{Scope: "risk", Action: "halt"}); err != ErrGateClosed {
		t.Fatalf("directive not gated: %v", err)
	}
	// injection gate only.
	cop2 := New(Config{Bus: bus, Store: s, Policy: Policy{AllowSocket: true, AllowDirectives: true}})
	if _, err := cop2.Inject(context.Background(), "sports.nfl", "player", "kamara", "injury", nil, "x"); err != ErrGateClosed {
		t.Fatalf("inject not gated when AllowInject=false: %v", err)
	}
}

// §17.7-4 gate-integrity + §17.7-5 audit: gated rejections are recorded
// (copilot_actions) and emitted on the bus — never silent.
func TestGateIntegrityAndAudit(t *testing.T) {
	s := mustStore(t)
	bus, _ := audit.NewBus(t.TempDir(), "r")
	defer func() { _ = bus.Close() }()
	sub := bus.Subscribe(audit.Lossy, 32)
	cop := New(Config{Bus: bus, Store: s, Policy: Policy{AllowSocket: true}}) // directives gated

	if err := cop.Directive(context.Background(), domain.DirectivePayload{Scope: "risk", Action: "halt"}); err != ErrGateClosed {
		t.Fatal("directive should be gated")
	}
	actions, _ := s.CopilotActions(20)
	sawGated := false
	for _, a := range actions {
		if a.Kind == "gated.directive" {
			sawGated = true
		}
	}
	if !sawGated {
		t.Fatalf("gated rejection not persisted: %+v", actions)
	}
	deadline := time.Now().Add(500 * time.Millisecond)
	sawAction := false
	for time.Now().Before(deadline) {
		select {
		case ev := <-sub:
			if ev.Type == domain.EvCopilotAction {
				if p, ok := ev.Payload.(domain.CopilotActionPayload); ok && p.Kind == "gated.directive" {
					sawAction = true
				}
			}
		default:
			time.Sleep(5 * time.Millisecond)
		}
	}
	if !sawAction {
		t.Fatal("gated rejection not emitted on the bus (audit)")
	}
}

// Lazy TTL: affirm after the ProposeTTL window expires the proposal (no timers
// inside copilot — evaluated at affirm time).
func TestDirectiveAffirmLazyTTL(t *testing.T) {
	s := mustStore(t)
	bus, _ := audit.NewBus(t.TempDir(), "r")
	defer func() { _ = bus.Close() }()
	cop := New(Config{Bus: bus, Store: s, Policy: Policy{AllowDirectives: true, ProposeTTL: 20 * time.Millisecond}})
	if err := cop.Directive(context.Background(), domain.DirectivePayload{Scope: "risk", Action: "halt", RequestID: "dir-ttl"}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(60 * time.Millisecond) // pass the TTL — NO timers inside the copilot
	if _, err := cop.Affirm(context.Background(), "dir-ttl"); err != ErrDirectiveExpired {
		t.Fatalf("affirm past TTL = %v, want ErrDirectiveExpired", err)
	}
	actions, _ := s.CopilotActionsByKind("directive.expired", 5)
	if len(actions) == 0 {
		t.Fatal("expired transition not persisted")
	}
}

// --confirm over the socket hard-fails with ErrSocketUnreachable when the
// engine socket is not reachable.
func TestConfirmSocketUnreachable(t *testing.T) {
	if _, err := Dial(filepath.Join(t.TempDir(), "absent.sock")); err == nil {
		t.Fatal("dial of absent socket should fail")
	}
	// The named capability is validated at the main level — here we assert the
	// socket 0600 mode from a real bind.
	dir := t.TempDir()
	s := mustStore(t)
	bus, _ := audit.NewBus(dir, "r")
	defer func() { _ = bus.Close() }()
	cop := New(Config{Bus: bus, Store: s, Policy: Policy{AllowSocket: true, AllowDirectives: true}})
	sock := filepath.Join(dir, "s.sock")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = cop.Serve(ctx, sock) }()
	waitSocket(t, sock)
	fi, err := os.Stat(sock)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Fatalf("socket mode = %o, want 0600 (M2BC-AUD-02)", fi.Mode().Perm())
	}
}

// M2BC-AUD-07: Affirm preserves the proposal's Scope/Action/Args on the
// affirmed directive + EvDirective, forces Status/Effective, and rejects a
// second affirm for the same action id.
func TestAffirmPreservesDirectiveAndRejectsDouble(t *testing.T) {
	s := mustStore(t)
	bus, _ := audit.NewBus(t.TempDir(), "r")
	defer func() { _ = bus.Close() }()
	sub := bus.Subscribe(audit.Lossy, 64)
	cop := New(Config{Bus: bus, Store: s, Policy: Policy{AllowDirectives: true, ProposeTTL: time.Minute}})

	d := domain.DirectivePayload{RequestID: "dir-9", Scope: "risk", Action: "halt",
		Args: map[string]any{"reason": "gap-widened"}, RequestedBy: "operator.cli"}
	if err := cop.Directive(context.Background(), d); err != nil {
		t.Fatal(err)
	}
	aff, err := cop.Affirm(context.Background(), "dir-9")
	if err != nil {
		t.Fatal(err)
	}
	if aff.Scope != "risk" || aff.Action != "halt" || aff.Status != "affirmed" || !aff.Effective {
		t.Fatalf("affirmed directive lost Scope/Action/Status/Effective: %+v", aff)
	}
	if aff.Args == nil || aff.Args["reason"] != "gap-widened" {
		t.Fatalf("affirmed directive lost Args: %+v", aff.Args)
	}
	// EvDirective on the bus carries the preserved payload.
	deadline := time.Now().Add(500 * time.Millisecond)
	sawPreserved := false
	for time.Now().Before(deadline) {
		select {
		case ev := <-sub:
			if ev.Type == domain.EvDirective {
				if p, ok := ev.Payload.(domain.DirectivePayload); ok && p.RequestID == "dir-9" && p.Action == "halt" && p.Args["reason"] == "gap-widened" {
					sawPreserved = true
				}
			}
		default:
			time.Sleep(5 * time.Millisecond)
		}
	}
	if !sawPreserved {
		t.Fatal("EvDirective did not preserve Scope/Action/Args (audit)")
	}
	// Double-affirm rejected.
	if _, err := cop.Affirm(context.Background(), "dir-9"); err == nil {
		t.Fatal("second affirm accepted (double-affirm must fail)")
	}
	// Unknown action id.
	if _, err := cop.Affirm(context.Background(), "dir-ghost"); err != ErrUnknownDirective {
		t.Fatalf("unknown affirm = %v, want ErrUnknownDirective", err)
	}
}

// M2BC-AUD-07: a one-shot ask -> confirm round trip works over the LIVE Unix
// socket with no --m1/engine plumbing on the client side (the CLI dials this
// same socket).
func TestAskThenConfirmOverSocketNoEngine(t *testing.T) {
	dir := t.TempDir()
	s := mustStore(t)
	bus, _ := audit.NewBus(dir, "r")
	defer func() { _ = bus.Close() }()
	cop := New(Config{Bus: bus, Store: s, Gov: fakeGate{level: exchange.Nominal},
		Policy: Policy{AllowSocket: true, AllowInject: true, AllowDirectives: true, ProposeTTL: time.Minute}})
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
	// "ask" (inform) ...
	_, err = cl.Send(Msg{Kind: "inform", Text: "inform:sports.nfl"})
	if err != nil {
		t.Fatal(err)
	}
	// propose
	r, err := cl.Send(Msg{Kind: "directive", Directive: domain.DirectivePayload{
		Scope: "exit", Action: "sweep", RequestID: "dir-ask", RequestedBy: "x"}})
	if err != nil || !strings.Contains(r.Text, "proposed") {
		t.Fatalf("propose = %q err=%v", r.Text, err)
	}
	// ... then "confirm" over the same live socket.
	r, err = cl.Send(Msg{Kind: "affirm", ActionID: "dir-ask"})
	if err != nil || !strings.Contains(r.Text, "affirmed") {
		t.Fatalf("confirm = %q err=%v", r.Text, err)
	}
}
