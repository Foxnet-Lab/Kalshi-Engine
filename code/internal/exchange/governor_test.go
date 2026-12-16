package exchange

import (
	"context"
	"testing"
	"time"

	"kalshi-v2/internal/domain"
)

type fakePub struct{ events []domain.Event }

func (p *fakePub) Publishf(agent string, et domain.EventType, ticker, corr string, payload any) error {
	p.events = append(p.events, domain.Event{Agent: agent, Type: et, Payload: payload})
	return nil
}

type fakeLevers struct{ applied []ChokeLevel }

func (l *fakeLevers) Apply(level ChokeLevel) { l.applied = append(l.applied, level) }

// Squeeze ladder: tokens stepped 100%→50%→20%→5% must climb NOMINAL→ECONOMY→
// CONSTRAINED→CHOKE immediately; recovery releases only after 2 windows.
func TestGovernorSqueezeLadderAndHysteresis(t *testing.T) {
	g := NewGovernor(200, 100, 3, 1) // capacity 600 read
	g.SetWindow(time.Millisecond)
	now := time.Now()
	cap := 600.0

	// Headroom = tokens/capacity; thresholds per §12.10 (≥30% NOMINAL, 15–30%
	// ECONOMY, 5–15% CONSTRAINED, <5% CHOKE). Token fractions that descend the
	// ladder: 1.0 → 0.25 → 0.10 → 0.03.
	steps := []struct {
		fraction float64
		want     ChokeLevel
	}{
		{1.0, Nominal},
		{0.25, Economy},
		{0.10, Constrained},
		{0.03, Choke},
	}
	for _, s := range steps {
		now = now.Add(time.Millisecond)
		g.setReadTokens(cap * s.fraction)
		if got := g.Evaluate(now); got != s.want {
			t.Fatalf("fraction %.2f: level = %s, want %s", s.fraction, got, s.want)
		}
	}

	// Upward moves were immediate; levers fired on each change.
	lv := &fakeLevers{}
	g.SetLevers(lv)
	// Recovery: restore tokens; first window HOLD (hysteresis), second releases.
	g.setReadTokens(cap)
	now = now.Add(time.Millisecond)
	if got := g.Evaluate(now); got != Choke {
		t.Fatalf("first release window: level = %s, want CHOKE (hysteresis hold)", got)
	}
	now = now.Add(time.Millisecond)
	if got := g.Evaluate(now); got != Nominal {
		t.Fatalf("second release window: level = %s, want NOMINAL", got)
	}
}

// §12.10: recovery ramps DOWN one level at a time (reverse order) as headroom
// improves, each release requiring 2 consecutive windows (hysteresis).
func TestGovernorRecoveryRampReverseOrder(t *testing.T) {
	g := NewGovernor(200, 100, 3, 1)
	g.SetWindow(time.Millisecond)
	now := time.Now()
	capv := 600.0

	// Settle at CHOKE.
	g.setReadTokens(capv * 0.03)
	now = now.Add(time.Millisecond)
	if got := g.Evaluate(now); got != Choke {
		t.Fatalf("start: got %s, want CHOKE", got)
	}
	// Improve to CONSTRAINED-range headroom: 1 window holds, 2nd releases.
	g.setReadTokens(capv * 0.10)
	now = now.Add(time.Millisecond)
	if got := g.Evaluate(now); got != Choke {
		t.Fatalf("ramp hold 1: got %s, want CHOKE", got)
	}
	now = now.Add(time.Millisecond)
	if got := g.Evaluate(now); got != Constrained {
		t.Fatalf("ramp to CONSTRAINED failed: got %s", got)
	}
	// ECONOMY.
	g.setReadTokens(capv * 0.20)
	now = now.Add(time.Millisecond)
	if got := g.Evaluate(now); got != Constrained { // hold
		t.Fatalf("ramp hold 2: got %s", got)
	}
	now = now.Add(time.Millisecond)
	if got := g.Evaluate(now); got != Economy {
		t.Fatalf("ramp to ECONOMY failed: got %s", got)
	}
	// NOMINAL.
	g.setReadTokens(capv)
	now = now.Add(time.Millisecond)
	if got := g.Evaluate(now); got != Economy { // hold
		t.Fatalf("ramp hold 3: got %s", got)
	}
	now = now.Add(time.Millisecond)
	if got := g.Evaluate(now); got != Nominal {
		t.Fatalf("ramp to NOMINAL failed: got %s", got)
	}
}

func TestGovernorStarvedOnP0Saturation(t *testing.T) {
	g := NewGovernor(200, 100, 3, 1)
	g.SetWindow(time.Millisecond)
	now := time.Now()
	// P0 alone consumes >= one refill (200) in the window -> STARVED (I11).
	if _, err := g.Acquire(context.Background(), P0, false, 250); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Millisecond)
	if got := g.Evaluate(now); got != Starved {
		t.Fatalf("P0 saturation: level = %s, want STARVED", got)
	}
}

func TestGovernorDecisionEventsAndLevers(t *testing.T) {
	g := NewGovernor(200, 100, 3, 1)
	g.SetWindow(time.Millisecond)
	pub := &fakePub{}
	lv := &fakeLevers{}
	g.SetPublisher(pub)
	g.SetLevers(lv)
	now := time.Now()

	g.setReadTokens(600 * 0.10) // CONSTRAINED
	now = now.Add(time.Millisecond)
	g.Evaluate(now)

	if len(lv.applied) != 1 || lv.applied[0] != Constrained {
		t.Fatalf("levers applied = %v, want [CONSTRAINED]", lv.applied)
	}
	if len(pub.events) != 1 || pub.events[0].Type != domain.EvGovernorDecision {
		t.Fatalf("events = %+v", pub.events)
	}
	pl, ok := pub.events[0].Payload.(domain.GovernorDecisionPayload)
	if !ok {
		t.Fatalf("payload type %T", pub.events[0].Payload)
	}
	if pl.FromLevel != "NOMINAL" || pl.ToLevel != "CONSTRAINED" {
		t.Fatalf("transition = %s->%s", pl.FromLevel, pl.ToLevel)
	}

	// No change on an identical window -> no duplicate events.
	now = now.Add(time.Millisecond)
	g.Evaluate(now)
	if len(pub.events) != 1 {
		t.Fatalf("duplicate event emitted: %d", len(pub.events))
	}
}

func TestGovernorReserveFloorsM0(t *testing.T) {
	g := NewGovernor(200, 100, 3, 1) // read capacity 600, reserveP0 .25 => 150, +P1 .15 => 240
	ctx := context.Background()
	// P0 may draw to 0: drain most, then a big P0 acquire still succeeds.
	g.setReadTokens(60)
	if _, err := g.Acquire(ctx, P0, false, 50); err != nil {
		t.Fatalf("P0 acquire below P1 floor must succeed (draws to reserve): %v", err)
	}
	// P2 may not draw below P0+P1 floor (240): with 100 left it must block
	// (ctx timeout) rather than burn the reserve.
	g.setReadTokens(200)
	cctx, cancel := context.WithTimeout(ctx, 60*time.Millisecond)
	defer cancel()
	if _, err := g.Acquire(cctx, P2, false, 10); err == nil {
		t.Fatal("P2 must not draw below the P0+P1 floor")
	}
}
