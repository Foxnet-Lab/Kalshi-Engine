package tui

import (
	"strings"
	"sync"
	"testing"
	"time"

	"kalshi-v2/internal/calib"
	"kalshi-v2/internal/domain"
)

func TestAttachTelemetryStatusAndMemory(t *testing.T) {
	policy := calib.NewPolicy(calib.Config{ECEFreeze: 0.10, BrierFreeze: 0.25})
	t0 := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	for i := 0; i < 20; i++ {
		policy.Record(calib.Sample{
			Domain: "sports.nfl", Series: "KXOLD", Side: "yes", EdgeBucket: .5,
			PlacedAt:   t0.Add(time.Duration(i) * time.Minute),
			SettledAt:  t0.Add(time.Duration(i+10) * time.Minute),
			EntryPrice: .5, ModelProb: .5, Outcome: 0, Pnl: -.5, Capital: 1,
		})
	}

	col := NewCollector("run-tel")
	c := NewConsole("run-tel")
	c.AttachTelemetry(col, policy)

	col.OnEvent(tradeEv(domain.EvHypothesis, "KXA", "c-1", domain.HypothesisPayload{}))
	col.OnEvent(tradeEv(domain.EvReflection, "KXA", "c-1", domain.ReflectionPayload{}))
	col.OnEvent(tradeEv(domain.EvReflection, "KXA", "c-1", domain.ReflectionPayload{}))

	c.SetTab(TabStatus)
	st := c.Render()
	for _, want := range []string{
		"STATUS", "hypotheses=1", "reflections=2",
		"calibration lanes", "sports.nfl", "N=20", "brier_delta=", "FROZEN",
	} {
		if !strings.Contains(st, want) {
			t.Fatalf("STATUS with telemetry missing %q:\n%s", want, st)
		}
	}

	c.SetTab(TabMemory)
	mem := c.Render()
	for _, want := range []string{"MEMORY", "hypotheses=1", "reflections=2", "sports.nfl"} {
		if !strings.Contains(mem, want) {
			t.Fatalf("MEMORY with telemetry missing %q:\n%s", want, mem)
		}
	}

	// Direct Console event path also updates MEMORY counters.
	c.OnEvent(tradeEv(domain.EvHypothesis, "KXB", "c-2", domain.HypothesisPayload{}))
	c.SetTab(TabMemory)
	if !strings.Contains(c.Render(), "hypotheses=") {
		t.Fatal("MEMORY missing hypothesis count after direct event")
	}
}

type fakeCalibrator struct {
	lane string
	n    int
	ep   map[string]domain.EdgeSlicePolicy
}

func (f fakeCalibrator) LaneN(lane string) int {
	if lane == f.lane {
		return f.n
	}
	return 0
}
func (f fakeCalibrator) EdgePolicies() map[string]domain.EdgeSlicePolicy { return f.ep }

func TestTelemetryFallbackMinimalCalibratorAndNilSafe(t *testing.T) {
	c := NewConsole("run-nil")
	// Nil-safe before attachment and with explicit nil attachment.
	_ = c.Render()
	c.AttachTelemetry(nil, nil)
	c.SetTab(TabStatus)
	if out := c.Render(); !strings.Contains(out, "STATUS") && !strings.Contains(out, "KALSHI ENGINE") {
		t.Fatalf("nil telemetry render broken:\n%s", out)
	}
	fc := fakeCalibrator{
		lane: "weather", n: 20,
		ep: map[string]domain.EdgeSlicePolicy{
			domain.EdgeSliceKey("weather", "*", "*", 0): {
				Domain: "weather", Series: "*", Side: "*", N: 20,
				BrierDelta: 0.07, State: "frozen", AllowTrade: false,
			},
		},
	}
	c.AttachTelemetry(nil, fc)
	c.SetTab(TabStatus)
	out := c.Render()
	for _, want := range []string{"weather", "N=20", "brier_delta=+0.0700", "FROZEN"} {
		if !strings.Contains(out, want) {
			t.Fatalf("fallback calibrator render missing %q:\n%s", want, out)
		}
	}
}

func TestTelemetryConcurrentUpdatesAndRendering(t *testing.T) {
	policy := calib.NewPolicy(calib.Config{})
	t0 := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	col := NewCollector("run-race")
	c := NewConsole("run-race")
	c.AttachTelemetry(col, policy)

	var wg sync.WaitGroup
	// Concurrent calibration sample ingestion.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			policy.Record(calib.Sample{
				Domain: "sports.nfl", Series: "KX", Side: "yes", EdgeBucket: .5,
				PlacedAt:   t0.Add(time.Duration(i) * time.Second),
				SettledAt:  t0.Add(time.Duration(i+60) * time.Second),
				EntryPrice: .5, ModelProb: .6, Outcome: 1, Pnl: .1, Capital: 1,
			})
		}
	}()
	// Concurrent collector/console bus events.
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			col.OnEvent(domain.Event{Type: domain.EvHypothesis, Payload: domain.HypothesisPayload{}})
			col.OnEvent(domain.Event{Type: domain.EvReflection, Payload: domain.ReflectionPayload{}})
			col.OnEvent(domain.Event{Type: domain.EvWSState, Payload: domain.WSStatePayload{State: "connected", Markets: 3}})
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			c.OnEvent(domain.Event{Type: domain.EvHypothesis, Payload: domain.HypothesisPayload{}})
			c.OnEvent(domain.Event{Type: domain.EvReflection, Payload: domain.ReflectionPayload{}})
		}
	}()
	// Concurrent tab switching + rendering.
	wg.Add(1)
	go func() {
		defer wg.Done()
		tabs := []TabIndex{TabStatus, TabMemory, TabTrades, TabCalibration, TabConsole, TabAgents}
		for i := 0; i < 300; i++ {
			c.SetTab(tabs[i%len(tabs)])
			_ = c.Render()
			_ = c.Telemetry()
		}
	}()
	wg.Wait()

	c.SetTab(TabStatus)
	out := c.Render()
	for _, want := range []string{"sports.nfl", "N=200", "brier_delta="} {
		if !strings.Contains(out, want) {
			t.Fatalf("concurrent render missing %q:\n%s", want, out)
		}
	}
}
