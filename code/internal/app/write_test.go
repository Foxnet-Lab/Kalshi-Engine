package app

// M4 wiring integration test: the 6 M3 single-writer boundaries run through
// ONE gateway + ledger in paper mode — Decide->gateway dispatch, §8.1 edge
// samples -> calibration push + graduation, seen_settlements settle dedup,
// §15.8 hypothesis on entry, and the change-gated §10.5 batcher.

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/calib"
	"kalshi-v2/internal/config"
	"kalshi-v2/internal/domain"
	"kalshi-v2/internal/memory"
	"kalshi-v2/internal/pipeline"
	"kalshi-v2/internal/research"
	"kalshi-v2/internal/risk"
)

func m4Harness(t *testing.T, batchWait time.Duration) (*M4Runtime, *risk.Ledger, *memory.Store, *audit.Bus) {
	t.Helper()
	bus, _ := audit.NewBus(t.TempDir(), "t")
	t.Cleanup(func() { _ = bus.Close() })
	mem, err := memory.Open(filepath.Join(t.TempDir(), "m.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mem.Close() })
	dir := t.TempDir()
	led, err := risk.Open(filepath.Join(dir, "risk.json"), nil, risk.Options{
		MaxDailyExposure: 5, MaxDailyLoss: 3, UWHourlyBudget: 100,
	}, dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { led.Flush() })

	pl := research.NewPlane(research.PlaneOptions{Bus: bus, Conf: config.Resolved{}})
	// Real boots carry calibrated lanes via SetLaneCalibration — seed the lane
	// so Gate 3 passes in the harness (n >= MinCalibrationN). Equity comes from
	// the boot balance reconcile (Gate 6's Kelly headroom needs it).
	led.SetLaneCalibration(map[string]int{"sports.nfl": 20}, map[string]domain.EdgeSlicePolicy{})
	led.SetEquity(100)
	rt := WireM4(context.Background(), M4Options{
		Bus: bus, Ledger: led, Memory: mem, ResearchPl: pl,
		Pipeline: pipeline.DefaultOptions(),
		Edge:     calib.NewEdgePolicy(5, 10),
		Armed:    false, Simulate: true, KillDirs: []string{dir},
		OrderIDPrefix: "t",
		DomainOf:      func(m domain.Market) string { return "sports.nfl" },
		MarketOf: func(ticker string) (domain.Market, bool) {
			return domain.Market{Ticker: ticker, Series: "KXS", Category: "Sports-NFL",
				Status: "active", Verified: true, CloseAt: time.Now().Add(3 * time.Hour)}, true
		},
		BookOf: func(ticker string) (domain.Book, bool) {
			bid, nobid := 0.52, 0.44
			return domain.Book{YesBid: &bid, NoBid: &nobid, YesAsk: 0.55, YesSize: 100, NoSize: 100, At: time.Now()}, true
		},
		BatchWait: batchWait, BatchMax: 2, MinMoveCents: 2,
	})
	t.Cleanup(rt.Close)
	return rt, led, mem, bus
}

func TestM4BoundariesPaperFlow(t *testing.T) {
	rt, led, mem, bus := m4Harness(t, 40*time.Millisecond)
	ctx := context.Background()
	sub := bus.Subscribe(audit.Lossy, 256)

	now := time.Now().UTC()
	m := domain.Market{Ticker: "KXA", Series: "KXS", Category: "Sports-NFL",
		Status: "active", Verified: true, CloseAt: now.Add(3 * time.Hour)}
	bid, nobid := 0.52, 0.44
	b := domain.Book{YesBid: &bid, NoBid: &nobid, YesAsk: 0.55, YesSize: 100, NoSize: 100, At: now}
	sig := domain.Signal{Source: "llm", ResearchPassID: "rp-1", ContextFingerprint: "fp-1",
		PYesCal: 0.7, ExpiresAt: now.Add(time.Hour), PassTS: now}
	plan := domain.UnderwritePlan{Approved: true}

	// Boundary 1 (entry): Decide -> gateway paper fill.
	dd, res, err := rt.EvaluateAndDispatch(ctx, m, b, sig, plan, "c-1")
	if err != nil || !res.Simulated || dd.GateFail != 0 {
		t.Fatalf("dispatch = %+v %+v err=%v", dd, res, err)
	}
	if tr := led.Snapshot().PerTicker["KXA"]; tr.Held != 3 {
		t.Fatalf("paper fill not in ledger (Gate-6 clamp to 3): %+v", tr)
	}
	// Boundary 5: hypothesis recorded on the entry fill.
	if open, _ := mem.OpenHypotheses("KXA"); len(open) != 1 {
		t.Fatalf("hypotheses = %d, want 1", len(open))
	}

	// Boundary 1 (fill intake) seeds the §8.1 memo with the research prob.
	rt.OnFill(m, 0.55, 2, "c-2", "rp-2", now, 0.7, "yes")

	// Boundary 6: change-gated batcher — two sibling strikes share ONE
	// researcher pass (publish-only here, no models).
	rt.QueueMarkets([]research.BatchItem{
		{Market: domain.Market{Ticker: "KXS-1", Series: "KXS"}, Corr: "q1"},
		{Market: domain.Market{Ticker: "KXS-2", Series: "KXS"}, Corr: "q2"},
	})
	reads := 0
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && reads < 2 {
		select {
		case ev := <-sub:
			if ev.Type == domain.EvResearchRead {
				reads++
			}
		default:
			time.Sleep(5 * time.Millisecond)
		}
	}
	if reads < 2 {
		t.Fatalf("batched research.reads = %d, want >= 2 (one per queued strike)", reads)
	}

	// Boundary 4 + 2 + 3: settle completes the §8.1 sample, pushes the
	// calibration, and runs the graduation ladder.
	if !rt.OnSettle(m, 0, now.Add(24*time.Hour)) {
		t.Fatal("first settle must apply")
	}
	if rt.OnSettle(m, 0, now.Add(24*time.Hour)) {
		t.Fatal("replayed settle must be deduped (seen_settlements)")
	}
	if st := led.Snapshot(); len(st.EdgePolicies) == 0 {
		t.Fatal("§8.1 calibration not pushed to the ledger")
	} else if len(st.CalibN) == 0 {
		t.Fatal("lane counts not pushed (SetLaneCalibration)")
	}
}

func TestM4GraduationLadderWiring(t *testing.T) {
	rt, led, _, _ := m4Harness(t, time.Second)
	now := time.Now().UTC()

	// 10 forward-settled samples on ONE domain with model == entry (Brier
	// delta 0 => skill) promote the lane paper -> probation (§8.1 floor n>=10).
	for i := 0; i < 10; i++ {
		tk := "KXB-" + itoa(i)
		m := domain.Market{Ticker: tk, Series: "KXS", Category: "Sports-NFL",
			Status: "active", Verified: true, CloseAt: now.Add(3 * time.Hour)}
		rt.OnFill(m, 0.55, 1, "c", "rp", now, 0.55, "yes")
		if !rt.OnSettle(m, 1, now.Add(time.Duration(i+1)*time.Hour)) {
			t.Fatalf("settle %d must apply", i)
		}
	}
	if tier := led.LaneTier("sports.nfl"); tier != "probation" {
		t.Fatalf("lane tier = %s, want probation (n=10, Brier-skill)", tier)
	}
}

// M4-HOTFIX-1 §5.5: the end-to-end chain QueueMarkets -> BatchRead ->
// (verdict+plan signal) -> EvaluateAndDispatch -> OnSettle, plus the Gate 3
// LANE-WIDE freeze sentinel EdgeSliceKey(lane,"*","*",0) that blocks unseen
// series/buckets.
func TestM4LaneFreezeSentinel(t *testing.T) {
	rt, led, _, bus := m4Harness(t, 30*time.Millisecond)
	sub := bus.Subscribe(audit.Lossy, 512)
	ctx := context.Background()
	now := time.Now().UTC()
	plan := domain.UnderwritePlan{Approved: true}

	// 1) Queue a changed market -> the §10.5 batcher flushes -> research.read.
	bid, nobid := 0.52, 0.44
	bk := domain.Book{YesBid: &bid, NoBid: &nobid, YesAsk: 0.55, YesSize: 100, NoSize: 100, At: now}
	m := domain.Market{Ticker: "KXA", Series: "KXS", Category: "Sports-NFL",
		Status: "active", Verified: true, CloseAt: now.Add(3 * time.Hour)}
	rt.QueueMarkets([]research.BatchItem{{Market: m, Book: bk, Corr: "q1"}})

	reads := 0
	for i := 0; i < 60 && reads < 1; i++ {
		select {
		case ev := <-sub:
			if ev.Type == domain.EvResearchRead && ev.CorrelationID == "q1" {
				reads++
			}
		default:
			time.Sleep(5 * time.Millisecond)
		}
	}
	if reads != 1 {
		t.Fatalf("batched research.read = %d, want 1", reads)
	}

	// 2) Verdict + plan on the same correlation -> signal loop dispatches.
	_ = bus.Publish(domain.Event{V: 1, Type: domain.EvVerifierVerdict, Agent: "test",
		Ticker: "KXA", CorrelationID: "q1",
		Payload: domain.VerifierVerdictPayload{Level: 0.7, Confidence: 0.9, Model: "m"}})
	_ = bus.Publish(domain.Event{V: 1, Type: domain.EvUnderwritePlan, Agent: "test",
		Ticker: "KXA", CorrelationID: "q1",
		Payload: domain.UnderwritePlanPayload{Approved: true, MaxContracts: 10, MaxPrice: 0.9}})

	held := 0.0
	for i := 0; i < 60 && held == 0; i++ {
		held = led.Snapshot().PerTicker["KXA"].Held
		time.Sleep(5 * time.Millisecond)
	}
	if held <= 0 {
		t.Fatalf("signal-loop dispatch failed: held = %v", held)
	}

	// 3) Settle -> §8.1 sample recorded (edge policies appear on the ledger).
	rt.OnFill(m, 0.55, 3, "c", "rp-f", now, 0.7, "yes")
	if !rt.OnSettle(m, 0, now.Add(24*time.Hour)) {
		t.Fatal("settle must apply")
	}
	if st := led.Snapshot(); len(st.EdgePolicies) == 0 {
		t.Fatal("calibration map empty after settle")
	}

	// 4) LANE-WIDE freeze sentinel: EdgeSliceKey(lane,"*","*",0) blocks a NEW
	// series/bucket of the same lane at Gate 3.
	calibN := map[string]int{"sports.nfl": 30}
	sentinel := map[string]domain.EdgeSlicePolicy{
		domain.EdgeSliceKey("sports.nfl", "*", "*", 0): {Domain: "sports.nfl", State: "frozen", AllowTrade: false},
	}
	led.SetLaneCalibration(calibN, sentinel)
	m2 := m
	m2.Series = "KXS-OTHER" // unseen series — must still freeze (lane-wide)
	dd, res, err := rt.EvaluateAndDispatch(ctx, m2, bk, domain.Signal{
		Source: "llm", PYesCal: 0.65, ResearchPassID: "rp-f", ExpiresAt: now.Add(time.Hour)}, plan, "c-freeze")
	if err != nil {
		t.Fatal(err)
	}
	if dd.GateFail != 3 || res.Blocked != true {
		t.Fatalf("lane-wide freeze must GateFail 3: %+v / %+v", dd, res)
	}
}

// fakeLadderModel serves the research pipeline through the role prompt markers
// (researcher -> communicator -> verifier) so BatchRead emits the FULL event
// chain (read + communicator + verifier + underwrite) without any injection.
type fakeLadderModel struct{}

func (fakeLadderModel) Name() string { return "ladder" }
func (fakeLadderModel) Complete(_ context.Context, prompt string) (string, error) {
	switch {
	case strings.Contains(prompt, "role=researcher"):
		return `{"p_raw":0.7}`, nil
	case strings.Contains(prompt, "role=communicator"):
		return `{"probability":0.68,"confidence":0.9,"note":"ok"}`, nil
	case strings.Contains(prompt, "role=verifier"):
		return `{"level":0.67,"confidence":0.85}`, nil
	}
	return "", errors.New("bad role")
}

// m4HarnessModels is m4Harness with a working ladder model registered on the
// research plane (needed for the end-to-end BatchRead->signalLoop test).
func m4HarnessModels(t *testing.T, batchWait time.Duration) (*M4Runtime, *risk.Ledger, *memory.Store, *audit.Bus) {
	t.Helper()
	bus, _ := audit.NewBus(t.TempDir(), "t")
	t.Cleanup(func() { _ = bus.Close() })
	mem, err := memory.Open(filepath.Join(t.TempDir(), "m.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mem.Close() })
	dir := t.TempDir()
	led, err := risk.Open(filepath.Join(dir, "risk.json"), nil, risk.Options{
		MaxDailyExposure: 50, MaxDailyLoss: 30, UWHourlyBudget: 100,
	}, dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { led.Flush() })
	led.SetLaneCalibration(map[string]int{"sports.nfl": 20}, map[string]domain.EdgeSlicePolicy{})
	led.SetEquity(100)

	pl := research.NewPlane(research.PlaneOptions{
		Bus: bus,
		Conf: config.Resolved{
			// Router order() = [Primary, Ladder...] — must name the model.
			Models: config.Models{Primary: "ladder"},
		},
		Models: []research.Provider{fakeLadderModel{}},
	})
	rt := WireM4(context.Background(), M4Options{
		Bus: bus, Ledger: led, Memory: mem, ResearchPl: pl,
		Pipeline: pipeline.DefaultOptions(),
		Edge:     calib.NewEdgePolicy(5, 10),
		Armed:    false, Simulate: true, KillDirs: []string{dir},
		OrderIDPrefix: "t",
		DomainOf:      func(m domain.Market) string { return "sports.nfl" },
		MarketOf: func(ticker string) (domain.Market, bool) {
			return domain.Market{Ticker: ticker, Series: "KXS", Category: "Sports-NFL",
				Status: "active", Verified: true, CloseAt: time.Now().Add(3 * time.Hour)}, true
		},
		BookOf: func(ticker string) (domain.Book, bool) {
			bid, nobid := 0.52, 0.44
			return domain.Book{YesBid: &bid, NoBid: &nobid, YesAsk: 0.55, YesSize: 100, NoSize: 100, At: time.Now()}, true
		},
		BatchWait: batchWait, BatchMax: 2, MinMoveCents: 2,
	})
	t.Cleanup(rt.Close)
	return rt, led, mem, bus
}

// M4H1-AUD-03: 10 LOSING settles at modelProb 0.75 (entry 0.55, outcome 0)
// must NOT graduate the lane out of paper — the vacuous empty-0.5-bucket
// graduation is gone.
func TestM4NoVacuousGraduation(t *testing.T) {
	rt, led, _, _ := m4Harness(t, time.Second)
	now := time.Now().UTC()
	for i := 0; i < 10; i++ {
		tk := "KXC-" + itoa(i)
		m := domain.Market{Ticker: tk, Series: "KXS", Category: "Sports-NFL",
			Status: "active", Verified: true, CloseAt: now.Add(3 * time.Hour)}
		rt.OnFill(m, 0.55, 1, "c", "rp", now, 0.75, "yes")
		if !rt.OnSettle(m, 0, now.Add(time.Duration(i+1)*time.Hour)) {
			t.Fatalf("settle %d must apply", i)
		}
	}
	if tier := led.LaneTier("sports.nfl"); tier != "paper" {
		t.Fatalf("10 losing settles at modelProb 0.75 graduated: tier = %s (want paper)", tier)
	}
}

// M4H1-AUD-03 end-to-end: QueueMarkets -> BatchRead -> signalLoop -> DispatchEntry
// with a REAL ladder model and NO manually injected UnderwritePlan.
func TestM4E2EBatchToDispatch(t *testing.T) {
	rt, led, _, _ := m4HarnessModels(t, 30*time.Millisecond)
	now := time.Now().UTC()
	m := domain.Market{Ticker: "KXA", Series: "KXS", Category: "Sports-NFL",
		Status: "active", Verified: true, CloseAt: now.Add(3 * time.Hour)}
	bid, nobid := 0.52, 0.44
	bk := domain.Book{YesBid: &bid, NoBid: &nobid, YesAsk: 0.55, YesSize: 100, NoSize: 100, At: now}

	// The change gate must see a changed market: fingerprint includes Seq.
	items := []research.BatchItem{{Market: m, Book: bk, Corr: "q-e2e"}}
	rt.QueueMarkets(items)

	held := 0.0
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && held <= 0 {
		held = led.Snapshot().PerTicker["KXA"].Held
		time.Sleep(10 * time.Millisecond)
	}
	if held <= 0 {
		t.Fatal("end-to-end batch -> signalLoop -> dispatch produced no paper fill")
	}
}

// M4H1-AUD-03: SettlePayload.Outcome parsing — "void"/""/invalid never scores
// as a settlement win.
func TestParseOutcome(t *testing.T) {
	cases := []struct {
		in   string
		want float64
		ok   bool
	}{
		{"yes", 1, true},
		{"no", 0, true},
		{"0.6", 0.6, true},
		{"1", 1, true},
		{"", 0, false},
		{"void", 0, false},
		{"unresolved", 0, false},
		{"banana", 0, false},
	}
	for _, c := range cases {
		got, ok := parseOutcome(c.in)
		if ok != c.ok || (ok && got != c.want) {
			t.Fatalf("parseOutcome(%q) = %v/%v, want %v/%v", c.in, got, ok, c.want, c.ok)
		}
	}
}
