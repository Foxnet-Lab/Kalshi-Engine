package research

// M2-SPEC §3/§7 research tests: deterministic parser (0 LLM calls), the full
// three-stage pass (pass id / prompt hash / fingerprint / shared corr), §18.7
// ladder failover + breaker, and all-models-down publish-only (no blocking).

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/domain"
)

type mockLLM struct {
	name string
	f    func(prompt string) (string, error)
}

func (m *mockLLM) Name() string { return m.name }
func (m *mockLLM) Complete(_ context.Context, prompt string) (string, error) {
	if m.f == nil {
		return "", errors.New("no mock")
	}
	return m.f(prompt)
}

func mustBus(t *testing.T) *audit.Bus {
	t.Helper()
	b, err := audit.NewBus(t.TempDir(), "t")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	return b
}

func activeMarket(ticker, category string) domain.Market {
	return domain.Market{Ticker: ticker, Category: category, Status: "active",
		CloseAt: time.Now().UTC().Add(3 * time.Hour), Rules: ""}
}

// §16/§10: the deterministic rule parser produces a structured signal with
// ZERO LLM calls.
func TestDeterministicParserZeroLLM(t *testing.T) {
	bus := mustBus(t)
	sub := bus.Subscribe(audit.Lossy, 64)
	var calls atomic.Int64
	router := NewModelRouter(RouterConfig{}, bus)
	router.Register(&mockLLM{name: "m1", f: func(string) (string, error) { calls.Add(1); return `{"p_raw":0.9}`, nil }})

	p := NewPipeline(PipeOptions{Bus: bus, Router: router})
	ctx := context.Background()

	// 1+1=2 is TRUE -> PYes 1.0.
	mkt := domain.Market{Ticker: "KXMATH-1", Category: "Math", Status: "active",
		CloseAt: time.Now().UTC().Add(time.Hour), Rules: "1+1=2"}
	sig, _, err := p.Research(ctx, mkt, domain.Book{}, "c-1")
	if err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 0 {
		t.Fatalf("deterministic pass made %d LLM calls, want 0", calls.Load())
	}
	if sig.PYesRaw != 1 {
		t.Fatalf("PYesRaw = %v, want 1 (1+1=2 is true)", sig.PYesRaw)
	}
	if sig.Source != "deterministic" || sig.ContextFingerprint == "" || sig.PassTS.IsZero() {
		t.Fatalf("signal missing deterministic fields: %+v", sig)
	}

	// Structured events: research.read + verifier.verdict + communicator.estimate.
	seen := map[domain.EventType]bool{}
	deadline := time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) {
		select {
		case ev := <-sub:
			seen[ev.Type] = true
		default:
			time.Sleep(2 * time.Millisecond)
		}
	}
	for _, et := range []domain.EventType{domain.EvResearchRead, domain.EvVerifierVerdict, domain.EvCommunicatorEst} {
		if !seen[et] {
			t.Fatalf("deterministic pass did not emit %s", et)
		}
	}
	// 2*3=7 is FALSE -> PYes 0.
	falseMkt := domain.Market{Ticker: "KXMATH-2", Category: "Math", Status: "active",
		CloseAt: time.Now().UTC().Add(time.Hour), Rules: "2*3=7"}
	sig, _, _ = p.Research(ctx, falseMkt, domain.Book{}, "c-1")
	if sig.PYesRaw != 0 {
		t.Fatalf("PYesRaw = %v, want 0 (2*3=7 is false)", sig.PYesRaw)
	}
}

// §10/§14: a full Researcher -> Communicator -> Verifier -> Underwriter pass
// (stage outputs THREAD into the next prompt — M2-AUD-03) emits unique
// ResearchPassID, PromptHash, ContextFingerprint, all sharing the correlation_id.
func TestPipelineFullPassEvents(t *testing.T) {
	bus := mustBus(t)
	sub := bus.Subscribe(audit.Lossy, 256)
	var prompts []string
	var pmu sync.Mutex
	router := NewModelRouter(RouterConfig{Primary: "m1", Cooldown: time.Hour}, bus)
	router.Register(&mockLLM{name: "m1", f: func(prompt string) (string, error) {
		pmu.Lock()
		prompts = append(prompts, prompt)
		pmu.Unlock()
		switch {
		case strings.Contains(prompt, "role=researcher"):
			return `{"p_raw":0.71}`, nil
		case strings.Contains(prompt, "role=communicator"):
			return `{"probability":0.68,"confidence":0.95,"note":"ok"}`, nil
		case strings.Contains(prompt, "role=verifier"):
			return `{"level":0.65,"confidence":0.80}`, nil
		}
		return "", errors.New("unknown role")
	}})
	uw := NewUnderwriter(UnderwriterOptions{Bus: bus, BudgetFile: t.TempDir() + "/uw.json",
		MinDepth: 1, MinEdge: 0.02, CalConfFloor: 0.5})
	p := NewPipeline(PipeOptions{Bus: bus, Router: router, UW: uw})

	bid := 0.60
	book := domain.Book{YesBid: &bid, YesAsk: 0.65, YesSize: 100, NoSize: 100}
	sig, plan, err := p.Research(context.Background(), activeMarket("KXNFL-NOAMARA-1", "Sports-NFL"), book, "c-77")
	if err != nil {
		t.Fatal(err)
	}
	if plan.Approved {
		// Advisory approval must NOT have consumed the budget (I4 —
		// placement metering happens in CommitPlacement).
		if got := uw.HourlyUsed(); got != 0 {
			t.Fatalf("advisory scan consumed hourly budget: used=%d (I4/M2-AUD-03)", got)
		}
	}
	// Stage threading (§10/M2-AUD-03): the communicator prompt carries the
	// researcher raw output; the verifier prompt carries the communicator JSON.
	pmu.Lock()
	var commPrompt, verPrompt string
	for _, pr := range prompts {
		if strings.Contains(pr, "role=communicator") {
			commPrompt = pr
		}
		if strings.Contains(pr, "role=verifier") {
			verPrompt = pr
		}
	}
	pmu.Unlock()
	if !strings.Contains(commPrompt, "Researcher raw read:") || !strings.Contains(commPrompt, "0.71") {
		t.Fatalf("communicator prompt missing threaded researcher raw: %q", commPrompt)
	}
	if !strings.Contains(verPrompt, "Communicator estimate:") || !strings.Contains(verPrompt, "0.68") {
		t.Fatalf("verifier prompt missing threaded communicator estimate: %q", verPrompt)
	}

	var (
		read                                    domain.ResearchReadPayload
		verdict                                 domain.VerifierVerdictPayload
		comm                                    domain.CommunicatorEstimatePayload
		uwPlan                                  domain.UnderwritePlanPayload
		haveRead, haveVerdict, haveComm, haveUW bool
	)
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		select {
		case ev := <-sub:
			if ev.CorrelationID != "c-77" {
				continue
			}
			switch ev.Type {
			case domain.EvResearchRead:
				if pl, ok := ev.Payload.(domain.ResearchReadPayload); ok {
					read, haveRead = pl, true
				}
			case domain.EvVerifierVerdict:
				if pl, ok := ev.Payload.(domain.VerifierVerdictPayload); ok {
					verdict, haveVerdict = pl, true
				}
			case domain.EvCommunicatorEst:
				if pl, ok := ev.Payload.(domain.CommunicatorEstimatePayload); ok {
					comm, haveComm = pl, true
				}
			case domain.EvUnderwritePlan:
				if pl, ok := ev.Payload.(domain.UnderwritePlanPayload); ok {
					uwPlan, haveUW = pl, true
				}
			}
		default:
			time.Sleep(2 * time.Millisecond)
		}
	}
	if !haveRead || !haveVerdict || !haveComm || !haveUW {
		t.Fatalf("missing stage events: read=%v verdict=%v comm=%v uw=%v", haveRead, haveVerdict, haveComm, haveUW)
	}
	if read.PassID == "" || read.PassID != comm.PassID || read.PassID != sig.ResearchPassID {
		t.Fatalf("pass id mismatch: read=%q comm=%q sig=%q", read.PassID, comm.PassID, sig.ResearchPassID)
	}
	if len(read.PromptHash) != 64 || read.ContextFingerprint == "" {
		t.Fatalf("read missing prompt_hash/fingerprint: %+v", read)
	}
	if read.ContextFingerprint != sig.ContextFingerprint {
		t.Fatalf("fingerprint mismatch: event=%q sig=%q", read.ContextFingerprint, sig.ContextFingerprint)
	}
	if sig.PassTS.IsZero() {
		t.Fatal("signal PassTS is zero (I7)")
	}
	if !strings.Contains(read.ContextFingerprint, "status:active") {
		t.Fatalf("fingerprint missing market status: %q", read.ContextFingerprint)
	}
	if read.PRaw != 0.71 || verdict.Level != 0.65 || comm.Probability != 0.68 {
		t.Fatalf("stage outputs wrong: read=%+v verdict=%+v comm=%+v", read, verdict, comm)
	}
	// Underwriter: est 0.68 vs ask 0.65 = 3c edge >= 2c, conf 0.95 >= 0.5 -> approved.
	if !uwPlan.Approved || uwPlan.Veto != "none" {
		t.Fatalf("underwriter plan = %+v, want approved/none", uwPlan)
	}
}

// M2-AUD-02: the `kxd` ticker prefix is NOT a deterministic marker — KXDJIA
// (Dow Jones) / KXDEBT (debt) classify as general markets, never evalRule.
func TestRegistrySpecDeterministicMatcherTightened(t *testing.T) {
	reg := DefaultRegistry()
	cases := []struct {
		name          string
		market        domain.Market
		deterministic bool
	}{
		{"math category", domain.Market{Ticker: "KXMATH-1", Category: "Math", Rules: "1+1=2"}, true},
		{"kmath ticker", domain.Market{Ticker: "KMATH-7", Category: "General"}, true},
		{"dow jones", domain.Market{Ticker: "KXDJIA-1-UP", Category: "Finance"}, false},
		{"debt", domain.Market{Ticker: "KXDEBT-1", Category: "Finance"}, false},
		{"weather", domain.Market{Ticker: "KXW-1", Category: "Weather"}, false},
	}
	for _, tc := range cases {
		if got := reg.Spec(tc.market).Deterministic; got != tc.deterministic {
			t.Fatalf("%s: Deterministic = %v, want %v", tc.name, got, tc.deterministic)
		}
	}
}

// M2BC-AUD-01: the researcher prompt renders memory grounding deterministically
// (injected facts, settled analogs, base_rate) — everything in the fingerprint
// appears in the prompt (PromptHash parity).
func TestPromptRendersMemoryGrounding(t *testing.T) {
	bus := mustBus(t)
	var seen []string
	var smu sync.Mutex
	router := NewModelRouter(RouterConfig{Primary: "m1", Cooldown: time.Hour}, bus)
	router.Register(&mockLLM{name: "m1", f: func(prompt string) (string, error) {
		smu.Lock()
		if strings.Contains(prompt, "role=researcher") {
			seen = append(seen, prompt)
		}
		smu.Unlock()
		switch {
		case strings.Contains(prompt, "role=researcher"):
			return `{"p_raw":0.55}`, nil
		case strings.Contains(prompt, "role=communicator"):
			return `{"probability":0.58,"confidence":0.9,"note":"ok"}`, nil
		case strings.Contains(prompt, "role=verifier"):
			return `{"level":0.57,"confidence":0.85}`, nil
		}
		return "", errors.New("unknown role")
	}})
	fixed := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	mp := &fakeMemProvider{facts: []*FactView{
		{Kind: "injury", Entity: "sports.nfl:player:kamara", Text: "ankle", Tier: "official", At: fixed.Add(-time.Hour)},
	}, baseRate: 0.62, hits: []AnalogHitView{{Ticker: "KXNFL-X", Label: 0.7, Score: 0.9, LabelTS: fixed.Add(-2 * time.Hour)}}}
	p := NewPipeline(PipeOptions{Bus: bus, Router: router, Mem: mp}).WithClock(func() time.Time { return fixed })

	bid := 0.60
	_, _, err := p.Research(context.Background(),
		activeMarket("KXNFL-NOAKAMARA-1", "Sports-NFL"), domain.Book{YesBid: &bid, YesAsk: 0.65}, "c-1")
	if err != nil {
		t.Fatal(err)
	}
	smu.Lock()
	defer smu.Unlock()
	if len(seen) == 0 {
		t.Fatal("researcher prompt never reached the model")
	}
	prompt := seen[0]
	for _, want := range []string{"fact injury ankle", "tier=official", "analog KXNFL-X=0.70", "analog_base_rate 0.62"} {
		if !strings.Contains(prompt, want) {
			t.Fatalf("prompt missing %q (M2BC-AUD-01):\n%s", want, prompt)
		}
	}
}

// fakeMemProvider is a deterministic research.MemoryProvider.
type fakeMemProvider struct {
	facts    []*FactView
	hits     []AnalogHitView
	baseRate float64
}

func (f *fakeMemProvider) ContextBundle(_ context.Context, _ string, _ time.Time) []*FactView {
	return f.facts
}

func (f *fakeMemProvider) AnalogQuery(_ context.Context, _ string, _ []float32, _ time.Time) (AnalogView, error) {
	return AnalogView{BaseRate: f.baseRate, Hits: f.hits}, nil
}

func (f *fakeMemProvider) ReflectionsFor(_ context.Context, _, _ string, _ time.Time) []domain.Reflection {
	return nil
}

// §18.7: primary fails -> llm.error -> ladder succeeds (failover), and the
// breaker trips after FailureN failures then half-opens for a probe.
func TestLadderFailoverAndCircuitBreaker(t *testing.T) {
	bus := mustBus(t)
	sub := bus.Subscribe(audit.Lossy, 64)
	router := NewModelRouter(RouterConfig{
		Primary: "primary", Ladder: []string{"ladder"},
		Cooldown: 0, FailureN: 2, FailureWindow: time.Minute,
		HalfOpenEvery: 50 * time.Millisecond, BaseBackoff: 1 * time.Millisecond, MaxBackoff: 2 * time.Millisecond,
	}, bus)
	router.Register(&mockLLM{name: "primary", f: func(string) (string, error) { return "", errors.New("boom") }})
	router.Register(&mockLLM{name: "ladder", f: func(string) (string, error) { return `{"p_raw":0.55}`, nil }})

	out, prov, err := router.Complete(context.Background(), "x")
	if err != nil {
		t.Fatalf("failover failed: %v", err)
	}
	if prov == nil || prov.Name() != "ladder" || !strings.Contains(out, "0.55") {
		t.Fatalf("ladder did not serve: out=%q prov=%v", out, prov)
	}
	// llm.error emitted for the primary failure with NextModel=ladder.
	seenErr := false
	deadline := time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) {
		select {
		case ev := <-sub:
			if ev.Type == domain.EvLLMError {
				if pl, ok := ev.Payload.(domain.LLMErrorPayload); ok && pl.Model == "primary" && pl.NextModel == "ladder" && !pl.Open {
					seenErr = true
				}
			}
		default:
			time.Sleep(2 * time.Millisecond)
		}
	}
	if !seenErr {
		t.Fatal("llm.error (failover) not emitted")
	}

	// Circuit breaker: ladder-only, 2 failures -> open -> unavailable; then
	// half-open after HalfOpenEvery permits a probe. (Cooldown ~0: 1ns so the
	// RouterConfig default does not substitute 300s.)
	only := NewModelRouter(RouterConfig{
		Primary: "ladder", Cooldown: time.Nanosecond, FailureN: 2, FailureWindow: time.Minute,
		HalfOpenEvery: 50 * time.Millisecond, BaseBackoff: 1 * time.Millisecond, MaxBackoff: 1 * time.Millisecond,
	}, bus)
	only.Register(&mockLLM{name: "ladder", f: func(string) (string, error) { return "", errors.New("still down") }})
	_, _, _ = only.Complete(context.Background(), "a") // failure 1
	_, _, _ = only.Complete(context.Background(), "b") // failure 2 -> open
	st := only.Status()
	if len(st) == 0 || !st[0].Open {
		t.Fatalf("breaker did not open: %+v", st)
	}
	if only.Available() {
		t.Fatal("breaker-open model reported available (before half-open probe window)")
	}
	time.Sleep(75 * time.Millisecond) // past half-open (50ms) + cooldown-0
	if !only.Available() {
		t.Fatal("half-open probe window did not become available")
	}
}

// §18.7: all models down -> publish-only: research.read still emitted with the
// prompt hash/fingerprint, NO LLM call, NO blocking.
func TestAllModelsDownPublishOnly(t *testing.T) {
	bus := mustBus(t)
	sub := bus.Subscribe(audit.Lossy, 64)
	var calls atomic.Int64
	router := NewModelRouter(RouterConfig{
		Primary: "m1", FailureN: 1, Cooldown: time.Hour,
		BaseBackoff: 100 * time.Millisecond, MaxBackoff: 200 * time.Millisecond,
	}, bus)
	router.Register(&mockLLM{name: "m1", f: func(string) (string, error) { calls.Add(1); return "", errors.New("down") }})
	// Warm the breaker + cooldown: one failure with FailureN=1 opens it.
	_, _, _ = router.Complete(context.Background(), "warmup")
	if calls.Load() != 1 {
		t.Fatalf("warmup calls = %d", calls.Load())
	}

	p := NewPipeline(PipeOptions{Bus: bus, Router: router})
	start := time.Now()
	sig, _, err := p.Research(context.Background(), activeMarket("KXW-1", "Weather"), domain.Book{}, "c-9")
	elapsed := time.Since(start)
	if err != nil {
		t.Fatal(err)
	}
	if elapsed > 100*time.Millisecond {
		t.Fatalf("publish-only BLOCKED the sweep for %v", elapsed)
	}
	if calls.Load() != 1 {
		t.Fatalf("publish-only made %d additional LLM calls", calls.Load()-1)
	}
	if sig.PYesRaw != 0 || sig.ResearchPassID != "" {
		t.Fatalf("publish-only produced a signal: %+v", sig)
	}
	// research.read still flowed (prompt hash + fingerprint + pass id).
	seen := false
	deadline := time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) {
		select {
		case ev := <-sub:
			if ev.Type == domain.EvResearchRead {
				if pl, ok := ev.Payload.(domain.ResearchReadPayload); ok && pl.PassID != "" && pl.PromptHash != "" && pl.ContextFingerprint != "" && pl.PRaw == 0 {
					seen = true
				}
			}
		default:
			time.Sleep(2 * time.Millisecond)
		}
	}
	if !seen {
		t.Fatal("publish-only research.read not emitted")
	}
}
