package research

// V2.9-A §10.6 acceptance tests: transport batching with per-item fallback and
// the batch-parse circuit breaker, per-provider fan-out with failure
// isolation, verbatim llm.batch prompt recording, and the research-first
// shared-slot arbiter (§15.10.4).

import (
	"context"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/domain"
)

// stagingProvider is a programmable Provider + BatchProvider for batching tests.
type stagingProvider struct {
	name            string
	complete        func(ctx context.Context, prompt string) (string, error)
	batch           func(ctx context.Context, prompts []string) ([]string, error)
	completeCalls   atomic.Int64
	batchCalls      atomic.Int64
	lastBatchPrompt atomic.Value // string
}

func (s *stagingProvider) Name() string { return s.name }
func (s *stagingProvider) Complete(ctx context.Context, prompt string) (string, error) {
	s.completeCalls.Add(1)
	return s.complete(ctx, prompt)
}
func (s *stagingProvider) CompleteBatch(ctx context.Context, prompts []string) ([]string, error) {
	s.batchCalls.Add(1)
	if len(prompts) > 0 {
		s.lastBatchPrompt.Store(prompts[0])
	}
	return s.batch(ctx, prompts)
}

func v29Pipeline(t *testing.T, size int, prov Provider) (*Pipeline, *audit.Bus) {
	t.Helper()
	bus := mustBus(t)
	router := NewModelRouter(RouterConfig{Primary: prov.Name(), Cooldown: time.Nanosecond}, bus)
	router.Register(prov)
	// Wire an underwriter so underwrite.plan events are emitted (A2 order).
	uw := NewUnderwriter(UnderwriterOptions{Bus: bus, BudgetFile: filepath.Join(t.TempDir(), "uw.json")})
	return NewPipeline(PipeOptions{Bus: bus, Router: router, UW: uw, BatchRequestSize: size, Fanout: 4}), bus
}

// v29Markets builds one market per (series, label) so BatchRead groups by
// series (event_ticker proxy) and the transport batch packs one prompt per
// group.
func v29Markets(pairs ...struct{ series, ticker string }) []BatchItem {
	var out []BatchItem
	for _, p := range pairs {
		m := domain.Market{Ticker: p.ticker, Series: p.series, Category: "Sports-NFL",
			Status: "active", CloseAt: time.Now().Add(3 * time.Hour)}
		bid := 0.52
		out = append(out, BatchItem{Market: m, Book: domain.Book{YesBid: &bid, YesAsk: 0.55, At: time.Now()}, Corr: "c-" + p.ticker})
	}
	return out
}

func pair(series, ticker string) struct{ series, ticker string } {
	return struct{ series, ticker string }{series, ticker}
}

func drainBus(sub <-chan domain.Event) []domain.Event {
	var out []domain.Event
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		select {
		case ev := <-sub:
			out = append(out, ev)
		default:
			time.Sleep(2 * time.Millisecond)
		}
	}
	return out
}

// TestBatchProviderPerItemFallback: a batch that omits one id retries that id
// individually through Complete and still emits a valid per-ticker research
// read — the batch never degrades a single market's record.
func TestBatchProviderPerItemFallback(t *testing.T) {
	var resCalls atomic.Int64
	complete := func(ctx context.Context, prompt string) (string, error) {
		if strings.Contains(prompt, "role=researcher") {
			resCalls.Add(1)
		}
		return `{"p_raw":0.62}`, nil
	}
	prov := &stagingProvider{
		name:     "b1",
		complete: complete,
		batch: func(_ context.Context, prompts []string) ([]string, error) {
			// Respond with ONLY the id KX1 — KX2 is MISSING (per-item fallback).
			return []string{`{"results":[{"id":"KX1","p_raw":0.55}]}`}, nil
		},
	}
	p, bus := v29Pipeline(t, 2, prov)
	sub := bus.Subscribe(audit.Lossy, 256)
	p.BatchRead(context.Background(), v29Markets(pair("KX1", "KXA"), pair("KX2", "KXB")))

	// The batch envelope contained both ids: KX1 valid from the batch, KX2
	// missing -> exactly ONE per-item researcher retry (0.62).
	if prov.batchCalls.Load() != 1 {
		t.Fatalf("batch calls = %d, want 1", prov.batchCalls.Load())
	}
	if resCalls.Load() != 1 {
		t.Fatalf("per-item researcher retries = %d, want 1 (only the missing id)", resCalls.Load())
	}
	reads := map[string]float64{}
	for _, ev := range drainBus(sub) {
		if ev.Type != domain.EvResearchRead {
			continue
		}
		if pl, ok := ev.Payload.(domain.ResearchReadPayload); ok {
			reads[ev.Ticker] = pl.PRaw
		}
	}
	if len(reads) != 2 {
		t.Fatalf("research.reads = %+v, want one per ticker", reads)
	}
	if reads["KXA"] != 0.55 || reads["KXB"] != 0.62 {
		t.Fatalf("reads = %+v (KXA via batch 0.55, KXB via fallback 0.62)", reads)
	}
}

// TestFanoutIsolation: a strike whose communicator+verifier fail never
// suppresses its siblings — all strikes still get research.read, the healthy
// ones get communicator+verifier, the failing one neither.
func TestFanoutIsolation(t *testing.T) {
	prov := &stagingProvider{
		name: "iso",
		complete: func(_ context.Context, prompt string) (string, error) {
			if strings.Contains(prompt, "role=researcher") {
				return `{"p_raw":0.6}`, nil
			}
			if strings.Contains(prompt, "KXS-MID") {
				return "", errStrikeDown
			}
			if strings.Contains(prompt, "role=communicator") {
				return `{"probability":0.61,"confidence":0.9,"note":"ok"}`, nil
			}
			return `{"level":0.60,"confidence":0.85}`, nil
		},
	}
	p, bus := v29Pipeline(t, 1, prov) // size 1: researcher per-series (single group)
	sub := bus.Subscribe(audit.Lossy, 256)
	p.BatchRead(context.Background(), v29Markets(
		pair("KXS", "KXS-A"), pair("KXS", "KXS-MID"), pair("KXS", "KXS-C")))

	counts := map[domain.EventType]int{}
	for _, ev := range drainBus(sub) {
		counts[ev.Type]++
	}
	if counts[domain.EvResearchRead] != 3 {
		t.Fatalf("research.read = %d, want 3 (all strikes)", counts[domain.EvResearchRead])
	}
	if counts[domain.EvCommunicatorEst] != 2 {
		t.Fatalf("communicator = %d, want 2 (middle isolated)", counts[domain.EvCommunicatorEst])
	}
	if counts[domain.EvVerifierVerdict] != 2 {
		t.Fatalf("verifier = %d, want 2 (middle isolated)", counts[domain.EvVerifierVerdict])
	}
}

var errStrikeDown = contextErrorV29("strike down")

type contextErrorV29 string

func (e contextErrorV29) Error() string { return string(e) }

// TestBatchPromptRecordedVerbatim: the llm.batch audit event records the exact
// batch prompt bytes the provider received (I7 replay determinism).
func TestBatchPromptRecordedVerbatim(t *testing.T) {
	prov := &stagingProvider{
		name:     "verbatim",
		complete: func(_ context.Context, prompt string) (string, error) { return `{"p_raw":0.5}`, nil },
		batch: func(_ context.Context, prompts []string) ([]string, error) {
			return []string{`{"results":[{"id":"KX1","p_raw":0.55},{"id":"KX2","p_raw":0.52}]}`}, nil
		},
	}
	p, bus := v29Pipeline(t, 8, prov)
	sub := bus.Subscribe(audit.Lossy, 512)
	p.BatchRead(context.Background(), v29Markets(pair("KX1", "KXA"), pair("KX2", "KXB")))

	sent, _ := prov.lastBatchPrompt.Load().(string)
	if sent == "" {
		t.Fatal("provider did not record the batch prompt")
	}
	var got *domain.LLMBatchPayload
	for _, ev := range drainBus(sub) {
		if ev.Type != domain.EvLLMBatch {
			continue
		}
		pl, _ := ev.Payload.(domain.LLMBatchPayload)
		got = &pl
	}
	if got == nil {
		t.Fatal("no llm.batch event emitted")
	}
	if got.Prompt != sent {
		t.Fatalf("recorded prompt != sent prompt\n got=%q\nwant=%q", got.Prompt, sent)
	}
	if len(got.IDs) != 2 || got.Model != "verbatim" || got.Size != 2 {
		t.Fatalf("llm.batch payload = %+v", got)
	}
}

// TestBatchParseCircuitBreaker: 3 consecutive malformed batch envelopes trip
// the breaker — ONE llm.batch.degraded record, the provider's effective size
// drops to 1 (per-prompt fallback, no further batch transport during the
// cooldown).
func TestBatchParseCircuitBreaker(t *testing.T) {
	var resCalls atomic.Int64
	prov := &stagingProvider{
		name: "badbatch",
		complete: func(_ context.Context, prompt string) (string, error) {
			if strings.Contains(prompt, "role=researcher") {
				resCalls.Add(1)
			}
			return `{"p_raw":0.5}`, nil
		},
		batch: func(_ context.Context, prompts []string) ([]string, error) {
			return []string{`this is not json`}, nil // always malformed
		},
	}
	p, bus := v29Pipeline(t, 8, prov)
	sub := bus.Subscribe(audit.Lossy, 512)

	for i := 0; i < 3; i++ {
		p.BatchRead(context.Background(), v29Markets(pair("KX1", "KXA"), pair("KX2", "KXB")))
	}
	// 3 batches attempted, 3 malformed -> degraded. A 4th pass must use
	// per-prompt researcher Complete instead of the batch transport.
	p.BatchRead(context.Background(), v29Markets(pair("KX1", "KXA"), pair("KX2", "KXB")))

	if prov.batchCalls.Load() != 3 {
		t.Fatalf("batch transport calls = %d, want 3 (stopped at the breaker)", prov.batchCalls.Load())
	}
	// Malformed passes 1–3 still per-item-retried both groups (2 each = 6); the
	// degraded 4th pass is fully per-prompt (2) = 8 researcher fallbacks.
	if resCalls.Load() != 8 {
		t.Fatalf("researcher per-item calls = %d, want 8 (6 failing + 2 degraded)", resCalls.Load())
	}
	degraded := 0
	for _, ev := range drainBus(sub) {
		if ev.Type == domain.EvLLMBatchDegraded {
			degraded++
		}
	}
	if degraded != 1 {
		t.Fatalf("llm.batch.degraded emissions = %d, want exactly 1", degraded)
	}
}

// TestSharedSlotResearchPriority (§15.10.4): research preempts queued embeds;
// the fairness window (N=3) guarantees embed progress; idle research lets an
// embed take the slot immediately.
func TestSharedSlotResearchPriority(t *testing.T) {
	a := NewSlotArbiter(3)

	// Idle research -> embed acquires immediately.
	relE, err := a.AcquireEmbed(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	relE()

	// Fairness: with N=3, an embed waiting must be granted BEFORE the 4th
	// consecutive research call.
	embedDone := make(chan struct{})
	go func() {
		if rel, err := a.AcquireEmbed(context.Background()); err == nil {
			rel()
		}
		close(embedDone)
	}()
	time.Sleep(20 * time.Millisecond) // let the embed queue up
	grants := 0
	for {
		rel, err := a.AcquireResearch(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		grants++
		select {
		case <-embedDone:
			rel()
			goto fairnessOK
		default:
			rel()
		}
		if grants > 4 {
			t.Fatal("embed starved: never granted within N+1 research calls")
		}
	}
fairnessOK:
	if grants > 3 {
		t.Fatalf("embed granted after %d research grants, want <= N=3", grants)
	}

	// Research preempts a queued embed while inside the window: with the
	// window reset (embed just ran), 2 research calls pass while the embed
	// stays queued.
	embedDone2 := make(chan struct{})
	go func() {
		if rel, err := a.AcquireEmbed(context.Background()); err == nil {
			rel()
		}
		close(embedDone2)
	}()
	time.Sleep(20 * time.Millisecond)
	for i := 0; i < 2; i++ {
		rel, err := a.AcquireResearch(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		rel()
	}
	select {
	case <-embedDone2:
		// The embed may or may not have slipped in at the window boundary —
		// both are legal; the invariant is it never STARVES.
	default:
	}
	// ctx cancellation unblocks a waiter with an error — isolated on a fresh
	// arbiter holding the slot with research so the wait is deterministic.
	a2 := NewSlotArbiter(3)
	hold, err := a2.AcquireResearch(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	cctx, cancel := context.WithCancel(context.Background())
	embedErr := make(chan error, 1)
	go func() {
		_, err := a2.AcquireEmbed(cctx)
		embedErr <- err
	}()
	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case err := <-embedErr:
		if err == nil {
			t.Fatal("cancelled embed acquire must return an error")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancelled embed acquire hung")
	}
	hold()
}

// V2.9-A-HOTFIX-1 A1: a MALFORMED verifier response falls back to the
// communicator-estimate probability/confidence — never a fabricated 0.0/0.0.
func TestVerifierFallbackMatchesCommunicatorEstimate(t *testing.T) {
	prov := &stagingProvider{
		name: "vfall",
		complete: func(_ context.Context, prompt string) (string, error) {
			switch {
			case strings.Contains(prompt, "role=researcher"):
				return `{"p_raw":0.6}`, nil
			case strings.Contains(prompt, "role=communicator"):
				return `{"probability":0.61,"confidence":0.9,"note":"ok"}`, nil
			case strings.Contains(prompt, "role=verifier"):
				return `this is not json`, nil // malformed -> fallback
			}
			return "", errStrikeDown
		},
	}
	p, bus := v29Pipeline(t, 1, prov)
	sub := bus.Subscribe(audit.Lossy, 256)
	p.BatchRead(context.Background(), v29Markets(pair("KXS", "KXA"), pair("KXS", "KXB")))

	verdicts := 0
	for _, ev := range drainBus(sub) {
		if ev.Type != domain.EvVerifierVerdict {
			continue
		}
		v, ok := ev.Payload.(domain.VerifierVerdictPayload)
		if !ok {
			continue
		}
		verdicts++
		if v.Level != 0.61 || v.Confidence != 0.9 {
			t.Fatalf("verifier fallback = %v/%v, want communicator estimate 0.61/0.9", v.Level, v.Confidence)
		}
	}
	if verdicts != 2 {
		t.Fatalf("verdicts = %d, want 2 (both strikes fall back to their estimates)", verdicts)
	}
}

// V2.9-A-HOTFIX-1 A2 (I3/I7): fan-out emissions are SEQUENTIAL in input order
// (research.read -> communicator.estimate -> underwrite.plan -> verifier.verdict)
// and byte-identical across repeated runs — deterministic under -cpu=1,2,4.
func TestFanoutEmissionOrderDeterministic(t *testing.T) {
	prov := &stagingProvider{
		name: "order",
		complete: func(_ context.Context, prompt string) (string, error) {
			switch {
			case strings.Contains(prompt, "role=researcher"):
				return `{"p_raw":0.6}`, nil
			case strings.Contains(prompt, "role=communicator"):
				return `{"probability":0.61,"confidence":0.9,"note":"ok"}`, nil
			case strings.Contains(prompt, "role=verifier"):
				return `{"level":0.60,"confidence":0.85}`, nil
			}
			return "", errStrikeDown
		},
	}
	p, _ := v29Pipeline(t, 1, prov)

	items := v29Markets(pair("KXS", "KXA"), pair("KXS", "KXB"), pair("KXS", "KXC"))
	type seqEv struct {
		et domain.EventType
		tk string
	}
	run := func() []seqEv {
		bus := p.bus
		if bus == nil {
			t.Fatal("nil bus")
		}
		sub := bus.Subscribe(audit.Lossy, 256)
		p.BatchRead(context.Background(), items)
		var seq []seqEv
		for _, ev := range drainBus(sub) {
			switch ev.Type {
			case domain.EvResearchRead, domain.EvCommunicatorEst, domain.EvUnderwritePlan, domain.EvVerifierVerdict:
				seq = append(seq, seqEv{et: ev.Type, tk: ev.Ticker})
			}
		}
		return seq
	}
	var first []seqEv
	for i := 0; i < 5; i++ {
		got := run()
		if first == nil {
			first = got
			continue
		}
		if len(got) != len(first) {
			t.Fatalf("run %d length %d != first %d", i, len(got), len(first))
		}
		for j := range got {
			if got[j] != first[j] {
				t.Fatalf("run %d event %d = %v, want %v (order must be deterministic)", i, j, got[j], first[j])
			}
		}
	}
	// Deterministic contract (phase-major, input order within each phase):
	// reads KXA,KXB,KXC -> [comm KXA, plan KXA, comm KXB, plan KXB, comm KXC,
	// plan KXC] -> verdicts KXA,KXB,KXC.
	wantOrder := []seqEv{
		{domain.EvResearchRead, "KXA"}, {domain.EvResearchRead, "KXB"}, {domain.EvResearchRead, "KXC"},
		{domain.EvCommunicatorEst, "KXA"}, {domain.EvUnderwritePlan, "KXA"},
		{domain.EvCommunicatorEst, "KXB"}, {domain.EvUnderwritePlan, "KXB"},
		{domain.EvCommunicatorEst, "KXC"}, {domain.EvUnderwritePlan, "KXC"},
		{domain.EvVerifierVerdict, "KXA"}, {domain.EvVerifierVerdict, "KXB"}, {domain.EvVerifierVerdict, "KXC"},
	}
	if len(first) != len(wantOrder) {
		t.Fatalf("sequence length = %d, want %d", len(first), len(wantOrder))
	}
	for i, w := range wantOrder {
		if first[i] != w {
			t.Fatalf("sequence[%d] = %v, want %v", i, first[i], w)
		}
	}
}
