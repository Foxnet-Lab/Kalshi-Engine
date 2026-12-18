package embed

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/domain"
	"kalshi-v2/internal/memory"
)

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %s", msg)
}

// TestEmbedDedupeByFingerprint: duplicate book.record creates one job; a newer
// context fingerprint for the same ticker supersedes a still-pending job as
// done/last_error='superseded'.
func TestEmbedDedupeByFingerprint(t *testing.T) {
	s := mustStore(t)
	emb := NewQueuedEmbedder(nil, s, nil, NewDeterministicProvider(), 100)

	ev := sampleBookEvent("KXA")
	emb.OnEvent(ev)
	emb.OnEvent(ev) // duplicate same (ticker, fingerprint, model, version)

	jobs, err := s.EmbedJobsByTicker("KXA")
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs) != 1 {
		t.Fatalf("duplicate book.record created %d jobs, want 1", len(jobs))
	}
	if jobs[0].Status != memory.EmbedJobPending {
		t.Fatalf("job status = %s, want pending", jobs[0].Status)
	}

	// Newer fingerprint for the same ticker supersedes the pending row.
	emb.OnEvent(domain.Event{V: 1, TS: ev.TS, Type: domain.EvResearchRead, Ticker: "KXA",
		Payload: domain.ResearchReadPayload{PRaw: 0.71, ContextFingerprint: "fp-new"}})
	emb.OnEvent(ev)

	jobs, _ = s.EmbedJobsByTicker("KXA")
	if len(jobs) != 2 {
		t.Fatalf("jobs after new fingerprint = %d, want 2", len(jobs))
	}
	if jobs[0].Status != memory.EmbedJobDone || jobs[0].LastError != "superseded" {
		t.Fatalf("old pending job not superseded: %+v", jobs[0])
	}
	if jobs[1].Fingerprint != "fp-new" || jobs[1].Status != memory.EmbedJobPending {
		t.Fatalf("new job wrong: %+v", jobs[1])
	}
	if n, _ := s.PendingEmbedCount(); n != 1 {
		t.Fatalf("pending count = %d, want 1", n)
	}
}

// TestEmbedNoMixedVersions: AnalogQuery hard-errors naming both versions on a
// mismatch; probe vectors/rows must match exact version and dimension.
func TestEmbedNoMixedVersions(t *testing.T) {
	s := mustStore(t)
	ctx := context.Background()
	labelTS := time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC)

	det := NewDeterministicProvider()
	fi := NewFreeInferenceProvider(FreeInferenceConfig{APIKey: "k"})
	if det.Version() != "1.0" || det.Dim() != 8 {
		t.Fatalf("deterministic provider = %s/%d, want 1.0/8", det.Version(), det.Dim())
	}
	if fi.Version() != "2.0" || fi.Dim() != 1024 || fi.ID() != "bge-m3" {
		t.Fatalf("freeinference provider = %s/%s/%d, want bge-m3/2.0/1024", fi.ID(), fi.Version(), fi.Dim())
	}

	v2 := make([]float32, 1024)
	for i := range v2 {
		v2[i] = 0.01
	}
	if err := s.UpsertVector(memory.LabeledVector{Ticker: "KXBGE", VectorVersion: "2.0", Vec: v2, Domain: "d"}); err != nil {
		t.Fatal(err)
	}
	_, _ = s.SetSettleLabel("KXBGE", 0.7, labelTS, "exchange settle", true)

	// Store active 1.0 vs indexed 2.0 -> hard error naming both.
	if _, err := s.AnalogQuery(ctx, "d", make([]float32, 1024), labelTS.Add(time.Hour), 5); err == nil ||
		!strings.Contains(err.Error(), "1.0") || !strings.Contains(err.Error(), "2.0") {
		t.Fatalf("mismatch error = %v, want both 1.0 and 2.0 named", err)
	}
	s.SetVectorVersion("2.0")
	res, err := s.AnalogQuery(ctx, "d", v2, labelTS.Add(time.Hour), 5)
	if err != nil || len(res.Hits) != 1 || res.Hits[0].Ticker != "KXBGE" {
		t.Fatalf("matching v2 query = %+v err=%v", res.Hits, err)
	}
	// Dimension mismatch rejected on query read.
	if _, err := s.AnalogQuery(ctx, "d", make([]float32, 8), labelTS.Add(time.Hour), 5); err == nil {
		t.Fatal("dimension mismatch query accepted")
	}
	// Mixing a 1.0 row into the same index is a hard error too.
	if err := s.UpsertVector(memory.LabeledVector{Ticker: "KXV1", VectorVersion: "1.0", Vec: make([]float32, 8), Domain: "d"}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AnalogQuery(ctx, "d", v2, labelTS.Add(time.Hour), 5); err == nil ||
		!strings.Contains(err.Error(), "1.0") || !strings.Contains(err.Error(), "2.0") {
		t.Fatalf("mixed index error = %v, want both versions named", err)
	}
}

type panicProvider struct{ calls int }

func (p *panicProvider) ID() string      { return "panic" }
func (p *panicProvider) Dim() int        { return 1024 }
func (p *panicProvider) Version() string { return "2.0" }
func (p *panicProvider) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	p.calls++
	panic("embedder must never be called during replay")
}

// TestEmbedReplayNoNetwork: replay reads stored vectors from vector_records;
// the provider is never invoked (a panicking provider completes cleanly).
func TestEmbedReplayNoNetwork(t *testing.T) {
	s := mustStore(t)
	dir := t.TempDir()
	bus, err := audit.NewBus(dir, "replay")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = bus.Close() }()

	book := sampleBookEvent("KXA")
	rawBook, _ := json.Marshal(book)
	if err := s.RecordMarket("KXA", "book", rawBook, book.TS, 1); err != nil {
		t.Fatal(err)
	}
	settle := domain.Event{V: 1, TS: book.TS.Add(time.Hour), Type: domain.EvSettle, Ticker: "KXA",
		Payload: domain.SettlePayload{Outcome: "yes"}}
	rawSettle, _ := json.Marshal(settle)
	if err := s.RecordMarket("KXA", "settle", rawSettle, settle.TS, 1); err != nil {
		t.Fatal(err)
	}

	pp := &panicProvider{}
	emb := NewQueuedEmbedder(bus, s, nil, pp, 100)
	if err := emb.RebuildIndex(context.Background()); err != nil {
		t.Fatalf("replay RebuildIndex with panicking provider: %v", err)
	}
	if pp.calls != 0 {
		t.Fatalf("provider called %d times during replay, want 0", pp.calls)
	}
	vec, ok := s.Vector("KXA")
	if !ok || len(vec.Vec) != 8 {
		t.Fatalf("stored vector missing/wrong dim: ok=%v len=%d", ok, len(vec.Vec))
	}
	res, err := s.AnalogQuery(context.Background(), "sports.nfl", make([]float32, 8), settle.TS.Add(time.Hour), 5)
	if err != nil || len(res.Hits) != 1 || res.Hits[0].Ticker != "KXA" {
		t.Fatalf("stored-vector replay query = %+v err=%v", res.Hits, err)
	}
}

// TestEmbedBackpressure: at queue_cap the oldest pending row is FIFO
// tail-dropped as failed/'queue_overflow'; dropped_total increments.
func TestEmbedBackpressure(t *testing.T) {
	s := mustStore(t)
	base := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
	capN := 3
	var last memory.EmbedEnqueueResult
	for i := 1; i <= capN+1; i++ {
		job := memory.EmbedJob{
			Ticker: "KX" + string(rune('A'+i-1)), Fingerprint: "fp",
			AsOf: base.Add(time.Duration(i) * time.Second),
			Text: "text", TokenEst: 2, Model: "bge-m3", VectorVersion: "2.0",
			CreatedAt: base.Add(time.Duration(i) * time.Second),
		}
		res, err := s.EnqueueEmbedJob(job, capN, base.Add(time.Duration(i)*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		last = res
	}
	if len(last.Dropped) != 1 || last.Dropped[0].Ticker != "KXA" ||
		last.Dropped[0].Status != memory.EmbedJobFailed || last.Dropped[0].LastError != "queue_overflow" {
		t.Fatalf("FIFO tail-drop wrong: %+v", last.Dropped)
	}
	if n, _ := s.PendingEmbedCount(); n != capN {
		t.Fatalf("pending count = %d, want %d", n, capN)
	}
	dropped, _ := s.EmbedDroppedTotal()
	if dropped != 1 {
		t.Fatalf("dropped_total = %d, want 1", dropped)
	}
	pending, err := s.PendingEmbedJobs(base.Add(time.Hour), 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != capN || pending[0].Ticker != "KXB" || pending[len(pending)-1].Ticker != "KXD" {
		t.Fatalf("pending order after FIFO drop = %+v", pending)
	}
	oldest, ok, err := s.OldestPendingEmbedAge(base.Add(time.Hour))
	if err != nil || !ok || oldest <= 0 {
		t.Fatalf("oldest pending age = %v ok=%v err=%v", oldest, ok, err)
	}
}

// TestEmbedFallbackOnMissingKey: absent FREEINFERENCE_API_KEY falls back to the
// deterministic 1.0 provider with no error spam and no mixed index.
func TestEmbedFallbackOnMissingKey(t *testing.T) {
	p, fallback, err := NewProviderWithInfo(ProviderConfig{Provider: "freeinference", APIKey: ""})
	if err != nil {
		t.Fatalf("missing key should fallback cleanly, got err=%v", err)
	}
	if !fallback || p.ID() != "deterministic" || p.Dim() != 8 || p.Version() != "1.0" {
		t.Fatalf("fallback provider = %+v fallback=%v, want deterministic 1.0/8", p, fallback)
	}
	vecs, err := p.Embed(context.Background(), []string{"market a", "market b"})
	if err != nil || len(vecs) != 2 || len(vecs[0]) != 8 || len(vecs[1]) != 8 {
		t.Fatalf("fallback deterministic embed = %d vectors err=%v", len(vecs), err)
	}
	// NewProvider (without info) also returns deterministic, never nil.
	p2, err := NewProvider(ProviderConfig{Provider: "freeinference"})
	if err != nil || p2.ID() != "deterministic" || p2.Version() != "1.0" {
		t.Fatalf("NewProvider missing key = %v err=%v", p2, err)
	}
	// With a key the hosted config resolves to bge-m3/2.0/1024 (no network call).
	p3, fallback3, err := NewProviderWithInfo(ProviderConfig{Provider: "freeinference", APIKey: "test-key"})
	if err != nil || fallback3 || p3.ID() != "bge-m3" || p3.Version() != "2.0" || p3.Dim() != 1024 {
		t.Fatalf("freeinference provider = %+v fallback=%v err=%v", p3, fallback3, err)
	}
}

// TestEmbedInflightCrashRecovery: inflight rows at boot reset to pending
// without consuming retry budget, then drain cleanly.
func TestEmbedInflightCrashRecovery(t *testing.T) {
	s := mustStore(t)
	now := time.Now().UTC().Add(-2 * time.Second)
	res, err := s.EnqueueEmbedJob(memory.EmbedJob{
		Ticker: "KXR", Fingerprint: "fp", AsOf: now, Text: "recover me", TokenEst: 3,
		Model: "deterministic", VectorVersion: "1.0", Attempts: 2,
		CreatedAt: now, UpdatedAt: now,
	}, 100, now)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.ClaimEmbedJobs([]int64{res.Job.ID}, now); err != nil {
		t.Fatal(err)
	}
	if j, _, _ := s.EmbedJob(res.Job.ID); j.Status != memory.EmbedJobInflight {
		t.Fatalf("precondition status = %s, want inflight", j.Status)
	}

	var logMu sync.Mutex
	var logs []string
	w, err := NewJobWorker(WorkerConfig{
		Store: s, Provider: NewDeterministicProvider(),
		FlushMS: 1, HeartbeatInterval: time.Hour,
		Logf: func(format string, args ...any) {
			logMu.Lock()
			logs = append(logs, fmt.Sprintf(format, args...))
			logMu.Unlock()
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	doneCh := make(chan struct{})
	go func() { w.Run(ctx); close(doneCh) }()

	waitUntil(t, 2*time.Second, func() bool {
		j, ok, _ := s.EmbedJob(res.Job.ID)
		return ok && j.Status == memory.EmbedJobDone
	}, "inflight job recovery/drain")
	j, _, _ := s.EmbedJob(res.Job.ID)
	if j.Attempts != 2 {
		t.Fatalf("crash recovery consumed retry budget: attempts=%d, want 2 unchanged", j.Attempts)
	}
	if vec, ok := s.Vector("KXR"); !ok || len(vec.Vec) != 8 || vec.VectorVersion != "1.0" {
		t.Fatalf("recovered job vector missing/wrong: ok=%v %+v", ok, vec)
	}
	cancel()
	<-doneCh
	logMu.Lock()
	sawRecoverLog := false
	for _, l := range logs {
		if strings.Contains(l, "reset 1 inflight embed_jobs") && strings.Contains(l, "at-least-once") {
			sawRecoverLog = true
		}
	}
	logMu.Unlock()
	if !sawRecoverLog {
		t.Fatalf("boot crash-recovery row count not logged: %v", logs)
	}

	// Direct sweep semantics: inflight -> pending, attempts unchanged.
	r2, _ := s.EnqueueEmbedJob(memory.EmbedJob{Ticker: "KX2", Fingerprint: "fp", AsOf: now,
		Text: "x", TokenEst: 1, Model: "deterministic", VectorVersion: "1.0", Attempts: 1}, 100, now)
	_ = s.ClaimEmbedJobs([]int64{r2.Job.ID}, now)
	n, err := s.RecoverInflightEmbedJobs(now.Add(time.Second))
	if err != nil || n != 1 {
		t.Fatalf("recovery sweep = %d err=%v", n, err)
	}
	j2, _, _ := s.EmbedJob(r2.Job.ID)
	if j2.Status != memory.EmbedJobPending || j2.Attempts != 1 {
		t.Fatalf("swept row = %+v, want pending attempts=1", j2)
	}
}

type recordingProvider struct {
	mu    sync.Mutex
	calls int
	texts [][]string
	delay time.Duration
}

func (p *recordingProvider) ID() string      { return "bge-m3" }
func (p *recordingProvider) Dim() int        { return 1024 }
func (p *recordingProvider) Version() string { return "2.0" }
func (p *recordingProvider) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	if p.delay > 0 {
		time.Sleep(p.delay)
	}
	p.mu.Lock()
	p.calls++
	p.texts = append(p.texts, append([]string(nil), texts...))
	p.mu.Unlock()
	out := make([][]float32, len(texts))
	for i := range out {
		v := make([]float32, 1024)
		v[i%1024] = 1
		out[i] = v
	}
	return out, nil
}

// TestEmbedWorkerBatchAndHeartbeat: a batch writes dynamic 1024-d vectors,
// emits embed.request without raw text, and heartbeat observability.
func TestEmbedWorkerBatchAndHeartbeat(t *testing.T) {
	s := mustStore(t)
	dir := t.TempDir()
	bus, err := audit.NewBus(dir, "r")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = bus.Close() }()
	sub := bus.Subscribe(audit.Lossy, 128)

	rp := &recordingProvider{}
	now := time.Now().UTC().Add(-5 * time.Second)
	prov := NewQueuedEmbedder(bus, s, nil, rp, 100)
	for i, tk := range []string{"KXA", "KXB"} {
		ev := sampleBookEvent(tk)
		ev.TS = now.Add(time.Duration(i) * time.Millisecond)
		prov.OnEvent(ev)
	}
	w, err := NewJobWorker(WorkerConfig{
		Bus: bus, Store: s, Provider: rp,
		BatchMax: 8, BatchTokens: 8000, FlushMS: 1,
		HeartbeatInterval: 10 * time.Millisecond,
		Now:               func() time.Time { return time.Now().UTC() },
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go w.Run(ctx)

	waitUntil(t, 2*time.Second, func() bool { return s.VectorCount() == 2 }, "two batch vectors")
	for _, tk := range []string{"KXA", "KXB"} {
		v, ok := s.Vector(tk)
		if !ok || len(v.Vec) != 1024 || v.VectorVersion != "2.0" {
			t.Fatalf("vector %s = ok=%v len=%d version=%s", tk, ok, len(v.Vec), v.VectorVersion)
		}
	}
	// Wait for a heartbeat event on the lossy subscriber.
	sawHeartbeat, sawRequest := false, false
	deadline := time.After(2 * time.Second)
	for !(sawHeartbeat && sawRequest) {
		select {
		case ev := <-sub:
			switch ev.Type {
			case domain.EvEmbedHeartbeat:
				if p, ok := ev.Payload.(domain.EmbedHeartbeatPayload); ok {
					sawHeartbeat = true
					_ = p
				}
			case domain.EvEmbedRequest:
				if p, ok := ev.Payload.(domain.EmbedRequestPayload); ok {
					sawRequest = true
					if len(p.JobIDs) == 0 || len(p.TextHashes) != len(p.JobIDs) ||
						p.Model != "bge-m3" || p.VectorVersion != "2.0" {
						t.Fatalf("embed.request payload wrong: %+v", p)
					}
				}
			}
		case <-deadline:
			t.Fatalf("missing events heartbeat=%v request=%v", sawHeartbeat, sawRequest)
		}
	}
	// JSONL embedding request must not duplicate raw job text.
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".jsonl") {
			continue
		}
		raw, _ := os.ReadFile(filepath.Join(dir, e.Name()))
		if strings.Contains(string(raw), `"ticker: KXA`) {
			t.Fatalf("embed.request duplicated raw text into audit JSONL: %s", raw)
		}
	}
}

type failProvider struct {
	mu    sync.Mutex
	calls int
	code  int
}

func (p *failProvider) ID() string      { return "bge-m3" }
func (p *failProvider) Dim() int        { return 1024 }
func (p *failProvider) Version() string { return "2.0" }
func (p *failProvider) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	p.mu.Lock()
	p.calls++
	code := p.code
	p.mu.Unlock()
	return nil, &ProviderError{StatusCode: code, Body: "simulated failure"}
}

func TestEmbedWorkerRetryBackoffAndCircuit(t *testing.T) {
	s := mustStore(t)
	dir := t.TempDir()
	bus, err := audit.NewBus(dir, "r")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = bus.Close() }()
	sub := bus.Subscribe(audit.Lossy, 64)

	base := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
	fp := &failProvider{code: 500}
	var clockMu sync.Mutex
	clock := base.Add(time.Second)
	nowFn := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return clock
	}
	jr, err := s.EnqueueEmbedJob(memory.EmbedJob{
		Ticker: "KXF", Fingerprint: "fp", AsOf: base, Text: "fail me", TokenEst: 2,
		Model: "bge-m3", VectorVersion: "2.0", CreatedAt: base, UpdatedAt: base,
	}, 100, base)
	if err != nil {
		t.Fatal(err)
	}
	w, err := NewJobWorker(WorkerConfig{
		Bus: bus, Store: s, Provider: fp, FlushMS: 1, MaxAttempts: 5,
		RetryBase: 500 * time.Millisecond, RetryCap: 30 * time.Second,
		CircuitThreshold: 5 * time.Minute, Now: nowFn,
		Jitter: func() float64 { return 0.5 },
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	w.ProcessOnce(ctx) // failure 1 -> pending attempts=1 with ~500ms backoff
	j, _, _ := s.EmbedJob(jr.Job.ID)
	if j.Status != memory.EmbedJobPending || j.Attempts != 1 {
		t.Fatalf("after first retryable failure = %+v", j)
	}
	// Advance past backoff and beyond the 5m outage threshold -> second failure
	// opens the circuit and emits one embed.degraded.
	clockMu.Lock()
	clock = base.Add(6 * time.Minute)
	clockMu.Unlock()
	w.ProcessOnce(ctx)
	j, _, _ = s.EmbedJob(jr.Job.ID)
	if j.Status != memory.EmbedJobPending || j.Attempts != 2 {
		t.Fatalf("after second retryable failure = %+v", j)
	}
	degraded := 0
	draining := true
	for draining {
		select {
		case ev := <-sub:
			if ev.Type == domain.EvEmbedDegraded {
				degraded++
			}
		default:
			draining = false
		}
	}
	if degraded != 1 {
		t.Fatalf("embed.degraded count = %d, want 1", degraded)
	}
	// While circuit is open (within its window), no provider calls happen.
	callsBefore := fp.calls
	clockMu.Lock()
	clock = clock.Add(time.Second)
	clockMu.Unlock()
	w.ProcessOnce(ctx)
	if fp.calls != callsBefore {
		t.Fatalf("provider called while circuit open: %d -> %d", callsBefore, fp.calls)
	}
	// Non-retryable 4xx fails immediately without consuming more attempts.
	s2 := mustStore(t)
	j4, _ := s2.EnqueueEmbedJob(memory.EmbedJob{Ticker: "KX4", Fingerprint: "fp", AsOf: base,
		Text: "bad", TokenEst: 2, Model: "bge-m3", VectorVersion: "2.0", CreatedAt: base, UpdatedAt: base}, 100, base)
	fp4 := &failProvider{code: 400}
	w4, _ := NewJobWorker(WorkerConfig{Store: s2, Provider: fp4, FlushMS: 1, MaxAttempts: 5,
		Now: func() time.Time { return base.Add(time.Second) }})
	w4.ProcessOnce(ctx)
	j4b, _, _ := s2.EmbedJob(j4.Job.ID)
	if j4b.Status != memory.EmbedJobFailed || j4b.Attempts != 1 {
		t.Fatalf("400 must fail immediately: %+v", j4b)
	}
}

func TestBuildEmbedTextPointInTimeAndCap(t *testing.T) {
	asOf := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
	bid, nobid := 0.48, 0.50
	in := EmbedTextInput{
		Ticker: "KXT", ContextFingerprint: "fp-1", Series: "KXS", Domain: "sports.nfl",
		Category: "Sports-NFL", AsOf: asOf,
		Book:            domain.Book{YesBid: &bid, NoBid: &nobid, YesAsk: 0.50, NoAsk: 0.52, YesSize: 100, NoSize: 100},
		ResearchSummary: "operator note: secret account_id 9988\nbullish fundamentals",
		ResearchAt:      asOf.Add(-time.Minute),
		Facts: []TextFact{
			{At: asOf.Add(-time.Hour), Kind: "injury", Text: "player out"},
			{At: asOf.Add(time.Hour), Kind: "injury", Text: "FUTURE LOOKAHEAD"},
			{At: asOf.Add(-time.Hour), Kind: "note", Text: "operator note: do not embed", SourceTier: "operator"},
			{At: asOf.Add(-time.Hour), Kind: "stat", Text: "FREEINFERENCE_API_KEY=sk-secret"},
		},
	}
	text, tokens, trunc := BuildEmbedText(in)
	if trunc || tokens > 8000 {
		t.Fatalf("small text truncated=%v tokens=%d", trunc, tokens)
	}
	for _, want := range []string{"KXT", "fp-1", "sports.nfl", "player out", "bullish fundamentals"} {
		if !strings.Contains(text, want) {
			t.Fatalf("embed text missing %q:\n%s", want, text)
		}
	}
	for _, bad := range []string{"FUTURE LOOKAHEAD", "operator note", "account_id", "FREEINFERENCE_API_KEY", "sk-secret"} {
		if strings.Contains(text, bad) {
			t.Fatalf("embed text leaked/excluded %q:\n%s", bad, text)
		}
	}
	// Hard cap: long text truncates at a sentence boundary with truncated=true.
	long := strings.Repeat("This is a long market context sentence. ", 1200)
	text2, tokens2, trunc2 := BuildEmbedText(EmbedTextInput{Ticker: "KXL", AsOf: asOf, ResearchSummary: long, MaxTokens: 8000})
	if !trunc2 {
		t.Fatal("long text not marked truncated")
	}
	if tokens2 > 8000 {
		t.Fatalf("long text tokens=%d > 8000", tokens2)
	}
	if !strings.HasSuffix(text2, ".") {
		t.Fatalf("long text not truncated at sentence boundary: ...%q", text2[len(text2)-40:])
	}
}

// TestEmbedPartialProviderResponse: a partial OpenAI-compatible response
// (fewer data rows than input texts) is rejected strictly as a whole batch
// (retryable) — never silently mapped by array position.
func TestEmbedPartialProviderResponse(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req freeInferenceRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "bad json", 400)
			return
		}
		if len(req.Input) != 2 {
			http.Error(w, "want 2 inputs", 400)
			return
		}
		vec := make([]float32, 1024)
		// Only one row for two inputs: partial response.
		body, _ := json.Marshal(map[string]any{
			"data": []map[string]any{{"index": 0, "embedding": vec}},
		})
		_, _ = w.Write(body)
	}))
	defer srv.Close()
	p := NewFreeInferenceProvider(FreeInferenceConfig{
		BaseURL: srv.URL + "/v1", APIKey: "k", HTTPClient: srv.Client(),
	})
	out, err := p.Embed(context.Background(), []string{"text-a", "text-b"})
	if err == nil {
		t.Fatalf("partial provider response accepted: out=%d vectors", len(out))
	}
	if out != nil {
		t.Fatalf("partial response returned vectors: %d", len(out))
	}
	if !strings.Contains(err.Error(), "returned 1 embeddings for 2 texts") {
		t.Fatalf("partial response error = %v", err)
	}
	if !IsRetryableEmbedError(err) {
		t.Fatalf("partial response must be retryable (strict whole-batch retry): %v", err)
	}
}

func TestFreeInferenceProviderHTTP(t *testing.T) {
	var gotPath, gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		var req freeInferenceRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "bad json", 400)
			return
		}
		if req.Model != "bge-m3" || len(req.Input) != 2 {
			http.Error(w, "bad request", 400)
			return
		}
		if r.Header.Get("X-Test-429") == "1" {
			w.Header().Set("Retry-After", "7")
			http.Error(w, "rate limited", 429)
			return
		}
		vec := make([]float32, 1024)
		bb, _ := json.Marshal(map[string]any{
			"data": []map[string]any{
				{"index": 1, "embedding": vec},
				{"index": 0, "embedding": vec},
			},
		})
		_, _ = w.Write(bb)
	}))
	defer srv.Close()
	p := NewFreeInferenceProvider(FreeInferenceConfig{BaseURL: srv.URL + "/v1", APIKey: "k", HTTPClient: srv.Client()})
	out, err := p.Embed(context.Background(), []string{"a", "b"})
	if err != nil || len(out) != 2 || len(out[0]) != 1024 {
		t.Fatalf("freeinference Embed = %d vectors err=%v", len(out), err)
	}
	if gotPath != "/v1/embeddings" || gotAuth != "Bearer k" {
		t.Fatalf("request path/auth = %q/%q", gotPath, gotAuth)
	}
	// 429 classification + Retry-After extraction.
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/embeddings", strings.NewReader(`{"model":"bge-m3","input":["a"]}`))
	req.Header.Set("X-Test-429", "1")
	resp, err := srv.Client().Do(req)
	if err == nil {
		resp.Body.Close()
	}
	pe := &ProviderError{StatusCode: 429, RetryAfter: 7 * time.Second}
	if !IsRetryableEmbedError(pe) || RetryAfterOf(pe) != 7*time.Second {
		t.Fatal("429 retry classification/Retry-After broken")
	}
	if IsRetryableEmbedError(&ProviderError{StatusCode: 400}) {
		t.Fatal("400 must be immediately non-retryable")
	}
}
