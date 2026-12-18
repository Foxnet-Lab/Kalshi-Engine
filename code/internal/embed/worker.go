// v2.9 §15.10 durable embed_jobs worker: single in-flight batch, slot-arbiter
// hook, token-budgeted batching, retry/backoff/circuit breaker, backpressure
// telemetry, and 15s heartbeat.
package embed

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math"
	"math/rand"
	"sort"
	"sync"
	"time"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/domain"
	"kalshi-v2/internal/memory"
)

// WorkerConfig configures the durable embedding worker.
type WorkerConfig struct {
	Bus               *audit.Bus
	Store             *memory.Store
	Provider          Provider
	Meta              func(ticker string) (domainName, category, series string)
	BatchMax          int
	BatchTokens       int
	FlushMS           int
	MaxInflight       int // single in-flight request is enforced
	MaxAttempts       int
	QueueCap          int
	HeartbeatInterval time.Duration
	AcquireSlot       func(ctx context.Context) (func(), error)
	RetryBase         time.Duration
	RetryCap          time.Duration
	CircuitThreshold  time.Duration
	Now               func() time.Time
	Jitter            func() float64                   // optional [0,1) jitter source (tests)
	Logf              func(format string, args ...any) // optional boot/recovery logger
}

// DefaultWorkerConfig returns the §18.3 defaults.
func DefaultWorkerConfig() WorkerConfig {
	return WorkerConfig{
		BatchMax: 32, BatchTokens: 8000, FlushMS: 250, MaxInflight: 1,
		MaxAttempts: 5, QueueCap: 1000, HeartbeatInterval: 15 * time.Second,
		RetryBase: 500 * time.Millisecond, RetryCap: 30 * time.Second,
		CircuitThreshold: 5 * time.Minute,
	}
}

// JobWorker drains embed_jobs one batch at a time.
type JobWorker struct {
	cfg WorkerConfig

	mu              sync.Mutex
	inflight        int
	latenciesMS     []float64
	requestTimes    []time.Time
	tokenEvents     []tokenEvent
	errorTimes      []time.Time
	lastSuccess     time.Time
	outageSince     time.Time
	circuitOpen     bool
	circuitUntil    time.Time
	degradedEmitted bool
	rng             *rand.Rand
}

type tokenEvent struct {
	at     time.Time
	tokens int
}

// NewJobWorker validates config and defaults.
func NewJobWorker(cfg WorkerConfig) (*JobWorker, error) {
	def := DefaultWorkerConfig()
	if cfg.Store == nil {
		return nil, errors.New("embed worker: Store is required")
	}
	if cfg.Provider == nil {
		cfg.Provider = NewDeterministicProvider()
	}
	if cfg.BatchMax <= 0 {
		cfg.BatchMax = def.BatchMax
	}
	if cfg.BatchTokens <= 0 {
		cfg.BatchTokens = def.BatchTokens
	}
	if cfg.FlushMS <= 0 {
		cfg.FlushMS = def.FlushMS
	}
	if cfg.MaxInflight <= 0 {
		cfg.MaxInflight = 1
	}
	if cfg.MaxInflight > 1 {
		// §15.10.2: one worker, one in-flight request. Never unbounded fan-out.
		cfg.MaxInflight = 1
	}
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = def.MaxAttempts
	}
	if cfg.QueueCap <= 0 {
		cfg.QueueCap = def.QueueCap
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = def.HeartbeatInterval
	}
	if cfg.RetryBase <= 0 {
		cfg.RetryBase = def.RetryBase
	}
	if cfg.RetryCap <= 0 {
		cfg.RetryCap = def.RetryCap
	}
	if cfg.CircuitThreshold <= 0 {
		cfg.CircuitThreshold = def.CircuitThreshold
	}
	if cfg.Now == nil {
		cfg.Now = func() time.Time { return time.Now().UTC() }
	}
	if cfg.Logf == nil {
		cfg.Logf = log.Printf
	}
	return &JobWorker{cfg: cfg, rng: rand.New(rand.NewSource(1))}, nil
}

func (w *JobWorker) logf(format string, args ...any) {
	if w.cfg.Logf != nil {
		w.cfg.Logf(format, args...)
	}
}

// Provider returns the worker's provider (tests/telemetry).
func (w *JobWorker) Provider() Provider { return w.cfg.Provider }

// RecoverInflight runs the startup/SIGTERM crash-recovery sweep (inflight ->
// pending, attempts unchanged). Intentional at-least-once semantics: the
// previous process may or may not have reached the provider before dying, so
// the row is re-sent on boot rather than dropped; a clean SIGTERM therefore
// never burns retry budget. Returns the recovered row count.
func (w *JobWorker) RecoverInflight() (int64, error) {
	n, err := w.cfg.Store.RecoverInflightEmbedJobs(w.cfg.Now().UTC())
	if err != nil {
		return n, err
	}
	w.logf("embed worker: crash recovery reset %d inflight embed_jobs -> pending (at-least-once resend, attempts unchanged)", n)
	return n, nil
}

// ProcessOnce performs one poll/batch cycle (tests/manual drain helpers).
func (w *JobWorker) ProcessOnce(ctx context.Context) { w.tick(ctx) }

// Run recovers stranded inflight rows then drains the queue until ctx is done.
// On clean shutdown it runs the recovery sweep again so no inflight row is left.
func (w *JobWorker) Run(ctx context.Context) {
	if _, err := w.RecoverInflight(); err != nil {
		w.logf("embed worker: crash recovery error: %v", err)
		// heartbeat still emits; next retry may recover
	}
	heartbeat := time.NewTicker(w.cfg.HeartbeatInterval)
	defer heartbeat.Stop()
	poll := time.NewTicker(5 * time.Millisecond)
	defer poll.Stop()
	w.emitHeartbeat() // immediate boot telemetry
	for {
		select {
		case <-ctx.Done():
			_, _ = w.RecoverInflight()
			return
		case <-heartbeat.C:
			w.emitHeartbeat()
		case <-poll.C:
			if ctx.Err() != nil {
				_, _ = w.RecoverInflight()
				return
			}
			w.tick(ctx)
		}
	}
}

func (w *JobWorker) tick(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	now := w.cfg.Now().UTC()
	if w.circuitBlocked(now) {
		return
	}
	// Single in-flight request: never start a second batch while one is active.
	w.mu.Lock()
	if w.inflight > 0 {
		w.mu.Unlock()
		return
	}
	w.mu.Unlock()

	limit := w.cfg.BatchMax
	if limit < 1 {
		limit = 1
	}
	pending, err := w.cfg.Store.PendingEmbedJobs(now, limit)
	if err != nil || len(pending) == 0 {
		return
	}
	batch, tokens := w.packBatch(pending)
	if len(batch) == 0 {
		return
	}
	// Flush window since first pending job, unless batch-max or token budget
	// already forces a flush.
	first := pending[0]
	age := time.Duration(0)
	if !first.CreatedAt.IsZero() {
		age = now.Sub(first.CreatedAt)
	} else {
		age = time.Duration(w.cfg.FlushMS) * time.Millisecond
	}
	if len(batch) < w.cfg.BatchMax && tokens < w.cfg.BatchTokens &&
		age < time.Duration(w.cfg.FlushMS)*time.Millisecond {
		return
	}

	release := func() {}
	if w.cfg.AcquireSlot != nil {
		var aerr error
		release, aerr = w.cfg.AcquireSlot(ctx)
		if aerr != nil {
			// Slot unavailable (e.g. research priority). Leave pending; next tick retries.
			if release != nil {
				release()
			}
			return
		}
		if release == nil {
			release = func() {}
		}
	}
	defer release()

	ids := make([]int64, len(batch))
	texts := make([]string, len(batch))
	hashes := make([]string, len(batch))
	for i, j := range batch {
		ids[i] = j.ID
		texts[i] = j.Text
		hashes[i] = j.TextHash
	}
	if err := w.cfg.Store.ClaimEmbedJobs(ids, now); err != nil {
		return
	}
	w.mu.Lock()
	w.inflight = 1
	w.mu.Unlock()
	defer func() {
		w.mu.Lock()
		w.inflight = 0
		w.mu.Unlock()
	}()

	w.publish(domain.EvEmbedRequest, "embedder", "", "", domain.EmbedRequestPayload{
		JobIDs: ids, TextHashes: hashes, TokenCount: tokens,
		Model: w.cfg.Provider.ID(), VectorVersion: w.cfg.Provider.Version(),
	})

	start := time.Now()
	out, err := w.cfg.Provider.Embed(ctx, texts)
	elapsedMS := float64(time.Since(start).Microseconds()) / 1000.0
	now = w.cfg.Now().UTC()
	w.recordRequest(now, tokens, elapsedMS)

	if err == nil {
		if verr := validateEmbeddings(out, len(batch), w.cfg.Provider.Dim()); verr != nil {
			err = &ProviderError{StatusCode: 502, Body: verr.Error()}
		}
	}
	if err != nil {
		w.handleFailure(batch, now, err)
		return
	}

	for i, j := range batch {
		dm, cat, series := "", "", ""
		if w.cfg.Meta != nil {
			dm, cat, series = w.cfg.Meta(j.Ticker)
		}
		if uerr := w.cfg.Store.UpsertVector(memory.LabeledVector{
			Ticker: j.Ticker, VectorVersion: w.cfg.Provider.Version(), Vec: out[i],
			Domain: dm, Category: cat, Series: series,
		}); uerr != nil {
			// Storage failure: retry/fail this job through normal attempt logic.
			w.handleFailure([]memory.EmbedJob{j}, now, uerr)
			continue
		}
		if cerr := w.cfg.Store.CompleteEmbedJob(j.ID, now); cerr != nil {
			continue
		}
		j.Status = memory.EmbedJobDone
		j.LastError = ""
		w.publish(domain.EvEmbedJob, "embedder", j.Ticker, j.CorrID, domain.EmbedJobPayload{
			Phase: "done", JobID: j.ID, Ticker: j.Ticker, Fingerprint: j.Fingerprint,
			TextHash: j.TextHash, Model: j.Model, VectorVersion: j.VectorVersion,
			Status: memory.EmbedJobDone,
		})
	}
	w.recordSuccess(now)
}

func validateEmbeddings(out [][]float32, wantN, wantDim int) error {
	if len(out) != wantN {
		return fmt.Errorf("provider returned %d vectors for %d jobs", len(out), wantN)
	}
	for i, v := range out {
		if len(v) != wantDim {
			return fmt.Errorf("provider vector[%d] dim %d != %d", i, len(v), wantDim)
		}
	}
	return nil
}

func (w *JobWorker) packBatch(pending []memory.EmbedJob) ([]memory.EmbedJob, int) {
	var batch []memory.EmbedJob
	tokens := 0
	for _, j := range pending {
		if len(batch) >= w.cfg.BatchMax {
			break
		}
		if len(batch) > 0 && tokens+j.TokenEst > w.cfg.BatchTokens {
			break
		}
		batch = append(batch, j)
		tokens += j.TokenEst
	}
	return batch, tokens
}

func (w *JobWorker) handleFailure(batch []memory.EmbedJob, now time.Time, err error) {
	retryable := IsRetryableEmbedError(err)
	retryAfter := RetryAfterOf(err)
	w.recordError(now)
	errStr := err.Error()
	for _, j := range batch {
		attempts := j.Attempts + 1
		if !retryable || attempts >= w.cfg.MaxAttempts {
			_ = w.cfg.Store.FailEmbedJob(j.ID, attempts, errStr, now)
			j.Status = memory.EmbedJobFailed
			j.LastError = errStr
			j.Attempts = attempts
			w.publish(domain.EvEmbedJob, "embedder", j.Ticker, j.CorrID, domain.EmbedJobPayload{
				Phase: "failed", JobID: j.ID, Ticker: j.Ticker, Fingerprint: j.Fingerprint,
				TextHash: j.TextHash, Model: j.Model, VectorVersion: j.VectorVersion,
				Status: memory.EmbedJobFailed, Attempts: attempts, LastError: errStr,
			})
			continue
		}
		delay := w.backoffDelay(attempts, retryAfter)
		_ = w.cfg.Store.RetryEmbedJob(j.ID, attempts, now.Add(delay), errStr, now)
	}
	if retryable {
		w.maybeOpenCircuit(now, errStr)
	}
}

func (w *JobWorker) backoffDelay(attempt int, retryAfter time.Duration) time.Duration {
	base := w.cfg.RetryBase
	if base <= 0 {
		base = 500 * time.Millisecond
	}
	capD := w.cfg.RetryCap
	if capD <= 0 {
		capD = 30 * time.Second
	}
	exp := attempt - 1
	if exp < 0 {
		exp = 0
	}
	d := float64(base) * math.Pow(2, float64(exp))
	if d > float64(capD) {
		d = float64(capD)
	}
	// Exponential backoff with jitter (0.8x–1.2x), capped at RetryCap.
	jf := 0.5
	w.mu.Lock()
	if w.cfg.Jitter != nil {
		jf = w.cfg.Jitter()
	} else if w.rng != nil {
		jf = w.rng.Float64()
	}
	w.mu.Unlock()
	if jf < 0 {
		jf = 0
	}
	if jf >= 1 {
		jf = 0.999999
	}
	d *= 0.8 + 0.4*jf
	if d > float64(capD) {
		d = float64(capD)
	}
	out := time.Duration(d)
	if retryAfter > out {
		out = retryAfter // honor Retry-After
	}
	if out > capD && retryAfter <= capD {
		out = capD
	}
	return out
}

func (w *JobWorker) maybeOpenCircuit(now time.Time, reason string) {
	w.mu.Lock()
	if w.outageSince.IsZero() {
		w.outageSince = now
	}
	threshold := w.cfg.CircuitThreshold
	openNow := false
	if now.Sub(w.outageSince) >= threshold && !w.degradedEmitted {
		w.circuitOpen = true
		w.circuitUntil = now.Add(threshold)
		w.degradedEmitted = true
		openNow = true
	}
	w.mu.Unlock()
	if openNow {
		depth, _ := w.cfg.Store.PendingEmbedCount()
		age, _, _ := w.cfg.Store.OldestPendingEmbedAge(now)
		dropped, _ := w.cfg.Store.EmbedDroppedTotal()
		w.publish(domain.EvEmbedDegraded, "embedder", "", "", domain.EmbedDegradedPayload{
			Reason: reason, Since: now, QueueDepth: depth,
			OldestPendingAgeS: age.Seconds(), DroppedTotal: dropped,
		})
	}
}

func (w *JobWorker) circuitBlocked(now time.Time) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.circuitOpen {
		return false
	}
	if now.Before(w.circuitUntil) {
		return true
	}
	// Probe window: close/re-arm for one attempt; a repeat failure emits once
	// per new window.
	w.circuitOpen = false
	w.degradedEmitted = false
	w.outageSince = now
	return false
}

func (w *JobWorker) recordRequest(now time.Time, tokens int, latencyMS float64) {
	w.mu.Lock()
	w.requestTimes = append(w.requestTimes, now)
	w.tokenEvents = append(w.tokenEvents, tokenEvent{at: now, tokens: tokens})
	w.latenciesMS = append(w.latenciesMS, latencyMS)
	// Keep bounded rolling history (24h error list pruned on heartbeat too).
	if len(w.latenciesMS) > 2048 {
		w.latenciesMS = w.latenciesMS[len(w.latenciesMS)-2048:]
	}
	w.mu.Unlock()
}

func (w *JobWorker) recordSuccess(now time.Time) {
	w.mu.Lock()
	w.lastSuccess = now
	w.outageSince = time.Time{}
	w.circuitOpen = false
	w.degradedEmitted = false
	w.mu.Unlock()
}

func (w *JobWorker) recordError(now time.Time) {
	w.mu.Lock()
	w.errorTimes = append(w.errorTimes, now)
	w.mu.Unlock()
}

func (w *JobWorker) emitHeartbeat() {
	now := w.cfg.Now().UTC()
	w.mu.Lock()
	// Prune 24h errors and >60s request/token windows.
	cutoff := now.Add(-24 * time.Hour)
	var errs []time.Time
	for _, t := range w.errorTimes {
		if !t.Before(cutoff) {
			errs = append(errs, t)
		}
	}
	w.errorTimes = errs
	errCount := len(errs)
	minCut := now.Add(-time.Minute)
	var minuteReqs []time.Time
	for _, t := range w.requestTimes {
		if !t.Before(minCut) {
			minuteReqs = append(minuteReqs, t)
		}
	}
	w.requestTimes = minuteReqs
	var minuteTokens []tokenEvent
	tokensMin := 0
	for _, te := range w.tokenEvents {
		if !te.at.Before(minCut) {
			minuteTokens = append(minuteTokens, te)
			tokensMin += te.tokens
		}
	}
	w.tokenEvents = minuteTokens
	lats := append([]float64(nil), w.latenciesMS...)
	lastSuccess := w.lastSuccess
	circuit := w.circuitOpen
	inflight := w.inflight
	w.mu.Unlock()

	sort.Float64s(lats)
	p50, p95 := percentile(lats, 0.50), percentile(lats, 0.95)
	depth, _ := w.cfg.Store.PendingEmbedCount()
	age, _, _ := w.cfg.Store.OldestPendingEmbedAge(now)
	dropped, _ := w.cfg.Store.EmbedDroppedTotal()
	// Inflight heartbeat field reports the single request slot (0/1).
	_ = inflight
	w.publish(domain.EvEmbedHeartbeat, "embedder", "", "", domain.EmbedHeartbeatPayload{
		QueueDepth: depth, OldestPendingAgeS: age.Seconds(), Inflight: inflight,
		RequestsPerMin: float64(len(minuteReqs)), TokensPerMin: float64(tokensMin),
		P50MS: p50, P95MS: p95, LastSuccessTS: lastSuccess,
		ErrorCount24h: errCount, DroppedTotal: dropped, CircuitOpen: circuit,
	})
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func (w *JobWorker) publish(et domain.EventType, agent, ticker, corr string, payload any) {
	if w.cfg.Bus == nil {
		return
	}
	_ = w.cfg.Bus.Publish(domain.Event{V: 1, Type: et, Agent: agent, Ticker: ticker, CorrelationID: corr, Payload: payload})
}
