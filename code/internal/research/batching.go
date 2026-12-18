package research

// §10.6.1 Transport batching (ADDENDUM-PROPOSAL-v2.9): the Researcher stage of
// a BatchRead pass is packed into ONE chat completion carrying a JSON array of
// labelled contexts and demanding {"results":[{"id":..,"p_raw":..}]}. Per-item
// validation is MANDATORY (missing / duplicated / out-of-[0,1] items retry
// individually through Complete before the pass may emit — a batch never
// degrades a single market's record). The batch-parse circuit breaker
// auto-degrades a provider's effective batch size to 1 for a cooldown window
// after 3 consecutive malformed/validation failures, emitting ONE
// llm.batch.degraded record. Provenance stays per-ticker (per-item PromptHash,
// unique PassID, one research.read per ticker — I7); the batch prompt is
// recorded byte-for-byte on domain.EvLLMBatch for replay.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/domain"
)

// Batch limits (§18.3 --llm-batch-request-size, range 1–16; 1 disables).
const (
	minBatchRequestSize     = 1
	maxBatchRequestSize     = 16
	defaultBatchRequestSize = 8
	// batchBreakerFailN trips the parse circuit breaker.
	batchBreakerFailN = 3
	// batchBreakerCooldown is how long the provider stays degraded.
	batchBreakerCooldown = 10 * time.Minute
	// batchProbeSize is the recovery probe batch after the cooldown.
	batchProbeSize = 2
)

func clampBatchSize(n int) int {
	if n <= minBatchRequestSize {
		return minBatchRequestSize
	}
	if n > maxBatchRequestSize {
		return maxBatchRequestSize
	}
	return n
}

// batchBreaker is the per-provider batch-parse circuit breaker (§10.6.1).
type batchBreaker struct {
	mu         sync.Mutex
	byProvider map[string]*batchProviderState
	failN      int
	cooldown   time.Duration
	probeSize  int
	now        func() time.Time
}

type batchProviderState struct {
	consecutive   int
	degradedUntil time.Time
	probing       bool
}

func newBatchBreaker(failN int, cooldown time.Duration) *batchBreaker {
	if failN <= 0 {
		failN = batchBreakerFailN
	}
	if cooldown <= 0 {
		cooldown = batchBreakerCooldown
	}
	return &batchBreaker{failN: failN, cooldown: cooldown, probeSize: batchProbeSize,
		byProvider: map[string]*batchProviderState{}, now: time.Now}
}

func (b *batchBreaker) state(name string) *batchProviderState {
	st := b.byProvider[name]
	if st == nil {
		st = &batchProviderState{}
		b.byProvider[name] = st
	}
	return st
}

// effectiveSize returns the batch size the provider may use right now (1 =
// degraded/per-prompt, probeSize = recovery probe on the first attempt after a
// cooldown, else the configured size).
func (b *batchBreaker) effectiveSize(provider string, configured int) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	if provider == "" {
		return clampBatchSize(configured)
	}
	st := b.state(provider)
	if st.degradedUntil.After(b.now()) {
		return 1
	}
	if st.consecutive >= b.failN {
		if !st.probing {
			st.probing = true // this attempt is the recovery probe
		}
		return b.probeSize
	}
	return clampBatchSize(configured)
}

// recordFailure notes a malformed/validation-failed batch for the provider.
// Returns true when the provider TRANSITIONED into degraded (emit the single
// llm.batch.degraded record — also on re-arm after a probe failure).
func (b *batchBreaker) recordFailure(provider string) (tripped bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if provider == "" {
		return false
	}
	st := b.state(provider)
	st.consecutive++
	if st.consecutive >= b.failN {
		// Trip or re-arm: open a full cooldown. While degradedUntil is still
		// in the future no batches are attempted (per-prompt fallback), so
		// the counter cannot grow — no repeated trips inside one window.
		if !st.probing || st.consecutive > b.failN {
			st.degradedUntil = b.now().Add(b.cooldown)
			st.probing = false
			return true
		}
		// A probe (consecutive == failN, probing) FAILED: re-arm.
		st.degradedUntil = b.now().Add(b.cooldown)
		st.probing = false
		return true
	}
	return false
}

// recordSuccess resets the provider's batch health (a normal success restores
// the configured size; a probe success likewise).
func (b *batchBreaker) recordSuccess(provider string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if provider == "" {
		return
	}
	st := b.state(provider)
	st.consecutive = 0
	st.degradedUntil = time.Time{}
	st.probing = false
}

// fails reports the provider's consecutive batch failures (degraded payload).
func (b *batchBreaker) fails(provider string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	if st := b.byProvider[provider]; st != nil {
		return st.consecutive
	}
	return 0
}

// batchPrompt is one Researcher-stage item offered to the transport batch.
// id is the GROUP id (series), prompt is the full roleResearcher prompt for
// that group. (The llm.batch prompt hash covers the whole serialized batch —
// not the per-item hash — §10.6.1/A3.)
type batchPrompt struct {
	id     string
	corr   string
	prompt string
}

// researcherRaw is the outcome for one group after transport batching or the
// per-item fallback. model is empty when the fallback also failed.
type researcherRaw struct {
	raw      string
	model    string
	provider string
}

// batchRunner owns one §10.6.1 researcher transport pass.
type batchRunner struct {
	router  *ModelRouter
	bus     *audit.Bus
	size    int // configured --llm-batch-request-size
	breaker *batchBreaker
}

func newBatchRunner(r *ModelRouter, bus *audit.Bus, size int) *batchRunner {
	return &batchRunner{router: r, bus: bus, size: clampBatchSize(size),
		breaker: newBatchBreaker(batchBreakerFailN, batchBreakerCooldown)}
}

func (br *batchRunner) emit(et domain.EventType, ticker string, corr string, payload any) {
	if br.bus == nil {
		return
	}
	_ = br.bus.Publish(domain.Event{V: 1, Type: et, Agent: "research", Ticker: ticker, CorrelationID: corr, Payload: payload})
}

// buildBatchPrompt renders the ONE chat completion for a chunk: the researcher
// instruction + a JSON array of labelled contexts, demanding a results array.
func buildBatchPrompt(items []batchPrompt) string {
	var sb strings.Builder
	sb.WriteString("You are the researcher stage for multiple market contexts.\n")
	sb.WriteString("For EACH labelled context below return EXACTLY one result.\n")
	sb.WriteString("Respond ONLY with JSON: {\"results\":[{\"id\":\"<id>\",\"p_raw\":0.65}]}\n")
	sb.WriteString("Rules: p_raw is the probability in [0,1]; ids must be unique; every id present; no extra text.\n")
	sb.WriteString("Contexts: ")
	ctxs := make([]map[string]string, 0, len(items))
	for _, it := range items {
		ctxs = append(ctxs, map[string]string{"id": it.id, "context": it.prompt})
	}
	b, _ := json.Marshal(ctxs)
	sb.Write(b)
	return sb.String()
}

// hashBatchPrompt hashes the FULL serialized batch prompt bytes (§10.6.1/A3:
// replay identity binds to the exact request, not the first item's context).
func hashBatchPrompt(prompt string) string {
	sum := sha256.Sum256([]byte(prompt))
	return hex.EncodeToString(sum[:8])
}

// splitResultItem is one {"id","p_raw"} entry.
type splitResultItem struct {
	ID   string  `json:"id"`
	PRaw float64 `json:"p_raw"`
}

// splitBatchResults parses the provider's envelope and validates the ids. Any
// missing/duplicate/out-of-[0,1] entry yields an error (per-item fallback).
func splitBatchResults(raw string, wantIDs map[string]bool) (map[string]splitResultItem, error) {
	var env struct {
		Results []splitResultItem `json:"results"`
	}
	if err := json.Unmarshal([]byte(raw), &env); err != nil {
		return nil, fmt.Errorf("batch: malformed envelope: %w", err)
	}
	got := map[string]splitResultItem{}
	for _, it := range env.Results {
		if !wantIDs[it.ID] {
			return nil, fmt.Errorf("batch: unexpected/duplicate id %q", it.ID)
		}
		if _, dup := got[it.ID]; dup {
			return nil, fmt.Errorf("batch: duplicate id %q", it.ID)
		}
		if it.PRaw < 0 || it.PRaw > 1 {
			return nil, fmt.Errorf("batch: id %q p_raw=%v out of [0,1]", it.ID, it.PRaw)
		}
		got[it.ID] = it
	}
	for id := range wantIDs {
		if _, ok := got[id]; !ok {
			return nil, fmt.Errorf("batch: missing id %q", id)
		}
	}
	return got, nil
}

// batchProviderName resolves the first batch-capable provider name ("" if none).
func batchProviderName(r *ModelRouter) string {
	if r == nil {
		return ""
	}
	for _, name := range r.order() {
		if p, ok := r.provider(name); ok {
			if _, isBatch := p.(BatchProvider); isBatch {
				return name
			}
		}
	}
	return ""
}

// run executes the researcher transport batch over the group prompts. Returns
// one researcherRaw per input id, keyed by id. Guarantees an entry for every
// input: chunked batches when enabled, per-item Complete fallback for
// malformed/unsupported/missing items, and empty raw as the last resort
// (publish-only).
func (br *batchRunner) run(ctx context.Context, prompts []batchPrompt) map[string]researcherRaw {
	out := map[string]researcherRaw{}
	if len(prompts) == 0 {
		return out
	}
	if br.size <= 1 {
		for _, it := range prompts {
			out[it.id] = br.completeSingle(ctx, it)
		}
		return out
	}
	// Chunk in order — prompts arrive series-major from BatchRead so chunks
	// prefer same-series packing; leftover capacity fills mixed items.
	for start := 0; start < len(prompts); start += br.size {
		end := start + br.size
		if end > len(prompts) {
			end = len(prompts)
		}
		br.runChunk(ctx, prompts[start:end], out)
	}
	return out
}

// runChunk transports one (sub-)chunk, honouring the provider's effective
// batch size (breaker-aware).
func (br *batchRunner) runChunk(ctx context.Context, chunk []batchPrompt, out map[string]researcherRaw) {
	provider := batchProviderName(br.router)
	size := br.breaker.effectiveSize(provider, clampBatchSize(len(chunk)))
	if size <= 1 || len(chunk) <= 1 {
		for _, it := range chunk {
			if _, done := out[it.id]; !done {
				out[it.id] = br.completeSingle(ctx, it)
			}
		}
		return
	}
	for start := 0; start < len(chunk); start += size {
		end := start + size
		if end > len(chunk) {
			end = len(chunk)
		}
		sub := chunk[start:end]
		if br.dispatch(ctx, sub, out) {
			continue // all items validated through the batch
		}
		// Transport failed entirely (no batch-capable provider / LLM error):
		// per-item fallback for every item in the sub-chunk.
		for _, it := range sub {
			if _, done := out[it.id]; !done {
				out[it.id] = br.completeSingle(ctx, it)
			}
		}
	}
}

// dispatch sends one sub-chunk through BatchComplete, validates per item, and
// retries failed items individually. Returns true when the batch attempt was
// ATTEMPTED (items are filled and breaker bookkeeping done); false only when
// there is no batch-capable provider or the transport itself failed.
func (br *batchRunner) dispatch(ctx context.Context, chunk []batchPrompt, out map[string]researcherRaw) bool {
	if br.router == nil {
		return false
	}
	provider := batchProviderName(br.router)
	if provider == "" {
		return false
	}
	ids := make([]string, 0, len(chunk))
	want := map[string]bool{}
	for _, it := range chunk {
		ids = append(ids, it.id)
		want[it.id] = true
	}
	batchPrompt := buildBatchPrompt(chunk)
	batchID := "b-" + newPassID()

	raws, prov, err := br.router.BatchComplete(ctx, []string{batchPrompt})
	if err != nil || len(raws) == 0 {
		return false // transport failure -> caller falls back per-item
	}
	model := prov.Name()
	// Durable llm.batch record with the VERBATIM prompt bytes (I7 replay).
	br.emit(domain.EvLLMBatch, "", "", domain.LLMBatchPayload{
		BatchID: batchID, IDs: ids, PromptHash: hashBatchPrompt(batchPrompt),
		Model: model, Size: len(chunk), Prompt: batchPrompt,
	})
	items, perr := splitBatchResults(raws[0], want)
	valid := map[string]bool{}
	if perr == nil {
		for _, it := range items {
			out[it.ID] = researcherRaw{raw: marshalPRaw(it.PRaw), model: model, provider: provider}
			valid[it.ID] = true
		}
		br.breaker.recordSuccess(provider)
	} else {
		// Best-effort partial: accept every id that DID validate; the missing
		// ones retry individually — a batch never degrades a valid market's
		// record (§10.6.1).
		for id, it := range lenientSplit(raws[0], want) {
			out[id] = researcherRaw{raw: marshalPRaw(it.PRaw), model: model, provider: provider}
			valid[id] = true
		}
		if tripped := br.breaker.recordFailure(provider); tripped {
			br.emit(domain.EvLLMBatchDegraded, "", "", domain.LLMBatchDegradedPayload{
				Provider: provider, ConsecutiveFailures: br.breaker.fails(provider),
				CooldownS: batchBreakerCooldown.Seconds(), BatchRequestSize: 1,
			})
		}
	}
	// Per-item fallback: any id that did not validate retries individually.
	for _, it := range chunk {
		if valid[it.id] {
			continue
		}
		if _, done := out[it.id]; !done {
			out[it.id] = br.completeSingle(ctx, it)
		}
	}
	return true
}

// lenientSplit accepts every envelope entry that is well-formed (known id,
// unique, p_raw in [0,1]) while ignoring violations — the violated entries are
// retried individually by the caller.
func lenientSplit(raw string, wantIDs map[string]bool) map[string]splitResultItem {
	out := map[string]splitResultItem{}
	var env struct {
		Results []splitResultItem `json:"results"`
	}
	if json.Unmarshal([]byte(raw), &env) != nil {
		return out
	}
	for _, it := range env.Results {
		if !wantIDs[it.ID] {
			continue
		}
		if _, dup := out[it.ID]; dup {
			continue
		}
		if it.PRaw < 0 || it.PRaw > 1 {
			continue
		}
		out[it.ID] = it
	}
	return out
}

// completeSingle runs ONE researcher prompt through per-prompt Complete (the
// fallback path). Its parse uses the classic p_raw envelope with the clamp
// fallback, matching llmPass.
func (br *batchRunner) completeSingle(ctx context.Context, it batchPrompt) researcherRaw {
	if br.router == nil {
		return researcherRaw{}
	}
	raw, prov, err := br.router.Complete(ctx, it.prompt)
	if err != nil {
		return researcherRaw{}
	}
	model := ""
	if prov != nil {
		model = prov.Name()
	}
	var rp struct {
		PRaw float64 `json:"p_raw"`
	}
	if json.Unmarshal([]byte(raw), &rp) != nil || rp.PRaw < 0 || rp.PRaw > 1 {
		rp.PRaw = clamp01(rprop(raw))
	}
	return researcherRaw{raw: marshalPRaw(rp.PRaw), model: model}
}

func marshalPRaw(p float64) string {
	b, _ := json.Marshal(struct {
		PRaw float64 `json:"p_raw"`
	}{PRaw: p})
	return string(b)
}
