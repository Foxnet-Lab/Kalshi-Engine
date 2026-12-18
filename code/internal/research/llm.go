package research

// Model routing (§18.7): models.primary -> models.ladder with per-model
// cooldowns (models.cooldown_s) and a circuit breaker per model (trip after
// FailureN failures in FailureWindow; open blocks that model; a half-open
// probe every HalfOpenEvery with one cheap call). Failures emit llm.error and
// walk the ladder with exponential backoff (base 500ms, x2, cap 30s, +-20%
// jitter). When NO model can be tried the router reports ErrAllModelsDown and
// the pipeline degrades to publish-only — research never blocks the sweep.

import (
	"context"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"time"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/domain"
)

// Provider is one model endpoint (mock in tests; live HTTP providers later).
type Provider interface {
	Name() string
	Complete(ctx context.Context, prompt string) (string, error)
}

// BatchProvider is the OPTIONAL §10.6.1 transport-batch contract: one chat
// completion carrying a JSON array of labelled contexts, returning one output
// per input prompt. Providers that do not implement it fall back cleanly to
// per-prompt Complete calls (the pipeline enforces per-item validation and the
// batch-parse circuit breaker either way).
type BatchProvider interface {
	CompleteBatch(ctx context.Context, prompts []string) ([]string, error)
}

// ErrAllModelsDown is returned when the whole ladder is cooling/breaker-open
// (the pipeline degrades to publish-only instead of blocking).
var ErrAllModelsDown = fmt.Errorf("llm: all models down")

// ErrBatchUnsupported is returned by BatchComplete when no registered provider
// implements BatchProvider — the caller falls back to per-prompt Complete.
var ErrBatchUnsupported = fmt.Errorf("llm: no provider implements BatchProvider")

// ErrModelBusy is returned when every provider in the ladder was REFUSED (a
// sibling's cooldown / breaker-open / inflight cap) without a single provider
// call — a transient: the caller may retry shortly. Distinct from
// ErrAllModelsDown (every provider was CALLED and failed).
var ErrModelBusy = fmt.Errorf("llm: all models busy (cooling/inflight), none called")

// RouterConfig has the §18.7 defaults baked in (the zero value is valid).
type RouterConfig struct {
	Primary       string
	Ladder        []string
	Cooldown      time.Duration // per-model cooldown after llm.error (default 300s, §18.4 example)
	FailureN      int           // breaker trip threshold (default 5)
	FailureWindow time.Duration // breaker rolling window (default 60s)
	HalfOpenEvery time.Duration // half-open probe cadence (default 30s)
	BaseBackoff   time.Duration // default 500ms
	MaxBackoff    time.Duration // default 30s
	// MaxInflight caps CONCURRENT in-flight calls PER PROVIDER (§10.6.2):
	// model name -> provider.max_inflight. Providers absent from the map use
	// the default of 1 (single-slot; e.g. freeinference.org). Multi-slot
	// providers register up to 4.
	MaxInflight map[string]int
	// Arbiter (§15.10.4): when non-nil, calls to SharedProvider acquire the
	// shared single slot via Arbiter.AcquireResearch (research-first,
	// bounded-fair embed progress) instead of the router's private semaphore.
	Arbiter *SlotArbiter
	// SharedProvider names the provider whose slot is shared with background
	// embed batches (e.g. "freeinference"). Empty means all providers when
	// Arbiter is set.
	SharedProvider string
}

func (c *RouterConfig) defaults() {
	if c.Cooldown <= 0 {
		c.Cooldown = 300 * time.Second
	}
	if c.FailureN <= 0 {
		c.FailureN = 5
	}
	if c.FailureWindow <= 0 {
		c.FailureWindow = 60 * time.Second
	}
	if c.HalfOpenEvery <= 0 {
		c.HalfOpenEvery = 30 * time.Second
	}
	if c.BaseBackoff <= 0 {
		c.BaseBackoff = 500 * time.Millisecond
	}
	if c.MaxBackoff <= 0 {
		c.MaxBackoff = 30 * time.Second
	}
}

type modelState struct {
	failures     []time.Time
	coolingUntil time.Time // per-model cooldown after a failure
	open         bool      // circuit breaker open
	openAt       time.Time
}

// ModelRouter walks primary -> ladder with cooldowns + breakers.
type ModelRouter struct {
	cfg       RouterConfig
	bus       *audit.Bus
	mu        sync.Mutex
	providers map[string]Provider
	states    map[string]*modelState
	inflight  map[string]chan struct{} // per-provider concurrency caps (§10.6.2)
}

func NewModelRouter(cfg RouterConfig, bus *audit.Bus) *ModelRouter {
	cfg.defaults()
	return &ModelRouter{cfg: cfg, bus: bus, providers: map[string]Provider{},
		states: map[string]*modelState{}, inflight: map[string]chan struct{}{}}
}

// Register adds a provider to the route table (primary/ladder names must match).
func (r *ModelRouter) Register(p Provider) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.providers[p.Name()] = p
	if r.states[p.Name()] == nil {
		r.states[p.Name()] = &modelState{}
	}
}

// order returns primary + ladder (dedup, in routing order).
func (r *ModelRouter) order() []string {
	var out []string
	seen := map[string]bool{}
	for _, n := range append([]string{r.cfg.Primary}, r.cfg.Ladder...) {
		if n == "" || seen[n] {
			continue
		}
		seen[n] = true
		out = append(out, n)
	}
	return out
}

// Names returns the ordered route names (telemetry/tests).
func (r *ModelRouter) Names() []string { return r.order() }

// Registered reports whether any provider is registered (wiring health).
func (r *ModelRouter) Registered() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.providers) > 0
}

// Available reports whether ANY provider can be tried right now (cooling and
// breaker aware). The pipeline checks this BEFORE a pass: when false it
// degrades to publish-only without attempting (and without blocking).
func (r *ModelRouter) Available() bool {
	now := time.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, name := range r.order() {
		if _, ok := r.providers[name]; !ok {
			continue
		}
		if r.canTryLocked(name, now) {
			return true
		}
	}
	return false
}

func (r *ModelRouter) canTryLocked(name string, now time.Time) bool {
	st := r.states[name]
	if st == nil {
		return false
	}
	if now.Before(st.coolingUntil) {
		return false
	}
	if st.open {
		// half-open probe: one cheap call after HalfOpenEvery
		return !st.openAt.IsZero() && now.Sub(st.openAt) >= r.cfg.HalfOpenEvery
	}
	return true
}

// Complete runs a prompt through the ladder. On per-model failure it emits
// llm.error, applies the cooldown + breaker, backs off (bounded by ctx), and
// moves to the next model.
func (r *ModelRouter) Complete(ctx context.Context, prompt string) (string, Provider, error) {
	backoff := r.cfg.BaseBackoff
	called := false
	for _, name := range r.order() {
		if ctx.Err() != nil {
			return "", nil, ctx.Err()
		}
		p, ok := r.provider(name)
		if !ok {
			continue
		}
		if !r.claimTry(name) { // atomic claim incl. the single half-open probe slot
			continue // busy (cooldown/breaker/inflight) — not a provider failure
		}
		// §10.6.2: per-provider inflight cap (default 1) — calls serialize on a
		// 1-slot provider regardless of fan-out.
		release, ok := r.acquireSlot(ctx, name)
		if !ok {
			continue
		}
		called = true
		out, err := p.Complete(ctx, prompt)
		release()
		if err == nil {
			r.markSuccess(name)
			return out, p, nil
		}
		next := r.markFailure(name)
		open := r.breakerOpen(name)
		r.emitErr(name, err, open, next, backoff)
		if !sleepJitter(ctx, backoff) {
			return "", nil, ctx.Err()
		}
		backoff = nextBackoff(backoff, r.cfg.BaseBackoff, r.cfg.MaxBackoff)
	}
	if !called {
		return "", nil, ErrModelBusy // nothing was tried (transient contention)
	}
	return "", nil, ErrAllModelsDown
}

func (r *ModelRouter) provider(name string) (Provider, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	p, ok := r.providers[name]
	return p, ok
}

// providerIDOf returns the provider id prefix of a modelRef (the substring
// before the FIRST "/"), or name itself when there is no "/" — e.g.
// "openrouter/google/gemma-4-31b-it:free" -> "openrouter" (PROVIDERS-MERGE S2:
// MaxInflight / semaphore / SharedProvider all match by provider prefix so
// multiple models on one provider share its cap and slot).
func providerIDOf(name string) string {
	if i := strings.Index(name, "/"); i > 0 {
		return name[:i]
	}
	return name
}

// providerCap returns the per-provider inflight cap (§10.6.2; default 1):
// exact-model override first, then the provider-id prefix (e.g. the
// MaxInflight{"freeinference": 1} entry applies to
// "freeinference/deepseek-v4-flash"), then 1.
func (r *ModelRouter) providerCap(name string) int {
	if c := r.cfg.MaxInflight[name]; c > 0 {
		return c
	}
	if c := r.cfg.MaxInflight[providerIDOf(name)]; c > 0 {
		return c
	}
	return 1
}

// semaphore lazily builds the per-provider concurrency gate. The map is keyed
// by providerIDOf(name) so all models of one provider share ONE semaphore;
// an exact-model override (MaxInflight[fullName] > 0) falls back to keying by
// the full name (PROVIDERS-MERGE S2).
func (r *ModelRouter) semaphore(name string) chan struct{} {
	key := providerIDOf(name)
	if r.cfg.MaxInflight[name] > 0 {
		key = name // exact-model override keeps its own gate
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	sem, ok := r.inflight[key]
	if !ok {
		sem = make(chan struct{}, r.providerCap(name))
		r.inflight[key] = sem
	}
	return sem
}

// acquireSlot blocks until one in-flight slot frees on the provider or ctx
// dies. It returns a release func and ok=false on cancellation — the caller
// just skips the provider. When a shared SlotArbiter is configured for this
// provider (§15.10.4), research claims the shared slot with priority over
// queued embed batches; otherwise the router's per-provider semaphore is used.
func (r *ModelRouter) acquireSlot(ctx context.Context, name string) (func(), bool) {
	if r.cfg.Arbiter != nil &&
		(r.cfg.SharedProvider == "" || r.cfg.SharedProvider == name ||
			r.cfg.SharedProvider == providerIDOf(name)) { // S2: prefix match
		rel, err := r.cfg.Arbiter.AcquireResearch(ctx)
		if err != nil {
			return nil, false
		}
		return rel, true
	}
	sem := r.semaphore(name)
	select {
	case sem <- struct{}{}:
		return func() { <-sem }, true
	case <-ctx.Done():
		return nil, false
	}
}

// BatchComplete sends ONE batched completion ([]string in = per-item prompts,
// []string out = per-item responses) through the first AVAILABLE provider that
// implements BatchProvider — a batch claims a single provider slot and the
// existing breaker/cooldown machinery applies. Fallback to per-prompt
// Complete + per-item validation + the batch-parse circuit breaker live in the
// pipeline (§10.6.1). Returns ErrBatchUnsupported when no registered provider
// can batch.
func (r *ModelRouter) BatchComplete(ctx context.Context, prompts []string) ([]string, Provider, error) {
	backoff := r.cfg.BaseBackoff
	called := false
	for _, name := range r.order() {
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		p, ok := r.provider(name)
		if !ok {
			continue
		}
		bp, ok := p.(BatchProvider)
		if !ok {
			continue // provider cannot honour the batch contract; next
		}
		if !r.claimTry(name) {
			continue
		}
		release, ok := r.acquireSlot(ctx, name)
		if !ok {
			continue
		}
		called = true
		out, err := bp.CompleteBatch(ctx, prompts)
		release()
		if err == nil {
			r.markSuccess(name)
			return out, p, nil
		}
		next := r.markFailure(name)
		open := r.breakerOpen(name)
		r.emitErr(name, err, open, next, backoff)
		if !sleepJitter(ctx, backoff) {
			return nil, nil, ctx.Err()
		}
		backoff = nextBackoff(backoff, r.cfg.BaseBackoff, r.cfg.MaxBackoff)
	}
	if !called {
		return nil, nil, ErrModelBusy
	}
	return nil, nil, ErrBatchUnsupported
}

// claimTry decides whether THIS caller may attempt a model, atomically
// claiming the single half-open probe slot (M2-AUD-04): when a breaker is open
// and a probe is due, exactly one concurrent caller is admitted per window —
// the claimant advances openAt so the rest skip.
func (r *ModelRouter) claimTry(name string) bool {
	now := time.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	st := r.states[name]
	if st == nil {
		return false
	}
	if now.Before(st.coolingUntil) {
		return false
	}
	if !st.open {
		return true
	}
	if st.openAt.IsZero() || now.Sub(st.openAt) < r.cfg.HalfOpenEvery {
		return false
	}
	st.openAt = now // claim the single probe slot
	return true
}

func (r *ModelRouter) canTry(name string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.canTryLocked(name, time.Now())
}

func (r *ModelRouter) breakerOpen(name string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	st := r.states[name]
	return st != nil && st.open
}

// markFailure records the failure: prunes the window, applies the cooldown,
// and trips the breaker past FailureN failures in FailureWindow.
func (r *ModelRouter) markFailure(name string) (next string) {
	now := time.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	st := r.states[name]
	if st == nil {
		st = &modelState{}
		r.states[name] = st
	}
	cut := now.Add(-r.cfg.FailureWindow)
	fails := st.failures[:0]
	for _, f := range st.failures {
		if f.After(cut) {
			fails = append(fails, f)
		}
	}
	st.failures = append(fails, now)
	st.coolingUntil = now.Add(r.cfg.Cooldown)
	if len(st.failures) >= r.cfg.FailureN {
		st.open = true
		st.openAt = now
		st.failures = nil
	} else if st.open {
		// A failing half-open probe re-opens for a FULL window: reset the
		// probe timer so the next probe waits another HalfOpenEvery (M2-AUD-04).
		st.openAt = now
	}
	for _, n := range r.order() {
		if n != name {
			return n
		}
	}
	return ""
}

func (r *ModelRouter) markSuccess(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	st := r.states[name]
	if st == nil {
		return
	}
	st.failures = nil
	st.open = false
	st.coolingUntil = time.Time{}
}

func (r *ModelRouter) emitErr(model string, err error, open bool, next string, backoff time.Duration) {
	if r.bus == nil {
		return
	}
	_ = r.bus.Publish(domain.Event{V: 1, Type: domain.EvLLMError, Agent: "research",
		Payload: domain.LLMErrorPayload{Model: model, Error: err.Error(), BackoffMS: backoff.Milliseconds(), Open: open, NextModel: next}})
}

// Status is the VERIFIER/RESEARCH pane view model (one entry per model).
type ModelStatus struct {
	Name      string
	Open      bool
	Cooling   time.Duration // remaining cooldown (0 = ready)
	Failures  int
	Available bool
}

func (r *ModelRouter) Status() []ModelStatus {
	now := time.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]ModelStatus, 0, len(r.states))
	for _, name := range r.order() {
		st := r.states[name]
		ms := ModelStatus{Name: name}
		if st != nil {
			ms.Open = st.open
			ms.Failures = len(st.failures)
			if now.Before(st.coolingUntil) {
				ms.Cooling = st.coolingUntil.Sub(now)
			}
		}
		ms.Available = r.canTryLocked(name, now)
		out = append(out, ms)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// NamesCSV is a compact "primary,ladder" string for banners/telemetry.
func (r *ModelRouter) NamesCSV() string {
	return strings.Join(r.order(), ",")
}

// sleepJitter sleeps base ±20% unless ctx is done (bounded — never blocks a
// caller past MaxBackoff, and the pipeline only calls it inside a worker).
func sleepJitter(ctx context.Context, d time.Duration) bool {
	j := d / 5
	if j <= 0 {
		j = 10 * time.Millisecond
	}
	sleep := d - j + time.Duration(rand.Int63n(int64(2*j)))
	t := time.NewTimer(sleep)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// nextBackoff applies the x2 ladder capped at max.
func nextBackoff(cur, base, max time.Duration) time.Duration {
	n := cur * 2
	if n > max {
		n = max
	}
	if n < base {
		n = base
	}
	return n
}
