package risk

// §18.7 resilience: per-dependency circuit breakers (5/60s -> open, 30s
// half-open probe, NEVER auto-unlocks trading), uniform backoff, and the
// hard-lock coordinator. ReconcileSource is the P0 portfolio read the boot
// reconcile consumes.

import (
	"context"
	"math/rand"
	"sync"
	"time"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/domain"
)

// ReconcileSource is the P0-governed portfolio view the ledger reconciles at
// boot (exchange implementation in internal/exchange).
type ReconcileSource interface {
	ReconcileInventory(ctx context.Context) error
}

// Breaker is one per-dependency circuit breaker (§18.7).
type Breaker struct {
	dep      string
	failN    int
	window   time.Duration
	halfOpen time.Duration
	mu       sync.Mutex
	failures []time.Time
	open     bool
	openAt   time.Time
}

// Resilience owns the per-dependency breakers + hard-lock coordinator.
type Resilience struct {
	bus      *audit.Bus
	mu       sync.Mutex
	breakers map[string]*Breaker
	hardLock []string
}

// NewResilience builds the §18.7 orchestrator (defaults 5/60s, half-open 30s).
func NewResilience(bus *audit.Bus) *Resilience {
	return &Resilience{bus: bus, breakers: map[string]*Breaker{}}
}

// BreakerFor returns (creating) the breaker for a dependency.
func (r *Resilience) BreakerFor(dep string) *Breaker {
	r.mu.Lock()
	defer r.mu.Unlock()
	b, ok := r.breakers[dep]
	if !ok {
		b = &Breaker{dep: dep, failN: 5, window: 60 * time.Second, halfOpen: 30 * time.Second}
		r.breakers[dep] = b
	}
	return b
}

// Record reports one dependency outcome (true = success).
func (r *Resilience) Record(dep string, ok bool) {
	b := r.BreakerFor(dep)
	now := time.Now()
	b.mu.Lock()
	if ok {
		b.failures = nil
		b.open = false
		b.mu.Unlock()
		return
	}
	cut := now.Add(-b.window)
	fails := b.failures[:0]
	for _, f := range b.failures {
		if f.After(cut) {
			fails = append(fails, f)
		}
	}
	b.failures = append(fails, now)
	opened := false
	if len(b.failures) >= b.failN && !b.open {
		b.open = true
		b.openAt = now
		b.failures = nil
		opened = true
	} else if b.open && now.Sub(b.openAt) >= b.halfOpen {
		b.openAt = now // failing half-open probe re-arms the full window
	}
	b.mu.Unlock()
	if opened && r.bus != nil {
		_ = r.bus.Publish(domain.Event{V: 1, Type: domain.EvBreakerState, Agent: "risk",
			Payload: domain.BreakerStatePayload{Dependency: dep, Open: true, Failures: b.failN}})
	}
}

// CanUse reports whether a dependency is usable: closed, or half-open probe
// permitted. Breakers NEVER auto-unlock trading — only the risk ledger's
// boot-reconcile path (or an operator directive) re-arms placement.
func (r *Resilience) CanUse(dep string) bool {
	b := r.BreakerFor(dep)
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.open {
		return true
	}
	return time.Since(b.openAt) >= b.halfOpen
}

// Stats returns breaker states (telemetry).
type BreakerStat struct {
	Dependency string
	Open       bool
	Failures   int
}

func (r *Resilience) Stats() []BreakerStat {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]BreakerStat, 0, len(r.breakers))
	for dep, b := range r.breakers {
		b.mu.Lock()
		out = append(out, BreakerStat{Dependency: dep, Open: b.open, Failures: len(b.failures)})
		b.mu.Unlock()
	}
	return out
}

// HardLockCoordinator tracks the §18.7 hard-lock set (breakers alone never
// lock trading; hard locks here are the ledger-level reasons).
type HardLockCoordinator struct {
	mu   sync.Mutex
	keys []string
}

func NewHardLockCoordinator() *HardLockCoordinator { return &HardLockCoordinator{} }

func (h *HardLockCoordinator) Lock(reason string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, k := range h.keys {
		if k == reason {
			return
		}
	}
	h.keys = append(h.keys, reason)
}

func (h *HardLockCoordinator) Unlock(reason string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := h.keys[:0]
	for _, k := range h.keys {
		if k != reason {
			out = append(out, k)
		}
	}
	h.keys = out
}

func (h *HardLockCoordinator) Locked() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.keys) > 0
}

// Backoff is the uniform §18.7 backoff policy: base 500ms, x2, cap 30s, +-20%.
type Backoff struct {
	base, cur, max time.Duration
}

func NewBackoff(base, max time.Duration) *Backoff {
	if base <= 0 {
		base = 500 * time.Millisecond
	}
	if max <= 0 {
		max = 30 * time.Second
	}
	return &Backoff{base: base, cur: base, max: max}
}

// Next returns the next backoff (with +-20% jitter, NEVER above max) and
// advances the ladder.
func (b *Backoff) Next() time.Duration {
	d := b.cur
	j := d / 5
	if j <= 0 {
		j = 10 * time.Millisecond
	}
	out := d - j + time.Duration(rand.Int63n(int64(2*j)))
	if out > b.max {
		out = b.max
	}
	if out < b.base {
		out = b.base
	}
	b.cur *= 2
	if b.cur > b.max {
		b.cur = b.max
	}
	return out
}

// 12 §18.7 error classes (taxonomy keys) for fault-injection tests.
var ErrorClasses = []string{
	"ex.net", "ex.auth", "ex.contract", "ex.limit", "ex.server",
	"gov.starved", "llm.error", "feed.stale", "disk.full",
	"mem.overrun", "cfg.invalid", "clock.skew",
}
