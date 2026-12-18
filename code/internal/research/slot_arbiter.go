package research

// §15.10.4 (ADDENDUM-PROPOSAL-v2.9): Research-first shared-slot arbiter for
// 1-slot providers (provider.max_inflight = 1, e.g. freeinference.org) where
// chat and embeddings contend for ONE provider slot.
//
// Policy:
//   - Live LLM research/exit passes ACQUIRE the slot ahead of queued background
//     embed calls — a delayed research pass misses live mispricings; a delayed
//     embedding only degrades AnalogQuery gracefully (no-analog path).
//   - Bounded fairness (no starvation): embeds get a SLOT at most every N
//     consecutive research grants (default 5) OR immediately when no research
//     is waiting — so oldest_pending stays bounded without delaying live
//     cycles.
//
// The arbiter is standalone (no dependencies beyond context) so the embedder
// queue worker (v2.9-B, an owned-feature elsewhere) can adopt it.

import (
	"context"
	"sync"
)

// defaultFairnessN bounds embed starvation: at most one embed grant per
// fairnessN consecutive research grants while research is contending.
const defaultFairnessN = 5

// SlotArbiter arbitrates ONE provider slot between research and embed calls.
type SlotArbiter struct {
	mu   sync.Mutex
	cond *sync.Cond

	occupied        bool
	researchWaiting int
	embedWaiting    int
	researchGrants  int // consecutive research grants since the last embed grant

	n int // fairness divisor (embed grant every n research grants)
}

// NewSlotArbiter builds an arbiter with the given fairness window (<= 0 uses
// the default of 5).
func NewSlotArbiter(n int) *SlotArbiter {
	if n <= 0 {
		n = defaultFairnessN
	}
	a := &SlotArbiter{n: n}
	a.cond = sync.NewCond(&a.mu)
	return a
}

// researchBlockedLocked: research waits only while the slot is busy OR an
// embed is due on the fairness window (guaranteed embed progress).
func (a *SlotArbiter) researchBlockedLocked() bool {
	return a.occupied || (a.embedWaiting > 0 && a.researchGrants >= a.n)
}

// embedBlockedLocked: embeds wait while the slot is busy OR research is ready
// inside its preemption window.
func (a *SlotArbiter) embedBlockedLocked() bool {
	return a.occupied || (a.researchWaiting > 0 && a.researchGrants < a.n)
}

// AcquireResearch takes the slot for a live LLM research call (preempts queued
// embeds, outside the fairness window). Returns a non-nil release func, or an
// error when ctx is cancelled while waiting.
func (a *SlotArbiter) AcquireResearch(ctx context.Context) (func(), error) {
	a.mu.Lock()
	a.researchWaiting++
	ok := a.waitLocked(ctx, a.researchBlockedLocked)
	if !ok {
		a.researchWaiting--
		a.mu.Unlock()
		return nil, ctx.Err()
	}
	a.researchWaiting--
	a.occupied = true
	a.researchGrants++
	release := a.releaser()
	a.mu.Unlock()
	return release, nil
}

// AcquireEmbed takes the slot for a background embed batch (guaranteed at most
// every n research grants, or immediately when research is idle).
func (a *SlotArbiter) AcquireEmbed(ctx context.Context) (func(), error) {
	a.mu.Lock()
	a.embedWaiting++
	ok := a.waitLocked(ctx, a.embedBlockedLocked)
	if !ok {
		a.embedWaiting--
		a.mu.Unlock()
		return nil, ctx.Err()
	}
	a.embedWaiting--
	a.occupied = true
	a.researchGrants = 0 // reset the fairness window: research regains priority
	release := a.releaser()
	a.mu.Unlock()
	return release, nil
}

// waitLocked blocks the caller (mu held) until blocked() is false or ctx dies.
func (a *SlotArbiter) waitLocked(ctx context.Context, blocked func() bool) bool {
	stop := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			a.mu.Lock()
			a.cond.Broadcast()
			a.mu.Unlock()
		case <-stop:
		}
	}()
	defer close(stop)
	for blocked() {
		if ctx.Err() != nil {
			return false
		}
		a.cond.Wait()
	}
	return true
}

// releaser returns the slot-release func (call once).
func (a *SlotArbiter) releaser() func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			a.mu.Lock()
			a.occupied = false
			a.cond.Broadcast()
			a.mu.Unlock()
		})
	}
}

// Stats exposes contention telemetry (oldest-pending visibility).
type SlotStats struct {
	Occupied        bool
	ResearchWaiting int
	EmbedWaiting    int
	ResearchGrants  int
}

// Stats snapshots the arbiter state (lossy telemetry only).
func (a *SlotArbiter) Stats() SlotStats {
	a.mu.Lock()
	defer a.mu.Unlock()
	return SlotStats{
		Occupied: a.occupied, ResearchWaiting: a.researchWaiting,
		EmbedWaiting: a.embedWaiting, ResearchGrants: a.researchGrants,
	}
}
