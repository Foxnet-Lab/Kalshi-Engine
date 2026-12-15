package exchange

// Governor — §12.10 token budget governor, M0 scope: continuous-refill token
// buckets (Read/Write) with static priority-class reserve floors and blocking,
// context-aware admission. The full sliding-window choke ladder / lever
// scaling / hysteresis is M1 (§12.10 acceptance tests); this file owns the
// buckets so NO call bypasses token accounting even at M0.
//
// Reserve model (simplified floor form of §12.10 admission):
//   - P0 (survival) may draw the bucket to 0 — never throttled by reserves.
//   - P1 (books) may draw down to the P0 reserve floor.
//   - P2–P4 may draw down to the P0+P1 reserve floor.
// A call waits (with ctx cancellation) until refill lifts tokens above its
// floor + cost. Waiting is deferral, never a drop (§12.10: P0–P2 deferred).

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// GovClass is the static priority class (§12.10 — hard-coded, not configurable).
type GovClass int

const (
	P0 GovClass = iota // survival: reconcile, placement, cancel, fills/settlements
	P1                 // books: REST fallback polls, snapshot repairs
	P2                 // scan: sweeper walks, status refreshes
	P3                 // research & feeds
	P4                 // opportunistic: copilot reads, ad-hoc lookups
)

type tokenBucket struct {
	mu       sync.Mutex
	tokens   float64
	capacity float64
	refill   float64 // tokens per second
	last     time.Time
}

func newBucket(refillPerSec, burstSeconds float64) *tokenBucket {
	cap := refillPerSec * burstSeconds
	return &tokenBucket{tokens: cap, capacity: cap, refill: refillPerSec, last: time.Now()}
}

// tryTake refills by elapsed time and takes cost iff tokens-cost >= floor.
func (b *tokenBucket) tryTake(cost, floor float64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	b.tokens += now.Sub(b.last).Seconds() * b.refill
	if b.tokens > b.capacity {
		b.tokens = b.capacity
	}
	b.last = now
	if b.tokens-cost >= floor {
		b.tokens -= cost
		return true
	}
	return false
}

func (b *tokenBucket) snapshot() (tokens, capacity, refill float64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.tokens, b.capacity, b.refill
}

// Governor owns the Read and Write buckets (§12.3). Tier discovery at boot is
// M1 (§18.6); M0 defaults to the Basic tier: Read 200 tok/s (3 s burst),
// Write 100 tok/s (1 s burst).
type Governor struct {
	read      *tokenBucket
	write     *tokenBucket
	reserveP0 float64 // fraction of each bucket reserved for P0
	reserveP1 float64 // fraction reserved for P1
}

// NewGovernor builds a governor for the given per-second budgets and burst
// windows. Basic tier: NewGovernor(200, 100, 3, 1).
func NewGovernor(readRefill, writeRefill, readBurstSecs, writeBurstSecs float64) *Governor {
	return &Governor{
		read:      newBucket(readRefill, readBurstSecs),
		write:     newBucket(writeRefill, writeBurstSecs),
		reserveP0: 0.25, // §18.3 --gov-reserve-p0 default
		reserveP1: 0.15, // §18.3 --gov-reserve-p1 default
	}
}

// NewBasicGovernor is the M0 default (Basic tier, §12.3).
func NewBasicGovernor() *Governor { return NewGovernor(200, 100, 3, 1) }

// floorFor returns the token floor a class must leave in the bucket.
func (g *Governor) floorFor(class GovClass, capacity float64) float64 {
	switch class {
	case P0:
		return 0
	case P1:
		return capacity * g.reserveP0
	default:
		return capacity * (g.reserveP0 + g.reserveP1)
	}
}

// Acquire blocks until cost tokens are available above the class's floor, or
// ctx is done. Returns the wait duration (telemetry: BackoffMS).
func (g *Governor) Acquire(ctx context.Context, class GovClass, write bool, cost int) (time.Duration, error) {
	b := g.read
	if write {
		b = g.write
	}
	floor := g.floorFor(class, b.capacity)
	start := time.Now()
	for {
		if b.tryTake(float64(cost), floor) {
			return time.Since(start), nil
		}
		if err := ctx.Err(); err != nil {
			return time.Since(start), fmt.Errorf("governor: %w", err)
		}
		select {
		case <-ctx.Done():
			return time.Since(start), ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// Stats exposes bucket state for the RATE LIMITS tab / ratelimit telemetry.
func (g *Governor) Stats(write bool) (tokens, capacity, refill float64) {
	if write {
		return g.write.snapshot()
	}
	return g.read.snapshot()
}
