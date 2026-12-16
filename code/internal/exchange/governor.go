package exchange

// Governor — §12.10 token budget governor.
//
// M0 scope: continuous-refill Read/Write token buckets, static priority-class
// reserve floors, and blocking context-aware admission.
// M1 scope (implemented here): the sliding-window choke ladder (levels 0–4),
// release hysteresis (2 consecutive windows), lever notification, per-class
// 60s spend means, and governor.decision events.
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

	"kalshi-v2/internal/domain"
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

// ChokeLevel is the §12.10 choke ladder.
type ChokeLevel int

const (
	Nominal     ChokeLevel = iota // 0 — headroom ≥ 30%: full cadences
	Economy                       // 1 — headroom 15–30%: P3 cadences ×0.5, P4 paused
	Constrained                   // 2 — headroom 5–15%: P3 paused, sweep ×0.5, hot set → core
	Choke                         // 3 — headroom < 5%: sweep paused, REST fallback minimal, research publish-only
	Starved                       // 4 — P0 demand alone approaches capacity → lock trading + banner (I11)
)

func (l ChokeLevel) String() string {
	switch l {
	case Nominal:
		return "NOMINAL"
	case Economy:
		return "ECONOMY"
	case Constrained:
		return "CONSTRAINED"
	case Choke:
		return "CHOKE"
	case Starved:
		return "STARVED"
	}
	return "?"
}

// Levers is the app-side cadence controller (§12.10 lever ladder).
type Levers interface {
	// Apply is called on every level change; the app rescales sweep cadence,
	// hot-set size, REST poll cadence, etc. per the §12.10 degradation ladder.
	Apply(level ChokeLevel)
}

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

// setTokens pins the bucket level (test hook + tier/budget reconfiguration).
func (b *tokenBucket) setTokens(tokens float64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.tokens = tokens
}

// Governor owns the Read and Write buckets (§12.3) + the dedicated balance
// bucket (§12.4/F4 — 1/s, zero burst) + the §12.10 ladder.
type Governor struct {
	read    *tokenBucket
	write   *tokenBucket
	balance *tokenBucket // dedicated 1/s, zero-burst (capacity 1) — §12.4/F4

	reserveP0 float64 // fraction of each bucket reserved for P0 (§18.3 --gov-reserve-p0)
	reserveP1 float64 // fraction reserved for P1 (§18.3 --gov-reserve-p1)

	// §12.10 ladder state.
	choke     ChokeLevel
	downHeld  int // consecutive windows at a lower level (release hysteresis)
	window    time.Duration
	evalAt    time.Time
	levers    Levers
	publisher Publisher // governor.decision events

	// Per-class 60s spend means: ring of per-window sums (2 × 30s windows ≈ 60s).
	spendMu sync.Mutex
	ringPos int
	spend   [5]*[2]float64 // [class][windowIdx] tokens acquired
}

// NewGovernor builds a governor for the given per-second budgets and burst
// windows. Basic tier: NewGovernor(200, 100, 3, 1).
func NewGovernor(readRefill, writeRefill, readBurstSecs, writeBurstSecs float64) *Governor {
	g := &Governor{
		read:      newBucket(readRefill, readBurstSecs),
		write:     newBucket(writeRefill, writeBurstSecs),
		balance:   newBucket(1, 1), // dedicated bucket: 1 token/sec, no burst (§12.4)
		reserveP0: 0.25,            // §18.3 --gov-reserve-p0 default
		reserveP1: 0.15,            // §18.3 --gov-reserve-p1 default
		window:    30 * time.Second,
		evalAt:    time.Now(),
	}
	for i := range g.spend {
		g.spend[i] = &[2]float64{}
	}
	return g
}

// NewBasicGovernor is the M0 default (Basic tier, §12.3).
func NewBasicGovernor() *Governor { return NewGovernor(200, 100, 3, 1) }

// SetBudgets reconfigures buckets (tier discovery / --gov-* overrides, §18.6).
// balanceRefill scales the dedicated balance bucket (1/s Basic/Advanced, 5/s
// expert+ — §12.4); it is recreated with zero burst (capacity = refill).
func (g *Governor) SetBudgets(readRefill, writeRefill, readBurstSecs, writeBurstSecs, balanceRefill float64) {
	g.read = newBucket(readRefill, readBurstSecs)
	g.write = newBucket(writeRefill, writeBurstSecs)
	if balanceRefill > 0 {
		g.balance = newBucket(balanceRefill, 1)
	}
}

// SetLevers wires the app-side cadence controller (M1 sweep/books wiring).
func (g *Governor) SetLevers(l Levers) { g.levers = l }

// SetPublisher wires governor.decision telemetry (same Publisher as §12.8).
func (g *Governor) SetPublisher(p Publisher) { g.publisher = p }

// SetWindow overrides the evaluation window (tests use short windows).
func (g *Governor) SetWindow(d time.Duration) {
	g.window = d
	g.evalAt = time.Now()
}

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
// ctx is done. Records per-class spend for the §12.10 60s means. Returns the
// wait duration (telemetry: BackoffMS).
func (g *Governor) Acquire(ctx context.Context, class GovClass, write bool, cost int) (time.Duration, error) {
	b := g.read
	if write {
		b = g.write
	}
	floor := g.floorFor(class, b.capacity)
	start := time.Now()
	for {
		if b.tryTake(float64(cost), floor) {
			g.recordSpend(class, float64(cost))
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

func (g *Governor) recordSpend(class GovClass, cost float64) {
	g.spendMu.Lock()
	idx := g.ringPos % 2
	g.spend[class][idx] += cost
	g.spendMu.Unlock()
}

// P0WindowSpend returns P0 tokens acquired in the current window — the §12.10
// STARVED probe ("P0 demand alone approaches bucket capacity").
func (g *Governor) P0WindowSpend() float64 {
	g.spendMu.Lock()
	defer g.spendMu.Unlock()
	return g.spend[P0][g.ringPos%2]
}

// Level returns the current choke level (for re-render/tests).
func (g *Governor) Level() ChokeLevel { return g.choke }

// Evaluate advances one evaluation window and returns the (possibly unchanged)
// choke level, applying:
//   - upward (tighter) moves immediately;
//   - downward (relief) moves only after TWO consecutive windows (hysteresis);
//   - STARVED when P0 demand alone ≥ refill (I11: over-provisioned).
//
// On any change it calls levers.Apply(level) and publishes governor.decision.
func (g *Governor) Evaluate(now time.Time) ChokeLevel {
	if now.Before(g.evalAt.Add(g.window)) {
		return g.choke
	}
	_ = now
	g.evalAt = now
	g.ringPos++
	// Roll: the just-completed window (prev) holds this period's spend; zero
	// the new current window (cur) that will accumulate the next period.
	g.spendMu.Lock()
	cur := g.ringPos % 2
	prev := (g.ringPos + 1) % 2
	for c := range g.spend {
		g.spend[c][cur] = 0
	}
	p0Spend := g.spend[P0][prev]
	g.spendMu.Unlock()

	tokens, cap, _ := g.read.snapshot()
	headroom := tokens / cap
	if headroom > 1 {
		headroom = 1
	}
	if headroom < 0 {
		headroom = 0
	}
	_, _, refill := g.read.snapshot()

	cand := Nominal
	switch {
	case p0Spend >= refill:
		cand = Starved
	case headroom < 0.05:
		cand = Choke
	case headroom < 0.15:
		cand = Constrained
	case headroom < 0.30:
		cand = Economy
	}

	if cand > g.choke {
		// Tighter immediately.
		from := g.choke
		g.choke = cand
		g.downHeld = 0
		g.onChange(from, cand, headroom, p0Spend)
		return g.choke
	}
	if cand < g.choke {
		g.downHeld++
		if g.downHeld < 2 {
			return g.choke // hysteresis: hold the tighter level
		}
		from := g.choke
		g.choke = cand
		g.downHeld = 0
		g.onChange(from, cand, headroom, p0Spend)
	}
	return g.choke
}

func (g *Governor) onChange(from, to ChokeLevel, headroom, p0Spend float64) {
	if g.levers != nil {
		g.levers.Apply(to)
	}
	if g.publisher != nil {
		_ = g.publisher.Publishf("governor", domain.EvGovernorDecision, "", "", domain.GovernorDecisionPayload{
			Bucket:        "read",
			FromLevel:     from.String(),
			ToLevel:       to.String(),
			Headroom60s:   headroom,
			LeversChanged: nil,
			ClassMean60s:  map[string]float64{"P0": p0Spend},
		})
	}
}

// AcquireBalance blocks until cost tokens are available in the dedicated
// balance bucket (1/s, zero burst — §12.4/F4). Never touches the shared Read
// bucket, so a balance poll cannot starve market/order reads (or vice versa).
func (g *Governor) AcquireBalance(ctx context.Context, cost int) (time.Duration, error) {
	start := time.Now()
	for {
		if g.balance.tryTake(float64(cost), 0) {
			return time.Since(start), nil
		}
		if err := ctx.Err(); err != nil {
			return time.Since(start), fmt.Errorf("governor balance: %w", err)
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

// setReadTokens is the test hook for the §12.10 squeeze ladder.
func (g *Governor) setReadTokens(tokens float64) { g.read.setTokens(tokens) }
