package research

// PROVIDERS-MERGE seam tests (S2): MaxInflight / semaphore / SharedProvider
// match by provider-id PREFIX so multiple models on one provider (esp.
// freeinference/*) share its cap and its single slot, and a shared SlotArbiter
// engages for "<provider>/<model>" refs.

import (
	"context"
	"testing"
	"time"
)

func TestRouterMaxInflightByProviderPrefix(t *testing.T) {
	bus := mustBus(t)
	r := NewModelRouter(RouterConfig{
		MaxInflight: map[string]int{"openrouter": 4, "freeinference": 1},
	}, bus)

	// providerCap: prefix lookup.
	if got := r.providerCap("openrouter/google/gemma-4-31b-it:free"); got != 4 {
		t.Fatalf("openrouter prefix cap = %d, want 4", got)
	}
	if got := r.providerCap("freeinference/deepseek-v4-flash"); got != 1 {
		t.Fatalf("freeinference prefix cap = %d, want 1", got)
	}
	if got := r.providerCap("unknown/model"); got != 1 {
		t.Fatalf("unknown provider cap = %d, want default 1", got)
	}

	// All freeinference models share ONE 1-slot semaphore.
	s1 := r.semaphore("freeinference/deepseek-v4-flash")
	s2 := r.semaphore("freeinference/other-model")
	if s1 != s2 {
		t.Fatal("freeinference/* models must share ONE semaphore")
	}
	if cap(s1) != 1 {
		t.Fatalf("shared freeinference semaphore cap = %d, want 1", cap(s1))
	}
	if cap(r.semaphore("openrouter/google/gemma-4-31b-it:free")) != 4 {
		t.Fatalf("openrouter semaphore cap != 4")
	}

	// Behavioural: acquiring the shared slot for model A blocks model B until
	// A releases (one provider-wide slot).
	relA, ok := r.acquireSlot(context.Background(), "freeinference/deepseek-v4-flash")
	if !ok {
		t.Fatal("acquire A failed")
	}
	acquired := make(chan bool, 1)
	go func() {
		relB, ok := r.acquireSlot(context.Background(), "freeinference/other-model")
		if ok {
			relB()
		}
		acquired <- ok
	}()
	select {
	case <-acquired:
		t.Fatal("model B acquired the freeinference slot while model A held it (semaphore not shared)")
	case <-time.After(40 * time.Millisecond):
	}
	relA()
	select {
	case ok := <-acquired:
		if !ok {
			t.Fatal("model B failed to acquire after release")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("model B never acquired the shared slot after release")
	}

	// Exact-model override keeps its own gate + cap (MaxInflight[name] > 0).
	r2 := NewModelRouter(RouterConfig{
		MaxInflight: map[string]int{"openrouter": 4, "openrouter/special": 2},
	}, bus)
	if got := r2.providerCap("openrouter/special"); got != 2 {
		t.Fatalf("exact override cap = %d, want 2", got)
	}
	if r2.semaphore("openrouter/special") == r2.semaphore("openrouter/other") {
		t.Fatal("exact-model override must keep its own semaphore")
	}
	if cap(r2.semaphore("openrouter/special")) != 2 {
		t.Fatalf("exact override semaphore cap != 2")
	}
}

func TestRouterSharedProviderPrefixMatchesArbiter(t *testing.T) {
	bus := mustBus(t)
	arb := NewSlotArbiter(3)
	r := NewModelRouter(RouterConfig{
		Primary: "freeinference/deepseek-v4-flash",
		Arbiter: arb, SharedProvider: "freeinference",
	}, bus)

	// SharedProvider is the bare provider id; the modelRef is
	// "freeinference/deepseek-v4-flash" -> prefix match engages the arbiter.
	rel, ok := r.acquireSlot(context.Background(), "freeinference/deepseek-v4-flash")
	if !ok {
		t.Fatal("acquireSlot failed")
	}
	if st := arb.Stats(); !st.Occupied {
		t.Fatalf("arbiter NOT engaged for freeinference/deepseek-v4-flash: %+v", st)
	}
	rel()
	if st := arb.Stats(); st.Occupied {
		t.Fatalf("arbiter still occupied after release: %+v", st)
	}

	// A non-shared provider does NOT touch the arbiter (semaphore path).
	rel2, ok := r.acquireSlot(context.Background(), "openrouter/google/gemma-4-31b-it:free")
	if !ok {
		t.Fatal("acquireSlot (non-shared) failed")
	}
	if st := arb.Stats(); st.Occupied {
		t.Fatalf("arbiter engaged for non-shared provider: %+v", st)
	}
	rel2()

	// Exact SharedProvider name still matches too.
	rExact := NewModelRouter(RouterConfig{
		Primary: "freeinference/deepseek-v4-flash",
		Arbiter: arb, SharedProvider: "freeinference/deepseek-v4-flash",
	}, bus)
	rel3, ok := rExact.acquireSlot(context.Background(), "freeinference/deepseek-v4-flash")
	if !ok {
		t.Fatal("exact SharedProvider acquire failed")
	}
	if st := arb.Stats(); !st.Occupied {
		t.Fatal("exact SharedProvider name did not engage the arbiter")
	}
	rel3()
}
