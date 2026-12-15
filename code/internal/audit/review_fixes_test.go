package audit

// Regression tests for the artifact-review follow-up fixes: publish-after-close
// is an error (never a write to a closed handle), and the day-handle cache stays
// bounded under day-alternating timestamps (no fd drift).

import (
	"testing"
	"time"

	"kalshi-v2/internal/domain"
)

func TestPublishAfterCloseIsError(t *testing.T) {
	b, err := NewBus(t.TempDir(), "r")
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if err := b.Publish(domain.Event{Type: domain.EvRiskLock}); err == nil {
		t.Fatal("publish on closed bus succeeded — must error, never write a closed handle")
	}
	// Double-close is safe.
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestDayHandleCacheBounded(t *testing.T) {
	b, err := NewBus(t.TempDir(), "r")
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	base := time.Now().UTC()
	// Alternate across THREE days repeatedly — the cache must never exceed 2
	// handles and the LRU order must stay in sync with the map.
	for i := 0; i < 12; i++ {
		ts := base.AddDate(0, 0, -(i % 3))
		if err := b.Publish(domain.Event{TS: ts, Type: domain.EvRiskLock}); err != nil {
			t.Fatal(err)
		}
		b.mu.Lock()
		n, m := len(b.files), len(b.order)
		b.mu.Unlock()
		if n > 2 {
			t.Fatalf("day-handle cache grew to %d (want ≤2)", n)
		}
		if n != m {
			t.Fatalf("LRU order (%d) out of sync with handle map (%d)", m, n)
		}
	}
}

func TestDurableSubscriberNeverDropped(t *testing.T) {
	b, err := NewBus(t.TempDir(), "r")
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	d := b.Subscribe(Durable, 1)
	l := b.Subscribe(Lossy, 1)
	done := make(chan struct{})
	go func() {
		for i := 0; i < 8; i++ {
			<-d // durable consumer reads continuously
		}
		close(done)
	}()
	for i := 0; i < 8; i++ {
		if err := b.Publish(domain.Event{Type: domain.EvBookRecord}); err != nil {
			t.Fatal(err)
		}
	}
	<-done // all 8 durable events delivered (publisher blocked as backpressure)
	// Lossy subscriber: at most buffer delivered, drops allowed — no assertion
	// on count beyond "bus never blocked on it".
	_ = l
}
