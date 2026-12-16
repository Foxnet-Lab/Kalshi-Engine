package exchange

// M1-HOTFIX-5 tests: atomic WSClient transitions + empty-hot guard (M1-AUD-07).

import (
	"context"
	"strings"
	"testing"
	"time"
)

// M1-AUD-07: on a LIVE empty connection, SetHotSet(nil) and
// UpdateSubscription(nil, remove) must never send an orderbook_delta subscribe
// (an empty subscribe triggers Kalshi error code 2 and wedges w.subReq=true).
// The first non-empty update subscribes cleanly — exactly once, with tickers.
func TestEmptyHotNeverSubscribesUntilTickers(t *testing.T) {
	cl, capSrv, hub, bus, cfg := wsHarness(t, WSClientConfig{UpdateIntervalMS: 100})
	ws := NewWSClient(cl, bus, hub, WSClientConfig{URL: cfg.URL, UpdateIntervalMS: 100})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go ws.Run(ctx)

	// Bring up a live connection with an EMPTY hot set.
	deadline := time.Now().Add(2 * time.Second)
	for ws.connOrNil() == nil && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if ws.connOrNil() == nil {
		t.Fatal("no live connection")
	}
	// Settle: the connect-time resubscribe must have suppressed the empty subscribe.
	time.Sleep(50 * time.Millisecond)

	ws.SetHotSet(nil)
	ws.UpdateSubscription(nil, []string{"KXA"})

	capSrv.mu.Lock()
	n := len(capSrv.subscribes)
	capSrv.mu.Unlock()
	if n != 0 {
		t.Fatalf("empty hot set produced %d subscribe messages (error-code-2 wedge risk): %v", n, capSrv.subscribes)
	}

	// First non-empty update subscribes cleanly.
	ws.UpdateSubscription([]string{"KXA"}, nil)
	deadline = time.Now().Add(2 * time.Second)
	for {
		capSrv.mu.Lock()
		n = len(capSrv.subscribes)
		capSrv.mu.Unlock()
		if n > 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	capSrv.mu.Lock()
	defer capSrv.mu.Unlock()
	if len(capSrv.subscribes) != 1 {
		t.Fatalf("subscribes = %d, want exactly 1 after the first ticker: %v", len(capSrv.subscribes), capSrv.subscribes)
	}
	if !strings.Contains(capSrv.subscribes[0], "KXA") {
		t.Fatalf("subscribe missing ticker KXA: %s", capSrv.subscribes[0])
	}
	if strings.Contains(capSrv.subscribes[0], `"market_tickers":null`) {
		t.Fatalf("subscribe sent market_tickers:null: %s", capSrv.subscribes[0])
	}
}

// M1-AUD-07: pre-connect transitions update the hot set under w.mu even with an
// empty REMOVE-only diff (removal of an unknown ticker is a no-op, and the hot
// set stays empty so no subscribe is ever sent).
func TestPreConnectRemoveOnlyLeavesEmptyHot(t *testing.T) {
	cl, capSrv, hub, bus, cfg := wsHarness(t, WSClientConfig{})
	ws := NewWSClient(cl, bus, hub, WSClientConfig{URL: cfg.URL})

	ws.UpdateSubscription(nil, []string{"KXA"}) // before Run: hot stays empty
	if got := len(ws.snapshotHotSet()); got != 0 {
		t.Fatalf("remove-only pre-connect hot = %d, want 0", got)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go ws.Run(ctx)

	deadline := time.Now().Add(2 * time.Second)
	for ws.connOrNil() == nil && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond)
	capSrv.mu.Lock()
	defer capSrv.mu.Unlock()
	if len(capSrv.subscribes) != 0 {
		t.Fatalf("empty hot set subscribed on reconnect: %v", capSrv.subscribes)
	}
}
