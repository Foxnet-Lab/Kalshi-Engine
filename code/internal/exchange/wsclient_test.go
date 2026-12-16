package exchange

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/domain"
	"kalshi-v2/internal/read"
)

// M1-BUNDLE-SPEC §1.1 acceptance (bounded): persistent connect, snapshot-first
// (get_snapshot requested on connect AND after reconnect), reconnect with
// backoff, ws.state events on the bus.
func TestWSClientReconnectStatesAndSnapshotFirst(t *testing.T) {
	bus, err := audit.NewBus(t.TempDir(), "ws-test")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = bus.Close() }()
	states := bus.Subscribe(audit.Lossy, 64)

	var msgs, snaps, connOpen atomic.Int64
	up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		connOpen.Add(1)
		conn, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		// Ack the subscribe with the live msg.sid envelope so the pre-ack-guarded
		// get_snapshot flows; close after the client's 2nd local message
		// (subscribe + get_snapshot) to force the reconnect path.
		local := int64(0)
		for {
			_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
			_, msg, err := conn.ReadMessage()
			if err != nil {
				return
			}
			local++
			msgs.Add(1)
			if strings.Contains(string(msg), "get_snapshot") {
				snaps.Add(1)
			}
			if strings.Contains(string(msg), `"cmd":"subscribe"`) {
				_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"subscribed","msg":{"channel":"orderbook_delta","sid":42}}`))
			}
			if local >= 2 {
				_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"hello"}`))
				return // drop the connection => client reconnects
			}
		}
	}))
	t.Cleanup(srv.Close)

	_, priv, _ := ed25519.GenerateKey(rand.Reader)
	cl := &Client{cfg: Config{BaseURL: "https://external-api.kalshi.com", KeyID: "k"}, priv: priv,
		hc: &http.Client{}, costs: map[string]int{}, defaultCost: 10}

	hub := read.NewBookHub(bus, 32, time.Minute, 5*time.Second, 2, 100, nil, nil)
	ws := NewWSClient(cl, bus, hub, WSClientConfig{
		URL: "ws" + strings.TrimPrefix(srv.URL, "http"), BaseBackoff: 30 * time.Millisecond, MaxBackoff: 120 * time.Millisecond,
	})
	ws.SetHotSet([]string{"KXT-1"}) // before Run so resubscribe carries the ticker

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { ws.Run(ctx); close(done) }()

	seen := map[string]int{}
	connected := 0
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) && !(connected >= 2 && snaps.Load() >= 2) {
		select {
		case ev := <-states:
			if ev.Type != domain.EvWSState {
				continue
			}
			p, ok := ev.Payload.(domain.WSStatePayload)
			if !ok {
				continue
			}
			seen[p.State]++
			if p.State == "connected" {
				connected++
			}
		case <-time.After(900 * time.Millisecond):
			// (fall through: recheck loop condition)
		}
	}
	cancel()
	<-done

	if connected < 2 {
		t.Fatalf("connected states = %d, want >= 2 (reconnect worked): %v", connected, seen)
	}
	if snaps.Load() < 2 {
		t.Fatalf("get_snapshot requests = %d, want >= 2 (snapshot-first on connect + reconnect)", snaps.Load())
	}
	if seen["disconnected"] < 1 || seen["reconnecting"] < 1 {
		t.Fatalf("reconnect path states missing: %v", seen)
	}
	if connOpen.Load() < 2 {
		t.Fatalf("server saw %d connections, want >= 2", connOpen.Load())
	}
}
