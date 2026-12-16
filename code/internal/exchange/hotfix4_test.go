package exchange

// M1-HOTFIX-4 tests: WSClient state machine, terminal channel errors,
// update_interval_ms, and the hub sampler/coalescer + drop counting.

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/domain"
	"kalshi-v2/internal/read"
)

// local frame helpers (the read-package tests have their own).
func hfSnap(market string, seq int64, bids, asks map[float64]float64) read.WSFrame {
	b := map[int]float64{}
	for p, q := range bids {
		b[hfPx(p)] = q
	}
	a := map[int]float64{}
	for p, q := range asks {
		a[hfPx(p)] = q
	}
	return read.WSFrame{Kind: read.FrameSnapshot, Market: market, Seq: seq, Bids: b, Asks: a, At: time.Now().UTC()}
}

func hfDelta(market string, seq int64, bidPx, bidQty float64) read.WSFrame {
	return read.WSFrame{Kind: read.FrameDelta, Market: market, Seq: seq,
		Bid: read.LevelChanges{Set: map[int]float64{hfPx(bidPx): bidQty}}, At: time.Now().UTC()}
}

func hfPx(p float64) int { return int(math.Round(p * 10000)) }

type captureServer struct {
	mu         sync.Mutex
	subscribes []string // subscribe messages
	all        []string // every client message
	conns      atomic.Int64
	ackID      int64
	ackOnFirst bool
}

// wsHarness builds a client + a gorilla capture server + the wired config.
func wsHarness(t *testing.T, in WSClientConfig) (*Client, *captureServer, *read.BookHub, *audit.Bus, WSClientConfig) {
	t.Helper()
	capSrv := &captureServer{ackID: 7, ackOnFirst: true}
	up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capSrv.conns.Add(1)
		conn, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		first := true
		for {
			_, msg, err := conn.ReadMessage()
			if err != nil {
				return
			}
			s := string(msg)
			capSrv.mu.Lock()
			capSrv.all = append(capSrv.all, s)
			if strings.Contains(s, `"cmd":"subscribe"`) {
				capSrv.subscribes = append(capSrv.subscribes, s)
				if capSrv.ackOnFirst && first {
					first = false
					_ = conn.WriteMessage(websocket.TextMessage, []byte(
						`{"type":"subscribed","msg":{"channel":"orderbook_delta","sid":`+itoaU(capSrv.ackID)+`}}`))
				}
			}
			capSrv.mu.Unlock()
		}
	}))
	t.Cleanup(srv.Close)

	_, priv, _ := ed25519.GenerateKey(rand.Reader)
	cl := &Client{cfg: Config{BaseURL: "https://external-api.kalshi.com", KeyID: "k"}, priv: priv,
		hc: &http.Client{}, costs: map[string]int{}, defaultCost: 10}
	bus, _ := audit.NewBus(t.TempDir(), "t")
	t.Cleanup(func() { _ = bus.Close() })
	hub := read.NewBookHub(bus, 64, time.Minute, 5*time.Second, 2, 100, nil, nil)
	cfg := in
	cfg.URL = "ws" + strings.TrimPrefix(srv.URL, "http")
	if cfg.BaseBackoff <= 0 {
		cfg.BaseBackoff = 30 * time.Millisecond
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = 120 * time.Millisecond
	}
	return cl, capSrv, hub, bus, cfg
}

func itoaU(n int64) string { return fmt.Sprintf("%d", n) }

// M1-AUD-01: hot-set updates apply BEFORE connection — a pre-connect
// UpdateSubscription is honored by the reconnect resubscribe.
func TestPreConnectUpdateSubscriptionHonoredOnReconnect(t *testing.T) {
	cl, capSrv, hub, bus, cfg := wsHarness(t, WSClientConfig{})
	ws := NewWSClient(cl, bus, hub, WSClientConfig{URL: cfg.URL})
	// Before Run: no conn yet — hot must still be updated.
	ws.UpdateSubscription([]string{"KXA", "KXB"}, nil)
	if got := len(ws.snapshotHotSet()); got != 2 {
		t.Fatalf("pre-connect hot = %d, want 2", got)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go ws.Run(ctx)
	time.Sleep(150 * time.Millisecond)
	capSrv.mu.Lock()
	defer capSrv.mu.Unlock()
	if len(capSrv.subscribes) == 0 {
		t.Fatal("no subscribe sent after connect")
	}
	if !strings.Contains(capSrv.subscribes[0], "KXA") || !strings.Contains(capSrv.subscribes[0], "KXB") {
		t.Fatalf("reconnect resubscribe missing pre-connect ticks: %s", capSrv.subscribes[0])
	}
}

// M1-AUD-01: a hot-set DIFF queued pre-ack (subReq && sid==0) is flushed as
// add_markets once the subscribed ack lands.
func TestPreAckDiffQueueFlushedOnAck(t *testing.T) {
	cl, capSrv, hub, bus, cfg := wsHarness(t, WSClientConfig{})
	// ackOnFirst: the harness acks the FIRST subscribe only.
	ws := NewWSClient(cl, bus, hub, WSClientConfig{URL: cfg.URL})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go ws.Run(ctx)

	// Wait for the connection before issuing diffs (conn-nil calls only update hot).
	deadline := time.Now().Add(2 * time.Second)
	for ws.connOrNil() == nil && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	ws.SetHotSet([]string{"KXA", "KXB"})        // !subReq -> subscribe (ack will land)
	ws.SetHotSet([]string{"KXA", "KXB", "KXC"}) // subReq && sid==0 -> queue [KXC]
	deadline = time.Now().Add(2 * time.Second)
	for ws.currentSID() != 7 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(80 * time.Millisecond) // flush happens on ack
	capSrv.mu.Lock()
	defer capSrv.mu.Unlock()
	var sawAddKC, sawSID bool
	for _, s := range capSrv.all {
		if strings.Contains(s, `"action":"add_markets"`) && strings.Contains(s, "KXC") {
			sawAddKC = true
			if strings.Contains(s, `"sids":[7]`) {
				sawSID = true
			}
		}
	}
	if !sawAddKC || !sawSID {
		t.Fatalf("pre-ack KXC diff not flushed as add_markets w/ sid: %v", capSrv.all)
	}
}

// M1-AUD-03: a terminal channel error (code 25) forces a clean reconnect, and
// the hot set survives (resubscribe on the new connection).
func TestTerminalErrorCode25Reconnects(t *testing.T) {
	up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	var conns atomic.Int64
	ch := make(chan int, 8) // signals: 1 = ack sent, 2 = error sent
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conns.Add(1)
		conn, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		for {
			_, _, err := conn.ReadMessage()
			if err != nil {
				return
			}
			if conns.Load() == 1 {
				_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"subscribed","msg":{"channel":"orderbook_delta","sid":7}}`))
				ch <- 1
				_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"error","msg":{"code":25,"msg":"terminal"}}`))
				ch <- 2
			}
			// connection 2: just read (client resubscribes)
		}
	}))
	t.Cleanup(srv.Close)
	bus, _ := audit.NewBus(t.TempDir(), "t")
	defer func() { _ = bus.Close() }()
	states := bus.Subscribe(audit.Lossy, 64)
	_, priv, _ := ed25519.GenerateKey(rand.Reader)
	cl := &Client{cfg: Config{BaseURL: "https://external-api.kalshi.com", KeyID: "k"}, priv: priv,
		hc: &http.Client{}, costs: map[string]int{}, defaultCost: 10}
	hub := read.NewBookHub(bus, 64, time.Minute, 5*time.Second, 2, 100, nil, nil)
	ws := NewWSClient(cl, bus, hub, WSClientConfig{URL: "ws" + strings.TrimPrefix(srv.URL, "http"),
		BaseBackoff: 30 * time.Millisecond, MaxBackoff: 120 * time.Millisecond})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go ws.Run(ctx)
	ws.UpdateSubscription([]string{"KXT-1"}, nil)

	deadline := time.Now().Add(3 * time.Second)
	seenTerminal := false
	for time.Now().Before(deadline) {
		select {
		case ev := <-states:
			if ev.Type == domain.EvWSState {
				if p, _ := ev.Payload.(domain.WSStatePayload); p.State == "terminal_error" {
					seenTerminal = true
				}
			}
		default:
			time.Sleep(5 * time.Millisecond)
		}
		if seenTerminal && conns.Load() >= 2 {
			break
		}
	}
	if !seenTerminal {
		t.Fatal("terminal_error ws.state not emitted")
	}
	if conns.Load() < 2 {
		t.Fatalf("connections = %d, want >= 2 (terminal error forced a reconnect)", conns.Load())
	}
}

// M1-AUD-06: update_interval_ms is plumbed into the orderbook_delta subscribe.
func TestSubscribeCarriesUpdateIntervalMS(t *testing.T) {
	cl, capSrv, hub, bus, cfg := wsHarness(t, WSClientConfig{UpdateIntervalMS: 100})
	ws := NewWSClient(cl, bus, hub, WSClientConfig{URL: cfg.URL, UpdateIntervalMS: 100})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go ws.Run(ctx)
	ws.UpdateSubscription([]string{"KXT-1"}, nil)
	deadline := time.Now().Add(2 * time.Second)
	for {
		capSrv.mu.Lock()
		n := len(capSrv.subscribes)
		capSrv.mu.Unlock()
		if n > 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	capSrv.mu.Lock()
	defer capSrv.mu.Unlock()
	if len(capSrv.subscribes) == 0 || !strings.Contains(capSrv.subscribes[0], `"update_interval_ms":100`) {
		t.Fatalf("subscribe missing update_interval_ms:100: %v", capSrv.subscribes)
	}
}

// M1-AUD-05: the hub sampler emits periodic/move book.record events and reports
// rawCh overflow drops via Stats().Drops.
func TestHubSamplerAndDropCounting(t *testing.T) {
	bus, _ := audit.NewBus(t.TempDir(), "t")
	defer func() { _ = bus.Close() }()
	rec := bus.Subscribe(audit.Lossy, 256)
	h := read.NewBookHub(bus, 4, 20*time.Millisecond, 5*time.Second, 2, 100, nil, nil) // recordInterval 20ms, move 2c
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h.Start(ctx)
	h.AddMarkets([]string{"KXT-1"})
	h.Raw() <- hfSnap("KXT-1", 1, map[float64]float64{0.50: 5}, map[float64]float64{0.60: 5})

	// Move >= 2c.
	h.Raw() <- hfDelta("KXT-1", 2, 0.53, 5)

	// Simulate ingest overflow drops.
	h.CountDrop()
	h.CountDrop()

	seenPeriodicOrMove := false
	deadline := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(deadline) {
		select {
		case ev := <-rec:
			if ev.Type != domain.EvBookRecord {
				continue
			}
			p, ok := ev.Payload.(domain.BookRecordPayload)
			if !ok {
				continue
			}
			if p.Sampler == "periodic" || p.Sampler == "move" {
				pd := 0.0
				if p.YesBid != nil {
					pd = *p.YesBid
				}
				if math.Abs(pd-0.53) < 1e-6 {
					seenPeriodicOrMove = true
				}
			}
		case <-time.After(300 * time.Millisecond):
			goto check
		}
	}
	_ = deadline
check:
	if !seenPeriodicOrMove {
		t.Fatal("sampler did not emit a periodic/move book.record with the moved bid")
	}
	if st := h.Stats(); st.Drops != 2 {
		t.Fatalf("Stats().Drops = %d, want 2 (hub-owned overflow counting)", st.Drops)
	}
}

func mathAbs(v *float64) float64 {
	if v == nil {
		return 0
	}
	a := *v
	if a < 0 {
		return -a
	}
	return a
}
