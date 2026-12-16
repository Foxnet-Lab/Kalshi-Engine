package exchange

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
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
	"kalshi-v2/internal/read"
)

// Live Demo wire shapes (M1-HOTFIX §5): string price/qty pairs, logical
// `clock` (0,1,...), epoch `sending_ts_ms`.
const snapJSON = `{
  "type":"orderbook_snapshot","id":1,"sid":7,"seq":100,"sending_ts_ms":1797410000000,
  "msg":{"market_ticker":"KXT-1","market_id":"abc","clock":0,
    "yes_dollars_fp":[["0.50","5.00"],["0.49","3.00"]],
    "no_dollars_fp":[["0.40","4.00"],["0.45","2.00"]]}
}`
const deltaYesJSON = `{"type":"orderbook_delta","sid":7,"seq":101,"sending_ts_ms":1797410000100,
  "msg":{"market_ticker":"KXT-1","market_id":"abc","clock":1,
    "price_dollars":"0.51","delta_fp":"7.00","side":"yes","client_order_id":"o1"}}`
const deltaNoJSON = `{"type":"orderbook_delta","sid":7,"seq":102,"sending_ts_ms":1797410000200,
  "msg":{"market_ticker":"KXT-1","market_id":"abc","clock":2,
    "price_dollars":"0.40","delta_fp":"-2.00","side":"no","client_order_id":"o2"}}`

func mustParse(t *testing.T, raw string) read.WSFrame {
	t.Helper()
	f, ok := parseFrame([]byte(raw))
	if !ok {
		t.Fatalf("frame not parsed: %.80s", raw)
	}
	return f
}

// The canonical wire adapter maps snapshot -> hub bids/asks (no-side implied at
// 1 - no_price) and ACCUMULATES per-order deltas sign-wise. Prices are STRING
// pairs from live Demo; `clock` is logical while `sending_ts_ms` timestamps the
// book (a fresh frame must not be stale).
func TestParseFrameCanonicalWireShapes(t *testing.T) {
	bus, _ := audit.NewBus(t.TempDir(), "t")
	defer func() { _ = bus.Close() }()
	h := read.NewBookHub(bus, 64, time.Minute, time.Minute, 2, 100, nil, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h.Start(ctx)
	h.AddMarkets([]string{"KXT-1"})

	h.Raw() <- mustParse(t, snapJSON)
	time.Sleep(15 * time.Millisecond)
	b, ok := h.Latest("KXT-1")
	if !ok {
		t.Fatal("no book after snapshot frame")
	}
	if b.YesBid == nil || math.Abs(*b.YesBid-0.50) > 1e-6 {
		t.Fatalf("bid = %v, want 0.50 (string pairs)", b.YesBid)
	}
	if math.Abs(b.YesAsk-0.55) > 1e-6 {
		t.Fatalf("ask = %v, want 0.55 (implied 1-no_price)", b.YesAsk)
	}
	if b.At.IsZero() {
		t.Fatal("At must be stamped from sending_ts_ms")
	}
	if h.Stale("KXT-1") {
		t.Fatal("fresh frame must not be flagged stale")
	}

	h.Raw() <- mustParse(t, deltaYesJSON)
	h.Raw() <- mustParse(t, deltaNoJSON)
	time.Sleep(15 * time.Millisecond)
	b, _ = h.Latest("KXT-1")
	if b.YesBid == nil || math.Abs(*b.YesBid-0.51) > 1e-6 {
		t.Fatalf("bid after yes-delta = %v, want 0.51 (accumulate)", b.YesBid)
	}
	if math.Abs(b.YesAsk-0.55) > 1e-6 {
		t.Fatalf("ask after no-delta = %v, want 0.55 still best", b.YesAsk)
	}
	if b.YesSize != 15 || b.NoSize != 4 {
		t.Fatalf("depth bookkeeping off: yes=%v no=%v (want 15/4)", b.YesSize, b.NoSize)
	}
}

// §12.9.7 WS-kill: REST fallback (live yes_dollars/no_dollars STRING pairs)
// serves a valid fresh book, and a reconnect snapshot from the SAME truth
// reproduces it exactly.
func TestRestFallbackAndWSKillParity(t *testing.T) {
	restBody := `{"orderbooks":[
	  {"ticker":"KXT-1","orderbook_fp":{"yes_dollars":[["0.50","5.00"],["0.49","3.00"]],"no_dollars":[["0.40","4.00"]]}},
	  {"ticker":"KXT-2","orderbook_fp":{"yes_dollars":[["0.60","2.00"]],"no_dollars":[["0.30","6.00"]]}}
	]}`
	var explodeOK atomicBool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/trade-api/v2/markets/orderbooks") {
			http.NotFound(w, r)
			return
		}
		tks := r.URL.Query()["tickers"]
		explodeOK.set(len(tks) == 2 && tks[0] != "KXT-1,KXT-2")
		_, _ = fmt.Fprint(w, restBody)
	}))
	t.Cleanup(srv.Close)
	_, priv, _ := ed25519.GenerateKey(rand.Reader)
	cl := &Client{cfg: Config{BaseURL: srv.URL, KeyID: "k"}, priv: priv, hc: srv.Client(),
		costs: map[string]int{}, defaultCost: 10, gov: NewBasicGovernor()}

	bus, _ := audit.NewBus(t.TempDir(), "t")
	defer func() { _ = bus.Close() }()
	hub := read.NewBookHub(bus, 64, time.Minute, 5*time.Second, 2, 100, nil, nil)
	fallback := NewRestFallback(cl, hub, time.Second, 40*time.Millisecond)
	hub.AddMarkets([]string{"KXT-1", "KXT-2"})
	hub.RequestSnapshots([]string{"KXT-1", "KXT-2"})

	if err := fallback.FetchAndInject(context.Background(), []string{"KXT-1", "KXT-2"}); err != nil {
		t.Fatal(err)
	}
	if !explodeOK.get() {
		t.Fatal("orderbooks fallback must use explode:true (?tickers=A&tickers=B), never CSV")
	}
	b1, ok := hub.Latest("KXT-1")
	if !ok || b1.YesBid == nil || math.Abs(*b1.YesBid-0.50) > 1e-6 {
		t.Fatalf("fallback KXT-1 bid = %v ok=%v (string yes_dollars)", pb(b1.YesBid), ok)
	}
	if math.Abs(b1.YesAsk-0.60) > 1e-6 { // no 0.40 -> yes-ask 1-0.40 = 0.60
		t.Fatalf("fallback KXT-1 ask = %v, want 0.60", b1.YesAsk)
	}
	if b1.At.IsZero() {
		t.Fatal("fallback book must carry a valid At")
	}

	snap := `{"type":"orderbook_snapshot","sid":9,"seq":200,"sending_ts_ms":` +
		fmt.Sprintf("%d", time.Now().UnixMilli()) +
		`,"msg":{"market_ticker":"KXT-1","clock":3,"yes_dollars_fp":[["0.50","5.00"],["0.49","3.00"]],"no_dollars_fp":[["0.40","4.00"]]}}`
	ctx, cancel := context.WithCancel(context.Background())
	hub.Start(ctx)
	hub.Raw() <- mustParse(t, snap)
	time.Sleep(15 * time.Millisecond)
	cancel()
	b2, _ := hub.Latest("KXT-1")
	if b2.YesBid == nil || math.Abs(*b2.YesBid-*b1.YesBid) > 1e-9 || math.Abs(b2.YesAsk-b1.YesAsk) > 1e-9 {
		t.Fatalf("reconnect snapshot diverged from REST truth: fallback bid=%v ask=%v vs snap bid=%v ask=%v",
			*b1.YesBid, b1.YesAsk, pb(b2.YesBid), b2.YesAsk)
	}
}

// M1-HOTFIX §2: AsyncAPI update_subscription envelope — action + sids +
// market_tickers; never "market_tickers": null on subscribe; empty-hot boot
// sends nothing. The ack sid is captured from the live `msg.sid` envelope.
func TestUpdateSubscriptionEnvelopeAndEmptyBoot(t *testing.T) {
	bus, _ := audit.NewBus(t.TempDir(), "t")
	defer func() { _ = bus.Close() }()
	var got [][]byte
	var mu sync.Mutex
	up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		for {
			_, msg, err := conn.ReadMessage()
			if err != nil {
				return
			}
			mu.Lock()
			got = append(got, append([]byte(nil), msg...))
			mu.Unlock()
			var cmd struct {
				Cmd    string          `json:"cmd"`
				Params json.RawMessage `json:"params"`
			}
			_ = json.Unmarshal(msg, &cmd)
			// Acknowledge the subscribe with a live msg.sid envelope.
			if cmd.Cmd == "subscribe" {
				_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"subscribed","id":1,"msg":{"channel":"orderbook_delta","sid":9001}}`))
			}
		}
	}))
	t.Cleanup(srv.Close)
	_, priv, _ := ed25519.GenerateKey(rand.Reader)
	cl := &Client{cfg: Config{BaseURL: "https://external-api.kalshi.com", KeyID: "k"}, priv: priv,
		hc: &http.Client{}, costs: map[string]int{}, defaultCost: 10}
	hub := read.NewBookHub(bus, 64, time.Minute, 5*time.Second, 2, 100, nil, nil)

	// Empty boot: Run with NO hot set must send nothing (no null subscribe).
	ws := NewWSClient(cl, bus, hub, WSClientConfig{URL: "ws" + strings.TrimPrefix(srv.URL, "http"),
		BaseBackoff: 30 * time.Millisecond, MaxBackoff: 120 * time.Millisecond})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { ws.Run(ctx); close(done) }()
	time.Sleep(120 * time.Millisecond)
	if n := msgsCount(&mu, got); n != 0 {
		t.Fatalf("empty-hot boot sent %d messages (must send none until tickers exist)", n)
	}

	// Populate the hot set: subscribe(no null) + get_snapshot; the normative
	// flow waits for the `subscribed` ack so update commands echo the sid.
	ws.SetHotSet([]string{"KXT-1", "KXT-2"})
	deadline := time.Now().Add(2 * time.Second)
	for ws.currentSID() != 9001 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if ws.currentSID() != 9001 {
		t.Fatalf("subscribed ack msg.sid not captured: got %d want 9001", ws.currentSID())
	}
	// M1-HOTFIX-2 §3: a hot-set DIFF after the ack must send update_subscription
	// with the echoed sid.
	ws.SetHotSet([]string{"KXT-1", "KXT-2", "KXT-3"})
	ws.RequestSnapshots([]string{"KXT-1"})
	time.Sleep(120 * time.Millisecond)
	mu.Lock()
	msgs := append([][]byte(nil), got...)
	mu.Unlock()

	var sawSubscribe, sawGetSnap, sawAdd, sawNull, sawSID bool
	for _, m := range msgs {
		s := string(m)
		if strings.Contains(s, `"market_tickers":null`) {
			sawNull = true
		}
		if strings.Contains(s, `"cmd":"subscribe"`) {
			sawSubscribe = true
			continue
		}
		if strings.Contains(s, `"cmd":"update_subscription"`) {
			// Post-ack only: the client emits updates only once the sid is known
			// (pre-ack guard proven separately by TestNoUpdateSubscriptionBeforeAck),
			// so EVERY captured update must echo the server-assigned sid.
			if !strings.Contains(s, `"sids":[9001]`) {
				t.Fatalf("update_subscription missing echoed sid (would error code 12): %.120s", s)
			}
			if strings.Contains(s, `"action":"get_snapshot"`) {
				sawGetSnap = true
				sawSID = true
			}
			if strings.Contains(s, `"action":"add_markets"`) && strings.Contains(s, `"KXT-3"`) {
				sawAdd = true
			}
		}
	}
	if !sawSubscribe {
		t.Fatal("no subscribe sent after hot set populated")
	}
	if sawNull {
		t.Fatal("subscribe carried \"market_tickers\":null — live-wire bug (§2)")
	}
	if !sawGetSnap || !sawSID {
		t.Fatal("no get_snapshot with echoed sid sent after ack")
	}
	if !sawAdd {
		t.Fatal("hot-set diff add_markets not sent after the ack (M1-HOTFIX-2 §3)")
	}
	cancel()
	<-done
}

// M1-HOTFIX-2 §2/§3: while the server never acks (sid == 0), NO
// update_subscription may be sent — only the subscribe itself.
func TestNoUpdateSubscriptionBeforeAck(t *testing.T) {
	bus, _ := audit.NewBus(t.TempDir(), "t")
	defer func() { _ = bus.Close() }()
	var mu sync.Mutex
	var got [][]byte
	up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		for {
			_, msg, err := conn.ReadMessage()
			if err != nil {
				return
			}
			mu.Lock()
			got = append(got, append([]byte(nil), msg...))
			mu.Unlock()
			// NO subscribed ack — the client must never send update_subscription.
		}
	}))
	t.Cleanup(srv.Close)
	_, priv, _ := ed25519.GenerateKey(rand.Reader)
	cl := &Client{cfg: Config{BaseURL: "https://external-api.kalshi.com", KeyID: "k"}, priv: priv,
		hc: &http.Client{}, costs: map[string]int{}, defaultCost: 10}
	hub := read.NewBookHub(bus, 64, time.Minute, 5*time.Second, 2, 100, nil, nil)
	ws := NewWSClient(cl, bus, hub, WSClientConfig{URL: "ws" + strings.TrimPrefix(srv.URL, "http"),
		BaseBackoff: 30 * time.Millisecond, MaxBackoff: 120 * time.Millisecond})
	ctx, cancel := context.WithCancel(context.Background())
	go ws.Run(ctx)

	ws.SetHotSet([]string{"KXT-1", "KXT-2"})
	ws.RequestSnapshots([]string{"KXT-1", "KXT-2"})
	ws.UpdateSubscription([]string{"KXT-3"}, nil)
	time.Sleep(150 * time.Millisecond) // several poll windows; sid never resolves
	cancel()

	mu.Lock()
	msgs := append([][]byte(nil), got...)
	mu.Unlock()
	for _, m := range msgs {
		if strings.Contains(string(m), `"cmd":"update_subscription"`) {
			t.Fatalf("update_subscription sent while sid==0 (would error code 12): %.120s", string(m))
		}
	}
	if len(msgs) == 0 {
		t.Fatal("expected at least the subscribe to have been sent")
	}
}

// M1-HOTFIX §2: concurrent SetHotSet + requestSnapshotsFor must be race-free
// (writeMu serializes gorilla writes) and produce well-formed messages only.
func TestConcurrentHotSetAndSnapshotsNoRace(t *testing.T) {
	bus, _ := audit.NewBus(t.TempDir(), "t")
	defer func() { _ = bus.Close() }()
	up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	var bad atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		for {
			_, msg, err := conn.ReadMessage()
			if err != nil {
				return
			}
			var cmd map[string]any
			if json.Unmarshal(msg, &cmd) != nil {
				bad.Add(1)
			}
			if c, _ := cmd["cmd"].(string); c == "subscribe" {
				_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"subscribed","msg":{"channel":"orderbook_delta","sid":7}}`))
			}
		}
	}))
	t.Cleanup(srv.Close)
	_, priv, _ := ed25519.GenerateKey(rand.Reader)
	cl := &Client{cfg: Config{BaseURL: "https://external-api.kalshi.com", KeyID: "k"}, priv: priv,
		hc: &http.Client{}, costs: map[string]int{}, defaultCost: 10}
	hub := read.NewBookHub(bus, 64, time.Minute, 5*time.Second, 2, 100, nil, nil)
	ws := NewWSClient(cl, bus, hub, WSClientConfig{URL: "ws" + strings.TrimPrefix(srv.URL, "http"),
		BaseBackoff: 30 * time.Millisecond, MaxBackoff: 120 * time.Millisecond})
	ctx, cancel := context.WithCancel(context.Background())
	go ws.Run(ctx)

	var wg sync.WaitGroup
	for i := 0; i < 24; i++ {
		wg.Add(2)
		go func(n int) {
			defer wg.Done()
			ws.SetHotSet([]string{fmt.Sprintf("KX-%02d", n%8)})
		}(i)
		go func(n int) {
			defer wg.Done()
			ws.RequestSnapshots([]string{fmt.Sprintf("KX-%02d", n%8)})
		}(i)
	}
	wg.Wait()
	time.Sleep(80 * time.Millisecond)
	cancel()
	if bad.Load() > 0 {
		t.Fatalf("%d malformed messages under concurrency", bad.Load())
	}
}

func msgsCount(mu *sync.Mutex, msgs [][]byte) int {
	mu.Lock()
	defer mu.Unlock()
	return len(msgs)
}

func pb(p *float64) float64 {
	if p == nil {
		return 0
	}
	return *p
}

// M1-HOTFIX-3 §3: /markets/orderbooks enforces maxItems 100 — tickers chunk.
func TestRestFallbackChunking(t *testing.T) {
	var batchSizes []int
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		batchSizes = append(batchSizes, len(r.URL.Query()["tickers"]))
		mu.Unlock()
		_, _ = fmt.Fprint(w, `{"orderbooks":[]}`)
	}))
	t.Cleanup(srv.Close)
	_, priv, _ := ed25519.GenerateKey(rand.Reader)
	cl := &Client{cfg: Config{BaseURL: srv.URL, KeyID: "k"}, priv: priv, hc: srv.Client(),
		costs: map[string]int{}, defaultCost: 10, gov: NewBasicGovernor()}
	bus, _ := audit.NewBus(t.TempDir(), "t")
	defer func() { _ = bus.Close() }()
	hub := read.NewBookHub(bus, 64, time.Minute, 5*time.Second, 2, 100, nil, nil)
	fallback := NewRestFallback(cl, hub, time.Second, time.Second)

	var tickers []string
	for i := 0; i < 250; i++ {
		tickers = append(tickers, fmt.Sprintf("KX-%03d", i))
	}
	if err := fallback.FetchAndInject(context.Background(), tickers); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(batchSizes) != 3 {
		t.Fatalf("batches = %d, want 3 (250 tickers / 100 per request)", len(batchSizes))
	}
	for _, n := range batchSizes {
		if n < 1 || n > orderbooksBatchMax {
			t.Fatalf("batch size %d exceeds the exchange maxItems 100", n)
		}
	}
}

type atomicBool struct{ v int32 }

func (a *atomicBool) set(b bool) {
	if b {
		atomic.StoreInt32(&a.v, 1)
	} else {
		atomic.StoreInt32(&a.v, 0)
	}
}
func (a *atomicBool) get() bool { return atomic.LoadInt32(&a.v) == 1 }
