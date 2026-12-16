package app

// M1-HOTFIX-3 §6 integration tests: end-to-end StartM1 wiring (sweeper -> hub
// -> WS initial subscribe from empty boot), plus lever cadence scaling. These
// run under -race in CI (AGENTS.md Wiring Integration Tests rule).

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/config"
	"kalshi-v2/internal/exchange"
	"kalshi-v2/internal/read"
	"kalshi-v2/internal/research"
	"kalshi-v2/internal/sweep"
)

func tempKeyClient(t *testing.T, base string) *exchange.Client {
	t.Helper()
	_, priv, _ := ed25519.GenerateKey(rand.Reader)
	der, _ := x509.MarshalPKCS8PrivateKey(priv)
	p := filepath.Join(t.TempDir(), "k.pem")
	if err := os.WriteFile(p, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	cl, err := exchange.New(exchange.Config{BaseURL: base, KeyID: "k", KeyFile: p})
	if err != nil {
		t.Fatal(err)
	}
	return cl
}

// StartM1 end-to-end: the sweeper's immediate walk feeds the hub, whose
// onHotChange arrives at the WS client pre-ack and issues the INITIAL
// orderbook_delta subscribe (never with null) — the empty-hot boot path.
func TestStartM1InitialSubscribeFromEmptyBoot(t *testing.T) {
	bus, err := audit.NewBus(t.TempDir(), "m1-test")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = bus.Close() }()

	// Board: two active markets with string _fp fields.
	mkts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/trade-api/v2/markets" {
			_, _ = fmt.Fprint(w, `{"markets":[
				{"ticker":"KXA","series_ticker":"KXA","status":"active","open_interest_fp":"60.00","volume_24h_fp":"0.00"},
				{"ticker":"KXB","series_ticker":"KXB","status":"active","open_interest_fp":"70.00","volume_24h_fp":"0.00"}
			],"cursor":""}`)
			return
		}
		_, _ = fmt.Fprint(w, `{"balance_dollars":"5.00"}`)
	}))
	t.Cleanup(mkts.Close)

	var mu sync.Mutex
	var subs [][]byte
	up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	wsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
			subs = append(subs, append([]byte(nil), msg...))
			mu.Unlock()
			if strings.Contains(string(msg), `"cmd":"subscribe"`) {
				_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"subscribed","msg":{"channel":"orderbook_delta","sid":7}}`))
			}
		}
	}))
	t.Cleanup(wsSrv.Close)

	cl := tempKeyClient(t, mkts.URL)
	ctx, cancel := context.WithCancel(context.Background())
	rt, err := StartM1(ctx, bus, cl, cl.Governor(), M1Options{
		MarketWS:      "ws" + strings.TrimPrefix(wsSrv.URL, "http"),
		HotMax:        100,
		SweepEvery:    time.Hour, // only the immediate WalkOnce matters
		SweepMinDepth: 50,
		StaleAfter:    5 * time.Second,
		RecordEvery:   time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cancel()

	// Wait for the initial subscribe carrying KXA+KXB (never null).
	deadline := time.Now().Add(3 * time.Second)
	var sawSubscribe, sawNull, sawBoth bool
	for time.Now().Before(deadline) {
		mu.Lock()
		for _, m := range subs {
			s := string(m)
			if strings.Contains(s, `"cmd":"subscribe"`) {
				sawSubscribe = true
				if strings.Contains(s, `"market_tickers":null`) {
					sawNull = true
				}
				if strings.Contains(s, "KXA") && strings.Contains(s, "KXB") {
					sawBoth = true
				}
			}
		}
		mu.Unlock()
		if sawSubscribe {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !sawSubscribe || !sawBoth {
		t.Fatalf("initial orderbook_delta subscribe missing both tickers: saw=%v both=%v", sawSubscribe, sawBoth)
	}
	if sawNull {
		t.Fatal("initial subscribe carried \"market_tickers\":null (empty-boot path, §1)")
	}
	if ht := rt.Hub.Stats().Hot; ht != 2 {
		t.Fatalf("hub hot = %d, want 2 (sweeper shortlist fed the hub)", ht)
	}
}

// Levers scale sweep + fallback cadences and the hot-set cap under all choke
// levels (race-free via atomic cadence / SetCadence).
func TestM1LeversScaleCadences(t *testing.T) {
	bus, _ := audit.NewBus(t.TempDir(), "t")
	defer func() { _ = bus.Close() }()
	cl := tempKeyClient(t, "https://unreachable.invalid")
	hub := read.NewBookHub(bus, 16, time.Minute, 5*time.Second, 2, 500, nil, nil)
	fb := exchange.NewRestFallback(cl, hub, 5*time.Second, 5*time.Second)
	sw := sweep.New(cl, sweep.Options{PageSize: 5, MinDepth: 0, MaxPages: 2}, nil)
	rt := &M1Runtime{Hub: hub, Sweep: sw, Fallback: fb}
	lv := &m1Levers{rt: rt}

	lv.Apply(exchange.Economy)
	if c := sw.Cadence(); c != 120*time.Second {
		t.Fatalf("economy sweep cadence = %v, want 120s", c)
	}
	if c := fb.Cadence(); c != 5*time.Second {
		t.Fatalf("economy fallback cadence = %v, want 5s", c)
	}
	lv.Apply(exchange.Constrained)
	if c := fb.Cadence(); c != 10*time.Second {
		t.Fatalf("constrained fallback cadence = %v, want 10s", c)
	}
	if got := hub.HotMaxCap(); got != 250 {
		t.Fatalf("constrained hot cap = %d, want 250 (baseHotMax 500 / 2, absolute)", got)
	}
	lv.Apply(exchange.Choke)
	if c := sw.Cadence(); c != 0 {
		t.Fatalf("choke sweep cadence = %v, want 0 (paused, M1-AUD-04)", c)
	}
	if c := fb.Cadence(); c != 20*time.Second {
		t.Fatalf("choke fallback cadence = %v, want 20s (5s * 4)", c)
	}
	if got := hub.HotMaxCap(); got != 125 {
		t.Fatalf("choke hot cap = %d, want 125 (baseHotMax 500 / 4, absolute from baseline)", got)
	}
	// Monotonic recovery: Constrained after Choke must not compound (/2 on /4).
	lv.Apply(exchange.Constrained)
	if got := hub.HotMaxCap(); got != 250 {
		t.Fatalf("constrained-after-choke hot cap = %d, want 250 (no compounding, M1-AUD-04)", got)
	}
	lv.Apply(exchange.Starved)
	if c := sw.Cadence(); c != 0 {
		t.Fatalf("starved sweep cadence = %v, want 0 (parked)", c)
	}
	if c := fb.Cadence(); c != 0 {
		t.Fatalf("starved fallback cadence = %v, want 0 (parked, I11)", c)
	}
	lv.Apply(exchange.Nominal)
	if c := sw.Cadence(); c != 60*time.Second {
		t.Fatalf("nominal sweep cadence = %v, want 60s", c)
	}
	if hub.HotMaxCap() != 500 {
		t.Fatalf("nominal hot cap = %d, want 500 (restored)", hub.HotMaxCap())
	}
}

// M2-AUD-04: the §12.10 P3 levers scale/pause the research plane + feeds —
// Economy x0.5, Constrained P3 paused, Choke/Starved publish-only + paused,
// Nominal restores baselines.
func TestM1LeversP3Research(t *testing.T) {
	bus, err := audit.NewBus(t.TempDir(), "p3-test")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = bus.Close() }()
	pl := research.NewPlane(research.PlaneOptions{Bus: bus, Conf: config.Resolved{}})
	lv := &m1Levers{research: pl}

	lv.Apply(exchange.Economy)
	if pl.Cadence() != 2*p3ResearchBase || pl.Feeds.Cadence() != 2*p3FeedBase || pl.PublishOnly() {
		t.Fatalf("economy P3: cadence=%v feeds=%v publishOnly=%v", pl.Cadence(), pl.Feeds.Cadence(), pl.PublishOnly())
	}
	lv.Apply(exchange.Constrained)
	if pl.Cadence() != 0 || pl.Feeds.Cadence() != 0 || pl.PublishOnly() {
		t.Fatalf("constrained P3: cadence=%v feeds=%v publishOnly=%v (want paused)", pl.Cadence(), pl.Feeds.Cadence(), pl.PublishOnly())
	}
	lv.Apply(exchange.Choke)
	if !pl.PublishOnly() || pl.Cadence() != 0 || pl.Feeds.Cadence() != 0 {
		t.Fatalf("choke P3: cadence=%v feeds=%v publishOnly=%v (want publish-only)", pl.Cadence(), pl.Feeds.Cadence(), pl.PublishOnly())
	}
	lv.Apply(exchange.Starved)
	if !pl.PublishOnly() || pl.Cadence() != 0 {
		t.Fatalf("starved P3: publishOnly=%v cadence=%v", pl.PublishOnly(), pl.Cadence())
	}
	lv.Apply(exchange.Nominal)
	if pl.PublishOnly() || pl.Cadence() != p3ResearchBase || pl.Feeds.Cadence() != p3FeedBase {
		t.Fatalf("nominal P3: cadence=%v feeds=%v publishOnly=%v (want baselines)", pl.Cadence(), pl.Feeds.Cadence(), pl.PublishOnly())
	}
}
