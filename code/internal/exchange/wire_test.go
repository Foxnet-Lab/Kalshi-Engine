package exchange

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/read"
)

// canonical snapshot/delta JSON, matching specs/asyncapi.yaml field names.
const snapJSON = `{
  "type":"orderbook_snapshot","id":1,"sid":7,"seq":100,
  "msg":{"market_ticker":"KXT-1","market_id":"abc","clock":1797388800000,
    "yes_dollars_fp":[[0.50,5.0],[0.49,3.0]],
    "no_dollars_fp":[[0.40,4.0],[0.45,2.0]]},
  "sending_ts_ms":1797388800000
}`
const deltaYesJSON = `{"type":"orderbook_delta","sid":7,"seq":101,
  "msg":{"market_ticker":"KXT-1","market_id":"abc","clock":1797388800100,
    "price_dollars":"0.51","delta_fp":"7.0","side":"yes","client_order_id":"o1"}}`
const deltaNoJSON = `{"type":"orderbook_delta","sid":7,"seq":102,
  "msg":{"market_ticker":"KXT-1","market_id":"abc","clock":1797388800200,
    "price_dollars":"0.40","delta_fp":"-2.0","side":"no","client_order_id":"o2"}}`

func mustParse(t *testing.T, raw string) read.WSFrame {
	t.Helper()
	f, ok := parseFrame([]byte(raw))
	if !ok {
		t.Fatalf("frame not parsed: %.80s", raw)
	}
	return f
}

// The canonical wire adapter maps snapshot -> hub bids/asks (no-side implied at
// 1 - no_price) and ACCUMULATES per-order deltas sign-wise.
func TestParseFrameCanonicalWireShapes(t *testing.T) {
	bus, _ := audit.NewBus(t.TempDir(), "t")
	defer func() { _ = bus.Close() }()
	h := read.NewBookHub(bus, 64, time.Minute, 5*time.Second, 2, 100, nil, nil)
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
		t.Fatalf("bid = %v, want 0.50 (best yes_dollars_fp)", b.YesBid)
	}
	if math.Abs(b.YesAsk-0.55) > 1e-6 {
		t.Fatalf("ask = %v, want 0.55 (best implied 1-no_price: no 0.45)", b.YesAsk)
	}

	h.Raw() <- mustParse(t, deltaYesJSON) // yes 0.51 qty +7 -> best bid 0.51
	h.Raw() <- mustParse(t, deltaNoJSON)  // no 0.40 qty -2 (ask 0.60: 4->2)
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

// §12.9.7 WS-kill: REST fallback serves a valid book with fresh At, and a
// reconnect snapshot built from the SAME REST truth reproduces it exactly.
func TestRestFallbackAndWSKillParity(t *testing.T) {
	restBody := `{"orderbooks":[
	  {"ticker":"KXT-1","orderbook_fp":{"yes":[[0.50,5.0],[0.49,3.0]],"no":[[0.40,4.0]]}},
	  {"ticker":"KXT-2","orderbook_fp":{"yes":[[0.60,2.0]],"no":[[0.30,6.0]]}}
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
	hub.RequestSnapshots([]string{"KXT-1", "KXT-2"}) // mark dirty/stale so the fallback would fire

	if err := fallback.FetchAndInject(context.Background(), []string{"KXT-1", "KXT-2"}); err != nil {
		t.Fatal(err)
	}
	if !explodeOK.get() {
		t.Fatal("orderbooks fallback must use explode:true (?tickers=A&tickers=B), never CSV")
	}
	b1, ok := hub.Latest("KXT-1")
	if !ok || b1.YesBid == nil || math.Abs(*b1.YesBid-0.50) > 1e-6 {
		t.Fatalf("fallback KXT-1 bid = %v ok=%v", pb(b1.YesBid), ok)
	}
	if math.Abs(b1.YesAsk-0.60) > 1e-6 { // no 0.40 -> yes-ask 1-0.40 = 0.60
		t.Fatalf("fallback KXT-1 ask = %v, want 0.60", b1.YesAsk)
	}
	if b1.At.IsZero() {
		t.Fatalf("fallback book must carry a valid At, got zero")
	}

	// Reconnect + resnapshot from the same REST truth must reproduce it exactly.
	snap := `{"type":"orderbook_snapshot","sid":9,"seq":200,"msg":{"market_ticker":"KXT-1","clock":` +
		fmt.Sprintf("%d", time.Now().UnixMilli()) +
		`,"yes_dollars_fp":[[0.50,5.0],[0.49,3.0]],"no_dollars_fp":[[0.40,4.0]]}}`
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

func pb(p *float64) float64 {
	if p == nil {
		return 0
	}
	return *p
}

// atomicBool is a tiny test helper (avoids importing sync/atomic twice).
type atomicBool struct{ v int32 }

func (a *atomicBool) set(b bool) {
	if b {
		atomic.StoreInt32(&a.v, 1)
	} else {
		atomic.StoreInt32(&a.v, 0)
	}
}
func (a *atomicBool) get() bool { return atomic.LoadInt32(&a.v) == 1 }
