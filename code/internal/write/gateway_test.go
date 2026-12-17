package write

// §2-§4: the ExecutionGateway is the SINGLE write boundary — §18.5.1 arming
// (paper interception when not armed), KILL_SWITCH before every dispatch,
// I4 budget metered by CommitPlacement only (5 placements under
// --uw-hourly-budget 5), V2 writes with signed-size fills (Size=3 -> Held==3,
// never size^2), §12.5 outcome-unknown reconcile by client_order_id with
// ledger convergence (Held==2, events once), and exits via DecideExit.

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/domain"
	"kalshi-v2/internal/exchange"
	"kalshi-v2/internal/pipeline"
	"kalshi-v2/internal/risk"
)

func readFixture(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "exchange", "testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func keyedClient(t *testing.T, baseURL string) *exchange.Client {
	t.Helper()
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	keyPath := filepath.Join(t.TempDir(), "k.pem")
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	cl, err := exchange.New(exchange.Config{BaseURL: baseURL, KeyFile: keyPath})
	if err != nil {
		t.Fatal(err)
	}
	return cl
}

func newGateway(t *testing.T, srv *httptest.Server, armed, simulate bool, budget int, opts ...Options) (*Gateway, *risk.Ledger) {
	t.Helper()
	dir := t.TempDir()
	o := risk.Options{MaxDailyExposure: 50, MaxDailyLoss: 30, UWHourlyBudget: budget}
	led, err := risk.Open(filepath.Join(dir, "risk.json"), nil, o, dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { led.Flush() })
	led.SetEquity(100)
	po := pipeline.DefaultOptions()
	if len(opts) > 0 {
		po = opts[0].Pipeline
	}
	var cl *exchange.Client
	if srv != nil {
		cl = keyedClient(t, srv.URL)
	}
	g := NewGateway(Options{
		Ledger: led, Client: cl, Pipeline: po,
		Armed: armed, Simulate: simulate, KillDirs: []string{dir},
		OrderIDPrefix: "wg",
	})
	return g, led
}

func approvedDecision(size float64) (domain.Decision, domain.Signal, domain.UnderwritePlan) {
	return domain.Decision{Action: "BUY", Side: "yes", Size: size, MaxPrice: 0.55, GateFail: 0},
		domain.Signal{Source: "llm", ResearchPassID: "p-1", ContextFingerprint: "fp-1",
			ExpiresAt: time.Now().Add(time.Hour), PYesCal: 0.7},
		domain.UnderwritePlan{Approved: true}
}

func bookAt() (domain.Market, domain.Book) {
	m := domain.Market{Ticker: "KXA", Series: "KXS", Category: "Sports-NFL",
		Status: "active", Verified: true, CloseAt: time.Now().Add(3 * time.Hour)}
	bid, nobid := 0.52, 0.44
	return m, domain.Book{YesBid: &bid, NoBid: &nobid, YesAsk: 0.55, YesSize: 100, NoSize: 100, At: time.Now(), Seq: 7}
}

func seedCalibration(t *testing.T, led *risk.Ledger) {
	t.Helper()
	led.SetLaneCalibration(map[string]int{"sports.nfl": 20}, map[string]domain.EdgeSlicePolicy{})
}

func TestGatewayPaperInterception(t *testing.T) {
	g, led := newGateway(t, nil, false, true, 100)
	seedCalibration(t, led)
	m, b := bookAt()
	d, sig, plan := approvedDecision(2)

	res, err := g.DispatchEntry(context.Background(), m, b, d, sig, plan, "c-1")
	if err != nil {
		t.Fatal(err)
	}
	if !res.Simulated {
		t.Fatalf("non-armed dispatch must be simulated: %+v", res)
	}
	if tr := led.Snapshot().PerTicker["KXA"]; tr.Held != 2 || tr.EntryAvg != 0.55 {
		t.Fatalf("paper fill not in ledger: %+v", tr)
	}
}

func TestGatewayKillSwitchHaltsEntries(t *testing.T) {
	dir := t.TempDir()
	led, err := risk.Open(filepath.Join(dir, "risk.json"), nil, risk.Options{UWHourlyBudget: 100}, dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { led.Flush() })
	seedCalibration(t, led)
	g := NewGateway(Options{Ledger: led, Pipeline: pipeline.DefaultOptions(),
		Armed: true, Simulate: false, KillDirs: []string{dir}, OrderIDPrefix: "wg"})
	m, b := bookAt()
	d, sig, plan := approvedDecision(2)

	if err := os.WriteFile(filepath.Join(dir, "KILL_SWITCH"), []byte("stop"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := g.DispatchEntry(context.Background(), m, b, d, sig, plan, "c-1"); err != ErrKillSwitch {
		t.Fatalf("entry under kill switch err = %v, want ErrKillSwitch", err)
	}
	if st := led.Snapshot(); !st.KillSwitchActive {
		t.Fatal("kill switch not surfaced on the ledger")
	}
	// Risk-reducing EXIT passes the sentinel (paper): Held shrinks, no block.
	led.RecordFill(m, 0.5, 5, "c", "fp", time.Now(), false)
	pos := domain.Position{Ticker: "KXA", Side: "yes", Count: 5, EntryAvg: 0.5}
	res, err := g.DispatchExit(context.Background(), m, pos, b,
		domain.ExitRequest{Reason: "dead_money", ReferencePrice: 0.53}, "c-2")
	if err != nil {
		t.Fatal(err)
	}
	if !res.Simulated {
		t.Fatalf("kill-switch exit should be simulated: %+v", res)
	}
}

func TestGatewayBudgetFivePlacements(t *testing.T) {
	dir := t.TempDir()
	led, err := risk.Open(filepath.Join(dir, "risk.json"), nil, risk.Options{UWHourlyBudget: 5}, dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { led.Flush() })
	seedCalibration(t, led)
	g := NewGateway(Options{Ledger: led, Pipeline: pipeline.DefaultOptions(),
		Armed: false, Simulate: true, KillDirs: []string{dir}, OrderIDPrefix: "wg"})
	m, b := bookAt()
	d, sig, plan := approvedDecision(1)

	// 5 placements allowed under --uw-hourly-budget 5 (I4 metered ONLY by
	// CommitPlacement — M4-AUD-03); the 6th is refused.
	for i := 0; i < 5; i++ {
		if _, err := g.DispatchEntry(context.Background(), m, b, d, sig, plan, "c"); err != nil {
			t.Fatalf("placement %d: %v", i+1, err)
		}
	}
	if _, err := g.DispatchEntry(context.Background(), m, b, d, sig, plan, "c"); err != ErrBudget {
		t.Fatalf("6th placement err = %v, want ErrBudget", err)
	}
	if st := led.Snapshot(); st.HourlyOrdersUsed != 5 {
		t.Fatalf("hourly used = %d, want 5", st.HourlyOrdersUsed)
	}
}

// V2 create response server: resting OR filled, with optional ambiguous
// fail-after-fill behavior that remembers the POSTed client_order_id so the
// §12.5 reconcile list can answer it.
func v2OrderServer(t *testing.T, mode string) (*httptest.Server, *atomic.Int64) {
	var posts atomic.Int64
	var lastClientOrderID string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch mode {
		case "resting":
			_, _ = w.Write(readFixture(t, "order_resting.json"))
		case "filled":
			_, _ = w.Write(readFixture(t, "order_filled.json"))
		case "ambiguous":
			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/trade-api/v2/portfolio/events/orders":
				posts.Add(1)
				var req exchange.CreateOrderV2Request
				_ = json.NewDecoder(r.Body).Decode(&req)
				lastClientOrderID = req.ClientOrderID
				// Accepted + filled 2, then the connection drops (no 201 body).
				http.Error(w, "connection reset", 502)
			case r.Method == http.MethodGet && r.URL.Path == "/trade-api/v2/portfolio/orders":
				// §12.5 reconcile by client_order_id on the LIST endpoint.
				_, _ = w.Write([]byte(`{"cursor":"","orders":[` +
					`{"order_id":"01c481cf-cc71-adc0-bf5e-a2ce69f6c4d4","client_order_id":"` +
					lastClientOrderID + `","ticker":"KXA","side":"yes","status":"executed","book_side":"bid","outcome_side":"yes",` +
					`"initial_count_fp":"2.00","fill_count_fp":"2.00","remaining_count_fp":"0.00","yes_price_dollars":"0.5500"}` +
					`]}`))
			default:
				http.NotFound(w, r)
			}
		}
	}))
	t.Cleanup(srv.Close)
	return srv, &posts
}

func TestGatewayArmedRestingDispatch(t *testing.T) {
	srv, _ := v2OrderServer(t, "resting")
	g, led := newGateway(t, srv, true, false, 100)
	seedCalibration(t, led)
	m, b := bookAt()
	d, sig, plan := approvedDecision(2)
	res, err := g.DispatchEntry(context.Background(), m, b, d, sig, plan, "c-1")
	if err != nil {
		t.Fatal(err)
	}
	if res.Simulated || res.OrderID == "" || res.Status != "resting" {
		t.Fatalf("resting dispatch = %+v", res)
	}
	// Resting order: NO fill in the ledger until a fill event arrives.
	if tr := led.Snapshot().PerTicker["KXA"]; tr.Held != 0 {
		t.Fatalf("resting order must not fill the ledger: %+v", tr)
	}
}

// TestGatewayFilledSize3: the fill size is the SIGN (+1) of the intent — with
// decision Size=3 and a 3-contract fill, Held becomes exactly 3 (never 9 —
// M4-AUD-03 size^2 fix).
func TestGatewayFilledSize3(t *testing.T) {
	srv, _ := v2OrderServer(t, "filled")
	g, led := newGateway(t, srv, true, false, 100)
	seedCalibration(t, led)
	m, b := bookAt()
	d, sig, plan := approvedDecision(3)
	res, err := g.DispatchEntry(context.Background(), m, b, d, sig, plan, "c-1")
	if err != nil {
		t.Fatal(err)
	}
	if res.FillCount <= 0 {
		t.Fatalf("expected a fill: %+v", res)
	}
	if tr := led.Snapshot().PerTicker["KXA"]; tr.Held != 3 {
		t.Fatalf("Held = %v, want exactly 3 (sign*fillCount, no size^2)", tr.Held)
	}
}

// TestGatewayAmbiguityConverges (§12.5, M4-AUD-02): POST accepts + fills 2
// then drops; the gateway reconciles by client_order_id via the LIST endpoint
// and CONVERGES the ledger (Held==2) + emits events EXACTLY ONCE.
func TestGatewayAmbiguityConverges(t *testing.T) {
	srv, posts := v2OrderServer(t, "ambiguous")
	bus, _ := audit.NewBus(t.TempDir(), "t")
	defer func() { _ = bus.Close() }()
	dir := t.TempDir()
	led, err := risk.Open(filepath.Join(dir, "risk.json"), bus, risk.Options{UWHourlyBudget: 100}, dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { led.Flush() })
	seedCalibration(t, led)
	cl := keyedClient(t, srv.URL)
	g := NewGateway(Options{Bus: bus, Ledger: led, Client: cl,
		Pipeline: pipeline.DefaultOptions(), Armed: true, Simulate: false,
		KillDirs: []string{dir}, OrderIDPrefix: "wg"})
	sub := bus.Subscribe(audit.Lossy, 256)

	m, b := bookAt()
	d, sig, plan := approvedDecision(2)
	res, err := g.DispatchEntry(context.Background(), m, b, d, sig, plan, "c-1")
	if err != nil {
		t.Fatal(err) // converged, not a raw dispatch error
	}
	if res.Blocked {
		t.Fatalf("ambiguous but landed order must converge, not block: %+v", res)
	}
	if tr := led.Snapshot().PerTicker["KXA"]; tr.Held != 2 {
		t.Fatalf("converged Held = %v, want 2", tr.Held)
	}
	// Events emitted ONCE: one order.placed + one fill.
	fills, placed := 0, 0
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		select {
		case ev := <-sub:
			switch ev.Type {
			case domain.EvFill:
				fills++
			case domain.EvOrderPlaced:
				placed++
			}
		default:
			time.Sleep(5 * time.Millisecond)
		}
	}
	if posts.Load() != 1 {
		t.Fatalf("POSTs = %d, want 1 (no blind retry)", posts.Load())
	}
	if fills != 1 || placed != 1 {
		t.Fatalf("events emits = fills %d placed %d, want 1/1", fills, placed)
	}
}

func TestGatewayExitGateBlocks(t *testing.T) {
	g, led := newGateway(t, nil, false, true, 100)
	m, b := bookAt()
	pos := domain.Position{Ticker: "KXA", Side: "yes", Count: 99, EntryAvg: 0.5} // E1 phantom
	res, err := g.DispatchExit(context.Background(), m, pos, b,
		domain.ExitRequest{Reason: "take_profit", ReferencePrice: 0.54}, "c-1")
	if err != nil {
		t.Fatal(err)
	}
	if !res.Blocked || res.BlockReason != "exit_gate_1" {
		t.Fatalf("phantom exit must block at E1: %+v", res)
	}
	if tr := led.Snapshot().PerTicker["KXA"]; tr.Held != 0 {
		t.Fatal("blocked exit must not touch the ledger")
	}
}

// TestGatewayV2RequestShape proves entries hit the V2 events/orders family
// with side "bid", count, YES price, TIF and STP — never legacy fields.
func TestGatewayV2RequestShape(t *testing.T) {
	var gotPath string
	var got map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		_ = json.NewDecoder(r.Body).Decode(&got)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(readFixture(t, "order_resting.json"))
	}))
	t.Cleanup(srv.Close)
	g, led := newGateway(t, srv, true, false, 100)
	seedCalibration(t, led)
	m, b := bookAt()
	d, sig, plan := approvedDecision(2)
	if _, err := g.DispatchEntry(context.Background(), m, b, d, sig, plan, "c-1"); err != nil {
		t.Fatal(err)
	}
	if gotPath != "/trade-api/v2/portfolio/events/orders" {
		t.Fatalf("path = %s, want the V2 events/orders family", gotPath)
	}
	if got["side"] != "bid" || got["count"] != "2.00" || got["price"] != "0.5500" {
		t.Fatalf("order = %v", got)
	}
	if got["time_in_force"] != "good_till_canceled" || got["self_trade_prevention_type"] != "taker_at_cross" {
		t.Fatalf("tif/stp = %v/%v", got["time_in_force"], got["self_trade_prevention_type"])
	}
	if _, ok := got["count_fp"]; ok {
		t.Fatal("legacy count_fp leaked")
	}
	if gotPath == "/trade-api/v2/portfolio/orders" {
		t.Fatal("legacy path used")
	}
}

// M4H1-AUD-02 partial-fill WS dedup: a 3-contract order fills 1 immediately
// (Held 1) -> WS replays fill #1 (Held 1) -> rest fills #2/#3 (Held 2, 3) ->
// any extra replay stays Held 3.
func TestGatewayPartialFillWSDedup(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(readFixture(t, "order_partial.json"))
	}))
	t.Cleanup(srv.Close)
	g, led := newGateway(t, srv, true, false, 100)
	seedCalibration(t, led)
	m, b := bookAt()
	d, sig, plan := approvedDecision(3)
	oid := "01a270af-ef60-7ba0-8e3d-79ac47f3f9b1"

	res, err := g.DispatchEntry(context.Background(), m, b, d, sig, plan, "c-1")
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != "partial" || led.Snapshot().PerTicker["KXA"].Held != 1 {
		t.Fatalf("immediate partial: res=%+v held=%v", res, led.Snapshot().PerTicker["KXA"].Held)
	}
	fill := func(tradeID string, size float64) {
		g.OnFill(m, 0.55, size, "c", "", tradeID, oid)
	}
	fill("t1", 1) // WS replay of the immediate fill -> no change
	if h := led.Snapshot().PerTicker["KXA"].Held; h != 1 {
		t.Fatalf("after t1 replay held=%v, want 1", h)
	}
	fill("t2", 1) // rest fill #2
	if h := led.Snapshot().PerTicker["KXA"].Held; h != 2 {
		t.Fatalf("after t2 held=%v, want 2", h)
	}
	fill("t3", 1) // rest fill #3
	if h := led.Snapshot().PerTicker["KXA"].Held; h != 3 {
		t.Fatalf("after t3 held=%v, want 3", h)
	}
	fill("t4", 1) // replay of #2 with a new trade id -> covered clamp keeps 3
	if h := led.Snapshot().PerTicker["KXA"].Held; h != 3 {
		t.Fatalf("after replay held=%v, want 3 (covered clamp)", h)
	}
}

// M4H1-AUD-02: E2/E3 protective LIMIT exits PLACE (only HOLD/size<=0 block),
// with TIF good_till_canceled and NO reduce_only.
func TestGatewayExitLIMITPlaces(t *testing.T) {
	var req map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(readFixture(t, "order_resting.json"))
	}))
	t.Cleanup(srv.Close)
	g, led := newGateway(t, srv, true, false, 100)
	seedCalibration(t, led)
	m, _ := bookAt()
	// Loss-floor breach: E3 returns LIMIT @ floor with GateFail 3 — must place.
	big := domain.Position{Ticker: "KXA", Side: "yes", Count: 100, EntryAvg: 0.9}
	// Persist the held position so E1 passes inside DecideExit.
	led.RecordFill(m, 0.9, 100, "c", "fp", time.Now(), false)
	bid, nobid := 0.02, 0.96
	wideBook := domain.Book{YesBid: &bid, NoBid: &nobid, YesAsk: 0.60, YesSize: 100, NoSize: 100, At: time.Now()}

	res, err := g.DispatchExit(context.Background(), m, big, wideBook,
		domain.ExitRequest{Reason: "dead_money", ReferencePrice: 0}, "c-exit")
	if err != nil {
		t.Fatal(err)
	}
	if res.Blocked {
		t.Fatalf("protective LIMIT exit must place: %+v", res)
	}
	if req["time_in_force"] != "good_till_canceled" {
		t.Fatalf("LIMIT exit TIF = %v, want good_till_canceled", req["time_in_force"])
	}
	if v, ok := req["reduce_only"]; ok && v != false {
		t.Fatalf("LIMIT exit must NOT set reduce_only: %v", req)
	}
	if res.OrderID == "" {
		t.Fatal("LIMIT exit did not reach the exchange")
	}
}

// M4H1-AUD-02 §12 F2: entries are YES-leg ONLY — a SELL intent is refused.
func TestGatewayEntryYesLegOnly(t *testing.T) {
	g, led := newGateway(t, nil, true, false, 100)
	seedCalibration(t, led)
	m, b := bookAt()
	d, sig, plan := approvedDecision(1)
	d.Action = "SELL"
	res, err := g.DispatchEntry(context.Background(), m, b, d, sig, plan, "c-sell")
	if err != nil {
		t.Fatal(err)
	}
	if !res.Blocked || res.BlockReason != "not_approved" {
		t.Fatalf("SELL entry must be refused (YES-leg-only): %+v", res)
	}
	if led.Snapshot().PerTicker["KXA"].Held != 0 {
		t.Fatal("refused entry must not touch the ledger")
	}
}

// M4H2-AUD-02: a resting LIMIT EXIT order (size < 0) filled across 2 WS chunks
// must reduce Held exactly (never dropped by the abs()-coverage math).
func TestGatewayRestingLimitExitWSDedup(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(readFixture(t, "order_resting2.json")) // fill 0, remaining 2 (matches exit size)
	}))
	t.Cleanup(srv.Close)
	g, led := newGateway(t, srv, true, false, 100)
	seedCalibration(t, led)
	m, _ := bookAt()
	// Hold 2 before the exit dispatch (side ask, LIMIT at the E3 floor).
	led.RecordFill(m, 0.5, 2, "c", "fp", time.Now(), false)

	pos := domain.Position{Ticker: "KXA", Side: "yes", Count: 2, EntryAvg: 0.5}
	bid, nobid := 0.02, 0.96
	wideBook := domain.Book{YesBid: &bid, NoBid: &nobid, YesAsk: 0.60, YesSize: 100, NoSize: 100, At: time.Now()}
	res, err := g.DispatchExit(context.Background(), m, pos, wideBook,
		domain.ExitRequest{Reason: "dead_money", ReferencePrice: 0}, "c-exit")
	if err != nil {
		t.Fatal(err)
	}
	// The exit order went RESTING (fill_count 0) — the ledger keeps 2 until
	// WS fills arrive for the order.
	if res.Status != "resting" || led.Snapshot().PerTicker["KXA"].Held != 2 {
		t.Fatalf("exit rest: res=%+v held=%v", res, led.Snapshot().PerTicker["KXA"].Held)
	}
	oid := res.OrderID

	// WS chunk 1: -1 contract -> Held 1.
	g.OnFill(m, 0.60, -1, "c", "", "xt1", oid)
	if h := led.Snapshot().PerTicker["KXA"].Held; h != 1 {
		t.Fatalf("exit chunk1 held=%v, want 1", h)
	}
	// WS chunk 2: -1 contract -> Held 0.
	g.OnFill(m, 0.60, -1, "c", "", "xt2", oid)
	if h := led.Snapshot().PerTicker["KXA"].Held; h != 0 {
		t.Fatalf("exit chunk2 held=%v, want 0", h)
	}
	// Replay of chunk 1 (new trade id) stays 0.
	g.OnFill(m, 0.60, -1, "c", "", "xt3", oid)
	if h := led.Snapshot().PerTicker["KXA"].Held; h != 0 {
		t.Fatalf("exit replay held=%v, want 0 (signed dedup)", h)
	}
	if tr := led.Snapshot().PerTicker["KXA"]; tr.EntryAvg != 0 {
		t.Fatalf("exit fully closed should zero EntryAvg: %+v", tr)
	}
}
