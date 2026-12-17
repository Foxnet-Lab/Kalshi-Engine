package write

// §2: the ExecutionGateway is the SINGLE write boundary — §18.5.1 three-key
// arming (paper interception when not armed), KILL_SWITCH before every
// dispatch (entries halt, exits pass), hourly-budget metering, real dispatch
// with exchange_index echo, §12.5 outcome-unknown reconcile (never blind
// retry), and lifecycle exits driven exclusively through pipeline.DecideExit.

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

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

func newGateway(t *testing.T, srv *httptest.Server, armed, simulate bool, opts ...Options) (*Gateway, *risk.Ledger) {
	t.Helper()
	dir := t.TempDir()
	led, err := risk.Open(filepath.Join(dir, "risk.json"), nil, risk.Options{
		MaxDailyExposure: 5, MaxDailyLoss: 3, UWHourlyBudget: 100,
	}, dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { led.Flush() })
	o := pipeline.DefaultOptions()
	if len(opts) > 0 {
		o = opts[0].Pipeline
	}
	var cl *exchange.Client
	if srv != nil {
		cl = keyedClient(t, srv.URL)
	}
	g := NewGateway(Options{
		Ledger: led, Client: cl, Pipeline: o,
		Armed: armed, Simulate: simulate, KillDirs: []string{dir},
		OrderIDPrefix: "wg",
	})
	return g, led
}

func approvedDecision() (domain.Decision, domain.Signal, domain.UnderwritePlan) {
	return domain.Decision{Action: "BUY", Side: "yes", Size: 2, MaxPrice: 0.55, GateFail: 0},
		domain.Signal{Source: "llm", ResearchPassID: "p-1", ContextFingerprint: "fp-1",
			ExpiresAt: time.Now().Add(time.Hour), PYesCal: 0.7},
		domain.UnderwritePlan{Approved: true}
}

func bookAt() (domain.Market, domain.Book) {
	m := domain.Market{Ticker: "KXA", Series: "KXS", Category: "Sports-NFL",
		Status: "active", Verified: true, CloseAt: time.Now().Add(3 * time.Hour)}
	bid := 0.52
	return m, domain.Book{YesBid: &bid, YesAsk: 0.55, At: time.Now()}
}

func TestGatewayPaperInterception(t *testing.T) {
	g, led := newGateway(t, nil, false /* not armed */, true /* simulate */)
	m, b := bookAt()
	d, sig, plan := approvedDecision()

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
	// No exchange client: any live dispatch here would be a bug.
	g := NewGateway(Options{Ledger: led, Pipeline: pipeline.DefaultOptions(),
		Armed: true, Simulate: false, KillDirs: []string{dir}, OrderIDPrefix: "wg"})
	m, b := bookAt()
	d, sig, plan := approvedDecision()

	// Open kill switch AFTER the gateway was built: entries halt immediately.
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
	pos := domain.Position{Ticker: "KXA", Side: "yes", Count: 5, EntryAvg: 0.5}
	// Persist the held position so E1 passes.
	led.RecordFill(m, 0.5, 5, "c", "fp", time.Now(), true)
	res, err := g.DispatchExit(context.Background(), m, pos, b,
		domain.ExitRequest{Reason: "dead_money", ReferencePrice: 0.53}, "c-2")
	if err != nil {
		t.Fatal(err)
	}
	if !res.Simulated {
		t.Fatalf("kill-switch exit should be simulated: %+v", res)
	}
}

func TestGatewayHourlyBudget(t *testing.T) {
	dir := t.TempDir()
	led, err := risk.Open(filepath.Join(dir, "risk.json"), nil, risk.Options{UWHourlyBudget: 1}, dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { led.Flush() })
	g := NewGateway(Options{Ledger: led, Pipeline: pipeline.DefaultOptions(),
		Armed: false, Simulate: true, KillDirs: []string{dir}, OrderIDPrefix: "wg"})
	m, b := bookAt()
	d, sig, plan := approvedDecision()

	if _, err := g.DispatchEntry(context.Background(), m, b, d, sig, plan, "c-1"); err != nil {
		t.Fatal(err)
	}
	if _, err := g.DispatchEntry(context.Background(), m, b, d, sig, plan, "c-2"); err != ErrBudget {
		t.Fatalf("second placement err = %v, want ErrBudget", err)
	}
}

func TestGatewayArmedDispatch(t *testing.T) {
	var posts, gets int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/trade-api/v2/portfolio/orders":
			posts++
			_, _ = w.Write(readFixture(t, "order_create.json"))
		case r.Method == http.MethodGet:
			gets++
			_, _ = w.Write(readFixture(t, "order_reconcile.json"))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	g, led := newGateway(t, srv, true /* armed */, false)
	m, b := bookAt()
	d, sig, plan := approvedDecision()

	res, err := g.DispatchEntry(context.Background(), m, b, d, sig, plan, "c-1")
	if err != nil {
		t.Fatal(err)
	}
	if posts != 1 {
		t.Fatalf("POSTs = %d, want 1", posts)
	}
	if res.Simulated || res.OrderID == "" {
		t.Fatalf("live dispatch = %+v", res)
	}
	if res.ExchangeIndex != 2 {
		t.Fatalf("exchange_index echo = %d, want 2", res.ExchangeIndex)
	}
	// Resting order: NO fill in the ledger until a fill event arrives.
	if tr := led.Snapshot().PerTicker["KXA"]; tr.Held != 0 {
		t.Fatalf("resting order must not fill the ledger: %+v", tr)
	}
}

func TestGatewayAmbiguityReconciles(t *testing.T) {
	var posts, gets int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost:
			posts++
			http.Error(w, "connection reset", 502)
		case r.Method == http.MethodGet:
			gets++
			_, _ = w.Write(readFixture(t, "order_reconcile.json"))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	g, _ := newGateway(t, srv, true, false)
	m, b := bookAt()
	d, sig, plan := approvedDecision()

	res, err := g.DispatchEntry(context.Background(), m, b, d, sig, plan, "c-1")
	if err == nil {
		t.Fatal("ambiguous dispatch must surface the exchange error")
	}
	if posts != 1 {
		t.Fatalf("POSTs = %d, want exactly 1 (never blind retry)", posts)
	}
	if gets != 1 {
		t.Fatalf("reconcile GETs = %d, want 1 (§12.5)", gets)
	}
	if res.Status != "resting" || res.OrderID == "" {
		t.Fatalf("reconciled = %+v", res)
	}
}

func TestGatewayExitGateBlocks(t *testing.T) {
	g, led := newGateway(t, nil, false, true)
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
