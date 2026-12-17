package exchange

// §1 M4 write plane: V2 order endpoints with verbatim demo/openapi-shaped
// fixtures — signed POST/PUT/DELETE, exchange_index echo (§12.1/API-OPP #6),
// order groups (cancel_order_on_pause), native exit triggers (API-OPP #1),
// and the §12.5 outcome-unknown reconcile protocol (GET, never blind retry).

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func orderClient(t *testing.T, srv *httptest.Server) *Client {
	t.Helper()
	_, priv, _ := ed25519.GenerateKey(rand.Reader)
	return &Client{
		cfg:         Config{BaseURL: srv.URL},
		priv:        priv,
		hc:          srv.Client(),
		costs:       map[string]int{},
		defaultCost: 10,
	}
}

func fixtureBody(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestPlaceOrder(t *testing.T) {
	var gotMethod, gotPath, gotBody, gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod, gotPath = r.Method, r.URL.Path
		gotAuth = r.Header.Get("KALSHI-ACCESS-SIGNATURE")
		b, _ := io.ReadAll(r.Body)
		gotBody = string(b)
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/trade-api/v2/portfolio/orders" && r.Method == http.MethodPost {
			_, _ = w.Write(fixtureBody(t, "order_create.json"))
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(srv.Close)
	cl := orderClient(t, srv)

	res, err := cl.PlaceOrder(context.Background(), PlaceOrderRequest{
		Ticker: "KXNFLSPREAD-26DEC16NOCAR-CAR6", ClientOrderID: "hh_782341",
		Side: "yes", Action: "buy", CountFP: "3.00", Type: "limit",
		NoPriceDollars: "0.4500", CancelOrderOnPause: true, ExchangeIndex: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	if gotMethod != "POST" || gotPath != "/trade-api/v2/portfolio/orders" {
		t.Fatalf("method/path = %s %s", gotMethod, gotPath)
	}
	if gotAuth == "" {
		t.Fatal("missing signed signature header")
	}
	var req map[string]any
	_ = json.Unmarshal([]byte(gotBody), &req)
	if req["client_order_id"] != "hh_782341" || req["count_fp"] != "3.00" {
		t.Fatalf("body = %v", req)
	}
	if req["cancel_order_on_pause"] != true {
		t.Fatalf("cancel_order_on_pause not sent: %v", req["cancel_order_on_pause"])
	}
	if req["exchange_index"] != float64(2) {
		t.Fatalf("exchange_index not sent: %v", req["exchange_index"])
	}
	// exchange_index ECHOED on the response (§12.1/API-OPP #6).
	if res.ExchangeIndex != 2 {
		t.Fatalf("exchange_index echo = %d, want 2", res.ExchangeIndex)
	}
	if res.OrderID == "" || res.Status != OrderStatusResting || res.CountFP != "3.00" {
		t.Fatalf("order = %+v", res)
	}
	if res.NoPrice != 0.45 { // raw no_price_dollars echoed verbatim
		t.Fatalf("no price = %v, want 0.45", res.NoPrice)
	}
	if len(res.Raw) == 0 {
		t.Fatal("raw wire body not retained")
	}
}

func TestCancelAndAmend(t *testing.T) {
	var gotDelPath, gotPutPath, gotQuery string
	var putBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodDelete && r.URL.Path == "/trade-api/v2/portfolio/orders/01a270af-ef60-7ba0-8e3d-79ac47f3f9b1":
			gotDelPath, gotQuery = r.URL.Path, r.URL.RawQuery
			_, _ = w.Write(fixtureBody(t, "order_cancel.json"))
		case r.Method == http.MethodPut && r.URL.Path == "/trade-api/v2/portfolio/orders/01a270af-ef60-7ba0-8e3d-79ac47f3f9b1":
			gotPutPath = r.URL.Path
			b, _ := io.ReadAll(r.Body)
			putBody = string(b)
			_, _ = w.Write(fixtureBody(t, "order_amend.json"))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	cl := orderClient(t, srv)
	oid := "01a270af-ef60-7ba0-8e3d-79ac47f3f9b1"

	del, err := cl.CancelOrder(context.Background(), oid, 2)
	if err != nil {
		t.Fatal(err)
	}
	if gotDelPath == "" || !strings.Contains(gotQuery, "exchange_index=2") {
		t.Fatalf("cancel path/query = %s %s", gotDelPath, gotQuery)
	}
	if del.Status != OrderStatusCanceled || del.ExchangeIndex != 2 {
		t.Fatalf("cancel = %+v", del)
	}

	am, err := cl.AmendOrder(context.Background(), oid, "decrease", "2.00", 2)
	if err != nil {
		t.Fatal(err)
	}
	if gotPutPath == "" {
		t.Fatal("amend PUT not issued")
	}
	var pb map[string]any
	_ = json.Unmarshal([]byte(putBody), &pb)
	if pb["action"] != "decrease" || pb["count_fp"] != "2.00" {
		t.Fatalf("amend body = %v", pb)
	}
	if am.Status != OrderStatusResting || am.CountFP != "1.00" {
		t.Fatalf("amended order = %+v", am)
	}
}

func TestOrderGroupAndExitTrigger(t *testing.T) {
	var groupPath, exitPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/trade-api/v2/portfolio/order_groups/create":
			groupPath = r.URL.Path
			_, _ = w.Write(fixtureBody(t, "order_group.json"))
		case "/trade-api/v2/portfolio/events/orders/with_exit_trigger":
			exitPath = r.URL.Path
			_, _ = w.Write(fixtureBody(t, "exit_trigger.json"))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	cl := orderClient(t, srv)

	if raw, err := cl.CreateOrderGroup(context.Background(), OrderGroupRequest{
		Name: "kxa-cap-15s", Type: "rolling", MaxContracts: 15, WindowSeconds: 15,
	}); err != nil {
		t.Fatal(err)
	} else if !json.Valid(raw) {
		t.Fatal("order group response invalid")
	}
	if groupPath == "" {
		t.Fatal("order group create not issued")
	}

	tr, err := cl.PlaceWithExitTrigger(context.Background(), ExitTriggerOrder{
		Ticker: "KXA", ClientOrderID: "hh_exit_9921", Side: "yes", Action: "sell",
		CountFP: "2.00", TriggerKind: "take_profit", TriggerYesPrice: "0.8500", ExchangeIndex: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	if exitPath == "" {
		t.Fatal("exit trigger not issued")
	}
	if tr.Status != OrderStatusResting || tr.ExchangeIndex != 2 {
		t.Fatalf("exit trigger = %+v", tr)
	}
}

// TestReconcileOrder§125: an ambiguous dispatch (POST timed out) must be
// resolved by GET /portfolio/orders/{id} — the WRITE is NEVER blind-retried,
// so a retry can never double-fill (no second POST hits the server).
func TestReconcileOrder(t *testing.T) {
	var posts, gets int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPost {
			posts++
			// Simulate the ambiguous dispatch: connection dropped, no body.
			http.Error(w, "connection reset", 502)
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == "/trade-api/v2/portfolio/orders/01a270af-ef60-7ba0-8e3d-79ac47f3f9b1" {
			gets++
			_, _ = w.Write(fixtureBody(t, "order_reconcile.json"))
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(srv.Close)
	cl := orderClient(t, srv)
	oid := "01a270af-ef60-7ba0-8e3d-79ac47f3f9b1"

	// Dispatch attempt #1: outcome unknown (502 after signing).
	if _, err := cl.PlaceOrder(context.Background(), PlaceOrderRequest{
		Ticker: "KXA", ClientOrderID: "hh_782341", Side: "yes", Action: "buy",
		CountFP: "3.00", Type: "limit", NoPriceDollars: "0.45",
	}); err == nil {
		t.Fatal("ambiguous dispatch must surface an error")
	}
	// §12.5: RECONCILE — never re-POST.
	res, err := cl.ReconcileOrder(context.Background(), oid)
	if err != nil {
		t.Fatal(err)
	}
	if posts != 1 {
		t.Fatalf("POSTs = %d, want 1 (no blind retry)", posts)
	}
	if gets != 1 {
		t.Fatalf("reconcile GETs = %d, want 1", gets)
	}
	if res.OrderID != oid || res.Status != OrderStatusResting {
		t.Fatalf("reconciled = %+v", res)
	}
	if res.ExchangeIndex != 2 {
		t.Fatalf("reconcile exchange_index = %d, want 2", res.ExchangeIndex)
	}
	_ = fmt.Sprint // keep fmt imported for the fixture helpers below
}
