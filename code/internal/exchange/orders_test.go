package exchange

// M4-HOTFIX-1 §2 (M4-AUD-01): V2 write family under
// /trade-api/v2/portfolio/events/orders + order_groups/create. Tests assert
// the request JSON keys/enums (reject legacy side "yes"/"no", count_fp,
// yes_price_dollars, missing time_in_force / self_trade_prevention_type) and
// the 201 response shapes (top-level fill_count/remaining_count, NO status).

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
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

func validCreate() CreateOrderV2Request {
	return CreateOrderV2Request{
		Ticker: "KXA", Side: SideBid, Count: "3.00", Price: "0.5500",
		TimeInForce: TIFGoodTillCanceled, SelfTradePreventionType: STPTakerAtCross,
		CancelOrderOnPause: true, ExchangeIndex: 2,
	}
}

func TestCreateOrderV2Wire(t *testing.T) {
	var reqJSON map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/trade-api/v2/portfolio/events/orders" {
			t.Fatalf("method/path = %s %s", r.Method, r.URL.Path)
		}
		b, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(b, &reqJSON)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(fixtureBody(t, "order_resting.json"))
	}))
	t.Cleanup(srv.Close)
	cl := orderClient(t, srv)

	res, err := cl.PlaceOrder(context.Background(), validCreate())
	if err != nil {
		t.Fatal(err)
	}
	// Exact request keys — v2 names only.
	if reqJSON["side"] != "bid" {
		t.Fatalf("side = %v, want bid", reqJSON["side"])
	}
	if reqJSON["count"] != "3.00" || reqJSON["price"] != "0.5500" {
		t.Fatalf("count/price = %v/%v", reqJSON["count"], reqJSON["price"])
	}
	if _, ok := reqJSON["count_fp"]; ok {
		t.Fatal("legacy count_fp leaked into the request")
	}
	if _, ok := reqJSON["yes_price_dollars"]; ok {
		t.Fatal("legacy yes_price_dollars leaked into the request")
	}
	if _, ok := reqJSON["action"]; ok || reqJSON["type"] != nil {
		t.Fatal("legacy action/type leaked into the request")
	}
	if reqJSON["time_in_force"] != "good_till_canceled" || reqJSON["self_trade_prevention_type"] != "taker_at_cross" {
		t.Fatalf("tif/stp = %v/%v", reqJSON["time_in_force"], reqJSON["self_trade_prevention_type"])
	}
	if reqJSON["cancel_order_on_pause"] != true || reqJSON["exchange_index"] != float64(2) {
		t.Fatalf("pause/index = %v/%v", reqJSON["cancel_order_on_pause"], reqJSON["exchange_index"])
	}
	if res.OrderID == "" || res.Filled() || !res.Resting() {
		t.Fatalf("resting result = %+v", res)
	}
	if res.RemainingCount != 3 {
		t.Fatalf("remaining = %v, want 3", res.RemainingCount)
	}
	if len(res.Raw) == 0 {
		t.Fatal("raw wire body not retained")
	}
}

func TestCreateOrderV2Validation(t *testing.T) {
	cl := orderClient(t, httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Fatal("validation failure must not reach the wire")
	})))
	bad := []CreateOrderV2Request{
		func() CreateOrderV2Request { r := validCreate(); r.Side = "yes"; return r }(),
		func() CreateOrderV2Request { r := validCreate(); r.TimeInForce = "good_until_cancelled"; return r }(),
		func() CreateOrderV2Request { r := validCreate(); r.SelfTradePreventionType = ""; return r }(),
		func() CreateOrderV2Request { r := validCreate(); r.Count = ""; return r }(),
		func() CreateOrderV2Request {
			r := validCreate()
			r.ReduceOnly = true
			r.TimeInForce = TIFGoodTillCanceled
			return r
		}(),
	}
	for i, r := range bad {
		if _, err := cl.PlaceOrder(context.Background(), r); err == nil {
			t.Fatalf("invalid request %d passed: %+v", i, r)
		}
	}
}

func TestCreateOrderV2FilledAndExitTrigger(t *testing.T) {
	var exitBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/trade-api/v2/portfolio/events/orders":
			_, _ = w.Write(fixtureBody(t, "order_filled.json"))
		case "/trade-api/v2/portfolio/events/orders/with_exit_trigger":
			b, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(b, &exitBody)
			_, _ = w.Write(fixtureBody(t, "exit_trigger.json"))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	cl := orderClient(t, srv)

	res, err := cl.PlaceOrder(context.Background(), validCreate())
	if err != nil {
		t.Fatal(err)
	}
	if !res.Filled() || !res.Executed() || res.FillCount != 3 {
		t.Fatalf("filled result = %+v", res)
	}
	if res.AverageFillPrice != 0.55 {
		t.Fatalf("avg fill price = %v, want 0.55", res.AverageFillPrice)
	}

	// Exit trigger embeds the order request + nested exit_trigger.
	tr, err := cl.PlaceWithExitTrigger(context.Background(), validCreate(),
		ExitTriggerV2{TakeProfitPrice: "0.8500"})
	if err != nil {
		t.Fatal(err)
	}
	if exitBody["side"] != "bid" || exitBody["count"] != "3.00" {
		t.Fatalf("exit-trigger order = %v", exitBody)
	}
	et, ok := exitBody["exit_trigger"].(map[string]any)
	if !ok || et["take_profit_price"] != "0.8500" {
		t.Fatalf("exit_trigger = %v", exitBody["exit_trigger"])
	}
	if tr.OrderID == "" || tr.FillCount != 2 {
		t.Fatalf("exit-trigger result = %+v", tr)
	}
}

func TestCancelAmendDecreaseV2(t *testing.T) {
	var delPath, amendPath, decreasePath, delQuery string
	var amendBody, decreaseBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		b, _ := io.ReadAll(r.Body)
		switch {
		case r.Method == http.MethodDelete && r.URL.Path == "/trade-api/v2/portfolio/events/orders/01a270af-ef60-7ba0-8e3d-79ac47f3f9b1":
			delPath, delQuery = r.URL.Path, r.URL.RawQuery
			_, _ = w.Write(fixtureBody(t, "order_canceled.json"))
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/amend"):
			amendPath = r.URL.Path
			_ = json.Unmarshal(b, &amendBody)
			_, _ = w.Write(fixtureBody(t, "order_amended.json"))
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/decrease"):
			decreasePath = r.URL.Path
			_ = json.Unmarshal(b, &decreaseBody)
			_, _ = w.Write(fixtureBody(t, "order_decreased.json"))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	cl := orderClient(t, srv)
	oid := "01a270af-ef60-7ba0-8e3d-79ac47f3f9b1"

	cc, err := cl.CancelOrder(context.Background(), oid, CancelOrderV2Params{ExchangeIndex: 2, MarketTicker: "KXA"})
	if err != nil {
		t.Fatal(err)
	}
	if delPath == "" || !strings.Contains(delQuery, "exchange_index=2") || !strings.Contains(delQuery, "market_ticker=KXA") {
		t.Fatalf("cancel path/query = %s %s", delPath, delQuery)
	}
	if cc.ReducedBy != "3.00" {
		t.Fatalf("cancel reduced_by = %v", cc.ReducedBy)
	}

	am, err := cl.AmendOrder(context.Background(), oid, AmendOrderV2Request{
		Ticker: "KXA", Side: SideBid, Count: "2.00",
	})
	if err != nil {
		t.Fatal(err)
	}
	if amendPath == "" || amendBody["side"] != "bid" || amendBody["count"] != "2.00" {
		t.Fatalf("amend = %s %v", amendPath, amendBody)
	}
	// M4H1-AUD-01: the amend reply carries remaining/fill counts, NEVER
	// reduced_by.
	if am.RemainingCount != "2.00" || am.FillCount != "1.00" {
		t.Fatalf("amend remaining/fill = %v/%v", am.RemainingCount, am.FillCount)
	}
	if _, ok := amendBody["reduced_by"]; ok {
		t.Fatal("reduced_by leaked into the amend request")
	}

	dec, err := cl.DecreaseOrder(context.Background(), oid, DecreaseOrderV2Request{ReduceBy: "2.00", ExchangeIndex: 2})
	if err != nil {
		t.Fatal(err)
	}
	if decreasePath == "" || decreaseBody["reduce_by"] != "2.00" {
		t.Fatalf("decrease = %s %v", decreasePath, decreaseBody)
	}
	if dec.RemainingCount != "1.00" {
		t.Fatalf("decrease remaining = %v", dec.RemainingCount)
	}
}

func TestAmendExpirationTimeEncoding(t *testing.T) {
	var says0, saysNil *int64
	var bodies []map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		b, _ := io.ReadAll(r.Body)
		var m map[string]any
		_ = json.Unmarshal(b, &m)
		bodies = append(bodies, m)
		_, _ = w.Write(fixtureBody(t, "order_amended.json"))
	}))
	t.Cleanup(srv.Close)
	cl := orderClient(t, srv)
	oid := "01a270af-ef60-7ba0-8e3d-79ac47f3f9b1"

	zero := int64(0)
	future := int64(1766000000)
	says0, saysNil = &zero, nil
	_, _ = cl.AmendOrder(context.Background(), oid, AmendOrderV2Request{Ticker: "KXA", Side: SideBid, Count: "1.00", ExpirationTime: says0})
	_, _ = cl.AmendOrder(context.Background(), oid, AmendOrderV2Request{Ticker: "KXA", Side: SideBid, Count: "1.00", ExpirationTime: saysNil})
	_, _ = cl.AmendOrder(context.Background(), oid, AmendOrderV2Request{Ticker: "KXA", Side: SideBid, Count: "1.00", ExpirationTime: &future})

	if _, ok := bodies[0]["expiration_time"]; !ok || bodies[0]["expiration_time"] != float64(0) {
		t.Fatalf("explicit 0 must be SENT (removes expiry): %v", bodies[0])
	}
	if _, ok := bodies[1]["expiration_time"]; ok {
		t.Fatalf("nil must OMIT the field: %v", bodies[1])
	}
	if bodies[2]["expiration_time"] != float64(future) {
		t.Fatalf("future epoch not encoded: %v", bodies[2])
	}
}

func TestOrderGroupV2(t *testing.T) {
	var groupPath string
	var groupBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path != "/trade-api/v2/portfolio/order_groups/create" {
			http.NotFound(w, r)
			return
		}
		groupPath = r.URL.Path
		b, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(b, &groupBody)
		_, _ = w.Write(fixtureBody(t, "order_group.json"))
	}))
	t.Cleanup(srv.Close)
	cl := orderClient(t, srv)

	grp, err := cl.CreateOrderGroup(context.Background(), OrderGroupV2Request{
		ContractsLimitFP: "15.00", ExchangeIndex: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	if groupPath == "" || grp.OrderGroupID == "" || grp.ExchangeIndex != 3 {
		t.Fatalf("group = %+v", grp)
	}
	if groupBody["contracts_limit_fp"] != "15.00" || groupBody["contracts_limit"] != nil {
		t.Fatalf("group body = %v", groupBody)
	}
	if _, ok := groupBody["name"]; ok {
		t.Fatal("non-existent name field leaked into order_groups/create (M4H1-AUD-01)")
	}
}

// ReconcileByClientOrderID (§12.5, M4-AUD-02): after an ambiguous dispatch the
// order is found by client_order_id on the LIST endpoint — never the legacy
// GET /portfolio/orders/{client_order_id}.
func TestReconcileByClientOrderID(t *testing.T) {
	var listPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/trade-api/v2/portfolio/orders" {
			listPath = r.URL.Path
			_, _ = w.Write(fixtureBody(t, "orders_list.json"))
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(srv.Close)
	cl := orderClient(t, srv)

	got, err := cl.ReconcileByClientOrderID(context.Background(), "KXA", "kalshi_ambiguous")
	if err != nil {
		t.Fatal(err)
	}
	if listPath == "" {
		t.Fatal("list endpoint not hit")
	}
	if got.ClientOrderID != "kalshi_ambiguous" || got.FillCount != 2 || got.Status != "executed" {
		t.Fatalf("reconciled = %+v", got)
	}
	if got.YesPrice != 0.55 {
		t.Fatalf("yes price = %v", got.YesPrice)
	}

	if _, err := cl.ReconcileByClientOrderID(context.Background(), "KXA", "kalshi_missing"); err == nil {
		t.Fatal("missing client_order_id must error")
	}
}

func TestReconcileOrderByUUID(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/trade-api/v2/portfolio/orders/01a270af-ef60-7ba0-8e3d-79ac47f3f9b1" {
			_, _ = w.Write(fixtureBody(t, "order_single.json"))
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(srv.Close)
	cl := orderClient(t, srv)
	got, err := cl.ReconcileOrder(context.Background(), "01a270af-ef60-7ba0-8e3d-79ac47f3f9b1")
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != "resting" || got.FillCount != 0 || got.RemainingCount != 3 || got.YesPrice != 0.55 {
		t.Fatalf("reconciled uuid = %+v", got)
	}
}

// M4H1-AUD-01: reconciled orders carry taker/maker fill cost + exchange index,
// and FillVWAP = (taker+maker)/fill_count (never 0).
func TestReconcileFillVWAP(t *testing.T) {
	row := orderRow{
		OrderID: "01c481cf-cc71-adc0-bf5e-a2ce69f6c4d4", ClientOrderID: "kalshi_ambiguous",
		Status: "executed", BookSide: "bid", OutcomeSide: "yes",
		FillCountFP: "2.00", RemainingCountFP: "0.00", YesPriceDollars: "0.5500",
		TakerFillCostDollars: "0.55", MakerFillCostDollars: "0.55", ExchangeIndex: 2,
	}
	res := orderRowToResult(row)
	if vwap := res.FillVWAP(); vwap != 0.55 {
		t.Fatalf("FillVWAP = %v, want 0.55 ((0.55+0.55)/2)", vwap)
	}
	if res.ExchangeIndex != 2 {
		t.Fatalf("exchange_index = %d, want 2", res.ExchangeIndex)
	}
	// Fallback: no fills -> yes_price_dollars.
	row2 := row
	row2.FillCountFP = "0.00"
	row2.TakerFillCostDollars, row2.MakerFillCostDollars = "", ""
	if vwap := orderRowToResult(row2).FillVWAP(); vwap != 0.55 {
		t.Fatalf("FillVWAP fallback = %v, want yes_price 0.55", vwap)
	}
}
