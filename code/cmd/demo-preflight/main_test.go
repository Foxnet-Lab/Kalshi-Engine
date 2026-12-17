package main

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func writeTestKey(t *testing.T) string {
	t.Helper()
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	raw := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
	path := filepath.Join(t.TempDir(), "key.pem")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// Real 21-row Demo NON_DEFAULT_COSTS fixture shape: non-default rows only
// (default_cost=10 covers omitted routes). Includes the DELETE Predictions V2
// sentinel and adversarial /margin/* rows that must never match V2 routes.
var demoNonDefaultCosts = []endpointCostRow{
	{Method: "DELETE", Path: "/trade-api/v2/portfolio/events/orders/{order_id}", Cost: "2"},
	{Method: "GET", Path: "/trade-api/v2/portfolio/events/orders/{order_id}", Cost: "2"},
	{Method: "DELETE", Path: "/trade-api/v2/margin/orders/{order_id}/decrease", Cost: "2"},
	{Method: "POST", Path: "/trade-api/v2/margin/orders", Cost: "5"},
	{Method: "POST", Path: "/trade-api/v2/margin/orders/{order_id}/decrease", Cost: "5"},
	{Method: "GET", Path: "/trade-api/v2/margin/available", Cost: "5"},
	{Method: "POST", Path: "/trade-api/v2/portfolio/order_groups/{order_group_id}/trigger", Cost: "5"},
	{Method: "DELETE", Path: "/trade-api/v2/portfolio/order_groups/{order_group_id}", Cost: "5"},
	{Method: "GET", Path: "/trade-api/v2/markets/trades", Cost: "50"},
	{Method: "POST", Path: "/trade-api/v2/portfolio/events/orders/{order_id}/cancel", Cost: "2"},
	{Method: "GET", Path: "/trade-api/v2/live_data/weather/{city}", Cost: "5"},
	{Method: "GET", Path: "/trade-api/v2/live_data/milestone/{milestone_id}/game_stats", Cost: "5"},
	{Method: "GET", Path: "/trade-api/v2/live_data/events/{event_ticker}", Cost: "5"},
	{Method: "POST", Path: "/trade-api/v2/historical/markets", Cost: "5"},
	{Method: "GET", Path: "/trade-api/v2/historical/cutoff", Cost: "5"},
	{Method: "GET", Path: "/trade-api/v2/historical/trades", Cost: "5"},
	{Method: "GET", Path: "/trade-api/v2/account/limits", Cost: "5"},
	{Method: "GET", Path: "/trade-api/v2/portfolio/fills", Cost: "2"},
	{Method: "GET", Path: "/trade-api/v2/portfolio/settlements", Cost: "2"},
	{Method: "GET", Path: "/trade-api/v2/portfolio/orders", Cost: "2"},
	{Method: "GET", Path: "/trade-api/v2/cfbenchmarks/*endpoint", Cost: "50"},
}

type fakeAPI struct {
	missingSentinel bool
	status503       bool
	fail            string
	mu              sync.Mutex
	paths           []string
}

func (f *fakeAPI) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.paths = append(f.paths, r.Method+" "+r.URL.RequestURI())
		f.mu.Unlock()
		if r.Method != http.MethodGet {
			http.Error(w, "read-only probe", http.StatusMethodNotAllowed)
			return
		}
		if r.Header.Get("KALSHI-ACCESS-KEY") == "" ||
			r.Header.Get("KALSHI-ACCESS-TIMESTAMP") == "" ||
			r.Header.Get("KALSHI-ACCESS-SIGNATURE") == "" {
			http.Error(w, "missing auth headers", http.StatusUnauthorized)
			return
		}
		if f.status503 && r.URL.Path == "/trade-api/v2/exchange/status" {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"exchange_active":false,"trading_active":false}`))
			return
		}
		if f.fail == r.URL.Path {
			http.Error(w, "simulated API failure", http.StatusInternalServerError)
			return
		}
		switch r.URL.Path {
		case "/trade-api/v2/exchange/status":
			_, _ = w.Write([]byte(`{"exchange_active":true,"trading_active":true}`))
		case "/trade-api/v2/portfolio/balance":
			_, _ = w.Write([]byte(`{"balance":553,"balance_dollars":"5.5320"}`))
		case "/trade-api/v2/account/endpoint_costs":
			rows := make([]endpointCostRow, 0, len(demoNonDefaultCosts))
			for _, row := range demoNonDefaultCosts {
				if f.missingSentinel && row.Method == "DELETE" &&
					normalizeEndpointPath(row.Path) == "/portfolio/events/orders/{order_id}" {
					continue
				}
				rows = append(rows, row)
			}
			body, _ := json.Marshal(map[string]any{
				"default_cost":   10,
				"tier":           "basic",
				"endpoint_costs": rows,
			})
			_, _ = w.Write(body)
		case "/trade-api/v2/portfolio/order_groups":
			_, _ = w.Write([]byte(`{"order_groups":[]}`))
		case "/trade-api/v2/portfolio/orders":
			if r.URL.Query().Get("limit") != "1" {
				http.Error(w, "limit=1 required", http.StatusBadRequest)
				return
			}
			_, _ = w.Write([]byte(`{"orders":[],"cursor":""}`))
		default:
			http.NotFound(w, r)
		}
	})
}

func runPreflight(args []string, env map[string]string) (int, string, string) {
	var out, errB bytes.Buffer
	code := run(args, &out, &errB, func(k string) string { return env[k] })
	return code, out.String(), errB.String()
}

func decodeReport(t *testing.T, out string) preflightReport {
	t.Helper()
	var rep preflightReport
	if err := json.Unmarshal([]byte(out), &rep); err != nil {
		t.Fatalf("invalid JSON: %v\n%s", err, out)
	}
	return rep
}

func TestPreflightHappyPathJSONAndReadOnly(t *testing.T) {
	if len(demoNonDefaultCosts) != 21 {
		t.Fatalf("demo fixture rows = %d, want 21", len(demoNonDefaultCosts))
	}
	api := &fakeAPI{}
	srv := httptest.NewServer(api.handler())
	defer srv.Close()
	env := map[string]string{"KALSHI_KEY_ID": "test-key", "KALSHI_KEY_FILE": writeTestKey(t)}

	code, out, errB := runPreflight([]string{"--base-url", srv.URL, "--json"}, env)
	if code != 0 {
		t.Fatalf("exit=%d stderr=%s\n%s", code, errB, out)
	}
	rep := decodeReport(t, out)
	if !rep.Pass || !rep.AllV2Present {
		t.Fatalf("preflight did not pass: %+v", rep)
	}
	if len(rep.Checks) != 5 || len(rep.V2Endpoints) != len(v2Endpoints) {
		t.Fatalf("report shape checks=%d endpoints=%d", len(rep.Checks), len(rep.V2Endpoints))
	}
	for _, c := range rep.Checks {
		if !c.OK {
			t.Fatalf("check failed: %+v", c)
		}
	}
	if rep.DefaultCost != 10 || rep.Tier != "basic" || rep.EndpointCount != 21 {
		t.Fatalf("endpoint costs summary wrong: %+v", rep)
	}
	if rep.ExchangeActive == nil || *rep.ExchangeActive != true ||
		rep.TradingActive == nil || *rep.TradingActive != true {
		t.Fatalf("exchange status fields wrong: %+v", rep)
	}
	// Sentinel must come from endpoint_costs with exact DELETE + cost 2.
	// Default-cost write routes must resolve to default_cost (10), never missing.
	for _, ep := range rep.V2Endpoints {
		if !ep.Present {
			t.Fatalf("V2 endpoint not present: %+v", ep)
		}
		if ep.Method == "DELETE" {
			if ep.Source != "endpoint_costs" || ep.Cost != 2 {
				t.Fatalf("DELETE sentinel wrong: %+v", ep)
			}
		} else {
			if ep.Source != "default_cost" || ep.Cost != 10 || ep.Detail != "default_cost (10)" {
				t.Fatalf("default-cost write endpoint wrong: %+v", ep)
			}
		}
	}
	// Strictly read-only GETs: status, balance, endpoint_costs, order_groups,
	// orders?limit=1.
	api.mu.Lock()
	paths := append([]string(nil), api.paths...)
	api.mu.Unlock()
	if len(paths) != 5 {
		t.Fatalf("requests = %v, want exactly 5 GETs", paths)
	}
	wantPaths := map[string]bool{
		"GET /trade-api/v2/exchange/status":          true,
		"GET /trade-api/v2/portfolio/balance":        true,
		"GET /trade-api/v2/account/endpoint_costs":   true,
		"GET /trade-api/v2/portfolio/order_groups":   true,
		"GET /trade-api/v2/portfolio/orders?limit=1": true,
	}
	for _, p := range paths {
		if !strings.HasPrefix(p, "GET /trade-api/v2/") {
			t.Fatalf("non-read-only request issued: %q", p)
		}
		if !wantPaths[p] {
			t.Fatalf("unexpected request %q", p)
		}
	}
}

func TestPreflightHumanOutputDeterministic(t *testing.T) {
	api := &fakeAPI{}
	srv := httptest.NewServer(api.handler())
	defer srv.Close()
	env := map[string]string{"KALSHI_KEY_ID": "test-key", "KALSHI_KEY_FILE": writeTestKey(t)}

	c1, o1, e1 := runPreflight([]string{"--base-url", srv.URL}, env)
	c2, o2, _ := runPreflight([]string{"--base-url", srv.URL}, env)
	if c1 != 0 || c2 != 0 {
		t.Fatalf("exit codes = %d/%d stderr=%s", c1, c2, e1)
	}
	if o1 != o2 {
		t.Fatalf("human output not deterministic:\n%s\n---\n%s", o1, o2)
	}
	for _, want := range []string{
		"DEMO PREFLIGHT", "PREFLIGHT: PASS",
		"[present] DELETE /portfolio/events/orders/{order_id} cost=2",
		"[default_cost (10)] POST /portfolio/events/orders",
		"[default_cost (10)] POST /portfolio/events/orders/{order_id}/amend",
		"[default_cost (10)] POST /portfolio/events/orders/{order_id}/decrease",
		"[default_cost (10)] POST /portfolio/events/orders/with_exit_trigger",
		"[default_cost (10)] POST /portfolio/order_groups/create",
	} {
		if !strings.Contains(o1, want) {
			t.Fatalf("human output missing %q:\n%s", want, o1)
		}
	}
	if strings.Contains(o1, "[missing]") {
		t.Fatalf("default-cost endpoints reported missing:\n%s", o1)
	}
	_, j1, _ := runPreflight([]string{"--base-url", srv.URL, "--json"}, env)
	_, j2, _ := runPreflight([]string{"--base-url", srv.URL, "--json"}, env)
	if j1 != j2 {
		t.Fatal("JSON output not deterministic across repeated runs")
	}
}

func TestPreflightMissingSentinelExit1(t *testing.T) {
	api := &fakeAPI{missingSentinel: true}
	srv := httptest.NewServer(api.handler())
	defer srv.Close()
	env := map[string]string{"KALSHI_KEY_ID": "test-key", "KALSHI_KEY_FILE": writeTestKey(t)}

	code, out, errB := runPreflight([]string{"--base-url", srv.URL, "--json"}, env)
	if code != 1 {
		t.Fatalf("exit=%d, want 1 (stderr=%s)", code, errB)
	}
	rep := decodeReport(t, out)
	if rep.Pass || rep.AllV2Present {
		t.Fatalf("missing sentinel still reported pass: %+v", rep)
	}
	for _, ep := range rep.V2Endpoints {
		if ep.Method == "DELETE" && ep.Endpoint == "/portfolio/events/orders/{order_id}" {
			if ep.Present || ep.Source != "missing" || !strings.Contains(ep.Detail, "DELETE") {
				t.Fatalf("sentinel not reported missing: %+v", ep)
			}
		}
		// GET /portfolio/events/orders/{order_id} exists in the fixture but must
		// not satisfy the DELETE sentinel; default-cost routes still resolve.
		if ep.Method == "POST" && !ep.Present {
			t.Fatalf("default-cost route unexpectedly missing: %+v", ep)
		}
	}
}

func TestPreflightStatus503Maintenance(t *testing.T) {
	api := &fakeAPI{status503: true}
	srv := httptest.NewServer(api.handler())
	defer srv.Close()
	env := map[string]string{"KALSHI_KEY_ID": "test-key", "KALSHI_KEY_FILE": writeTestKey(t)}

	// Default: a valid ExchangeStatus 503 maintenance/shard-0 pause passes.
	code, out, errB := runPreflight([]string{"--base-url", srv.URL, "--json"}, env)
	if code != 0 {
		t.Fatalf("503 maintenance default exit=%d, want 0 (stderr=%s)\n%s", code, errB, out)
	}
	rep := decodeReport(t, out)
	if !rep.Pass {
		t.Fatalf("503 maintenance default reported fail: %+v", rep)
	}
	if rep.ExchangeActive == nil || *rep.ExchangeActive ||
		rep.TradingActive == nil || *rep.TradingActive {
		t.Fatalf("503 status fields wrong: %+v", rep)
	}
	var st checkResult
	for _, c := range rep.Checks {
		if c.Name == "exchange.status" {
			st = c
		}
	}
	if !st.OK || st.HTTPStatus != 503 || !st.Maintenance ||
		!strings.Contains(st.Detail, "maintenance/shard-0 pause") ||
		!strings.Contains(st.Detail, "503") {
		t.Fatalf("503 maintenance detail wrong: %+v", st)
	}

	// --require-trading-active turns trading_active=false into exit 1.
	code, out, _ = runPreflight([]string{"--base-url", srv.URL, "--json", "--require-trading-active"}, env)
	if code != 1 {
		t.Fatalf("require-trading-active exit=%d, want 1", code)
	}
	rep = decodeReport(t, out)
	if rep.Pass {
		t.Fatal("require-trading-active passed with trading_active=false")
	}
	for _, c := range rep.Checks {
		if c.Name == "exchange.status" && (c.OK || !strings.Contains(c.Detail, "trading_active=false")) {
			t.Fatalf("require-trading-active status detail wrong: %+v", c)
		}
	}
}

func TestPreflightReadProbeFailuresExit1(t *testing.T) {
	env := map[string]string{"KALSHI_KEY_ID": "test-key", "KALSHI_KEY_FILE": writeTestKey(t)}
	for _, tc := range []struct {
		name string
		fail string
	}{
		{"order_groups", "/trade-api/v2/portfolio/order_groups"},
		{"orders", "/trade-api/v2/portfolio/orders"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			api := &fakeAPI{fail: tc.fail}
			srv := httptest.NewServer(api.handler())
			defer srv.Close()
			code, out, errB := runPreflight([]string{"--base-url", srv.URL, "--json"}, env)
			if code != 1 {
				t.Fatalf("exit=%d, want 1 (stderr=%s)", code, errB)
			}
			rep := decodeReport(t, out)
			if rep.Pass {
				t.Fatal("probe failure reported pass")
			}
			wantName := "portfolio.order_groups"
			if tc.name == "orders" {
				wantName = "portfolio.orders"
			}
			found := false
			for _, c := range rep.Checks {
				if c.Name == wantName && !c.OK {
					found = true
				}
			}
			if !found {
				t.Fatalf("%s failure not surfaced: %+v", wantName, rep.Checks)
			}
		})
	}
}

func TestPreflightAPIFailureExit1(t *testing.T) {
	api := &fakeAPI{fail: "/trade-api/v2/portfolio/balance"}
	srv := httptest.NewServer(api.handler())
	defer srv.Close()
	env := map[string]string{"KALSHI_KEY_ID": "test-key", "KALSHI_KEY_FILE": writeTestKey(t)}

	code, out, errB := runPreflight([]string{"--base-url", srv.URL, "--json"}, env)
	if code != 1 {
		t.Fatalf("exit=%d, want 1 (stderr=%s)", code, errB)
	}
	rep := decodeReport(t, out)
	if rep.Pass {
		t.Fatal("API failure reported pass")
	}
	found := false
	for _, c := range rep.Checks {
		if c.Name == "portfolio.balance" && !c.OK {
			found = true
		}
	}
	if !found {
		t.Fatalf("balance failure not surfaced: %+v", rep.Checks)
	}
}

func TestPreflightMissingEnvCredsExit2(t *testing.T) {
	api := &fakeAPI{}
	srv := httptest.NewServer(api.handler())
	defer srv.Close()
	for _, env := range []map[string]string{
		{},
		{"KALSHI_KEY_ID": "k"},
		{"KALSHI_KEY_FILE": writeTestKey(t)},
	} {
		code, _, errB := runPreflight([]string{"--base-url", srv.URL}, env)
		if code != 2 {
			t.Fatalf("env %v exit=%d, want 2 (stderr=%s)", env, code, errB)
		}
		if !strings.Contains(errB, "missing env credentials") {
			t.Fatalf("missing credential message: %s", errB)
		}
	}
	api.mu.Lock()
	defer api.mu.Unlock()
	if len(api.paths) != 0 {
		t.Fatalf("missing-credential run made network calls: %v", api.paths)
	}
}

func TestPreflightBadFlagExit2(t *testing.T) {
	code, _, errB := runPreflight([]string{"--bogus"}, map[string]string{
		"KALSHI_KEY_ID": "k", "KALSHI_KEY_FILE": "/nonexistent",
	})
	if code != 2 {
		t.Fatalf("bad flag exit=%d, want 2 (stderr=%s)", code, errB)
	}
}

func TestEndpointMatchExactMethodAndScoping(t *testing.T) {
	cases := []struct {
		row        endpointCostRow
		method     string
		path       string
		wantMatch  bool
		wantCost   int
		wantCostOK bool
	}{
		{endpointCostRow{"DELETE", "/trade-api/v2/portfolio/events/orders/{order_id}", "2"}, "DELETE", "/portfolio/events/orders/{order_id}", true, 2, true},
		{endpointCostRow{"DELETE", "/trade-api/v2/portfolio/events/orders/:order_id", "2"}, "DELETE", "/portfolio/events/orders/{order_id}", true, 2, true},
		// Never ignore HTTP method.
		{endpointCostRow{"GET", "/trade-api/v2/portfolio/events/orders/{order_id}", "2"}, "DELETE", "/portfolio/events/orders/{order_id}", false, 0, false},
		// Never false-match /margin/* as a Predictions V2 route.
		{endpointCostRow{"DELETE", "/trade-api/v2/margin/orders/{order_id}/decrease", "2"}, "DELETE", "/portfolio/events/orders/{order_id}", false, 0, false},
		{endpointCostRow{"POST", "/trade-api/v2/margin/orders/{order_id}/decrease", "5"}, "POST", "/portfolio/events/orders/{order_id}/decrease", false, 0, false},
		{endpointCostRow{"POST", "/trade-api/v2/portfolio/events/orders/{order_id}/decrease", "2"}, "POST", "/portfolio/events/orders/{order_id}/decrease", true, 2, true},
		{endpointCostRow{"POST", "/trade-api/v2/portfolio/events/orders/{order_id}/amend", "2"}, "POST", "/portfolio/events/orders/{order_id}/amend", true, 2, true},
		{endpointCostRow{"POST", "/trade-api/v2/portfolio/events/orders/with_exit_trigger", "2"}, "POST", "/portfolio/events/orders/with_exit_trigger", true, 2, true},
		{endpointCostRow{"POST", "/trade-api/v2/portfolio/order_groups/create", "2"}, "POST", "/portfolio/order_groups/create", true, 2, true},
	}
	for _, tc := range cases {
		m, cost, costOK := matchEndpointRow(tc.row, tc.method, tc.path)
		if (m != "") != tc.wantMatch {
			t.Errorf("matchEndpointRow(%+v, %s %s) matched=%v want %v", tc.row, tc.method, tc.path, m != "", tc.wantMatch)
		}
		if tc.wantMatch && (cost != tc.wantCost || costOK != tc.wantCostOK) {
			t.Errorf("matchEndpointRow(%+v) cost=%d/%v want %d/%v", tc.row, cost, costOK, tc.wantCost, tc.wantCostOK)
		}
	}
}
