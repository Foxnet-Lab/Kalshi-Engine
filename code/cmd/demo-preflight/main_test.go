package main

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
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

type fakeAPI struct {
	missing string
	fail    string
	mu      sync.Mutex
	paths   []string
}

func (f *fakeAPI) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.paths = append(f.paths, r.Method+" "+r.URL.Path)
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
			rows := []map[string]any{
				{"method": "GET", "path": "/trade-api/v2/portfolio/events/orders/{order_id}", "cost": 2},
				{"method": "POST", "path": "/trade-api/v2/portfolio/events/orders", "cost": 2},
				{"method": "POST", "path": "/trade-api/v2/portfolio/events/orders/{order_id}/amend", "cost": 2},
				{"method": "DELETE", "path": "/trade-api/v2/portfolio/events/orders/{order_id}/decrease", "cost": 2},
				{"method": "POST", "path": "/trade-api/v2/portfolio/events/orders/with_exit_trigger", "cost": 2},
				{"method": "POST", "path": "/trade-api/v2/portfolio/order_groups/create", "cost": 2},
			}
			filtered := rows[:0]
			for _, row := range rows {
				if f.missing != "" && strings.Contains(row["path"].(string), f.missing) && !strings.Contains(row["path"].(string), "/amend") {
					continue
				}
				if f.missing == "/amend" && strings.HasSuffix(row["path"].(string), "/amend") {
					continue
				}
				filtered = append(filtered, row)
			}
			body, _ := json.Marshal(map[string]any{
				"default_cost":   10,
				"tier":           "basic",
				"endpoint_costs": filtered,
			})
			_, _ = w.Write(body)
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

func TestPreflightHappyPathJSONAndReadOnly(t *testing.T) {
	api := &fakeAPI{}
	srv := httptest.NewServer(api.handler())
	defer srv.Close()
	env := map[string]string{"KALSHI_KEY_ID": "test-key", "KALSHI_KEY_FILE": writeTestKey(t)}

	code, out, errB := runPreflight([]string{"--base-url", srv.URL, "--json"}, env)
	if code != 0 {
		t.Fatalf("exit=%d stderr=%s\n%s", code, errB, out)
	}
	var rep preflightReport
	if err := json.Unmarshal([]byte(out), &rep); err != nil {
		t.Fatalf("invalid JSON: %v\n%s", err, out)
	}
	if !rep.Pass || !rep.AllV2Present {
		t.Fatalf("preflight did not pass: %+v", rep)
	}
	if len(rep.Checks) != 3 || len(rep.V2Endpoints) != len(v2Endpoints) {
		t.Fatalf("report shape checks=%d endpoints=%d", len(rep.Checks), len(rep.V2Endpoints))
	}
	for _, c := range rep.Checks {
		if !c.OK {
			t.Fatalf("check failed: %+v", c)
		}
	}
	for _, ep := range rep.V2Endpoints {
		if !ep.Present {
			t.Fatalf("V2 endpoint not detected: %+v", ep)
		}
	}
	if rep.DefaultCost != 10 || rep.Tier != "basic" || rep.EndpointCount == 0 {
		t.Fatalf("endpoint costs summary wrong: %+v", rep)
	}
	// Strictly read-only GETs, exactly the three required endpoints.
	api.mu.Lock()
	paths := append([]string(nil), api.paths...)
	api.mu.Unlock()
	if len(paths) != 3 {
		t.Fatalf("requests = %v, want exactly 3 GETs", paths)
	}
	for _, p := range paths {
		if !strings.HasPrefix(p, "GET /trade-api/v2/") {
			t.Fatalf("non-read-only request issued: %q", p)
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
	for _, want := range []string{"DEMO PREFLIGHT", "PREFLIGHT: PASS", "/portfolio/events/orders", "with_exit_trigger", "order_groups/create"} {
		if !strings.Contains(o1, want) {
			t.Fatalf("human output missing %q:\n%s", want, o1)
		}
	}
	// JSON output is deterministic too.
	_, j1, _ := runPreflight([]string{"--base-url", srv.URL, "--json"}, env)
	_, j2, _ := runPreflight([]string{"--base-url", srv.URL, "--json"}, env)
	if j1 != j2 {
		t.Fatal("JSON output not deterministic across repeated runs")
	}
}

func TestPreflightMissingV2EndpointExit1(t *testing.T) {
	api := &fakeAPI{missing: "/amend"}
	srv := httptest.NewServer(api.handler())
	defer srv.Close()
	env := map[string]string{"KALSHI_KEY_ID": "test-key", "KALSHI_KEY_FILE": writeTestKey(t)}

	code, out, errB := runPreflight([]string{"--base-url", srv.URL, "--json"}, env)
	if code != 1 {
		t.Fatalf("exit=%d, want 1 (stderr=%s)", code, errB)
	}
	var rep preflightReport
	if err := json.Unmarshal([]byte(out), &rep); err != nil {
		t.Fatal(err)
	}
	if rep.Pass || rep.AllV2Present {
		t.Fatalf("missing endpoint still reported pass: %+v", rep)
	}
	for _, ep := range rep.V2Endpoints {
		if ep.Endpoint == "/amend" && ep.Present {
			t.Fatal("missing /amend marked present")
		}
		if ep.Endpoint != "/amend" && !ep.Present {
			t.Fatalf("endpoint falsely missing: %+v", ep)
		}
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
	var rep preflightReport
	if err := json.Unmarshal([]byte(out), &rep); err != nil {
		t.Fatal(err)
	}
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
	// Complete env missing one credential -> exit 2; no requests issued.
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

func TestEndpointMatchTruthTable(t *testing.T) {
	cases := []struct {
		target, path string
		want         bool
	}{
		{"/portfolio/events/orders", normalizeEndpointPath("/trade-api/v2/portfolio/events/orders"), true},
		{"/portfolio/events/orders", normalizeEndpointPath("/trade-api/v2/portfolio/events/orders/{order_id}"), false},
		{"/portfolio/events/orders/{order_id}", normalizeEndpointPath("/trade-api/v2/portfolio/events/orders/:order_id"), true},
		{"/amend", normalizeEndpointPath("/trade-api/v2/portfolio/events/orders/{order_id}/amend"), true},
		{"/decrease", normalizeEndpointPath("/trade-api/v2/portfolio/events/orders/{order_id}/decrease"), true},
		{"/with_exit_trigger", normalizeEndpointPath("/trade-api/v2/portfolio/events/orders/with_exit_trigger"), true},
		{"/portfolio/order_groups/create", normalizeEndpointPath("/trade-api/v2/portfolio/order_groups/create"), true},
	}
	for _, tc := range cases {
		if got := endpointMatches(tc.target, tc.path); got != tc.want {
			t.Errorf("endpointMatches(%q,%q)=%v want %v", tc.target, tc.path, got, tc.want)
		}
	}
	_ = fmt.Sprintf("")
}
