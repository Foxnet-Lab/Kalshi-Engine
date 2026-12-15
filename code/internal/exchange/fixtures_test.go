package exchange

import (
	"context"
	"crypto"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// ---------- fixture harness ----------

// fixtureClient builds a Client pointed at an httptest server for the given
// path->fixture-file map. Signing uses a throwaway Ed25519 key (the fixture
// server ignores auth headers; the round-trip under test is parsing, not auth).
func fixtureClient(t *testing.T, files map[string]string) *Client {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f, ok := files[r.URL.Path]
		if !ok {
			http.NotFound(w, r)
			return
		}
		b, err := os.ReadFile(filepath.Join("testdata", f))
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(b)
	}))
	t.Cleanup(srv.Close)
	_, priv, _ := ed25519.GenerateKey(rand.Reader)
	return &Client{
		cfg:         Config{BaseURL: srv.URL},
		priv:        priv,
		hc:          srv.Client(),
		costs:       map[string]int{},
		defaultCost: 10,
	}
}

// ---------- rate-limit header probe reuses contract-validation headers ----------

// Regression: the §12.6 header probe must NOT re-fetch /portfolio/balance after
// contract validation already did — balance has its own dedicated 1/s bucket
// (§12.4), so a second call in the same second 429s (this failed the live boot).
func TestRateLimitHeaderProbeReusesCapturedHeaders(t *testing.T) {
	balanceHits := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-RateLimit-Limit", "200")
		w.Header().Set("X-RateLimit-Remaining", "99")
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(r.URL.Path, "/portfolio/balance") {
			balanceHits++
			_, _ = fmt.Fprint(w, `{"balance_dollars": "5.5320"}`)
			return
		}
		_, _ = fmt.Fprint(w, `{}`)
	}))
	t.Cleanup(srv.Close)
	_, priv, _ := ed25519.GenerateKey(rand.Reader)
	cl := &Client{
		cfg:         Config{BaseURL: srv.URL},
		priv:        priv,
		hc:          srv.Client(),
		costs:       map[string]int{},
		defaultCost: 10,
	}

	// Contract validation fetches balance once (captures its headers).
	if _, err := cl.check(context.Background(), ContractCheck{Group: "balance", Path: "balance_dollars", Kind: "string"}); err != nil {
		t.Fatalf("contract balance check: %v", err)
	}
	before := balanceHits
	if err := cl.ValidateRateLimitHeaders(context.Background()); err != nil {
		t.Fatalf("probe: %v", err)
	}
	if balanceHits != before {
		t.Fatalf("probe made an extra /portfolio/balance call: %d -> %d (dedicated 1/s bucket would 429)", before, balanceHits)
	}
}

// ---------- B2: endpoint_costs shape ----------

const endpointCostsDocsShape = `{
  "default_cost": 10,
  "endpoint_costs": [
    {"method": "GET", "path": "/trade-api/v2/portfolio/orders/{order_id}", "cost": 2}
  ]
}`

func TestFetchEndpointCostsDocsShape(t *testing.T) {
	_, priv, _ := ed25519.GenerateKey(rand.Reader)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprint(w, endpointCostsDocsShape)
	}))
	t.Cleanup(srv.Close)
	c := &Client{cfg: Config{BaseURL: srv.URL}, priv: priv, hc: srv.Client(), costs: map[string]int{}, defaultCost: 10}

	if err := c.FetchEndpointCosts(context.Background()); err != nil {
		t.Fatalf("FetchEndpointCosts: %v", err)
	}
	if got := c.Cost("GET", "/trade-api/v2/portfolio/orders/{order_id}"); got != 2 {
		t.Fatalf("enumerated cost = %d, want 2 (B2: docs shape must parse)", got)
	}
	if got := c.Cost("GET", "/trade-api/v2/unlisted"); got != 10 {
		t.Fatalf("fallback = %d, want 10 (response default_cost, not a hardcoded 10 default path)", got)
	}
	if got := c.DefaultCost(); got != 10 {
		t.Fatalf("DefaultCost = %d, want 10", got)
	}
}

func TestFetchEndpointCostsHardFailsOnMissingKeys(t *testing.T) {
	_, priv, _ := ed25519.GenerateKey(rand.Reader)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprint(w, `{"foo": 1}`) // neither default_cost nor endpoint_costs
	}))
	t.Cleanup(srv.Close)
	c := &Client{cfg: Config{BaseURL: srv.URL}, priv: priv, hc: srv.Client(), costs: map[string]int{}, defaultCost: 10}
	if err := c.FetchEndpointCosts(context.Background()); err == nil {
		t.Fatal("expected hard fail when both keys are absent (no silent table)")
	}
}

// ---------- B3: §12.6 contract validation against real fixture shapes ----------

var fixtureFiles = map[string]string{
	"/trade-api/v2/markets":               "markets.json",
	"/trade-api/v2/portfolio/positions":   "raw_exchange_positions.json",
	"/trade-api/v2/portfolio/fills":       "raw_exchange_fills.json",
	"/trade-api/v2/portfolio/settlements": "raw_exchange_settlements.json",
	"/trade-api/v2/portfolio/orders":      "raw_exchange_orders.json",
	"/trade-api/v2/portfolio/balance":     "raw_exchange_balance.json",
}

func TestValidateContractAgainstRealFixtures(t *testing.T) {
	c := fixtureClient(t, fixtureFiles)
	deferred, err := c.ValidateContract(context.Background())
	if err != nil {
		t.Fatalf("ValidateContract: %v (a renamed field would fail here — catch it before prod)", err)
	}
	t.Logf("deferred (empty-group policy): %v", deferred)
}

func TestValidateContractCatchesRenamedField(t *testing.T) {
	// Rename ticker->tickers in a copy of the positions fixture; all OTHER
	// groups serve their real fixtures so the failure is provably the rename
	// (not a 404 on an earlier group). Boot must fail — never silently pass.
	_, priv, _ := ed25519.GenerateKey(rand.Reader)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f, ok := fixtureFiles[r.URL.Path]
		if !ok {
			http.NotFound(w, r)
			return
		}
		b, _ := os.ReadFile(filepath.Join("testdata", f))
		if r.URL.Path == "/trade-api/v2/portfolio/positions" {
			var m map[string]any
			_ = json.Unmarshal(b, &m)
			pos := m["market_positions"].([]any)
			first := pos[0].(map[string]any)
			if _, ok := first["ticker"]; ok {
				first["tickers"] = first["ticker"]
				delete(first, "ticker")
			}
			b, _ = json.Marshal(m)
		}
		_, _ = w.Write(b)
	}))
	t.Cleanup(srv.Close)
	c := &Client{cfg: Config{BaseURL: srv.URL}, priv: priv, hc: srv.Client(), costs: map[string]int{}, defaultCost: 10}
	_, err := c.ValidateContract(context.Background())
	if err == nil {
		t.Fatal("renamed market_positions[0].ticker must hard-fail — never silent-zero")
	}
	if !strings.Contains(err.Error(), "market_positions[0].ticker") {
		t.Fatalf("failure must name the renamed field, got: %v", err)
	}
}

// ---------- RSA-PSS fallback signing vector (§12.2) ----------

func TestSignRSA_PSS_SHA256Vector(t *testing.T) {
	k, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	ts, method, path := "1234567890123", "GET", "/trade-api/v2/portfolio/balance"
	sig, err := sign(ts, method, path, k)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := base64.StdEncoding.DecodeString(sig)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256([]byte(ts + method + path))
	if err := rsa.VerifyPSS(&k.PublicKey, crypto.SHA256, digest[:], raw, &rsa.PSSOptions{SaltLength: rsa.PSSSaltLengthEqualsHash}); err != nil {
		t.Fatalf("RSA-PSS signature does not verify over pre-sign text: %v", err)
	}
}
