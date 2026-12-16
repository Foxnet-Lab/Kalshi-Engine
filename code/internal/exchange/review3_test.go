package exchange

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// ---------- §1.2 :param / *endpoint template cost matching ----------

func TestCostTemplateKalshiSyntax(t *testing.T) {
	_, priv, _ := ed25519.GenerateKey(rand.Reader)
	c := &Client{priv: priv, costs: map[string]int{
		"GET /trade-api/v2/portfolio/orders/:order_id": 2,
		"GET /trade-api/v2/cfbenchmarks/*endpoint":     50,
	}, defaultCost: 10}

	cases := []struct {
		path string
		want int
	}{
		{"/trade-api/v2/portfolio/orders/01a26f19-x", 2}, // :order_id concrete
		{"/trade-api/v2/cfbenchmarks/fx", 50},            // *endpoint catch-all
		{"/trade-api/v2/cfbenchmarks/fx/eur-usd", 50},    // *endpoint multi-segment
		{"/trade-api/v2/markets", 10},                    // uncovered -> default
		{"/trade-api/v2/events", 50},                     // static override
		{"/trade-api/v2/markets/trades", 50},             // static override
	}
	for _, cse := range cases {
		if got := c.Cost("GET", cse.path); got != cse.want {
			t.Errorf("Cost(%q) = %d, want %d", cse.path, got, cse.want)
		}
	}
}

// ---------- §1.4 probe must reject error frames (asyncapi code 2) ----------

// ProbeUserWS is tickerless (user channels need no market_tickers) — it must
// still verify the allow-list independently of the market-data probe.
func TestProbeUserWSAllowList(t *testing.T) {
	usr := userServer(t)
	client := newWSClient()
	res, err := client.ProbeUserWS(context.Background(), "ws"+strings.TrimPrefix(usr.URL, "http"))
	if err != nil {
		t.Fatal(err)
	}
	if !res.UserOrderChannelsOK || !res.UserAllowListVerified || !res.UserError8Seen {
		t.Fatalf("user allow-list not verified: %+v", res)
	}
}

func TestFetchProbeTickers(t *testing.T) {
	_, priv, _ := ed25519.GenerateKey(rand.Reader)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprint(w, `{"markets":[{"ticker":"KXT-AA"},{"ticker":"KXT-BB"}]}`)
	}))
	t.Cleanup(srv.Close)
	c := &Client{cfg: Config{BaseURL: srv.URL}, priv: priv, hc: srv.Client(),
		costs: map[string]int{}, defaultCost: 10, gov: NewBasicGovernor()}
	ticks, err := c.FetchProbeTickers(context.Background(), 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(ticks) != 2 || ticks[0] != "KXT-AA" {
		t.Fatalf("ticks = %v", ticks)
	}
}

// ---------- §1.1 tier from GET /account/limits ----------

const accountLimitsBody = `{
  "usage_tier": "premier",
  "read": {"tokens_per_second": 1500, "limit_per_request": 400},
  "write": {"tokens_per_second": 1100},
  "grants": []
}`

func TestDiscoverTierFromAccountLimits(t *testing.T) {
	_, priv, _ := ed25519.GenerateKey(rand.Reader)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/trade-api/v2/account/limits" {
			_, _ = fmt.Fprint(w, accountLimitsBody)
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(srv.Close)
	c := &Client{cfg: Config{BaseURL: srv.URL}, priv: priv, hc: srv.Client(),
		costs: map[string]int{}, defaultCost: 10, gov: NewBasicGovernor()}

	tier, err := c.DiscoverTier(context.Background(), "basic")
	if err != nil {
		t.Fatalf("discover via /account/limits: %v", err)
	}
	if tier.Name != "premier" {
		t.Fatalf("tier = %q, want premier", tier.Name)
	}
	if tier.Read != 1500 || tier.Write != 1100 {
		t.Fatalf("live per-second budgets not applied: read=%v write=%v (want 1500/1100)", tier.Read, tier.Write)
	}
}

// ---------- §1.4 probe must reject error frames (asyncapi code 2) ----------

func TestProbeWSRejectsErrorFrameAsNotConnected(t *testing.T) {
	_, priv, _ := ed25519.GenerateKey(rand.Reader)
	up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, msg, err := conn.ReadMessage()
		if err != nil {
			return
		}
		// The subscribe must NOT carry market_tickers:null.
		var sub struct {
			Params map[string]json.RawMessage `json:"params"`
		}
		_ = json.Unmarshal(msg, &sub)
		if raw, ok := sub.Params["market_tickers"]; ok && strings.TrimSpace(string(raw)) == "null" {
			t.Error("subscribe carried market_tickers:null — request-shape bug (§1.4)")
		}
		// Server per asyncapi: first orderbook_delta subscribe without a market
		// => error code 2 ("Params required").
		_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"id":1,"success":false,"error":{"code":2,"message":"Params required"}}`))
		time.Sleep(150 * time.Millisecond)
	}))
	t.Cleanup(srv.Close)

	client := &Client{cfg: Config{BaseURL: "https://external-api.kalshi.com", KeyID: "k"},
		priv: priv, hc: &http.Client{}, costs: map[string]int{}, defaultCost: 10}
	res, err := client.ProbeWS(context.Background(), "ws"+strings.TrimPrefix(srv.URL, "http"),
		"ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	if res.MarketConnected {
		t.Fatalf("error frame counted as connected (§1.4): %+v", res)
	}
}

// ---------- §1.6 dedicated balance bucket ----------

// Basic/Advanced: 1/s zero-burst (existing behavior preserved).
func TestGovernorBalanceBucketIsSeparateAndLimited(t *testing.T) {
	g := NewGovernor(200, 100, 3, 1) // balance bucket: 1 tok/s, capacity 1 (zero burst)
	ctx := context.Background()
	if _, err := g.AcquireBalance(ctx, 1); err != nil {
		t.Fatalf("first balance acquire: %v", err)
	}
	// Second immediate acquire must block (zero burst) — ctx timeout proves it.
	cctx, cancel := context.WithTimeout(ctx, 60*time.Millisecond)
	defer cancel()
	if _, err := g.AcquireBalance(cctx, 1); err == nil {
		t.Fatal("balance bucket allowed a second call within the same second (must be 1/s, zero burst)")
	}
	// ...while the shared Read bucket is unaffected (still full).
	tok, capv, _ := g.Stats(false)
	if tok != capv {
		t.Fatalf("read bucket was charged by a balance call: tokens=%v cap=%v (must be independent, §1.6)", tok, capv)
	}
}

// Expert+ tiers allow 5/s on the dedicated balance bucket; SetBudgets must
// scale it (M1+ note): 5 immediate calls succeed, the 6th blocks (zero burst).
func TestGovernorBalanceScalesWithTier(t *testing.T) {
	_, prv, _ := ed25519.GenerateKey(rand.Reader)
	c := &Client{priv: prv, hc: &http.Client{}, costs: map[string]int{}, defaultCost: 10, gov: NewBasicGovernor()}
	expert, err := TierFromName("expert")
	if err != nil {
		t.Fatal(err)
	}
	if expert.BalanceRate != 5 {
		t.Fatalf("expert BalanceRate = %v, want 5", expert.BalanceRate)
	}
	c.SetTier(expert)
	ctx := context.Background()
	for i := 0; i < 5; i++ {
		if _, err := c.gov.AcquireBalance(ctx, 1); err != nil {
			t.Fatalf("balance acquire %d/%d: %v", i+1, 5, err)
		}
	}
	cctx, cancel := context.WithTimeout(ctx, 60*time.Millisecond)
	defer cancel()
	if _, err := c.gov.AcquireBalance(cctx, 1); err == nil {
		t.Fatal("6th balance call within the same second must block (zero burst, capacity 5)")
	}
}
