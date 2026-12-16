package exchange

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

func tierClient(t *testing.T, handler http.HandlerFunc) *Client {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	_, priv, _ := ed25519.GenerateKey(rand.Reader)
	return &Client{
		cfg:         Config{BaseURL: srv.URL},
		priv:        priv,
		hc:          srv.Client(),
		costs:       map[string]int{},
		defaultCost: 10,
		gov:         NewBasicGovernor(),
	}
}

// Tier discovered from the endpoint_costs `tier` field (§18.6 source 1).
func TestDiscoverTierFromEndpointCostsField(t *testing.T) {
	c := tierClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/trade-api/v2/account/endpoint_costs" {
			_, _ = fmt.Fprint(w, `{"tier": "premier", "default_cost": 10, "endpoint_costs": []}`)
			return
		}
		http.NotFound(w, r)
	})
	if err := c.FetchEndpointCosts(context.Background()); err != nil {
		t.Fatal(err)
	}
	tier, err := c.DiscoverTier(context.Background(), "basic")
	if err != nil {
		t.Fatalf("discover: %v", err)
	}
	if tier.Name != "premier" || tier.Read != 1200 {
		t.Fatalf("tier = %+v, want premier 1200 read", tier)
	}
	// SetTier reconfigures the governor buckets.
	before, _, _ := c.gov.Stats(false)
	c.SetTier(tier)
	_, cap, _ := c.gov.Stats(false)
	if cap <= before {
		t.Fatalf("SetTier did not grow the read bucket: capacity %v -> %v", before, cap)
	}
}

// Tier discovered from the X-Kalshi-Tier header (§18.6 source 2).
func TestDiscoverTierFromHeader(t *testing.T) {
	c := tierClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Kalshi-Tier", "prime")
		_, _ = fmt.Fprint(w, `{}`)
	})
	// No tier field in costs; the header probe path needs a signed call first:
	if _, _, err := c.get(context.Background(), P0, "/trade-api/v2/markets", nil); err != nil {
		t.Fatal(err)
	}
	tier, err := c.DiscoverTier(context.Background(), "basic")
	if err != nil {
		t.Fatalf("discover from header: %v", err)
	}
	if tier.Name != "prime" || tier.Read != 4800 {
		t.Fatalf("tier = %+v, want prime 4800 read", tier)
	}
}

// Tier falls back to the explicit fallback with a banner when undiscoverable.
func TestDiscoverTierFallsBackWithBanner(t *testing.T) {
	c := tierClient(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprint(w, `{}`) // no tier field, no header
	})
	tier, err := c.DiscoverTier(context.Background(), "advanced")
	if err == nil {
		t.Fatal("expected a banner (non-nil error) on fallback")
	}
	if tier.Name != "advanced" || tier.Read != 300 {
		t.Fatalf("tier = %+v, want advanced fallback", tier)
	}
}

// The shared contracts schema fixture (contracts/qpu_priors.schema.json) must
// still exist for the QPU contract test — sanity: tier table covers §12.3.
func TestTierTableCoversDocs(t *testing.T) {
	for _, name := range []string{"basic", "advanced", "expert", "premier", "paragon", "prime", "prestige"} {
		if _, err := TierFromName(name); err != nil {
			t.Fatalf("tier %s missing: %v", name, err)
		}
	}
}
