package exchange

// Regression tests for the artifact-review follow-up fixes:
// cost-template matching, unknown-kind rejection, clock-skew typed error
// (no blind retry), key-file 0600 enforcement, rate-limit header probe,
// and the M0 token governor's reserve floors.

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"kalshi-v2/internal/domain"
)

// Cost(): concrete paths must resolve to template costs, never default_cost.
func TestCostTemplateMatching(t *testing.T) {
	c := &Client{costs: map[string]int{
		"GET /trade-api/v2/portfolio/orders/{order_id}": 2,
	}, defaultCost: 10}
	if got := c.Cost("GET", "/trade-api/v2/portfolio/orders/abc-123"); got != 2 {
		t.Fatalf("concrete order path cost = %d, want 2 (template match)", got)
	}
	if got := c.Cost("GET", "/trade-api/v2/portfolio/orders/abc-123?x=1"); got != 2 {
		t.Fatalf("query must not defeat template match: got %d", got)
	}
	if got := c.Cost("GET", "/trade-api/v2/portfolio/orders"); got != 10 {
		t.Fatalf("shorter path must not match template: got %d", got)
	}
	if got := c.Cost("POST", "/trade-api/v2/portfolio/orders/abc-123"); got != 10 {
		t.Fatalf("method must match: got %d", got)
	}
}

// assertKind: an unknown kind must error, never silently check nothing.
func TestAssertKindUnknownIsError(t *testing.T) {
	if err := assertKind("strng", "x"); err == nil {
		t.Fatal("typo'd kind passed — unknown kinds must be an error")
	}
	if err := assertKind("present", 42); err != nil {
		t.Fatalf("present kind: %v", err)
	}
}

// 401 header_timestamp_expired => typed ErrClockSkew, exactly ONE request (no retry).
func TestClockSkewTypedErrorNoRetry(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = fmt.Fprint(w, `{"error":{"code":"header_timestamp_expired","message":"ts"}}`)
	}))
	t.Cleanup(srv.Close)
	c, err := New(Config{BaseURL: srv.URL, KeyID: "k", KeyFile: testKeyFile(t)})
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.authedGet(context.Background(), "/trade-api/v2/portfolio/balance", nil)
	if !errors.Is(err, ErrClockSkew) {
		t.Fatalf("err = %v, want ErrClockSkew", err)
	}
	if n := calls.Load(); n != 1 {
		t.Fatalf("requests = %d, want 1 (re-sync, never blind-retry)", n)
	}
}

// §18.5: key file must be 0600.
func TestKeyFilePermsEnforced(t *testing.T) {
	p := filepath.Join(t.TempDir(), "k.pem")
	_ = os.WriteFile(p, testKeyPEM(t), 0o600)
	_ = os.Chmod(p, 0o644) // explicit: WriteFile alone is masked by umask
	if _, err := New(Config{BaseURL: "https://x", KeyID: "k", KeyFile: p}); err == nil {
		t.Fatal("0644 key file accepted — §18.5 requires 0600")
	}
	_ = os.Chmod(p, 0o600)
	if _, err := New(Config{BaseURL: "https://x", KeyID: "k", KeyFile: p}); err != nil {
		t.Fatalf("0600 key rejected: %v", err)
	}
}

// testKeyPEM generates a throwaway Ed25519 PKCS#8 PEM.
func testKeyPEM(t *testing.T) []byte {
	t.Helper()
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
}

// testKeyFile writes a throwaway 0600 Ed25519 PKCS#8 key for client tests.
func testKeyFile(t *testing.T) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "k.pem")
	if err := os.WriteFile(p, testKeyPEM(t), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

// §12.6 rate-limit header probe: present => OK; absent => hard fail.
func TestRateLimitHeaderProbe(t *testing.T) {
	for _, tc := range []struct {
		name    string
		headers bool
		wantErr bool
	}{
		{"present", true, false},
		{"absent", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.headers {
					w.Header().Set("X-RateLimit-Limit", "60")
					w.Header().Set("X-RateLimit-Remaining", "50")
				}
				_, _ = fmt.Fprint(w, `{"balance_dollars":"5.0000"}`)
			}))
			t.Cleanup(srv.Close)
			c, err := New(Config{BaseURL: srv.URL, KeyID: "k", KeyFile: testKeyFile(t)})
			if err != nil {
				t.Fatal(err)
			}
			err = c.ValidateRateLimitHeaders(context.Background())
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr = %v", err, tc.wantErr)
			}
		})
	}
}

// Governor: P0 drains below the reserve; P2 defers at the floor; refill unblocks.
func TestGovernorReserveFloors(t *testing.T) {
	g := NewGovernor(100, 100, 1, 1) // read: 100 tok/s, capacity 100
	// P0 takes 90 of 100 — below every reserve floor.
	if _, err := g.Acquire(context.Background(), P0, false, 90); err != nil {
		t.Fatal(err)
	}
	// P2 needs 10 but must leave 40 (25%+15%) — only 10 left => defer => ctx timeout.
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := g.Acquire(ctx, P2, false, 10); err == nil {
		t.Fatal("P2 admitted below the P0+P1 reserve floor")
	}
	// P0 can still take the remaining 10 (survival never throttled by reserves).
	if _, err := g.Acquire(context.Background(), P0, false, 10); err != nil {
		t.Fatal(err)
	}
	// Refill (100/s) lifts tokens above the floor within ~0.5 s => P2 admitted.
	ctx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel2()
	if _, err := g.Acquire(ctx2, P2, false, 10); err != nil {
		t.Fatalf("P2 not admitted after refill: %v", err)
	}
}

// Telemetry: every call publishes a ratelimit event (§12.8) when wired.
type capturePub struct{ n atomic.Int32 }

func (p *capturePub) Publishf(agent string, et domain.EventType, ticker, corr string, payload any) error {
	if et == domain.EvRateLimit {
		p.n.Add(1)
	}
	return nil
}

func TestEveryCallPublishesRateLimit(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-RateLimit-Remaining", "590")
		_, _ = fmt.Fprint(w, `{"balance_dollars":"5.0000"}`)
	}))
	t.Cleanup(srv.Close)
	c, err := New(Config{BaseURL: srv.URL, KeyID: "k", KeyFile: testKeyFile(t)})
	if err != nil {
		t.Fatal(err)
	}
	pub := &capturePub{}
	c.SetPublisher(pub)
	if _, err := c.authedGet(context.Background(), "/trade-api/v2/portfolio/balance", nil); err != nil {
		t.Fatal(err)
	}
	if pub.n.Load() != 1 {
		t.Fatalf("ratelimit events = %d, want 1 (§12.8: no call is silent)", pub.n.Load())
	}
}
