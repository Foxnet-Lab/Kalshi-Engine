package exchange

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// newWSClient builds a Client whose signed dial goes to the httptest servers.
func newWSClient() *Client {
	_, priv, _ := ed25519.GenerateKey(rand.Reader)
	return &Client{
		cfg:         Config{BaseURL: "https://external-api.kalshi.com", KeyID: "test-key-id"},
		priv:        priv,
		hc:          &http.Client{},
		costs:       map[string]int{},
		defaultCost: 10,
	}
}

// marketServer is a gorilla echo that upgrades, reads ONE subscribe, replies
// with a text frame, and keeps the conn briefly open.
func marketServer(t *testing.T) *httptest.Server {
	t.Helper()
	up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
		_, _, err = conn.ReadMessage() // the subscribe
		if err != nil {
			return
		}
		_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"subscription","id":1}`))
		// Hold open briefly so the probe's readUntil sees the frame.
		time.Sleep(200 * time.Millisecond)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// userServer implements the §12.1 allow-list: fill/user_orders accepted,
// orderbook_delta rejected with error 8 ("Unknown channel name").
func userServer(t *testing.T) *httptest.Server {
	t.Helper()
	up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
		// Two subscribes arrive: (1) fill+user_orders OK, (2) orderbook_delta -> error 8.
		if _, _, err := conn.ReadMessage(); err != nil {
			return
		}
		_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"subscription","id":2}`))
		if _, _, err := conn.ReadMessage(); err != nil {
			return
		}
		_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"id":3,"success":false,"error":{"code":8,"message":"Unknown channel name"}}`))
		time.Sleep(200 * time.Millisecond)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestProbeWSMarketAndUser(t *testing.T) {
	mkt := marketServer(t)
	usr := userServer(t)
	client := newWSClient()
	wsURL := "ws" + strings.TrimPrefix(mkt.URL, "http")
	uw := "ws" + strings.TrimPrefix(usr.URL, "http")

	res, err := client.ProbeWS(context.Background(), wsURL, uw, []string{"KXT-1"})
	if err != nil {
		t.Fatalf("ProbeWS: %v", err)
	}
	if !res.OK() {
		t.Fatalf("probe not OK: %+v", res)
	}
	if !res.UserError8Seen || !res.UserAllowListVerified {
		t.Fatalf("user allow-list not verified: %+v", res)
	}
}

// The market host accepts the signed handshake: the server must have received
// KALSHI-ACCESS-* headers that verify over {ts}GET/trade-api/ws/v2.
func TestProbeWSSignedHandshakeHeaders(t *testing.T) {
	var gotKey, gotSig, gotTs string
	up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotKey = r.Header.Get("KALSHI-ACCESS-KEY")
		gotSig = r.Header.Get("KALSHI-ACCESS-SIGNATURE")
		gotTs = r.Header.Get("KALSHI-ACCESS-TIMESTAMP")
		conn, _ := up.Upgrade(w, r, nil)
		defer conn.Close()
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, _, _ = conn.ReadMessage()
		_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"subscription","id":1}`))
		time.Sleep(150 * time.Millisecond)
	}))
	t.Cleanup(srv.Close)

	client := newWSClient()
	res, err := client.ProbeWS(context.Background(), "ws"+strings.TrimPrefix(srv.URL, "http"), "ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	if !res.MarketConnected {
		t.Fatalf("market not connected: %+v", res)
	}
	if gotKey == "" || gotSig == "" || gotTs == "" {
		t.Fatal("KALSHI-ACCESS-* headers missing from WS handshake (§12.2)")
	}
	// The signature must verify over {ts}GET/trade-api/ws/v2.
	ok, err := wsSigValid(client, gotTs, gotSig)
	if err != nil || !ok {
		t.Fatalf("ws handshake signature invalid: %v", err)
	}
}

// wsSigValid re-verifies the WS handshake pre-sign text over {ts}GET/trade-api/ws/v2.
func wsSigValid(c *Client, ts, sigB64 string) (bool, error) {
	k, ok := c.priv.(ed25519.PrivateKey)
	if !ok {
		return false, fmt.Errorf("priv type %T", c.priv)
	}
	raw, err := base64.StdEncoding.DecodeString(sigB64)
	if err != nil {
		return false, err
	}
	return ed25519.Verify(k.Public().(ed25519.PublicKey), []byte(ts+"GET/trade-api/ws/v2"), raw), nil
}

func TestDeriveWSURLs(t *testing.T) {
	cases := map[string][]string{
		"https://external-api.kalshi.com":     {"wss://external-api-ws.kalshi.com/trade-api/ws/v2", "wss://user-ws.kalshi.com/trade-api/ws/v2"},
		"https://external-api.demo.kalshi.co": {"wss://external-api-ws.demo.kalshi.co/trade-api/ws/v2", "wss://user-ws.demo.kalshi.co/trade-api/ws/v2"},
		"https://api.elections.kalshi.com":    {"wss://external-api-ws.kalshi.com/trade-api/ws/v2", "wss://user-ws.kalshi.com/trade-api/ws/v2"},
	}
	for base, want := range cases {
		m, u, err := DeriveWSURLs(base)
		if err != nil {
			t.Fatalf("%s: %v", base, err)
		}
		if m != want[0] || u != want[1] {
			t.Fatalf("%s: got %s / %s", base, m, u)
		}
	}
	if _, _, err := DeriveWSURLs("https://example.org"); err == nil {
		t.Fatal("unrecognized host must error")
	}
}
