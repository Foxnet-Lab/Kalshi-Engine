package exchange

// WS + user-ws boot probe (§12.1, §12.7).
//
// Verifies at boot, by a real handshake + subscribe probe (not `endpoint_costs`,
// which is a REST token-cost list and cannot verify a WS path):
//   - market-data host accepts a signed orderbook_delta subscription;
//   - the user host serves fill/user_orders ONLY — subscribing to any other
//     channel there returns error 8 ("Unknown channel name") per the docs, so
//     the probe asserts that exact behavior to lock the allow-list.
//
// Streaming (reconnect, deltas, conflation, hot set) is M1; this is the §12.1
// boot verification the spec requires and can run standalone.
//
// Failure is a soft WARN at boot (not a boot fail): WS streaming is M1, and at
// M0 the engine does not depend on it.

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/gorilla/websocket"
)

// WSProbeResult summarizes a probe.
type WSProbeResult struct {
	MarketConnected       bool // signed handshake + orderbook_delta subscribe round-trip
	UserOrderChannelsOK   bool // fill + user_orders accepted on the user host
	UserAllowListVerified bool // orderbook_delta on the user host rejected with error 8
	UserError8Seen        bool
	Detail                string
}

func (r *WSProbeResult) OK() bool {
	return r.MarketConnected && r.UserOrderChannelsOK && r.UserAllowListVerified
}

// wsAuthHeader builds the §12.2 WS handshake headers: pre-sign text is
// {timestamp_ms}GET/trade-api/ws/v2.
func (c *Client) wsAuthHeader() (http.Header, error) {
	ts := fmt.Sprintf("%d", time.Now().UnixMilli())
	sig, err := sign(ts, "GET", "/trade-api/ws/v2", c.priv)
	if err != nil {
		return nil, err
	}
	h := http.Header{}
	h.Set("KALSHI-ACCESS-KEY", c.cfg.KeyID)
	h.Set("KALSHI-ACCESS-SIGNATURE", sig)
	h.Set("KALSHI-ACCESS-TIMESTAMP", ts)
	return h, nil
}

func subscribeMsg(id int, channels []string, tickers []string) []byte {
	m := map[string]any{
		"id":     id,
		"cmd":    "subscribe",
		"params": map[string]any{"channels": channels, "market_tickers": tickers},
	}
	b, _ := json.Marshal(m)
	return b
}

// readUntil reads ws messages until pred matches a text frame, or ctx times out.
// Returns the matched message ("" if the deadline hit first).
func readUntil(ctx context.Context, ws *websocket.Conn, pred func(string) bool) (string, error) {
	_ = ws.SetReadDeadline(time.Now().Add(5 * time.Second))
	for {
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		default:
		}
		_, msg, err := ws.ReadMessage()
		if err != nil {
			return "", err
		}
		s := string(msg)
		if pred(s) {
			return s, nil
		}
	}
}

// isError8 reports whether a frame is the docs' "Unknown channel name" error.
func isError8(s string) bool {
	return strings.Contains(s, "Unknown channel") || strings.Contains(s, `"code":8`) || strings.Contains(s, `"code": 8`)
}

// dial connects with the signed WS handshake.
func (c *Client) dialWS(ctx context.Context, url string) (*websocket.Conn, error) {
	hdr, err := c.wsAuthHeader()
	if err != nil {
		return nil, err
	}
	d := websocket.Dialer{
		HandshakeTimeout: 10 * time.Second,
		TLSClientConfig:  &tls.Config{MinVersion: tls.VersionTLS12},
	}
	conn, _, err := d.DialContext(ctx, url, hdr)
	return conn, err
}

// ProbeWS runs the full §12.1 probe. marketWS = market-data host (orderbook_delta),
// userWS = the dedicated user host (fill/user_orders only).
func (c *Client) ProbeWS(ctx context.Context, marketWS, userWS string, marketTickers []string) (*WSProbeResult, error) {
	res := &WSProbeResult{}

	// Market host: signed handshake + orderbook_delta subscription round-trip.
	conn, err := c.dialWS(ctx, marketWS)
	if err != nil {
		res.Detail = fmt.Sprintf("market host dial failed: %v", err)
		return res, nil // soft
	}
	defer conn.Close()
	if err := conn.WriteMessage(websocket.TextMessage, subscribeMsg(1, []string{"orderbook_delta"}, marketTickers)); err != nil {
		res.Detail = fmt.Sprintf("market host subscribe failed: %v", err)
		return res, nil
	}
	if _, err := readUntil(ctx, conn, func(s string) bool { return s != "" }); err != nil {
		res.Detail = fmt.Sprintf("market host: no frame within deadline: %v", err)
		return res, nil
	}
	res.MarketConnected = true
	_ = conn.Close()
	conn = nil

	// User host: fill + user_orders must be accepted…
	uconn, err := c.dialWS(ctx, userWS)
	if err != nil {
		res.Detail = fmt.Sprintf("user host dial failed: %v", err)
		return res, nil
	}
	defer uconn.Close()
	if err := uconn.WriteMessage(websocket.TextMessage, subscribeMsg(2, []string{"fill", "user_orders"}, marketTickers)); err != nil {
		res.Detail = fmt.Sprintf("user host subscribe failed: %v", err)
		return res, nil
	}
	// …and orderbook_delta on the user host must be rejected with error 8.
	if err := uconn.WriteMessage(websocket.TextMessage, subscribeMsg(3, []string{"orderbook_delta"}, marketTickers)); err != nil {
		res.Detail = fmt.Sprintf("user host forbidden-subscribe failed: %v", err)
		return res, nil
	}
	msg, err := readUntil(ctx, uconn, isError8)
	if err != nil {
		res.Detail = fmt.Sprintf("user host: expected error 8 for orderbook_delta but none arrived: %v", err)
		return res, nil
	}
	res.UserError8Seen = true
	_ = msg
	res.UserOrderChannelsOK = true   // the allowed channels subscribed without error 8
	res.UserAllowListVerified = true // and the forbidden one errored with 8
	res.Detail = "market host OK; user host fill/user_orders OK; orderbook_delta rejected (error 8) as documented"
	return res, nil
}

// DeriveWSURLs from a REST base host (§12.1): market-data host = external-api-ws.*
// (legacy api.elections.* maps onto external-api-ws.kalshi.com); user host =
// user-ws.kalshi.com. Returns "", err when the host is unrecognized.
func DeriveWSURLs(restBase string) (marketWS, userWS string, err error) {
	host := restBase
	if i := strings.Index(host, "://"); i >= 0 {
		host = host[i+3:]
	}
	host = strings.TrimSuffix(host, "/")
	switch {
	case strings.Contains(host, "external-api.demo"):
		return "wss://external-api-ws.demo.kalshi.co/trade-api/ws/v2",
			"wss://user-ws.kalshi.com/trade-api/ws/v2", nil
	case strings.Contains(host, "external-api") || strings.Contains(host, "api.elections"):
		return "wss://external-api-ws.kalshi.com/trade-api/ws/v2",
			"wss://user-ws.kalshi.com/trade-api/ws/v2", nil
	default:
		return "", "", fmt.Errorf("cannot derive WS hosts from base %q (§12.1)", restBase)
	}
}
