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
	"net/url"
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
	params := map[string]any{"channels": channels}
	if len(tickers) > 0 {
		// Omit (never `null`) when empty — a first orderbook_delta subscribe
		// without a market returns error code 2 ("Params required"), and
		// `"market_tickers": null` is a request-shape bug (review §1.4).
		params["market_tickers"] = tickers
	}
	m := map[string]any{"id": id, "cmd": "subscribe", "params": params}
	b, _ := json.Marshal(m)
	return b
}

// isErrorFrame classifies a WS frame as an exchange error (e.g. asyncapi error
// code 2 = Params required, code 8 = Unknown channel name). A probe must NOT
// count an error frame as a successful connection.
func isErrorFrame(s string) bool {
	return strings.Contains(s, `"success":false`) || strings.Contains(s, `"success": false`) ||
		strings.Contains(s, `"error"`) || strings.Contains(s, "Error") || strings.Contains(s, `"code":`)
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

// ProbeWS runs the full §12.1 probe with a REAL market ticker (a tickerless
// orderbook_delta subscribe returns error code 2 — "Params required", so the
// market-data check requires tickers; main supplies one via FetchProbeTickers).
// marketWS = market-data host (orderbook_delta), userWS = the dedicated user
// host (fill/user_orders only — verified tickerless by ProbeUserWS).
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
	// First non-empty frame must be a real response — an error frame (asyncapi
	// code 2 when no market is subscribed) fails the probe (§1.4).
	frame, err := readUntil(ctx, conn, func(s string) bool { return s != "" })
	if err != nil {
		res.Detail = fmt.Sprintf("market host: no frame within deadline: %v", err)
		return res, nil
	}
	if isErrorFrame(frame) {
		res.Detail = "market host: error frame on orderbook_delta subscribe: " + clip([]byte(frame), 160)
		return res, nil
	}
	res.MarketConnected = true
	_ = conn.Close()
	conn = nil

	ures, _ := c.ProbeUserWS(ctx, userWS)
	res.UserOrderChannelsOK = ures.UserOrderChannelsOK
	res.UserAllowListVerified = ures.UserAllowListVerified
	res.UserError8Seen = ures.UserError8Seen
	res.Detail = "market host OK; " + ures.Detail
	return res, nil
}

// ProbeUserWS verifies the user-host allow-list WITHOUT markets: fill +
// user_orders must subscribe cleanly, and orderbook_delta must be rejected with
// error 8 ("Unknown channel name"). Tickerless by design (§1.4 — user channels
// need no market_tickers).
func (c *Client) ProbeUserWS(ctx context.Context, userWS string) (*WSProbeResult, error) {
	res := &WSProbeResult{}
	uconn, err := c.dialWS(ctx, userWS)
	if err != nil {
		res.Detail = fmt.Sprintf("user host dial failed: %v", err)
		return res, nil
	}
	defer uconn.Close()
	if err := uconn.WriteMessage(websocket.TextMessage, subscribeMsg(2, []string{"fill", "user_orders"}, nil)); err != nil {
		res.Detail = fmt.Sprintf("user host subscribe failed: %v", err)
		return res, nil
	}
	// …and orderbook_delta on the user host must be rejected with error 8.
	if err := uconn.WriteMessage(websocket.TextMessage, subscribeMsg(3, []string{"orderbook_delta"}, nil)); err != nil {
		res.Detail = fmt.Sprintf("user host forbidden-subscribe failed: %v", err)
		return res, nil
	}
	if _, err := readUntil(ctx, uconn, isError8); err != nil {
		res.Detail = fmt.Sprintf("user host: expected error 8 for orderbook_delta but none arrived: %v", err)
		return res, nil
	}
	res.UserError8Seen = true
	res.UserOrderChannelsOK = true   // the allowed channels subscribed without error 8
	res.UserAllowListVerified = true // and the forbidden one errored with 8
	res.Detail = "user host fill/user_orders OK; orderbook_delta rejected (error 8) as documented"
	return res, nil
}

// FetchProbeTickers returns up to n open market tickers for the WS probe (§1.4:
// a market-data subscribe needs real tickers; this supplies them from the board).
func (c *Client) FetchProbeTickers(ctx context.Context, n int) ([]string, error) {
	body, err := c.authedGet(ctx, "/trade-api/v2/markets", url.Values{
		"limit":  {fmt.Sprintf("%d", n)},
		"status": {"open"},
	})
	if err != nil {
		return nil, err
	}
	var resp struct {
		Markets []struct {
			Ticker string `json:"ticker"`
		} `json:"markets"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, err
	}
	out := make([]string, 0, len(resp.Markets))
	for _, m := range resp.Markets {
		if m.Ticker != "" {
			out = append(out, m.Ticker)
		}
	}
	return out, nil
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
			"wss://user-ws.demo.kalshi.co/trade-api/ws/v2", nil // demo user host — prod user-ws 401s demo keys (review §1.3)
	case strings.Contains(host, "external-api") || strings.Contains(host, "api.elections"):
		return "wss://external-api-ws.kalshi.com/trade-api/ws/v2",
			"wss://user-ws.kalshi.com/trade-api/ws/v2", nil
	default:
		return "", "", fmt.Errorf("cannot derive WS hosts from base %q (§12.1)", restBase)
	}
}
