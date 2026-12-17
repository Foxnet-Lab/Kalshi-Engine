package exchange

// §1 M4 write plane: V2 order endpoints with exact openapi.yaml wire fields
// (API-OPPORTUNITIES #1/#6, M2-AUD-01 parity rules). Signed POST/PUT/DELETE
// through the §12.10 governor (placement/cancel are P0 = survival class, write
// bucket), exchange_index echoed on every response (§12.1, API-OPP #6 — omitting
// it bills every shard's Write budget), and the §12.5 outcome-unknown reconcile
// protocol (never blind-retry a dispatch whose outcome is ambiguous — reconcile
// via GET instead, so a retry can never double-fill).

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// v2OrderPath is the canonical order collection path (client appends base).
const v2OrderPath = "/trade-api/v2/portfolio/orders"

// PlaceOrderRequest mirrors POST /portfolio/orders (openapi.yaml). ClientOrderID
// is REQUIRED by the exchange exactly-once key; CancelOrderOnPause is the
// order-group backstop (API-OPP #1); ExchangeIndex isolates the shard Write
// budget (API-OPP #6). Exactly one of YesPriceDollars / NoPriceDollars is set.
type PlaceOrderRequest struct {
	Ticker              string `json:"ticker"`
	ClientOrderID       string `json:"client_order_id"`
	Side                string `json:"side"`   // yes | no
	Action              string `json:"action"` // buy | sell
	CountFP             string `json:"count_fp"`
	Type                string `json:"type"` // market | limit
	YesPriceDollars     string `json:"yes_price_dollars,omitempty"`
	NoPriceDollars      string `json:"no_price_dollars,omitempty"`
	TimeInForce         string `json:"time_in_force,omitempty"` // good_until_cancelled | immediate_or_cancel
	SelfTradePrevention string `json:"self_trade_prevention_type,omitempty"`
	CancelOrderOnPause  bool   `json:"cancel_order_on_pause,omitempty"`
	ExchangeIndex       int64  `json:"exchange_index,omitempty"`
	// OrderGroup is set when the order belongs to a §12.5 order group
	// (rolling matched-contract limit enforced in the matching engine).
	OrderGroup string `json:"order_group,omitempty"`
}

// OrderGroupRequest mirrors POST /portfolio/order_groups/create (API-OPP #1):
// a rolling-window matched-contract limit enforced inside the matching engine —
// a hardware-speed backstop independent of the Go RiskState.
type OrderGroupRequest struct {
	Name          string `json:"name"`
	Type          string `json:"type"`
	MaxContracts  int64  `json:"max_contracts"`
	WindowSeconds int64  `json:"window_seconds"`
}

// ExitTriggerOrder mirrors POST /portfolio/events/orders/with_exit_trigger: a
// native TP/SL order that the matching engine resolves — replaces client-side
// DecideExit sweeps for the ticker (API-OPP #1).
type ExitTriggerOrder struct {
	Ticker              string `json:"ticker"`
	ClientOrderID       string `json:"client_order_id"`
	Side                string `json:"side"`
	Action              string `json:"action"`
	CountFP             string `json:"count_fp"`
	YesPriceDollars     string `json:"yes_price_dollars,omitempty"`
	TriggerKind         string `json:"trigger_kind"` // take_profit | stop_loss
	TriggerYesPrice     string `json:"trigger_yes_price"`
	SecondsUntilTrigger int64  `json:"seconds_until_trigger,omitempty"`
	ExchangeIndex       int64  `json:"exchange_index,omitempty"`
}

// OrderResult is the typed response every write returns. ExchangeIndex is the
// shard index ISOLATED on the response (echoed per §12.1/API-OPP #6).
type OrderResult struct {
	OrderID       string
	Ticker        string
	Side          string
	Status        string
	CountFP       string
	YesPrice      float64
	NoPrice       float64
	ExchangeIndex int64
	Raw           json.RawMessage // untouched wire body (replay/I9)
}

const (
	// OrderStatusResting / OrderStatusFilled / OrderStatusCanceled mirror the
	// openapi "order" status enum used by the reconciled read.
	OrderStatusResting  = "resting"
	OrderStatusFilled   = "filled"
	OrderStatusCanceled = "canceled"
	OrderStatusExecuted = "executed"
)

// PlaceOrder POSTs a signed order (P0/write). The client_order_id is the
// exactly-once key — callers must keep it stable across §12.5 retries.
func (c *Client) PlaceOrder(ctx context.Context, req PlaceOrderRequest) (OrderResult, error) {
	body, err := c.do(ctx, http.MethodPost, v2OrderPath, "", req)
	if err != nil {
		return OrderResult{}, err
	}
	return decodeOrder(body)
}

// CancelOrder DELETEs /portfolio/orders/{order_id}, passing the exchange_index
// on the query string so the right shard's Write bucket is billed (API-OPP #6).
func (c *Client) CancelOrder(ctx context.Context, orderID string, exchangeIndex int64) (OrderResult, error) {
	params := url.Values{}
	if exchangeIndex > 0 {
		params.Set("exchange_index", fmt.Sprintf("%d", exchangeIndex))
	}
	body, err := c.do(ctx, http.MethodDelete, v2OrderPath, orderID, nil, params)
	if err != nil {
		return OrderResult{}, err
	}
	return decodeOrder(body)
}

// AmendOrder PUTs /portfolio/orders/{order_id} — decrease/increase partial
// cancels/fills (the documented amend path). Action: "decrease" | "increase".
func (c *Client) AmendOrder(ctx context.Context, orderID, action, countFP string, exchangeIndex int64) (OrderResult, error) {
	payload := map[string]any{"action": action, "count_fp": countFP}
	if exchangeIndex > 0 {
		payload["exchange_index"] = exchangeIndex
	}
	body, err := c.do(ctx, http.MethodPut, v2OrderPath, orderID, payload)
	if err != nil {
		return OrderResult{}, err
	}
	return decodeOrder(body)
}

// CreateOrderGroup POSTs /portfolio/order_groups/create (API-OPP #1) — the
// rolling-window matched-contract backstop.
func (c *Client) CreateOrderGroup(ctx context.Context, req OrderGroupRequest) (json.RawMessage, error) {
	return c.do(ctx, http.MethodPost, "/trade-api/v2/portfolio/order_groups/create", "", req)
}

// PlaceWithExitTrigger POSTs /portfolio/events/orders/with_exit_trigger — a
// native TP/SL order resolved by the matching engine (API-OPP #1).
func (c *Client) PlaceWithExitTrigger(ctx context.Context, req ExitTriggerOrder) (OrderResult, error) {
	body, err := c.do(ctx, http.MethodPost, "/trade-api/v2/portfolio/events/orders/with_exit_trigger", "", req)
	if err != nil {
		return OrderResult{}, err
	}
	return decodeOrder(body)
}

// ReconcileOrder is the §12.5 outcome-unknown protocol: when a dispatch's
// outcome is ambiguous (timeout / connection drop after signing), NEVER retry
// the write — GET the order and converge on the exchange's actual state. The
// caller decides from Status + FillCount whether the intent is already live
// (resting/filled) or was never accepted (canceled/not_found).
func (c *Client) ReconcileOrder(ctx context.Context, orderID string) (OrderResult, error) {
	var r OrderResult
	body, _, err := c.get(ctx, P0, v2OrderPath+"/"+url.PathEscape(orderID), nil)
	if err != nil {
		return r, err
	}
	return decodeOrder(body)
}

// decodeOrder accepts both the bare order object (demo/list shape) and the
// {"order": {...}} wrapper — the wire order is identical either way (§1). The
// response-level exchange_index (top level or on the order) is echoed onto the
// result (§12.1/API-OPP #6).
func decodeOrder(body []byte) (OrderResult, error) {
	var r OrderResult
	if err := json.Unmarshal(body, &r); err != nil {
		return r, fmt.Errorf("decode order response: %w", err)
	}
	if r.OrderID == "" {
		var wrapped struct {
			Order OrderResult `json:"order"`
		}
		if err := json.Unmarshal(body, &wrapped); err != nil {
			return r, fmt.Errorf("decode order response: %w", err)
		}
		r = wrapped.Order
	}
	// Response-level shard index (top-level {"exchange_index": N}).
	var top struct {
		ExchangeIndex int64 `json:"exchange_index"`
	}
	if err := json.Unmarshal(body, &top); err == nil && top.ExchangeIndex != 0 {
		if r.ExchangeIndex == 0 {
			r.ExchangeIndex = top.ExchangeIndex
		}
	}
	_ = top
	r.Raw = append(json.RawMessage(nil), body...)
	return r, nil
}

// UnmarshalJSON keeps OrderResult wire-compatible with the openapi "order"
// object (fp/dollars strings kept as strings; prices mirrored as floats).
func (r *OrderResult) UnmarshalJSON(b []byte) error {
	var wire struct {
		OrderID         string `json:"order_id"`
		Ticker          string `json:"ticker"`
		Side            string `json:"side"`
		Status          string `json:"status"`
		CountFP         string `json:"count_fp"`
		YesPriceDollars string `json:"yes_price_dollars"`
		NoPriceDollars  string `json:"no_price_dollars"`
		ExchangeIndex   int64  `json:"exchange_index"`
	}
	if err := json.Unmarshal(b, &wire); err != nil {
		return err
	}
	r.OrderID, r.Ticker, r.Side, r.Status, r.CountFP = wire.OrderID, wire.Ticker, wire.Side, wire.Status, wire.CountFP
	r.ExchangeIndex = wire.ExchangeIndex
	if p := parseFP(wire.YesPriceDollars); p > 0 {
		r.YesPrice = p
	}
	if p := parseFP(wire.NoPriceDollars); p > 0 {
		r.NoPrice = p
	}
	r.Raw = append(json.RawMessage(nil), b...)
	return nil
}

// parseFP is the fixed-point-string parser shared with the P0 getters.
func parseFP(s string) float64 { return fpSigned(s) }

// ---------------------------------------------------------------------------
// signed write core

// do performs ONE signed non-GET request (POST/PUT/DELETE) through the
// governor (P0/write for placement + cancel, §12.10), publishing §12.8
// ratelimit telemetry per call. It shares get()'s error semantics: 401
// header_timestamp_expired → ErrClockSkew (never blind-retry), non-2xx → error.
func (c *Client) do(ctx context.Context, method, path, id string, payload any, params ...url.Values) ([]byte, error) {
	full := strings.TrimSuffix(c.cfg.BaseURL, "/") + path
	if id != "" {
		full += "/" + url.PathEscape(id)
	}
	if len(params) > 0 && len(params[0]) > 0 {
		full += "?" + params[0].Encode()
	}
	u, err := url.Parse(full)
	if err != nil {
		return nil, err
	}

	var body []byte
	if payload != nil {
		body, err = json.Marshal(payload)
		if err != nil {
			return nil, err
		}
	}

	cost := c.Cost(method, u.Path)
	var waited time.Duration
	if c.gov != nil {
		waited, err = c.gov.Acquire(ctx, P0, true, cost) // writes: P0 + write bucket
		if err != nil {
			return nil, err
		}
	}

	ts := fmt.Sprintf("%d", time.Now().UnixMilli())
	sig, err := sign(ts, method, stripQuery(u), c.priv)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, method, full, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("KALSHI-ACCESS-KEY", c.cfg.KeyID)
	req.Header.Set("KALSHI-ACCESS-SIGNATURE", sig)
	req.Header.Set("KALSHI-ACCESS-TIMESTAMP", ts)
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.hc.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	out, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	c.publishRateLimit(u.Path, resp.Header, resp.StatusCode, cost, waited)
	c.captureRLHeaders(resp.Header)

	if resp.StatusCode == http.StatusUnauthorized {
		var e struct {
			Error struct {
				Code string `json:"code"`
			} `json:"error"`
		}
		_ = json.Unmarshal(out, &e)
		if e.Error.Code == "header_timestamp_expired" {
			return nil, fmt.Errorf("%w (%s %s)", ErrClockSkew, method, path)
		}
		return nil, fmt.Errorf("%s %s: 401 %s", method, path, clip(out, 200))
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("%s %s: %d %s", method, path, resp.StatusCode, clip(out, 200))
	}
	return out, nil
}
