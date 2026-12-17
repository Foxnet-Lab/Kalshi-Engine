package exchange

// M4-HOTFIX-1 §2 (M4-AUD-01, API_BUG): the V2 write family lives under
// /trade-api/v2/portfolio/events/orders (CreateOrderV2 / CancelOrderV2 /
// AmendOrderV2 / DecreaseOrderV2 / CreateOrderWithExitTrigger) and
// /trade-api/v2/portfolio/order_groups/create — NEVER the legacy
// /portfolio/orders POST/PUT/DELETE, `side: "yes"|"no"`, or `count_fp`.
//
// Wire (openapi.yaml @ d57c13e):
//   - side is "bid" (buy YES / sell NO) or "ask" (sell YES / buy NO); buying
//     NO at p_no is side:"ask" at YES price = 1.00 - p_no.
//   - count is FixedPointCount, price is FixedPointDollars (YES side).
//   - time_in_force: "fill_or_kill" | "good_till_canceled" | "immediate_or_cancel".
//   - self_trade_prevention_type: "taker_at_cross" | "maker".
//   - V2 write responses (201) carry TOP-LEVEL order_id, client_order_id,
//     fill_count, remaining_count, average_fill_price, average_fee_paid, ts_ms
//     — there is NO `status`, `count_fp`, or `yes_price_dollars` on the write
//     response. Resting vs terminal is DERIVED from fill_count/remaining_count.
//   - GET /portfolio/orders/{order_id} reads fill_count_fp, remaining_count_fp,
//     initial_count_fp, book_side, outcome_side, yes_price_dollars, status.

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

// v2 order write family paths (§12.5 / openapi.yaml).
const (
	V2EventsOrdersPath = "/trade-api/v2/portfolio/events/orders"
	V2OrderGroupsPath  = "/trade-api/v2/portfolio/order_groups/create"
	v2OrdersListPath   = "/trade-api/v2/portfolio/orders"
)

// V2 order enums (openapi.yaml).
const (
	SideBid = "bid" // buy YES / sell NO
	SideAsk = "ask" // sell YES / buy NO

	TIFFillOrKill        = "fill_or_kill"
	TIFGoodTillCanceled  = "good_till_canceled"
	TIFImmediateOrCancel = "immediate_or_cancel"

	STPTakerAtCross = "taker_at_cross"
	STPMaker        = "maker"
)

// CreateOrderV2Request mirrors POST /trade-api/v2/portfolio/events/orders
// (CreateOrderV2). count = FixedPointCount, price = YES FixedPointDollars.
type CreateOrderV2Request struct {
	Ticker                  string `json:"ticker"`
	Side                    string `json:"side"`                       // "bid"|"ask" — NEVER "yes"/"no"
	Count                   string `json:"count"`                      // FixedPointCount
	Price                   string `json:"price"`                      // YES FixedPointDollars
	TimeInForce             string `json:"time_in_force"`              // required
	SelfTradePreventionType string `json:"self_trade_prevention_type"` // required: taker_at_cross|maker
	ClientOrderID           string `json:"client_order_id,omitempty"`  // exactly-once key (§12.5 reconcile)
	OrderGroupID            string `json:"order_group_id,omitempty"`   // NOT order_group
	PostOnly                bool   `json:"post_only,omitempty"`
	ReduceOnly              bool   `json:"reduce_only,omitempty"` // valid ONLY with immediate_or_cancel
	CancelOrderOnPause      bool   `json:"cancel_order_on_pause,omitempty"`
	ExchangeIndex           int64  `json:"exchange_index,omitempty"`
}

// Validate rejects legacy/illegal payloads BEFORE any wire call (M4-AUD-01):
// side must be bid|ask, count/price present, TIF + STP required, reduce_only
// only with immediate_or_cancel.
func (r CreateOrderV2Request) Validate() error {
	if r.Side != SideBid && r.Side != SideAsk {
		return fmt.Errorf("side must be %q or %q (legacy yes/no rejected)", SideBid, SideAsk)
	}
	if strings.TrimSpace(r.Ticker) == "" {
		return fmt.Errorf("ticker required")
	}
	if strings.TrimSpace(r.Count) == "" || parseFPSafe(r.Count) <= 0 {
		return fmt.Errorf("count (FixedPointCount) required and > 0")
	}
	if strings.TrimSpace(r.Price) == "" {
		return fmt.Errorf("price (YES FixedPointDollars) required")
	}
	switch r.TimeInForce {
	case TIFFillOrKill, TIFGoodTillCanceled, TIFImmediateOrCancel:
	default:
		return fmt.Errorf("time_in_force required: fill_or_kill|good_till_canceled|immediate_or_cancel (got %q)", r.TimeInForce)
	}
	switch r.SelfTradePreventionType {
	case STPTakerAtCross, STPMaker:
	default:
		return fmt.Errorf("self_trade_prevention_type required: taker_at_cross|maker (got %q)", r.SelfTradePreventionType)
	}
	if r.ReduceOnly && r.TimeInForce != TIFImmediateOrCancel {
		return fmt.Errorf("reduce_only is valid ONLY with immediate_or_cancel")
	}
	return nil
}

// OrderGroupV2Request mirrors POST /trade-api/v2/portfolio/order_groups/create
// (M4H1-AUD-01: no `name` field on the wire).
type OrderGroupV2Request struct {
	ContractsLimit   int64  `json:"contracts_limit,omitempty"`
	ContractsLimitFP string `json:"contracts_limit_fp,omitempty"`
	Subaccount       int64  `json:"subaccount,omitempty"`
	ExchangeIndex    int64  `json:"exchange_index,omitempty"`
}

// OrderGroupV2Response is the 201 create-group reply.
type OrderGroupV2Response struct {
	OrderGroupID  string `json:"order_group_id"`
	Subaccount    int64  `json:"subaccount"`
	ExchangeIndex int64  `json:"exchange_index"`
}

// ExitTriggerV2 nests the native TP/SL (CreateOrderWithExitTrigger).
type ExitTriggerV2 struct {
	TakeProfitPrice string `json:"take_profit_price,omitempty"`
	StopLossPrice   string `json:"stop_loss_price,omitempty"`
	Slippage        string `json:"slippage,omitempty"`
}

// AmendOrderV2Request mirrors POST .../events/orders/{order_id}/amend.
// ExpirationTime is a *int64 Unix epoch SECONDS (omitempty): an explicit 0
// REMOVES expiry, nil omits the field (M4H1-AUD-01).
type AmendOrderV2Request struct {
	Ticker               string `json:"ticker"`
	Side                 string `json:"side"` // "bid"|"ask"
	Count                string `json:"count"`
	Price                string `json:"price,omitempty"`
	ClientOrderID        string `json:"client_order_id,omitempty"`
	UpdatedClientOrderID string `json:"updated_client_order_id,omitempty"`
	ExpirationTime       *int64 `json:"expiration_time,omitempty"`
	ExchangeIndex        int64  `json:"exchange_index,omitempty"`
}

// DecreaseOrderV2Request mirrors POST .../events/orders/{order_id}/decrease.
type DecreaseOrderV2Request struct {
	ReduceBy      string `json:"reduce_by,omitempty"`
	ReduceTo      string `json:"reduce_to,omitempty"`
	ExchangeIndex int64  `json:"exchange_index,omitempty"`
	MarketTicker  string `json:"market_ticker,omitempty"`
}

// CancelOrderV2Params are the DELETE query parameters (M4H1-AUD-01: the V2
// delete only accepts exchange_index + market_ticker — NOT subaccount).
type CancelOrderV2Params struct {
	ExchangeIndex int64
	MarketTicker  string
}

// CreateOrderV2Response is the 201 write reply: TOP-LEVEL fields only. No
// `status`, `count_fp`, or `yes_price_dollars` exist on the V2 write wire.
type CreateOrderV2Response struct {
	OrderID          string `json:"order_id"`
	ClientOrderID    string `json:"client_order_id"`
	FillCount        string `json:"fill_count"`         // FixedPointCount
	RemainingCount   string `json:"remaining_count"`    // FixedPointCount
	AverageFillPrice string `json:"average_fill_price"` // FixedPointDollars
	AverageFeePaid   string `json:"average_fee_paid"`   // FixedPointDollars
	TSMS             int64  `json:"ts_ms"`
}

// CancelOrderV2Response is the DELETE reply.
type CancelOrderV2Response struct {
	OrderID       string `json:"order_id"`
	ClientOrderID string `json:"client_order_id"`
	ReducedBy     string `json:"reduced_by"` // FixedPointCount
	TSMS          int64  `json:"ts_ms"`
}

// AmendOrderV2Response is the POST .../amend reply (M4H1-AUD-01): nullable
// remaining_count/fill_count + averages — NO reduced_by.
type AmendOrderV2Response struct {
	OrderID          string `json:"order_id"`
	ClientOrderID    string `json:"client_order_id"`
	RemainingCount   string `json:"remaining_count"`    // nullable FixedPointCount
	FillCount        string `json:"fill_count"`         // nullable FixedPointCount
	AverageFillPrice string `json:"average_fill_price"` // FixedPointDollars
	AverageFeePaid   string `json:"average_fee_paid"`   // FixedPointDollars
	TSMS             int64  `json:"ts_ms"`
}

// DecreaseOrderV2Response is the POST .../decrease reply (M4H1-AUD-01):
// required remaining_count — NO reduced_by.
type DecreaseOrderV2Response struct {
	OrderID        string `json:"order_id"`
	ClientOrderID  string `json:"client_order_id"`
	RemainingCount string `json:"remaining_count"` // required FixedPointCount
	TSMS           int64  `json:"ts_ms"`
}

// OrderResult is the typed outcome the gateway consumes. FillCount/
// RemainingCount come from the V2 write response (or the read shapes on the
// reconcile path); Status/BookSide/OutcomeSide/YesPrice are only populated on
// GET reads of /portfolio/orders.
type OrderResult struct {
	OrderID          string
	ClientOrderID    string
	Side             string // echoed bid/ask from writes; outcome side on reads
	FillCount        float64
	RemainingCount   float64
	InitialCount     float64
	AverageFillPrice float64
	AverageFeePaid   float64
	Status           string  // reads only: resting|executed|canceled|...
	BookSide         string  // reads only: bid|ask
	OutcomeSide      string  // reads only: yes|no
	YesPrice         float64 // reads only: yes_price_dollars
	TakerFillCost    float64 // reads only: taker_fill_cost_dollars
	MakerFillCost    float64 // reads only: maker_fill_cost_dollars
	ExchangeIndex    int64
	ReducedBy        float64
	TSMS             int64
	Raw              json.RawMessage
}

// FillVWAP is the reconciled fill price (M4H1-AUD-01): (taker + maker fill
// cost) / fill_count when filled, else the yes_price_dollars fallback — so
// EvOrderPlaced.Price is never 0 on a reconciled order.
func (r OrderResult) FillVWAP() float64 {
	if r.FillCount > 0 {
		if vwap := (r.TakerFillCost + r.MakerFillCost) / r.FillCount; vwap > 0 {
			return vwap
		}
	}
	return r.YesPrice
}

// Filled reports any filled quantity (V2 201 derived state).
func (r OrderResult) Filled() bool { return r.FillCount > 0 }

// Resting reports a still-open remainder after the write.
func (r OrderResult) Resting() bool { return r.RemainingCount > 0 }

// Executed reports the order fully consumed (filled with zero remaining).
func (r OrderResult) Executed() bool { return r.FillCount > 0 && r.RemainingCount == 0 }

// PlaceOrder POSTs CreateOrderV2. The client_order_id field on the response is
// exactly-once; V2 writes echo it back.
func (c *Client) PlaceOrder(ctx context.Context, req CreateOrderV2Request) (OrderResult, error) {
	if err := req.Validate(); err != nil {
		return OrderResult{}, err
	}
	body, err := c.do(ctx, http.MethodPost, V2EventsOrdersPath, "", req)
	if err != nil {
		return OrderResult{}, err
	}
	var v2 CreateOrderV2Response
	if err := json.Unmarshal(body, &v2); err != nil {
		return OrderResult{}, fmt.Errorf("decode create-order response: %w", err)
	}
	return orderResultFromV2(v2, body), nil
}

// CancelOrder DELETEs .../events/orders/{order_id} with the shard + market
// query params (V2 accepts exchange_index + market_ticker ONLY).
func (c *Client) CancelOrder(ctx context.Context, orderID string, p CancelOrderV2Params) (CancelOrderV2Response, error) {
	params := url.Values{}
	if p.ExchangeIndex > 0 {
		params.Set("exchange_index", fmt.Sprintf("%d", p.ExchangeIndex))
	}
	if p.MarketTicker != "" {
		params.Set("market_ticker", p.MarketTicker)
	}
	body, err := c.do(ctx, http.MethodDelete, V2EventsOrdersPath, orderID, nil, params)
	if err != nil {
		return CancelOrderV2Response{}, err
	}
	var r CancelOrderV2Response
	if err := json.Unmarshal(body, &r); err != nil {
		return r, fmt.Errorf("decode cancel response: %w", err)
	}
	return r, nil
}

// AmendOrder POSTs .../events/orders/{order_id}/amend (replaces the legacy PUT).
func (c *Client) AmendOrder(ctx context.Context, orderID string, req AmendOrderV2Request) (AmendOrderV2Response, error) {
	body, err := c.do(ctx, http.MethodPost, V2EventsOrdersPath+"/"+url.PathEscape(orderID)+"/amend", "", req)
	if err != nil {
		return AmendOrderV2Response{}, err
	}
	var r AmendOrderV2Response
	if err := json.Unmarshal(body, &r); err != nil {
		return r, fmt.Errorf("decode amend response: %w", err)
	}
	return r, nil
}

// DecreaseOrder POSTs .../events/orders/{order_id}/decrease.
func (c *Client) DecreaseOrder(ctx context.Context, orderID string, req DecreaseOrderV2Request) (DecreaseOrderV2Response, error) {
	body, err := c.do(ctx, http.MethodPost, V2EventsOrdersPath+"/"+url.PathEscape(orderID)+"/decrease", "", req)
	if err != nil {
		return DecreaseOrderV2Response{}, err
	}
	var r DecreaseOrderV2Response
	if err := json.Unmarshal(body, &r); err != nil {
		return r, fmt.Errorf("decode decrease response: %w", err)
	}
	return r, nil
}

// CreateOrderGroup POSTs /trade-api/v2/portfolio/order_groups/create — the
// rolling matched-contract backstop (API-OPP #1).
func (c *Client) CreateOrderGroup(ctx context.Context, req OrderGroupV2Request) (OrderGroupV2Response, error) {
	body, err := c.do(ctx, http.MethodPost, V2OrderGroupsPath, "", req)
	if err != nil {
		return OrderGroupV2Response{}, err
	}
	var r OrderGroupV2Response
	if err := json.Unmarshal(body, &r); err != nil {
		return r, fmt.Errorf("decode order-group response: %w", err)
	}
	return r, nil
}

// PlaceWithExitTrigger POSTs CreateOrderWithExitTrigger: the order request
// embedded with a nested exit_trigger (native TP/SL — API-OPP #1).
type createWithExitTriggerBody struct {
	CreateOrderV2Request
	ExitTrigger ExitTriggerV2 `json:"exit_trigger"`
}

// PlaceWithExitTrigger places an order with a native exchange TP/SL trigger.
func (c *Client) PlaceWithExitTrigger(ctx context.Context, req CreateOrderV2Request, trig ExitTriggerV2) (OrderResult, error) {
	if err := req.Validate(); err != nil {
		return OrderResult{}, err
	}
	body, err := c.do(ctx, http.MethodPost, V2EventsOrdersPath+"/with_exit_trigger", "", createWithExitTriggerBody{
		CreateOrderV2Request: req, ExitTrigger: trig,
	})
	if err != nil {
		return OrderResult{}, err
	}
	var v2 CreateOrderV2Response
	if err := json.Unmarshal(body, &v2); err != nil {
		return OrderResult{}, fmt.Errorf("decode exit-trigger response: %w", err)
	}
	return orderResultFromV2(v2, body), nil
}

// orderResultFromV2 maps the 201 write reply into the shared result.
func orderResultFromV2(v2 CreateOrderV2Response, raw []byte) OrderResult {
	return OrderResult{
		OrderID: v2.OrderID, ClientOrderID: v2.ClientOrderID,
		FillCount:        parseFPSafe(v2.FillCount),
		RemainingCount:   parseFPSafe(v2.RemainingCount),
		AverageFillPrice: parseFPSafe(v2.AverageFillPrice),
		AverageFeePaid:   parseFPSafe(v2.AverageFeePaid),
		TSMS:             v2.TSMS,
		Raw:              append(json.RawMessage(nil), raw...),
	}
}

// orderRow is the /portfolio/orders list/get row (read shape). M4H1-AUD-01:
// exchange_index + taker/maker_fill_cost_dollars feed the reconciled fill
// VWAP so EvOrderPlaced never emits Price = 0.
type orderRow struct {
	OrderID              string `json:"order_id"`
	ClientOrderID        string `json:"client_order_id"`
	Ticker               string `json:"ticker"`
	Side                 string `json:"side"`
	Status               string `json:"status"`
	BookSide             string `json:"book_side"`
	OutcomeSide          string `json:"outcome_side"`
	InitialCountFP       string `json:"initial_count_fp"`
	FillCountFP          string `json:"fill_count_fp"`
	RemainingCountFP     string `json:"remaining_count_fp"`
	YesPriceDollars      string `json:"yes_price_dollars"`
	NoPriceDollars       string `json:"no_price_dollars,omitempty"`
	TakerFillCostDollars string `json:"taker_fill_cost_dollars"`
	MakerFillCostDollars string `json:"maker_fill_cost_dollars"`
	ExchangeIndex        int64  `json:"exchange_index"`
}

func orderRowToResult(r orderRow) OrderResult {
	return OrderResult{
		OrderID: r.OrderID, ClientOrderID: r.ClientOrderID, Side: r.Side,
		Status: r.Status, BookSide: r.BookSide, OutcomeSide: r.OutcomeSide,
		InitialCount:   parseFPSafe(r.InitialCountFP),
		FillCount:      parseFPSafe(r.FillCountFP),
		RemainingCount: parseFPSafe(r.RemainingCountFP),
		YesPrice:       parseFPSafe(r.YesPriceDollars),
		ExchangeIndex:  r.ExchangeIndex,
		TakerFillCost:  parseFPSafe(r.TakerFillCostDollars),
		MakerFillCost:  parseFPSafe(r.MakerFillCostDollars),
	}
}

// ReconcileOrder resolves a KNOWN order UUID via
// GET /portfolio/orders/{order_id} — used only when the server actually
// returned an order_id (§12.5).
func (c *Client) ReconcileOrder(ctx context.Context, orderID string) (OrderResult, error) {
	body, _, err := c.get(ctx, P0, v2OrdersListPath+"/"+url.PathEscape(orderID), nil)
	if err != nil {
		return OrderResult{}, err
	}
	// The single-order GET may wrap the row in {"order": {...}}.
	var row orderRow
	if err := json.Unmarshal(body, &row); err != nil || row.OrderID == "" {
		var wrapped struct {
			Order orderRow `json:"order"`
		}
		if err := json.Unmarshal(body, &wrapped); err != nil || wrapped.Order.OrderID == "" {
			return OrderResult{}, fmt.Errorf("decode order %s: %w", orderID, err)
		}
		row = wrapped.Order
	}
	res := orderRowToResult(row)
	res.Raw = append(json.RawMessage(nil), body...)
	return res, nil
}

// ReconcileByClientOrderID is the §12.5 outcome-unknown protocol when the
// server order_id was NOT received (connection dropped before the 201 body):
// GET /portfolio/orders?ticker=<ticker> (paginating the cursor), match
// order.client_order_id, and return the landed order. NEVER GET
// /portfolio/orders/{client_order_id} — the list endpoint is authoritative.
func (c *Client) ReconcileByClientOrderID(ctx context.Context, ticker, clientOrderID string) (OrderResult, error) {
	cursor := ""
	for {
		params := url.Values{"limit": {"200"}}
		if ticker != "" {
			params.Set("ticker", ticker)
		}
		if cursor != "" {
			params.Set("cursor", cursor)
		}
		body, err := c.AuthedGetClass(ctx, P0, v2OrdersListPath, params)
		if err != nil {
			return OrderResult{}, err
		}
		var page struct {
			Orders []orderRow `json:"orders"`
			Cursor string     `json:"cursor"`
		}
		if err := json.Unmarshal(body, &page); err != nil {
			return OrderResult{}, fmt.Errorf("decode orders list: %w", err)
		}
		for _, o := range page.Orders {
			if o.ClientOrderID == clientOrderID {
				res := orderRowToResult(o)
				res.Raw = append(json.RawMessage(nil), body...)
				return res, nil
			}
		}
		if page.Cursor == "" || len(page.Orders) == 0 {
			break
		}
		cursor = page.Cursor
	}
	return OrderResult{}, fmt.Errorf("order %s not found on %s (ticker %s)", clientOrderID, v2OrdersListPath, ticker)
}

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

// parseFPSafe mirrors fpSigned (fixed-point string -> float64).
func parseFPSafe(s string) float64 { return fpSigned(s) }
