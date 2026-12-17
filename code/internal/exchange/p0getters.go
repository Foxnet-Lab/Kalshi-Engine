package exchange

// P0-governed typed portfolio getters (§12.10: survival class) with exact
// openapi.yaml wire fields + cursor paging (M3-AUD-01): positions carry signed
// position_fp + market_exposure_dollars + total_traded_dollars; orders carry
// remaining_count_fp + yes/no_price_dollars; fills carry int64 ts + created_time.

import (
	"context"
	"encoding/json"
	"net/url"
	"strconv"
	"strings"
	"time"

	"kalshi-v2/internal/risk"
)

// PositionRow is one /portfolio/positions entry (exact wire fields).
type PositionRow struct {
	Ticker                  string `json:"ticker"`
	Side                    string `json:"side"`
	PositionFP              string `json:"position_fp"` // SIGNED (negative = short/NO side exposure)
	MarketExposureDollars   string `json:"market_exposure_dollars"`
	TotalTradedDollars      string `json:"total_traded_dollars"`
	EntryCost               string `json:"entry_cost"`
	EntryCostDollars        string `json:"entry_cost_dollars"`
	ChangeInPositionDollars string `json:"change_in_position_dollars"`
}

// OrderRow is one /portfolio/orders entry.
type OrderRow struct {
	OrderID          string `json:"order_id"`
	Ticker           string `json:"ticker"`
	Status           string `json:"status"`
	Side             string `json:"side"`
	CountFP          string `json:"count_fp"`
	RemainingCountFP string `json:"remaining_count_fp"`
	YesPriceDollars  string `json:"yes_price_dollars"`
	NoPriceDollars   string `json:"no_price_dollars"`
}

// FillRow is one /portfolio/fills entry — created_time is an RFC3339 string
// (preferred); ts is a LEGACY int64 unix timestamp kept as a fallback only
// (M3H1-AUD-01).
type FillRow struct {
	TradeID         string `json:"trade_id"`
	OrderID         string `json:"order_id"`
	Ticker          string `json:"ticker"`
	Side            string `json:"side"`
	Count           string `json:"count"`
	CountFP         string `json:"count_fp"`
	YesPriceDollars string `json:"yes_price_dollars"`
	NoPriceDollars  string `json:"no_price_dollars"`
	TS              int64  `json:"ts"`
	CreatedTime     string `json:"created_time"`
	IsTaker         bool   `json:"is_taker"`
}

// Inventory implements the risk.InventorySource seam (P0 class); the wire rows
// are mapped into the risk DTO.
func (c *Client) Inventory(ctx context.Context) (risk.Inventory, error) {
	var inv risk.Inventory
	positions, err := c.fetchPositions(ctx)
	if err != nil {
		return inv, err
	}
	for _, p := range positions {
		inv.Positions = append(inv.Positions, risk.Position{
			Ticker: p.Ticker, Side: p.Side, Count: p.Position(),
			// Cost basis of the REMAINING position = market_exposure_dollars
			// (total_traded_dollars is cumulative lifetime traded, NOT the
			// remaining position's basis — M3H1-AUD-02).
			EntryCost: p.Exposure(), ExposureDollars: p.Exposure(),
		})
	}
	orders, err := c.fetchOrders(ctx)
	if err != nil {
		return inv, err
	}
	for _, o := range orders {
		inv.Orders = append(inv.Orders, risk.Order{
			OrderID: o.OrderID, Ticker: o.Ticker, Side: o.Side, Status: o.Status,
			Remaining: o.Remaining(), RestingPrice: o.RestingPrice(),
		})
	}
	fills, err := c.fetchFills(ctx)
	if err != nil {
		return inv, err
	}
	for _, f := range fills {
		inv.Fills = append(inv.Fills, risk.Fill{
			Ticker: f.Ticker, Side: f.Side, Count: f.CountF(), Price: f.Price(),
			TS: f.TSUTC(),
		})
	}
	return inv, nil
}

func (c *Client) fetchPositions(ctx context.Context) ([]PositionRow, error) {
	var out []PositionRow
	cursor := ""
	for {
		params := url.Values{"limit": {"200"}}
		if cursor != "" {
			params.Set("cursor", cursor)
		}
		body, err := c.AuthedGetClass(ctx, P0, "/trade-api/v2/portfolio/positions", params)
		if err != nil {
			return out, err
		}
		var resp struct {
			MarketPositions []PositionRow `json:"market_positions"`
			Cursor          string        `json:"cursor"`
		}
		if err := json.Unmarshal(body, &resp); err != nil {
			return out, err
		}
		out = append(out, resp.MarketPositions...)
		if resp.Cursor == "" || len(resp.MarketPositions) == 0 {
			break
		}
		cursor = resp.Cursor
	}
	return out, nil
}

func (c *Client) fetchOrders(ctx context.Context) ([]OrderRow, error) {
	var out []OrderRow
	cursor := ""
	for {
		params := url.Values{"limit": {"200"}}
		if cursor != "" {
			params.Set("cursor", cursor)
		}
		body, err := c.AuthedGetClass(ctx, P0, "/trade-api/v2/portfolio/orders", params)
		if err != nil {
			return out, err
		}
		var resp struct {
			Orders []OrderRow `json:"orders"`
			Cursor string     `json:"cursor"`
		}
		if err := json.Unmarshal(body, &resp); err != nil {
			return out, err
		}
		out = append(out, resp.Orders...)
		if resp.Cursor == "" || len(resp.Orders) == 0 {
			break
		}
		cursor = resp.Cursor
	}
	return out, nil
}

func (c *Client) fetchFills(ctx context.Context) ([]FillRow, error) {
	var out []FillRow
	cursor := ""
	for {
		params := url.Values{"limit": {"200"}}
		if cursor != "" {
			params.Set("cursor", cursor)
		}
		body, err := c.AuthedGetClass(ctx, P0, "/trade-api/v2/portfolio/fills", params)
		if err != nil {
			return out, err
		}
		var resp struct {
			Fills  []FillRow `json:"fills"`
			Cursor string    `json:"cursor"`
		}
		if err := json.Unmarshal(body, &resp); err != nil {
			return out, err
		}
		out = append(out, resp.Fills...)
		if resp.Cursor == "" || len(resp.Fills) == 0 {
			break
		}
		cursor = resp.Cursor
	}
	return out, nil
}

// Row helpers (fixed-point-string parity; position_fp is SIGNED).
func (r PositionRow) Position() float64 { return fpSigned(r.PositionFP) }
func (r PositionRow) Exposure() float64 { return fpD(r.MarketExposureDollars) }
func (o OrderRow) Remaining() float64   { return fpSigned(o.RemainingCountFP) }
func (o OrderRow) RestingPrice() float64 {
	if p := fpD(o.YesPriceDollars); p > 0 {
		return p
	}
	return 1 - fpD(o.NoPriceDollars)
}
func (f FillRow) CountF() float64 { return fpSigned(f.CountFP) }
func (f FillRow) Price() float64 {
	if p := fpD(f.YesPriceDollars); p > 0 {
		return p
	}
	return 1 - fpD(f.NoPriceDollars)
}
func (f FillRow) TSUTC() time.Time {
	// created_time is the authoritative RFC3339 RFC3339Nano wire field.
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339} {
		if t, err := time.Parse(layout, strings.TrimSpace(f.CreatedTime)); err == nil {
			return t.UTC()
		}
	}
	// Legacy fallback: ts as int64, normalized by magnitude — < 1e11 is
	// unix SECONDS, >= 1e11 is unix MILLIS (M3H1-AUD-01).
	if f.TS != 0 {
		if f.TS >= 1e11 {
			return time.UnixMilli(f.TS).UTC()
		}
		return time.Unix(f.TS, 0).UTC()
	}
	return time.Time{}
}

func fpSigned(s string) float64 {
	f, _ := strconv.ParseFloat(strings.TrimSpace(s), 64)
	return f
}

func fpD(s string) float64 {
	f, _ := strconv.ParseFloat(strings.TrimSpace(s), 64)
	return f
}
