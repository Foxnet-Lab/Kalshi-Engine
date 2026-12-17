package exchange

// P0-governed typed portfolio getters (§12.10: survival class) with live-wire
// *_fp / *_dollars parity (AGENTS.md) — consumed by the risk ledger boot
// reconcile.

import (
	"context"
	"encoding/json"
	"net/url"
	"strconv"
	"strings"
	"time"

	"kalshi-v2/internal/risk"
)

// PositionRow is one /portfolio/positions entry (YES-leg held).
type PositionRow struct {
	Ticker    string `json:"ticker"`
	Side      string `json:"side"`
	CountFP   string `json:"count_fp"`
	EntryCost string `json:"entry_cost"` // total cost doll*ars string
	BuyBack   string `json:"buyback_cost"`
}

// OrderRow is one /portfolio/orders entry.
type OrderRow struct {
	OrderID string `json:"order_id"`
	Ticker  string `json:"ticker"`
	Status  string `json:"status"`
	CountFP string `json:"count_fp"` // remaining (unfilled) count
	Side    string `json:"side"`
	Price   string `json:"price"`
}

// FillRow is one /portfolio/fills entry.
type FillRow struct {
	TradeID string `json:"trade_id"`
	Ticker  string `json:"ticker"`
	Side    string `json:"side"`
	CountFP string `json:"count_fp"`
	Price   string `json:"price"`
	TS      string `json:"ts"`
}

// Inventory is the reconciled portfolio view.
type Inventory struct {
	Positions []PositionRow
	Orders    []OrderRow
	Fills     []FillRow
}

// Inventory implements the risk.InventorySource seam (P0 class); the
// *_fp/_dollars rows are mapped into the risk DTO.
func (c *Client) Inventory(ctx context.Context) (risk.Inventory, error) {
	var inv risk.Inventory
	positions, err := c.fetchPositions(ctx)
	if err != nil {
		return inv, err
	}
	for _, p := range positions {
		inv.Positions = append(inv.Positions, risk.Position{
			Ticker: p.Ticker, Side: p.Side, Count: p.Count(), EntryCost: p.EntryCostF(),
		})
	}
	orders, err := c.fetchOrders(ctx)
	if err != nil {
		return inv, err
	}
	for _, o := range orders {
		inv.Orders = append(inv.Orders, risk.Order{
			OrderID: o.OrderID, Ticker: o.Ticker, Side: o.Side, Status: o.Status, Remaining: o.Remaining(),
		})
	}
	fills, err := c.fetchFills(ctx)
	if err != nil {
		return inv, err
	}
	for _, f := range fills {
		inv.Fills = append(inv.Fills, risk.Fill{
			Ticker: f.Ticker, Side: f.Side, Count: f.Count(), Price: f.FillPrice(), TS: f.FillTS(),
		})
	}
	return inv, nil
}

func (c *Client) fetchPositions(ctx context.Context) ([]PositionRow, error) {
	body, err := c.AuthedGetClass(ctx, P0, "/trade-api/v2/portfolio/positions", url.Values{"limit": {"200"}})
	if err != nil {
		return nil, err
	}
	var resp struct {
		MarketPositions []PositionRow `json:"market_positions"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, err
	}
	return resp.MarketPositions, nil
}

func (c *Client) fetchOrders(ctx context.Context) ([]OrderRow, error) {
	body, err := c.AuthedGetClass(ctx, P0, "/trade-api/v2/portfolio/orders", url.Values{"limit": {"200"}})
	if err != nil {
		return nil, err
	}
	var resp struct {
		Orders []OrderRow `json:"orders"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, err
	}
	return resp.Orders, nil
}

func (c *Client) fetchFills(ctx context.Context) ([]FillRow, error) {
	body, err := c.AuthedGetClass(ctx, P0, "/trade-api/v2/portfolio/fills", url.Values{"limit": {"200"}})
	if err != nil {
		return nil, err
	}
	var resp struct {
		Fills []FillRow `json:"fills"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, err
	}
	return resp.Fills, nil
}

// Row helpers (fixed-point-string parity).
func (r PositionRow) Count() float64      { return fp(r.CountFP) }
func (r PositionRow) EntryCostF() float64 { return fpD(r.EntryCost) }
func (r OrderRow) Remaining() float64     { return fp(r.CountFP) }
func (r OrderRow) Resting() bool          { return r.Status == "resting" && fp(r.CountFP) > 0 }
func (r FillRow) Count() float64          { return fp(r.CountFP) }
func (r FillRow) FillPrice() float64      { return fpD(r.Price) }
func (r FillRow) FillTS() time.Time {
	if t, err := time.Parse(time.RFC3339, r.TS); err == nil {
		return t
	}
	return time.Time{}
}

func fp(s string) float64 {
	f, _ := strconv.ParseFloat(strings.TrimSpace(s), 64)
	if f < 0 {
		return 0
	}
	return f
}

func fpD(s string) float64 {
	f, _ := strconv.ParseFloat(strings.TrimSpace(s), 64)
	return f
}
