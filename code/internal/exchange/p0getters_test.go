package exchange

// M3-AUD-01: /portfolio/* live-wire parity — verbatim openapi.yaml fixtures
// (signed position_fp, resting order with remaining_count_fp +
// yes_price_dollars, int64 ts fills) map into the risk.Inventory DTO, and the
// cursor is followed until empty (never stops at limit=200).

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"kalshi-v2/internal/risk"
)

func TestInventoryWireParity(t *testing.T) {
	cl := fixtureClient(t, map[string]string{
		"/trade-api/v2/portfolio/positions": "p0_positions.json",
		"/trade-api/v2/portfolio/orders":    "p0_orders.json",
		"/trade-api/v2/portfolio/fills":     "p0_fills.json",
	})
	var inv risk.Inventory
	var err error
	inv, err = cl.Inventory(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	// Signed position: position_fp "-2.00" -> Count -2, exposure dollars from
	// market_exposure_dollars, and EntryCost = the REMAINING position's cost
	// basis (market_exposure_dollars 1.98 — never total_traded_dollars).
	if len(inv.Positions) != 1 {
		t.Fatalf("positions = %d", len(inv.Positions))
	}
	p := inv.Positions[0]
	if p.Ticker != "KXNFLSPREAD-26DEC13NOCAR-CAR6" || p.Count != -2 {
		t.Fatalf("position = %+v (want signed count -2)", p)
	}
	if p.ExposureDollars != 1.98 {
		t.Fatalf("exposure dollars = %v, want 1.98", p.ExposureDollars)
	}
	if p.EntryCost != 1.98 {
		t.Fatalf("entry cost = %v, want 1.98 (market_exposure_dollars, not total_traded_dollars 3.16)", p.EntryCost)
	}
	// Resting order: remaining_count_fp 3.00, yes_price_dollars 0.62.
	if len(inv.Orders) != 1 {
		t.Fatalf("orders = %d", len(inv.Orders))
	}
	o := inv.Orders[0]
	if o.Status != "resting" || o.Remaining != 3 {
		t.Fatalf("order = %+v", o)
	}
	if o.RestingPrice != 0.62 {
		t.Fatalf("resting price = %v, want 0.62 (yes_price_dollars)", o.RestingPrice)
	}
	// Fill: count_fp 2.00, yes_price_dollars 0.50, created_time is the
	// authoritative RFC3339Nano field.
	if len(inv.Fills) != 1 {
		t.Fatalf("fills = %d", len(inv.Fills))
	}
	f := inv.Fills[0]
	if f.Count != 2 || f.Price != 0.5 {
		t.Fatalf("fill = %+v", f)
	}
	if want, _ := time.Parse(time.RFC3339Nano, "2026-12-15T13:36:00.123456Z"); !f.TS.Equal(want) {
		t.Fatalf("fill ts = %v, want %v (created_time RFC3339Nano)", f.TS, want)
	}
}

func TestFillLegacyTSParsing(t *testing.T) {
	type c struct {
		row  FillRow
		want time.Time
	}
	now := time.Date(2025, 12, 15, 13, 36, 0, 0, time.UTC)
	cases := []c{
		// created_time wins even when ts is present.
		{FillRow{CreatedTime: "2025-12-15T13:36:00Z", TS: 999999999}, now},
		// Legacy seconds (< 1e11).
		{FillRow{TS: 1765805760}, now},
		// Legacy millis (>= 1e11).
		{FillRow{TS: 1765805760000}, now},
		// Neither -> zero.
		{FillRow{}, time.Time{}},
	}
	for i, cc := range cases {
		if got := cc.row.TSUTC(); !got.Equal(cc.want) {
			t.Fatalf("case %d: TSUTC() = %v, want %v", i, got, cc.want)
		}
	}
}

func TestInventoryCursorPaging(t *testing.T) {
	var hits []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/trade-api/v2/portfolio/fills" {
			hits = append(hits, r.URL.Query().Get("cursor"))
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/trade-api/v2/portfolio/fills" && r.URL.Query().Get("cursor") == "":
			_, _ = w.Write([]byte(`{"cursor":"pg2","fills":[{"trade_id":"t-9f8c2a","ticker":"KXA","side":"yes","count_fp":"2.00","yes_price_dollars":"0.5000","created_time":"2026-12-15T13:36:00Z"}]}`))
		case r.URL.Path == "/trade-api/v2/portfolio/fills" && r.URL.Query().Get("cursor") == "pg2":
			b, _ := os.ReadFile(filepath.Join("testdata", "p0_fills_page2.json"))
			_, _ = w.Write(b)
		case r.URL.Path == "/trade-api/v2/portfolio/positions":
			b, _ := os.ReadFile(filepath.Join("testdata", "p0_positions.json"))
			_, _ = w.Write(b)
		case r.URL.Path == "/trade-api/v2/portfolio/orders":
			b, _ := os.ReadFile(filepath.Join("testdata", "p0_orders.json"))
			_, _ = w.Write(b)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	_, priv, _ := ed25519.GenerateKey(rand.Reader)
	cl := &Client{
		cfg:         Config{BaseURL: srv.URL},
		priv:        priv,
		hc:          srv.Client(),
		costs:       map[string]int{},
		defaultCost: 10,
	}
	inv, err := cl.Inventory(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(inv.Fills) != 2 {
		t.Fatalf("fills across pages = %d, want 2 (cursor followed to empty)", len(inv.Fills))
	}
	// The first fills page carried a cursor, so the client must have requested
	// page 2 and stopped only when the cursor came back empty.
	if len(hits) < 2 || hits[1] != "pg2" {
		t.Fatalf("cursor sequence = %v, want [,pg2]", hits)
	}
	if f := inv.Fills[1]; f.Ticker != "KXRAIN-26DEC13" || f.Count != 1 || absDiff(f.Price, 0.58) > 1e-9 {
		t.Fatalf("page-2 fill = %+v (NO-leg 0.42 -> YES-equivalent 0.58)", f)
	}
}

func absDiff(a, b float64) float64 {
	if a > b {
		return a - b
	}
	return b - a
}

func TestInventoryErrorsPropagate(t *testing.T) {
	cl := fixtureClient(t, map[string]string{
		"/trade-api/v2/portfolio/positions": "p0_positions.json",
		"/trade-api/v2/portfolio/orders":    "p0_orders.json",
		"/trade-api/v2/portfolio/fills":     "missing.json",
	})
	if _, err := cl.Inventory(context.Background()); err == nil {
		t.Fatal("missing fills endpoint must propagate the HTTP error")
	}
}
