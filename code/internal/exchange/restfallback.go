package exchange

// RestFallback — §12.9.7 REST book fallback for WS outages.
//
// When the market-data WS is down (or a hot market goes stale), this poller
// batch-fetches `GET /markets/orderbooks` for the stale hot set at governor
// class P1 and plants full snapshots via hub.InjectSnapshot(...). Every book
// carries a fresh `At`, so gates behave identically regardless of transport.
//
// The `tickers` parameter MUST be exploded (`?tickers=A&tickers=B`) — a comma
// (CSV) list is treated as one nonexistent ticker and returns 200 with empty
// arrays (§12.5). Cadence is a pointer so the governor lever ladder scales it;
// <=0 parks the fallback (only P0/P1 traffic flows at CHOKE/STARVED).

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"sync"
	"time"

	"kalshi-v2/internal/read"
)

// RestFallback polls orderbooks for stale hot markets during WS outages.
type RestFallback struct {
	cl    *Client
	hub   *read.BookHub
	stale time.Duration

	mu      sync.Mutex
	cadence time.Duration
}

func NewRestFallback(cl *Client, hub *read.BookHub, cadence, staleAfter time.Duration) *RestFallback {
	if cadence <= 0 {
		cadence = 5 * time.Second
	}
	return &RestFallback{cl: cl, hub: hub, stale: staleAfter, cadence: cadence}
}

// SetCadence is the lever hook (§12.10): scale the fallback cadence live.
func (f *RestFallback) SetCadence(d time.Duration) {
	f.mu.Lock()
	f.cadence = d
	f.mu.Unlock()
}

// Cadence returns the current cadence (tests/telemetry).
func (f *RestFallback) Cadence() time.Duration {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.cadence
}

// Run polls until ctx is done, honoring a lever-scaled, parkable cadence.
func (f *RestFallback) Run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		f.mu.Lock()
		d := f.cadence
		f.mu.Unlock()
		if d <= 0 { // parked (CHOKE/STARVED: only survival traffic)
			time.Sleep(500 * time.Millisecond)
			continue
		}
		t := time.NewTicker(d)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
			t.Stop()
			_ = f.PollOnce(ctx)
		}
	}
}

// orderbooksBatchMax is the exchange-imposed per-request ticker cap
// (GET /markets/orderbooks enforces maxItems: 100 — M1-HOTFIX-3 §3).
const orderbooksBatchMax = 100

// PollOnce fetches orderbooks for the stale hot set (chunked <= 100) and
// injects snapshots.
func (f *RestFallback) PollOnce(ctx context.Context) error {
	hot := f.hub.HotList()
	var stale []string
	for _, m := range hot {
		if f.hub.Stale(m) {
			stale = append(stale, m)
		}
	}
	if len(stale) == 0 {
		return nil
	}
	return f.FetchAndInject(ctx, stale)
}

// FetchAndInject chunks tickers into <= orderbooksBatchMax batches and plants
// them via the hub (exported for tests and app wiring).
func (f *RestFallback) FetchAndInject(ctx context.Context, tickers []string) error {
	for i := 0; i < len(tickers); i += orderbooksBatchMax {
		end := i + orderbooksBatchMax
		if end > len(tickers) {
			end = len(tickers)
		}
		if err := f.fetchAndInjectChunk(ctx, tickers[i:end]); err != nil {
			return fmt.Errorf("orderbooks fallback batch %d: %w", i/orderbooksBatchMax, err)
		}
	}
	return nil
}

func (f *RestFallback) fetchAndInjectChunk(ctx context.Context, tickers []string) error {
	// explode:true — one `tickers` key per ticker (§12.5).
	params := url.Values{}
	for _, tk := range tickers {
		params.Add("tickers", tk)
	}
	body, err := f.cl.AuthedGetClass(ctx, P1, "/trade-api/v2/markets/orderbooks", params)
	if err != nil {
		return fmt.Errorf("orderbooks fallback: %w", err)
	}
	var resp struct {
		Orderbooks []struct {
			Ticker string `json:"ticker"`
			BookFp struct {
				YesDollars [][]interface{} `json:"yes_dollars"`
				NoDollars  [][]interface{} `json:"no_dollars"`
			} `json:"orderbook_fp"`
		} `json:"orderbooks"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return fmt.Errorf("orderbooks parse: %w", err)
	}
	now := time.Now().UTC()
	for _, ob := range resp.Orderbooks {
		if ob.Ticker == "" {
			continue
		}
		f.hub.InjectSnapshot(ob.Ticker, pricePairsToCents(&ob.BookFp.YesDollars), noPairsToYesAskCents(&ob.BookFp.NoDollars), now)
	}
	return nil
}
