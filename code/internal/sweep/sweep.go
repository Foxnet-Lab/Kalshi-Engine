// Package sweep implements the M1 market sweeper (M1-BUNDLE-SPEC §2.1): a
// cursor-paginated board walk through the governor's Read bucket at priority
// class P2 (§12.10), maintaining the active/traded market list and feeding
// hot-set subscription updates to the book hub.
package sweep

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"time"

	"kalshi-v2/internal/exchange"
)

// MarketRow is a minimal board row the sweeper classifies.
type MarketRow struct {
	Ticker       string  `json:"ticker"`
	Series       string  `json:"series_ticker"`
	Status       string  `json:"status"`
	Liquidity    float64 `json:"liquidity"`
	OpenInterest float64 `json:"open_interest"`
	Volume       float64 `json:"volume"`
}

// Options bounds a walk.
type Options struct {
	PageSize int     // markets per page (batch)
	MinDepth float64 // shortlist keeps markets with depth >= this
	MaxPages int     // hard safety cap on pages per walk
}

// Sweeper walks the board and fans candidate tickers to the hot set.
type Sweeper struct {
	cl       *exchange.Client
	opts     Options
	hotFeed  func([]string) // push candidates into the book hub hot set
	wandered int64
}

// New builds a sweeper. hotFeed is invoked with each walk's shortlist.
func New(cl *exchange.Client, opts Options, hotFeed func([]string)) *Sweeper {
	if opts.PageSize <= 0 {
		opts.PageSize = 200
	}
	if opts.MaxPages <= 0 {
		opts.MaxPages = 1000
	}
	return &Sweeper{cl: cl, opts: opts, hotFeed: hotFeed}
}

// WalkOnce performs one cursor-paginated walk (P2-governed, §12.10) and returns
// the shortlist of markets worth subscribing. Cursor pagination: the /markets
// endpoint returns `cursor` for the next page.
func (s *Sweeper) WalkOnce(ctx context.Context) ([]string, error) {
	var (
		cursor string
		out    []string
		pages  int
	)
	for {
		params := url.Values{"limit": {itoa(s.opts.PageSize)}}
		if cursor != "" {
			params.Set("cursor", cursor)
		}
		body, err := s.cl.AuthedGetClass(ctx, exchange.P2, "/trade-api/v2/markets", params)
		if err != nil {
			return out, fmt.Errorf("sweep page: %w", err)
		}
		var resp struct {
			Markets []MarketRow `json:"markets"`
			Cursor  string      `json:"cursor"`
		}
		if err := json.Unmarshal(body, &resp); err != nil {
			return out, fmt.Errorf("sweep parse: %w", err)
		}
		pages++
		for _, m := range resp.Markets {
			if m.Status != "open" {
				continue
			}
			if m.Liquidity+m.OpenInterest >= s.opts.MinDepth {
				out = append(out, m.Ticker)
			}
		}
		if resp.Cursor == "" || len(resp.Markets) == 0 || pages >= s.opts.MaxPages {
			break
		}
		cursor = resp.Cursor
	}
	s.wandered += int64(pages * s.opts.PageSize)
	if s.hotFeed != nil && len(out) > 0 {
		s.hotFeed(out)
	}
	return out, nil
}

// Run loops the walk until ctx is done. Cadence is a *time.Duration so the
// governor's lever ladder (§12.10) can scale it live; <= 0 parks the sweeper
// (STARVED/CHOKE — only P0/P1 traffic flows).
func (s *Sweeper) Run(ctx context.Context, cadence *time.Duration) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		d := *cadence
		if d <= 0 {
			time.Sleep(500 * time.Millisecond) // paused; recheck cadence
			continue
		}
		t := time.NewTicker(d)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
			t.Stop()
			_, _ = s.WalkOnce(ctx)
		}
	}
}

// Wandered reports board rows walked (telemetry for the BOOKS/OVERVIEW tab).
func (s *Sweeper) Wandered() int64 { return s.wandered }

func itoa(n int) string { return fmt.Sprintf("%d", n) }
