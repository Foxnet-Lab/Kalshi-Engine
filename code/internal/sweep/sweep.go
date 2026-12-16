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
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"kalshi-v2/internal/exchange"
)

// MarketRow is a minimal board row the sweeper classifies. Live /markets
// returns `status:"active"` and fixed-point STRING _fp fields (M1-HOTFIX §4).
type MarketRow struct {
	Ticker         string `json:"ticker"`
	Series         string `json:"series_ticker"`
	Status         string `json:"status"`
	OpenInterestFP string `json:"open_interest_fp"`
	VolumeFP       string `json:"volume_fp"`
	Volume24hFP    string `json:"volume_24h_fp"`
}

// depth approximates board liquidity from the live _fp fields (safe 0 on junk).
func (m MarketRow) depth() float64 {
	return parseFP(m.OpenInterestFP) + parseFP(m.Volume24hFP)
}

// parseFP safely parses a fixed-point string field.
func parseFP(s string) float64 {
	if s == "" {
		return 0
	}
	f, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	if err != nil || f < 0 {
		return 0
	}
	return f
}

// Options bounds a walk.
type Options struct {
	PageSize int     // markets per page (batch)
	MinDepth float64 // shortlist keeps markets with depth >= this
	MaxPages int     // hard safety cap on pages per walk
}

// Sweeper walks the board and fans candidate tickers to the hot set. The
// cadence is an atomic (race-free with the governor lever goroutine —
// M1-HOTFIX-3 §4); 0 = parked.
type Sweeper struct {
	cl       *exchange.Client
	opts     Options
	hotFeed  func([]string) // push candidates into the book hub hot set
	wandered int64
	cadence  atomic.Int64 // nanos; SetCadence / Run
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
			// Live /markets returns status "active" (not "open") — accept both.
			if m.Status != "active" && m.Status != "open" {
				continue
			}
			if m.depth() >= s.opts.MinDepth {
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

// SetCadence is the governor-lever hook: scale/disable the walk cadence live
// (0 = parked). Thread-safe (atomic).
func (s *Sweeper) SetCadence(d time.Duration) {
	s.cadence.Store(int64(d))
}

// Cadence returns the current cadence (tests/telemetry).
func (s *Sweeper) Cadence() time.Duration {
	return time.Duration(s.cadence.Load())
}

// Run loops the walk until ctx is done, executing the FIRST walk immediately on
// start (M1-HOTFIX-3 §5) and then at the (lever-scaled) cadence; <= 0 parks.
func (s *Sweeper) Run(ctx context.Context) {
	_, _ = s.WalkOnce(ctx) // immediate sweep at boot
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		d := time.Duration(s.cadence.Load())
		if d <= 0 {
			time.Sleep(500 * time.Millisecond) // parked; recheck cadence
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
