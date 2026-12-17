package embed

// M2BC-AUD-05/06: cold-start /historical/* backfill. Decodes the EXACT
// openapi.yaml payloads: GetHistoricalCutoffResponse.market_settled_ts and
// paged /historical/markets Market rows. Only Status == "finalized" rows with a
// non-zero settlement_ts are labeled (never query-filtered on "settled"); the
// outcome mapping is strictly I9: yes->1.0, no->0.0, scalar via
// settlement_value_dollars clamped to [0,1]; Result == "" or unparseable rows
// are SKIPPED — a 0.5 is never fabricated. Domain + Series are populated with
// the shared classifier so AnalogQuery/PriorFor match backfilled rows.

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"

	"kalshi-v2/internal/exchange"
	"kalshi-v2/internal/memory"
)

// historicalCutoff mirrors GetHistoricalCutoffResponse — the parity field is
// `market_settled_ts` (RFC3339Nano), NOT a "cutoff" scalar.
type historicalCutoff struct {
	MarketSettledTS string `json:"market_settled_ts"`
}

// historicalMarket mirrors one /historical/markets Market row.
type historicalMarket struct {
	Ticker                 string `json:"ticker"`
	EventTicker            string `json:"event_ticker"`
	Title                  string `json:"title"`
	RulesPrimary           string `json:"rules_primary"`
	Status                 string `json:"status"`
	Result                 string `json:"result"`                   // yes|no|scalar
	SettlementValueDollars string `json:"settlement_value_dollars"` // scalar outcome
	LastPriceDollars       string `json:"last_price_dollars"`
	CloseTime              string `json:"close_time"`
	SettlementTS           string `json:"settlement_ts"` // RFC3339Nano
}

// BackfillHistorical seeds vector_records from /historical/* endpoints
// (M2BC-AUD-05/06). Cutoff probe: P4; market pages: P3.
func BackfillHistorical(ctx context.Context, cl *exchange.Client, store *memory.Store, version string, maxPages int) (int, error) {
	if version == "" {
		version = VectorVersion
	}
	if maxPages <= 0 {
		maxPages = 50
	}
	body, err := cl.AuthedGetClass(ctx, exchange.P4, "/trade-api/v2/historical/cutoff", nil)
	if err != nil {
		return 0, fmt.Errorf("historical cutoff: %w", err)
	}
	var cutoff historicalCutoff
	if err := json.Unmarshal(body, &cutoff); err != nil || cutoff.MarketSettledTS == "" {
		return 0, fmt.Errorf("historical cutoff: missing market_settled_ts (GetHistoricalCutoffResponse)")
	}
	if _, err := time.Parse(time.RFC3339Nano, cutoff.MarketSettledTS); err != nil {
		return 0, fmt.Errorf("historical cutoff: market_settled_ts %q: %w", cutoff.MarketSettledTS, err)
	}

	seeded := 0
	cursor := ""
	pages := 0
	for {
		params := url.Values{"limit": {"200"}}
		if cursor != "" {
			params.Set("cursor", cursor)
		}
		body, err := cl.AuthedGetClass(ctx, exchange.P3, "/trade-api/v2/historical/markets", params)
		if err != nil {
			return seeded, err
		}
		var resp struct {
			Markets []historicalMarket `json:"markets"`
			Cursor  string             `json:"cursor"`
		}
		if err := json.Unmarshal(body, &resp); err != nil {
			return seeded, err
		}
		pages++
		for _, m := range resp.Markets {
			label, labelOK, err := historicalOutcome(m)
			if err != nil || !labelOK {
				continue // skipped row (I9): never a fabricated 0.5
			}
			labelTS, err := time.Parse(time.RFC3339Nano, m.SettlementTS)
			if err != nil || labelTS.IsZero() {
				continue // no settlement_ts -> cannot label point-in-time (I9)
			}
			closeAt := time.Time{}
			if t, err := time.Parse(time.RFC3339Nano, m.CloseTime); err == nil {
				closeAt = t
			}
			// Deterministic cold-start vector. Domain from the shared
			// classifier (M2BC-AUD-06), Series from the event_ticker; the
			// fingerprint carries ticker + title so identity axes are stable.
			dom := ClassifyDomain(strings.ToLower(m.Title + " " + m.Ticker + " " + m.RulesPrimary))
			fp := "historical:" + m.Ticker + ":" + m.Title + ":" + m.EventTicker
			vec := EncodeVector(VectorInput{Domain: dom, Series: m.EventTicker, Fingerprint: fp}, version)
			if err := store.UpsertVector(memory.LabeledVector{
				Ticker: m.Ticker, VectorVersion: version, Vec: vec, Domain: dom, Series: m.EventTicker,
				CloseAt: closeAt,
				Label:   &label, LabelTS: labelTS, LabelSource: "kalshi.historical", TiedOut: true,
			}); err != nil {
				return seeded, err
			}
			seeded++
		}
		if resp.Cursor == "" || len(resp.Markets) == 0 || pages >= maxPages {
			break
		}
		cursor = resp.Cursor
	}
	return seeded, nil
}

// historicalOutcome maps a finalized market's result to a label (I9):
// "yes" -> 1.0, "no" -> 0.0, "scalar" -> parsed settlement_value_dollars
// clamped to [0,1]. Empty or unparseable rows are skipped (ok=false, no error).
func historicalOutcome(m historicalMarket) (label float64, ok bool, err error) {
	if m.Status != "finalized" || m.Ticker == "" {
		return 0, false, nil
	}
	switch strings.ToLower(strings.TrimSpace(m.Result)) {
	case "yes":
		return 1.0, true, nil
	case "no":
		return 0.0, true, nil
	case "scalar":
		v, perr := strconv.ParseFloat(strings.TrimSpace(m.SettlementValueDollars), 64)
		if perr != nil {
			return 0, false, nil // unparseable scalar — skip, never 0.5
		}
		if v < 0 {
			v = 0
		}
		if v > 1 {
			v = 1
		}
		return v, true, nil
	default:
		return 0, false, nil // Result == "" or unknown — skip (I9)
	}
}
