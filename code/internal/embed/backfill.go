package embed

// Portions of the M2BC hard constraints live here: sections 4-5 helpers.
// (kept intentionally small — the offline rebuild + historical backfill are
// exercised from the embedger tests.)

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"strconv"
	"time"

	"kalshi-v2/internal/exchange"
	"kalshi-v2/internal/memory"
)

// BackfillHistorical seeds vector_records from the cold-start /historical/*
// endpoints (M2BC-AUD-05, P2): GET /historical/cutoff then paged
// GET /historical/markets, labeling settled markets with label_source
// "kalshi.historical" and label_ts = settlement_ts (I9 no-lookahead).
// Governor-gated: the cutoff probe is P4; the market pages are P3.
func BackfillHistorical(ctx context.Context, cl *exchange.Client, store *memory.Store, version string, maxPages int) (int, error) {
	if version == "" {
		version = VectorVersion
	}
	if maxPages <= 0 {
		maxPages = 50
	}
	// Cutoff probe (P4 — opportunistic).
	if _, err := cl.AuthedGetClass(ctx, exchange.P4, "/trade-api/v2/historical/cutoff", nil); err != nil {
		return 0, fmt.Errorf("historical cutoff: %w", err)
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
			Markets []struct {
				Ticker       string `json:"ticker"`
				Status       string `json:"status"`
				Result       string `json:"result"` // yes|no|float
				CloseTime    string `json:"close_time"`
				SettlementTS string `json:"settlement_ts"`
			} `json:"markets"`
			Cursor string `json:"cursor"`
		}
		if err := json.Unmarshal(body, &resp); err != nil {
			return seeded, err
		}
		pages++
		for _, m := range resp.Markets {
			if m.Status != "settled" || m.Ticker == "" {
				continue
			}
			labelTS := time.Time{}
			if ts, err := strconv.ParseInt(m.SettlementTS, 10, 64); err == nil && ts > 0 {
				labelTS = time.Unix(ts, 0).UTC()
			} else if t, err := time.Parse(time.RFC3339, m.SettlementTS); err == nil {
				labelTS = t
			}
			if labelTS.IsZero() {
				continue // no settlement_ts -> cannot label point-in-time (I9)
			}
			label := outcomeToFloat(m.Result)
			closeAt := time.Time{}
			if t, err := time.Parse(time.RFC3339, m.CloseTime); err == nil {
				closeAt = t
			}
			// Deterministic cold-start vector (identity + market-state channels).
			vec := EncodeVector(VectorInput{
				Domain: "", Category: "", Series: "", Fingerprint: "historical:" + m.Ticker,
			}, version)
			if err := store.UpsertVector(memory.LabeledVector{
				Ticker: m.Ticker, VectorVersion: version, Vec: vec, CloseAt: closeAt,
				Label: &label, LabelTS: labelTS, LabelSource: "kalshi.historical", TiedOut: true,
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
