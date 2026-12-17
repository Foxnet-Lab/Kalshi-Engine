package memory

// §15.8 Falsifiable Hypothesis & Settlement Reflection Loop: append-only
// hypotheses / hypothesis_resolutions / reflections tables (BEFORE DELETE
// triggers reject any deletion — resolutions are status rows, never updates).

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"kalshi-v2/internal/domain"
)

const hypoSchema = `
CREATE TABLE IF NOT EXISTS hypotheses(
  hyp_id TEXT PRIMARY KEY,
  ticker TEXT NOT NULL, series TEXT NOT NULL, domain TEXT NOT NULL,
  claim_text TEXT NOT NULL DEFAULT '',
  predicted_prob REAL NOT NULL, entry_price REAL NOT NULL,
  created_at TEXT NOT NULL, resolve_by TEXT NOT NULL DEFAULT '',
  research_pass_id TEXT NOT NULL DEFAULT '', context_fingerprint TEXT NOT NULL DEFAULT '',
  source_tier TEXT NOT NULL DEFAULT 'engine',
  source_fact_ids_json TEXT NOT NULL DEFAULT '[]');
CREATE TABLE IF NOT EXISTS hypothesis_resolutions(
  resolution_id TEXT PRIMARY KEY,
  hyp_id TEXT NOT NULL,
  resolved_at TEXT NOT NULL, outcome REAL NOT NULL,
  outcome_source TEXT NOT NULL DEFAULT 'exchange settle',
  brier_delta REAL NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS reflections(
  refl_id TEXT PRIMARY KEY,
  hyp_id TEXT NOT NULL, series TEXT NOT NULL, domain TEXT NOT NULL,
  created_at TEXT NOT NULL, lesson_text TEXT NOT NULL DEFAULT '',
  brier_delta REAL NOT NULL DEFAULT 0, resolved_at TEXT NOT NULL,
  tied_out INTEGER NOT NULL DEFAULT 1);
`

var hypoTTriggers = []string{
	`CREATE TRIGGER IF NOT EXISTS no_delete_hypotheses BEFORE DELETE ON hypotheses
	 BEGIN SELECT RAISE(ABORT, 'append-only: hypotheses'); END;`,
	`CREATE TRIGGER IF NOT EXISTS no_delete_hypothesis_resolutions BEFORE DELETE ON hypothesis_resolutions
	 BEGIN SELECT RAISE(ABORT, 'append-only: hypothesis_resolutions'); END;`,
	`CREATE TRIGGER IF NOT EXISTS no_delete_reflections BEFORE DELETE ON reflections
	 BEGIN SELECT RAISE(ABORT, 'append-only: reflections'); END;`,
}

// RecordHypothesis appends one §15.8 hypothesis (immutable; corrections never
// rewrite it).
func (s *Store) RecordHypothesis(h domain.Hypothesis) (string, error) {
	if h.HypID == "" {
		h.HypID = newID("hyp")
	}
	facts, _ := json.Marshal(orEmpty(h.SourceFactIDs))
	if h.SourceTier == "" {
		h.SourceTier = "engine"
	}
	err := s.exec(`INSERT INTO hypotheses(hyp_id, ticker, series, domain, claim_text,
		predicted_prob, entry_price, created_at, resolve_by, research_pass_id,
		context_fingerprint, source_tier, source_fact_ids_json) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		h.HypID, h.Ticker, h.Series, h.Domain, h.ClaimText, h.PredictedProb, h.EntryPrice,
		fmtTS(h.CreatedAt), fmtTS(h.ResolveBy), h.ResearchPassID, h.ContextFingerprint,
		h.SourceTier, string(facts))
	return h.HypID, err
}

// ResolveHypothesis appends a resolution + a terse 1–3 sentence reflection for
// a settled hypothesis (never mutates the hypothesis — the resolution is a
// NEW hypothesis_resolutions row; double resolution is rejected).
func (s *Store) ResolveHypothesis(hypID string, outcome float64, settleTS time.Time, source string, tiedOut bool) (domain.Reflection, error) {
	var (
		created, series, domainName string
		predicted, entryPrice       float64
	)
	err := s.db.QueryRow(`SELECT created_at, series, domain, predicted_prob, entry_price FROM hypotheses WHERE hyp_id=?`,
		hypID).Scan(&created, &series, &domainName, &predicted, &entryPrice)
	if err != nil {
		return domain.Reflection{}, err
	}
	var existing string
	if err := s.db.QueryRow(`SELECT resolution_id FROM hypothesis_resolutions WHERE hyp_id=?`, hypID).Scan(&existing); err == nil {
		return domain.Reflection{}, fmt.Errorf("hypothesis %s already resolved", hypID)
	}
	brier := (predicted - outcome) * (predicted - outcome)
	rid := newID("res")
	if err := s.exec(`INSERT INTO hypothesis_resolutions(resolution_id, hyp_id, resolved_at, outcome, outcome_source, brier_delta)
		VALUES(?,?,?,?,?,?)`, rid, hypID, fmtTS(settleTS), outcome, source, brier); err != nil {
		return domain.Reflection{}, err
	}
	lesson := fmt.Sprintf("hyp %s: predicted %.2f vs outcome %.0f at entry %.2f — brier %.3f. %s",
		hypID, predicted, outcome, entryPrice, brier, terseLesson(predicted, outcome))
	refl := domain.Reflection{
		ReflID: newID("refl"), HypID: hypID, Series: series, Domain: domainName,
		CreatedAt: parseTS(created), ResolvedAt: settleTS,
		LessonText: lesson, BrierDelta: brier, TiedOut: tiedOut,
	}
	if err := s.exec(`INSERT INTO reflections(refl_id, hyp_id, series, domain, created_at, lesson_text, brier_delta, resolved_at, tied_out)
		VALUES(?,?,?,?,?,?,?,?,?)`,
		refl.ReflID, refl.HypID, refl.Series, refl.Domain, fmtTS(refl.CreatedAt),
		refl.LessonText, refl.BrierDelta, fmtTS(refl.ResolvedAt), boolInt(tiedOut)); err != nil {
		return domain.Reflection{}, err
	}
	return refl, nil
}

func terseLesson(predicted, outcome float64) string {
	if predicted >= 0.5 == (outcome >= 0.5) {
		return "the bet held toward settlement."
	}
	return "the bet faded the resolution."
}

// ReflectionsFor returns at most k prior point-in-time reflections for a
// series/domain strictly where resolved_at <= asOf && tied_out == true (I9).
func (s *Store) ReflectionsFor(ctx context.Context, series, domainName string, asOf time.Time, k int) []domain.Reflection {
	if k <= 0 || k > 3 {
		k = 3
	}
	rows, err := s.db.QueryContext(ctx, `SELECT refl_id, hyp_id, series, domain, created_at, lesson_text,
		brier_delta, resolved_at, tied_out FROM reflections
		WHERE (series=? OR domain=?) AND resolved_at<=? AND tied_out=1
		ORDER BY resolved_at DESC LIMIT ?`, series, domainName, fmtTS(asOf), k)
	if err != nil {
		return nil
	}
	defer rows.Close()
	var out []domain.Reflection
	for rows.Next() {
		var r domain.Reflection
		var created, resolved string
		var tied int
		if err := rows.Scan(&r.ReflID, &r.HypID, &r.Series, &r.Domain, &created, &r.LessonText,
			&r.BrierDelta, &resolved, &tied); err != nil {
			continue
		}
		r.CreatedAt, r.ResolvedAt = parseTS(created), parseTS(resolved)
		r.TiedOut = tied == 1
		out = append(out, r)
	}
	return out
}

func predOutcome(_ float64) float64 { return 1 }

func orEmpty(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}

// OpenHypotheses returns hypotheses for a ticker with NO resolution yet
// (auto-resolve driver for EvSettle).
func (s *Store) OpenHypotheses(ticker string) ([]domain.Hypothesis, error) {
	rows, err := s.db.Query(`SELECT h.hyp_id, h.ticker, h.series, h.domain, h.claim_text,
		h.predicted_prob, h.entry_price, h.created_at, h.resolve_by, h.research_pass_id,
		h.context_fingerprint, h.source_tier, h.source_fact_ids_json
		FROM hypotheses h LEFT JOIN hypothesis_resolutions r ON r.hyp_id = h.hyp_id
		WHERE h.ticker=? AND r.hyp_id IS NULL ORDER BY h.created_at ASC`, ticker)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.Hypothesis
	for rows.Next() {
		var h domain.Hypothesis
		var created, resolveBy, facts string
		if err := rows.Scan(&h.HypID, &h.Ticker, &h.Series, &h.Domain, &h.ClaimText,
			&h.PredictedProb, &h.EntryPrice, &created, &resolveBy, &h.ResearchPassID,
			&h.ContextFingerprint, &h.SourceTier, &facts); err != nil {
			continue
		}
		h.CreatedAt, h.ResolveBy = parseTS(created), parseTS(resolveBy)
		_ = json.Unmarshal([]byte(facts), &h.SourceFactIDs)
		out = append(out, h)
	}
	return out, rows.Err()
}

var _ = strings.TrimSpace
