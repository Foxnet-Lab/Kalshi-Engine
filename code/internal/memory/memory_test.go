package memory

// M2BC-SPEC §4.1: append-only enforcement, no-lookahead (I9), entity
// resolution/merge, analog queries + priors.

import (
	"context"
	"strings"
	"testing"
	"time"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/domain"
)

func openTestStore(t *testing.T) *Store {
	t.Helper()
	s, err := Open(t.TempDir() + "/memory.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// I9 append-only: DELETE on any append-only table is rejected by trigger
// (row-level BEFORE DELETE fires on non-empty tables); corrections write NEW
// rows with supersedes (never mutate/delete).
func TestAppendOnlyEnforced(t *testing.T) {
	s := openTestStore(t)
	now := time.Now().UTC()
	// Populate each append-only table first so the row triggers fire.
	_ = s.RecordMarket("KXA", "book", []byte(`{"x":1}`), now, 1)
	_, _ = s.RecordFact(Fact{Domain: "d", EntityType: "e", EntityID: "d:e:x", Kind: "injury",
		At: now, EffectiveAt: now, SourceTier: TierOfficial})
	_ = s.RecordCopilotAction(now, "s", "query", "t", "d", "{}")
	_, _ = s.GetOrCreateEntity("d", "e", "y", "")
	if _, err := s.db.Exec("DELETE FROM facts"); err == nil || !strings.Contains(err.Error(), "append-only") {
		t.Fatalf("facts DELETE not rejected: %v", err)
	}
	if _, err := s.db.Exec("DELETE FROM market_records"); err == nil || !strings.Contains(err.Error(), "append-only") {
		t.Fatalf("market_records DELETE not rejected: %v", err)
	}
	if _, err := s.db.Exec("DELETE FROM copilot_actions"); err == nil || !strings.Contains(err.Error(), "append-only") {
		t.Fatalf("copilot_actions DELETE not rejected: %v", err)
	}
	if _, err := s.db.Exec("DELETE FROM entities"); err == nil || !strings.Contains(err.Error(), "append-only") {
		t.Fatalf("entities DELETE not rejected: %v", err)
	}
	if _, err := s.db.Exec("DELETE FROM entity_aliases"); err == nil || !strings.Contains(err.Error(), "append-only") {
		t.Fatalf("entity_aliases DELETE not rejected: %v", err)
	}

	// Correction via supersedes: the append-only store keeps BOTH rows, but
	// EntityStateAt suppresses the superseded original once the correction is
	// visible (M2BC-AUD-03) while EntityHistory exposes the raw chain.
	f1 := Fact{Domain: "sports.nfl", EntityType: "player", EntityID: "sports.nfl:player:kamara",
		Kind: "injury", At: now, EffectiveAt: now, Source: "official", SourceTier: TierOfficial,
		Confidence: 1, Payload: map[string]any{"text": "questionable"}}
	id1, _ := s.RecordFact(f1)
	f2 := f1
	f2.Supersedes = id1
	f2.Payload = map[string]any{"text": "out"}
	id2, err := s.RecordFact(f2)
	if err != nil {
		t.Fatal(err)
	}
	facts, err := s.EntityStateAt(context.Background(), "sports.nfl", "sports.nfl:player:kamara", []string{"injury"}, now.Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if len(facts) != 1 || facts[0].FactID != id2 {
		t.Fatalf("EntityStateAt = %+v, want only the live correction %s", facts, id2)
	}
	hist, err := s.EntityHistory(context.Background(), "sports.nfl", "sports.nfl:player:kamara", now.Add(time.Minute))
	if err != nil || len(hist) != 2 {
		t.Fatalf("EntityHistory = %d rows err=%v (want the raw 2-row chain)", len(hist), err)
	}
	if hist[0].FactID != id1 || hist[1].FactID != id2 || hist[1].Supersedes != id1 {
		t.Fatalf("EntityHistory chain wrong: %+v", hist)
	}
}

// I9 no-lookahead: EntityStateAt at t excludes at > t; §15.7.2 announced
// (at <= t, effective_at > t) rows are RETURNED flagged Announced while the
// old roster state holds.
func TestEntityStateAtNoLookahead(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	t1 := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	t2 := t1.Add(48 * time.Hour)
	factPast := Fact{Domain: "sports.nfl", EntityType: "player", EntityID: "sports.nfl:player:kamara",
		Kind: "injury", At: t1.Add(-time.Hour), EffectiveAt: t1.Add(-time.Hour), Source: "x",
		SourceTier: TierOfficial, Payload: map[string]any{"text": "past"}}
	factFuture := factPast
	factFuture.At = t2
	factFuture.EffectiveAt = t2
	factFuture.Payload = map[string]any{"text": "future"}
	// Announced: at in the past, effective in the future (a pending trade).
	factAnnounced := factPast
	factAnnounced.At = t1.Add(-30 * time.Minute)
	factAnnounced.EffectiveAt = t2
	factAnnounced.Payload = map[string]any{"text": "announced"}
	_, _ = s.RecordFact(factPast)
	_, _ = s.RecordFact(factFuture)
	_, _ = s.RecordFact(factAnnounced)

	got, err := s.EntityStateAt(ctx, "sports.nfl", "sports.nfl:player:kamara", nil, t1)
	if err != nil {
		t.Fatal(err)
	}
	// at <= t1: past + announced (future announcement excluded — I9).
	if len(got) != 2 {
		t.Fatalf("no-lookahead violated (I9): got %d facts at t1: %+v", len(got), got)
	}
	texts := map[string]bool{}
	for _, f := range got {
		texts[f.Payload["text"].(string)] = true
		if f.Payload["text"] == "announced" && f.Effective {
			t.Fatalf("announced fact should be Effective=false (effective_at > t) (M2BC-AUD-03)")
		}
		if f.Payload["text"] == "past" && !f.Effective {
			t.Fatalf("past fact should be Effective=true")
		}
	}
	if !texts["past"] || !texts["announced"] || texts["future"] {
		t.Fatalf("wrong fact set at t1: %v (future announcement must be excluded)", texts)
	}

	// Unknown kinds are stored raw and returned as-is.
	raw := factPast
	raw.Kind = "novel.kind"
	if _, err := s.RecordFact(raw); err != nil {
		t.Fatal(err)
	}
	got2, _ := s.EntityStateAt(ctx, "sports.nfl", "sports.nfl:player:kamara", []string{"novel.kind"}, t1.Add(time.Minute))
	if len(got2) != 1 {
		t.Fatalf("raw unknown kind not returned: %d", len(got2))
	}
}

// §15.7.4: canonical ids, provisional creation, alias resolution + merge
// forwarding (zero deletes).
func TestEntitiesAliasAndMerge(t *testing.T) {
	s := openTestStore(t)
	canon, err := s.GetOrCreateEntity("sports.nfl", "team", "saints", "socket")
	if err != nil {
		t.Fatal(err)
	}
	if canon != "sports.nfl:team:saints" {
		t.Fatalf("canonical = %q", canon)
	}
	// Same id again: no duplicate.
	again, _ := s.GetOrCreateEntity("sports.nfl", "team", "saints", "socket")
	if again != canon {
		t.Fatalf("second resolve = %q", again)
	}
	// An alias resolves to the canonical.
	if err := s.AddAlias("sports.nfl:team:neworleans", "sports.nfl", canon, "official"); err != nil {
		t.Fatal(err)
	}
	resolved, err := s.GetOrCreateEntity("sports.nfl", "team", "sports.nfl:team:neworleans", "socket")
	if err != nil || resolved != canon {
		t.Fatalf("alias resolve = %q err=%v", resolved, err)
	}
	// Merge forwards entities + re-points aliases with zero deletes.
	other, _ := s.GetOrCreateEntity("sports.nfl", "team", "neworleansaints", "socket")
	if err := s.MergeEntities(other, canon, "sports.nfl"); err != nil {
		t.Fatal(err)
	}
	fwd, _ := s.GetOrCreateEntity("sports.nfl", "team", "neworleansaints", "socket")
	if fwd != canon {
		t.Fatalf("merged entity not forwarded: %q", fwd)
	}
	e, err := s.Entity("sports.nfl", canon)
	if err != nil {
		t.Fatal(err)
	}
	if e.MergedInto != "" && e.EntityID != canon {
		t.Fatalf("entity view broken: %+v", e)
	}
	// The original other entity is still present (append-only) but forwarded.
	var mergedInto string
	_ = s.db.QueryRow(`SELECT merged_into FROM entities WHERE entity_id=?`, other).Scan(&mergedInto)
	if mergedInto != canon {
		t.Fatalf("entity %s merged_into = %q", other, mergedInto)
	}
}

// §15.5/I9: AnalogQuery returns settled analogs (label_ts <= t), logs
// analog_events, and PriorFor excludes tied_out=0 seeds.
func TestAnalogQueryAndPriors(t *testing.T) {
	bus, err := audit.NewBus(t.TempDir(), "t")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = bus.Close() }()
	s := openTestStore(t)
	ctx := context.Background()
	labelTS := time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC)
	histTS := labelTS.Add(24 * time.Hour)

	mk := func(tk, dom string, v []float32) {
		if err := s.UpsertVector(LabeledVector{Ticker: tk, VectorVersion: "1.0", Vec: v,
			Domain: dom, Category: dom, Label: nil}); err != nil {
			t.Fatal(err)
		}
	}
	mk("KXA", "sports.nfl", []float32{0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8})
	mk("KXB", "sports.nfl", []float32{0.2, 0.1, 0.4, 0.3, 0.6, 0.5, 0.8, 0.7})
	mk("KXC", "weather", []float32{0.9, 0.9, 0.1, 0.1, 0.5, 0.5, 0.5, 0.5})
	mk("KXF", "sports.nfl", []float32{0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8}) // no label yet

	// Settle KXA=0.7, KXB=0.3, KXC=0.6 at labelTS.
	for tk, out := range map[string]float64{"KXA": 0.7, "KXB": 0.3, "KXC": 0.6} {
		if _, err := s.SetSettleLabel(tk, out, labelTS, "exchange settle", true); err != nil {
			t.Fatal(err)
		}
	}
	// Label KXF AFTER histTS — excluded from a query at histTS (I9).
	if _, err := s.SetSettleLabel("KXF", 0.5, labelTS.Add(48*time.Hour), "exchange settle", true); err != nil {
		t.Fatal(err)
	}
	// Flag KXB tied_out=false: still queryable as an analog, excluded from seeds.
	if err := s.SetTiedOut("KXB", false); err != nil {
		t.Fatal(err)
	}

	// Before any label: no analogs.
	early := labelTS.Add(-time.Hour)
	if res, _ := s.AnalogQuery(ctx, "sports.nfl", []float32{0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8}, early, 5); len(res.Hits) != 0 {
		t.Fatalf("lookahead: analogs served before label_ts: %+v", res.Hits)
	}

	res, err := s.AnalogQuery(ctx, "sports.nfl", []float32{0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8}, histTS, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Hits) != 2 {
		t.Fatalf("analog hits = %d, want 2 (same-domain first)", len(res.Hits))
	}
	if res.Hits[0].Ticker != "KXA" { // identical probe -> highest cosine in same domain
		t.Fatalf("top analog = %s, want KXA", res.Hits[0].Ticker)
	}
	if res.TiedOutExcluded != 1 { // KXB flagged
		t.Fatalf("tied_out excluded count = %d, want 1", res.TiedOutExcluded)
	}
	evs, err := s.AnalogEvents(5)
	if err != nil || len(evs) == 0 {
		t.Fatalf("analog_events log missing: %+v %v", evs, err)
	}
	if evs[0].BaseRate <= 0 {
		t.Fatalf("analog_events base rate = %v", evs[0].BaseRate)
	}

	// Priors: only settled + tied_out=1 vectors seed calibration (whole history
	// — PriorFor has no time arg). KXA(0.7) + KXF(0.5) seed; KXB (tied_out=0)
	// excluded => base rate (0.7+0.5)/2 = 0.6, not 0.5.
	buckets, err := s.PriorFor("sports.nfl", 0.5)
	if err != nil {
		t.Fatal(err)
	}
	count, sum := 0, 0.0
	for _, b := range buckets {
		count += b.Count
		sum += b.BaseRate * float64(b.Count)
	}
	if count != 2 {
		t.Fatalf("prior seed count = %d, want 2 (KXB tied_out=0 excluded)", count)
	}
	if got := sum / float64(count); got > 0.65+1e-9 || got < 0.55-1e-9 {
		t.Fatalf("prior base rate = %v, want ~0.6 (KXB tied_out=0 excluded from seeds)", got)
	}
}

// §15.4/M2BC-AUD-01 + v2.9 §15.9: strict vector_version matching on read —
// a mismatch is a hard error naming both versions (never silent mixing);
// PriorFor still filters to the active version.
func TestVectorVersionFiltering(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	labelTS := time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC)
	// v1 vectors.
	_ = s.UpsertVector(LabeledVector{Ticker: "KX1", VectorVersion: "1.0", Vec: []float32{0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8}, Domain: "d"})
	_ = s.UpsertVector(LabeledVector{Ticker: "KX2", VectorVersion: "1.0", Vec: []float32{0.2, 0.1, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8}, Domain: "d"})
	// v2 vector (different version + dims — mixed index must hard-error).
	_ = s.UpsertVector(LabeledVector{Ticker: "KX3", VectorVersion: "2.0", Vec: make([]float32, 1024), Domain: "d"})
	_, _ = s.SetSettleLabel("KX1", 0.7, labelTS, "exchange settle", true)
	_, _ = s.SetSettleLabel("KX2", 0.3, labelTS, "exchange settle", true)
	_, _ = s.SetSettleLabel("KX3", 0.5, labelTS, "exchange settle", true)

	// Mixed v1+v2 index: hard error naming both versions, never silent mixing.
	if _, err := s.AnalogQuery(ctx, "d", []float32{0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8}, labelTS.Add(time.Hour), 5); err == nil ||
		!strings.Contains(err.Error(), "1.0") || !strings.Contains(err.Error(), "2.0") {
		t.Fatalf("mixed-version AnalogQuery error = %v, want hard error naming 1.0 and 2.0", err)
	}
	priors, _ := s.PriorFor("d", 0.5)
	count := 0
	for _, b := range priors {
		count += b.Count
	}
	if count != 2 {
		t.Fatalf("v1 prior seeds = %d, want 2 (v2 mixed into calibration seeds): %+v", count, priors)
	}

	// Active version mismatch on a single-version store is also a hard error.
	s2 := openTestStore(t)
	_ = s2.UpsertVector(LabeledVector{Ticker: "KX3", VectorVersion: "2.0", Vec: make([]float32, 1024), Domain: "d"})
	_, _ = s2.SetSettleLabel("KX3", 0.5, labelTS, "exchange settle", true)
	if _, err := s2.AnalogQuery(ctx, "d", make([]float32, 1024), labelTS.Add(time.Hour), 5); err == nil ||
		!strings.Contains(err.Error(), "1.0") || !strings.Contains(err.Error(), "2.0") {
		t.Fatalf("version mismatch error = %v, want names both 1.0 and 2.0", err)
	}
	s2.SetVectorVersion("2.0")
	res2, err := s2.AnalogQuery(ctx, "d", make([]float32, 1024), labelTS.Add(time.Hour), 5)
	if err != nil || len(res2.Hits) != 1 || res2.Hits[0].Ticker != "KX3" {
		t.Fatalf("v2 analog hit = %+v err=%v, want KX3", res2.Hits, err)
	}
	// Dimension mismatch on read hard-errors naming both dims.
	if _, err := s2.AnalogQuery(ctx, "d", make([]float32, 8), labelTS.Add(time.Hour), 5); err == nil ||
		!strings.Contains(err.Error(), "8") || !strings.Contains(err.Error(), "1024") {
		t.Fatalf("dimension mismatch read error = %v, want both dims named", err)
	}
	// Dimension mismatch on write is rejected.
	if err := s2.UpsertVector(LabeledVector{Ticker: "KX4", VectorVersion: "2.0", Vec: make([]float32, 8), Domain: "d"}); err == nil {
		t.Fatal("write with wrong dimension for version 2.0 accepted")
	}
}

// §15.7.4 acceptance (M2BC-AUD-03):
//  1. announced-vs-effective: a pending transaction marked Announced before its
//     effective time; the OLD roster fact still holds until effective.
func TestAnnouncedVsEffectiveTrade(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	dirFacts(&s, ctx, SportsRosterFact(ctx, "sports.nfl", "R1", "starter", t0))
	// Announcement at t0+1h, effective t0+48h. Old roster (starter) holds.
	dirFacts(&s, ctx, AnnouncedTradeFact(ctx, "sports.nfl", "R1", "starter", "out", t0.Add(time.Hour), t0.Add(48*time.Hour)))

	state, _ := s.EntityStateAt(ctx, "sports.nfl", "sports.nfl:team:R1", nil, t0.Add(2*time.Hour))
	if len(state) != 2 {
		t.Fatalf("announced state = %d facts, want starter + announced(out)", len(state))
	}
	ann := findFact(state, "out")
	if ann == nil || ann.Effective {
		t.Fatalf("announced fact must be Effective=false: %+v", ann)
	}
	starter := findFact(state, "starter")
	if starter == nil || !starter.Effective {
		t.Fatalf("old roster fact must remain Effective=true until the trade is effective: %+v", starter)
	}
	// After effective: old roster fact is superseded by the out trade.
	after, _ := s.EntityStateAt(ctx, "sports.nfl", "sports.nfl:team:R1", nil, t0.Add(49*time.Hour))
	out := findFact(after, "out")
	if out == nil || !out.Effective {
		t.Fatalf("announced trade must become Effective after effective_at: %+v", after)
	}
}

//  2. alias merge preserving pre-merge facts: facts ingested under a junior id
//     are visible when querying the canonical after MergeEntities.
func TestAliasMergePreservesPreMergeFacts(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	junior, _ := s.GetOrCreateEntity("sports.nfl", "team", "neworleansaints", "test")
	canon, _ := s.GetOrCreateEntity("sports.nfl", "team", "saints", "test")
	_, _ = s.RecordFact(Fact{Domain: "sports.nfl", EntityType: "team", EntityID: junior, Kind: "roster",
		At: t0, EffectiveAt: t0, Source: "official", SourceTier: TierOfficial, Payload: map[string]any{"text": "pre-merge"}})
	_ = s.MergeEntities(junior, canon, "sports.nfl")

	state, err := s.EntityStateAt(ctx, "sports.nfl", canon, nil, t0.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if len(state) != 1 || state[0].EntityID != junior {
		t.Fatalf("pre-merge fact lost after merge (canonical query returned %+v)", state)
	}
}

//  3. 3-day injury chain: questionable (day1) -> DNP announced (day2, effective
//     day3) -> out (day3 superseding). EntityHistory retains the raw chain.
func TestThreeDayInjuryChain(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	d1 := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	d2 := d1.Add(24 * time.Hour)
	d3 := d1.Add(48 * time.Hour)
	ent := "sports.nfl:player:kamara"
	q, _ := s.RecordFact(Fact{Domain: "sports.nfl", EntityType: "player", EntityID: ent, Kind: "injury",
		At: d1, EffectiveAt: d1, Source: "official", SourceTier: TierOfficial, Payload: map[string]any{"text": "questionable"}})
	dnp, _ := s.RecordFact(Fact{Domain: "sports.nfl", EntityType: "player", EntityID: ent, Kind: "injury",
		At: d2, EffectiveAt: d3, Source: "reporter", SourceTier: TierNews, Supersedes: q, Payload: map[string]any{"text": "DNP"}})
	outID, _ := s.RecordFact(Fact{Domain: "sports.nfl", EntityType: "player", EntityID: ent, Kind: "injury",
		At: d3, EffectiveAt: d3, Source: "official", SourceTier: TierOfficial, Supersedes: dnp, Payload: map[string]any{"text": "out"}})
	_ = outID

	mid, _ := s.EntityStateAt(ctx, "sports.nfl", ent, nil, d2.Add(time.Hour))
	if len(mid) != 2 { // questionable (still effective) + DNP (announced — not yet suppressing)
		t.Fatalf("day-2 state = %d facts, want questionable + DNP-announced: %+v", len(mid), mid)
	}
	end, _ := s.EntityStateAt(ctx, "sports.nfl", ent, nil, d3.Add(time.Hour))
	if len(end) != 1 || end[0].Payload["text"] != "out" {
		t.Fatalf("day-3 state = %+v, want only 'out' (chain: questionable < DNP < out)", end)
	}
	hist, _ := s.EntityHistory(ctx, "sports.nfl", ent, d3.Add(time.Hour))
	if len(hist) != 3 {
		t.Fatalf("EntityHistory = %d facts, want the raw 3-row chain", len(hist))
	}
	if hist[0].Payload["text"] != "questionable" || hist[1].Supersedes != q ||
		hist[2].Payload["text"] != "out" || hist[2].Supersedes != dnp {
		t.Fatalf("history chain wrong: %+v", hist)
	}
	_ = q
}

//  4. prop title alias resolution: a raw ("prop title") alias resolves before
//     any provisional entity is created.
func TestRawAliasResolution(t *testing.T) {
	s := openTestStore(t)
	canon, _ := s.GetOrCreateEntity("sports.nfl", "team", "saints", "test")
	_ = s.AddAlias("kamara prop", "sports.nfl", canon, "official")
	resolved, err := s.GetOrCreateEntity("sports.nfl", "team", "kamara prop", "test")
	if err != nil || resolved != canon {
		t.Fatalf("raw alias %q not resolved (got %q err=%v)", "kamara prop", resolved, err)
	}
}

func dirFacts(s **Store, ctx context.Context, f Fact) {
	_, _ = (*s).RecordFact(f)
}

func SportsRosterFact(ctx context.Context, dom, team, status string, at time.Time) Fact {
	return Fact{Domain: dom, EntityType: "team", EntityID: dom + ":team:" + team, Kind: "roster",
		At: at, EffectiveAt: at, Source: "official", SourceTier: TierOfficial, Payload: map[string]any{"text": status}}
}

func AnnouncedTradeFact(ctx context.Context, dom, team, old, new string, at, eff time.Time) Fact {
	_ = ctx
	return Fact{Domain: dom, EntityType: "team", EntityID: dom + ":team:" + team, Kind: "transaction",
		At: at, EffectiveAt: eff, Source: "reporter", SourceTier: TierNews, Payload: map[string]any{"text": new}}
}

func findFact(facts []Fact, text string) *Fact {
	for i := range facts {
		if facts[i].Payload["text"] == text {
			return &facts[i]
		}
	}
	return nil
}

// M3-SPEC §7.4: §15.8 hypotheses/reflections — append-only triggers, auto
// fill->settle resolution, <= 3 point-in-time reflection injection.
func TestHypothesisReflectionLoop(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

	// append-only: DELETE rejected (seed a row first so the trigger fires).
	seed, _ := s.RecordHypothesis(domain.Hypothesis{Ticker: "SEED", Series: "S", Domain: "d",
		PredictedProb: 0.5, EntryPrice: 0.5, CreatedAt: now})
	if _, err := s.db.Exec("DELETE FROM hypotheses"); err == nil || !strings.Contains(err.Error(), "append-only") {
		t.Fatalf("hypotheses DELETE not rejected: %v", err)
	}
	_ = seed

	h1, _ := s.RecordHypothesis(domain.Hypothesis{
		Ticker: "KXA", Series: "KXS", Domain: "sports.nfl", ClaimText: "KXA up",
		PredictedProb: 0.7, EntryPrice: 0.55, CreatedAt: now,
		ResearchPassID: "p-1", ContextFingerprint: "fp-1", SourceTier: "engine",
	})
	h2, _ := s.RecordHypothesis(domain.Hypothesis{
		Ticker: "KXA", Series: "KXS", Domain: "sports.nfl", ClaimText: "KXA up again",
		PredictedProb: 0.9, EntryPrice: 0.6, CreatedAt: now.Add(time.Hour),
		ResearchPassID: "p-2", ContextFingerprint: "fp-2", SourceTier: "operator",
	})

	// Resolve one at settle (outcome 1): brier = (0.7-1)^2 = 0.09.
	settle := now.Add(24 * time.Hour)
	refl, err := s.ResolveHypothesis(h1, 1, settle, "exchange settle", true)
	if err != nil {
		t.Fatal(err)
	}
	if refl.HypID != h1 || refl.BrierDelta < 0.089 || refl.BrierDelta > 0.091 {
		t.Fatalf("reflection brier = %v, want 0.09", refl.BrierDelta)
	}
	if refl.LessonText == "" {
		t.Fatal("reflection lesson empty")
	}
	// Double resolution rejected.
	if _, err := s.ResolveHypothesis(h1, 1, settle.Add(2*time.Hour), "exchange settle", true); err == nil {
		t.Fatal("double resolution accepted")
	}
	// Now resolution + reflection rows exist — DELETE is trigger-rejected.
	if _, err := s.db.Exec(`DELETE FROM hypothesis_resolutions`); err == nil || !strings.Contains(err.Error(), "append-only") {
		t.Fatalf("hypothesis_resolutions DELETE not rejected: %v", err)
	}
	if _, err := s.db.Exec("DELETE FROM reflections"); err == nil || !strings.Contains(err.Error(), "append-only") {
		t.Fatalf("reflections DELETE not rejected: %v", err)
	}

	// Injection: <= 3 reflections where resolved_at <= asOf && tied_out=true.
	openH, _ := s.OpenHypotheses("KXA")
	if len(openH) != 1 || openH[0].HypID != h2 {
		t.Fatalf("open hypotheses = %+v, want only h2", openH)
	}
	refs := s.ReflectionsFor(ctx, "KXS", "sports.nfl", now.Add(30*time.Hour), 3)
	if len(refs) != 1 || refs[0].HypID != h1 {
		t.Fatalf("reflections injection = %+v", refs)
	}
	// before the settle: nothing (I9 no-lookahead).
	if pre := s.ReflectionsFor(ctx, "KXS", "sports.nfl", now.Add(2*time.Hour), 3); len(pre) != 0 {
		t.Fatalf("lookahead reflection served")
	}
	// set tied_out=false: excluded from injection.
	_ = s.exec(`UPDATE reflections SET tied_out=0 WHERE refl_id=?`, refl.ReflID)
	if post := s.ReflectionsFor(ctx, "KXS", "sports.nfl", now.Add(30*time.Hour), 3); len(post) != 0 {
		t.Fatalf("tied_out=false reflection injected")
	}
}
