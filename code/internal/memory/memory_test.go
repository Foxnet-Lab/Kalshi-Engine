package memory

// M2BC-SPEC §4.1: append-only enforcement, no-lookahead (I9), entity
// resolution/merge, analog queries + priors.

import (
	"context"
	"strings"
	"testing"
	"time"

	"kalshi-v2/internal/audit"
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

	// Correction via supersedes: both rows exist, the newer wins downstream.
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
	if len(facts) != 2 {
		t.Fatalf("superseded rows: got %d facts, want 2 (append-only, both live)", len(facts))
	}
	if facts[0].Supersedes != id1 || id2 == id1 {
		t.Fatalf("correction not linked: %+v", facts[0])
	}
}

// I9 no-lookahead: EntityStateAt at t excludes at > t and effective_at > t.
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
	// effective_at in the future but at in the past — excluded at t1.
	factEffFuture := factPast
	factEffFuture.EffectiveAt = t2
	factEffFuture.Payload = map[string]any{"text": "eff-future"}
	_, _ = s.RecordFact(factPast)
	_, _ = s.RecordFact(factFuture)
	_, _ = s.RecordFact(factEffFuture)

	got, err := s.EntityStateAt(ctx, "sports.nfl", "sports.nfl:player:kamara", nil, t1)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Payload["text"] != "past" {
		t.Fatalf("no-lookahead violated (I9): got %+v at t1", got)
	}
	// Unknown kinds are stored raw and returned as-is.
	raw := factPast
	raw.Kind = "novel.kind"
	fid, _ := s.RecordFact(raw)
	_ = fid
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
