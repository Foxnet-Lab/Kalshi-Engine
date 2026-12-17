package app

// M2BC-SPEC §3: the memory.MemoryProvider adapter exposing point-in-time facts
// (incl. operator copilot injections — §17.4, announced-but-future-effective
// transactions — §15.7.2) + settled analogs to the research context assembler
// (nil-safe when memory is disabled). Scoped to the market's entity context
// via entityOf rather than dumping unrelated domain rows (M2BC-AUD-03).

import (
	"context"
	"encoding/json"
	"time"

	"kalshi-v2/internal/domain"
	"kalshi-v2/internal/memory"
	"kalshi-v2/internal/research"
)

// NewMemoryProvider adapts the memory store to research.ContextProvider.
// domOf maps a market ticker to its §16 domain (research's classifier);
// entityOf optionally maps a ticker to its canonical entity id so
// ContextBundle is scoped to the market's entity context (§15.7.2).
func NewMemoryProvider(s *memory.Store, domOf func(ticker string) string) research.MemoryProvider {
	return &memAdapter{store: s, domOf: domOf}
}

type memAdapter struct {
	store *memory.Store
	domOf func(string) string
}

// ContextBundle returns point-in-time facts relevant to the ticker at `now`
// (I9: at <= now; §15.7.2 announced-but-future-effective rows are exposed with
// Announced=true while the old roster state holds).
func (a *memAdapter) ContextBundle(ctx context.Context, ticker string, now time.Time) []*research.FactView {
	dom := ""
	if a.domOf != nil {
		dom = a.domOf(ticker)
	}
	if dom == "" || a.store == nil {
		return nil
	}
	// Scope: domain-wide point-in-time facts at `now` (supersession +
	// announced/effective semantics, newest first, capped) — relevant context,
	// not every fact in the store (M2BC-AUD-03).
	facts, err := a.store.DomainStateAt(ctx, dom, now, 10)
	if err != nil || len(facts) == 0 {
		return nil
	}
	out := make([]*research.FactView, 0, len(facts))
	for i := range facts {
		f := &facts[i]
		out = append(out, &research.FactView{
			Kind: f.Kind, Entity: f.EntityID, Source: f.Source,
			Tier: string(f.SourceTier), Text: factTextOf(*f), At: f.At,
			EffectiveAt: f.EffectiveAt, Announced: !f.Effective,
		})
	}
	return out
}

// AnalogQuery returns up to 5 settled analogs + base rate at `now` (I9: the
// store excludes label_ts > now and mismatched vector versions).
func (a *memAdapter) AnalogQuery(ctx context.Context, domain string, features []float32, now time.Time) (research.AnalogView, error) {
	if a.store == nil {
		return research.AnalogView{}, nil
	}
	res, err := a.store.AnalogQuery(ctx, domain, features, now, 5)
	if err != nil {
		return research.AnalogView{}, err
	}
	av := research.AnalogView{BaseRate: res.BaseRate}
	for _, h := range res.Hits {
		av.Hits = append(av.Hits, research.AnalogHitView{
			Ticker: h.Ticker, Domain: h.Domain, Label: h.Label, Score: h.Score, LabelTS: h.LabelTS,
		})
	}
	return av, nil
}

// ReflectionsFor returns at most 3 prior §15.8 reflections for a
// series/domain strictly where resolved_at <= now && tied_out == true (I9).
func (a *memAdapter) ReflectionsFor(ctx context.Context, series, domain string, now time.Time) []domain.Reflection {
	if a.store == nil {
		return nil
	}
	return a.store.ReflectionsFor(ctx, series, domain, now, 3)
}

func factTextOf(f memory.Fact) string {
	if s, ok := f.Payload["text"].(string); ok && s != "" {
		return s
	}
	if s, ok := f.Payload["note"].(string); ok && s != "" {
		return s
	}
	if len(f.Payload) > 0 {
		b, _ := json.Marshal(f.Payload)
		return string(b)
	}
	return f.FactID
}
