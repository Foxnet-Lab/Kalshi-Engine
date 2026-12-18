package research

// §10.5 Change-gated micro-batching + event-level Researcher sharing, extended
// by §10.6 (ADDENDUM-PROPOSAL-v2.9): skip LLM passes when the fingerprint is
// unchanged and mid moved < --research-min-move-cents; run Researcher ONCE per
// series/event_ticker per pass — packed into ONE transport batch across series
// groups (§10.6.1, worker group prompts preferred when contiguous) — then fan
// out communicator+verifier strikes CONCURRENTLY per series group (§10.6.2,
// bounded by --llm-fanout and the per-provider inflight cap, joined before the
// next group). Every ticker still gets its own research.read with a unique
// ResearchPassID; a failing strike never suppresses siblings (I7).

import (
	"context"
	"encoding/json"
	"sync"

	"kalshi-v2/internal/domain"
)

// ChangeGate tracks the last fingerprint + mid per ticker.
type ChangeGate struct {
	mu   sync.Mutex
	last map[string]gateState
}

type gateState struct {
	fp  string
	mid float64
}

func NewChangeGate() *ChangeGate { return &ChangeGate{last: map[string]gateState{}} }

// Changed reports whether a pass should run: unseen ticker, fingerprint
// changed, or mid-price moved >= minMoveCents (§10.5).
func (g *ChangeGate) Changed(ticker, fp string, bid, ask, minMoveCents float64) bool {
	mid := (bid + ask) / 2
	g.mu.Lock()
	defer g.mu.Unlock()
	prev, ok := g.last[ticker]
	g.last[ticker] = gateState{fp: fp, mid: mid}
	if !ok {
		return true
	}
	if prev.fp != fp {
		return true
	}
	delta := prev.mid - mid
	if delta < 0 {
		delta = -delta
	}
	return delta >= minMoveCents/100
}

// BatchItem is one market in a batched pass.
type BatchItem struct {
	Market domain.Market
	Book   domain.Book
	Corr   string
}

// BatchRead processes a batch of markets: deterministic domains short-circuit;
// non-deterministic markets group by series (event_ticker proxy) and share ONE
// Researcher pass — transport-batched across groups (§10.6.1) — then fan out
// communicator+verifier strikes per group concurrently (§10.6.2). Every
// ticker still gets its own research.read with a unique ResearchPassID (I7).
func (p *Pipeline) BatchRead(ctx context.Context, items []BatchItem) {
	// group non-deterministic markets by series (event_ticker proxy)
	type grp struct {
		dom   DomainSpec
		items []BatchItem
	}
	groups := map[string]*grp{}
	var order []string
	for _, it := range items {
		dom := p.reg.Spec(it.Market)
		if dom.Deterministic {
			c := buildContext(it.Market, it.Book, dom, p.feeds, p.mem, p.now())
			_, _, _ = p.deterministicPass(it.Market, c, it.Corr, p.now())
			continue
		}
		g, ok := groups[it.Market.Series]
		if !ok {
			g = &grp{dom: dom}
			groups[it.Market.Series] = g
			order = append(order, it.Market.Series)
		}
		g.items = append(g.items, it)
	}

	// Phase A (§10.6.1): ONE transport-batched Researcher read across all
	// series-group prompts (series-major order — same-series packing first).
	prompts := make([]batchPrompt, 0, len(order))
	for _, series := range order {
		g := groups[series]
		first := g.items[0]
		c0 := buildContext(first.Market, first.Book, g.dom, p.feeds, p.mem, p.now())
		prompts = append(prompts, batchPrompt{
			id: series, corr: first.Corr, prompt: promptFor(roleResearcher, c0.Prompt),
			hash: c0.PromptHash,
		})
	}
	var raws map[string]researcherRaw
	if p.batch != nil {
		raws = p.batch.run(ctx, prompts)
	} else {
		raws = map[string]researcherRaw{}
		for _, it := range prompts {
			raws[it.id] = p.completeSingleResearcher(ctx, it.prompt)
		}
	}

	// Phase B (§10.6.2): per-group, fan out communicator then verifier strikes
	// concurrently (joined before the next group — the researcher read is the
	// ordering point). Failure isolation: a failing strike emits nothing but
	// never suppresses siblings.
	for _, series := range order {
		g := groups[series]
		rr, ok := raws[series]
		if !ok {
			// No researcher result (publish-only path): emit research.read per
			// ticker with p_raw 0 and move on.
			for _, it := range g.items {
				c := buildContext(it.Market, it.Book, g.dom, p.feeds, p.mem, p.now())
				_, _, _ = p.publishOnly(it.Market, c, newPassID(), it.Corr)
			}
			continue
		}
		resOut := rr.raw
		if resOut == "" {
			// Researcher failed (all fallbacks exhausted): publish-only.
			for _, it := range g.items {
				c := buildContext(it.Market, it.Book, g.dom, p.feeds, p.mem, p.now())
				_, _, _ = p.publishOnly(it.Market, c, newPassID(), it.Corr)
			}
			continue
		}
		var rp struct {
			PRaw float64 `json:"p_raw"`
		}
		if json.Unmarshal([]byte(resOut), &rp) != nil || rp.PRaw < 0 || rp.PRaw > 1 {
			rp.PRaw = clamp01(rprop(resOut))
		}

		// Each strike reads ITS OWN context (per-ticker PromptHash +
		// Fingerprint) but SHARES the group's researcher raw (I7: one
		// research.read per ticker with a unique PassID).
		type strikeState struct {
			it     BatchItem
			c      Context
			passID string
			comm   string
		}
		strikes := make([]strikeState, 0, len(g.items))
		for _, it := range g.items {
			c := buildContext(it.Market, it.Book, g.dom, p.feeds, p.mem, p.now())
			strikes = append(strikes, strikeState{it: it, c: c, passID: newPassID()})
		}

		// research.read + Communicator phase (fanned out concurrently, joined
		// before the verifier phase).
		p.fanout(ctx, len(strikes), func(i int) {
			s := &strikes[i]
			p.emit(domain.EvResearchRead, "research", s.it.Market.Ticker, s.it.Corr, domain.ResearchReadPayload{
				PassID: s.passID, Model: rr.model, PRaw: rp.PRaw, PromptHash: s.c.PromptHash,
				ContextFingerprint: s.c.Fingerprint,
			})
			commOut, _, err := p.router.Complete(ctx, promptFor(roleCommunicator, s.c.Prompt)+"\nResearcher raw read: "+resOut)
			if err != nil {
				return
			}
			var cp struct {
				Probability float64 `json:"probability"`
				Confidence  float64 `json:"confidence"`
				Note        string  `json:"note"`
			}
			if json.Unmarshal([]byte(commOut), &cp) != nil {
				cp.Probability, cp.Confidence = rp.PRaw, 0.5
			}
			est := domain.CommunicatorEstimatePayload{PassID: s.passID, Probability: clamp01(cp.Probability), Confidence: clamp01(cp.Confidence), Note: cp.Note}
			p.emit(domain.EvCommunicatorEst, "communicator", s.it.Market.Ticker, s.it.Corr, est)
			s.comm = commOut
			_ = p.underwrite(s.it.Market, s.it.Book, est, s.it.Corr)
		})

		// Verifier phase (fanned out concurrently, joined before the next
		// group — never merged into the communicator call, §10.6.3).
		type verdict struct {
			level      float64
			confidence float64
			model      string
			ok         bool
		}
		out := make([]verdict, len(strikes))
		p.fanout(ctx, len(strikes), func(i int) {
			s := strikes[i]
			if s.comm == "" {
				return // communicator failed — sibling strikes unaffected
			}
			verOut, prov, err := p.router.Complete(ctx, promptFor(roleVerifier, s.c.Prompt)+"\nCommunicator estimate: "+s.comm)
			if err != nil {
				return
			}
			var vp struct {
				Level      float64 `json:"level"`
				Confidence float64 `json:"confidence"`
			}
			if json.Unmarshal([]byte(verOut), &vp) != nil {
				vp.Level, vp.Confidence = 0, 0
			}
			out[i] = verdict{level: clamp01(vp.Level), confidence: clamp01(vp.Confidence), model: prov.Name(), ok: true}
		})
		for i, s := range strikes {
			if !out[i].ok {
				continue
			}
			p.emit(domain.EvVerifierVerdict, "verifier", s.it.Market.Ticker, s.it.Corr, domain.VerifierVerdictPayload{
				Level: out[i].level, Confidence: out[i].confidence, Model: out[i].model})
		}
	}
}

// fanout runs fn(i) for i in [0,n) with at most the pipeline fanout bound
// concurrent, waiting for all (joined before the next group — §10.6.2).
func (p *Pipeline) fanout(ctx context.Context, n int, fn func(i int)) {
	if n <= 0 {
		return
	}
	limit := p.fanoutCap
	if limit <= 0 {
		limit = 4
	}
	sem := make(chan struct{}, limit)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
				fn(i)
			case <-ctx.Done():
			}
		}(i)
	}
	wg.Wait()
}

// completeSingleResearcher is the no-batch fallback for one researcher prompt.
func (p *Pipeline) completeSingleResearcher(ctx context.Context, prompt string) researcherRaw {
	if p.batch == nil || p.router == nil {
		return researcherRaw{}
	}
	return p.batch.completeSingle(ctx, batchPrompt{id: "", prompt: prompt})
}
