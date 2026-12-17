package research

// §10.5 Change-gated micro-batching + event-level Researcher sharing: skip LLM
// passes when the fingerprint is unchanged and mid moved < --research-min-move-
// cents; run Researcher ONCE per series/event_ticker per pass and fan out
// communicator+verifier per strike, preserving a unique ResearchPassID and one
// ResearchReadPayload per ticker (I7).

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
// non-deterministic markets group by series and share ONE Researcher call per
// group (event-level sharing), then fan out per-strike communicator/verifier.
// Every ticker still gets its own research.read with a unique ResearchPassID.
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
	for _, series := range order {
		g := groups[series]
		// Researcher ONCE for the group (event-level sharing — §10.5).
		first := g.items[0]
		c0 := buildContext(first.Market, first.Book, g.dom, p.feeds, p.mem, p.now())
		resOut, prov, err := p.router.Complete(ctx, promptFor(roleResearcher, c0.Prompt))
		if err != nil {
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
		model := prov.Name()
		for _, it := range g.items {
			c := buildContext(it.Market, it.Book, g.dom, p.feeds, p.mem, p.now())
			passID := newPassID()
			p.emit(domain.EvResearchRead, "research", it.Market.Ticker, it.Corr, domain.ResearchReadPayload{
				PassID: passID, Model: model, PRaw: rp.PRaw, PromptHash: c.PromptHash, ContextFingerprint: c.Fingerprint,
			})
			// per-strike communicator + verifier with the shared raw read
			commOut, prov2, err2 := p.router.Complete(ctx, promptFor(roleCommunicator, c.Prompt)+"\nResearcher raw read: "+resOut)
			if err2 != nil {
				continue
			}
			var cp struct {
				Probability float64 `json:"probability"`
				Confidence  float64 `json:"confidence"`
				Note        string  `json:"note"`
			}
			if json.Unmarshal([]byte(commOut), &cp) != nil {
				cp.Probability, cp.Confidence = rp.PRaw, 0.5
			}
			est := domain.CommunicatorEstimatePayload{PassID: passID, Probability: clamp01(cp.Probability), Confidence: clamp01(cp.Confidence), Note: cp.Note}
			p.emit(domain.EvCommunicatorEst, "communicator", it.Market.Ticker, it.Corr, est)
			verOut, prov3, err3 := p.router.Complete(ctx, promptFor(roleVerifier, c.Prompt)+"\nCommunicator estimate: "+commOut)
			if err3 != nil {
				continue
			}
			var vp struct {
				Level      float64 `json:"level"`
				Confidence float64 `json:"confidence"`
			}
			if json.Unmarshal([]byte(verOut), &vp) != nil {
				vp.Level, vp.Confidence = cp.Probability, cp.Confidence
			}
			p.emit(domain.EvVerifierVerdict, "verifier", it.Market.Ticker, it.Corr, domain.VerifierVerdictPayload{
				Level: clamp01(vp.Level), Confidence: clamp01(vp.Confidence), Model: prov3.Name()})
			// M4H2-AUD-02: underwrite with the STRIKE'S OWN corr so the signal
			// loop matches accs[corr|ticker] 1:1 (no findByTicker fallback).
			_ = p.underwrite(it.Market, it.Book, est, it.Corr)
			_ = prov2
		}
	}
}
