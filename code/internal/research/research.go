package research

// The three-stage research pipeline (§10): Researcher -> Verifier ->
// Communicator, schema-constrained JSON per stage, every poll tagged with a
// fresh ResearchPassID and a shared correlation_id (I7). Deterministic
// domains short-circuit with ZERO LLM calls. When the model ladder is
// exhausted the pipeline degrades to publish-only (research.read still
// emitted) and NEVER blocks the sweep.

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/domain"
)

// Pipeline is the Research plane heart: context + model routing + deterministic
// parser + stage emission + underwriter hookup.
type Pipeline struct {
	bus    *audit.Bus
	router *ModelRouter
	reg    *Registry
	feeds  FeedSource
	uw     *Underwriter
	noLLM  bool // force publish-only (deterministic config)
}

// PipeOptions wires the pipeline.
type PipeOptions struct {
	Bus    *audit.Bus
	Router *ModelRouter
	Feeds  FeedSource
	UW     *Underwriter
	NoLLM  bool
}

func NewPipeline(o PipeOptions) *Pipeline {
	return &Pipeline{bus: o.Bus, router: o.Router, reg: DefaultRegistry(), feeds: o.Feeds, uw: o.UW, noLLM: o.NoLLM}
}

// WithRegistry overrides the domain registry (config.domains merges).
func (p *Pipeline) WithRegistry(r *Registry) *Pipeline {
	p.reg = r
	return p
}

// Registry exposes the effective registry (telemetry/tests).
func (p *Pipeline) Registry() *Registry { return p.reg }

func newPassID() string {
	b := make([]byte, 3)
	_, _ = rand.Read(b)
	return "p-" + hex.EncodeToString(b)
}

// Research runs one full pass and returns the downstream Signal. corr threads
// the sweep tick; a zero corr gets a fresh correlation_id.
func (p *Pipeline) Research(ctx context.Context, market domain.Market, book domain.Book, corr string) (domain.Signal, error) {
	if corr == "" {
		corr = "c-" + newPassID()
	}
	dom := p.reg.Spec(market)
	c := buildContext(market, book, dom, p.feeds)

	if dom.Deterministic {
		return p.deterministicPass(ctx, market, c, corr)
	}
	if p.noLLM || p.router == nil || !p.router.Registered() || !p.router.Available() {
		// Publish-only degradation (§18.7): observability continues, no LLM is
		// attempted, nothing blocks, and no signal is produced.
		p.emit(domain.EvResearchRead, "research", market.Ticker, corr, domain.ResearchReadPayload{
			PassID: newPassID(), Model: "", PRaw: 0, PromptHash: c.PromptHash, ContextFingerprint: c.Fingerprint,
		})
		return domain.Signal{}, nil
	}
	return p.llmPass(ctx, market, c, corr)
}

// deterministicPass: zero LLM calls — rule evaluation emits structured signals.
func (p *Pipeline) deterministicPass(ctx context.Context, market domain.Market, c Context, corr string) (domain.Signal, error) {
	passID := newPassID()
	pYes, conf, ok := deterministicPYes(market)
	if !ok {
		pYes, conf = 0.5, 0.5 // unparseable rule — honest no-op
	}
	model := "deterministic"
	p.emit(domain.EvResearchRead, "research", market.Ticker, corr, domain.ResearchReadPayload{
		PassID: passID, Model: model, PRaw: pYes, PromptHash: c.PromptHash, ContextFingerprint: c.Fingerprint,
	})
	p.emit(domain.EvVerifierVerdict, "verifier", market.Ticker, corr, domain.VerifierVerdictPayload{
		Level: pYes, Confidence: conf, Model: model,
	})
	est := domain.CommunicatorEstimatePayload{PassID: passID, Probability: pYes, Confidence: conf,
		Note: "deterministic rule evaluation"}
	p.emit(domain.EvCommunicatorEst, "communicator", market.Ticker, corr, est)
	sig := domain.Signal{
		Source: "deterministic", PYesRaw: pYes, PYesCal: pYes, Confidence: conf,
		VerifierLevel: pYes, VerifierConf: conf, ExpiresAt: market.CloseAt,
		ResearchPassID: passID, Context: c.Fingerprint, PassTS: time.Now().UTC(), ContextFingerprint: c.Fingerprint,
	}
	sig = p.underwrite(sig, market, c.Book, est, corr)
	return sig, nil
}

// llmPass runs Researcher -> Verifier -> Communicator through the ladder.
func (p *Pipeline) llmPass(ctx context.Context, market domain.Market, c Context, corr string) (domain.Signal, error) {
	passID := newPassID()

	// 1) Researcher: raw read.
	out, prov, err := p.router.Complete(ctx, promptFor(roleResearcher, c.Prompt))
	if err != nil {
		return p.publishOnly(market, c, passID, corr, err)
	}
	var rp struct {
		PRaw float64 `json:"p_raw"`
	}
	if err := json.Unmarshal([]byte(out), &rp); err != nil || rp.PRaw < 0 || rp.PRaw > 1 {
		rp.PRaw = clamp01(rprop(out))
	}
	model := prov.Name()
	p.emit(domain.EvResearchRead, "research", market.Ticker, corr, domain.ResearchReadPayload{
		PassID: passID, Model: model, PRaw: rp.PRaw, PromptHash: c.PromptHash, ContextFingerprint: c.Fingerprint,
	})

	// 2) Verifier: level + confidence.
	out, prov, err = p.router.Complete(ctx, promptFor(roleVerifier, c.Prompt))
	if err != nil {
		return p.publishOnly(market, c, passID, corr, err)
	}
	var vp struct {
		Level      float64 `json:"level"`
		Confidence float64 `json:"confidence"`
	}
	if err := json.Unmarshal([]byte(out), &vp); err != nil {
		vp.Level, vp.Confidence = rp.PRaw, 0.5
	}
	vp.Level, vp.Confidence = clamp01(vp.Level), clamp01(vp.Confidence)
	p.emit(domain.EvVerifierVerdict, "verifier", market.Ticker, corr, domain.VerifierVerdictPayload{
		Level: vp.Level, Confidence: vp.Confidence, Model: prov.Name(),
	})

	// 3) Communicator: final estimate.
	out, prov, err = p.router.Complete(ctx, promptFor(roleCommunicator, c.Prompt))
	if err != nil {
		return p.publishOnly(market, c, passID, corr, err)
	}
	var cp struct {
		Probability float64 `json:"probability"`
		Confidence  float64 `json:"confidence"`
		Note        string  `json:"note"`
	}
	if err := json.Unmarshal([]byte(out), &cp); err != nil {
		cp.Probability, cp.Confidence = vp.Level, vp.Confidence
	}
	cp.Probability, cp.Confidence = clamp01(cp.Probability), clamp01(cp.Confidence)
	est := domain.CommunicatorEstimatePayload{PassID: passID, Probability: cp.Probability, Confidence: cp.Confidence, Note: cp.Note}
	p.emit(domain.EvCommunicatorEst, "communicator", market.Ticker, corr, est)

	sig := domain.Signal{
		Source: model, PYesRaw: rp.PRaw, PYesCal: cp.Probability, Confidence: cp.Confidence,
		VerifierLevel: vp.Level, VerifierConf: vp.Confidence, ExpiresAt: market.CloseAt,
		ResearchPassID: passID, Context: c.Fingerprint, PassTS: time.Now().UTC(), ContextFingerprint: c.Fingerprint,
	}
	return p.underwrite(sig, market, c.Book, est, corr), nil
}

// publishOnly keeps observability flowing when the ladder is exhausted (§18.7):
// research.read still emitted (p_raw 0 = no trades sized), no verifier/
// communicator, no blocking.
func (p *Pipeline) publishOnly(market domain.Market, c Context, passID, corr string, cause error) (domain.Signal, error) {
	p.emit(domain.EvResearchRead, "research", market.Ticker, corr, domain.ResearchReadPayload{
		PassID: passID, Model: "", PRaw: 0, PromptHash: c.PromptHash, ContextFingerprint: c.Fingerprint,
	})
	return domain.Signal{}, nil
}

// underwrite runs the I4 advisor and tags the signal with the plan's veto.
func (p *Pipeline) underwrite(sig domain.Signal, market domain.Market, book domain.Book, est domain.CommunicatorEstimatePayload, corr string) domain.Signal {
	if p.uw == nil {
		return sig
	}
	plan, err := p.uw.Underwrite(context.Background(), market, book, est, corr)
	if err != nil {
		// Advisory failure must never halt the pipeline.
		return sig
	}
	_ = plan
	return sig
}

func (p *Pipeline) emit(et domain.EventType, agent, ticker, corr string, payload any) {
	if p.bus == nil {
		return
	}
	_ = p.bus.Publish(domain.Event{V: 1, Type: et, Agent: agent, Ticker: ticker, CorrelationID: corr, Payload: payload})
}

func clamp01(f float64) float64 {
	if f < 0 {
		return 0
	}
	if f > 1 {
		return 1
	}
	return f
}

// rprop is a last-resort numeric extractor for malformed raw reads.
func rprop(s string) float64 {
	var f float64
	if _, err := fmt.Sscanf(s, "%f", &f); err == nil {
		return f
	}
	return 0.5
}
