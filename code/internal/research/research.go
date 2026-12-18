package research

// The three-stage research pipeline (§10): Researcher -> Communicator ->
// Verifier (per §10 — prior-stage JSON outputs thread into the next prompt,
// M2-AUD-03), schema-constrained JSON per stage, every poll tagged with a
// fresh ResearchPassID and a shared correlation_id (I7). Deterministic
// domains short-circuit with ZERO LLM calls. When the model ladder is
// exhausted the pipeline degrades to publish-only (research.read still
// emitted) and NEVER blocks the sweep. Research is advisory-only for the
// budget: the returned UnderwritePlan is consumed by gate 9, which meters
// approved placements via Underwriter.CommitPlacement (I4, M2-AUD-03).

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/domain"
)

// Pipeline is the Research plane heart: context + model routing + deterministic
// parser + stage emission + underwriter hookup. A clock can be injected
// (WithClock) for deterministic no-lookahead tests (M2BC-SPEC §3).
type Pipeline struct {
	bus    *audit.Bus
	router *ModelRouter
	reg    *Registry
	feeds  FeedSource
	uw     *Underwriter
	mem    MemoryProvider // nil-safe (memory plane optional)
	clock  func() time.Time
	noLLM  bool // force publish-only (deterministic config)

	batch     *batchRunner // §10.6.1 transport batching (nil when disabled)
	fanoutCap int          // §10.6.2 bound for concurrent strike calls
}

// PipeOptions wires the pipeline.
type PipeOptions struct {
	Bus    *audit.Bus
	Router *ModelRouter
	Feeds  FeedSource
	UW     *Underwriter
	Mem    MemoryProvider
	NoLLM  bool

	// BatchRequestSize is the §10.6.1 transport-batch size (default 8, range
	// 1–16; 1 disables transport batching). 0 = default.
	BatchRequestSize int
	// Fanout is the §10.6.2 outer bound on concurrent per-strike calls
	// (default 4, max 8; the per-provider inflight cap still applies).
	Fanout int
}

func NewPipeline(o PipeOptions) *Pipeline {
	fanout := o.Fanout
	if fanout <= 0 {
		fanout = 4
	}
	if fanout > 8 {
		fanout = 8
	}
	p := &Pipeline{bus: o.Bus, router: o.Router, reg: DefaultRegistry(), feeds: o.Feeds,
		uw: o.UW, mem: o.Mem, clock: time.Now, noLLM: o.NoLLM, fanoutCap: fanout}
	if o.Router != nil {
		bs := o.BatchRequestSize
		if bs <= 0 {
			bs = defaultBatchRequestSize
		}
		p.batch = newBatchRunner(o.Router, o.Bus, bs)
	}
	return p
}

// WithClock injects a clock for deterministic point-in-time tests (I9).
func (p *Pipeline) WithClock(f func() time.Time) *Pipeline {
	p.clock = f
	return p
}

func (p *Pipeline) now() time.Time {
	if p.clock != nil {
		return p.clock().UTC()
	}
	return time.Now().UTC()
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

// Research runs one full pass and returns the downstream Signal plus the
// advisory UnderwritePlan (gate 9 consumes it to meter placements — I4).
// corr threads the sweep tick; a zero corr gets a fresh correlation_id.
func (p *Pipeline) Research(ctx context.Context, market domain.Market, book domain.Book, corr string) (domain.Signal, domain.UnderwritePlan, error) {
	if corr == "" {
		corr = "c-" + newPassID()
	}
	now := p.now()
	dom := p.reg.Spec(market)
	c := buildContext(market, book, dom, p.feeds, p.mem, now)

	if dom.Deterministic {
		return p.deterministicPass(market, c, corr, now)
	}
	if p.noLLM || p.router == nil || !p.router.Registered() || !p.router.Available() {
		// Publish-only degradation (§18.7): observability continues, no LLM is
		// attempted, nothing blocks, and no signal is produced.
		p.emit(domain.EvResearchRead, "research", market.Ticker, corr, domain.ResearchReadPayload{
			PassID: newPassID(), Model: "", PRaw: 0, PromptHash: c.PromptHash, ContextFingerprint: c.Fingerprint,
		})
		return domain.Signal{}, domain.UnderwritePlan{}, nil
	}
	return p.llmPass(ctx, market, c, corr, now)
}

// deterministicPass: zero LLM calls — rule evaluation emits structured signals.
func (p *Pipeline) deterministicPass(market domain.Market, c Context, corr string, now time.Time) (domain.Signal, domain.UnderwritePlan, error) {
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
		ResearchPassID: passID, Context: c.Fingerprint, PassTS: now, ContextFingerprint: c.Fingerprint,
	}
	plan := p.underwrite(market, c.Book, est, corr)
	return sig, plan, nil
}

// llmPass runs Researcher -> Communicator -> Verifier through the ladder;
// each stage's JSON output threads into the NEXT stage's prompt (§10,
// M2-AUD-03) instead of sending the identical context to all three.
func (p *Pipeline) llmPass(ctx context.Context, market domain.Market, c Context, corr string, now time.Time) (domain.Signal, domain.UnderwritePlan, error) {
	passID := newPassID()

	// 1) Researcher: raw read from the context bundle.
	resOut, prov, err := p.router.Complete(ctx, promptFor(roleResearcher, c.Prompt))
	if err != nil {
		return p.publishOnly(market, c, passID, corr)
	}
	var rp struct {
		PRaw float64 `json:"p_raw"`
	}
	if err := json.Unmarshal([]byte(resOut), &rp); err != nil || rp.PRaw < 0 || rp.PRaw > 1 {
		rp.PRaw = clamp01(rprop(resOut))
	}
	model := prov.Name()
	p.emit(domain.EvResearchRead, "research", market.Ticker, corr, domain.ResearchReadPayload{
		PassID: passID, Model: model, PRaw: rp.PRaw, PromptHash: c.PromptHash, ContextFingerprint: c.Fingerprint,
	})

	// 2) Communicator: probability + confidence threaded with the researcher raw.
	commPrompt := promptFor(roleCommunicator, c.Prompt) + "\nResearcher raw read: " + resOut
	commOut, prov, err := p.router.Complete(ctx, commPrompt)
	if err != nil {
		return p.publishOnly(market, c, passID, corr)
	}
	var cp struct {
		Probability float64 `json:"probability"`
		Confidence  float64 `json:"confidence"`
		Note        string  `json:"note"`
	}
	if err := json.Unmarshal([]byte(commOut), &cp); err != nil {
		cp.Probability, cp.Confidence = rp.PRaw, 0.5
	}
	cp.Probability, cp.Confidence = clamp01(cp.Probability), clamp01(cp.Confidence)
	est := domain.CommunicatorEstimatePayload{PassID: passID, Probability: cp.Probability, Confidence: cp.Confidence, Note: cp.Note}
	p.emit(domain.EvCommunicatorEst, "communicator", market.Ticker, corr, est)

	// 3) Verifier: level + confidence threaded with the communicator estimate.
	verPrompt := promptFor(roleVerifier, c.Prompt) + "\nCommunicator estimate: " + commOut
	verOut, prov, err := p.router.Complete(ctx, verPrompt)
	if err != nil {
		return p.publishOnly(market, c, passID, corr)
	}
	var vp struct {
		Level      float64 `json:"level"`
		Confidence float64 `json:"confidence"`
	}
	if err := json.Unmarshal([]byte(verOut), &vp); err != nil {
		vp.Level, vp.Confidence = cp.Probability, cp.Confidence
	}
	vp.Level, vp.Confidence = clamp01(vp.Level), clamp01(vp.Confidence)
	p.emit(domain.EvVerifierVerdict, "verifier", market.Ticker, corr, domain.VerifierVerdictPayload{
		Level: vp.Level, Confidence: vp.Confidence, Model: prov.Name(),
	})

	sig := domain.Signal{
		Source: model, PYesRaw: rp.PRaw, PYesCal: cp.Probability, Confidence: cp.Confidence,
		VerifierLevel: vp.Level, VerifierConf: vp.Confidence, ExpiresAt: market.CloseAt,
		ResearchPassID: passID, Context: c.Fingerprint, PassTS: now, ContextFingerprint: c.Fingerprint,
	}
	return sig, p.underwrite(market, c.Book, est, corr), nil
}

// publishOnly keeps observability flowing when the ladder is exhausted (§18.7):
// research.read still emitted (p_raw 0 = no trades sized), no verifier/
// communicator, no blocking.
func (p *Pipeline) publishOnly(market domain.Market, c Context, passID, corr string) (domain.Signal, domain.UnderwritePlan, error) {
	p.emit(domain.EvResearchRead, "research", market.Ticker, corr, domain.ResearchReadPayload{
		PassID: passID, Model: "", PRaw: 0, PromptHash: c.PromptHash, ContextFingerprint: c.Fingerprint,
	})
	return domain.Signal{}, domain.UnderwritePlan{}, nil
}

// underwrite runs the I4 advisory (never meters the budget — gate 9 calls
// CommitPlacement on an actual placement). Advisory failure never halts.
func (p *Pipeline) underwrite(market domain.Market, book domain.Book, est domain.CommunicatorEstimatePayload, corr string) domain.UnderwritePlan {
	if p.uw == nil {
		return domain.UnderwritePlan{}
	}
	plan, err := p.uw.Underwrite(context.Background(), market, book, est, corr)
	if err != nil {
		return domain.UnderwritePlan{}
	}
	return plan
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
	if i := strings.LastIndex(s, ":"); i >= 0 {
		s = s[i+1:]
	}
	var f float64
	if _, err := fmt.Sscanf(s, "%f", &f); err == nil {
		return f
	}
	return 0.5
}
