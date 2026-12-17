// Package research implements the M2 Research plane (§10/§13/§16): context
// assembly from canonical Kalshi feeds, the deterministic rule parser, the
// three-stage LLM pipeline (Researcher -> Verifier -> Communicator) with §18.7
// ladder/circuit-breaker resilience, and the v2 Underwriter (I4). Research
// NEVER blocks the market sweep: passes run concurrently and degrade to
// publish-only when the model ladder is exhausted.
package research

import (
	"context"
	"crypto/sha256"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"kalshi-v2/internal/config"
	"kalshi-v2/internal/domain"
	"kalshi-v2/internal/embed"
)

// DomainSpec is one §16 registry entry (config.domains overrides merge in).
type DomainSpec struct {
	Name          string
	Deterministic bool     // rule-solver: zero LLM calls (§10)
	Feeds         []string // context feed ids consumed by this domain
	EmbedFeatures string
	LabelSource   string
	FactKinds     []string
}

// Registry is the §16 domain registry (data-driven; config.domains override).
type Registry struct {
	specs map[string]DomainSpec
}

// DefaultRegistry builds the §16 table. Feed ids reference the canonical feed
// specs in feeds.go; empty feed sets mean "context comes from the memory plane
// analog (M2b) / copilot facts (M2c), kept nil-safe until then".
func DefaultRegistry() *Registry {
	r := &Registry{specs: map[string]DomainSpec{}}
	sports := []string{"sports.nfl", "sports.nba", "sports.mlb", "sports.nhl", "sports.ncaa", "sports.soccer"}
	for _, s := range sports {
		// M2-AUD-07: batch + forecast added so buildContext injects their
		// polled observations alongside the per-milestone feeds.
		r.specs[s] = DomainSpec{Name: s,
			Feeds:       []string{"sports.game_stats", "sports.events", "live_data.batch", "sports.forecast"},
			LabelSource: "league.pbp", FactKinds: []string{"injury", "roster", "lineup", "score", "stat"}}
	}
	r.specs["weather"] = DomainSpec{Name: "weather", Feeds: []string{"weather.venue", "weather.calibrations"},
		LabelSource: "weather.service", FactKinds: []string{"temperature", "observation"}}
	r.specs["politics"] = DomainSpec{Name: "politics", LabelSource: "election.results", FactKinds: []string{"poll", "news"}}
	r.specs["crypto"] = DomainSpec{Name: "crypto", LabelSource: "exchange.index", FactKinds: []string{"price", "funding"}}
	r.specs["econ.macro"] = DomainSpec{Name: "econ.macro", LabelSource: "bls.fed.release", FactKinds: []string{"calendar", "forecast"}}
	r.specs["fx"] = DomainSpec{Name: "fx", LabelSource: "official.fix", FactKinds: []string{"feed", "centralbank"}}
	r.specs["disasters"] = DomainSpec{Name: "disasters", LabelSource: "agency.records", FactKinds: []string{"event"}}
	r.specs["space"] = DomainSpec{Name: "space", LabelSource: "agency.records", FactKinds: []string{"launch"}}
	r.specs["science"] = DomainSpec{Name: "science", LabelSource: "official.announcement", FactKinds: []string{"news", "preprint"}}
	r.specs["entertainment"] = DomainSpec{Name: "entertainment", LabelSource: "official.results", FactKinds: []string{"boxoffice", "odds"}}
	r.specs["health.policy"] = DomainSpec{Name: "health.policy", LabelSource: "agency.data", FactKinds: []string{"news"}}
	r.specs["financials"] = DomainSpec{Name: "financials", LabelSource: "official.filings", FactKinds: []string{"estimates", "filings"}}
	r.specs["deterministic"] = DomainSpec{Name: "deterministic", Deterministic: true, LabelSource: "rule.evaluation"}
	return r
}

// Merge applies config.domains overrides (§16: entries override/extend built-ins).
func (r *Registry) Merge(domains map[string]config.DomainCfg) *Registry {
	for name, c := range domains {
		spec, ok := r.specs[name]
		if !ok {
			spec = DomainSpec{Name: name}
		}
		if c.Feeds != nil {
			spec.Feeds = append([]string(nil), c.Feeds...)
		}
		if c.EmbedFeatures != "" {
			spec.EmbedFeatures = c.EmbedFeatures
		}
		if c.LabelSource != "" {
			spec.LabelSource = c.LabelSource
		}
		if c.FactKinds != nil {
			spec.FactKinds = append([]string(nil), c.FactKinds...)
		}
		for i, f := range spec.Feeds {
			if f == "" {
				spec.Feeds = append(spec.Feeds[:i], spec.Feeds[i+1:]...)
			}
		}
		r.specs[name] = spec
	}
	return r
}

// Spec classifies a market to its §16 domain (heuristic over category/ticker —
// documented in-line; Kalshi category strings are stable-ish, e.g.
// "KalshiWeather", "Sports-NFL", "Politics"). M2-AUD-02: the `kxd` ticker
// prefix is NOT a deterministic marker — KXDJIA (Dow Jones) / KXDEBT (debt)
// are index markets, not arithmetic-rule markets — so only explicit
// math/deterministic markers route to the rule solver.
func (r *Registry) Spec(market domain.Market) DomainSpec {
	c := strings.ToLower(market.Category + " " + market.Ticker + " " + market.Rules)
	switch {
	case strings.Contains(c, "deterministic") || strings.Contains(c, "kmath") ||
		strings.Contains(c, "math") || strings.Contains(c, "1+1") || strings.Contains(c, "2+2"):
		return r.specs["deterministic"]
	case strings.Contains(c, "weather"):
		return r.specs["weather"]
	case strings.Contains(c, "nfl"):
		return r.specs["sports.nfl"]
	case strings.Contains(c, "nba"):
		return r.specs["sports.nba"]
	case strings.Contains(c, "mlb"):
		return r.specs["sports.mlb"]
	case strings.Contains(c, "nhl"):
		return r.specs["sports.nhl"]
	case strings.Contains(c, "ncaa") || strings.Contains(c, "college"):
		return r.specs["sports.ncaa"]
	case strings.Contains(c, "soccer"):
		return r.specs["sports.soccer"]
	case strings.Contains(c, "sport"):
		return r.specs["sports.nfl"]
	case strings.Contains(c, "politic") || strings.Contains(c, "elect") || strings.Contains(c, "race"):
		return r.specs["politics"]
	case strings.Contains(c, "crypto") || strings.Contains(c, "btc") || strings.Contains(c, "eth"):
		return r.specs["crypto"]
	case strings.Contains(c, "cpi") || strings.Contains(c, "inflation") || strings.Contains(c, "macro") || strings.Contains(c, "econ"):
		return r.specs["econ.macro"]
	case strings.Contains(c, "fx") || strings.Contains(c, "forex"):
		return r.specs["fx"]
	}
	if s, ok := r.specs["general"]; ok {
		return s
	}
	return DomainSpec{Name: "general"}
}

// FeedSource is the context-side view of the feed plane (I9: stale feeds are
// excluded and surfaced via a feed.stale banner).
type FeedSource interface {
	Latest(feedID string) []domain.FeedObservationPayload
	Stale(feedID string) bool
}

// MemoryProvider is the nil-safe §15.5/§17.4 memory injector (M2BC-SPEC §3):
// point-in-time facts (including operator copilot injections) and up to 5
// settled analogs flow into the context bundle. Nil when memory is disabled.
type MemoryProvider interface {
	// ContextBundle returns point-in-time facts for a market (ticker-derived
	// entity), at `now` (I9: at/effective_at <= now).
	ContextBundle(ctx context.Context, ticker string, now time.Time) []*FactView
	// AnalogQuery returns up to 5 settled analogs + base rate at `now`.
	AnalogQuery(ctx context.Context, domain string, features []float32, now time.Time) (AnalogView, error)
}

// FactView is the research-side view of a stored fact. Announced marks a
// §15.7.2 announced-but-future-effective transaction (at <= now, effective_at
// > now) — visible to research while the old roster state still applies.
type FactView struct {
	Kind        string
	Entity      string
	Source      string
	Tier        string
	Text        string
	At          time.Time
	EffectiveAt time.Time
	Announced   bool
}

// AnalogView is the research-side view of an analog query result.
type AnalogView struct {
	BaseRate float64
	Hits     []AnalogHitView
}

// AnalogHitView is one settled analog (score = cosine similarity).
type AnalogHitView struct {
	Ticker  string
	Domain  string
	Label   float64
	Score   float64
	LabelTS time.Time
}

// analogFeatures mirrors embed's 4-channel probe (identity, context, market
// state, research state) via the SHARED encoder — M2BC-AUD-01: query-time
// encoding is exactly index-time encoding (embed.EncodeVector), so cosine
// similarity across planes is meaningful.
func analogFeatures(dom DomainSpec, fp string, book domain.Book) []float32 {
	return embed.EncodeVector(embed.VectorInput{
		Domain: dom.Name, Fingerprint: fp, Book: book, PRaw: 0.5, Conf: 0.5,
	}, embed.VectorVersion)
}

// Context is one assembled, point-in-time-readable context bundle (§16/§10).
// Fingerprint is the pipe-joined "key:value" tag string (§14 example:
// "weather:WPB|injury:kamara-out"); PromptHash is the stable SHA-256 of the
// exact prompt text sent to the model (I7). Facts/Analogs carry the retrieved
// memory rows so renderPrompt can render them deterministically (M2BC-AUD-01:
// everything in the fingerprint is rendered in the prompt).
type Context struct {
	Domain      DomainSpec
	Market      domain.Market
	Book        domain.Book
	Obs         []domain.FeedObservationPayload
	Facts       []*FactView
	Analogs     []AnalogHitView
	AnalogBase  float64
	Parts       []string
	Fingerprint string
	Prompt      string
	PromptHash  string
}

// buildContext assembles the bundle: current non-stale feed observations for
// the domain (point-in-time — I9), memory facts + settled analogs (nil-safe,
// M2BC §3 — copilot injections are immediately visible), market/status/book
// tags, then fingerprints.
func buildContext(market domain.Market, book domain.Book, dom DomainSpec, feeds FeedSource, mem MemoryProvider, now time.Time) Context {
	c := Context{Domain: dom, Market: market, Book: book}
	var parts []string
	for _, fid := range dom.Feeds {
		if feeds == nil {
			continue
		}
		if feeds.Stale(fid) {
			continue // I9: excluded from the bundle (banner emitted by the registry)
		}
		for _, o := range feeds.Latest(fid) {
			c.Obs = append(c.Obs, o)
			key := o.Key
			if key == "" {
				key = o.FeedID
			}
			val := fmt.Sprintf("%.2f", o.Value)
			if o.Text != "" {
				val = o.Text
			}
			parts = append(parts, key+":"+val)
		}
	}
	switch {
	case book.YesBid != nil:
		parts = append(parts, fmt.Sprintf("bid:%.2f", *book.YesBid))
	case book.YesAsk > 0:
		parts = append(parts, fmt.Sprintf("ask:%.2f", book.YesAsk))
	}
	parts = append(parts, "status:"+market.Status)
	baseFP := strings.Join(parts, "|")

	// Memory grounds (nil-safe): point-in-time facts (incl. copilot operator
	// injections — §17.4, announced-but-future-effective transactions §15.7.2)
	// and up to 5 settled analogs at `now` (I9). Retrieved rows are stored on
	// the Context so renderPrompt renders them deterministically (M2BC-AUD-01).
	if mem != nil {
		ctx := context.Background()
		if facts := mem.ContextBundle(ctx, market.Ticker, now); len(facts) > 0 {
			c.Facts = append(c.Facts, facts...)
			for _, f := range c.Facts {
				text := strings.TrimSpace(f.Text)
				if text == "" {
					text = f.Source
				}
				parts = append(parts, "fact:"+f.Kind+":"+text)
			}
		}
		if res, err := mem.AnalogQuery(ctx, dom.Name, analogFeatures(dom, baseFP, book), now); err == nil && len(res.Hits) > 0 {
			c.Analogs = append(c.Analogs, res.Hits...)
			c.AnalogBase = res.BaseRate
			for _, h := range c.Analogs {
				parts = append(parts, fmt.Sprintf("analog:%s=%.2f", h.Ticker, h.Label))
			}
			parts = append(parts, fmt.Sprintf("analog_base:%.2f", res.BaseRate))
		}
	}

	c.Parts = parts
	c.Fingerprint = strings.Join(parts, "|")
	c.Prompt = renderPrompt(c)
	sum := sha256.Sum256([]byte(c.Prompt))
	c.PromptHash = fmt.Sprintf("%x", sum)
	return c
}

// renderPrompt renders the researcher prompt from the context bundle (stable —
// the same bundle always renders the same prompt, so PromptHash is deterministic).
// M2BC-AUD-01: everything in the fingerprint (feeds, memory facts, settled
// analogs) is rendered here — fingerprint additions must have prompt parity.
func renderPrompt(c Context) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Market %s (domain=%s)\ntitle=%s\nstatus=%s close=%s rules=%s\n",
		c.Market.Ticker, c.Domain.Name, c.Market.Title, c.Market.Status,
		c.Market.CloseAt.UTC().Format(time.RFC3339), c.Market.Rules)
	if c.Book.YesBid != nil {
		fmt.Fprintf(&b, "book yes_bid=%.2f yes_ask=%.2f depth=%.0f\n", *c.Book.YesBid, c.Book.YesAsk, c.Book.YesSize)
	} else {
		fmt.Fprintf(&b, "book yes_ask=%.2f depth=%.0f\n", c.Book.YesAsk, c.Book.YesSize)
	}
	for _, o := range c.Obs {
		fmt.Fprintf(&b, "feed %s %s=%.4f %s\n", o.FeedID, o.Key, o.Value, o.Text)
	}
	for _, f := range c.Facts {
		tier := f.Tier
		if tier == "" {
			tier = "operator"
		}
		eff := ""
		if f.Announced {
			eff = " [announced,effective=" + f.EffectiveAt.UTC().Format(time.RFC3339) + "]"
		}
		fmt.Fprintf(&b, "fact %s %s (tier=%s)@%s%s\n", f.Kind, f.Text, tier, f.At.UTC().Format(time.RFC3339), eff)
	}
	for _, h := range c.Analogs {
		fmt.Fprintf(&b, "analog %s=%.2f (score=%.3f)\n", h.Ticker, h.Label, h.Score)
	}
	if len(c.Analogs) > 0 {
		fmt.Fprintf(&b, "analog_base_rate %.2f\n", c.AnalogBase)
	}
	return b.String()
}

// Prompt templates — schema-constrained (each stage returns ONLY its JSON).
const (
	roleResearcher   = "researcher"
	roleVerifier     = "verifier"
	roleCommunicator = "communicator"
)

func promptFor(role, ctxText string) string {
	schema := ""
	switch role {
	case roleResearcher:
		schema = `{"p_raw": <float64 0..1>}`
	case roleVerifier:
		schema = `{"level": <float64 0..1>, "confidence": <float64 0..1>}`
	case roleCommunicator:
		schema = `{"probability": <float64 0..1>, "confidence": <float64 0..1>, "note": "<string>"}`
	}
	return fmt.Sprintf("role=%s\n%s\nAnswer with ONLY this JSON (no prose): %s", role, ctxText, schema)
}

// deterministicPYes evaluates an arithmetic-rule market ($16 "deterministic"
// domain) with zero LLM calls. Understands `a op b = c` and `a cmp b`.
func deterministicPYes(market domain.Market) (pYes, conf float64, ok bool) {
	for _, s := range []string{market.Rules, market.Ticker, market.Category} {
		if p, c, matched := evalRule(s); matched {
			return p, c, true
		}
	}
	return 0, 0, false
}

func evalRule(s string) (float64, float64, bool) {
	s = strings.ReplaceAll(s, " ", "")
	s = strings.ToLower(s)
	// arithmetic: a op b = c (right-most operator, left-assoc evaluation)
	if i := strings.Index(s, "="); i > 0 {
		lhs, rhs := s[:i], s[i+1:]
		for _, op := range []string{"*", "/", "+", "-"} {
			j := strings.LastIndex(lhs, op)
			if j <= 0 {
				continue
			}
			a, ok1 := parseNum(lhs[:j])
			b, ok2 := parseNum(lhs[j+1:])
			c, ok3 := parseNum(rhs)
			if !ok1 || !ok2 || !ok3 {
				continue
			}
			var got float64
			switch op {
			case "+":
				got = a + b
			case "-":
				got = a - b
			case "*":
				got = a * b
			case "/":
				if b == 0 {
					return 0, 0.5, true // division by zero = false claim
				}
				got = a / b
			}
			return boolP(math.Abs(got-c) < 1e-9), 1, true
		}
	}
	// comparison: a cmp b
	for _, cmp := range []string{">=", "<=", ">", "<"} {
		if i := strings.Index(s, cmp); i > 0 {
			a, ok1 := parseNum(s[:i])
			b, ok2 := parseNum(s[i+len(cmp):])
			if !ok1 || !ok2 {
				continue
			}
			truth := false
			switch cmp {
			case ">":
				truth = a > b
			case "<":
				truth = a < b
			case ">=":
				truth = a >= b
			case "<=":
				truth = a <= b
			}
			return boolP(truth), 1, true
		}
	}
	return 0, 0, false
}

func parseNum(s string) (float64, bool) {
	f, err := strconv.ParseFloat(s, 64)
	return f, err == nil
}

func boolP(b bool) float64 {
	if b {
		return 1
	}
	return 0
}
