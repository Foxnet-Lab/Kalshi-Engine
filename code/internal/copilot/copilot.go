// Package copilot implements the M2c operator copilot (§17): read-only
// Inform/Query answers grounded in memory.db + BookHub + AnalogQuery, operator
// fact Injection (§17.4, immediately visible to point-in-time context
// bundles), and explicit Directives with append-only proposal_status
// transitions (§17.5). All actions emit audit events AND persist to
// copilot_actions. IPC: a local Unix domain socket (~/.kalshi/copilot.sock)
// + the --ask CLI (newline-delimited JSON).
package copilot

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/domain"
	"kalshi-v2/internal/exchange"
	"kalshi-v2/internal/memory"
	"kalshi-v2/internal/read"
)

// p4gate is the copilot's governor dependency: P4 reads pause at Economy choke
// (§12.10). *exchange.Governor satisfies it; tests use a deterministic fake.
type p4gate interface {
	Level() exchange.ChokeLevel
	Acquire(ctx context.Context, class exchange.GovClass, write bool, cost int) (time.Duration, error)
}

// Named copilot errors (M2BC-AUD-02): --confirm over the live socket hard-fails
// with ErrSocketUnreachable when the engine socket is not dialable.
var (
	ErrGateClosed        = fmt.Errorf("copilot: action gated by policy")
	ErrSocketUnreachable = fmt.Errorf("copilot: engine socket unreachable")
	ErrUnknownDirective  = fmt.Errorf("copilot: no pending directive with that id")
	ErrDirectiveExpired  = fmt.Errorf("copilot: directive proposal expired")
)

// Policy is the §17.3/§17.5 copilot gate. All checks are ENGINE-WIDE (the TUI
// and socket share them) — M2BC-AUD-02.
type Policy struct {
	AllowSocket     bool          // bind the IPC socket (0600)
	AllowInject     bool          // §17.4 operator fact injection
	AllowDirectives bool          // §17.5 directives (two-phase propose/affirm)
	ProposeTTL      time.Duration // lazy TTL on affirm (zero timers inside copilot)
}

func (p Policy) withDefaults() Policy {
	if p.ProposeTTL <= 0 {
		p.ProposeTTL = 5 * time.Minute
	}
	return p
}

// Config wires the copilot.
type Config struct {
	Bus    *audit.Bus
	Store  *memory.Store
	Gov    p4gate
	Policy Policy
	Hub    *read.BookHub // optional (nil = memory-only answers)
	Analog func(domain string, features []float32, t time.Time) (memory.AnalogQueryResult, error)

	// WIRE-B §1: optional nil-safe LLM synthesis + live web-search hooks.
	//   Complete synthesizes the operator answer from a compact grounded
	//   prompt (memory/book/web grounding, no fabrication). nil = the
	//   deterministic memory/book summary is returned as-is.
	//   Search performs a live web search for the operator's question
	//   (P4-gated, 5s bounded, silent on error/empty). nil = memory/book only.
	Complete func(ctx context.Context, prompt string) (string, error)
	Search   func(ctx context.Context, query string) ([]domain.FeedObservationPayload, error)
}

// Copilot is the operator copilot service.
type Copilot struct {
	cfg Config
}

func New(cfg Config) *Copilot {
	cfg.Policy = cfg.Policy.withDefaults()
	return &Copilot{cfg: cfg}
}

// Msg is the socket wire protocol (newline-delimited JSON).
type Msg struct {
	Kind       string                  `json:"kind"` // inform|inject|directive|affirm
	Text       string                  `json:"text,omitempty"`
	Domain     string                  `json:"domain,omitempty"`
	EntityType string                  `json:"entity_type,omitempty"`
	EntityID   string                  `json:"entity_id,omitempty"`
	FactKind   string                  `json:"fact_kind,omitempty"`
	Payload    map[string]any          `json:"payload,omitempty"`
	Note       string                  `json:"note,omitempty"`
	ActionID   string                  `json:"action_id,omitempty"`
	Directive  domain.DirectivePayload `json:"directive,omitempty"`
	SessionID  string                  `json:"session_id,omitempty"`
}

type reply struct {
	Text  string `json:"text,omitempty"`
	Error string `json:"error,omitempty"`
}

// sessionID returns a fresh session id (or the caller's for continuations).
func sessionID(s string) string {
	if s != "" {
		return s
	}
	return "cp-" + fmt.Sprintf("%d", time.Now().UnixNano())
}

// respond emits the request/response/action events and persists the action.
func (c *Copilot) respond(ctx context.Context, sid, kind, target, detail string, instruments []domain.CopilotInstrument) {
	now := time.Now().UTC()
	if c.cfg.Bus != nil {
		_ = c.cfg.Bus.Publish(domain.Event{V: 1, Type: domain.EvCopilotResponse, Agent: "copilot",
			CorrelationID: sid, Payload: domain.CopilotResponsePayload{SessionID: sid, Answer: detail, Instruments: instruments}})
		_ = c.cfg.Bus.Publish(domain.Event{V: 1, Type: domain.EvCopilotAction, Agent: "copilot",
			CorrelationID: sid,
			Payload:       domain.CopilotActionPayload{SessionID: sid, Kind: kind, Target: target, Detail: detail}})
	}
	if c.cfg.Store != nil {
		b, _ := json.Marshal(map[string]any{"instruments": instruments})
		_ = c.cfg.Store.RecordCopilotAction(now, sid, kind, target, detail, string(b))
	}
	_ = ctx
}

// request logs the inbound request (audit + copilot_actions).
func (c *Copilot) request(ctx context.Context, sid, kind, text string) {
	if c.cfg.Bus != nil {
		_ = c.cfg.Bus.Publish(domain.Event{V: 1, Type: domain.EvCopilotRequest, Agent: "copilot",
			CorrelationID: sid,
			Payload:       domain.CopilotRequestPayload{SessionID: sid, Prompt: kind + ": " + text, Channel: "socket"}})
	}
	if c.cfg.Store != nil {
		_ = c.cfg.Store.RecordCopilotAction(time.Now().UTC(), sid, "request."+kind, "", text, "{}")
	}
	_ = ctx
}

// p4Available reports whether P4 reads may proceed (pauses at Economy choke —
// §12.10: Economy = P4 paused).
func (c *Copilot) p4Available(ctx context.Context) bool {
	if c.cfg.Gov == nil {
		return true
	}
	if c.cfg.Gov.Level() >= exchange.Economy {
		return false
	}
	_, err := c.cfg.Gov.Acquire(ctx, exchange.P4, false, 5)
	return err == nil
}

// Inform answers a read-only question, grounded in memory.db (facts/entities/
// analogs) + BookHub + AnalogQuery. P4-governed reads pause at Economy choke —
// memory-grounded answers still flow.
func (c *Copilot) Inform(ctx context.Context, text, channel string) (string, error) {
	sid := sessionID("")
	c.request(ctx, sid, "inform", strings.TrimSpace(text))
	instruments := []domain.CopilotInstrument{}
	t := time.Now().UTC()
	var parts []string

	// Memory grounds: point-in-time facts for whatever domain appears in the
	// prompt (memory answers do not need P4 — the store is local).
	if c.cfg.Store != nil {
		dom := domainHint(text)
		if dom != "" {
			facts, err := c.cfg.Store.Facts(dom, t, 8)
			if err == nil && len(facts) > 0 {
				for _, f := range facts {
					parts = append(parts, fmt.Sprintf("fact %s: %s (tier=%s conf=%.2f)", f.Kind, factText(f), f.SourceTier, f.Confidence))
				}
				instruments = append(instruments, domain.CopilotInstrument{Kind: "memory", Ref: "facts:" + dom, SnapshotTS: t.Format(time.RFC3339), Note: fmt.Sprintf("%d facts", len(facts))})
			}
		}
		if c.cfg.Analog != nil {
			if res, err := c.cfg.Analog(dom, nil, t); err == nil && len(res.Hits) > 0 {
				parts = append(parts, fmt.Sprintf("analog base rate: %.2f over %d settled analogs", res.BaseRate, len(res.Hits)))
				instruments = append(instruments, domain.CopilotInstrument{Kind: "analog", Ref: "analog:" + dom, SnapshotTS: t.Format(time.RFC3339), Note: fmt.Sprintf("%d hits", len(res.Hits))})
			}
		}
	}

	// BookHub answer (local reads — no P4 needed for the in-memory hub).
	if c.cfg.Hub != nil {
		if tk := tickerHint(text); tk != "" {
			if b, ok := c.cfg.Hub.Latest(tk); ok {
				parts = append(parts, fmt.Sprintf("book %s: bid=%v ask=%.2f depth=%.0f", tk, b.YesBid, b.YesAsk, b.YesSize))
				instruments = append(instruments, domain.CopilotInstrument{Kind: "book", Ref: tk, SnapshotTS: t.Format(time.RFC3339)})
			}
		}
	}

	if len(parts) == 0 && !c.p4Available(ctx) {
		answer := "P4 reads paused at governor choke (Economy+); memory has no answer to that yet."
		c.respond(ctx, sid, "query", text, answer, instruments)
		return answer, nil
	}

	// WIRE-B §1.2: live web search — P4-gated, 5s bounded, silent degrade on
	// error/empty (Inform never fails because the search backend is down).
	var snippets []string
	if c.cfg.Search != nil && c.p4Available(ctx) {
		sctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		res, serr := c.cfg.Search(sctx, strings.TrimSpace(text))
		cancel()
		if serr == nil {
			for _, p := range res {
				if s := strings.TrimSpace(p.Text); s != "" {
					snippets = append(snippets, s)
				}
			}
		}
	}

	grounded := strings.Join(parts, "\n")
	answer := grounded
	if len(parts) == 0 {
		answer = "No memory facts or books matched that question. Try naming a domain (nfl, weather, econ) or a ticker."
	}

	// WIRE-B §1.3: LLM synthesis — fail OPEN to the deterministic summary when
	// the synthesizer is down or returns nothing (never fail Inform).
	if c.cfg.Complete != nil {
		llm, lerr := c.cfg.Complete(ctx, c.buildPrompt(text, grounded, snippets))
		if lerr == nil && strings.TrimSpace(llm) != "" {
			answer = strings.TrimSpace(llm)
		}
	}

	c.respond(ctx, sid, "query", text, answer, instruments)
	_ = channel
	return answer, nil
}

// buildPrompt assembles the compact grounded synthesizer prompt: the operator
// question plus ONLY the supplied memory/book facts and web snippets — the LLM
// is instructed to cite exclusively those and to refuse to fabricate.
func (c *Copilot) buildPrompt(question, grounded string, snippets []string) string {
	var b strings.Builder
	b.WriteString("You are the Kalshi engine's operator copilot. Answer the operator's question ")
	b.WriteString("using ONLY the supplied facts below. Do not fabricate: cite only what is supplied ")
	b.WriteString("and say when nothing covers the question.\n\n")
	fmt.Fprintf(&b, "QUESTION: %s\n\n", strings.TrimSpace(question))
	b.WriteString("MEMORY/BOOK GROUNDING:\n")
	if grounded == "" {
		b.WriteString("(none)\n")
	} else {
		b.WriteString(grounded + "\n")
	}
	b.WriteString("\nWEB SNIPPETS:\n")
	if len(snippets) == 0 {
		b.WriteString("(none)\n")
	} else {
		for _, s := range snippets {
			fmt.Fprintf(&b, "- %s\n", s)
		}
	}
	return b.String()
}

// Inject appends an operator fact (source_tier = "operator", §17.4) that is
// immediately visible to point-in-time ContextBundle queries.
func (c *Copilot) Inject(ctx context.Context, dom, entityType, entityID, kind string, payload map[string]any, note string) (string, error) {
	if !c.cfg.Policy.AllowInject {
		c.gateRejected(ctx, "inject", entityID)
		return "", ErrGateClosed
	}
	sid := sessionID("")
	c.request(ctx, sid, "inject", strings.TrimSpace(note))
	if c.cfg.Store == nil {
		return "", fmt.Errorf("copilot: memory store not wired")
	}
	if memory.ValidFactKind(kind) == false && kind != "" {
		// Unknown kinds are stored raw per §15.7.
	}
	canonical, err := c.cfg.Store.GetOrCreateEntity(dom, entityType, entityID, "socket")
	if err != nil {
		return "", err
	}
	f := memory.Fact{
		Domain: dom, EntityType: entityType, EntityID: canonical, Kind: kind,
		At: time.Now().UTC(), EffectiveAt: time.Now().UTC(),
		Source: "operator.inject", SourceTier: memory.TierOperator, Confidence: 1,
		Payload: payload,
	}
	fid, err := c.cfg.Store.RecordFact(f)
	if err != nil {
		return "", err
	}
	msg := fmt.Sprintf("injected fact %s for entity %s (kind=%s)", fid, canonical, orDash(kind))
	c.respond(ctx, sid, "inject", canonical, msg, []domain.CopilotInstrument{
		{Kind: "memory", Ref: "fact:" + fid, SnapshotTS: time.Now().UTC().Format(time.RFC3339), Note: kind},
	})
	return msg, nil
}

// Directive records a directive PROPOSAL (two-phase §17.3/§17.5): status
// "proposed", Effective=false, with a lazy TTL evaluated only at affirm time
// (zero timers inside copilot — M2BC-AUD-02).
func (c *Copilot) Directive(ctx context.Context, d domain.DirectivePayload) error {
	if !c.cfg.Policy.AllowDirectives {
		c.gateRejected(ctx, "directive", d.Scope+"/"+d.Action)
		return ErrGateClosed
	}
	if d.Status == "" {
		d.Status = "proposed"
	}
	d.Effective = false
	rid := d.RequestID
	if rid == "" {
		rid = "dir-" + fmt.Sprintf("%d", time.Now().UnixNano())
		d.RequestID = rid
	}
	b, _ := json.Marshal(d)
	if c.cfg.Store != nil {
		_ = c.cfg.Store.RecordCopilotAction(time.Now().UTC(), rid, "directive.proposed", d.Scope+"/"+d.Action, "proposed", string(b))
	}
	if c.cfg.Bus != nil {
		_ = c.cfg.Bus.Publish(domain.Event{V: 1, Type: domain.EvDirectivePropose, Agent: "copilot",
			CorrelationID: rid, Ticker: d.Scope + "/" + d.Action, Payload: d})
		_ = c.cfg.Bus.Publish(domain.Event{V: 1, Type: domain.EvCopilotAction, Agent: "copilot",
			CorrelationID: rid,
			Payload:       domain.CopilotActionPayload{SessionID: rid, Kind: "directive.proposed", Target: d.Scope + "/" + d.Action, Detail: d.Status}})
	}
	return nil
}

// Affirm confirms a pending directive proposal (two-phase §17.5). The lazy TTL
// is checked against the proposal's recorded time — no timers inside copilot.
// Looks up copilot_actions BY session_id (M2BC-AUD-07): double-affirm is
// rejected, and the proposed DirectivePayload (Scope/Action/Args) is unmarshaled
// from the proposal row and preserved on directive.affirmed / EvDirectiveAffirm /
// EvDirective with Status="affirmed", Effective=true.
func (c *Copilot) Affirm(ctx context.Context, actionID string) (domain.DirectivePayload, error) {
	if !c.cfg.Policy.AllowDirectives {
		c.gateRejected(ctx, "affirm", actionID)
		return domain.DirectivePayload{}, ErrGateClosed
	}
	if c.cfg.Store == nil {
		return domain.DirectivePayload{}, ErrUnknownDirective
	}
	rows, err := c.cfg.Store.CopilotActionsBySession(actionID, 50)
	if err != nil {
		return domain.DirectivePayload{}, err
	}
	var (
		proposed  *memory.CopilotActionRow
		affirmed  *memory.CopilotActionRow
		expiredTS string
	)
	for i := range rows {
		switch rows[i].Kind {
		case "directive.proposed":
			r := rows[i]
			proposed = &r
		case "directive.affirmed":
			r := rows[i]
			affirmed = &r
		case "directive.expired":
			expiredTS = rows[i].Detail
		}
	}
	if affirmed != nil {
		return domain.DirectivePayload{}, fmt.Errorf("copilot: directive %s already affirmed (double-affirm rejected)", actionID)
	}
	if proposed == nil {
		return domain.DirectivePayload{}, ErrUnknownDirective
	}
	if expiredTS != "" {
		return domain.DirectivePayload{}, ErrDirectiveExpired
	}
	// Lazy TTL: proposals older than ProposeTTL expire at affirm time.
	if time.Since(proposed.TS) > c.cfg.Policy.ProposeTTL {
		b, _ := json.Marshal(map[string]string{"status": "expired", "request_id": actionID})
		_ = c.cfg.Store.RecordCopilotAction(time.Now().UTC(), actionID, "directive.expired", actionID, "expired", string(b))
		if c.cfg.Bus != nil {
			_ = c.cfg.Bus.Publish(domain.Event{V: 1, Type: domain.EvDirective, Agent: "copilot",
				CorrelationID: actionID, Payload: domain.DirectivePayload{RequestID: actionID, Status: "expired"}})
		}
		return domain.DirectivePayload{}, ErrDirectiveExpired
	}
	// Preserve the proposal's Scope/Action/Args (M2BC-AUD-07).
	d := domain.DirectivePayload{}
	if err := json.Unmarshal([]byte(proposed.Payload), &d); err != nil {
		d = domain.DirectivePayload{}
	}
	d.RequestID = actionID
	d.Status = "affirmed"
	d.Effective = true
	if d.RequestedBy == "" {
		d.RequestedBy = "operator.affirm"
	}
	db, _ := json.Marshal(d)
	_ = c.cfg.Store.RecordCopilotAction(time.Now().UTC(), actionID, "directive.affirmed", actionID, "affirmed", string(db))
	if c.cfg.Bus != nil {
		_ = c.cfg.Bus.Publish(domain.Event{V: 1, Type: domain.EvDirectiveAffirm, Agent: "copilot",
			CorrelationID: actionID, Payload: d})
		_ = c.cfg.Bus.Publish(domain.Event{V: 1, Type: domain.EvDirective, Agent: "copilot",
			CorrelationID: actionID, Payload: d})
		_ = c.cfg.Bus.Publish(domain.Event{V: 1, Type: domain.EvCopilotAction, Agent: "copilot",
			CorrelationID: actionID,
			Payload:       domain.CopilotActionPayload{SessionID: actionID, Kind: "directive.affirmed", Target: d.Scope + "/" + d.Action, Detail: "affirmed"}})
	}
	return d, nil
}

// gateRejected records a gated action (audit + copilot_actions) — §17.7
// gate-integrity: even rejections are observable.
func (c *Copilot) gateRejected(ctx context.Context, kind, target string) {
	if c.cfg.Store != nil {
		_ = c.cfg.Store.RecordCopilotAction(time.Now().UTC(), "gate", "gated."+kind, target, "rejected by policy", "{}")
	}
	if c.cfg.Bus != nil {
		_ = c.cfg.Bus.Publish(domain.Event{V: 1, Type: domain.EvCopilotAction, Agent: "copilot",
			Payload: domain.CopilotActionPayload{Kind: "gated." + kind, Target: target, Detail: "rejected by policy"}})
	}
	_ = ctx
}

func domainHint(text string) string {
	l := strings.ToLower(text)
	for _, d := range []string{"sports.nfl", "sports.nba", "weather", "politics", "econ.macro", "crypto", "financials"} {
		if strings.Contains(l, strings.Split(d, ".")[0]) || strings.Contains(l, d) {
			return d
		}
	}
	return ""
}

func tickerHint(text string) string {
	for _, f := range strings.Fields(text) {
		f = strings.Trim(f, ",.;:!?")
		if strings.HasPrefix(f, "KX") && len(f) > 3 {
			return f
		}
	}
	return ""
}

func factText(f memory.Fact) string {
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

func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

// Listen opens (and cleans) the Unix domain socket, chmod 0600 (M2BC-AUD-02).
// Dormancy (§17.7): with AllowSocket=false the copilot never binds.
func (c *Copilot) Listen(path string) (net.Listener, error) {
	if !c.cfg.Policy.AllowSocket {
		return nil, ErrGateClosed
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	_ = os.Remove(path) // stale socket from a previous run
	ln, err := net.Listen("unix", path)
	if err != nil {
		return nil, err
	}
	_ = os.Chmod(path, 0o600)
	return ln, nil
}

// Serve opens the socket and runs the accept loop until ctx is done.
func (c *Copilot) Serve(ctx context.Context, path string) error {
	ln, err := c.Listen(path)
	if err != nil {
		return err
	}
	return c.ServeListener(ctx, ln)
}

// ServeListener runs the accept loop until ctx is done.
func (c *Copilot) ServeListener(ctx context.Context, ln net.Listener) error {
	defer ln.Close()
	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()
	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-ctx.Done():
				return nil
			default:
				continue
			}
		}
		go c.handle(conn)
	}
}

func (c *Copilot) handle(conn net.Conn) {
	defer conn.Close()
	sc := bufio.NewScanner(conn)
	for sc.Scan() {
		var m Msg
		if err := json.Unmarshal(sc.Bytes(), &m); err != nil {
			_, _ = conn.Write(mustJSON(reply{Error: "bad msg: " + err.Error()}))
			return
		}
		var text, errStr string
		var err error
		switch m.Kind {
		case "inform":
			text, err = c.Inform(context.Background(), m.Text, m.SessionID)
		case "inject":
			text, err = c.Inject(context.Background(), m.Domain, m.EntityType, m.EntityID, m.FactKind, m.Payload, m.Note)
		case "directive":
			err = c.Directive(context.Background(), m.Directive)
			text = "directive proposed"
			if m.Directive.RequestID != "" {
				text = m.Directive.RequestID + " proposed"
			}
		case "affirm":
			var d domain.DirectivePayload
			d, err = c.Affirm(context.Background(), m.ActionID)
			text = d.RequestID + " " + d.Status
		default:
			err = fmt.Errorf("unknown kind %q", m.Kind)
		}
		if err != nil {
			errStr = err.Error()
		}
		_, _ = conn.Write(mustJSON(reply{Text: text, Error: errStr}))
		if err != nil {
			return // error: close; inform/inject/directive keep the session
		}
	}
}

func mustJSON(v any) []byte {
	b, _ := json.Marshal(v)
	return append(b, '\n')
}

// Client is the --ask / socket IPC client.
type Client struct {
	conn net.Conn
	sc   *bufio.Scanner
}

// Dial opens the copilot socket.
func Dial(path string) (*Client, error) {
	conn, err := net.Dial("unix", path)
	if err != nil {
		return nil, err
	}
	return &Client{conn: conn, sc: bufio.NewScanner(conn)}, nil
}

// Send writes one protocol message and reads the reply.
func (cl *Client) Send(m Msg) (reply, error) {
	if _, err := cl.conn.Write(mustJSON(m)); err != nil {
		return reply{}, err
	}
	if !cl.sc.Scan() {
		return reply{}, fmt.Errorf("copilot: socket closed")
	}
	var r reply
	if err := json.Unmarshal(cl.sc.Bytes(), &r); err != nil {
		return reply{}, err
	}
	if r.Error != "" {
		return r, fmt.Errorf("%s", r.Error)
	}
	return r, nil
}

// Close closes the socket client.
func (cl *Client) Close() error { return cl.conn.Close() }
