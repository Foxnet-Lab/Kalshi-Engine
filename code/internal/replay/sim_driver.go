package replay

// SIM-A §4 (v2.10): V2 audit-tape sim driver.
//
// RunSim replays a recorded v2 audit JSONL tape in STRICT timestamp order (I9:
// no lookahead), feeds it through the conservative PaperBookSim, and produces a
// deterministic SimHash (SHA-256 over the decision/fill trace).
//
// Modes:
//   - offline  (default): ZERO network calls; EvalHook is never invoked.
//   - live-llm / live-all: the optional EvalHook is cost-metered; BudgetUSD
//     (default 0.50) is enforced strictly — on breach EvSimBudgetReached is
//     emitted once and all further paid calls stop cleanly.
//
// Audit hygiene: NEVER writes to AuditDir. EvSimStarted / EvSimSummary /
// EvSimBudgetReached are emitted ONLY to the isolated SimAuditDir (when
// non-empty, and refused if it overlaps AuditDir or the live default dirs).

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"kalshi-v2/internal/domain"
)

// SimMode selects the simulation mode.
type SimMode string

const (
	SimModeOffline SimMode = "offline"
	SimModeLiveLLM SimMode = "live-llm"
	SimModeLiveAll SimMode = "live-all"

	// DefaultSimBudgetUSD is the default paid-eval budget ceiling.
	DefaultSimBudgetUSD = 0.50
)

// SimConfig configures one simulation run.
type SimConfig struct {
	Mode          SimMode   // offline | live-llm | live-all (default offline)
	AuditDir      string    // source v2 audit JSONL dir (read-only)
	SimAuditDir   string    // isolated sim audit output dir (optional)
	BudgetUSD     float64   // paid-eval ceiling (default 0.50)
	SlippageCents float64   // per-contract slippage (default 1)
	EnableWeb     bool      // live-all only; offline always false
	Speed         float64   // 0 = max speed
	From, To      time.Time // inclusive time window filter
	MaxEvents     int       // max events replayed (0 = all)
	OnEvent       func(domain.Event)
	WaitStep      func(ctx context.Context, idx, total int) error
	// EvalHook is the cost-metered evaluation seam for live-llm/live-all: it
	// returns the USD cost of the paid call. Never called in offline mode.
	EvalHook func(ctx context.Context, ev domain.Event) (costUSD float64, err error)
}

// SimReport is the deterministic result of one RunSim.
type SimReport struct {
	Mode              SimMode        `json:"mode"`
	SimHash           string         `json:"sim_hash"`
	EventsReplayed    int            `json:"events_replayed"`
	Buys              int            `json:"buys"`
	Fills             int            `json:"fills"`
	SimPnLUSD         float64        `json:"sim_pnl_usd"`
	SimFeesUSD        float64        `json:"sim_fees_usd"`
	MaxDrawdownUSD    float64        `json:"max_drawdown_usd"`
	PeakExposureUSD   float64        `json:"peak_exposure_usd"`
	BudgetSpentUSD    float64        `json:"budget_spent_usd"`
	BudgetReached     bool           `json:"budget_reached"`
	GateRejectsByGate map[uint8]int  `json:"gate_rejects_by_gate,omitempty"`
	UWVetoesByReason  map[string]int `json:"uw_vetoes_by_reason,omitempty"`
	StartedAt         time.Time      `json:"started_at"`
	FinishedAt        time.Time      `json:"finished_at"`
}

// simAuditSink appends sim events as JSONL into <dir>/<UTC-day>.jsonl (never
// touches the source AuditDir; no empty day file is pre-created).
type simAuditSink struct {
	dir string
}

func (s *simAuditSink) emit(ev domain.Event) error {
	if s == nil || s.dir == "" {
		return nil
	}
	if ev.V == 0 {
		ev.V = 1
	}
	if ev.TS.IsZero() {
		ev.TS = time.Now().UTC()
	}
	if ev.Agent == "" {
		ev.Agent = "sim"
	}
	if err := os.MkdirAll(s.dir, 0o755); err != nil {
		return err
	}
	line, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	path := filepath.Join(s.dir, ev.TS.UTC().Format("2006-01-02")+".jsonl")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(append(line, '\n')); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

// loadSimAuditTape loads every *.jsonl in dir (sorted by filename), hashes the
// raw tape, and returns events in STRICT timestamp order (stable sort — I9).
func loadSimAuditTape(dir string) ([]domain.Event, string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, "", fmt.Errorf("sim: read audit dir: %w", err)
	}
	var names []string
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".jsonl") {
			continue
		}
		names = append(names, e.Name())
	}
	sort.Strings(names)
	h := sha256.New()
	var events []domain.Event
	for _, name := range names {
		path := filepath.Join(dir, name)
		raw, err := os.ReadFile(path)
		if err != nil {
			return nil, "", fmt.Errorf("sim: read %s: %w", name, err)
		}
		_, _ = h.Write(raw)
		evs, err := LoadAuditJSONL(path)
		if err != nil {
			return nil, "", fmt.Errorf("sim: parse %s: %w", name, err)
		}
		events = append(events, evs...)
	}
	// Strict timestamp order (I9 — stable keeps file/line order on equal TS).
	sort.SliceStable(events, func(i, j int) bool { return events[i].TS.Before(events[j].TS) })
	return events, hex.EncodeToString(h.Sum(nil)), nil
}

func simFstr(v float64) string { return strconv.FormatFloat(v, 'f', 6, 64) }

func simTs(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }

// simOutcome maps a settle outcome string to a 0..1 payout.
func simOutcome(s string) (float64, bool) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "yes", "true":
		return 1, true
	case "no", "false":
		return 0, true
	case "":
		return 0, false
	}
	v, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	if err != nil || v < 0 || v > 1 {
		return 0, false
	}
	return v, true
}

// RunSim executes one simulation run over the recorded audit tape.
func RunSim(ctx context.Context, cfg SimConfig) (SimReport, error) {
	rep := SimReport{Mode: cfg.Mode}
	mode := SimMode(strings.ToLower(strings.TrimSpace(string(cfg.Mode))))
	if mode == "" {
		mode = SimModeOffline
	}
	switch mode {
	case SimModeOffline, SimModeLiveLLM, SimModeLiveAll:
	default:
		return rep, fmt.Errorf("sim: unknown mode %q (want offline|live-llm|live-all)", cfg.Mode)
	}
	rep.Mode = mode
	if strings.TrimSpace(cfg.AuditDir) == "" {
		return rep, fmt.Errorf("sim: AuditDir is required")
	}
	auditDir, err := filepath.Abs(filepath.Clean(cfg.AuditDir))
	if err != nil {
		return rep, err
	}
	budget := cfg.BudgetUSD
	if budget <= 0 {
		budget = DefaultSimBudgetUSD
	}

	// Isolated sim audit sink: refused if it overlaps the source audit dir or
	// the live default dirs.
	var sink *simAuditSink
	if strings.TrimSpace(cfg.SimAuditDir) != "" {
		simDir, err := filepath.Abs(filepath.Clean(cfg.SimAuditDir))
		if err != nil {
			return rep, err
		}
		if err := checkOutDirIsolation(simDir, []string{auditDir}); err != nil {
			return rep, fmt.Errorf("sim: SimAuditDir must be isolated from AuditDir: %w", err)
		}
		sink = &simAuditSink{dir: simDir}
	}

	events, snapshotSHA, err := loadSimAuditTape(auditDir)
	if err != nil {
		return rep, err
	}
	// Time-window + MaxEvents slicing (after strict order, before replay).
	filtered := make([]domain.Event, 0, len(events))
	for _, ev := range events {
		if !cfg.From.IsZero() && ev.TS.Before(cfg.From) {
			continue
		}
		if !cfg.To.IsZero() && ev.TS.After(cfg.To) {
			continue
		}
		filtered = append(filtered, ev)
	}
	if cfg.MaxEvents > 0 && len(filtered) > cfg.MaxEvents {
		filtered = filtered[:cfg.MaxEvents]
	}
	events = filtered
	total := len(events)

	startTS := time.Now().UTC()
	if total > 0 {
		startTS = events[0].TS
	}
	rep.StartedAt = startTS

	// EvSimStarted → isolated SimAuditDir only.
	if sink != nil {
		_ = sink.emit(domain.Event{
			V: 1, TS: startTS, RunID: "sim", Agent: "sim", Type: domain.EvSimStarted,
			Payload: domain.SimStartedPayload{
				Mode: string(mode), SourceDir: auditDir, SnapshotSHA256: snapshotSHA,
				Speed: cfg.Speed, BudgetUSD: budget, DemoOnly: true,
			},
		})
	}

	sim := NewPaperBookSim(cfg.SlippageCents)
	trace := sha256.New()
	traceLine := func(s string) { _, _ = trace.Write([]byte(s + "\n")) }
	traceLine(fmt.Sprintf("sim|mode=%s|slippage=%.2f|budget=%s|events=%d", mode, sim.SlippageCents, simFstr(budget), total))

	spent := 0.0
	budgetReached := false
	buys := 0
	replayed := 0
	lastTS := startTS

	for idx, ev := range events {
		if err := ctx.Err(); err != nil {
			rep.FinishedAt = time.Now().UTC()
			fillSimReport(&rep, sim, buys, replayed, spent, budgetReached)
			rep.SimHash = hex.EncodeToString(trace.Sum(nil))
			return rep, err
		}
		if cfg.WaitStep != nil {
			if err := cfg.WaitStep(ctx, idx, total); err != nil {
				rep.FinishedAt = time.Now().UTC()
				fillSimReport(&rep, sim, buys, replayed, spent, budgetReached)
				rep.SimHash = hex.EncodeToString(trace.Sum(nil))
				return rep, err
			}
		}
		if cfg.OnEvent != nil {
			cfg.OnEvent(ev)
		}
		lastTS = ev.TS

		// Cost-metered paid evaluation: live modes only, strictly under the
		// BudgetUSD ceiling; stop all further paid calls on breach.
		if mode != SimModeOffline && cfg.EvalHook != nil && !budgetReached {
			cost, herr := cfg.EvalHook(ctx, ev)
			if herr == nil && cost > 0 {
				spent += cost
			}
			if spent >= budget {
				budgetReached = true
				traceLine(fmt.Sprintf("budget_reached|ts=%s|spent=%s|budget=%s", simTs(ev.TS), simFstr(spent), simFstr(budget)))
				if sink != nil {
					_ = sink.emit(domain.Event{
						V: 1, TS: ev.TS, RunID: "sim", Agent: "sim", Type: domain.EvSimBudgetReached,
						Payload: domain.SimBudgetReachedPayload{
							BudgetUSD: budget, SpentUSD: spent, EventsReplayed: idx + 1,
						},
					})
				}
			}
		}

		fillsBefore := sim.FillCount()
		switch ev.Type {
		case domain.EvBookRecord:
			if p, ok := ev.Payload.(domain.BookRecordPayload); ok {
				sim.SetBookUpdate(ev.TS, ev.Ticker, p.BookUpdatePayload)
				traceLine(fmt.Sprintf("book|ts=%s|ticker=%s|seq=%d|bid=%s|ask=%s|depth=%s|sampler=%s",
					simTs(ev.TS), ev.Ticker, p.Seq, simFstr(derefF(p.YesBid)), simFstr(p.YesAsk), simFstr(p.Depth), p.Sampler))
			}
		case domain.EvBookUpdate:
			if p, ok := ev.Payload.(domain.BookUpdatePayload); ok {
				sim.SetBookUpdate(ev.TS, ev.Ticker, p)
				traceLine(fmt.Sprintf("book|ts=%s|ticker=%s|seq=%d|bid=%s|ask=%s|depth=%s",
					simTs(ev.TS), ev.Ticker, p.Seq, simFstr(derefF(p.YesBid)), simFstr(p.YesAsk), simFstr(p.Depth)))
			}
		case domain.EvDecision:
			if p, ok := ev.Payload.(domain.DecisionPayload); ok {
				traceLine(fmt.Sprintf("decision|ts=%s|ticker=%s|corr=%s|action=%s|side=%s|size=%s|max_price=%s|gate_fail=%d|book_seq=%d",
					simTs(ev.TS), ev.Ticker, ev.CorrelationID, p.Action, p.Side, simFstr(p.Size), simFstr(p.MaxPrice), p.GateFail, p.BookSeq))
				if p.GateFail != 0 {
					sim.OnGateReject(p.GateFail)
				} else if strings.EqualFold(p.Action, "BUY") {
					buys++
					sim.SubmitBuy(ev.TS, ev.Ticker, p.Size, p.MaxPrice, ev.CorrelationID, p.BookSeq)
				} else if strings.EqualFold(p.Action, "SELL") {
					sim.SubmitSell(ev.TS, ev.Ticker, p.Size, p.MaxPrice, ev.CorrelationID, p.BookSeq)
				}
			}
		case domain.EvUnderwritePlan:
			if p, ok := ev.Payload.(domain.UnderwritePlanPayload); ok {
				veto := strings.ToLower(strings.TrimSpace(p.Veto))
				traceLine(fmt.Sprintf("plan|ts=%s|ticker=%s|corr=%s|approved=%v|veto=%s|max_contracts=%s|max_price=%s",
					simTs(ev.TS), ev.Ticker, ev.CorrelationID, p.Approved, veto, simFstr(p.MaxContracts), simFstr(p.MaxPrice)))
				if veto != "" && veto != "none" {
					sim.OnVeto(veto)
				}
			}
		case domain.EvExitDecision:
			if p, ok := ev.Payload.(domain.ExitDecisionPayload); ok {
				traceLine(fmt.Sprintf("exit|ts=%s|ticker=%s|corr=%s|action=%s|reason=%s|book_seq=%d",
					simTs(ev.TS), ev.Ticker, ev.CorrelationID, p.Action, p.Reason, p.BookSeq))
				if p.Action != "" && !strings.EqualFold(p.Action, "HOLD") {
					pos := sim.Position(ev.Ticker)
					if pos.Count > 0 {
						sim.SubmitSell(ev.TS, ev.Ticker, pos.Count, 0, ev.CorrelationID, p.BookSeq)
					}
				}
			}
		case domain.EvSettle:
			if p, ok := ev.Payload.(domain.SettlePayload); ok {
				outcome, okOut := simOutcome(p.Outcome)
				traceLine(fmt.Sprintf("settle|ts=%s|ticker=%s|outcome=%s|valid=%v", simTs(ev.TS), ev.Ticker, p.Outcome, okOut))
				if okOut {
					sim.Settle(ev.TS, ev.Ticker, outcome)
				}
			}
		default:
			traceLine(fmt.Sprintf("event|ts=%s|type=%s|ticker=%s|corr=%s", simTs(ev.TS), ev.Type, ev.Ticker, ev.CorrelationID))
		}

		// Fold every simulated fill produced by this event into the trace.
		fills := sim.Fills()
		for i := fillsBefore; i < len(fills); i++ {
			f := fills[i]
			traceLine(fmt.Sprintf("fill|ts=%s|ticker=%s|action=%s|price=%s|count=%s|fee=%s|seq=%d|rest=%v",
				simTs(f.At), f.Ticker, f.Action, simFstr(f.Price), simFstr(f.Count), simFstr(f.Fee), f.BookSeq, f.FromRest))
		}
		replayed = idx + 1
	}

	rep.FinishedAt = time.Now().UTC()
	fillSimReport(&rep, sim, buys, replayed, spent, budgetReached)
	rep.SimHash = hex.EncodeToString(trace.Sum(nil))

	// EvSimSummary → isolated SimAuditDir only.
	if sink != nil {
		sumTS := lastTS
		if total == 0 {
			sumTS = time.Now().UTC()
		}
		_ = sink.emit(domain.Event{
			V: 1, TS: sumTS, RunID: "sim", Agent: "sim", Type: domain.EvSimSummary,
			Payload: domain.SimSummaryPayload{
				SimHash: rep.SimHash, EventsReplayed: rep.EventsReplayed, Buys: rep.Buys,
				Fills: rep.Fills, SimPnLUSD: rep.SimPnLUSD, SimFeesUSD: rep.SimFeesUSD,
				BudgetSpentUSD: rep.BudgetSpentUSD,
			},
		})
	}
	return rep, nil
}

func fillSimReport(rep *SimReport, sim *PaperBookSim, buys, replayed int, spent float64, budgetReached bool) {
	rep.Buys = buys
	rep.EventsReplayed = replayed
	rep.Fills = sim.FillCount()
	rep.SimPnLUSD = sim.SimPnL()
	rep.SimFeesUSD = sim.SimFees()
	rep.MaxDrawdownUSD = sim.MaxDrawdownUSD()
	rep.PeakExposureUSD = sim.PeakExposureUSD()
	rep.BudgetSpentUSD = spent
	rep.BudgetReached = budgetReached
	rep.GateRejectsByGate = map[uint8]int{}
	for k, v := range sim.GateRejectsByGate {
		rep.GateRejectsByGate[k] = v
	}
	rep.UWVetoesByReason = map[string]int{}
	for k, v := range sim.UWVetoesByReason {
		rep.UWVetoesByReason[k] = v
	}
}
