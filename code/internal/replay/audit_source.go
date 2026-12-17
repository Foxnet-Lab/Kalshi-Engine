package replay

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"kalshi-v2/internal/domain"
)

// ImpliedBook builds a valid implied orderbook from YES/NO bids: yes_ask =
// 1 - no_bid, no_ask = 1 - yes_bid (§5). A non-positive bid stays absent (nil
// pointer), never a fabricated 0¢ level.
func ImpliedBook(yesBid, noBid, depth float64, seq int64, at time.Time) domain.Book {
	b := domain.Book{Seq: seq, At: at}
	if yesBid > 0 {
		v := yesBid
		b.YesBid = &v
		b.NoAsk = 1 - yesBid
	}
	if noBid > 0 {
		v := noBid
		b.NoBid = &v
		b.YesAsk = 1 - noBid
	}
	if depth <= 0 {
		depth = 1
	}
	b.YesSize, b.NoSize = depth, depth
	return b
}

// BookFromRecord reconstructs a domain.Book from a forced book.record payload,
// stamping the event ts as the book time (capture-and-return, I3/I7).
func BookFromRecord(p domain.BookRecordPayload, at time.Time) domain.Book {
	b := domain.Book{
		YesAsk: p.YesAsk, NoAsk: p.NoAsk, Seq: p.Seq, At: at, Stale: p.Stale,
	}
	if p.YesBid != nil {
		v := *p.YesBid
		b.YesBid = &v
	}
	if p.NoBid != nil {
		v := *p.NoBid
		b.NoBid = &v
	}
	if b.YesAsk <= 0 && b.NoBid != nil {
		b.YesAsk = 1 - *b.NoBid
	}
	if b.NoAsk <= 0 && b.YesBid != nil {
		b.NoAsk = 1 - *b.YesBid
	}
	depth := p.Depth
	if depth <= 0 {
		depth = 0 // preserve missing depth: gate 4 treats it as unsane
	}
	b.YesSize, b.NoSize = depth, depth
	return b
}

// DecodeEvent decodes one audit JSONL line into domain.Event with a typed
// payload for the event types the replay harness consumes. Unknown payloads are
// tolerated (raw map) — schema v bumps must never crash replay.
func DecodeEvent(line []byte) (domain.Event, error) {
	var raw struct {
		V             int              `json:"v"`
		TS            time.Time        `json:"ts"`
		RunID         string           `json:"run_id"`
		CorrelationID string           `json:"correlation_id"`
		Agent         string           `json:"agent"`
		Type          domain.EventType `json:"type"`
		Ticker        string           `json:"ticker"`
		Payload       json.RawMessage  `json:"payload"`
	}
	if err := json.Unmarshal(line, &raw); err != nil {
		return domain.Event{}, fmt.Errorf("replay: decode event: %w", err)
	}
	ev := domain.Event{
		V: raw.V, TS: raw.TS, RunID: raw.RunID, CorrelationID: raw.CorrelationID,
		Agent: raw.Agent, Type: raw.Type, Ticker: raw.Ticker,
	}
	var payload any
	var err error
	switch raw.Type {
	case domain.EvResearchRead:
		payload, err = decodeInto[domain.ResearchReadPayload](raw.Payload)
	case domain.EvVerifierVerdict:
		payload, err = decodeInto[domain.VerifierVerdictPayload](raw.Payload)
	case domain.EvCommunicatorEst:
		payload, err = decodeInto[domain.CommunicatorEstimatePayload](raw.Payload)
	case domain.EvUnderwritePlan:
		payload, err = decodeInto[domain.UnderwritePlanPayload](raw.Payload)
	case domain.EvDecision:
		payload, err = decodeInto[domain.DecisionPayload](raw.Payload)
	case domain.EvExitDecision:
		payload, err = decodeInto[domain.ExitDecisionPayload](raw.Payload)
	case domain.EvOrderPlaced, domain.EvOrderCancelled:
		payload, err = decodeInto[domain.OrderEventPayload](raw.Payload)
	case domain.EvFill:
		payload, err = decodeInto[domain.FillPayload](raw.Payload)
	case domain.EvSettle:
		payload, err = decodeInto[domain.SettlePayload](raw.Payload)
	case domain.EvBookRecord:
		payload, err = decodeInto[domain.BookRecordPayload](raw.Payload)
	case domain.EvBookUpdate:
		payload, err = decodeInto[domain.BookUpdatePayload](raw.Payload)
	case domain.EvMemoryLabel:
		payload, err = decodeInto[domain.MemoryLabelPayload](raw.Payload)
	case domain.EvQPUPriors:
		payload, err = decodeInto[domain.QPUPriorsPayload](raw.Payload)
	default:
		if len(raw.Payload) > 0 {
			payload = append(json.RawMessage(nil), raw.Payload...)
		}
	}
	if err != nil {
		return domain.Event{}, fmt.Errorf("replay: decode %s payload: %w", raw.Type, err)
	}
	ev.Payload = payload
	return ev, nil
}

func decodeInto[T any](raw json.RawMessage) (any, error) {
	var v T
	if len(raw) > 0 && string(raw) != "null" {
		if err := json.Unmarshal(raw, &v); err != nil {
			return nil, err
		}
	}
	return v, nil
}

// ParseAuditJSONL parses a recorded v2 audit day into typed domain events.
func ParseAuditJSONL(r io.Reader) ([]domain.Event, error) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	var out []domain.Event
	lineNo := 0
	for sc.Scan() {
		lineNo++
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		ev, err := DecodeEvent([]byte(line))
		if err != nil {
			return nil, fmt.Errorf("line %d: %w", lineNo, err)
		}
		out = append(out, ev)
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// LoadAuditJSONL reads a v2 audit JSONL day from disk.
func LoadAuditJSONL(path string) ([]domain.Event, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return ParseAuditJSONL(f)
}

// FindForcedBook resolves the exact forced book.record a decision/exit read:
// matched by correlation_id, with BookSeq cross-checked (§19.1/U2). Periodic
// book.record samples are never eligible; a missing forced book returns false
// so the caller feeds a zero Book and gate 4 treats it as unsane.
func FindForcedBook(events []domain.Event, corrID string, bookSeq int64) (domain.Book, bool, error) {
	if corrID == "" {
		return domain.Book{}, false, nil
	}
	type match struct {
		ev  domain.Event
		pay domain.BookRecordPayload
	}
	var matches []match
	for _, ev := range events {
		if ev.Type != domain.EvBookRecord {
			continue
		}
		p, ok := ev.Payload.(domain.BookRecordPayload)
		if !ok {
			continue
		}
		if p.Sampler != "forced" {
			continue
		}
		pc := p.CorrelationID
		if pc != corrID && ev.CorrelationID != corrID {
			continue
		}
		matches = append(matches, match{ev: ev, pay: p})
	}
	if len(matches) == 0 {
		return domain.Book{}, false, nil
	}
	chosen := matches[0]
	if len(matches) > 1 {
		found := false
		for _, m := range matches {
			if m.pay.Seq == bookSeq {
				chosen = m
				found = true
				break
			}
		}
		if !found && bookSeq != 0 {
			return domain.Book{}, false, fmt.Errorf("forced book.record corr=%s: no snapshot with BookSeq=%d", corrID, bookSeq)
		}
	}
	if bookSeq != 0 && chosen.pay.Seq != bookSeq {
		return domain.Book{}, false, fmt.Errorf("forced book.record corr=%s seq=%d != DecisionPayload.BookSeq=%d", corrID, chosen.pay.Seq, bookSeq)
	}
	return BookFromRecord(chosen.pay, chosen.ev.TS), true, nil
}

// StepsFromAudit reconstructs ordered Decide/DecideExit/Settle steps from a v2
// audit day. Markets and exit inputs come from the manifest/config; signals and
// underwriter plans are reconstructed verbatim from research.read /
// underwrite.plan events; decision/exit books are the forced book.record
// snapshots linked by correlation_id + BookSeq.
func StepsFromAudit(events []domain.Event, cfg RunConfig) ([]Step, error) {
	sigsByCorr := map[string]domain.Signal{}
	sigsByCT := map[string]domain.Signal{}
	plansByCorr := map[string]domain.UnderwritePlan{}
	plansByCT := map[string]domain.UnderwritePlan{}

	keyCT := func(corr, ticker string) string { return corr + "|" + ticker }
	for _, ev := range events {
		switch ev.Type {
		case domain.EvResearchRead:
			p, ok := ev.Payload.(domain.ResearchReadPayload)
			if !ok {
				continue
			}
			exp := ev.TS.Add(time.Hour)
			sig := domain.Signal{
				Source: "audit", PYesRaw: p.PRaw, PYesCal: p.PRaw,
				Confidence: 0.5, ExpiresAt: exp, ResearchPassID: p.PassID,
				Context: p.PromptHash, PassTS: ev.TS,
				ContextFingerprint: p.ContextFingerprint,
			}
			sigsByCorr[ev.CorrelationID] = sig
			sigsByCT[keyCT(ev.CorrelationID, ev.Ticker)] = sig
		case domain.EvUnderwritePlan:
			p, ok := ev.Payload.(domain.UnderwritePlanPayload)
			if !ok {
				continue
			}
			plan := domain.UnderwritePlan{
				Approved: p.Approved, MaxContracts: p.MaxContracts,
				MaxPrice: p.MaxPrice, MinEdge: p.MinEdge, Veto: p.Veto, Reason: p.Reason,
			}
			plansByCorr[ev.CorrelationID] = plan
			plansByCT[keyCT(ev.CorrelationID, ev.Ticker)] = plan
		}
	}

	var steps []Step
	held := map[string]domain.Position{}
	for _, ev := range events {
		switch ev.Type {
		case domain.EvFill:
			p, ok := ev.Payload.(domain.FillPayload)
			if !ok {
				continue
			}
			pos := held[ev.Ticker]
			pos.Ticker = ev.Ticker
			if pos.Side == "" {
				pos.Side = "yes"
			}
			oldHeld := pos.Count
			pos.Count += p.Count
			if pos.Count > 0 {
				pos.EntryAvg = (pos.EntryAvg*oldHeld + p.Price*p.Count) / pos.Count
			}
			pos.LastFillPrice = p.Price
			pos.LastFillAt = ev.TS
			held[ev.Ticker] = pos
		case domain.EvDecision:
			p, ok := ev.Payload.(domain.DecisionPayload)
			if !ok {
				continue
			}
			corr := ev.CorrelationID
			book, _, err := FindForcedBook(events, corr, p.BookSeq)
			if err != nil {
				return nil, err
			}
			m := marketForAudit(ev.Ticker, ev.TS, cfg)
			sig, ok := sigsByCT[keyCT(corr, ev.Ticker)]
			if !ok {
				sig = sigsByCorr[corr]
			}
			// A v2 audit day signal's PYesCal is the recorded raw read unless a
			// manifest seeded p_cal via research; CalibN/EdgePolicies in the
			// initial state still gate lane eligibility.
			plan, ok := plansByCT[keyCT(corr, ev.Ticker)]
			if !ok {
				plan = plansByCorr[corr]
			}
			steps = append(steps, Step{
				Kind: StepDecide, At: ev.TS.UTC(), Tag: "v2_audit",
				CorrelationID: corr, Ticker: ev.Ticker, Market: m,
				Book: book, Signal: sig, Plan: plan,
			})
		case domain.EvExitDecision:
			p, ok := ev.Payload.(domain.ExitDecisionPayload)
			if !ok {
				continue
			}
			corr := ev.CorrelationID
			book, _, err := FindForcedBook(events, corr, p.BookSeq)
			if err != nil {
				return nil, err
			}
			m := marketForAudit(ev.Ticker, ev.TS, cfg)
			ei, ok := cfg.Exits[corr]
			if !ok {
				ei = cfg.Exits[keyCT(corr, ev.Ticker)]
			}
			if !ok {
				pos := held[ev.Ticker]
				if pos.Ticker == "" {
					pos.Ticker = ev.Ticker
				}
				if pos.Side == "" {
					pos.Side = "yes"
				}
				ei = ExitInput{Position: pos, Request: domain.ExitRequest{Reason: p.Reason}}
			}
			if ei.Position.Ticker == "" {
				ei.Position.Ticker = ev.Ticker
			}
			if ei.Request.Reason == "" {
				ei.Request.Reason = p.Reason
			}
			steps = append(steps, Step{
				Kind: StepExit, At: ev.TS.UTC(), Tag: "v2_audit",
				CorrelationID: corr, Ticker: ev.Ticker, Market: m,
				Book: book, Position: ei.Position, ExitRequest: ei.Request,
			})
		case domain.EvSettle:
			p, ok := ev.Payload.(domain.SettlePayload)
			if !ok {
				continue
			}
			outcome, err := outcomeFloat(p.Outcome)
			if err != nil {
				continue
			}
			pos, ok := held[ev.Ticker]
			if !ok || pos.Count <= 0 {
				// No reconstructed position: still apply a deductible settle
				// with zero entry so seen_settlements/reload behavior is real.
				pos = domain.Position{Ticker: ev.Ticker}
			}
			steps = append(steps, Step{
				Kind: StepSettle, At: ev.TS.UTC(), Ticker: ev.Ticker, Tag: "v2_audit",
				Settle: SettleInput{
					Ticker: ev.Ticker, Outcome: outcome, SettleTS: ev.TS,
					Entry: pos.EntryAvg, Size: pos.Count, Pnl: p.Pnl,
				},
			})
			delete(held, ev.Ticker)
		}
	}
	return steps, nil
}

func marketForAudit(ticker string, at time.Time, cfg RunConfig) domain.Market {
	if m, ok := cfg.Markets[ticker]; ok {
		if m.Ticker == "" {
			m.Ticker = ticker
		}
		if m.Series == "" {
			m.Series = seriesOf(ticker)
		}
		if m.CloseAt.IsZero() {
			m.CloseAt = at.Add(24 * time.Hour)
		}
		return m
	}
	return inferMarket(ticker, at)
}

func outcomeFloat(s string) (float64, error) {
	ls := strings.ToLower(strings.TrimSpace(s))
	switch ls {
	case "yes", "true":
		return 1, nil
	case "no", "false":
		return 0, nil
	}
	return strconv.ParseFloat(ls, 64)
}

func seriesOf(ticker string) string {
	if i := strings.LastIndex(ticker, "-"); i > 0 {
		return ticker[:i]
	}
	return ticker
}
