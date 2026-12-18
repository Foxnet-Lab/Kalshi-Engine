// Package embed implements the M2b embed agent (§15): a DURABLE audit consumer
// that persists EvBookRecord payloads VERBATIM into market_records (I7: the
// memory row reproduces the exact audit JSONL line bytes), builds versioned
// feature vectors (vector_version "1.0", 4 channels x 2 dims = 8), rebuilds
// the in-process analog index at boot (or from the append-only log with
// --rebuild-index), and stamps label_ts/label ONLY from settled outcomes
// (I9 — never proxy-labeled from live prices).
package embed

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/domain"
	"kalshi-v2/internal/memory"
)

// VectorVersion is the current feature schema ("1.0"). Version upgrades
// re-embed or exclude old vectors — never silently mix.

// Embedder is the durable memory consumer.
type Embedder struct {
	bus   *audit.Bus
	store *memory.Store
	meta  func(ticker string) (domain, category, series string) // nil = "" meta
	quiet bool                                                  // replay mode: suppress ALL bus publishes (offline JSONL recovery
	//            must never append new lines back into --audit-dir, M2BC-AUD-09)

	provider Provider
	queued   bool
	queueCap int

	mu     sync.Mutex
	states map[string]*tickerState // per-ticker research/context cache
}

type tickerState struct {
	pRaw, conf  float64
	fp          string
	hasResearch bool
}

// NewEmbedder wires the synchronous deterministic embedder (M0–M6 behavior is
// bit-identical). meta resolves market metadata for vectors (nil = unknown —
// domain falls back to whole-store analog search).
func NewEmbedder(bus *audit.Bus, store *memory.Store, meta func(ticker string) (string, string, string)) *Embedder {
	return &Embedder{
		bus: bus, store: store, meta: meta, states: map[string]*tickerState{},
		provider: NewDeterministicProvider(), queueCap: 1000,
	}
}

// NewQueuedEmbedder wires the v2.9 durable embed_jobs producer path: book
// records construct point-in-time text and enqueue jobs instead of embedding
// synchronously. The worker drains the queue via JobWorker.
func NewQueuedEmbedder(bus *audit.Bus, store *memory.Store,
	meta func(ticker string) (string, string, string), provider Provider, queueCap int) *Embedder {
	if provider == nil {
		provider = NewDeterministicProvider()
	}
	if queueCap <= 0 {
		queueCap = 1000
	}
	return &Embedder{
		bus: bus, store: store, meta: meta, states: map[string]*tickerState{},
		provider: provider, queued: true, queueCap: queueCap,
	}
}

// Provider returns the active embedding provider (diagnostics/tests).
func (e *Embedder) Provider() Provider {
	if e.provider == nil {
		return NewDeterministicProvider()
	}
	return e.provider
}

// Provider-contract methods let the runtime Embedder act as a Provider view
// over its configured provider (default deterministic 1.0/8).
func (e *Embedder) ID() string      { return e.Provider().ID() }
func (e *Embedder) Dim() int        { return e.Provider().Dim() }
func (e *Embedder) Version() string { return e.Provider().Version() }
func (e *Embedder) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	return e.Provider().Embed(ctx, texts)
}

// Run consumes one durable subscription until ctx is done (the memory plane
// subscribes BEFORE spawning so no early durable event is lost).
func (e *Embedder) Run(ctx context.Context, ch chan domain.Event) {
	for {
		select {
		case <-ctx.Done():
			return
		case ev := <-ch:
			e.OnEvent(ev)
		}
	}
}

// OnEvent persists the records memory cares about (I7) and drives vectors/labels.
func (e *Embedder) OnEvent(ev domain.Event) {
	switch ev.Type {
	case domain.EvBookRecord:
		e.persistVerbatim(ev, "book")
		e.embedFromBook(ev)
	case domain.EvResearchRead:
		e.persistVerbatim(ev, "research.read")
		if p, ok := ev.Payload.(domain.ResearchReadPayload); ok {
			e.cacheResearch(ev.Ticker, p.PRaw, 0, p.ContextFingerprint)
		}
	case domain.EvCommunicatorEst:
		e.persistVerbatim(ev, "communicator.estimate")
		if p, ok := ev.Payload.(domain.CommunicatorEstimatePayload); ok {
			e.cacheResearch(ev.Ticker, p.Probability, p.Confidence, e.stateFP(ev.Ticker))
		}
	case domain.EvVerifierVerdict:
		e.persistVerbatim(ev, "verifier.verdict")
	case domain.EvDecision:
		e.persistVerbatim(ev, "decision")
	case domain.EvSettle:
		e.persistVerbatim(ev, "settle")
		e.labelSettle(ev)
		e.resolveHypotheses(ev) // §15.8: auto-resolve open hypotheses for the ticker
	case domain.EvMemoryLabel:
		// Tie-out hook (§15.6): external labels (NOT exchange-settle) are
		// PERSISTED as kind "memory.label" so a populated-db RebuildIndex can
		// replay the tied_out state, then the vector flag is flipped.
		if p, ok := ev.Payload.(domain.MemoryLabelPayload); ok {
			if p.LabelSource != "exchange settle" {
				e.persistVerbatim(ev, "memory.label")
				_ = e.store.SetTiedOut(p.Ticker, p.TiedOut)
			}
		}
	}
}

// persistVerbatim stores the FULL Event envelope JSON — re-serializing the
// stored payload reproduces the audit JSONL line byte-for-byte (I7).
func (e *Embedder) persistVerbatim(ev domain.Event, kind string) {
	b, err := json.Marshal(ev)
	if err != nil {
		return
	}
	_ = e.store.RecordMarket(ev.Ticker, kind, b, ev.TS, int64(ev.V))
}

func (e *Embedder) cacheResearch(ticker string, pRaw, conf float64, fp string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	st := e.states[ticker]
	if st == nil {
		st = &tickerState{}
		e.states[ticker] = st
	}
	if fp != "" {
		st.fp = fp
	}
	if pRaw > 0 {
		st.pRaw = pRaw
	}
	if conf > 0 {
		st.conf = conf
	}
	st.hasResearch = true
}

func (e *Embedder) stateFP(ticker string) string {
	e.mu.Lock()
	defer e.mu.Unlock()
	if st := e.states[ticker]; st != nil {
		return st.fp
	}
	return ""
}

// embedFromBook builds/updates the market vector from a book record (shared
// encoder — M2BC-AUD-01: index-time encoding is exactly the query-time probe).
func (e *Embedder) embedFromBook(ev domain.Event) {
	p, ok := ev.Payload.(domain.BookRecordPayload)
	if !ok {
		return
	}
	dm, cat, series := "", "", ""
	if e.meta != nil {
		dm, cat, series = e.meta(ev.Ticker)
	}
	e.mu.Lock()
	st := e.states[ev.Ticker]
	provider := e.provider
	queued := e.queued
	queueCap := e.queueCap
	e.mu.Unlock()
	if provider == nil {
		provider = NewDeterministicProvider()
	}
	if queued {
		fp := "none"
		pRaw, conf, hasResearch := 0.0, 0.0, false
		if st != nil {
			if st.fp != "" {
				fp = st.fp
			}
			pRaw, conf, hasResearch = st.pRaw, st.conf, st.hasResearch
		}
		bridgedBook := domain.Book{YesBid: p.YesBid, YesAsk: p.YesAsk, NoBid: p.NoBid, NoAsk: p.NoAsk, YesSize: p.Depth, NoSize: p.Depth}
		summary := ""
		if hasResearch {
			summary = fmt.Sprintf("p_raw=%.4f confidence=%.4f", pRaw, conf)
		}
		text, tokens, truncated := BuildEmbedText(EmbedTextInput{
			Ticker: ev.Ticker, ContextFingerprint: fp, Series: series,
			Domain: dm, Category: cat, AsOf: ev.TS, Book: bridgedBook,
			ResearchSummary: summary, MaxTokens: 8000,
		})
		job := memory.EmbedJob{
			Ticker: ev.Ticker, Fingerprint: fp, AsOf: ev.TS,
			TextHash: contentHash(text), Text: text, TokenEst: tokens, Truncated: truncated,
			Model: provider.ID(), VectorVersion: provider.Version(),
			Status: memory.EmbedJobPending, CorrID: ev.CorrelationID,
			CreatedAt: ev.TS, UpdatedAt: ev.TS,
		}
		if res, err := e.store.EnqueueEmbedJob(job, queueCap, ev.TS); err == nil {
			if !e.quiet && e.bus != nil {
				if res.Created {
					e.publishEmbedJob("enqueue", res.Job)
				}
				for _, s := range res.Superseded {
					e.publishEmbedJob("supersede", s)
				}
				for _, d := range res.Dropped {
					e.publishEmbedJob("failed", d)
				}
			}
		}
		return
	}
	in := VectorInput{Domain: dm, Category: cat, Series: series, Book: domain.Book{YesBid: p.YesBid, YesAsk: p.YesAsk, YesSize: p.Depth, NoSize: p.Depth}}
	if st != nil {
		in.Fingerprint, in.PRaw, in.Conf, in.HasResearch = st.fp, st.pRaw, st.conf, st.hasResearch
	}
	vec := EncodeVector(in, VectorVersion)
	_ = e.store.UpsertVector(memory.LabeledVector{
		Ticker: ev.Ticker, VectorVersion: VectorVersion, Vec: vec,
		Domain: dm, Category: cat, Series: series,
	})
}

func (e *Embedder) publishEmbedJob(phase string, j memory.EmbedJob) {
	if e.bus == nil {
		return
	}
	_ = e.bus.Publish(domain.Event{V: 1, Type: domain.EvEmbedJob, Agent: "embedder",
		Ticker: j.Ticker, CorrelationID: j.CorrID,
		Payload: domain.EmbedJobPayload{
			Phase: phase, JobID: j.ID, Ticker: j.Ticker, Fingerprint: j.Fingerprint,
			TextHash: j.TextHash, Model: j.Model, VectorVersion: j.VectorVersion,
			Status: j.Status, Attempts: j.Attempts, LastError: j.LastError,
		}})
}

// labelSettle stamps a settled outcome (I9: labels only from settled outcomes
// or post-close tie-outs; outcome "yes"->1, "no"->0, else numeric).
func (e *Embedder) labelSettle(ev domain.Event) {
	p, ok := ev.Payload.(domain.SettlePayload)
	if !ok {
		return
	}
	outcome := outcomeToFloat(p.Outcome)
	e.store.SetSettleLabel(ev.Ticker, outcome, ev.TS, "exchange settle", true)
	// Memory-label event for the MEMORY tab + downstream calibration — but
	// NEVER during offline replay (quiet): recovery must not re-append lines
	// to the audit JSONL (M2BC-AUD-09).
	if e.bus != nil && !e.quiet {
		_ = e.bus.Publish(domain.Event{V: 1, Type: domain.EvMemoryLabel, Agent: "embedder",
			Ticker:  ev.Ticker,
			Payload: domain.MemoryLabelPayload{Ticker: ev.Ticker, Outcome: outcome, LabelSource: "exchange settle", TiedOut: true}})
	}
}

func outcomeToFloat(o string) float64 {
	switch o {
	case "yes":
		return 1
	case "no":
		return 0
	}
	f, err := strconv.ParseFloat(o, 64)
	if err != nil {
		return 0.5
	}
	return f
}

// resolveHypotheses auto-resolves every OPEN §15.8 hypothesis for the settled
// ticker: outcome from the settle (0|1), appending a hypothesis_resolutions
// row + a terse reflection, emitted as EvReflection (bus, unless quiet).
func (e *Embedder) resolveHypotheses(ev domain.Event) {
	p, ok := ev.Payload.(domain.SettlePayload)
	if !ok {
		return
	}
	hs, err := e.store.OpenHypotheses(ev.Ticker)
	if err != nil || len(hs) == 0 {
		return
	}
	outcome := outcomeToFloat(p.Outcome)
	for _, h := range hs {
		refl, rerr := e.store.ResolveHypothesis(h.HypID, outcome, ev.TS, "exchange settle", true)
		if rerr != nil || (e.bus == nil || e.quiet) {
			continue
		}
		_ = refl
		_ = e.bus.Publish(domain.Event{V: 1, Type: domain.EvReflection, Agent: "embedder",
			Ticker: ev.Ticker, CorrelationID: h.ResearchPassID,
			Payload: domain.ReflectionPayload{Reflection: refl}})
	}
}

// RebuildIndex re-derives vector_records from the append-only market_records
// (derived stores are rebuildable — I7). It REPLAYS the whole log
// chronologically (id ASC) — research.read / communicator.estimate rebuild the
// per-ticker research cache, settle stamps labels, memory.label re-applies
// tie-outs, and book rows embed with the replayed cache — so a BRAND-NEW
// Embedder calling RebuildIndex on an already-populated memory.db reproduces
// vec[0..7] + tied_out bit-for-bit with NO RebuildFromAudit (M2BC-AUD-09).
func (e *Embedder) RebuildIndex(ctx context.Context) error {
	if err := e.store.ClearVectors(); err != nil {
		return err
	}
	e.mu.Lock()
	e.states = map[string]*tickerState{} // start from a clean cache
	e.mu.Unlock()
	e.quiet = true
	defer func() { e.quiet = false }()

	rows, err := e.store.MarketRecordsChronological(ctx)
	if err != nil {
		return err
	}
	for _, r := range rows {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var ev domain.Event
		if err := json.Unmarshal([]byte(r.PayloadJSON), &ev); err != nil {
			continue
		}
		decodeTypedPayload(&ev)
		switch r.Kind {
		case "book":
			if p, ok := ev.Payload.(domain.BookRecordPayload); ok {
				e.mu.Lock()
				st := e.states[r.Ticker]
				e.mu.Unlock()
				dm, cat, series := "", "", ""
				if e.meta != nil {
					dm, cat, series = e.meta(r.Ticker)
				}
				in := VectorInput{
					Domain: dm, Category: cat, Series: series,
					Book: domain.Book{YesBid: p.YesBid, YesAsk: p.YesAsk, YesSize: p.Depth, NoSize: p.Depth},
				}
				if st != nil {
					in.Fingerprint, in.PRaw, in.Conf, in.HasResearch = st.fp, st.pRaw, st.conf, st.hasResearch
				}
				vec := EncodeVector(in, VectorVersion)
				if err := e.store.UpsertVector(memory.LabeledVector{
					Ticker: r.Ticker, VectorVersion: VectorVersion, Vec: vec,
					Domain: dm, Category: cat, Series: series,
				}); err != nil {
					return err
				}
			}
		case "research.read":
			if p, ok := ev.Payload.(domain.ResearchReadPayload); ok {
				e.cacheResearch(r.Ticker, p.PRaw, 0, p.ContextFingerprint)
			}
		case "communicator.estimate":
			if p, ok := ev.Payload.(domain.CommunicatorEstimatePayload); ok {
				e.cacheResearch(r.Ticker, p.Probability, p.Confidence, e.stateFP(r.Ticker))
			}
		case "settle":
			if p, ok := ev.Payload.(domain.SettlePayload); ok {
				if _, err := e.store.SetSettleLabel(r.Ticker, outcomeToFloat(p.Outcome), r.TS, "exchange settle", true); err != nil {
					return err
				}
			}
		case "memory.label":
			if p, ok := ev.Payload.(domain.MemoryLabelPayload); ok {
				if err := e.store.SetTiedOut(r.Ticker, p.TiedOut); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// decodeTypedPayload re-decodes a JSONL-loaded Event's map payload into its
// typed form so RebuildFromAudit reproduces the LIVE OnEvent behavior
// (M2BC-AUD-08: research/communicator/book/settle/memory.label state).
func decodeTypedPayload(ev *domain.Event) {
	raw, err := json.Marshal(ev.Payload)
	if err != nil {
		return
	}
	switch ev.Type {
	case domain.EvBookRecord:
		var p domain.BookRecordPayload
		if json.Unmarshal(raw, &p) == nil {
			ev.Payload = p
		}
	case domain.EvResearchRead:
		var p domain.ResearchReadPayload
		if json.Unmarshal(raw, &p) == nil {
			ev.Payload = p
		}
	case domain.EvCommunicatorEst:
		var p domain.CommunicatorEstimatePayload
		if json.Unmarshal(raw, &p) == nil {
			ev.Payload = p
		}
	case domain.EvVerifierVerdict:
		var p domain.VerifierVerdictPayload
		if json.Unmarshal(raw, &p) == nil {
			ev.Payload = p
		}
	case domain.EvSettle:
		var p domain.SettlePayload
		if json.Unmarshal(raw, &p) == nil {
			ev.Payload = p
		}
	case domain.EvMemoryLabel:
		var p domain.MemoryLabelPayload
		if json.Unmarshal(raw, &p) == nil {
			ev.Payload = p
		}
	}
}

// RebuildFromAudit re-ingests audit JSONL (--audit-dir/*.jsonl) into the
// append-only store ONLY when it is EMPTY (MarketRecordCount == 0 — re-running
// must never duplicate rows, M2BC-AUD-08). Events replay in TIMESTAMP order
// with typed payloads so the research/communicator/settle cache RebuildIndex
// needs reproduces live EncodeVector bit-for-bit. Returns ingested count.
func (e *Embedder) RebuildFromAudit(ctx context.Context, auditDir string) (int, error) {
	// Guard: never re-ingest into a populated store (idempotency, M2BC-AUD-08).
	if n, err := e.store.MarketRecordCount(""); err == nil && n > 0 {
		return 0, nil
	}
	files, err := filepath.Glob(filepath.Join(auditDir, "*.jsonl"))
	if err != nil {
		return 0, err
	}
	sort.Strings(files)
	var events []domain.Event
	for _, f := range files {
		data, rerr := os.ReadFile(f)
		if rerr != nil {
			continue
		}
		for _, line := range strings.Split(string(data), "\n") {
			line = strings.TrimSpace(line)
			if line == "" {
				continue
			}
			var ev domain.Event
			if jerr := json.Unmarshal([]byte(line), &ev); jerr != nil {
				continue
			}
			if ev.TS.IsZero() {
				ev.TS = time.Now().UTC()
			}
			events = append(events, ev)
		}
	}
	sort.SliceStable(events, func(i, j int) bool { return events[i].TS.Before(events[j].TS) })
	e.quiet = true // suppress ALL bus publishes during recovery (M2BC-AUD-09)
	defer func() { e.quiet = false }()
	kept := 0
	for _, ev := range events {
		if ctx.Err() != nil {
			break
		}
		// Raw JSONL lines stay raw in the store (persistVerbatim marshals the
		// SAME envelope); only the PLAYLING of state uses typed payloads.
		decodeTypedPayload(&ev)
		e.OnEvent(ev)
		kept++
	}
	return kept, nil
}
