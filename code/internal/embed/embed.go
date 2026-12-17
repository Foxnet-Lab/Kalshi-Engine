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

	mu     sync.Mutex
	states map[string]*tickerState // per-ticker research/context cache
}

type tickerState struct {
	pRaw, conf  float64
	fp          string
	hasResearch bool
}

// NewEmbedder wires the embedder. meta resolves market metadata for vectors
// (nil = unknown — domain falls back to whole-store analog search).
func NewEmbedder(bus *audit.Bus, store *memory.Store, meta func(ticker string) (string, string, string)) *Embedder {
	return &Embedder{bus: bus, store: store, meta: meta, states: map[string]*tickerState{}}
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
	case domain.EvMemoryLabel:
		// Tie-out hook (§15.6): an external label/tie-out flips the vector flag
		// (tied_out=false -> queryable analog, excluded from calibration seeds).
		if p, ok := ev.Payload.(domain.MemoryLabelPayload); ok {
			if p.LabelSource != "exchange settle" {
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
	e.mu.Unlock()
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

// labelSettle stamps a settled outcome (I9: labels only from settled outcomes
// or post-close tie-outs; outcome "yes"->1, "no"->0, else numeric).
func (e *Embedder) labelSettle(ev domain.Event) {
	p, ok := ev.Payload.(domain.SettlePayload)
	if !ok {
		return
	}
	outcome := outcomeToFloat(p.Outcome)
	e.store.SetSettleLabel(ev.Ticker, outcome, ev.TS, "exchange settle", true)
	// Memory-label event for the MEMORY tab + downstream calibration.
	if e.bus != nil {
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

// RebuildIndex re-derives vector_records from the append-only market_records
// (derived stores are rebuildable — I7): re-embed from book rows (using the
// research/context cache when RebuildFromAudit replayed one), re-apply settle
// labels from settle rows, and drop the old derived vectors.
func (e *Embedder) RebuildIndex(ctx context.Context) error {
	if err := e.store.ClearVectors(); err != nil {
		return err
	}
	books, err := e.store.MarketRecordsByKind(ctx, "book")
	if err != nil {
		return err
	}
	for _, r := range books {
		var ev domain.Event
		if err := json.Unmarshal([]byte(r.PayloadJSON), &ev); err != nil {
			continue
		}
		// The stored Payload decodes as a map — re-decode into the typed payload
		// via a JSON round trip (the log is the only input, I7).
		raw, _ := json.Marshal(ev.Payload)
		var p domain.BookRecordPayload
		if err := json.Unmarshal(raw, &p); err != nil {
			continue
		}
		dm, cat, series := "", "", ""
		if e.meta != nil {
			dm, cat, series = e.meta(r.Ticker)
		}
		// Rebuild WITH the replayed research/context cache (deterministic when
		// RebuildFromAudit replayed events in timestamp order — M2BC-AUD-04).
		e.mu.Lock()
		st := e.states[r.Ticker]
		e.mu.Unlock()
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
	settles, err := e.store.MarketRecordsByKind(ctx, "settle")
	if err != nil {
		return err
	}
	for _, r := range settles {
		var ev domain.Event
		if err := json.Unmarshal([]byte(r.PayloadJSON), &ev); err != nil {
			continue
		}
		raw, _ := json.Marshal(ev.Payload)
		var p domain.SettlePayload
		if err := json.Unmarshal(raw, &p); err != nil {
			continue
		}
		if _, err := e.store.SetSettleLabel(r.Ticker, outcomeToFloat(p.Outcome), r.TS, "exchange settle", true); err != nil {
			return err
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
