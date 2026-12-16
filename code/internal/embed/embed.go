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
	"hash/fnv"
	"math"
	"strconv"
	"sync"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/domain"
	"kalshi-v2/internal/memory"
)

// VectorVersion is the current feature schema ("1.0"). Version upgrades
// re-embed or exclude old vectors — never silently mix.
const VectorVersion = "1.0"

// VectorDim = 4 channels x 2 dims: identity, context, market state, research.
const VectorDim = 8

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

// buildVector computes the deterministic 8-dim vector (vector_version 1.0):
// identity, context, market state, research state.
func buildVector(ticker, domain, category, series string, book domain.Book, st *tickerState) []float32 {
	v := make([]float32, VectorDim)
	v[0] = float32(hashF(domain + ":" + category))
	v[1] = float32(hashF(series))
	fp := ""
	if st != nil {
		fp = st.fp
	}
	v[2] = float32(hashF(fp))
	v[3] = float32(len(fp)%997) / 997
	bid := 0.0
	if book.YesBid != nil {
		bid = *book.YesBid
	}
	v[4] = float32(clamp01(bid))
	v[5] = float32(clamp01(math.Log10(book.YesSize+1) / 4))
	pr, cf := 0.5, 0.5
	if st != nil && st.hasResearch {
		pr, cf = st.pRaw, st.conf
	}
	v[6] = float32(clamp01(pr))
	v[7] = float32(clamp01(cf))
	return v
}

func hashF(s string) float32 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(s))
	return float32(h.Sum64()) / float32(math.MaxUint64)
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

// embedFromBook builds/updates the market vector from a book record.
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
	vec := buildVector(ev.Ticker, dm, cat, series,
		domain.Book{YesBid: p.YesBid, YesAsk: p.YesAsk, YesSize: p.Depth, NoSize: p.Depth}, st)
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
// (derived stores are rebuildable — I7): re-embed from book rows, re-apply
// settle labels from settle rows, and drop the old derived vectors.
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
		// Rebuild with an empty research cache (deterministic from the log).
		vec := buildVector(r.Ticker, dm, cat, series,
			domain.Book{YesBid: p.YesBid, YesAsk: p.YesAsk, YesSize: p.Depth, NoSize: p.Depth}, nil)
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
	labeled := 0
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
		if _, err := e.store.SetSettleLabel(r.Ticker, outcomeToFloat(p.Outcome), r.TS, "exchange settle", true); err == nil {
			labeled++
		}
	}
	_ = labeled
	return nil
}
