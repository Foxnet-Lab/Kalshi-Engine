package read

// BookHub — §12.9 book streaming & buffering pipeline (normative).
//
// Stages:
//   1. Ingest      bounded raw-frame channel (WS reader never blocks; overflow
//                  drops + marks dirty + requests a snapshot, counted).
//   2. Applier     seq-ordered, snapshot-replace, seq-based gap detection
//                  (never discard on low exchange clock; an unseen level is NOT
//                  a gap). Torn books are impossible: bids and asks live in
//                  SEPARATE level maps (best bid = max bid, best ask = min ask,
//                  so bid <= ask holds structurally) and consumers only ever see
//                  fully-applied, compiled states.
//   3-4. Conflate  per-market coalescer (--book-conflate-ms) publishing the
//                  latest fully-applied state + monotonic BookSeq; Latest(ticker)
//                  pull API (no unbounded per-consumer queues).
//   5-7. Staleness / hot set / REST fallback.
//
// Records: BookUpdate bus events are observability-only (NOT audited);
// `book.record` is emitted by the HUB-OWNED sampler (>=1/15s per market and on
// moves >= --book-record-move-cents) and persisted verbatim by audit (I7).
// CaptureBook is the atomic capture-and-return used by Decide/DecideExit (I3).

import (
	"context"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/domain"
)

// FrameKind distinguishes wire-level frames.
type FrameKind int

const (
	FrameSnapshot FrameKind = iota
	FrameDelta
)

// LevelChanges is a normalized delta on ONE side (bids or asks, YES scale):
// keys are cents (price*10000). Set maps price -> SIGNED quantity change
// (accumulated by the applier — the real orderbook_delta stream sends one
// per-order change); Remove is an explicit level deletion.
type LevelChanges struct {
	Set    map[int]float64
	Remove map[int]struct{}
}

// WSFrame is one raw, exchange-ordered frame entering the hub. Snapshots carry
// full Bids + Asks; deltas carry per-side LevelChanges.
type WSFrame struct {
	Kind   FrameKind
	Market string
	Seq    int64 // per-subscription seq
	Bids   map[int]float64
	Asks   map[int]float64
	Bid    LevelChanges
	Ask    LevelChanges
	At     time.Time
}

// HubStats is the §12.9.8 telemetry snapshot.
type HubStats struct {
	Markets, Dirty, Stale, Hot                  int
	Drops, Resnapshots, GapRepairs, StaleDeltas int64
}

// BookHub provides Latest(ticker) reads, bus events, and CaptureBook.
type BookHub struct {
	mu     sync.Mutex
	state  map[string]*marketState
	hot    map[string]bool
	hotMax int

	rawCh chan WSFrame

	recordInterval  time.Duration
	recordMoveCents float64
	staleAfter      time.Duration

	bus           *audit.Bus
	onReqSnapshot func(ctx context.Context, markets []string) error
	onHotChange   func(add, remove []string)

	order []string // insertion order for deterministic (oldest-first) eviction

	lastStreamSeq int64         // per-subscription stream seq (increments ACROSS markets)
	conflate      time.Duration // coalescer tick (book.update/sampler, default 150ms)

	drops                      atomic.Int64 // rawCh overflow drops (M1-AUD-05: real drops in Stats)
	resnaps, gaps, staleDeltas int64
}

type marketState struct {
	ticker     string
	bids, asks map[int]float64
	lastSeq    int64 // (retained; per-market seq no longer drives gap detection)
	known      bool
	dirty      bool
	book       domain.Book
	bookSeq    int64
	changed    bool
	lastRec    time.Time
	lastRecBid *float64 // last RECORDED bid/ask baselines — updated only when a
	lastRecAsk *float64 // book.record is emitted (incl. CaptureBook), so `move`
	//                       compares against records, not the last compile
	//                       (M1-AUD-08).
	recvAt time.Time
	at     time.Time
}

// NewBookHub builds the hub. onReqSnapshot is invoked when a market is marked
// dirty (the WS client sends get_snapshot); onHotChange notifies subscription
// add/delete ops.
func NewBookHub(bus *audit.Bus, rawBuffer int, recordInterval, staleAfter time.Duration,
	recordMoveCents float64, hotMax int,
	onReqSnapshot func(ctx context.Context, markets []string) error,
	onHotChange func(add, remove []string)) *BookHub {
	if rawBuffer <= 0 {
		rawBuffer = 4096
	}
	return &BookHub{
		state:           map[string]*marketState{},
		hot:             map[string]bool{},
		hotMax:          hotMax,
		rawCh:           make(chan WSFrame, rawBuffer),
		recordInterval:  recordInterval,
		recordMoveCents: recordMoveCents,
		staleAfter:      staleAfter,
		bus:             bus,
		onReqSnapshot:   onReqSnapshot,
		onHotChange:     onHotChange,
		conflate:        150 * time.Millisecond,
	}
}

// Raw is the bounded ingest channel the WS reader writes to (never blocks —
// overflow drops and is counted, with the market marked dirty).
func (h *BookHub) Raw() chan<- WSFrame { return h.rawCh }

// Start runs the worker (frame drain) + the coalescer/sampler loop.
func (h *BookHub) Start(ctx context.Context) {
	go h.worker(ctx)
	go h.sampler(ctx)
}

func (h *BookHub) sampler(ctx context.Context) {
	tk := time.NewTicker(h.conflate)
	defer tk.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tk.C:
			h.emitCoalesced(time.Now().UTC())
		}
	}
}

func (h *BookHub) worker(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case f := <-h.rawCh:
			h.processFrame(f)
		}
	}
}

// processFrame applies one frame under the applier rules (§12.9.2 /
// M1-HOTFIX-3 §2). Kalshi `orderbook_delta` seq increments per SUBSCRIPTION
// across all markets (sid-scoped stream), so gap detection is stream-level
// (h.lastStreamSeq), not per market. Every frame refreshes recvAt so live
// markets never trip Stale after 5s.
func (h *BookHub) processFrame(f WSFrame) {
	h.mu.Lock()
	st := h.state[f.Market]
	if st == nil {
		h.mu.Unlock()
		return
	}
	now := time.Now().UTC()
	st.recvAt = now
	switch f.Kind {
	case FrameSnapshot:
		st.bids = cloneLevels(f.Bids)
		st.asks = cloneLevels(f.Asks)
		st.known = true
		st.dirty = false
		st.at = f.At
		st.changed = true
		if f.Seq > h.lastStreamSeq {
			h.lastStreamSeq = f.Seq
		}
	case FrameDelta:
		if !st.known {
			st.dirty = true
			h.resnaps++
			h.requestSnapshotLocked(f.Market)
			if f.Seq > h.lastStreamSeq {
				h.lastStreamSeq = f.Seq
			}
		} else if f.Seq <= h.lastStreamSeq {
			// Duplicate / out-of-order stream frame — count, ignore.
			h.staleDeltas++
		} else if f.Seq > h.lastStreamSeq+1 {
			// Real STREAM gap: a missed seq may belong to ANY market on this
			// sid, so dirty ALL currently-known hot markets and repair the
			// whole set once (M1-AUD-02); never patch across the gap.
			h.gaps++
			h.markAllDirtyLocked()
			h.lastStreamSeq = f.Seq
		} else {
			applyChanges(st.bids, f.Bid)
			applyChanges(st.asks, f.Ask)
			h.lastStreamSeq = f.Seq
			st.at = f.At
			st.changed = true
		}
	}
	h.mu.Unlock()
}

// ResetStreamSeq resets the subscription-scoped stream seq (call on connect /
// reconnect / after get_snapshot — a fresh subscription restarts seq at 1, and
// the old stream value must not be treated as a gap). All currently-known hot
// markets are marked dirty until replaced by a fresh snapshot (M1-AUD-02).
func (h *BookHub) ResetStreamSeq() {
	h.mu.Lock()
	h.lastStreamSeq = 0
	for _, m := range h.order {
		if st := h.state[m]; st != nil && st.known {
			st.dirty = true
		}
	}
	h.mu.Unlock()
}

// markAllDirtyLocked dirties every known hot market and requests ONE
// get_snapshot for the whole set (caller holds h.mu; M1-AUD-02).
func (h *BookHub) markAllDirtyLocked() {
	var all []string
	for _, m := range h.order {
		if st := h.state[m]; st != nil && st.known {
			st.dirty = true
			all = append(all, m)
		}
	}
	if len(all) > 0 {
		h.requestSnapshotLocked(all...)
	}
}

// CountDrop records a bounded-ingest overflow drop (atomic — M1-AUD-05).
func (h *BookHub) CountDrop() { h.drops.Add(1) }

func cloneLevels(m map[int]float64) map[int]float64 {
	out := make(map[int]float64, len(m))
	for p, q := range m {
		out[p] = q
	}
	return out
}

// applyChanges accumulates signed quantity deltas at each price (the real
// orderbook_delta stream sends ONE change per order: delta_fp can be positive
// on rest or negative on fill/remove, and several orders rest at one price —
// so levels ACCUMULATE; a non-positive aggregate removes the level).
// Snapshots set absolute levels (they bypass this function).
func applyChanges(levels map[int]float64, c LevelChanges) {
	for p, q := range c.Set {
		n := levels[p] + q
		if n <= 0 {
			delete(levels, p)
		} else {
			levels[p] = n
		}
	}
	for p := range c.Remove {
		delete(levels, p)
	}
}

func (h *BookHub) requestSnapshotLocked(markets ...string) {
	if h.onReqSnapshot != nil && len(markets) > 0 {
		_ = h.onReqSnapshot(context.Background(), markets)
	}
}

// compile builds the internally-consistent domain.Book view. Bids and asks are
// separate maps, so best bid (max bid) <= best ask (min ask) structurally.
func (st *marketState) compile(now time.Time) {
	b := domain.Book{Seq: st.bookSeq, At: st.at}
	var bid, ask float64 = 0, math.MaxFloat64
	for p, q := range st.bids {
		if q > 0 {
			bid = math.Max(bid, float64(p)/10000)
		}
	}
	for p, q := range st.asks {
		if q > 0 {
			ask = math.Min(ask, float64(p)/10000)
		}
	}
	if bid > 0 {
		b.YesBid = &bid
		b.NoAsk = 1 - bid
	}
	if ask < math.MaxFloat64 {
		b.YesAsk = ask
		n := 1 - ask
		b.NoBid = &n
	}
	var bidDepth, askDepth float64
	for _, q := range st.bids {
		bidDepth += math.Max(q, 0)
	}
	for _, q := range st.asks {
		askDepth += math.Max(q, 0)
	}
	b.YesSize, b.NoSize = bidDepth, askDepth
	st.book = b
}

// Latest is the non-blocking pull API (§12.9.4). No per-consumer queues.
func (h *BookHub) Latest(ticker string) (domain.Book, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	st, ok := h.state[ticker]
	if !ok || !st.known {
		return domain.Book{}, false
	}
	st.compile(time.Now().UTC())
	return st.book, true
}

// CaptureBook is atomic capture-and-return (I3): snapshots the immutable Book,
// emits a forced book.record (same correlation_id, BookSeq), and returns that
// exact Book — the same value Decide/DecideExit consume (byte-for-byte, asserted).
func (h *BookHub) CaptureBook(ticker, correlationID string) (domain.Book, bool) {
	h.mu.Lock()
	st, ok := h.state[ticker]
	if !ok || !st.known {
		h.mu.Unlock()
		return domain.Book{}, false
	}
	st.bookSeq++
	st.compile(time.Now().UTC())
	st.book.Seq = st.bookSeq
	book := st.book
	rec := bookRecordFor(st, "forced", correlationID)
	tk := st.ticker
	recordBaseline(st) // capture baseline too — CaptureBook IS a record (M1-AUD-08)
	h.mu.Unlock()
	h.emitRecord(rec, tk)
	return book, true
}

// bookUpdateFor renders the observability book.update payload (NOT audited —
// M1-AUD-08: EvBookUpdate never hits the JSONL audit stream).
func bookUpdateFor(st *marketState) domain.BookUpdatePayload {
	var yb, nb *float64
	if st.book.YesBid != nil {
		v := *st.book.YesBid
		yb = &v
	}
	if st.book.NoBid != nil {
		v := *st.book.NoBid
		nb = &v
	}
	return domain.BookUpdatePayload{
		Seq:    st.book.Seq,
		YesBid: yb,
		NoBid:  nb,
		YesAsk: st.book.YesAsk,
		NoAsk:  st.book.NoAsk,
		Mid:    (pbOr(yb) + st.book.YesAsk) / 2,
		Spread: st.book.YesAsk - pbOr(yb),
		Depth:  st.book.YesSize,
		Stale:  st.dirty,
	}
}

// bookRecordFor renders a book.record payload for audit + memory (I7).
// B4 invariant (M1-HOTFIX-3 §5): a nil YesBid/NoBid stays nil — NEVER converted
// to a real 0¢ level (null in JSON, indistinguishable-round-trip preserved).
func bookRecordFor(st *marketState, sampler, corr string) domain.BookRecordPayload {
	rec := domain.BookRecordPayload{
		BookUpdatePayload: bookUpdateFor(st),
		Sampler:           sampler,
	}
	if corr != "" {
		rec.CorrelationID = corr
	}
	return rec
}

// recordBaseline stores the last RECORDED (emitted) bid/ask on the market so a
// `move` sampler compares against records — even when Latest()/CaptureBook
// recompiled st.book in between (M1-AUD-08).
func recordBaseline(st *marketState) {
	st.lastRecBid = copyP(st.book.YesBid)
	if st.book.YesAsk > 0 {
		v := st.book.YesAsk
		st.lastRecAsk = &v
	} else {
		st.lastRecAsk = nil
	}
}

// moveFromBaseline reports whether the compiled book moved >= moveCents/100
// from the last RECORDED bid or ask (either side; M1-AUD-08).
func moveFromBaseline(st *marketState, moveCents float64) bool {
	thr := moveCents / 100.0
	if st.book.YesBid != nil && st.lastRecBid != nil &&
		math.Abs(*st.book.YesBid-*st.lastRecBid) >= thr {
		return true
	}
	if st.book.YesAsk > 0 && st.lastRecAsk != nil &&
		math.Abs(st.book.YesAsk-*st.lastRecAsk) >= thr {
		return true
	}
	return false
}

func copyP(p *float64) *float64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func pbOr(p *float64) float64 {
	if p == nil {
		return 0
	}
	return *p
}

func (h *BookHub) emitRecord(rec domain.BookRecordPayload, ticker string) {
	if h.bus != nil {
		_ = h.bus.Publish(domain.Event{V: 1, Type: domain.EvBookRecord, Ticker: ticker, Payload: rec})
	}
}

// Age returns the staleness of a market (receive-time based).
func (h *BookHub) Age(ticker string) time.Duration {
	h.mu.Lock()
	defer h.mu.Unlock()
	st, ok := h.state[ticker]
	if !ok {
		return 0
	}
	return time.Since(st.recvAt)
}

// Stale reports whether a market's book is older than --book-stale-ms.
func (h *BookHub) Stale(ticker string) bool { return h.Age(ticker) > h.staleAfter }

// AddMarkets subscribes markets into the hot set (bounded); returns evicted names.
func (h *BookHub) AddMarkets(markets []string) (evicted []string) {
	h.mu.Lock()
	var added []string
	for _, m := range markets {
		if h.hot[m] {
			continue
		}
		added = append(added, m)
		h.hot[m] = true
		h.order = append(h.order, m)
		if h.state[m] == nil {
			h.state[m] = &marketState{ticker: m, bids: map[int]float64{}, asks: map[int]float64{}, recvAt: time.Now().UTC()}
		}
	}
	// Deterministic oldest-first eviction beyond the hot-set cap.
	for len(h.hot) > h.hotMax && len(h.order) > 0 {
		m := h.order[0]
		h.order = h.order[1:]
		if h.hot[m] {
			delete(h.hot, m)
			delete(h.state, m)
			evicted = append(evicted, m)
		}
	}
	h.mu.Unlock()
	if len(added) > 0 && h.onHotChange != nil {
		h.onHotChange(added, nil)
	}
	if len(evicted) > 0 && h.onHotChange != nil {
		h.onHotChange(nil, evicted)
	}
	return evicted
}

// RemoveMarkets unsubscribes markets.
func (h *BookHub) RemoveMarkets(markets []string) {
	h.mu.Lock()
	for _, m := range markets {
		delete(h.hot, m)
		delete(h.state, m)
		for i, o := range h.order {
			if o == m {
				h.order = append(h.order[:i], h.order[i+1:]...)
				break
			}
		}
	}
	h.mu.Unlock()
	if h.onHotChange != nil {
		h.onHotChange(nil, markets)
	}
}

// RequestSnapshots forces replacement for markets (overflow drop / reconnect
// path): marks them dirty and requests get_snapshot (repaired by replacement,
// never by guessing — §12.9.1).
func (h *BookHub) RequestSnapshots(markets []string) {
	h.mu.Lock()
	for _, m := range markets {
		if st := h.state[m]; st != nil {
			st.dirty = true
		}
	}
	h.mu.Unlock()
	for _, m := range markets {
		h.requestSnapshotLocked(m) // reuses the same guard; fine to call unlocked too
	}
}

// InjectSnapshot plants a full REST-fallback book WITHOUT touching the stream
// seq (M1-HOTFIX-3 §2): it updates levels, recvAt, book.At, and increments the
// monotonic BookSeq — the subscription stream seq belongs to the WS stream.
func (h *BookHub) InjectSnapshot(market string, bids, asks map[int]float64, at time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	st, ok := h.state[market]
	if !ok {
		// REST fallback may serve off-hot-set markets at boot: materialize.
		st = &marketState{ticker: market, bids: map[int]float64{}, asks: map[int]float64{}, recvAt: time.Now().UTC()}
		h.state[market] = st
		h.hot[market] = true
		h.order = append(h.order, market)
	}
	st.bids = cloneLevels(bids)
	st.asks = cloneLevels(asks)
	st.known = true
	st.dirty = false
	st.recvAt = time.Now().UTC()
	st.at = at
	st.changed = true
	st.bookSeq++
}

// SetHotMax adjusts the hot-set cap live and EVICTS the excess (oldest-first),
// invoking onHotChange(nil, evicted) so the WS client unsubscribes
// (M1-HOTFIX-3 §4 — governor levers shrink the hot set under choke).
func (h *BookHub) SetHotMax(n int) {
	h.mu.Lock()
	var evicted []string
	for len(h.hot) > n && len(h.order) > 0 {
		m := h.order[0]
		h.order = h.order[1:]
		if h.hot[m] {
			delete(h.hot, m)
			delete(h.state, m)
			evicted = append(evicted, m)
		}
	}
	h.hotMax = n
	h.mu.Unlock()
	if len(evicted) > 0 && h.onHotChange != nil {
		h.onHotChange(nil, evicted)
	}
}

// HotList returns the ordered hot-set tickers (REST fallback + telemetry).
func (h *BookHub) HotList() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.order...)
}

// HotMaxCap returns the current hot-set cap (levers/tests).
func (h *BookHub) HotMaxCap() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.hotMax
}

// Stats returns hub telemetry (§12.9.8).
func (h *BookHub) Stats() HubStats {
	h.mu.Lock()
	defer h.mu.Unlock()
	var s HubStats
	for _, st := range h.state {
		s.Markets++
		if st.dirty {
			s.Dirty++
		}
		if time.Since(st.recvAt) > h.staleAfter {
			s.Stale++
		}
	}
	s.Hot = len(h.hot)
	s.Drops = h.drops.Load()
	s.Resnapshots, s.GapRepairs, s.StaleDeltas = h.resnaps, h.gaps, h.staleDeltas
	return s
}

// emitCoalesced publishes coalesced book.update (observability, NOT audited)
// and the hub-owned book.record sampler (`periodic` on the record interval,
// `move` on a recorded-bid/ask move >= recordMoveCents — M1-AUD-08) for every
// changed, known market. Each coalesced emit bumps the monotonic BookSeq so
// records/updates always carry Seq > 0.
func (h *BookHub) emitCoalesced(now time.Time) {
	type out struct {
		tk  string
		upd domain.BookUpdatePayload
		rec *domain.BookRecordPayload
	}
	var pending []out
	h.mu.Lock()
	for _, m := range h.order {
		st := h.state[m]
		if st == nil || !st.known || !st.changed {
			continue
		}
		st.changed = false
		st.bookSeq++ // monotonic seq on every coalesced emit (Seq > 0)
		st.compile(now)
		moved := moveFromBaseline(st, h.recordMoveCents)
		sampler := ""
		switch {
		case moved:
			sampler = "move"
		case h.recordInterval > 0 && now.Sub(st.lastRec) >= h.recordInterval:
			sampler = "periodic"
		case st.lastRec.IsZero():
			sampler = "periodic"
		}
		var rec *domain.BookRecordPayload
		if sampler != "" {
			st.lastRec = now
			r := bookRecordFor(st, sampler, "")
			rec = &r
			recordBaseline(st) // baseline tracks the last RECORD, not compile
		}
		pending = append(pending, out{m, bookUpdateFor(st), rec})
	}
	h.mu.Unlock()
	if h.bus == nil {
		return
	}
	for _, p := range pending {
		// book.update reaches in-memory subscribers only — the audit bus never
		// persists EvBookUpdate (M1-AUD-08).
		_ = h.bus.Publish(domain.Event{V: 1, Type: domain.EvBookUpdate, Ticker: p.tk, Payload: p.upd})
		if p.rec != nil {
			_ = h.bus.Publish(domain.Event{V: 1, Type: domain.EvBookRecord, Ticker: p.tk, Payload: *p.rec})
		}
	}
}
