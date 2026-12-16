package read

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/domain"
)

// hubHooks records snapshot-repair requests and hot-set add/remove ops.
type hubHooks struct {
	snapshots []string
	adds      []string
	removes   []string
	mux       chan struct{}
}

// mkHub builds a hub with long record intervals (tests drive capture directly).
func mkHub(bus *audit.Bus, stale time.Duration, hotMax int, hk *hubHooks) *BookHub {
	return NewBookHub(bus, 16, time.Hour, stale, 2, hotMax,
		func(_ context.Context, markets []string) error {
			if hk != nil {
				hk.snapshots = append(hk.snapshots, markets...)
			}
			return nil
		},
		func(add, remove []string) {
			if hk != nil {
				hk.adds = append(hk.adds, add...)
				hk.removes = append(hk.removes, remove...)
			}
		})
}

func px(p float64) int { return int(math.Round(p * 10000)) }

func centMap(levels map[float64]float64) map[int]float64 {
	m := make(map[int]float64, len(levels))
	for p, q := range levels {
		m[px(p)] = q
	}
	return m
}

func snap(market string, seq int64, bids, asks map[float64]float64) WSFrame {
	return WSFrame{Kind: FrameSnapshot, Market: market, Seq: seq, Bids: centMap(bids), Asks: centMap(asks), At: time.Now().UTC()}
}

func delta(market string, seq int64, bid, ask LevelChanges) WSFrame {
	return WSFrame{Kind: FrameDelta, Market: market, Seq: seq, Bid: bid, Ask: ask, At: time.Now().UTC()}
}

// torn asserts bid <= ask (structurally guaranteed, but assert anyway).
func torn(t *testing.T, b domain.Book) {
	t.Helper()
	if b.YesBid != nil && b.YesAsk > 0 && *b.YesBid > b.YesAsk+1e-9 {
		t.Fatalf("torn book: bid %v > ask %v", *b.YesBid, b.YesAsk)
	}
}

// §12.9 acceptance: snapshot replaces; deltas apply seq-ordered; an unseen
// price level is NOT a gap (a new resting order is a normal event).
func TestApplierSnapshotReplaceAndUnseenLevel(t *testing.T) {
	bus, _ := audit.NewBus(t.TempDir(), "t")
	defer func() { _ = bus.Close() }()
	h := mkHub(bus, time.Second, 64, nil)

	h.AddMarkets([]string{"KXT-1"})
	h.processFrame(snap("KXT-1", 1, map[float64]float64{0.45: 3, 0.50: 5}, map[float64]float64{0.55: 4}))

	// A bid delta introducing a NEW price level must apply — not a gap.
	h.processFrame(delta("KXT-1", 2, LevelChanges{Set: map[int]float64{px(0.48): 7}}, LevelChanges{}))

	b, ok := h.Latest("KXT-1")
	if !ok {
		t.Fatal("no book after snapshot")
	}
	if b.YesBid == nil || math.Abs(*b.YesBid-0.50) > 1e-6 {
		t.Fatalf("bid = %v, want 0.50", b.YesBid)
	}
	if math.Abs(b.YesAsk-0.55) > 1e-6 {
		t.Fatalf("ask = %v, want 0.55", b.YesAsk)
	}
	torn(t, b)
}

// §12.9 acceptance: gap injection (dropped seq) -> dirty + snapshot repair;
// deltas after a gap are never patched across it.
func TestGapInjectionRepairsBySnapshot(t *testing.T) {
	bus, _ := audit.NewBus(t.TempDir(), "t")
	defer func() { _ = bus.Close() }()
	hk := &hubHooks{}
	h := mkHub(bus, time.Second, 64, hk)

	h.AddMarkets([]string{"KXT-1"})
	h.processFrame(snap("KXT-1", 10, map[float64]float64{0.50: 5}, map[float64]float64{0.60: 5}))
	// seq jumps 10 -> 13 (11, 12 dropped).
	h.processFrame(delta("KXT-1", 13, LevelChanges{Set: map[int]float64{px(0.52): 9}}, LevelChanges{}))

	if st := h.Stats(); st.GapRepairs < 1 {
		t.Fatalf("gap not detected: %+v", st)
	}
	if len(hk.snapshots) < 1 {
		t.Fatal("snapshot repair not requested")
	}
	// The post-gap delta must NOT have patched the book.
	b, _ := h.Latest("KXT-1")
	if b.YesBid == nil || math.Abs(*b.YesBid-0.50) > 1e-6 {
		t.Fatalf("book was patched across a gap: bid = %v", b.YesBid)
	}

	// A fresh snapshot repairs and clears dirty.
	h.processFrame(snap("KXT-1", 14, map[float64]float64{0.52: 9, 0.50: 5}, map[float64]float64{0.58: 5}))
	b, _ = h.Latest("KXT-1")
	if b.YesBid == nil || math.Abs(*b.YesBid-0.52) > 1e-6 {
		t.Fatalf("snapshot did not repair the book: bid = %v", b.YesBid)
	}
	if st := h.Stats(); st.Dirty != 0 {
		t.Fatalf("dirty not cleared after snapshot: %+v", st)
	}
	torn(t, b)
}

// §12.9: duplicate/out-of-order deltas are counted, never applied.
func TestStaleDeltaIgnored(t *testing.T) {
	bus, _ := audit.NewBus(t.TempDir(), "t")
	defer func() { _ = bus.Close() }()
	h := mkHub(bus, time.Second, 64, nil)
	h.AddMarkets([]string{"KXT-1"})
	h.processFrame(snap("KXT-1", 1, map[float64]float64{0.50: 5}, map[float64]float64{0.60: 5}))
	h.processFrame(delta("KXT-1", 2, LevelChanges{Set: map[int]float64{px(0.51): 6}}, LevelChanges{}))
	h.processFrame(delta("KXT-1", 2, LevelChanges{Set: map[int]float64{px(0.99): 6}}, LevelChanges{})) // dup seq
	if st := h.Stats(); st.StaleDeltas < 1 {
		t.Fatalf("dup delta not counted: %+v", st)
	}
	b, _ := h.Latest("KXT-1")
	if b.YesBid == nil || math.Abs(*b.YesBid-0.51) > 1e-6 {
		t.Fatalf("dup delta applied a bogus level: bid = %v", b.YesBid)
	}
}

// §12.9 acceptance: CaptureBook is atomic capture-and-return — the emitted
// forced book.record and the returned Book agree byte-for-byte, with matching
// correlation_id and BookSeq (I3).
func TestCaptureBookIntegrity(t *testing.T) {
	bus, _ := audit.NewBus(t.TempDir(), "t")
	defer func() { _ = bus.Close() }()
	h := mkHub(bus, time.Second, 64, nil)
	sub := bus.Subscribe(audit.Lossy, 16)
	h.AddMarkets([]string{"KXT-1"})
	h.processFrame(snap("KXT-1", 1, map[float64]float64{0.48: 3, 0.50: 5}, map[float64]float64{0.55: 4}))

	book, ok := h.CaptureBook("KXT-1", "c-77")
	if !ok {
		t.Fatal("capture failed")
	}
	if book.Seq != 1 {
		t.Fatalf("BookSeq = %d, want 1", book.Seq)
	}

	deadline := time.Now().Add(200 * time.Millisecond)
	var rec domain.BookRecordPayload
	for time.Now().Before(deadline) {
		select {
		case ev := <-sub:
			if ev.Type != domain.EvBookRecord {
				continue
			}
			pl, ok := ev.Payload.(domain.BookRecordPayload)
			if !ok || pl.Sampler != "forced" || pl.CorrelationID != "c-77" {
				continue
			}
			rec = pl
			goto found
		default:
			time.Sleep(2 * time.Millisecond)
		}
	}
	t.Fatal("forced book.record with matching correlation_id not emitted")
found:
	if rec.Seq != book.Seq {
		t.Fatalf("record seq %d != book seq %d", rec.Seq, book.Seq)
	}
	a, _ := json.Marshal(struct {
		Bid float64 `json:"b"`
		Ask float64 `json:"a"`
		Seq int64   `json:"s"`
	}{Bid: pb(book.YesBid), Ask: book.YesAsk, Seq: book.Seq})
	bRec, _ := json.Marshal(struct {
		Bid float64 `json:"b"`
		Ask float64 `json:"a"`
		Seq int64   `json:"s"`
	}{Bid: pb(rec.YesBid), Ask: rec.YesAsk, Seq: rec.Seq})
	if string(a) != string(bRec) {
		t.Fatalf("capture not byte-identical:\n book=%s\n rec =%s", a, bRec)
	}
}

func pb(p *float64) float64 {
	if p == nil {
		return 0
	}
	return *p
}

// §12.9 acceptance: staleness — a frozen market is flagged after staleAfter.
func TestStalenessFlag(t *testing.T) {
	bus, _ := audit.NewBus(t.TempDir(), "t")
	defer func() { _ = bus.Close() }()
	h := mkHub(bus, 40*time.Millisecond, 64, nil)
	h.AddMarkets([]string{"KXT-1"})
	h.processFrame(snap("KXT-1", 1, map[float64]float64{0.50: 5}, map[float64]float64{0.60: 5}))
	if h.Stale("KXT-1") {
		t.Fatal("fresh market flagged stale")
	}
	h.mu.Lock()
	h.state["KXT-1"].recvAt = time.Now().UTC().Add(-time.Second)
	h.mu.Unlock()
	if !h.Stale("KXT-1") {
		t.Fatal("frozen market not flagged stale")
	}
	if st := h.Stats(); st.Stale < 1 {
		t.Fatalf("stale count = %d", st.Stale)
	}
}

// §12.9 acceptance: load soak — 500 markets x snapshots + a 10k-delta burst via
// the bounded ingest (worker running); overflow is counted, books stay
// torn-free, memory stays bounded to the hot set.
func TestLoadSoakAndOverflowDrops(t *testing.T) {
	bus, _ := audit.NewBus(t.TempDir(), "t")
	defer func() { _ = bus.Close() }()
	hk := &hubHooks{}
	h := mkHub(bus, time.Second, 5000, hk)
	ctx, cancel := context.WithCancel(context.Background())
	h.Start(ctx)
	defer cancel()

	const markets = 500
	for i := 0; i < markets; i++ {
		tk := fmt.Sprintf("KXSOAK-%03d", i)
		h.AddMarkets([]string{tk})
		// MONOTONIC stream seq (M1-AUD-09): per-subscription seq increments
		// ACROSS markets, mirroring the live orderbook_delta stream — the
		// deltas below continue from markets+1 with no gap churn.
		h.processFrame(snap(tk, int64(i+1), map[float64]float64{0.50: 100, 0.49: 50}, map[float64]float64{0.55: 75}))
	}

	stop := make(chan struct{})
	done := make(chan int)
	go func() {
		i := 0
		seq := int64(markets + 1) // M1-AUD-09: monotonic per-subscription stream seq
		for {
			select {
			case <-stop:
				done <- i
				return
			default:
			}
			f := delta(fmt.Sprintf("KXSOAK-%03d", i%markets), seq,
				LevelChanges{Set: map[int]float64{px(0.5 + float64(i%5)*0.01): 1}}, LevelChanges{})
			select {
			case h.Raw() <- f:
				i++
				seq++
			case <-stop:
				done <- i
				return
			default:
				// Ingest saturated: DROP + COUNT (M1-AUD-09) — the reader never
				// blocks and the drop is real Stats().Drops telemetry. The
				// stream seq does NOT advance across a synthetic drop (in the
				// live reader an overflow drop IS a stream gap -> dirty+repair;
				// here the drop is pressure-only, so the monotonic seq stays
				// contiguous and gap churn stays 0).
				h.CountDrop()
				i++
			}
		}
	}()
	time.Sleep(200 * time.Millisecond) // M1-AUD-09: contention-safe window for -race CI
	close(stop)
	attempts := <-done
	time.Sleep(20 * time.Millisecond)

	st := h.Stats()
	if st.Markets != markets {
		t.Fatalf("markets = %d, want %d", st.Markets, markets)
	}
	if attempts < 1200 {
		t.Fatalf("only %d delta attempts in the window (wants a sustained burst; relaxed floor for -race CI — M1-AUD-09)", attempts)
	}
	if st.GapRepairs != 0 || st.StaleDeltas != 0 {
		t.Fatalf("monotonic stream produced gap/stale churn: %+v", st)
	}
	for i := 0; i < markets; i++ {
		if b, ok := h.Latest(fmt.Sprintf("KXSOAK-%03d", i)); ok {
			torn(t, b)
		}
	}
	t.Logf("soak: markets=%d attempts=%d drops=%d", st.Markets, attempts, st.Drops)
}

// §12.9 / M1-HOTFIX-3 §2: `seq` is PER-SUBSCRIPTION across all markets.
// Interleaved deltas on two hot markets must apply without false gap churn.
func TestStreamSeqInterleavedMarkets(t *testing.T) {
	bus, _ := audit.NewBus(t.TempDir(), "t")
	defer func() { _ = bus.Close() }()
	h := mkHub(bus, time.Second, 64, nil)
	h.AddMarkets([]string{"KX-1", "KX-2"})

	h.processFrame(snap("KX-1", 1, map[float64]float64{0.50: 5}, map[float64]float64{0.60: 5}))
	h.processFrame(snap("KX-2", 2, map[float64]float64{0.45: 4}, map[float64]float64{0.55: 4}))
	h.processFrame(delta("KX-1", 3, LevelChanges{Set: map[int]float64{px(0.51): 6}}, LevelChanges{}))
	h.processFrame(delta("KX-2", 4, LevelChanges{Set: map[int]float64{px(0.46): 3}}, LevelChanges{}))
	h.processFrame(delta("KX-1", 5, LevelChanges{Set: map[int]float64{px(0.52): 2}}, LevelChanges{}))

	st := h.Stats()
	if st.GapRepairs != 0 || st.StaleDeltas != 0 {
		t.Fatalf("interleaved stream produced gap/stale churn: %+v", st)
	}
	b1, _ := h.Latest("KX-1")
	if b1.YesBid == nil || math.Abs(*b1.YesBid-0.52) > 1e-6 {
		t.Fatalf("KX-1 bid = %v, want 0.52", b1.YesBid)
	}
	b2, _ := h.Latest("KX-2")
	if b2.YesBid == nil || math.Abs(*b2.YesBid-0.46) > 1e-6 {
		t.Fatalf("KX-2 bid = %v, want 0.46", b2.YesBid)
	}
}

// M1-HOTFIX-3 §2: every frame refreshes recvAt — a live market never trips Stale.
func TestRecvAtRefreshedOnFrames(t *testing.T) {
	bus, _ := audit.NewBus(t.TempDir(), "t")
	defer func() { _ = bus.Close() }()
	h := mkHub(bus, 40*time.Millisecond, 64, nil)
	h.AddMarkets([]string{"KX-1"})
	h.processFrame(snap("KX-1", 1, map[float64]float64{0.50: 5}, map[float64]float64{0.60: 5}))
	time.Sleep(60 * time.Millisecond)
	if !h.Stale("KX-1") {
		t.Fatal("expected stale after the freeze window")
	}
	// A live delta frame refreshes recvAt.
	h.processFrame(delta("KX-1", 2, LevelChanges{Set: map[int]float64{px(0.51): 6}}, LevelChanges{}))
	if h.Stale("KX-1") {
		t.Fatal("live frame must refresh recvAt — market falsely flagged stale")
	}
}

// M1-HOTFIX-3 §4: SetHotMax shrinks the hot set and reports the evictions.
func TestSetHotMaxEvictsExcess(t *testing.T) {
	bus, _ := audit.NewBus(t.TempDir(), "t")
	defer func() { _ = bus.Close() }()
	hk := &hubHooks{}
	h := mkHub(bus, time.Second, 64, hk)
	h.AddMarkets([]string{"A", "B", "C", "D", "E"})
	h.SetHotMax(2)
	st := h.Stats()
	if st.Hot != 2 {
		t.Fatalf("hot = %d, want 2 after SetHotMax(2)", st.Hot)
	}
	// Oldest-first: A, B, C evicted; D, E remain.
	if len(hk.removes) < 3 {
		t.Fatalf("onHotChange removes = %v, want >= 3", hk.removes)
	}
	if len(h.HotList()) != 2 {
		t.Fatalf("HotList = %v", h.HotList())
	}
}

// M1-HOTFIX-3 §5: B4 — nil YesBid stays nil in the emitted record (never a 0¢
// level), and the record carries the ticker.
func TestB4NilBidPreservedInRecord(t *testing.T) {
	bus, _ := audit.NewBus(t.TempDir(), "t")
	defer func() { _ = bus.Close() }()
	h := mkHub(bus, time.Second, 64, nil)
	sub := bus.Subscribe(audit.Lossy, 16)
	h.AddMarkets([]string{"KXT-1"})
	// asks only — no bids.
	h.processFrame(snap("KXT-1", 1, map[float64]float64{}, map[float64]float64{0.60: 5}))

	book, ok := h.CaptureBook("KXT-1", "c-1")
	if !ok {
		t.Fatal("capture failed")
	}
	if book.YesBid != nil {
		t.Fatalf("YesBid must stay nil when no bids exist, got %v", *book.YesBid)
	}
	deadline := time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) {
		select {
		case ev := <-sub:
			if ev.Type != domain.EvBookRecord {
				continue
			}
			if ev.Ticker != "KXT-1" {
				t.Fatalf("record ticker = %q, want KXT-1", ev.Ticker)
			}
			pl, ok := ev.Payload.(domain.BookRecordPayload)
			if !ok {
				continue
			}
			if pl.YesBid != nil {
				t.Fatalf("record YesBid must be nil, got %v", *pl.YesBid)
			}
			return
		default:
			time.Sleep(2 * time.Millisecond)
		}
	}
	t.Fatal("no book.record observed")
}

// M1-AUD-02: a stream gap dirties ALL known hot markets and repairs the whole
// set once (a missed seq may belong to any market on the sid).
func TestStreamGapDirtiesAllHotMarkets(t *testing.T) {
	bus, _ := audit.NewBus(t.TempDir(), "t")
	defer func() { _ = bus.Close() }()
	hk := &hubHooks{}
	h := mkHub(bus, time.Second, 64, hk)
	h.AddMarkets([]string{"A", "B", "C"})
	h.processFrame(snap("A", 1, map[float64]float64{0.50: 5}, map[float64]float64{0.60: 5}))
	h.processFrame(snap("B", 2, map[float64]float64{0.45: 4}, map[float64]float64{0.55: 4}))
	h.processFrame(snap("C", 3, map[float64]float64{0.40: 3}, map[float64]float64{0.50: 3}))
	// Stream seq jumps 3 -> 5: gap.
	h.processFrame(delta("A", 5, LevelChanges{Set: map[int]float64{px(0.52): 2}}, LevelChanges{}))

	st := h.Stats()
	if st.GapRepairs != 1 {
		t.Fatalf("gaps = %d, want 1", st.GapRepairs)
	}
	if st.Dirty != 3 {
		t.Fatalf("dirty = %d, want 3 (ALL known hot markets flagged, M1-AUD-02)", st.Dirty)
	}
	if len(hk.snapshots) != 3 {
		t.Fatalf("snapshot repair requested %v, want the whole hot set once", hk.snapshots)
	}
}

// waitRecord drains the record channel until a book.record with the wanted
// sampler is seen (wantSampler "" = any record).
func waitRecord(t *testing.T, ch chan domain.Event, wantSampler string) domain.BookRecordPayload {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case ev := <-ch:
			if ev.Type != domain.EvBookRecord {
				continue
			}
			p, ok := ev.Payload.(domain.BookRecordPayload)
			if !ok {
				continue
			}
			if wantSampler == "" || p.Sampler == wantSampler {
				return p
			}
		default:
			time.Sleep(5 * time.Millisecond)
		}
	}
	t.Fatalf("no book.record with sampler %q observed", wantSampler)
	return domain.BookRecordPayload{}
}

// M1-AUD-08: the `move` sampler compares against the last RECORDED bid/ask — a
// Latest()/CaptureBook compile in between must not mask a real move — and
// coalesced emits carry Seq > 0 with EvBookUpdate reaching subscribers without
// any book.update line in the JSONL audit file.
func TestMoveBaselineSurvivesLatestAndUpdateNotAudited(t *testing.T) {
	dir := t.TempDir()
	bus, _ := audit.NewBus(dir, "t")
	defer func() { _ = bus.Close() }()
	upd := bus.Subscribe(audit.Lossy, 256)
	rec := bus.Subscribe(audit.Lossy, 256)

	h := NewBookHub(bus, 16, 20*time.Millisecond, 5*time.Second, 2, 100, nil, nil) // move >= 2c
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h.Start(ctx) // coalescer/sampler tick = 150ms

	h.AddMarkets([]string{"KXT-1"})
	h.processFrame(snap("KXT-1", 1, map[float64]float64{0.50: 5}, map[float64]float64{0.60: 5}))

	// First record (periodic) establishes the 0.50 record baseline.
	first := waitRecord(t, rec, "")
	if first.Seq <= 0 {
		t.Fatalf("first record Seq = %d, want > 0", first.Seq)
	}

	// +3c delta, then Latest() runs in between — the compile must NOT mask the
	// move (baseline is the last RECORD, not the last compile).
	h.processFrame(delta("KXT-1", 2, LevelChanges{Set: map[int]float64{px(0.53): 5}}, LevelChanges{}))
	if _, ok := h.Latest("KXT-1"); !ok {
		t.Fatal("Latest() failed after delta")
	}

	// Next sampler tick: move fires vs the 0.50 record baseline, Seq > 0.
	mv := waitRecord(t, rec, "move")
	if mv.Seq <= 0 {
		t.Fatalf("move record Seq = %d, want > 0", mv.Seq)
	}
	if mv.YesBid == nil || math.Abs(*mv.YesBid-0.53) > 1e-6 {
		t.Fatalf("move record bid = %v, want 0.53", mv.YesBid)
	}

	// EvBookUpdate reached in-memory subscribers...
	seenUpd := false
	deadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(deadline) && !seenUpd {
		select {
		case ev := <-upd:
			if ev.Type == domain.EvBookUpdate {
				if up, ok := ev.Payload.(domain.BookUpdatePayload); ok && up.Seq > 0 {
					seenUpd = true
				}
			}
		default:
			time.Sleep(5 * time.Millisecond)
		}
	}
	if !seenUpd {
		t.Fatal("EvBookUpdate not delivered to in-memory subscribers")
	}

	// ...but the JSONL audit file holds book.record lines and NO book.update.
	day := time.Now().UTC().Format("2006-01-02")
	data, err := os.ReadFile(filepath.Join(dir, day+".jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"type":"book.record"`) {
		t.Fatalf("audit JSONL missing book.record persistence: %s", data)
	}
	if strings.Contains(string(data), `"type":"book.update"`) {
		t.Fatalf("audit JSONL contains a non-audited book.update line: %s", data)
	}
}

// §12.9: hot set is bounded; AddMarkets triggers onHotChange add/remove.
func TestHotSetBounded(t *testing.T) {
	bus, _ := audit.NewBus(t.TempDir(), "t")
	defer func() { _ = bus.Close() }()
	hk := &hubHooks{}
	h := mkHub(bus, time.Second, 3, hk)

	h.AddMarkets([]string{"A", "B", "C"}) // fill the cap; order = A,B,C
	if got := len(h.AddMarkets([]string{"D", "E"})); got != 2 {
		t.Fatalf("evicted %d, want 2 (hot cap 3, oldest-first)", got)
	}
	if st := h.Stats(); st.Hot != 3 {
		t.Fatalf("hot = %d, want 3", st.Hot)
	}
	if len(hk.adds) < 5 {
		t.Fatalf("adds ops = %v", hk.adds)
	}
	// Oldest-first eviction removed A,B; C is a guaranteed survivor.
	h.RemoveMarkets([]string{"C"})
	if st := h.Stats(); st.Hot != 2 {
		t.Fatalf("hot after remove = %d, want 2", st.Hot)
	}
}
