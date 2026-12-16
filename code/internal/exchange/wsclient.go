package exchange

// Persistent market-data WebSocket client (§12.7 / M1-BUNDLE-SPEC §1.1 /
// M1-HOTFIX-SPEC).
//
// Live-wire conformance (Antigravity audit, 2026-12-16):
//   - ALL concurrency of WebSocket writes is serialized under `writeMu`
//     (SetHotSet / UpdateSubscription / requestSnapshotsFor / resubscribe) —
//     gorilla/websocket connections are not safe for concurrent writes.
//   - `update_subscription` uses the AsyncAPI `updateSubscriptionCommandPayload`
//     envelope: {cmd:"update_subscription", params:{action, sids, market_tickers}};
//     the server-assigned `sid` is captured from the `subscribed` ack and
//     echoed back on update commands.
//   - An empty hot set is NEVER subscribed with "market_tickers": null — the
//     orderbook_delta subscribe is deferred until tickers exist.
//   - Frame timestamps come from `sending_ts_ms` (exchange `clock` is a logical
//     counter, not an epoch) falling back to receive time.
//   - Price/qty pairs parse strings ("0.4200") and numbers alike.

import (
	"context"
	"encoding/json"
	"math/rand"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	"kalshi-v2/internal/audit"
	"kalshi-v2/internal/domain"
	"kalshi-v2/internal/read"
)

// WSClientConfig mirrors §18.3 book streaming flags plus backoff knobs.
type WSClientConfig struct {
	URL         string
	RawBuffer   int
	BaseBackoff time.Duration // default 500ms
	MaxBackoff  time.Duration // default 30s
}

type WSClient struct {
	cfg    WSClientConfig
	client *Client // for signing (wsAuthHeader) — same package
	bus    *audit.Bus
	hub    *read.BookHub

	mu     sync.Mutex // guards conn/hot/subId/subscription state
	conn   *websocket.Conn
	hot    []string
	subID  int
	paused bool

	writeMu     sync.Mutex // serializes ALL ws writes (gorilla not write-safe)
	subscribed  bool       // a `subscribed` ack has been received for this conn
	subReq      bool       // a subscribe command was sent on this conn (awaiting ack)
	sid         int64      // server-assigned subscription id (echoed on updates)
	pendingSnap []string   // get_snapshot requests queued pre-ack, flushed on ack
}

// NewWSClient wires the client to a hub; hotSet drives update_subscription.
func NewWSClient(client *Client, bus *audit.Bus, hub *read.BookHub, cfg WSClientConfig) *WSClient {
	if cfg.BaseBackoff <= 0 {
		cfg.BaseBackoff = 500 * time.Millisecond
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = 30 * time.Second
	}
	if cfg.RawBuffer <= 0 {
		cfg.RawBuffer = 4096
	}
	return &WSClient{cfg: cfg, client: client, bus: bus, hub: hub}
}

func (w *WSClient) state(kind, detail string, backoff time.Duration) {
	if w.bus != nil {
		_ = w.bus.Publishf("ws", domain.EvWSState, "", "", domain.WSStatePayload{
			State: kind, Markets: len(w.hot), BackoffMS: backoff.Milliseconds(),
		})
	}
	_ = detail
}

// write serializes one WS write (gorilla is not safe for concurrent writes).
func (w *WSClient) write(conn *websocket.Conn, msg []byte) {
	w.writeMu.Lock()
	defer w.writeMu.Unlock()
	_ = conn.WriteMessage(websocket.TextMessage, msg)
}

// orderbookSubscribeMsg builds the AsyncAPI subscribe command for orderbook_delta.
func orderbookSubscribeMsg(id int, tickers []string) []byte {
	params := map[string]any{"channels": []string{"orderbook_delta"}}
	// NEVER send "market_tickers": null — omit entirely when empty.
	if len(tickers) > 0 {
		params["market_tickers"] = tickers
	}
	m, _ := json.Marshal(map[string]any{"id": id, "cmd": "subscribe", "params": params})
	return m
}

// updateCmd builds the AsyncAPI updateSubscriptionCommandPayload:
// {cmd:"update_subscription", params:{action, sids:[sid], market_tickers}}.
func (w *WSClient) updateCmd(action string, tickers []string) []byte {
	params := map[string]any{"action": action}
	if sid := w.currentSID(); sid > 0 {
		params["sids"] = []int64{sid}
	}
	if len(tickers) > 0 {
		params["market_tickers"] = tickers
	}
	m, _ := json.Marshal(map[string]any{"id": w.nextSubID(), "cmd": "update_subscription", "params": params})
	return m
}

func (w *WSClient) currentSID() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.sid
}

func (w *WSClient) nextSubID() int {
	w.mu.Lock()
	w.subID++
	id := w.subID
	w.mu.Unlock()
	return id
}

// snapshotHotSet returns a copy of the current hot set.
func (w *WSClient) snapshotHotSet() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]string(nil), w.hot...)
}

func (w *WSClient) connOrNil() *websocket.Conn {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.conn
}

// SetHotSet replaces the subscription set: (re)subscribe if needed, then
// request snapshots for the whole set (snapshot-first).
func (w *WSClient) SetHotSet(markets []string) {
	w.mu.Lock()
	prev := w.hot
	w.hot = append([]string(nil), markets...)
	subReq := w.subReq
	conn := w.conn
	w.mu.Unlock()
	if conn == nil {
		return
	}
	diff := stringDiff(prev, markets)
	if !subReq {
		if len(markets) == 0 {
			return // empty boot: wait for tickers (never subscribe with null)
		}
		w.write(conn, orderbookSubscribeMsg(w.nextSubID(), markets))
		w.mu.Lock()
		w.subReq = true
		w.subscribed = false // await the `subscribed` ack + sid
		w.mu.Unlock()
	} else {
		w.UpdateSubscription(diff.add, diff.remove)
	}
	if len(markets) > 0 {
		w.requestSnapshotsFor(markets)
	}
}

// RequestSnapshots is the public get_snapshot wrapper (hub overflows / captures).
func (w *WSClient) RequestSnapshots(markets []string) {
	w.requestSnapshotsFor(markets)
}

// UpdateSubscription applies AsyncAPI add/delete_markets ops (hub hot-set
// changes). Pre-ack (sid == 0) it becomes the INITIAL subscribe path
// (M1-HOTFIX-3 §1): the sweeper's first hub.AddMarkets arrival lands here
// before any sid — the ticks are adopted into the hot set and the initial
// orderbook_delta subscribe is sent (never with null), with get_snapshot
// queued until the ack.
func (w *WSClient) UpdateSubscription(add, remove []string) {
	conn := w.connOrNil()
	if conn == nil {
		return
	}
	if w.currentSID() <= 0 {
		if len(add) == 0 {
			return
		}
		w.mu.Lock()
		w.hot = appendUniq(w.hot, add)
		subReq := w.subReq
		w.mu.Unlock()
		if !subReq {
			w.write(conn, orderbookSubscribeMsg(w.nextSubID(), add))
			w.mu.Lock()
			w.subReq = true
			w.subscribed = false // await msg.sid ack
			w.mu.Unlock()
		}
		w.requestSnapshotsFor(add) // pre-ack → queued, flushed on ack
		return
	}
	if len(remove) > 0 {
		w.write(conn, w.updateCmd("delete_markets", remove))
	}
	if len(add) > 0 {
		w.write(conn, w.updateCmd("add_markets", add))
	}
	if len(add) > 0 {
		go w.requestSnapshotsFor(add)
	}
}

func (w *WSClient) requestSnapshotsFor(markets []string) {
	if len(markets) == 0 {
		return
	}
	conn := w.connOrNil()
	if conn == nil {
		return
	}
	if w.currentSID() <= 0 {
		// Pre-ack guard (M1-HOTFIX-2 §2): an update_subscription without a
		// server-assigned sid triggers error code 12. Queue the request and
		// flush it once the `subscribed` ack lands (snapshot-first preserved).
		w.mu.Lock()
		w.pendingSnap = appendUniq(w.pendingSnap, markets)
		w.mu.Unlock()
		return
	}
	w.write(conn, w.updateCmd("get_snapshot", markets))
}

// flushPendingSnapshots sends any pre-ack-queued get_snapshot requests now that
// the sid is known (called from the `subscribed` ack path).
func (w *WSClient) flushPendingSnapshots() {
	w.mu.Lock()
	pend, sid := w.pendingSnap, w.sid
	w.pendingSnap = nil
	w.mu.Unlock()
	if len(pend) == 0 || sid <= 0 {
		return
	}
	conn := w.connOrNil()
	if conn != nil {
		w.write(conn, w.updateCmd("get_snapshot", pend))
	}
}

// appendUniq appends markets not already present in the slice.
func appendUniq(dst, src []string) []string {
	seen := map[string]bool{}
	for _, d := range dst {
		seen[d] = true
	}
	for _, s := range src {
		if !seen[s] {
			dst = append(dst, s)
			seen[s] = true
		}
	}
	return dst
}

// Run blocks until ctx is done: connect loop with backoff + jitter, read pump.
func (w *WSClient) Run(ctx context.Context) {
	// Cancel must unblock a blocked ReadMessage promptly (gorilla reads ignore
	// ctx): closing the active connection interrupts it.
	go func() {
		<-ctx.Done()
		w.mu.Lock()
		if w.conn != nil {
			_ = w.conn.Close()
		}
		w.mu.Unlock()
	}()
	backoff := w.cfg.BaseBackoff
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		conn, err := w.dial(ctx)
		if err != nil {
			w.state("reconnecting", err.Error(), backoff)
			if !sleepJitter(ctx, backoff) {
				return
			}
			backoff = nextBackoff(backoff, w.cfg.BaseBackoff, w.cfg.MaxBackoff)
			continue
		}
		backoff = w.cfg.BaseBackoff
		w.mu.Lock()
		w.conn = conn
		w.paused = false
		w.subscribed = false
		w.subReq = false
		w.sid = 0
		w.mu.Unlock()
		w.hub.ResetStreamSeq() // fresh subscription: stream seq restarts at 1
		w.state("connected", "", 0)
		w.resubscribe(conn) // channels + get_snapshot before trusting deltas
		if !w.readPump(ctx, conn) {
			w.mu.Lock()
			if w.conn == conn {
				w.conn = nil
			}
			w.paused = true
			w.mu.Unlock()
			w.state("disconnected", "read pump exited", 0)
			w.state("reconnecting", "read pump exited", backoff)
			_ = conn.Close()
			if !sleepJitter(ctx, backoff) {
				return
			}
			backoff = nextBackoff(backoff, w.cfg.BaseBackoff, w.cfg.MaxBackoff)
		}
	}
}

func (w *WSClient) dial(ctx context.Context) (*websocket.Conn, error) {
	hdr, err := w.client.wsAuthHeader()
	if err != nil {
		return nil, err
	}
	d := websocket.Dialer{HandshakeTimeout: 10 * time.Second}
	conn, _, err := d.DialContext(ctx, w.cfg.URL, hdr)
	if err != nil {
		return nil, err
	}
	return conn, nil
}

// resubscribe: on connect/reconnect, subscribe orderbook_delta only once the
// hot set is non-empty (never "market_tickers": null), then request snapshots.
// A fresh `subscribed` ack + sid is required before deltas are trusted.
func (w *WSClient) resubscribe(conn *websocket.Conn) {
	hot := w.snapshotHotSet()
	if len(hot) == 0 {
		return // empty boot — SetHotSet will subscribe when tickers arrive
	}
	w.write(conn, orderbookSubscribeMsg(w.nextSubID(), hot))
	w.mu.Lock()
	w.subReq = true
	w.subscribed = false
	w.mu.Unlock()
	w.requestSnapshotsFor(hot)
}

// readPump reads frames and feeds the hub's bounded ingest. Returns false to
// trigger a reconnect. Never blocks: a full raw channel drops + counts + marks
// the market dirty (repaired by replacement).
func (w *WSClient) readPump(ctx context.Context, conn *websocket.Conn) bool {
	conn.SetReadLimit(1 << 20)
	_ = conn.SetReadDeadline(time.Now().Add(60 * time.Second))
	for {
		if ctx.Err() != nil {
			return true // normal shutdown
		}
		_, raw, err := conn.ReadMessage()
		if err != nil {
			return false
		}
		_ = conn.SetReadDeadline(time.Now().Add(60 * time.Second))
		// Capture the server-assigned sid from the `subscribed` ack.
		if sid, ok := parseSubscribed(raw); ok {
			w.mu.Lock()
			w.sid = sid
			w.subscribed = true
			w.mu.Unlock()
			w.flushPendingSnapshots() // send queued pre-ack get_snapshot requests
			continue
		}
		frame, ok := parseFrame(raw)
		if !ok {
			continue
		}
		select {
		case w.hub.Raw() <- frame:
		default:
			// Overflow: drop + count + mark dirty + request replacement.
			w.hub.RequestSnapshots([]string{frame.Market})
			w.client.countHubDrop()
		}
	}
}

// parseSubscribed extracts the server-assigned subscription id from the AsyncAPI
// `subscribed` ack. Live Kalshi wraps the sid inside `msg`:
//
//	{"type":"subscribed","id":1,"msg":{"channel":"orderbook_delta","sid":1},"sending_ts_ms":...}
//
// Top-level `sid` is only a fallback when `msg.sid <= 0` (M1-HOTFIX-2 §1).
func parseSubscribed(raw []byte) (int64, bool) {
	var a struct {
		Type string `json:"type"`
		SID  int64  `json:"sid"`
		Msg  struct {
			SID int64 `json:"sid"`
		} `json:"msg"`
	}
	if json.Unmarshal(raw, &a) != nil || a.Type != "subscribed" {
		return 0, false
	}
	sid := a.Msg.SID
	if sid <= 0 {
		sid = a.SID
	}
	if sid <= 0 {
		return 0, false
	}
	return sid, true
}

// stringDiff computes add/remove between an old and new hot set (order ≅ set).
func stringDiff(old, new []string) (d struct{ add, remove []string }) {
	o, n := map[string]bool{}, map[string]bool{}
	for _, s := range old {
		o[s] = true
	}
	for _, s := range new {
		n[s] = true
	}
	for s := range n {
		if !o[s] {
			d.add = append(d.add, s)
		}
	}
	for s := range o {
		if !n[s] {
			d.remove = append(d.remove, s)
		}
	}
	return d
}

// parseFrame maps the CANONICAL asyncapi.yaml orderbook frames onto a hub
// WSFrame (verified against the Kalshi corpus specs/asyncapi.yaml):
//
//	orderbook_snapshot: {type:"orderbook_snapshot", seq, sending_ts_ms,
//	  msg:{market_ticker, clock(logical), yes_dollars_fp:[[price,qty]...],
//	  no_dollars_fp:[[price,qty]...]}}
//	orderbook_delta:    {type:"orderbook_delta", seq, sending_ts_ms,
//	  msg:{market_ticker, price_dollars:"0.5000", delta_fp:"1.0000", side}}
//
// yes-side levels map to hub BIDS; no-side levels map to hub ASKS at
// (1 - no_price). A delta is ONE per-order SIGNED change (accumulated by the
// hub). `At` comes from sending_ts_ms (exchange `clock` is a LOGICAL counter,
// not an epoch — M1-HOTFIX §1); fallback is receive time.
func parseFrame(raw []byte) (read.WSFrame, bool) {
	var m struct {
		Type        string `json:"type"`
		Seq         int64  `json:"seq"`
		SendingTSMS int64  `json:"sending_ts_ms"`
		Msg         struct {
			MarketTicker string           `json:"market_ticker"`
			YesDollarsFP *[][]interface{} `json:"yes_dollars_fp"`
			NoDollarsFP  *[][]interface{} `json:"no_dollars_fp"`
			PriceDollars string           `json:"price_dollars"`
			DeltaFP      string           `json:"delta_fp"`
			Side         string           `json:"side"` // "yes" | "no"
		} `json:"msg"`
	}
	if err := json.Unmarshal(raw, &m); err != nil || m.Msg.MarketTicker == "" ||
		(m.Type != "orderbook_snapshot" && m.Type != "orderbook_delta") {
		return read.WSFrame{}, false
	}
	at := time.Now().UTC()
	if m.SendingTSMS > 0 {
		at = time.UnixMilli(m.SendingTSMS).UTC()
	}
	f := read.WSFrame{Market: m.Msg.MarketTicker, Seq: m.Seq, At: at}
	switch m.Type {
	case "orderbook_snapshot":
		f.Kind = read.FrameSnapshot
		f.Bids = pricePairsToCents(m.Msg.YesDollarsFP)
		f.Asks = noPairsToYesAskCents(m.Msg.NoDollarsFP)
	case "orderbook_delta":
		f.Kind = read.FrameDelta
		px, errP := strconv.ParseFloat(m.Msg.PriceDollars, 64)
		q, errQ := strconv.ParseFloat(m.Msg.DeltaFP, 64)
		if errP != nil || errQ != nil {
			return read.WSFrame{}, false
		}
		key := int(px*10000 + 0.5)
		if m.Msg.Side == "no" {
			// NO-side order: affects the YES-ask ladder at 1 - no_price.
			f.Ask = read.LevelChanges{Set: map[int]float64{int((1-px)*10000 + 0.5): q}}
		} else {
			f.Bid = read.LevelChanges{Set: map[int]float64{key: q}}
		}
	}
	return f, true
}

// pricePairsToCents converts [price, qty] pairs (numbers OR strings — live
// sends [["0.4200","13.00"]]) to cents-keyed absolute levels (yes-side bids).
func pricePairsToCents(pairs *[][]interface{}) map[int]float64 {
	out := map[int]float64{}
	if pairs == nil {
		return out
	}
	for _, pair := range *pairs {
		px, ok1 := num(pair[0])
		qty, ok2 := num(pair[1])
		if !ok1 || !ok2 {
			continue
		}
		out[int(px*10000+0.5)] = qty
	}
	return out
}

// noPairsToYesAskCents converts NO-side levels to the YES-ask ladder
// (ask price = 1 - no_price; the ask side is implied — yes_ask = 1 - no_bid).
func noPairsToYesAskCents(pairs *[][]interface{}) map[int]float64 {
	out := map[int]float64{}
	if pairs == nil {
		return out
	}
	for _, pair := range *pairs {
		noPx, ok1 := num(pair[0])
		qty, ok2 := num(pair[1])
		if !ok1 || !ok2 {
			continue
		}
		out[int((1-noPx)*10000+0.5)] = qty
	}
	return out
}

// num parses a JSON number OR a numeric string ("0.4200") — live schema sends
// fixed-point strings for *_dollars / *_fp fields.
func num(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case json.Number:
		f, err := n.Float64()
		return f, err == nil
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(n), 64)
		return f, err == nil
	}
	return 0, false
}

// sleepJitter sleeps with ±20% jitter unless ctx is done.
func sleepJitter(ctx context.Context, d time.Duration) bool {
	j := d / 5
	if j <= 0 {
		j = 10 * time.Millisecond
	}
	sleep := d - j + time.Duration(rand.Int63n(int64(2*j)))
	t := time.NewTimer(sleep)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// nextBackoff applies the x2 ladder capped at max.
func nextBackoff(cur, base, max time.Duration) time.Duration {
	n := cur * 2
	if n > max {
		n = max
	}
	if n < base {
		n = base
	}
	return n
}
