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
	"fmt"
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
	URL              string
	RawBuffer        int
	BaseBackoff      time.Duration // default 500ms
	MaxBackoff       time.Duration // default 30s
	UpdateIntervalMS int           // orderbook_delta update_interval_ms: 0|100|1000 (M1-AUD-06)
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

	writeMu       sync.Mutex // serializes ALL ws writes (gorilla not write-safe)
	subscribed    bool       // a `subscribed` ack has been received for this conn
	subReq        bool       // a subscribe command was sent on this conn (awaiting ack)
	sid           int64      // server-assigned subscription id (echoed on updates)
	pendingSnap   []string   // get_snapshot requests queued pre-ack, flushed on ack
	pendingAdd    []string   // add_markets diffs queued pre-ack, flushed on ack (M1-AUD-01)
	pendingRemove []string   // delete_markets diffs queued pre-ack, flushed on ack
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
			State: kind, Markets: len(w.snapshotHotSet()), BackoffMS: backoff.Milliseconds(),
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
// updateIntervalMS (0|100|1000, M1-AUD-06) is included only when > 0.
func orderbookSubscribeMsg(id int, tickers []string, updateIntervalMS int) []byte {
	params := map[string]any{"channels": []string{"orderbook_delta"}}
	// NEVER send "market_tickers": null — omit entirely when empty.
	if len(tickers) > 0 {
		params["market_tickers"] = tickers
	}
	if updateIntervalMS > 0 {
		params["update_interval_ms"] = updateIntervalMS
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

// SetHotSet replaces the subscription set: updates w.hot FIRST (under mu),
// then diffs against the previous set through the shared applyHotDelta path
// (initial subscribe if unsubscribed, live update post-ack, queued pre-ack).
func (w *WSClient) SetHotSet(markets []string) {
	w.mu.Lock()
	prev := w.hot
	w.hot = append([]string(nil), markets...)
	conn := w.conn
	w.mu.Unlock()
	if conn == nil {
		return
	}
	d := stringDiff(prev, markets)
	w.applyHotDelta(conn, d.add, d.remove)
	if len(markets) > 0 {
		w.requestSnapshotsFor(markets) // pre-ack -> queues; post-ack -> sends
	}
}

// RequestSnapshots is the public get_snapshot wrapper (hub overflows / captures).
func (w *WSClient) RequestSnapshots(markets []string) {
	w.requestSnapshotsFor(markets)
}

// UpdateSubscription applies hot-set add/delete ops (hub onHotChange). The hot
// set is updated FIRST under w.mu even when disconnected (M1-AUD-01), so a
// reconnect always resubscribes the current set; diffs then flow through
// applyHotDelta (initial subscribe / live update / pre-ack queue).
func (w *WSClient) UpdateSubscription(add, remove []string) {
	w.mu.Lock()
	w.hot = removeFrom(w.hot, remove...)
	w.hot = appendUniq(w.hot, add)
	conn := w.conn
	w.mu.Unlock()
	if conn != nil {
		w.applyHotDelta(conn, add, remove)
	}
}

// applyHotDelta routes a hot-set diff based on subscription state. The
// (w.subReq, w.sid) check and any state transition happen under ONE w.mu.Lock()
// section — no split-lock TOCTOU (M1-AUD-07):
//   - !subReq: empty-hot guard (never send an empty orderbook_delta subscribe —
//     Kalshi answers error code 2 and wedges w.subReq=true) + atomic subReq
//     claim; exactly one caller sends the initial subscribe,
//   - subReq && sid == 0: append the diff to pendingAdd/pendingRemove under the
//     SAME lock so no item can miss the `subscribed` ack flush,
//   - subReq && sid > 0: send add/delete_markets now.
func (w *WSClient) applyHotDelta(conn *websocket.Conn, add, remove []string) {
	w.mu.Lock()
	switch {
	case w.subReq && w.sid > 0:
		w.mu.Unlock()
		if len(remove) > 0 {
			w.write(conn, w.updateCmd("delete_markets", remove))
		}
		if len(add) > 0 {
			w.write(conn, w.updateCmd("add_markets", add))
			go w.requestSnapshotsFor(add)
		}
		return
	case w.subReq:
		// Pre-ack: queue under the same lock — flushed on the subscribed ack.
		w.pendingAdd = appendUniq(w.pendingAdd, add)
		w.pendingRemove = appendUniq(w.pendingRemove, remove)
		w.mu.Unlock()
		return
	default:
		// !subReq. Empty-hot guard: never subscribe with no tickers (error
		// code 2 wedge); the first non-empty update subscribes cleanly.
		if len(w.hot) == 0 {
			w.mu.Unlock()
			return
		}
		// Atomic claim + snapshot of the hot set under this same lock.
		w.subReq = true
		w.subscribed = false // await the `subscribed` ack + sid
		hot := append([]string(nil), w.hot...)
		w.mu.Unlock()
		w.write(conn, orderbookSubscribeMsg(w.nextSubID(), hot, w.cfg.UpdateIntervalMS))
		w.requestSnapshotsFor(hot)
	}
}

// flushPendingDiffs sends queued pre-ack add/delete_markets once the sid lands
// (get_snapshot alone does NOT add tickers to the subscription — M1-AUD-01).
func (w *WSClient) flushPendingDiffs() {
	w.mu.Lock()
	adds, removals := w.pendingAdd, w.pendingRemove
	w.pendingAdd, w.pendingRemove = nil, nil
	w.mu.Unlock()
	conn := w.connOrNil()
	if conn == nil {
		return
	}
	if len(removals) > 0 {
		w.write(conn, w.updateCmd("delete_markets", removals))
	}
	if len(adds) > 0 {
		w.write(conn, w.updateCmd("add_markets", adds))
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
	// Read sid and queue under ONE lock (M1-AUD-07): a split check-then-append
	// could let a concurrent `subscribed` ack drain pendingSnap between the two,
	// stranding this request after the ack flush window.
	w.mu.Lock()
	if w.sid <= 0 {
		// Pre-ack guard (M1-HOTFIX-2 §2): an update_subscription without a
		// server-assigned sid triggers error code 12. Queue the request and
		// flush it once the `subscribed` ack lands (snapshot-first preserved).
		w.pendingSnap = appendUniq(w.pendingSnap, markets)
		w.mu.Unlock()
		return
	}
	w.mu.Unlock()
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

// removeFrom removes a set of markets from a slice, preserving order.
func removeFrom(dst []string, remove ...string) []string {
	if len(remove) == 0 {
		return dst
	}
	rm := map[string]bool{}
	for _, r := range remove {
		rm[r] = true
	}
	out := dst[:0:0]
	for _, d := range dst {
		if !rm[d] {
			out = append(out, d)
		}
	}
	return out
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
		w.pendingAdd, w.pendingRemove, w.pendingSnap = nil, nil, nil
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

// resubscribe: on connect/reconnect, (re)subscribe orderbook_delta for the
// current hot set. Delegates to applyHotDelta, which owns the empty-hot guard
// (never an empty "market_tickers" subscribe — error code 2) and claims subReq
// atomically under one lock (M1-AUD-07); a fresh `subscribed` ack + sid is
// required before deltas are trusted.
func (w *WSClient) resubscribe(conn *websocket.Conn) {
	w.applyHotDelta(conn, nil, nil)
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
		// Terminal channel errors (code 10/25) and `unsubscribed` resets the
		// subscription state and forces a clean re-arm (M1-AUD-03).
		if code, ok := parseTerminalCode(raw); ok {
			w.mu.Lock()
			w.sid = 0
			w.subscribed = false
			w.subReq = false
			w.mu.Unlock()
			w.hub.ResetStreamSeq()
			w.state("terminal_error", fmt.Sprintf("code=%d", code), 0)
			return false // clean reconnect
		}
		if sid, ok := parseUnsubscribed(raw); ok && (w.currentSID() == 0 || w.currentSID() == sid) {
			w.mu.Lock()
			w.sid = 0
			w.subscribed = false
			w.subReq = false
			w.mu.Unlock()
			w.hub.ResetStreamSeq()
			w.state("unsubscribed", "", 0)
			// Re-arm through the shared path: empty-hot safe, atomic claim.
			w.applyHotDelta(conn, nil, nil)
			continue
		}
		// Capture the server-assigned sid from the `subscribed` ack.
		if sid, ok := parseSubscribed(raw); ok {
			w.mu.Lock()
			w.sid = sid
			w.subscribed = true
			w.mu.Unlock()
			w.flushPendingSnapshots() // queued pre-ack get_snapshot requests
			w.flushPendingDiffs()     // queued pre-ack add/delete_markets (M1-AUD-01)
			continue
		}
		frame, ok := parseFrame(raw)
		if !ok {
			continue
		}
		select {
		case w.hub.Raw() <- frame:
		default:
			// Overflow: drop + count (hub-owned atomic) + mark dirty + replace.
			w.hub.RequestSnapshots([]string{frame.Market})
			w.hub.CountDrop()
		}
	}
}

// parseUnsubscribed extracts a matching `unsubscribed` notification sid.
func parseUnsubscribed(raw []byte) (int64, bool) {
	var a struct {
		Type string `json:"type"`
		SID  int64  `json:"sid"`
		Msg  struct {
			SID int64 `json:"sid"`
		} `json:"msg"`
	}
	if json.Unmarshal(raw, &a) != nil || a.Type != "unsubscribed" {
		return 0, false
	}
	sid := a.Msg.SID
	if sid <= 0 {
		sid = a.SID
	}
	return sid, true
}

// parseTerminalCode reports terminal channel error codes (10/25 — M1-AUD-03),
// reading `msg.code` then top-level `code`.
func parseTerminalCode(raw []byte) (int, bool) {
	var e struct {
		Type string `json:"type"`
		Code int    `json:"code"`
		Msg  struct {
			Code int `json:"code"`
		} `json:"msg"`
	}
	if json.Unmarshal(raw, &e) != nil || e.Type != "error" {
		return 0, false
	}
	code := e.Msg.Code
	if code <= 0 {
		code = e.Code
	}
	if code != 10 && code != 25 {
		return 0, false
	}
	return code, true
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
