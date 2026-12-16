package exchange

// Persistent market-data WebSocket client (§12.7 / M1-BUNDLE-SPEC §1.1).
//
// Responsibilities:
//   - persistent authenticated connection to the market-data host
//     (orderbook_delta channel; update_subscription add/delete/get_snapshot),
//   - reconnect with exponential backoff + jitter: 500ms base, x2, 30s cap,
//     ±20% jitter (§18.7),
//   - ws.state events on the audit bus at connect / disconnect / reconnect,
//   - snapshot-first: after every connect/reconnect the client requests
//     get_snapshot for the hot set before deltas are trusted (the hub holds
//     deltas as dirty until a snapshot lands — §12.9.7),
//   - non-blocking read pump feeding the hub's bounded ingest channel (overflow
//     frames are dropped, counted, and the market marked dirty + resnapped).
//
// The frame adapter below maps the documented normalized JSON shape; the exact
// asyncapi field names are mapped in parseFrame and are the seam to extend as
// the M1 wire integration broadens (SBE etc. land later, API-OPPORTUNITIES.md).

import (
	"context"
	"encoding/json"
	"math/rand"
	"strconv"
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
	mu     sync.Mutex
	conn   *websocket.Conn
	hot    []string
	subID  int
	paused bool // true between disconnect and resubscribe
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

// SetHotSet replaces the subscription set (adds + deletes in one diff).
func (w *WSClient) SetHotSet(markets []string) {
	w.mu.Lock()
	w.hot = append([]string(nil), markets...)
	conn := w.conn
	w.mu.Unlock()
	if conn == nil {
		return
	}
	w.sendUpdate(conn, markets, nil)
	// Snapshot-first after any set change.
	go w.requestSnapshotsFor(markets)
}

// RequestSnapshots is the public get_snapshot wrapper (hub overflows / captures).
func (w *WSClient) RequestSnapshots(markets []string) {
	w.requestSnapshotsFor(markets)
}

// UpdateSubscription applies add/delete hot-set ops (hub hot-set changes).
func (w *WSClient) UpdateSubscription(add, remove []string) {
	w.mu.Lock()
	conn := w.conn
	w.mu.Unlock()
	if conn != nil {
		w.sendUpdate(conn, add, remove)
	}
	if len(add) > 0 {
		go w.requestSnapshotsFor(add)
	}
}

func (w *WSClient) requestSnapshotsFor(markets []string) {
	// get_snapshot for the (new/changed) hot set, best-effort.
	if len(markets) == 0 {
		return
	}
	msg, _ := json.Marshal(map[string]any{
		"id": w.nextSubID(), "cmd": "update_subscription", "params": map[string]any{"get_snapshot": markets},
	})
	w.mu.Lock()
	conn := w.conn
	w.mu.Unlock()
	if conn != nil {
		_ = conn.WriteMessage(websocket.TextMessage, msg)
	}
}

func (w *WSClient) sendUpdate(conn *websocket.Conn, add, remove []string) {
	params := map[string]any{}
	if len(add) > 0 {
		params["add_markets"] = add
	}
	if len(remove) > 0 {
		params["delete_markets"] = remove
	}
	if len(params) == 0 {
		return
	}
	msg, _ := json.Marshal(map[string]any{
		"id": w.nextSubID(), "cmd": "update_subscription", "params": params,
	})
	_ = conn.WriteMessage(websocket.TextMessage, msg)
}

func (w *WSClient) nextSubID() int {
	w.mu.Lock()
	w.subID++
	id := w.subID
	w.mu.Unlock()
	return id
}

// Run blocks until ctx is done: connect loop with backoff + jitter, read pump.
func (w *WSClient) Run(ctx context.Context) {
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
		w.mu.Unlock()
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

// resubscribe re-sends the base subscription + requests snapshots so deltas are
// only trusted after a fresh snapshot (snapshot-first, §12.9.7).
func (w *WSClient) resubscribe(conn *websocket.Conn) {
	w.mu.Lock()
	hot := append([]string(nil), w.hot...)
	w.mu.Unlock()
	msg, _ := json.Marshal(map[string]any{
		"id": w.nextSubID(), "cmd": "subscribe",
		"params": map[string]any{
			"channels":       []string{"orderbook_delta"},
			"market_tickers": hot,
		},
	})
	_ = conn.WriteMessage(websocket.TextMessage, msg)
	if len(hot) > 0 {
		w.requestSnapshotsFor(hot)
	}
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

// parseFrame maps the CANONICAL asyncapi.yaml orderbook frames onto a hub
// WSFrame (verified against the Kalshi corpus specs/asyncapi.yaml):
//
//	orderbook_snapshot: {type:"orderbook_snapshot", seq, msg:{market_ticker,
//	  clock, yes_dollars_fp:[[price,qty]...], no_dollars_fp:[[price,qty]...]}}
//	orderbook_delta:    {type:"orderbook_delta", seq, msg:{market_ticker,
//	  price_dollars:"0.5000", delta_fp:"1.0000", side:"yes"|"no"}}
//
// yes-side levels map to hub BIDS; no-side levels map to hub ASKS at
// (1 - no_price). A delta is ONE per-order SIGNED change (accumulated by the
// hub — several orders rest at one price).
func parseFrame(raw []byte) (read.WSFrame, bool) {
	var m struct {
		Type string `json:"type"`
		Seq  int64  `json:"seq"`
		Msg  struct {
			MarketTicker string           `json:"market_ticker"`
			Clock        int64            `json:"clock"`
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
	f := read.WSFrame{Market: m.Msg.MarketTicker, Seq: m.Seq, At: time.UnixMilli(m.Msg.Clock).UTC()}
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

// pricePairsToCents converts [price_dollars, qty_fp] pairs to cents-keyed
// absolute levels (yes-side bids).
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

func num(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case json.Number:
		f, err := n.Float64()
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
