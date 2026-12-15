# Kalshi Engine v2 — Ground-Up Rebuild Specification

**Date:** 2026-12-14
**Status:** v1.1 — decisions locked (Go single binary · spec lives here · paper-first sequencing)
**Target codebase:** new `kalshi-v2` module (engine source to live under `Foxnet-Lab`; this file is its spec)

## 1. Mandate

Build a new AI-assisted probability machine for Kalshi: **research → calibrated probability → edge → sized → risk-checked → executed → lifecycle-managed → settle feedback into calibration.**

The v1 engine is retired, not patched. Its 24-hour live failure report (`SPEC.md` in this repo) is treated as a **requirements document**, not a code review. No legacy file names, no legacy function boundaries, no legacy assumptions carry over unless stated below.

Everything is free to reorganize. The only hard constraints are the invariants in §2, which encode the incidents that cost $13.73 in one day.

## 2. Invariants (non-negotiable)

| # | Invariant | Incident it kills |
|---|---|---|
| I1 | Risk decisions read **durable, exchange-reconciled state**, never process-local counters | NOAKAMARA 21-contract stack across ~15 restarts (−$10.50) |
| I2 | **Calibrated or silent** — no uncalibrated probability passes the edge gate; a lane that de-calibrates freezes to research-only | Model claimed p=0.95 on the market that settled NO |
| I3 | The decision pipeline is a **pure function of (state, book, signal)** — deterministic, replayable | "Can't prove the fixes" |
| I4 | The underwriter **advises with a budget**; vetoes are counted and non-exhaustive; the engine survives underwriter outage | ~4,800 vetoes froze trading for ~15h |
| I5 | Every fill enters a **lifecycle with exit conditions** | Buy-and-hold-to-settlement; $1.48 dead MLB 2027 money |
| I6 | **No martingale**: adverse move > 5¢ vs last fill blocks re-entry without a fresh research pass | RSOATM ladder −$2.91 |
| I7 | **Audit is self-sufficient**: any day's actions reconstruct from logs alone | 14 log files, trimmed state — timeline unrecoverable without the exchange API |
| I8 | **Paper-first**: binary defaults to simulate; real money requires explicit flags **and** boot-time safety checks | Demo/real confusion, unsafe defaults |

## 3. Architecture

Three planes, one data flow:

```
                    ┌───────────────────────────────┐
   READ              │         PIPELINE (pure)       │       WRITE
 ┌───────────┐       │  Decide(state, book, signal)  │       ┌───────────┐
 │ sweep     │       │  gates 1..10, in order        │       │ exchange  │
 │ (board    │       └──────────────▲────────────────┘       │ client    │
 │  walk)    │        context feeds │                       │ (only net │
 │ ws books  │      ┌───────────────┴──────────┐            │  I/O)     │
 │ feeds     │      │  research (LLM)  ─► calib │            └─────▲─────┘
 └─────┬─────┘      └───────────────┬──────────┘                  │
       │                            │                             │
       └──────────►  RISK LEDGER ◄──┴── settlements/fills ────────┘
                    (durable truth, boot-reconciled)
                    ─────────────────────────────────▶ AUDIT (JSONL, append-only)
                          │
                          ▼
              EVENT BUS — every agent communication
              feeds JSONL audit AND the multitab TUI (§13)
```

- **Read plane** — everything that observes reality: board sweeper, live order books (WS), external context feeds, settlement/fill events.
- **Decision plane** — pure. Signal in → calibrated probability → edge → decision out. No network, no mutable globals, no time-of-day reads except what is passed in `state`.
- **Write plane** — the only code that touches Kalshi: one exchange client, one audit writer, one risk-ledger writer.
- **Event bus (cross-cutting)** — every agent emits a structured event (research read, verifier verdict, underwriter plan, decision, order/fill/settle, feed observation, rate-limit event). The bus fans out to the JSONL audit stream (§14) and the TUI (§13). This is how the operator sees *all* agent communications live.

## 4. Repository layout (11 source files, combinable further)

```
kalshi-v2/
  cmd/kalshi/main.go            // flags, wiring, runtimes — thin
  internal/domain/types.go      // Market, Book, Signal, Decision, Position, RiskState
  internal/exchange/client.go   // REST + WS + signing + response validation (only net I/O)
  internal/sweep/sweep.go       // board walk → classify → narrow → schema.json (atomic)
  internal/research/research.go // context builder + LLM researcher/verifier/communicator
  internal/calib/calib.go       // registry, Brier/ECE, calibrate(raw) → p_cal
  internal/risk/risk.go         // durable ledger, caps, Kelly sizing, lifecycle state machine
  internal/pipeline/pipeline.go // Decide() + DecideExit() — the pure gate chain
  internal/audit/audit.go       // event bus + JSONL stream, run_id, correlation_id
  internal/tui/tui.go           // multitab operator console (lipgloss) — pure view, never writes
  internal/app/app.go           // loop wiring (poll/ws/settle/reconcile) + TUI lifecycle
```

One file per package (tests separate). That's the whole build: ~11 logic files vs. v1's 50+.

## 5. Core domain model (`domain/types.go`)

```go
type Market   struct { Ticker, Series, Category string; Status string; CloseAt time.Time
                       Rules string; Strike float64 }      // verified from exchange
type Book     struct { YesBid, NoBid *float64; YesSize, NoSize float64
                       YesAsk, NoAsk float64; Seq, At time.Time } // asks implied: yes_ask = 1−no_bid
type Signal   struct { Source string; PYesRaw, PYesCal, Confidence float64
                       VerifierLevel, VerifierConf float64; ExpiresAt time.Time
                       ResearchPassID string; Context string }
type Position struct { Ticker string; Side string; Count float64; EntryAvg, LastFillPrice float64
                       LastFillAt time.Time; OpenedAt time.Time }
type Decision struct { Action string // HOLD|SKIP|BUY|SELL|PULL
                       Side string; Size float64; MaxPrice float64
                       EdgeNet float64; Reason string; CorrelationID string }
```

`Signal` carries both raw and calibrated probability so every downstream consumer sees the same honest number.

## 6. The decision pipeline (`pipeline/pipeline.go`)

One function, exact gate order, all inputs explicit — this is what gets unit-tested and replayed:

```
Decide(state RiskState, m Market, b Book, sig Signal, plan UnderwritePlan) → Decision

 1. market eligible      status open · verified · not <5min to close
 2. signal fresh         ResearchPassID current · source allowed
 3. calibrated           lane has n≥20 samples · Brier < 0.25 · p = calib.Apply(sig)
 4. book sane            both sides present · spread sane · depth ≥ min
 5. fee-aware edge       net = p_cal − ask − fee(ask), fee = ⌈0.07·P·(1−P)·100⌉/100
 6. risk caps            per-market count ≤ cap · per-market $ ≤ ceiling ·
                         daily exposure + order ≤ day cap · resting ≤ budget
 7. anti-martingale      mark vs last_fill_price: |move| > 5¢ → deny unless new pass
 8. size                 half-Kelly, capped by $ ceiling and 15% of equity
 9. underwriter          advisory: can tighten size/price; veto counted against hourly budget
10. dry-run/live check   even live mode refuses when risk ledger locked
```

Gates 1–8 are pure. Gate 9 is an injected advisor (an LLM call), but its output is logged with the decision so replay injects recorded verdicts. The result of `Decide` is the **only** path to any order.

## 7. Risk ledger (`risk/risk.go`)

**Durable truth, one file: `~/.kalshi/data/risk_state.json`** (atomic tmp+rename+fsync, written on every state change and every 5s):

```json
{
  "schema_version": 2, "utc_day": "2026-12-14",
  "daily_exposure_used": 5.13, "risk_locked": false, "consecutive_pulls": 0,
  "max_daily_loss": 5.00, "hourly_orders_used": 3, "hour_window_start": "…",
  "per_ticker": {
    "…NOAKAMARA41-12": { "held": 0, "last_fill_price": 0.50, "last_fill_at": "…" }
  },
  "seen_settlements": ["…"]
}
```

- **Boot reconcile (blocking, before trading):** rebuild `per_ticker.held`, `daily_exposure_used`, and resting orders from `/portfolio/positions` (market-level), `/portfolio/orders`, `/portfolio/fills` since UTC day start. If any call fails → **lock trading** (fail-safe; v1 failed open).
- **Calendar-day rollover** resets daily counters — replacing v1's rolling-24h-from-boot.
- **Acceptance test:** place sim fills → `kill -9` → restart → `held` equals exchange count and new orders on that ticker are refused at cap.

## 8. Calibration (`calib/calib.go`)

- **Record:** every settlement for a held ticker appends `(source, category, series_prefix) → outcome`, keyed from the signal that placed the order.
- **Transform:** bin predictions (10 bins) with min-n 20 per aggregate; `p_cal = bin positive-rate`; Platt fit as fallback.
- **Confidence honesty:** `Confidence = min(verifier_conf, 1 − ECE, 0.85)`.
- **Freeze/unfreeze:** lane Brier ≥ 0.25 → research-only (publish signals, block orders); unfreezes only after demonstrating re-calibration on a rolling window.
- Kills I2: the p=0.95 claim maps through a bucket whose positive-rate is far lower — the edge dies before sizing.

## 9. Sizing & economics

Buying YES at price \(P\) with calibrated \(p\): value per contract \(EV = p - P\). Half-Kelly fraction of bankroll:

\[ f = \frac{1}{2}\cdot\frac{p - P}{1 - P}, \qquad \text{size} = \min\left(\lfloor f \cdot \text{equity} / P \rfloor,\; \text{market cap} - \text{held}\right) \]

BUY NO is symmetric on \(1-P\). Fee \(\lceil 0.07P(1-P)\cdot100\rceil/100\) is subtracted **before** the edge gate, not after. v1 made its biggest bets on its least calibrated reads at flat size — this is the explicit fix: **edge magnitude no longer drives size; calibration-adjusted edge does, capped by bankroll.**

## 10. Research stack (`research/research.go`)

- Researcher → communicator → verifier, all **structured JSON output** (schema-constrained), every poll tagged with a fresh `ResearchPassID`.
- Context assembler: one `buildContext(market, book, feeds)` that injects weather, sports injuries/scores, econ calendar, FX into the researcher prompt (worked in v1 — keep).
- Model routing: primary model → free-model ladder with per-model cooldowns (worked in v1 — keep).
- Deterministic rule parser for arithmetic-certain markets stays (free money, zero LLM risk).
- **Underwriter v2:** status-aware input (real `close_time`/`status` from exchange — v1 fed it `now+2h` guesses, causing "market concluded" misreads), veto taxonomy (`illiquid|thin_edge|status_misread|calibration_reject`), and an hourly placement budget (default 5/hr) that survives restarts.

## 11. Lifecycle (`risk/risk.go` state machine)

Every fill opens a `Position` with three exit paths, plus settle:
- **Take profit:** bid ≥ entry + max(2¢, fees) → GTC sell. No more hold-to-settlement.
- **Adverse stop:** mark ≤ entry − 5¢ → exit / block re-entry (I6).
- **Dead money:** edge gone AND > 24h to close → sell into any liquidity (kills MLB-2027-type capital).

## 12. Exchange contract (`exchange/client.go`)

- Typed wrappers for: `markets`, `markets/orderbooks`, `markets/{t}`, `portfolio/positions` (market-level), `portfolio/orders`, `portfolio/fills`, `portfolio/settlements`, `portfolio/balance`, order POST/DELETE, WS `orderbook_delta` + `fills`.
- **Response schema validation at boot against a live snapshot** — v1 assumed `settled_amount` existed and logged `amt=0` forever. No assumed fields; every field used is asserted present once at startup.
- Shared token bucket (Basic tier ≈ 20 req/s), 429 backoff (worked — keep).
- **Rate-limit telemetry:** the token bucket and every HTTP/WS call publish a structured event to the bus — tokens available/capacity, refill rate, req/s (instant + 1m avg), per-endpoint counters, 429s, backoff sleeps, WS reconnect/backoff. This feeds the RATE LIMITS tab (§13) live; the operator sees budget pressure before it becomes a silent research freeze.

## 13. Operator console — multitab TUI (`tui/tui.go`, lipgloss)

The operator console is a first-class deliverable, not a pretty logging afterthought. It renders the *live state of every plane* in one screen and is the human's window into all agent communications.

**Principles**
- Pure view: the TUI only reads (event bus + risk ledger + bank snapshot); it never mutates state and is never on the write path. A TUI crash must not stop the engine.
- Same data, same labels as the audit stream: every row shown carries `run_id` / `correlation_id`, so what you see on screen is exactly what is logged.
- Styled with **lipgloss** (v1 already used it): rounded borders, accent-colored tab bar, per-agent colors, semantic status colors, word wrap, sticky headers, mouse-wheel + keyboard scrolling.
- Redraw: 500 ms tick + event-driven invalidation (only dirty tabs re-render). Resize-safe: SIGWINCH debounce (~200 ms) + implausible-geometry guard (v1's TUI resize bugs are the cautionary tale; see `SPEC.md` §7.9).
- Non-TTY: auto-disable; JSONL + stderr remain the interface (headless/systemd runs).
- `q` quits; in live mode quit requires confirmation ("Trading stays live until you stop the process — quit TUI only? [y]es/[n]o").

**Tabs (Tab / 1–9 to switch)**

| # | Tab | Contents (live) |
|---|---|---|
| 1 | **OVERVIEW** | equity, balance, portfolio value; exposure used / day cap (bar); risk-lock status + reason; per-lane calibration coverage; underwriter budget used this hour; open / filled / settled / pulled counts; P/L (realized, unrealized, fees); uptime, run_id, UTC clock, dry-run badge |
| 2 | **RATE LIMITS** | token bucket level bar (Basic ≈ 20 req/s); instant + 1m avg req/s; per-endpoint request counters; 429 + backoff events; WS connection state (connected/reconnecting, next retry, backoff multiplier); quota headroom estimate |
| 3 | **AGENTS** | *all agent communications* in per-agent panes: RESEARCH (context → prompts → raw reads), VERIFIER (level/conf), COMMUNICATOR (probability JSON), UNDERWRITER (verdicts incl. veto taxonomy + reason), EXECUTOR (gate-by-gate decisions, skips with reasons), SWEEPER (pass progress, class counts), SETTLE (outcomes), FEEDS (observations). Color-per-agent, newest-first, filterable by correlation_id |
| 4 | **BANK** | live ledger: balance, portfolio value, equity, session-start anchor, realized/unrealized P/L, fees; positions table (ticker, side, count, entry, mark, P/L); warnings when equity < threshold |
| 5 | **BOOKS** | live orderbooks: ticker, yes_bid / yes_ask, no_bid / no_ask, spread, depth, mid, schema class, freshness age; sortable (spread, depth, class) and filterable (/ [filter]); stale books flagged |
| 6 | **TRADES** | orders + fills + settlements in one live feed: time, ticker, side, size, price, status, entry edge, p_cal, exit reason (take-profit / adverse stop / dead-money / settle); per-trade P/L; rejected orders with exchange error |
| 7 | **CALIBRATION** | per-lane (source·category·series) Brier score, ECE, sample counts, bin table (predicted vs observed rate), freeze/unfreeze state — the evidence behind every "calibrated or silent" decision |
| 8 | **AUDIT** | live tail of the JSONL audit stream; filter by agent / correlation_id / severity; jump-to-line via search |
| 9 | **HELP** | key bindings, tab map, flag reference |

**Key bindings**
- `Tab` / `1`–`9`: switch tab · `↑↓`/`PageUp/PageDown`/mouse wheel: scroll · `/`: filter current tab · `r`: reset view · `F5`: force full refresh · `q`: quit (TUI only, engine keeps running; double-`q` in live mode = confirm)

**What each tab makes visible (and why it matters to the invariants)**
- RATE LIMITS → proves research never silently froze on quota (I4-adjacent).
- AGENTS → the full communication trail on one screen; the "underwriter froze trading" failure (I4) would be visible in real time as a wall of vetoes.
- BANK → honest equity P/L on screen, not cash-vs-cash confusion from v1's ledger bugs.
- TRADES → every placed/pulled order with its reason; the NOAKAMARA stack (I1) becomes visible the moment the first re-arm lands.
- CALIBRATION → the I2 freeze rule in action: lanes flip to research-only with the Brier evidence on screen.

## 14. Audit & observability (`audit/audit.go`)

- **Event bus** is the single source of agent communication: every agent publishes structured events (research, verifier, communicator, underwriter, decisions, orders, fills, settlements, feeds, rate-limit events, risk-lock changes). The bus fans out to (a) the JSONL writer and (b) the TUI — one event, two consumers, identical semantics.
- One append-only JSONL per UTC day: `audit/2026-12-14.jsonl`; every line carries `ts`, `run_id` (per process), `correlation_id` (threaded research → underwrite → order → fill → settle), agent, event type, payload.
- **Replay as a first-class consumer:** the parser for the JSONL stream is shared with the replay harness (I3), so a recorded day is a test fixture.
- TUI AUDIT tab tails this file live; the AGENTS tab shows the same events grouped per agent.

## 15. Ops & safety (`cmd/kalshi/main.go`, deploy)

- `--dry-run` default true; live mode hard-fails at boot unless `--base` is production URL **and** `--allow-real` is set.
- Deploy: one launcher script; engine + board sweeper as separate processes sharing `schema.json` and `risk_state.json`.
- **Headless mode:** TUI auto-disables on non-TTY/systemd; stderr + JSONL audit remain the operator interface, and the engine must never depend on a terminal.
- **Restart drill** is a scripted, CI-able test: start → place sim orders → `kill -9` → restart → verify caps hold. This drill is the v2 release gate.

## 16. Test & release plan (paper-first, confirmed)

| Phase | Deliverable | Exit criteria |
|---|---|---|
| M0 | Skeleton: types + exchange contract + audit | Boot against demo API, schema validation passes |
| M1 | Read plane: sweep, WS books, feeds | 6M-book walk, live books, classified schema |
| M2 | Research: LLM stack + context | Structured signals with pass IDs |
| M3 | Decision plane: pipeline + risk ledger | Pure `Decide` unit tests; restart drill passes |
| M4 | Write plane: execution + lifecycle | Paper fills, exits fire, anti-martingale blocks |
| M5 | Calibration live on paper | Freeze rule triggers on a deliberately bad lane |
| M6 | Release: replay + soak + small live | Replay of v1 24h CSV blocks both killer trades; 48h demo soak; then small live |

TUI lands with the plane it renders: OVERVIEW/BANK from M1, BOOKS from M1, AGENTS/TRADES from M2–M4, RATE LIMITS from M1, CALIBRATION from M5. The console is exercised in every phase's acceptance run, so the operator is trained before real money is on.

**The v2 release gate is the replay test at M6:** feed the v1 24-hour order CSV through `Decide` — the NOAKAMARA stack must stop at ≤ 3 contracts and every RSOATM re-bid after a 5¢ adverse move must be denied.
