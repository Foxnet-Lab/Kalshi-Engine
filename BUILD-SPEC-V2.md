# Kalshi Engine v2 — Ground-Up Rebuild Specification

**Date:** 2026-12-14
**Status:** **v2.10 — ADOPTED** (2026-12-18; decisions locked: Go single binary · spec lives here · paper-first sequencing). **v2.10 adopted additions:** **§19.2** Atomic WAL Snapshot (`kalshi sim snapshot`, `CaptureSnapshot` with path-overlap refusal, read-only `VACUUM INTO`, `integrity_check`, line-bounded JSONL copy, atomic manifest), **§19.3** V2 Audit-Tape Replay & TUI Playback (`RunSim` offline/live-llm/live-all, strict timestamp order, deterministic `SimHash`, strict `BudgetUSD` ceiling, `kalshi replay --audit-dir [--tui]`, playback `WaitStep` seam), **§19.4** Depth-Bounded Paper-Fill Sim (`PaperBookSim` with resting remainders, slippage, Kalshi fees, PnL/drawdown/exposure), plus §14 sim events (`sim.started`/`sim.summary`/`sim.budget_reached`) and §18.3 flags. Sim-only: never touches live `risk_state.json`, never writes to the source `AuditDir`; `CGO_ENABLED=0` preserved. **v2.9 adopted additions:** **§10.6** Research Request Batching & Bounded Fan-Out, **§15.9** Pluggable Embedding Provider Seam + `vector_version 2.0`, **§15.10** Durable Embedding Queue (`embed_jobs`) + Heartbeat + Shared-Slot Arbitration (plus §14 events and §18.2/§18.3/§18.4 registrations and §18.7 degraded modes). Built behind `--embed-provider deterministic` default so v2.0.0-rc1 behavior remains bit-identical; no new plane, no invariant relaxation, no Write/risk-plane change. **v2.7 adopted revision**: three adopted normative additions preserving I1–I11 + four-plane boundaries — **§15.8** Falsifiable Hypothesis & Settlement Reflection Loop (M2b/M5, Memory plane), **§8.1** Forward-Only Edge Policy & Sample-Floor Gate (M3/M5, Decision/calibration), **§18.5.1** Three-Key Live Arming, Kill-Switch File & Graduation Ladder (M3, **Write / `ExecutionGateway` seam**). None of the three adds a new plane or mutates an invariant; each extends an existing seam (Read/Memory groundings, Decision calibration, Write execution gate) without crossing it. **v2.8 adopted revision** (2026-12-16): **§10.4** Pluggable Web-Search Feed Seam & Point-in-Time Caching and **§10.5** Change-Gated Micro-Batching & Event-Level Sharing (both M3, Research plane) + their cross-table registrations (§18.2 key env vars, §18.3 batching flags, §18.4 `feeds.<id>` web extensions) — again plane-respecting: the web seam just adds Read-plane feeds with I9 replay, and batching never changes the pure `Decide()` inputs. **v1.9 review pass** applied 2026-12-14 (per `docs/BUILD-SPEC-V2-CRITIQUE.md`): §6.1 ExitChain (`DecideExit` E1–E5), correlated event/series caps + I6 extension (B5), risk-file ownership table (B1), underwriter budget = approved placements only (B2), immutable cap floor (G7), replay positive-control fixtures (B4), vector/analog append-only carve-out (G1), seeded-calibration weights + shrinkage (G2), unified demo/live gating (G3), fee boot-validation (G4), demo-parity + prod read-only scale validation (G5/G6), §18.6 hardening. **v2.0 correctness pass** applied 2026-12-14 (live-exchange-docs alignment + internal-consistency review): fee model corrected to per-fill `ceil(M·0.07·C·P·(1−P))` to $0.0001 with per-series multiplier and maker-pays (no maker rebate) (F1); V2 order semantics — side = YES leg only, required `time_in_force`/`self_trade_prevention_type`, `reduce_only`=IOC-only, outcome-unknown no-blind-resubmit protocol (F2); book-hub applier seq-based gap detection, no clock-discard, no new-level resnapshot churn, subscription-fixed `update_interval_ms`, conflated-cross tolerance in gate 4 (F3); balance dedicated bucket (F4); recommended `external-api.*` hosts + user-ws fill/order hosts (F5); MLB season example fixed (F6); anti-martingale unified to adverse-move only with `--reentry-min-age` (F7); `--exit-strategy` — no mode disables exits (F8); DecideExit E3 discretionary-only + `--ack-exit-loss` escape (F9); copilot reads P4 (F10); batch split rule + cancel=2/item (F11); v1 `proxySchemaReload` removed (F12); `Book.Seq` is int64 (F13); ledger example made consistent + `--max-daily-exposure` vs `--max-daily-loss` realized-stop split (F14/F15); CONSOLE reachable via `=`/`+` (F16); book-event downsample + audit-volume math (F17). Normative exchange contract (§12, re-checked 2026-12-14 against live docs: API Keys, Rate Limits, API Environments, Orderbook Updates, Create Order V2, Order Errors, Fee Rounding, kalshi.com/fee-schedule), configuration contract (§18), replay harness (§19.1), sports entity/facts schema (§15.7), resilience & degraded modes (§18.7).

**v2.1 fix round** (2026-12-14, follow-up review): maker fee corrected — maker multiplier **defaults to 0** on most series; 0.0175/0.035 only on the documented maker-fee list (takers always 0.07) (R1); user-ws serves `fill`/`user_orders` **only** (error 8 otherwise), `market_positions` stays on the market-data connection (R2); M1 walk cost hedged until `/account/endpoint_costs` resolves flat-vs-per-item billing (≈52 min vs ≈86 h) and the broken M1 table cell repaired (R3); stale per-contract fee formula removed from §9 (R4); gate 3 aligned to ECE/baseline with a defined net-Brier domain baseline (R5); anti-martingale unified to **AND** (`pass_ts − last_fill_at ≥ --reentry-min-age` + changed context fingerprint) across gate 7, the flag, and replay a2 (R6); replay a3 now checks `--max-daily-exposure` and `--max-daily-loss` (R7); `--base` default = `external-api.kalshi.com` (R8); §18.4 config example keys updated (R9); §12.9 diagram is seq-ordered (R10); memory + audit share one book sample → I7 book-path rebuild is exact (R11); `directive.propose`/`directive.affirm` bus events + pending-proposal store (5-min TTL) in `copilot_actions` (R12); balance class = P2, REST+**FIX** bucket note + §12.6 boot-verify list extended (R13); `realized_loss_today` = gross losses only, wins never offset (R14).

**v2.2 mechanism pass** (2026-12-14, third review round): book recording is **hub-owned by construction** — one sampler in the book hub emits `book.record`, audit + memory persist it verbatim (I7-exact; §12.9.4, §15.2.4 rewritten) (S1); `copilot_actions` proposal status is **append-only** (`proposal_status` rows, supersedes-pattern, no mutation) (S2); `--confirm` affirms **over the live socket** (DB = durable record, not delivery) with **lazy expiry** — no timer inside the dormant copilot (S3); gate 3 = "not frozen per §8" (single freeze owner, no restated thresholds; fixture wording aligned) (S4); engine subscribes `--book-update-ms` = 100 ms with the regime pinned (gate-4 conflations = `2 × --book-update-ms`) (S5); flag table completed (`--book-update-ms`, `--copilot-propose-ttl`, `--confirm`) (S6); fee-fit wording (validate at boot / fit at canary; schedule comparison for demo) (S7); dead-money subject to DecideExit (S8); WS path via handshake probe not `endpoint_costs` (S9); anti-martingale fingerprint compared per-series (S10); `directive.propose/affirm` typed payloads (S11); gate-5 fee-count approximation noted (S12); "steeered" typo fixed (S13).

**v2.3 replay/copilot pass** (2026-12-14, fourth review round): replay book-input hole closed — `Decide`/`DecideExit` evaluation emits a **forced `book.record`** synchronously (same correlation_id), `DecisionPayload` carries `BookSeq`, so the replay gate reproduces the exact books decisions consumed (I3; §12.9.4, §14) (T1); `BookUpdate` reclassified **observability-only, not audited** — `book.record` is the sole book record, and the §12.9 pipeline diagram shows the sampler + `book.record` outputs (T2); `EvBookRecord = "book.record"` added with its payload envelope, and `DirectivePayload` gains `RequestID`/`Status` so prose and type agree (T3); `--allow-copilot-directives` implies `--copilot-socket` in dry-run, `--confirm` hard-fails with a named error when the engine is down (T4); gate-4 crossing tolerance at `--book-update-ms=0` falls back to `2 × --book-conflate-ms` (T5); I7 memory/audit identity phrased as same-event-same-payload-bytes (T6).

**v2.4 atomicity/boot-load pass** (2026-12-14, fifth review round): evaluation-time capture is **capture-and-return, atomic** — `CaptureBook(ticker)` takes an immutable snapshot that is both the forced `book.record` and the `b` passed to `Decide`/`DecideExit`, so no applier delta can slip between the recorded and consumed book (recorded payload == decision input, byte-for-byte, testable) (U1); §19.1 adds the v2-day reconstruction rule — book input = the forced `book.record` by `correlation_id`, never the nearest periodic sample, with `BookSeq` as cross-check only because exchange `seq` resets on reconnect/resubscribe (U2); §14 drops the circular "record carries BookSeq" clause — linkage lives only in `DecisionPayload.BookSeq` (U2/U4); live mode with directives armed but socket off prints a **loud boot warning** that proposals will be unaffirmable (U3); engine **loads pending proposals from `copilot_actions` at boot** (standalone `--ask` edge) and refuses `--confirm` for vanished targets with a named reason (U4).

**v2.5 exit-schema pass** (2026-12-14, sixth review round): `ExitDecisionPayload {Action, Reason, BookSeq, GateFail}` added to §14 — exits now carry typed payloads with the same capture-and-return + correlation-id book linkage as `Decide` (I3 replay of exit books); §6.1 E4 emits `ExitDecisionPayload`; lifecycle cadence pinned (one `DecideExit` per coalesced `BookUpdate` per open position / resting order, never per raw delta) and forced-capture volume added to the §12.9.4 retention math as the hard upper bound (≈130/s worst case at 20 open+resting, not the average); §19.1 v2-day row's v2 type corrected from the nonexistent `Decision.inputs` to `Book` with decision+exit `BookSeq` linkage (V1–V3).

**v2.6 M0-verification pass** (2026-12-14, seventh review round — fixes surfaced by the M0 boot run + static artifact review): `--base` is **scheme+host, empty path** — the client owns `/trade-api/v2` (B1; the spec's "must contain trade-api/v2" was a six-round contradiction that made the documented M0 command un-runnable); `/account/endpoint_costs` response shape pinned (`{"default_cost","endpoint_costs":[{method,path,cost}]}`, default_cost fallback, both-keys-missing = hard fail) (B2); §12.6 adds the **empty-group policy** (deferred `[0]` asserts on fresh accounts, never report an unchecked field as checked) (B3); `BookUpdatePayload`/`BookRecordPayload` bids are `*float64` (nil = absent — absent must not collapse to a 0¢ level in the I7 record) (B4); `EvExitDecision = "pipeline.exit"` added to §14 (the code had invented the const; now normative) + GateFail uint8-vs-string split documented; bus **delivery classes** (lossy drop-if-full vs durable never-dropped, synchronous) + fsync-batch + day-handle cache + per-boot `run_id` (W-items).
**Target codebase:** new `kalshi-v2` module (engine source to live under `Foxnet-Lab` — per operator decision, code will live in the `Kalshi-Engine` repo under `code/` when scaffolding begins; this file is its spec)

## 1. Mandate

Build a new AI-assisted probability machine for Kalshi: **research → calibrated probability → edge → sized → risk-checked → executed → lifecycle-managed → settle feedback into calibration, with a point-in-time memory of the entire pipe recorded for every market so inference enriches every future bet, and a dormant operator copilot that can be queried by chat to inform, inject, or steer any level of the pipe on request.**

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
| I6 | **No martingale**: adverse move > 5¢ vs last fill blocks re-entry without a fresh research pass; the same rule covers re-entry on **any strike of the same series**, so correlated ladders can't dodge it | RSOATM ladder −$2.91 |
| I7 | **Audit is self-sufficient**: any day's actions reconstruct from logs alone | 14 log files, trimmed state — timeline unrecoverable without the exchange API |
| I8 | **Paper-first**: binary defaults to simulate; real money requires explicit flags **and** boot-time safety checks | Demo/real confusion, unsafe defaults |
| I9 | **Memory is immutable and point-in-time**: every market's full life is recorded append-only; inference and research never peek ahead of a timestamp; labels come only from settled outcomes (or post-close tie-outs) | v1 proxy-labeled live snapshots → permanent NO prior poisoned the vector store |
| I10 | **The copilot is dormant by default**: it never acts without an operator request; every action is explicit, confirmed when side-effecting, and audited; nothing it can do ever bypasses the `Decide` gate chain | Autonomous-agency drift — an AI that starts trading on its own initiative |
| I11 | **Token starvation never silences the write plane**: the governor arbitrates all API spend; survival traffic (reconcile, placement, cancel) is reserved first, and every throttle-down is a visible, reversible governor event | A hungry sweeper starves position reconcile → engine trades blind (the exact starvation choke) |

## 3. Architecture

Four planes + a cross-cutting event bus + a dormant operator copilot:

```
   READ                DECISION (pure)                WRITE
 ┌──────────┐        ┌──────────────────────┐        ┌─────────────┐
 │ sweep    │        │  Decide(state,       │        │ exchange    │
 │ ws books │───────▶│   book, signal)      │───────▶│ client      │
 │ feeds    │        │  gates 1..10         │        │ (only net   │
 └────┬─────┘        └──────────▲───────────┘        │  I/O)       │
      │                         │                    └──────▲──────┘
      │              ┌──────────┴──────────┐               │
      │              │  research → calib   │               │
      │              └──────────┬──────────┘               │
      └─────────────────────────┼──────────────────────────┘
                                │   every event, every plane
                                ▼
              ┌──────────────────────────────────────────────┐
              │  EVENT BUS (audit/audit.go)                  │
              │  fans out to:                                │
              │   • AUDIT JSONL (I7)                        │
              │   • TUI multitab console (§13)              │
              │   • MEMORY PLANE (§15)                      │
              │   • COPILOT (§17, dormant until asked)      │
              └──────────────────────────────────────────────┘
                                │
              ┌─────────────────▼─────────────────┐
              │  MEMORY PLANE (embed/embed.go,     │
              │   memory/memory.go)                │
              │  records · facts · vectors         │
              │  settle/fills → labels             │
              │  inference → research + calib      │
              └────────────────────────────────────┘
```

- **Read plane** — everything that observes reality: board sweeper, live order books (WS), external context feeds (weather, injuries, trades, polls, econ calendar, FX…), settlement/fill events.
- **Decision plane** — pure. Signal in → calibrated probability → edge → decision out. No network, no mutable globals, no time-of-day reads except what's passed in `state`.
- **Write plane** — the only code that touches Kalshi: one exchange client, one audit writer, one risk-ledger writer. Every exchange call passes through the token governor (§12.10).
- **Memory plane** — the recording + inference layer: an embedding agent subscribes to the event bus, stores every market's full lifecycle point-in-time (research, context, book path, our trades, settlement), builds vectors, and serves analog/base-rate inference back into research and calibration. See §15.
- **Copilot** — a dormant watcher over the whole program: it subscribes to the bus like any consumer, holds read access to every store (risk ledger, calibration registry, memory, bank, positions), and wakes only on an operator request (TUI CONSOLE tab, `--ask` one-shot, or local socket). On request it can **inform** (answer from live state + memory inference), **inject** (push point-in-time context/facts into the pipe for future research passes), and **communicate directives** (flagged steering that respects every invariant). Frozen by default; see §17.
- **Event bus (cross-cutting)** — every agent emits one structured event (research read, verifier verdict, communicator estimate, underwriter plan, decision, order/fill/settle, feed observation, rate-limit event, governor decision, memory snapshot, copilot request/action). The bus fans out to the JSONL audit stream (§14), the TUI (§13), the memory plane (§15), and the copilot (§17). One event, all consumers — history recorded exactly once, visible everywhere.

## 4. Repository layout (14 source files, combinable further)

```
kalshi-v2/
  cmd/kalshi/main.go            // flags, wiring, runtimes — thin
  internal/domain/types.go      // Market, Book, Signal, Decision, Position, RiskState, Event types
  internal/exchange/client.go   // REST + WS + signing + response validation + token governor (only net I/O)
  internal/sweep/sweep.go       // board walk → classify → narrow → schema.json (atomic)
  internal/research/research.go // context builder + LLM researcher/verifier/communicator
  internal/calib/calib.go       // registry, Brier/ECE, calibrate(raw) → p_cal
  internal/risk/risk.go         // durable ledger, caps, Kelly sizing, lifecycle state machine
  internal/pipeline/pipeline.go // Decide() + DecideExit() — the pure gate chain
  internal/audit/audit.go       // event bus + JSONL stream, run_id, correlation_id, event schema
  internal/memory/memory.go     // market-record + fact stores (SQLite), point-in-time queries
  internal/embed/embed.go       // embedding agent: captures events, builds vectors, analog inference
  internal/copilot/copilot.go   // dormant operator copilot: inform / inject / communicate (I10)
  internal/tui/tui.go           // multitab operator console (lipgloss) — pure view, never writes
  internal/app/app.go           // loop wiring (poll/ws/settle/reconcile/embed/copilot) + TUI lifecycle
```

One file per package (tests separate). That's the whole build: ~14 logic files vs. v1's 50+.

## 5. Core domain model (`domain/types.go`)

```go
type Market   struct { Ticker, Series, Category string; Status string; CloseAt time.Time
                       Rules string; Strike float64 }      // verified from exchange
type Book     struct { YesBid, NoBid *float64; YesSize, NoSize float64
                       YesAsk, NoAsk float64; Seq int64; At time.Time } // asks implied: yes_ask = 1−no_bid
type Signal   struct { Source string; PYesRaw, PYesCal, Confidence float64
                       VerifierLevel, VerifierConf float64; ExpiresAt time.Time
                       ResearchPassID string; Context string }
type Position struct { Ticker string; Side string; Count float64; EntryAvg, LastFillPrice float64
                       LastFillAt time.Time; OpenedAt time.Time }
type Decision struct { Action string // HOLD|SKIP|BUY|SELL|PULL
                       Side string; Size float64; MaxPrice float64
                       EdgeNet float64; Reason string; CorrelationID string }
type Directive struct { Scope, Action string; Args map[string]any; RequestedBy string; Effective bool }
```

`Signal` carries both raw and calibrated probability so every downstream consumer sees the same honest number. See §14 for the `Event` type, §15 for `MarketRecord`/`Fact`/vector record shapes, and §17 for copilot request/response types.

## 6. The decision pipeline (`pipeline/pipeline.go`)

One function, exact gate order, all inputs explicit — this is what gets unit-tested and replayed:

```
Decide(state RiskState, m Market, b Book, sig Signal, plan UnderwritePlan) → Decision

 1. market eligible      status open · verified · not <5min to close
 2. signal fresh         ResearchPassID current · source allowed
 3. calibrated           lane has n≥20 samples · **lane not frozen per §8** (the freeze
                         predicate is owned by calib — gate 3 never restates thresholds) ·
                         p = calib.Apply(sig)
 4. book sane            both sides present · spread sane · depth ≥ min · book fresh (§12.9) ·
                         conflated streams may look momentarily locked/crossed between flushes —
                         SKIP only if the crossing persists across ≥2 exchange conflations
                         (`2 × --book-update-ms` = 200 ms at the 100 ms default; real-time mode
                         `--book-update-ms=0` falls back to `2 × --book-conflate-ms` = 300 ms at
                         the 150 ms default) or the book is stale
 5. fee-aware edge       net = p_cal − ask − fee(ask); fee = per-fill formula per §9:
                         ceil(M · 0.07 · C · P · (1−P)) to $0.0001 — computed on the proposed
                         count C (a conservative estimate; partial fills clear per-fill at their
                         actual count)
 6. risk caps            per-market count ≤ cap · per-market $ ≤ ceiling ·
                         series/event $ ≤ `--series-cap-dollars` (strike ladders of one
                         game share it) · daily exposure + order ≤ `--max-daily-exposure` ·
                         realized losses today ≤ `--max-daily-loss` · resting ≤
                         `--max-resting-orders`
 7. anti-martingale      **adverse** move vs last_fill_price: mark ≤ last_fill − 5¢ → deny
                         re-entry unless a fresh calibrated pass that is **both** ≥
                         `--reentry-min-age` after last_fill_at (`pass_ts − last_fill_at`, not
                         the pass's own age) **and** carries a changed context fingerprint vs the
                         pass that placed the last fill **on the series** — a re-entry on a different strike compares against the series' last fill's pass (that is the I6 intent), not another ticker's — same rule across strikes of the series
                         (I6); favorable moves never block re-entry
 8. size                 half-Kelly, capped by $ ceiling and 15% of equity
 9. underwriter          advisory: can tighten size/price; **approved placements** counted
                         against the hourly budget (I4) — vetoes are diagnostics, never a throttle
10. dry-run/live check   even live mode refuses when risk ledger locked
```

Gates 1–8 are pure. Gate 9 is an injected advisor (an LLM call), but its output is logged with the decision so replay injects recorded verdicts. The result of `Decide` is the **only** path to any order — **no copilot action, directive, or injection can place an order that `Decide` would reject** (I10).

### 6.1 Exit gate chain (`DecideExit`) — normative

Exits move the same real money as entries, so they get the same gate discipline. `DecideExit` runs for every lifecycle decision (take-profit, adverse-stop, dead-money, directive-forced pull, settle reconciliation):

```
DecideExit(state, m, position, book, req) → ExitDecision  // HOLD | PULL | TAKE_PROFIT | ADVERSE_STOP | DEAD_MONEY | SETTLE

 E1 position verified    live held ≥ position.count (reconciled per §7; no exit on phantom state)
 E2 price sanity         marketable exit never crosses more than `--exit-cross-max-spread`×
                         spread from mid; otherwise a limit order or HOLD
 E3 exit-loss floor      applies to **discretionary** exits (take_profit|dead_money|directive):
                         a single exit realizes at most `--exit-max-loss` over entry. If the best
                         executable price would exceed the floor, emit a LIMIT order at the floor
                         (fills at-or-better or rests) + banner — never a market dump past it.
                         Adverse-stop is exempt (risk-reducing); an operator-acked exit
                         (`--ack-exit-loss`) is the explicit escape for a position already gapped
                         past the floor, so a breached position can never be un-exitable (F9)
 E4 reason recorded      outcome mapped to a lifecycle reason (take_profit|adverse_stop|
                         dead_money|settle|directive) and emitted to the bus as
                         `ExitDecisionPayload` (book linkage via `BookSeq`, §14; memory §15.2.5)
 E5 directive-bound      a copilot/operator "sell T now" still passes E1–E4 — it can request,
                         never force (I10)
```

Gates E1–E4 are pure; E5 is a request-routing rule. `DecideExit` is included in the replay determinism hash (§19.1 a5) and exercised by M4 exit acceptance (§19).

## 7. Risk ledger (`risk/risk.go`)

**Durable truth, one file: `~/.kalshi/data/risk_state.json`** (atomic tmp+rename+fsync, written on every state change and every 5s):

```json
{
  "schema_version": 2, "utc_day": "2026-12-14",
  "daily_exposure_used": 4.87, "risk_locked": false, "consecutive_pulls": 0,
  "max_daily_exposure": 5.00, "max_daily_loss": 3.00, "realized_loss_today": 0.00,
  "hourly_orders_used": 3, "hour_window_start": "…",
  "per_ticker": {
    "…NOAKAMARA41-12": { "held": 0, "last_fill_price": 0.50, "last_fill_at": "…" }
  },
  "seen_settlements": ["…"]
}
```

- **Boot reconcile (blocking, before trading):** rebuild `per_ticker.held`, `daily_exposure_used`, and resting orders from `/portfolio/positions` (market-level), `/portfolio/orders`, `/portfolio/fills` since UTC day start. If any call fails → **lock trading** (fail-safe; v1 failed open).
- **Calendar-day rollover** resets daily counters — replacing v1's rolling-24h-from-boot.
- **`hourly_orders_used`** counts approved placements against `--uw-hourly-budget` (gate 9, I4); persisted and rolled per rolling hour. `realized_loss_today` accumulates **gross realized losses** — negative settled/exit closes only, wins do **not** offset (a drawdown statistic: losses accumulate until they reach the stop) — and `risk_locked` is set when it reaches `--max-daily-loss` (F15).
- **Acceptance test:** place sim fills → `kill -9` → restart → `held` equals exchange count and new orders on that ticker are refused at cap.

## 8. Calibration (`calib/calib.go`)

- **Record:** every settlement for a held ticker appends `(source, category, domain) → outcome`, keyed from the signal that placed the order; domain primitives come from the §16 taxonomy.
- **Transform:** bin predictions (10 bins) with min-n 20 per aggregate; `p_cal = bin positive-rate`; Platt fit as fallback.
- **Confidence honesty:** `Confidence = min(verifier_conf, 1 − ECE, 0.85)`.
- **Freeze/unfreeze:** a lane freezes (research-only: publish signals, block orders) when **ECE > `--ece-freeze` (0.15)** — the calibration measure — **or** Brier > `--brier-freeze` (0.25) **relative to the lane's domain baseline**: a perfectly calibrated 50/50 lane has Brier = 0.25 but ECE ≈ 0 and must keep trading (G22). Unfreezes only after demonstrating re-calibration on a rolling window.
- **Domain baseline (used by gate 3 / the freeze rule):** the benchmark a lane's Brier is compared against = the Brier of the domain's **base-rate (constant) predictor** over the same rolling window, computed from memory priors (§15.5) where the lane has no self-settles. A lane freezes on `Brier > --brier-freeze` only when that Brier **also exceeds its baseline** (relative-to-baseline), or on `ECE > --ece-freeze` outright — whichever trips first. How the baseline is computed is load-bearing: it is `Σ(bar_p − y)²/n` with `bar_p` = the domain's empirical base rate over the window.
- **Priors from memory:** before a lane has 20 self-settled samples, the lane seeds its bins from the memory plane's analog base rates (§15.5) — a new domain isn't a blank slate if five similar settled markets exist.
- **Seeded samples count toward `--min-calibration-n` at a stated weight** (default 5 analog seeds ≈ 1 self-settle, per-domain configurable) — otherwise the memory prior is decorative until 20 self-settles. The gate's `n` = self-settles + weighted seeds, reported per lane on the CALIBRATION tab.
- **Shrinkage:** bins use add-β smoothing (per-domain default) so a 2-sample bin never reads 0-or-1 — with 20 samples across 10 bins raw positive-rates are noise; β keeps early `p_cal` honest and keeps the ECE-based freeze from flapping.
- Kills I2: the p=0.95 claim maps through a bucket whose positive-rate is far lower — the edge dies before sizing.

### 8.1 Forward-Only Edge Policy & Sample-Floor Gate (Adopted for `M3` / `M5`)

> Numbering note: §8 previously had no numbered subsections, so this first normative subsection is numbered **§8.1** (the addendum's working draft called it §8.6).

- **Purpose:** Prevent premature live sizing or lane freezing on noisy small samples by gating on strictly forward-settled outcomes.
- **Forward-only accounting (`I9`):**
  - Edge Policy metrics count **only** trades settled strictly after placement (`settle_ts > placed_at`). Backtests and historical backfills seed priors (`PriorFor`) only and never waive Edge Policy floors.
- **Strict sample floors:**
  - `< 5` forward-settled trades in a `(domain, series, side, edge_bucket)` slice: emit **no** Edge Policy rule (`policy_state = "insufficient_sample"`).
  - `< 10` forward-settled trades overall for a strategy/lane: emit **no** positive edge verdict and cap allocation at paper/probation tier.
- **Gate integration (`Decide()`):**
  - Once `n >= 5` in a slice with negative realized ROI or worse Brier score than entry price, mark slice `frozen` until a re-qualification review passes or new forward samples restore positive edge.
  - Track `capital_weighted_roi` (capital-weighted `sum(pnl)/sum(capital)`) and Brier delta vs. entry price per slice, surfaced in the `MEMORY` and calibration views.

## 9. Sizing & economics

Buying YES at price \(P\) with calibrated \(p\): value per contract \(EV = p - P\). Half-Kelly fraction of bankroll:

\[ f = \frac{1}{2}\cdot\frac{p - P}{1 - P}, \qquad \text{size} = \min\left(\lfloor f \cdot \text{equity} / P \rfloor,\; \text{market cap} - \text{held}\right) \]

BUY NO is symmetric on \(1-P\). Fees are subtracted **before** the edge gate, not after, using the per-fill formula below (gate 5). v1 made its biggest bets on its least calibrated reads at flat size — this is the explicit fix: **edge magnitude no longer drives size; calibration-adjusted edge does, capped by bankroll.**

**Fee policy (per-fill, per-side):** fees are computed **per fill** as `round up(M · 0.07 · C · P · (1−P))` to **centicents ($0.0001)** for direct members. The **taker** multiplier is `M=1` (0.07) on essentially all series. The **maker** multiplier **defaults to 0 — most series charge makers nothing**; a specific list of series charges makers `0.0175·C·P·(1−P)` (NFL/NBA/NHL games, Fed/CPI/payrolls/GDP prints) and some combos at `0.035` — those are **maker-side rates on that list, not reduced taker multipliers** (takers still pay 0.07 there). The only "rebate" Kalshi documents is the rounding-overpayment refund. Gate 5 is safe either way (worst-case taker, `M=1`, whole-fill basis — per-contract cent-ceiling would overstate fees on multi-contract orders); **lifecycle P/L must model maker fee = 0 on most series and 0.0175/0.035 on the maker-fee list** — never "makers pay on most series". The formula is **validated at boot against recorded fills** (`taker_fees_dollars`/`maker_fees_dollars`, §12.6) — a mismatch raises a loud banner — and **fitted once at the M6 canary**, the first real fills; paper-first never leaves gate 5 un-calibrated, because until the fit exists the gate uses the documented formula conservatively (full multiplier, taker side). Actual fill fees drive lifecycle P/L.

**Fee-fit sequencing (paper-first, I8):** the fit runs on the **first real fills of a 1-contract canary order** at M6 — never before; until then gate 5 uses the documented formula conservatively (full multiplier, taker side), and the boot check **only flags** a mismatch (it cannot fit before fills exist). Demo is used as the fit source only if demo's **published fee schedule** is confirmed identical to prod at boot (§12.6 compares schedules, not fills); otherwise the canary is the fit source (G18).

## 10. Research stack (`research/research.go`)

- Researcher → communicator → verifier, all **structured JSON output** (schema-constrained), every poll tagged with a fresh `ResearchPassID`.
- Context assembler: one `buildContext(market, book, feeds, memory?)` that injects weather, sports injuries/scores, econ calendar, FX into the researcher prompt — **plus memory-plane analogs** (§15.5): "five similar settled markets with outcomes" for the domain — **plus any operator/copilot-injected facts** (§17.4) that are point-in-time valid at research time. All injected context is recorded on the bus.
- Model routing: primary model → free-model ladder with per-model cooldowns (worked in v1 — keep).
- Deterministic rule parser for arithmetic-certain markets stays (free money, zero LLM risk).
- **Underwriter v2:** status-aware input (real `close_time`/`status` from exchange — v1 fed it `now+2h` guesses, causing "market concluded" misreads), veto taxonomy (`illiquid|thin_edge|status_misread|calibration_reject`), and an hourly **approved-placement** budget (default 5/hr) that survives restarts. Vetoes are metered as diagnostics (AGENTS/RATE LIMITS) and **never** consume the budget — I4 budgets trading, not vetoing. Fail-open on `--uw-timeout` leaves static caps + banner, with gate 3 (calibrated-or-silent) still the calibration backstop.

### 10.4 Pluggable Web-Search Feed Seam & Point-in-Time Caching

- **Provider routing (`internal/research/feeds.go`):**
  - Route `FeedRegistry` by `FeedSpec.Kind` prefix: `kalshi.*` -> `KalshiFeedClient` (P3-governed Kalshi REST); `web.linkup` / `web.exa` / `web.tinyfish` -> optional `net/http` adapters (`CGO_ENABLED=0`, zero Kalshi governor token consumption).
  - Strictly disabled when the provider's API key env var is absent (zero startup error, zero fallback spam).
  - Provider isolation: each adapter runs under its own `§18.7` circuit breaker and emits `feed.stale` independently on outage or `> 2x interval_s` staleness.
- **Provider rules (`I7`, `I9`):**
  - `web.exa`: use `contents.maxAgeHours` (never deprecated `livecrawl`) and `contents.highlights`; prefer raw excerpts over synthesized answer APIs so the M2 `Verifier` controls evidence.
  - Pin all web-search observations to `source_tier: "news"` unless the source domain appears on an explicit `official` allowlist in config.
  - Emit `EvFeedObs` with fetched timestamp and source URL; store retrieved snapshots in `memory.db` for strict `I9` replay (never rely on third-party `publishedDate` filters alone for replay equivalence).
  - Render injected web excerpts in **both** `Context.Prompt` (`PromptHash`) and `Context.Fingerprint` per `AGENTS.md` Shared Feature & Prompt Parity.
- **`(entity, topic)` SQLite TTL cache:**
  - Cache web-search responses in `memory.db` keyed by `(entity_key, topic_hash)` with configurable TTL (`cache_ttl_s`, default `300`) so sibling tickers sharing a team, city, or macro event reuse one fetch.

### 10.5 Change-Gated Micro-Batching & Event-Level Sharing

- **Research gating:** Skip `Researcher -> Communicator -> Verifier` passes when `Context.Fingerprint` is unchanged and mid-price moved `< 2¢` (`--research-min-move-cents`, default `2`).
- **Event-level `Researcher` sharing:** For multi-strike events sharing an `event_ticker`, run `Researcher` **once** per `event_ticker` per pass and fan out lightweight probability/edge evaluation per strike.
- **LLM micro-batching:** Flush `5–10` changed same-domain markets inside a `500ms–2s` window (`--llm-batch-max`, `--llm-batch-wait-ms`), preserving per-ticker `ResearchReadPayload` audit records (`I7`) and unique `ResearchPassID`s.
- **Embedding micro-batching (`internal/embed`):** Flush on `max_batch=32` or `max_wait=250ms` (whichever hits first); skip re-embedding identical `(ticker, Context.Fingerprint)` tuples.

### 10.6 Research Request Batching & Bounded Fan-Out (v2.9, adopted)

Extends §10.5. The §10.5 change gate, `--llm-batch-max`, and `--llm-batch-wait-ms` remain the *selection* layer; §10.6 is the *transport* layer.

#### 10.6.1 Transport batching (normative)

- **Grouping prefers same-series / same-domain markets before packing mixed items**, keeping the shared context small (one series' rules + shared event facts) while mixed-series packing only fills leftover capacity.
- `research.Provider` gains an optional transport-batch contract; providers that do not implement it fall back to per-prompt `Complete` calls:

```go
type BatchProvider interface {
    CompleteBatch(ctx context.Context, prompts []string) ([]string, error)
}
```

- A batch is sent as **one** chat completion whose user message contains a JSON array of labelled contexts and demands `{"results":[{"id":..,"p_raw":..}]}`. Maximum **8** items per request (`--llm-batch-request-size`, range 1–16; 1 disables transport batching).
- **Per-item validation is mandatory.** Any id missing, duplicated, or out of `[0,1]` is retried **individually** through `Complete` before the pass may emit. A batch never degrades a single market's record.
- **Batch-parse circuit breaker (automatic, per provider):** 3 consecutive malformed batch parses / per-item validation failures degrade the provider's effective batch size to **1** for a **10-minute** cooldown and emit ONE `llm.batch.degraded` durable audit line (`provider`, `consecutive_failures`, `cooldown_s`, `batch_request_size`). After cooldown, one probe batch of size 2 tests recovery; success restores the configured size, failure re-arms the cooldown. No per-failure retry storm.
- **Provenance stays per-ticker:** `PromptHash` is the individual context hash (not the batch hash), `PassID` is unique per ticker, and exactly one `research.read` is emitted per ticker (I7). The batch id is recorded on the request event only.
- **Determinism / replay:** the full batch prompt is recorded byte-for-byte on `EvLLMBatch` (`llm.batch`) so replay reproduces the exact request without re-deriving grouping. `llm.batch` is the ONLY event carrying verbatim prompt bytes (JSONL hygiene).

#### 10.6.2 Bounded parallel fan-out (normative)

- **Concurrency is per provider** via `models.providers.<id>.max_inflight` (default **1**; `freeinference.org` = **1** single shared slot; multi-slot providers up to 4). `--llm-fanout` (default **4**, max 8) is the outer bound; effective per-provider concurrency = `min(provider.max_inflight, --llm-fanout)`.
- On a 1-slot provider, `--llm-fanout` gives no wall-clock speedup — calls serialize on the provider (transport batching is the throughput lever).
- Communicator and Verifier calls for the strikes of one series group run concurrently up to the provider cap. Fan-out is per series group; a group's results are joined before the next group starts. Every fanned-out call keeps its own correlation id and emits its own events; a failure in one strike never suppresses another strike's events.
- **Explicitly rejected:** merging Communicator + Verifier into one call, and provider-side `n>1` sampling (multiple samples of one prompt, not multiple prompts).

## 11. Lifecycle (`risk/risk.go` state machine)

Every fill opens a `Position` with three exit paths, plus settle:
- **Take profit:** bid ≥ entry + max(2¢, fees) → GTC sell. No more hold-to-settlement.
- **Adverse stop:** mark ≤ entry − 5¢ → exit / block re-entry (I6).
- **Dead money:** edge gone AND > 24h to close → sell into any liquidity **subject to `DecideExit` E2/E3** (§6.1 — the E3 loss floor turns an un-executable dump into a limit order at the floor) (kills MLB-2027-type capital).

Every lifecycle transition (open, add, exit reason, settle) is emitted to the bus so memory records the full trade path per market. All exits run through the fixed `DecideExit` gate chain (§6.1) — **a pull is as gated as a buy**.

## 12. Exchange contract (`exchange/client.go`) — normative

Ground truth is the live API: `https://docs.kalshi.com` (verified 2026-12-14). The client implements exactly this; anything not listed must be verified against a live snapshot or the OpenAPI before use. v1's `settled_amount` lesson is encoded in §12.6: **no field is assumed — every field the engine reads is asserted present at boot.**

### 12.1 Hosts

| Env | REST base (paths under `/trade-api/v2`) | WebSocket |
|---|---|---|
| prod | **`https://external-api.kalshi.com`** (recommended; legacy `https://api.elections.kalshi.com` still works) | **`wss://external-api-ws.kalshi.com/trade-api/ws/v2`** |
| demo | **`https://external-api.demo.kalshi.co`** (legacy `https://demo-api.kalshi.co` still works) | **`wss://external-api-ws.demo.kalshi.co/trade-api/ws/v2`** |

**Dedicated user hosts** (lower latency for the fill/order plane — §18.6 fill authority): the user hosts serve **`fill` and `user_orders` only** — per the docs, subscribing to any other channel on a user host returns error 8 (`Unknown channel name`). `market_positions`, `communications`, `order_group_updates`, and the public channels stay on the **market-data** connection. Same auth/signing as §12.2; the exact WS path is verified at boot by a **handshake + subscribe probe** (`endpoint_costs` is a REST token-cost list and cannot verify a WS path). The user host connection is separate from the market-data (`orderbook_delta`) connection — §12.7's "one authenticated connection" refers to the market-data plane.

The demo REST prefix is validated at boot (§12.6) — never assume prod and demo shapes are identical.

### 12.2 Authentication & signing

- Keys are asymmetric. Every request (and the WS handshake) carries `KALSHI-ACCESS-KEY` (key id), `KALSHI-ACCESS-TIMESTAMP` (unix ms), `KALSHI-ACCESS-SIGNATURE`.
- Pre-sign text: `{timestamp_ms}{METHOD}{path_without_query}` — **strip `?…` before signing**. Sign base64: **Ed25519 (PKCS#8, recommended)** signs the text directly; **RSA-PSS SHA-256** is the fallback. Key type is detected from the parsed key, never from the PEM header.
- Clock tolerance is ±30 s → NTP-synced clock, and a 401 `header_timestamp_expired` means re-sync, not retry.
- WS handshake signs `{ts}GET/trade-api/ws/v2`.

### 12.3 Rate limits — token buckets, not req/s

- Two independent token buckets: **Read** and **Write** (the docs put REST + **FIX** on these buckets; whether WS commands draw tokens is unverified and added to the §12.6 boot-verification list). Most requests cost 10 tokens; sustained rate = tier budget ÷ cost. **Authoritative cost list: `GET /account/endpoint_costs`** — fetched at boot and used to build the client's cost table (schedule against tokens, not requests). Read/Write are the main buckets, but **other dedicated buckets exist**: balance, intra-account transfers, and perps each have their own limits (§12.4 balance row) — the governor models **every bucket the engine touches**, not just Read/Write.
- Tiers (read/write tokens per second): Basic 200/100 · Advanced 300/300 · Expert 600/600 · Premier 1200/1200 · Paragon 2400/2400 · Prime 4800/4800 · Prestige 12000/9600.
- Burst: buckets hold 3 s of budget (Basic/Advanced Read and Write above Basic) or 1 s (Basic Write, high-tier Read). Idle time banks up to capacity: Basic ≈ 60 reads / 10 writes per burst, then the refill rate.
- Responses carry `X-RateLimit-Limit / -Remaining / -Reset / -Cost` → update the in-client ledger per bucket (feeds the RATE LIMITS tab). A 429 is `{"error":{"code":"too_many_requests","message":"too many requests"}}` with **no `Retry-After`** → exponential backoff + jitter; no cooldown penalty beyond the bucket.
- **Batch = per-item cost** (25 creates = 250 tokens; batch **cancel = 2/item**, not the default 10) and the whole batch must fit the bucket at once **or be split** — on Basic Write (100 tokens, 1 s cap) a 25-order batch can never fit at once, so `cost > capacity ⇒ split or defer`, never half-apply; a partially-successful batch is reconciled per item (each event-order is independent).
- **`/account/endpoint_costs` response shape (docs: List Non-Default Endpoint Costs):** `{"default_cost": N, "endpoint_costs": [{"method","path","cost"}]}`. `default_cost` is the engine's fallback for endpoints not enumerated (§12.4's documented 10 applies only if the response omits it); a response missing **both** keys is a boot **hard-fail** — never an empty/silent cost table (B2).
- All token acquisition routes through the governor (§12.10) — subsystems never touch the buckets directly.

### 12.4 Endpoint map (all under `/trade-api/v2`)

| Purpose | Call | Cost (default) |
|---|---|---|
| List/search markets | `GET /markets` | 10 |
| Market detail + status | `GET /markets/{ticker}` | 10 |
| Order books (batch / single) | `GET /markets/orderbooks` · `GET /markets/{ticker}/orderbook` | 10 |
| Balance | `GET /portfolio/balance` | **dedicated bucket, not the shared Read bucket** — 1/s (Basic/Advanced), 5/s (higher tiers), no burst; engine polls it on its own schedule, governor-classed P2, never on the Read/Write path |
| Positions (market-level) | `GET /portfolio/positions` | 10 |
| Orders list | `GET /portfolio/orders` | 10 |
| Single order | `GET /portfolio/orders/{order_id}` | 2 |
| Fills | `GET /portfolio/fills` | 10 |
| Settlements | `GET /portfolio/settlements` | 10 |
| **Create order (V2)** | `POST /portfolio/events/orders` | 10 |
| **Batch create (V2)** | `POST /portfolio/events/orders/batched` | 10/order |
| **Cancel / amend / decrease (V2)** | event-order family under `/portfolio/events/orders` — exact paths confirmed from `endpoint_costs`/OpenAPI at build | verify at boot |
| Endpoint costs | `GET /account/endpoint_costs` | 10 |

**Legacy `/portfolio/orders` mutation endpoints return `410 Gone` (`deprecated_v1_order_endpoint`) — the client must never call them.**

### 12.5 Order semantics (V2)

- Create returns **201 = accepted, not filled** — check `remaining_count`; track state via `GET /portfolio/orders/{order_id}` (2 tokens) or the `user_orders` WS channel (async: the write response is the only immediate result).
- **Side means the YES leg only:** `bid` = **buy YES**, `ask` = **sell YES**. Buying NO is an `ask` order at `1 − no_price`. As written in the Create Order V2 docs — an implementer must not map "ask" to a NO buy.
- **Required fields:** `time_in_force` and `self_trade_prevention_type` are mandatory on every order; `reduce_only` is valid **only** with IOC (directly relevant to §11 exits — a reduce-only IOC for position unwinds, never a plain GTC).
- Prices are **fixed-point dollar strings** (e.g. `"0.5000"`).
- **Price grids are market-specific (§12.5 review):** tiers include sub-penny
  grids (`centi_cent`, `deci_cent`, `tapered_deci_cent`, …). `Market` carries
  `price_ranges` / `price_level_structure`; the write plane must step/size
  orders on the market's own grid and surface `400 invalid_price` — never
  hardcode $0.01/2¢/5¢ increments. Echo `exchange_index` on every order so
  Write budgets are billed to the correct shard (§2.6).
- **V2 response shapes (checked live 2026-12-15):** `POST /portfolio/events/orders`
  returns `order_id`, `remaining_count`, and `fill_count` at the **top level**
  (not under an `order` object); `GET /portfolio/orders/{order_id}` wraps the
  order with `remaining_count_fp`, `outcome_side`, `book_side`. Decoders must
  match both — never assume one shape (§12.6 asserts field presence at boot).
- **`GET /markets/orderbooks` must use `explode: true`** (`?tickers=A&tickers=B`);
  CSV (`?tickers=A,B`) is treated as one non-existent ticker and returns `200`
  with empty arrays — a silent empty-book failure (§12.9 REST fallback).
- **Outcome-unknown protocol (I1-class):** a 408, 5xx, or dropped connection after submit does **not** prove the order failed — **never blindly resubmit**. Confirm via `user_orders` WS / `GET /portfolio/orders/{order_id}` first; only resubmit when the order provably never reached the book. Duplicated orders from blind retries are the same class of state lie as v1's stacked fills.

### 12.6 Boot-time response contract validation

- One snapshot fetch per endpoint group at boot; **assert every field the engine reads** — markets shape, positions (market ticker/count/exposure), fills, settlement revenue, balance, create-order `remaining_count`, sample rate-limit headers. Missing/renamed field → hard fail naming the field path and expected type; never silent-zero (v1 `amt=0`). Also verify at boot: the exact `endpoint_costs` for `GET /markets/orderbooks` (flat vs per-item — §19 M1 G24), whether WS commands draw tokens from the REST+**FIX** buckets, and the user-ws channel allow-list (`fill`/`user_orders` only, §12.1).
- Unknown fields are tolerated by decoders; the required-field list lives in one explicit place.
- **Empty-group policy (B3):** a fresh demo account has empty `market_positions`/`settlements`/`orders`, so `[0]`-field asserts cannot pass there. Such checks are **deferred** (array presence still asserted, listed in the boot report) and resume automatically at a later boot once the group is non-empty — never hard-fail an otherwise-valid fresh account, but never report an unchecked field as checked.

### 12.7 WebSocket

- One authenticated connection; subscribe: `{"id":1,"cmd":"subscribe","params":{"channels":[…],"market_tickers":[…]}}`.
- Channels — private: `orderbook_delta`, `fill`, `market_positions`, `user_orders`, `communications`, `order_group_updates`; public (auth'd session, no extra check): `ticker`, `trade`, `market_lifecycle_v2`, `multivariate_market_lifecycle`, `cover_market_lifecycle`.
- `orderbook_delta`: `orderbook_snapshot` first (apply as replacement), then incremental deltas; `seq` counts per subscription; exchange `clock` orders updates across connections; `update_subscription` (`add_markets` / `delete_markets` / `get_snapshot`) reconfigures live.
- Reconnect: exponential backoff + jitter → resubscribe all channels → **re-apply snapshots before trusting deltas**; every transition emits `ws.state` (RATE LIMITS + AGENTS tabs).
- WS streaming is the governor's pressure-release valve: subscribed book data costs **zero** REST tokens. The hot set (§12.9) exists precisely to keep the highest-value book traffic off the token budget; REST book polling is the fallback that the governor throttles first.

### 12.8 Telemetry

Every call publishes a `ratelimit` event: bucket, tokens available/capacity, refill, cost, endpoint, status code, backoff ms. Every WS transition publishes `ws.state`. Every governor throttle decision publishes `governor.decision` (§12.10). No call is silent — the RATE LIMITS tab renders this (§13).

### 12.9 Book streaming & buffering pipeline (`exchange` hub → consumers) — normative

The book hub is the engine's heart rate: every gate-4 check, every lifecycle mark, the BOOKS tab, and the memory plane's book path all read from it. Its contract is explicit because "books that lie" is the most expensive silent failure a trading engine can have.

**Pipeline stages**

```
WS frames ──▶ raw channel (bounded 4096) ──▶ applier ──▶ per-market Book store
                 (drop+resnapshot            (seq-ordered,       │
                  on overflow)                gap-detecting)      ├─▶ Latest           — gates 4/5/7, lifecycle, BOOKS
                                                                  ├─▶ BookUpdate events — TUI/AGENTS only (not audited)
                                                                  └─▶ sampler (≥1/15 s + significant moves
                                                                        + forced on Decide/DecideExit)
                                                                        └─▶ book.record — audit + memory, verbatim (I7/replay)
```

1. **Raw ingest channel:** bounded (default 4096 frames). The WS read loop **never blocks** on processing and never applies frames inline. On overflow: drop the queued frames, mark affected markets dirty, immediately request `get_snapshot` for them — a gap is repaired by replacement, never by guessing. Dropped-frame counts are telemetry (§12.8), never silent.
2. **Applier — consistency rules:**
   - A snapshot **replaces** that market's state entirely.
   - Clocks are **not** a discard criterion: the exchange's `clock` legitimately decreases during exchange maintenance and in conflated mode (`update_interval_ms` 100/1000), and clock values skip normally — the docs explicitly say *do not discard on lower clock*. Apply updates in arrival order and reconcile by **`seq`**.
   - **Gap detection is `seq`-based**, not clock-based: a missing `seq` step for that subscription (or a delta arriving before its snapshot) marks the market dirty → `get_snapshot` repair. **A delta for a price level never seen is NOT a gap** — a new resting order legitimately creates a new level; only a seq discontinuity or unknown-snapshot warrants resnapshot. **Never patch a book across a real seq gap; a torn book must be impossible to publish** — the store only ever exposes internally consistent states.
3. **Conflation coalescer (150 ms per market, `--book-conflate-ms`):** collapses bursts of deltas into at most one published `BookUpdate` per market per window, always carrying the *latest fully-applied* state + its monotonic `seq`. Consumers never observe intermediate states of a burst — only consistent, ordered states. Intermediate states are still visible to the applier's internal store (used for depth accounting) but not fanned out.
4. **Two consumption modes (backpressure policy):**
   - **`Latest(ticker)`** — pull semantics: pipeline (gate 4), lifecycle marks, BOOKS tab read the store's latest consistent book directly. **No unbounded per-consumer queues exist**; a slow consumer cannot back up the stream, it just sees newer data next time it reads.
   - **Bus `BookUpdate` events — observability only (not audited):** emitted at the conflation cadence for the TUI/AGENTS tabs. The audit writer does **no** sampling or persistence of `book.update`; the record is `book.record` (next bullet). This removes the old two-sampler design: exactly one mechanism records books.
   - **Book recording is hub-owned (normative, I7-exact by construction):** the **sampler lives inside the book hub** — not in memory, not in the audit writer — and emits **one `book.record` event per market** on a single schedule (≥1/15 s per market + significant moves ≥ `--book-record-move-cents` 2¢). **Both** the audit writer and the memory plane persist that exact event **verbatim**, so memory's book rows and the audit's book lines are the same bytes: rebuild-memory-from-audit (I7) holds **by construction**, not by two samplers coincidentally agreeing. `Latest(ticker)` remains the gate/lifecycle view; `book.record` is the record. Audit-volume math at that policy: hot set 500 × 4/min + significant moves ≈ ≤ 40 book events/s worst case ≈ ~3.5M lines/day ≈ ~1 GB/day at ~300 B/line — within the §18.6 retention budget; a raw per-conflation fan-out (500 × ~6.7/s ≈ 3.3k events/s ≈ ~86 GB/day) would not be, which is why the single hub sampler is normative (F17/R1). **Evaluation-time capture (I3/replay — capture-and-return, atomic):** each `Decide`/`DecideExit` evaluation calls the hub's `CaptureBook(ticker)`, which takes an **immutable `Book` snapshot atomically** — that same value is (a) emitted as a forced `book.record` (same `correlation_id` as the decision) and (b) **returned as the `b` passed into the gate chain**. Capture-and-return, never emit-then-read: no applier delta can slip between the recorded book and the consumed book (replay remains exact — a testable assertion: recorded `book.record` payload == decision input `b`, byte-for-byte). `DecisionPayload` carries the record's `BookSeq`. **Cadence & volume (pinned):** `Decide` evaluations are bounded by the research poll cadence (P3 — per candidate, never per frame). `DecideExit` evaluations run **once per coalesced `BookUpdate`** per open position / resting order — never per raw delta frame (§11). Forced-capture volume therefore adds at most `(research candidates/s) + (open positions + resting orders) × (1 ÷ --book-conflate-ms)` — worst case ≈ 130 forced events/s at 20 open+resting in a burst (roughly doubling the periodic stream at peak), far lower in steady state since lifecycle marks only fire on actual book moves; it is the hard upper bound in the §18.6 retention budget, not the average.
5. **Staleness (ties to gate 4):** every `Book` carries `At` (exchange ts) and local receive time; the hub exposes `Age(ticker)`. Default stale threshold **5 s** (`--book-stale-ms`); stale books are flagged, and **gate 4 treats stale as unsane → SKIP** — the engine would rather place nothing than trade a book it can't see. Stale-count renders in BOOKS/OVERVIEW.
6. **Subscription set management:** the hot set is bounded (default 500 markets): schema-narrowed targets + markets with resting orders + open positions, maintained via `add_markets`/`delete_markets`. **`update_interval_ms` is fixed for the life of an `orderbook_delta` subscription (one per connection)** — per-market-class cadence is not possible on a single connection; §12.7 keeps one market-data connection, so all hot-set markets share that subscription's fixed interval (per-class intervals would require extra connections and are not the default). **The engine subscribes at `--book-update-ms` = 100 ms** (0/100/1000 are valid; 100 is the natural fit for the 150 ms coalescer and pins the regime that applies: conflated-mode clock behavior, crossed-book tolerance, and gate 4's "≥2 conflations" = `2 × --book-update-ms` = 200 ms). The value is fixed at subscribe time; it cannot change mid-connection. Off-boarded markets fall back to sweep-cadence REST. Every membership change is an event (AGENTS tab shows the hot set size). Under governor pressure (§12.10) the hot set itself is a throttle lever — it shrinks before the REST poll does, because WS resubscription is free in tokens.
7. **REST fallback (WS down, §18.7):** batch-poll `GET /markets/orderbooks` for the hot set as a **governor-classed consumer** (P1, §12.10) — its cadence is the governor's second throttle lever, stamped with the same `At`/staleness rules so gates behave identically regardless of transport.
8. **Telemetry (all to the bus, rendered in RATE LIMITS + BOOKS):** frames/s in, conflation ratio, dropped-frame count, resnapshot count, gap-repair count, stale-market count, hot-set size, `Latest` read latency (p99).

**Acceptance tests (M1):**
1. **Load soak:** replay ≥10k deltas/s across ≥500 markets for 60 s → memory bounded, zero torn books published, conflation ratio and drop counts reported, decision plane only ever saw consistent states (asserted by a checker consumer).
2. **Gap injection:** drop/duplicate/reorder delta frames → books repaired via snapshot; a checker consumer never observed a mid-gap state.
3. **WS kill mid-burst:** kill the WS during a delta burst → REST fallback serves books marked with correct `At`; after reconnect + resnapshot, hub state equals REST truth for the hot set (exact compare).
4. **Staleness:** freeze the feed on one market → after 5 s it is flagged stale and `Decide` gate 4 SKIPs it with reason `book_stale`.

### 12.10 Token budget governor — arbitration & scaling (normative)

Every API call in the engine competes for the same Read/Write buckets. Left unarbitrated, the hungriest loop wins and the most important call loses — **starved tokens equal choking the engine out**. The governor is the single owner of both buckets (§12.3): all subsystems acquire tokens through it, none touch the buckets directly, and its job is to keep survival traffic alive while scaling the scanner up and down against measured consumption.

**Priority classes (static, hard-coded — not configurable, so no config mistake can starve survival):**

| Class | Traffic | Guarantee |
|---|---|---|
| **P0 — survival** | boot reconcile, pre-placement position refresh (I1), order create/cancel/amend, fill/settlement reads | reserved share of each bucket, **never throttled**; if P0 demand alone exceeds the bucket, the engine is over-provisioned → lock trading + banner (I11) |
| **P1 — books** | REST orderbook fallback polls, snapshot repairs (§12.9) | reserved share; degraded last among non-survival |
| **P2 — scan** | board sweeper walks, market/status refreshes | scaled by governor (primary throttle surface) |
| **P3 — research & feeds** | feed observations that need REST (most context feeds are non-Kalshi and free) | scaled; first to pause |
| **P4 — opportunistic** | ad-hoc detail fetches, TUI-driven lookups, **copilot read-only exchange calls** + copilot discretionary | only with surplus headroom |

WS-subscribed book data costs zero REST tokens — the governor's standing policy is **prefer WS, throttle REST**: the hot set (§12.9) is the first pressure release, REST polling the second.

**Measurement (sliding windows):** the governor tracks, per class: tokens consumed and calls made over 1 s, 60 s, and 15 min sliding windows (the 60 s mean is the control signal; the 1 s window guards burst admission; the 15 min window informs the RATE LIMITS trend). It also tracks projected steady-state demand per class at current cadences — i.e., *what the scanner wants to spend* vs *what the tier allows* — because the difference is the throttle signal, not the instantaneous spend.

**Admission rule:** a call is admitted iff (a) its class's reserved share for that bucket is unspent, or (b) projected headroom ≥ cost after admission. P0 bypasses (a) — it draws from the reserve first, then the shared pool. Calls that would dip below the reserve are **deferred** (never dropped for P0–P2; P3/P4 may be dropped with a counted event).

**Scaling policy (throttle up/down — the scanner as a controlled plant):**

- **Controlled levers** (in degradation order — free levers first):
  1. Research poll cadence & feed refresh (P3) — pause entirely at choke.
  2. Sweep cadence: 60 s → 120 s → 300 s → sweep paused.
  3. Book recording rate (memory plane) and non-hot detail fetches (P4).
  4. Hot-set size (§12.9): shrink toward the protected core (resting orders + open positions) — WS re-subscription costs no tokens, so this is cheap relief.
  5. REST fallback poll cadence (P1) — last non-survival lever, because it directly trades book freshness.
- **Choke levels** (based on the 60 s sliding mean of *available* tokens vs the tier refill, hysteresis-protected):

| Level | Trigger (60 s mean) | Effect |
|---|---|---|
| 0 NOMINAL | headroom ≥ 30% | full cadences |
| 1 ECONOMY | headroom 15–30% | P3 cadences ×0.5, P4 paused |
| 2 CONSTRAINED | headroom 5–15% | P3 paused, sweep ×0.5, hot set shrinks to core |
| 3 CHOKE | headroom < 5% | sweep paused, REST fallback minimal (stale books expected → gate 4 SKIPs), research publish-only; P0+P1 reserve only |
| 4 STARVED | P0 demand alone approaches bucket capacity | lock trading + banner: the engine is over-provisioned for its tier — no scanner tuning can fix it (I11) |

- **Throttle-up (recovery):** levels release only after the trigger condition holds for two consecutive evaluation windows (default 30 s each) — hysteresis prevents flap. Cadences scale back in the reverse order of degradation, each step ≥ one window apart, so the scanner ramps up smoothly instead of oscillating.
- **Every level transition publishes a `governor.decision` event** (level, trigger headroom, levers changed, per-class 60 s means) and renders in RATE LIMITS: the operator sees the choke coming in the trend before it bites (§13).

**Write bucket:** order traffic is P0-only. The hourly placement budget (§10, I4) and batch sizing (§12.3) are checked against the Write bucket before submission; a batch that doesn't fit is split or deferred, never half-submitted.

**Acceptance tests (M1, governor):**
1. **Squeeze ladder:** with a synthetic Read budget stepped down 100% → 50% → 20% → 5%, assert the levers degrade in the specified order, P0 admissions never fail, and every transition emitted `governor.decision`.
2. **Starvation probe:** drive P0 demand to the bucket capacity → engine locks with the STARVED banner rather than admitting under-reserved survival traffic.
3. **Hysteresis:** oscillate headroom around a threshold → level changes at most once per release window; no flapping.
4. **Recovery ramp:** restore full budget → cadences return to NOMINAL through ordered steps within bounded time, with all transitions evented.

## 13. Operator console — multitab TUI (`tui/tui.go`, lipgloss)

The operator console is a first-class deliverable, not a pretty logging afterthought. It renders the *live state of every plane* in one screen and is the human's window into all agent communications.

**Principles**
- Pure view: the TUI only reads (event bus + risk ledger + bank snapshot + memory stats + copilot session); it never mutates state and is never on the write path. A TUI crash must not stop the engine.
- Same data, same labels as the audit stream: every row shown carries `run_id` / `correlation_id`, so what you see on screen is exactly what is logged.
- Styled with **lipgloss**: rounded borders, accent-colored tab bar, per-agent colors, semantic status colors, word wrap, sticky headers, mouse-wheel + keyboard scrolling.
- Redraw: 500 ms tick + event-driven invalidation (only dirty tabs re-render). Resize-safe: SIGWINCH debounce (~200 ms) + implausible-geometry guard (v1's TUI resize bugs are the cautionary tale; see `SPEC.md` §7.9).
- Non-TTY: auto-disable; JSONL + stderr remain the interface (headless/systemd runs). The copilot stays reachable headless via `--ask` and the socket (§17.5).
- `q` quits the TUI only (engine keeps running); in live mode quitting still requires confirmation ("Trading stays live until you stop the process — quit TUI only? [y]es/[n]o").

**Tabs (Tab cycles; `1`–`9` select tabs 1–9, `0` = HELP, `=`/`+` selects tab 10 — CONSOLE, the copilot surface)**

| # | Tab | Contents (live) |
|---|---|---|
| 1 | **OVERVIEW** | equity, balance, portfolio value; exposure used / day cap (bar); risk-lock status + reason; per-lane calibration coverage; underwriter budget used this hour; open / filled / settled / pulled counts; P/L (realized, unrealized, fees); governor choke level badge (§12.10); uptime, run_id, UTC clock, dry-run badge |
| 2 | **RATE LIMITS** | Read/Write token-bucket bars (tokens available / capacity, refill rate, burst headroom — §12.3); **governor panel (§12.10): choke level, per-class (P0–P4) 60 s mean spend vs reserved share, sliding-window trend sparklines, current lever positions (sweep cadence, hot-set size, REST poll cadence), last governor.decision**; instant + 1m avg req/s; per-endpoint cost + counter table (from `/account/endpoint_costs`); 429 + backoff events; WS connection state (connected/reconnecting, next retry, backoff multiplier); book-hub telemetry (frames/s, conflation ratio, drops, resnapshots, stale markets — §12.9); quota headroom estimate |
| 3 | **AGENTS** | *all agent communications* in per-agent panes: RESEARCH (context → prompts → raw reads), VERIFIER (level/conf), COMMUNICATOR (probability JSON), UNDERWRITER (verdicts incl. veto taxonomy + reason), EXECUTOR (gate-by-gate decisions, skips with reasons), SWEEPER (pass progress, class counts), SETTLE (outcomes), FEEDS (observations), EMBEDDER (captures + inferences), COPILOT (requests/actions/audit trail), GOVERNOR (throttle decisions). Color-per-agent, newest-first, filterable by correlation_id |
| 4 | **BANK** | live ledger: balance, portfolio value, equity, session-start anchor, realized/unrealized P/L, fees; positions table (ticker, side, count, entry, mark, P/L); warnings when equity < threshold |
| 5 | **BOOKS** | live orderbooks: ticker, yes_bid / yes_ask, no_bid / no_ask, spread, depth, mid, schema class, freshness age; sortable (spread, depth, class) and filterable (/ [filter]); stale books flagged; hot-set membership + book-hub health (drops, resnapshots, gap repairs) visible at top |
| 6 | **TRADES** | orders + fills + settlements in one live feed: time, ticker, side, size, price, status, entry edge, p_cal, exit reason (take-profit / adverse stop / dead-money / settle); per-trade P/L; rejected orders with exchange error |
| 7 | **CALIBRATION** | per-lane (source·domain·category) Brier score, ECE, sample counts, bin table (predicted vs observed rate), freeze/unfreeze state, memory-seeded priors — the evidence behind every "calibrated or silent" decision |
| 8 | **MEMORY** | memory-plane stats: records / facts / vectors by domain, labeled coverage (%), tie-out status, recent captures & label events; jump to analog inspection for any settled market |
| 9 | **AUDIT** | live tail of the JSONL audit stream; filter by agent / correlation_id / severity; jump-to-line via search |
| 10 | **CONSOLE** | operator chat with the copilot: input line, streaming answer, proposed actions with explicit confirm prompts; shows what was injected/steered and the audit trail for every copilot action (§17) |
| 0 | **HELP** | key bindings, tab map, flag reference |

**Key bindings**
- `Tab` cycles through all tabs · `1`–`9` select tabs 1–9 · `0` = HELP · `=`/`+` selects tab 10 (CONSOLE) · `↑↓`/`PageUp/PageDown`/mouse wheel: scroll · `/`: filter current tab · `r`: reset view · `F5`: force full refresh · `q`: quit TUI (engine keeps running; double-`q` in live mode = confirm)
- In CONSOLE: type to chat, `Enter` sends, `Esc` cancels a pending action, `Ctrl+C` clears the input line. Side-effecting actions (inject/directive) show a confirm prompt bound to `y`/`n` before anything is emitted.

**What each tab makes visible (and why it matters to the invariants)**
- RATE LIMITS → the governor panel makes token starvation visible as a *trend* before it becomes a choke (I11); book-hub telemetry makes "books that lie" impossible to miss.
- AGENTS → the full communication trail on one screen; the "underwriter froze trading" failure (I4) would be visible in real time as a wall of vetoes.
- BANK → honest equity P/L on screen, not cash-vs-cash confusion from v1's ledger bugs.
- TRADES → every placed/pulled order with its reason; the NOAKAMARA stack (I1) becomes visible the moment the first re-arm lands.
- CALIBRATION → the I2 freeze rule in action: lanes flip to research-only with the Brier evidence on screen.
- MEMORY → labeled coverage and tie-out health; inference quality is only as good as what memory has correctly recorded.
- CONSOLE → the copilot's whole trail: every request, answer, and side-effecting action is visible and confirmable in place (I10).

## 14. Audit, event bus & event schema (`audit/audit.go`)

- **Event bus** is the single source of agent communication. Every agent publishes one structured event; the bus fans out to (a) the JSONL writer, (b) the TUI, (c) the memory plane, (d) the copilot. One event, all consumers, identical semantics. **Delivery classes:** *lossy* (TUI/observers — drop-if-full, never block the bus) vs *durable* (memory plane, copilot trail — synchronous delivery, never dropped; the publisher blocks as backpressure). No event the memory/audit needs may ever be dropped (I7/I9). The JSONL write is **fsync-batched** (every N writes + on close, §18.6 crash-story); day files are the event's UTC day with a small handle cache (an out-of-order timestamp must not churn fds).
- `run_id` is **generated per boot** (random) — §14 says per process, and two concurrent runs must not share one or replay attribution corrupts.
- One append-only JSONL per UTC day: `audit/2026-12-14.jsonl`; every line carries `ts`, `run_id` (per process), `correlation_id` (threaded research → underwrite → order → fill → settle, and copilot request → action), agent, event type, ticker, payload.
- **Replay as a first-class consumer:** the JSONL parser is shared with the replay harness (I3, §19.1), so a recorded day is a test fixture — and the memory plane can be rebuilt from audit alone.

**Event schema (typed, versioned):**

```go
type EventType string
const (
    EvResearchRead    EventType = "research.read"
    EvVerifierVerdict EventType = "verifier.verdict"
    EvCommunicatorEst EventType = "communicator.estimate"
    EvUnderwritePlan  EventType = "underwrite.plan"
    EvDecision        EventType = "pipeline.decision"
    EvExitDecision    EventType = "pipeline.exit"    // §6.1 DecideExit outcome — ExitDecisionPayload
    EvOrderPlaced     EventType = "order.placed"
    EvFill            EventType = "fill"
    EvOrderCancelled  EventType = "order.cancelled"
    EvPositionOpened  EventType = "position.opened"
    EvPositionClosed  EventType = "position.closed"
    EvSettle          EventType = "settle"
    EvRateLimit       EventType = "ratelimit"
    EvGovernorDecision EventType = "governor.decision"
    EvWSState         EventType = "ws.state"
    EvBookUpdate      EventType = "book.update"
    EvBookRecord      EventType = "book.record"
    EvFeedObs         EventType = "feed.observation"
    EvKillSwitch      EventType = "system.kill_switch" // §18.5.1 emergency kill — durable audit event
    EvMemorySnapshot  EventType = "memory.snapshot"
    EvMemoryLabel     EventType = "memory.label"
    EvRiskLock        EventType = "risk.lock"
    EvCopilotRequest  EventType = "copilot.request"
    EvCopilotResponse EventType = "copilot.response"
    EvCopilotAction   EventType = "copilot.action"
    EvDirectivePropose EventType = "directive.propose"
    EvDirectiveAffirm  EventType = "directive.affirm"
    EvDirective       EventType = "directive"
    EvLLMBatch        EventType = "llm.batch"          // v2.9 §10.6.1 — durable; verbatim batch prompt bytes (I7)
    EvLLMBatchDegraded EventType = "llm.batch.degraded" // v2.9 §10.6.1 — durable; batch-parse breaker tripped
    EvEmbedJob        EventType = "embed.job"          // v2.9 §15.10 — durable; enqueue|supersede|done|failed
    EvEmbedRequest    EventType = "embed.request"      // v2.9 §15.10 — durable; batch ids/hashes/tokens only (no raw text)
    EvEmbedHeartbeat  EventType = "embed.heartbeat"    // v2.9 §15.10.3 — lossy observability only
    EvEmbedDegraded   EventType = "embed.degraded"     // v2.9 §15.10.2 — durable; once per outage window
    EvSimStarted      EventType = "sim.started"        // v2.10 §19.3 — isolated SimAuditDir only
    EvSimSummary      EventType = "sim.summary"        // v2.10 §19.3 — deterministic SimHash + totals
    EvSimBudgetReached EventType = "sim.budget_reached" // v2.10 §19.3 — paid-eval ceiling hit; further paid calls stop
)

type Event struct {
    V             int       `json:"v"`               // schema version (payload shapes versioned independently)
    TS            time.Time `json:"ts"`
    RunID         string    `json:"run_id"`
    CorrelationID string    `json:"correlation_id"`
    Agent         string    `json:"agent"`
    Type          EventType `json:"type"`
    Ticker        string    `json:"ticker,omitempty"`
    Payload       any       `json:"payload,omitempty"`
}
```

**Typed payloads** (each `json`-tagged; unknown payloads are tolerated — logged raw, never crash):

```go
type ResearchReadPayload struct { PassID, Model string; PRaw float64; PromptHash string; ContextFingerprint string }
type VerifierVerdictPayload struct { Level, Confidence float64; Model string }
type CommunicatorEstimatePayload struct { PassID string; Probability, Confidence float64; Note string }
type UnderwritePlanPayload struct { Approved bool; MaxContracts, MaxPrice, MinEdge float64; Veto string // taxonomy: illiquid|thin_edge|status_misread|calibration_reject|none
                                        Reason string }
type DecisionPayload struct { Action, Side string; Size, MaxPrice, EdgeNet float64; GateFail uint8; Reason string; BookSeq int64 } // BookSeq = the book.record the gate chain consumed (I3/replay); GateFail uint8 (gate N of the fixed order, §6)
type ExitDecisionPayload struct { Action, Reason string; BookSeq int64; GateFail string } // DecideExit outcome (E4 payload); same capture-and-return + correlation-id rule as Decide (I3/replay); GateFail string (gate E1..E5, §6.1) — uint8-vs-string split is deliberate
type OrderEventPayload struct { OrderID, Side, Status string; Price float64; Count float64; ExchangeError string }
type FillPayload struct { TradeID, OrderID string; Price, Count float64 }
type SettlePayload struct { Outcome string; Revenue, Fees, PnL float64 }
type RateLimitPayload struct { Bucket, Tokens, Refill, ReqPerSec float64; Endpoint string; StatusCode int; BackoffMS int64 }
type GovernorDecisionPayload struct { Bucket, FromLevel, ToLevel string; Headroom60s float64; LeversChanged []string; ClassMean60s map[string]float64 }
type WSStatePayload struct { State string; Markets int; BackoffMS int64 }
type BookUpdatePayload struct { Seq int64; YesBid, NoBid *float64; YesAsk, NoAsk, Mid, Spread, Depth float64; Stale bool; Source string } // source: ws|rest; YesBid/NoBid *float64 — nil = absent, never a 0¢ level (B4, I7 byte-for-byte)
```

```go
type FeedObservationPayload struct { FeedID, Key string; Value float64; Text string; Source string }
type MemoryLabelPayload struct { Ticker string; Outcome float64; LabelSource string; TiedOut bool }
type RiskLockPayload struct { Locked bool; Reason string; ExposureUsed float64 }
type CopilotRequestPayload struct { SessionID, Prompt, Channel string } // channel: tui|cli|socket
type CopilotResponsePayload struct { SessionID string; Answer string; Instruments []CopilotInstrument }
type CopilotActionPayload struct { SessionID, Kind, Target, Detail string; Affirmed bool } // kind: query|inject|directive
type DirectivePayload struct { Scope, Action string; Args map[string]any; RequestedBy string; Effective bool; RequestID string; Status string } // status: proposed|affirmed|expired (append-only, §17.5)
type LLMBatchPayload struct { BatchID string; IDs []string; PromptHash, Model string; Size int; Attempt int; Prompt string } // v2.9 §10.6.1 — Prompt is the ONLY verbatim full prompt bytes in JSONL (I7 replay)
type LLMBatchDegradedPayload struct { Provider string; ConsecutiveFailures int; CooldownS float64; BatchRequestSize int } // v2.9 §10.6.1 — effective size 1 during cooldown
type EmbedJobPayload struct { Phase string; JobID int64; Ticker, Fingerprint, TextHash, Model, VectorVersion, Status string; Attempts int; LastError string } // v2.9 §15.10 — phase: enqueue|supersede|done|failed
type EmbedRequestPayload struct { JobIDs []int64; TextHashes []string; TokenCount int; Model, VectorVersion string } // v2.9 §15.10 — never raw text (JSONL hygiene)
type EmbedHeartbeatPayload struct { QueueDepth int; OldestPendingAgeS, RequestsPerMin, TokensPerMin, P50MS, P95MS float64; Inflight int; LastSuccessTS time.Time; ErrorCount24h int; DroppedTotal int64; CircuitOpen bool } // v2.9 §15.10.3 — lossy, observability only
type EmbedDegradedPayload struct { Reason string; Since time.Time; QueueDepth int; OldestPendingAgeS float64; DroppedTotal int64 } // v2.9 §15.10.2 — once per outage window
type SimStartedPayload struct { Mode, SourceDir, SnapshotSHA256 string; Speed, BudgetUSD float64; DemoOnly bool } // v2.10 §19.3 — emitted only into isolated SimAuditDir
type SimSummaryPayload struct { SimHash string; EventsReplayed, Buys, Fills int; SimPnLUSD, SimFeesUSD, BudgetSpentUSD float64 } // v2.10 §19.3 — deterministic SimHash + totals
type SimBudgetReachedPayload struct { BudgetUSD, SpentUSD float64; EventsReplayed int } // v2.10 §19.3 — emitted once on ceiling breach; further paid calls stop
```

`book.record` (EvBookRecord) reuses `BookUpdatePayload` with a `{sampler: periodic|forced, correlation_id}` envelope; the linkage from a decision to its consumed book lives **only** in `DecisionPayload.BookSeq` (I3). Note: exchange `seq` is **per-subscription and resets on reconnect/resubscribe**, so it is not a day-unique key — replay resolves a decision's book by `correlation_id` and uses `BookSeq` purely as a cross-check (§19.1). `directive.propose` / `directive.affirm` carry `DirectivePayload`, whose `request_id`/`status` fields thread a proposal across TUI, socket, and `--confirm` (§17.5).

**v2.10 sim events (`sim.started`, `sim.summary`, `sim.budget_reached`):** emitted only into an isolated `SimAuditDir` (JSONL day file by event UTC timestamp) — **never** into the source soak `AuditDir`; `DemoOnly` is always `true`. `sim.budget_reached` fires once when cumulative paid-eval spend reaches `BudgetUSD` (default 0.50) and stops all further paid calls; offline sims never call paid evaluation. Snapshot/sim provenance (`SnapshotSHA256` = SHA-256 of the source audit JSONL bytes) binds each run to its source tape (§19.2–§19.4).

**Example line (`audit/2026-12-14.jsonl`):**

```json
{"v":1,"ts":"2026-12-14T02:36:00.000Z","run_id":"r-9f2c1","correlation_id":"c-77aa","agent":"research","type":"research.read","ticker":"KXNFL…NOAKAMARA41-12","payload":{"pass_id":"p-441","model":"<models.primary>","p_raw":0.71,"prompt_hash":"ab12…","context_fingerprint":"weather:WPB|injury:kamara-out"}}
```

Payload schema versions are recorded at first use; consumer code must tolerate `v` bumps (skip unknown fields, log raw).

## 15. Memory & embedding plane (vector DB) (`memory/memory.go`, `embed/embed.go`)

The memory plane is the engine's long-term institutional knowledge: **every data point from market research down to the closed market — the entire pipe — stored point-in-time, labeled by outcome, queryable for inference.**

### 15.1 Stores

One SQLite database (pure-Go driver, no cgo — keeps the static-binary constraint): `~/.kalshi/data/memory.db`, WAL mode, append-only tables; a vector index is built from it at boot (in-process HNSW, or exact brute-force build tag).

| Table | Purpose |
|---|---|
| `market_records` | One immutable row per captured fact about a market: `(ticker, seq, ts, kind, payload_json)` — kinds: `meta`, `context`, `research.read`, `verifier.verdict`, `communicator.estimate`, `book`, `decision`, `trade`, `settle` |
| `facts` | Ground-truth entity events with source + observed-time: injuries, benched, traded, weather-at-venue, venue, lineups, scores, polls, econ prints… — full schema in §15.7 |
| `vector_records` | Embedded point-in-time feature vectors: `(ticker, vector_version, vec_blob, domain, category, series, close_at, label, label_ts, label_source, tied_out)` |
| `analog_events` | Every inference served (query fingerprint → analogs used → base rate) — so research enrichment is auditable and replayable |
| `copilot_actions` | Every copilot request, response, and directive — so the operator's trail is durable even outside the daily JSONL |
| `entities` / `entity_aliases` | Canonical entity registry + alias map — §15.7.1 |

**Append-only carve-out (I9):** the no-mutation discipline applies to `market_records`, `facts`, and `copilot_actions`. `vector_records` and `analog_events` are **derived data** — they may be updated and rebuilt (label stamps on settle, index rebuilds, feature-version migrations) without violating I9, because they are derived from, and rebuildable from, the append-only tables and the audit JSONL (§15.6).

### 15.2 What is captured — the entire pipe, per market

From discovery to closed:

1. **Meta:** ticker, series, domain + category (from §16 taxonomy), rules, strike(s), close_at, status transitions.
2. **Context at research time (point-in-time facts):** injuries, benched/traded players, venue + weather at venue, lineups, scores, polls/forecasts, econ calendar prints — each with source + `observed_at`, and *as observed then*, never retro-edited.
3. **Research outputs:** researcher raw read, verifier level/conf, communicator estimate, `ResearchPassID`, prompt context fingerprint.
4. **Book path:** `book.record` events from the hub's **single hub-owned sampler** (§12.9.4) — ≥1/15 s per market + significant moves (≥2¢ default), recording yes_bid/yes_ask/no_bid/no_ask/mid/spread/depth and every schema classification — **persisted verbatim as emitted** — same event, same payload bytes (the audit line additionally carries the envelope `ts`/`run_id`/`correlation_id`; the memory row stores the payload); this event+payload identity is exactly what the I7 rebuild test asserts. The memory plane has no independent book sampler.
5. **Our actions:** every decision (with gate outcomes and reasons), orders placed / fills / pulls / exits + exit reason, `p_cal`, entry edge, size.
6. **Settlement:** outcome (authoritative label), revenue, fees, P/L, settle time.
7. **Copilot trail:** requests, answers, injections, directives — interleaved with the pipe they acted on (I10).

**Append-only discipline (I9):** no row is ever mutated. Corrections are new rows with explicit `supersedes` markers (a fact may be superseded — e.g., injury status changes — but history is preserved).

### 15.3 Point-in-time discipline (no lookahead)

- Any query or inference at time \(t\) filters to records/facts with `ts ≤ t`; vectors used as analogs must be **settled** (labeled) and `label_ts ≤ question time`.
- Entity state at time \(t\) = latest fact for that entity with `at ≤ t` (history kept for replay).
- **Labels only from settled outcomes or post-close authoritative tie-outs** — never proxy-labeled from live prices (v1's poisoned-store bug; see I9).
- Copilot-injected facts follow the same discipline: they carry an `observed_at` and only affect research passes whose time ≥ that (no retroactive injection, no lookahead).
- This makes memory safe to feed research prompts and calibration with **zero hindsight bias**.

### 15.4 Embedding agent (`embed/embed.go`)

- Subscribes to the event bus (same as TUI + audit + copilot), immediately writes every event into `market_records`/`facts`.
- Builds feature vectors per market from the §15.2 fields, grouped into versioned feature channels:
  - **identity:** domain, series bucket, category, strike bucket, close horizon, side
  - **context:** weather at venue, injury/bench/trade flags, venue, opponent/poll/econ state — each normalized per domain
  - **market state:** bid/ask/mid/spread/depth, momentum (v1 EWMA vol reused), freshness
  - **research state:** `p_raw`, verifier level/conf, `p_cal`, per-lane calibration status
- Vector version `v_major.minor`; on upgrade, old vectors are re-embedded or excluded (never silently mixed).
- On settle events, stamps `vector_records` labels from the settled outcome (source = exchange settle); tie-out job (§15.5) marks `tied_out`.
- Periodic save + boot rebuild of the HNSW index from `memory.db` (audit JSONL can rebuild it if the db is lost — I7).

### 15.5 Inference & enrichment

Served to research (§10), calibration (§8), **and the copilot (§17)**:
- **Analog retrieval:** `AnalogQuery(domain, features, t)` → top-k settled analogs (same domain first, expanded category/whole-store fallback), weighted, with label outcomes.
- **Base-rate prior:** `PriorFor(domain, bucket)` → histogram of settled outcomes for conditions — becomes the lane seed for calibration before 20 self-settled samples exist.
- **Research enrichment:** the context assembler injects "five similar settled markets and their outcomes" into the researcher prompt, always point-in-time (no lookahead).
- **Copilot answers:** the copilot answers operator questions from the same analog machinery — "what happened in similar weather/NFL props?" retrieves settled analogs with base rates, always point-in-time.
- **Sports example (historical correctness):** NFL market "Player X rush yards O/U 41.5" at venue V: memory holds X's injury/benched/trade status at \(t\), weather at V, opponent, X's prior-game history, the book path, our bets, and the settle. Future bets on similar props retrieve: "players returning from [this injury], cold-weather venue, similar opponent defense → base rate \(r\) over \(n\) settled markets with these conditions".

### 15.6 Historical correctness & tie-out

- Facts carry `source` + fetch time; the tie-out job cross-checks market settlement vs authoritative records (league stats, weather service, BLS, certified election results) and flags discrepancies.
- A vector is only `tied_out` once settlement matches the authoritative source; `tied_out=false` records are still usable as analogs but flagged in MEMORY tab and excluded from calibration seeds.
- Retention: full history by default (append-only SQLite, WAL); optional archive beyond 1 year; indices are derived data and freely rebuilt.

### 15.7 Sports entity & facts schema (normative)

The `sports.*` domains are where "historically correct" is hardest: entities get traded, benched, injured, and re-named mid-stream. This subsection fixes the schema so the §15.5 sports example is actually queryable.

#### 15.7.1 Entity registry (`entities` / `entity_aliases`)

```
entities:      (entity_id PK, domain, type, canonical_name, created_at, merged_into NULL)
entity_aliases: (alias, domain, entity_id, source)     -- e.g. "A-Kamara" / "Alvin Kamara" / #41 → one id
```

- **`entity_id` is engine-canonical and stable:** `{domain}:{type}:{slug}` (e.g. `sports.nfl:player:alvin-kamara`, `sports.nfl:team:no`, `weather:venue:caesars-superdome` — domain prefix per the §16 registry). Provider ids (ESPN athleteId, league playerId) are *aliases*, never the primary key — a feed switch never orphans history.
- **Type set:** `player`, `team`, `venue`, `league`, `official` (referee/ump), `fixture` (a specific game: `{domain}:fixture:{home}-v-{away}-{date}`).
- **Resolution rule:** feed observation → alias lookup → if no alias matches, create entity with a provisional canonical name + record the alias; if two entities are later found identical, `merged_into` points the junior at the senior and aliases are re-pointed — **no rows deleted** (I9).

#### 15.7.2 Fact rows (`facts`), sports kinds

Every fact: `(fact_id, domain, entity_type, entity_id, kind, at, effective_at, source, source_tier, confidence, supersedes, payload_json)`.

- **`at`** = when the fact became known to the engine (observed_at). **`effective_at`** = when it became true in the world (may be earlier/later: a trade is announced Monday, effective Wednesday). **Point-in-time rule (I9): research at time \(t\) sees facts with `at ≤ t`; roster-eligibility questions additionally filter on `effective_at ≤ t`.** No retro-effect, and no trading on an announced-but-not-effective trade.
- **`source_tier`:** `official` (league injury/participation report, official transaction log) > `aggregator` (Rotowire-class) > `news` > `operator` (copilot injection, §17.4). Tie-out (§15.6) upgrades only via `official` sources; analog seeding prefers higher tiers but keeps all.
- **`supersedes`** = `fact_id` of the prior fact it replaces (status-change chains; history preserved).

Sports fact kinds and payload shapes (versioned in `payload_json`, `"k":1`):

| kind | entity_type | payload (JSON) |
|---|---|---|
| `injury` | player | `{status: out|doubtful|questionable|ir, body_part, detail, practice: DNP|limited|full, game_status}` |
| `availability` | player | `{available: bool, reason: bench|rest|suspension|personal, snap_pct_estimate?}` |
| `transaction` | player | `{tx: trade|sign|release|waive|suspend|activate, from_team?, to_team?, effective_at}` |
| `roster` | player | `{team_id, role: starter|bench|depth, position, depth_rank}` |
| `lineup` | player | `{fixture_id, starting: bool, position, announced_at}` |
| `venue_weather` | venue | `{temp_c, wind_kph, precip_mm, humidity, condition, forecast_for_ts, forecast: bool}` |
| `fixture` | fixture | `{home_id, away_id, kickoff, venue_id, week, broadcast, postponed?: bool}` |
| `score` | fixture | `{home, away, period, clock, final: bool, source_seq}` |
| `stat` | player/team | `{fixture_id, stat: rush_yds|rec_yds|pass_yds|pts|…, value}` — post-game, tie-out source |
| `odds` | fixture | `{market: spread|total|moneyline, line, book, at}` — external market context, distinct from the Kalshi book path |

Kinds are extendable via the §18.4 config registry (a domain may declare custom kinds + payload schema); unknown `kind`s are stored raw and never crash a consumer.

#### 15.7.3 Queries the pipe actually issues

```go
// Entity state at time t: latest non-superseded fact per (entity, kind) with at ≤ t
EntityStateAt(ctx, domain, entityID, kinds []string, t time.Time) []Fact
// Full context bundle for one market at one research pass
ContextBundle(ctx, ticker string, t time.Time) []Fact   // players ↔ teams ↔ fixture ↔ venue, resolved from market meta
// History for replay/backtest: every superseded injury status stays queryable
EntityHistory(ctx, entityID, kind string, from, to time.Time) []Fact
```

`ContextBundle` resolution chain: market `ticker` → fixture (via series + close time) → home/away teams → roster + lineup + injury/availability facts for named players (prop markets name the player in the title; title→entity resolution is an alias lookup with a logged confidence — an unresolvable name logs a warning and the market gets **no player-level context**, never a fabricated entity) → venue → venue_weather at kickoff horizon.

#### 15.7.4 Acceptance tests (M2b)
1. **Announced-vs-effective trade** (`at=Mon`, `effective_at=Wed`): a Tuesday research pass sees the fact but roster queries show the old team; Wednesday shows the new team; a replayed Monday pass shows neither (I9).
2. **Alias merge:** the same player ingested from two feeds under two names → merge → all historical facts resolve to one entity; nothing deleted.
3. **Injury chain:** `questionable → DNP → out` over three days → `EntityStateAt` at each day returns exactly that day's status; analog queries in that window never see a later status (no lookahead).
4. **Prop resolution:** "NOAKAMARA rush yards O/U 41.5" title resolves via alias to `sports.nfl:player:alvin-kamara`; an unresolvable name produces a warning + empty player context, never a guessed entity.

### 15.8 Falsifiable Hypothesis & Settlement Reflection Loop (Adopted for `M2b` / `M5`)

- **Purpose:** Turn every executed trade and thematic claim into a point-in-time, auditable learning record without introducing lookahead or unverified prompt drift.
- **Storage (strictly append-only in `memory.db`, `I9` — corrections and resolutions write NEW rows, never mutate `hypotheses`):**
  - `hypotheses(hyp_id PK, ticker, series, domain, claim_text, predicted_prob, entry_price, created_at, resolve_by, research_pass_id, context_fingerprint, source_tier, source_fact_ids_json)` — the hypothesis row itself is IMMUTABLE: `outcome`/`resolved_at` never live here.
  - `hypothesis_resolutions(hyp_id, resolved_at, outcome, outcome_source, brier_delta, resolution_id PK)` — append-only status rows (the `proposal_status` pattern, §17.5): resolution is a NEW row, never an update to `hypotheses`.
  - `reflections(refl_id PK, hyp_id, series, domain, created_at, lesson_text, brier_delta, resolved_at, tied_out)`
- **Lifecycle:**
  - Every filled directional entry auto-files a `hypotheses` row linked to `research_pass_id`, `context_fingerprint` (I7 provenance) and `source_fact_ids_json`; operators may file thematic claims via Copilot `inject` with `source_tier = "operator"`.
  - On `EvSettle` (or authoritative post-close tie-out), auto-resolve matching `hypotheses` rows by appending a `hypothesis_resolutions` row with `outcome` (`0|1`), `outcome_source`, `resolved_at = settle_ts`, and `brier_delta`, then generate a terse 1–3 sentence `reflections` lesson (with `resolved_at` + `tied_out`). The hypothesis row is never rewritten.
- **Point-in-time injection (`I9`):**
  - `ContextBundle` may retrieve at most `3` prior `reflections` for the same `series`/`domain` strictly where `resolved_at <= asOf` and `tied_out == true`.
  - Reflections are rendered inside `Context.Prompt` (covered by `PromptHash`) and appended to `Context.Fingerprint` per `AGENTS.md` Shared Feature & Prompt Parity.

### 15.9 Pluggable Embedding Provider Seam (v2.9, adopted)

§15.4's feature channels and §15.3 point-in-time rules are unchanged; this replaces the hard-wired deterministic encoder as the *only* option.

#### 15.9.1 Provider contract

```go
type Embedder interface { // implemented as embed.Provider to avoid colliding with the durable consumer embed.Embedder
    ID() string        // "deterministic" | "bge-m3"
    Dim() int          // 8 | 1024
    Version() string   // vector_version this embedder writes: "1.0" | "2.0"
    Embed(ctx context.Context, texts []string) ([][]float32, error)
}
```

- **Default remains deterministic:** `ID: "deterministic"`, `Dim: 8`, `Version: "1.0"` — the offline/replay-safe fallback and `--embed-provider` default.
- **Hosted provider `freeinference`:** pure `net/http` client, `POST {base}/embeddings` (`https://freeinference.org/v1/embeddings`), model `bge-m3`, 1024-d, 8K input. Partial provider responses (row count != input texts) are rejected as a whole batch and retried idempotently — never position-mapped partially. No cgo/ONNX.
- **`vector_version` is bound to the embedder, not to the flag:** `bge-m3` writes `2.0`; deterministic writes `1.0`. Index build and `AnalogQuery` filter on exact version — a mismatch is a hard error naming both versions, never a fallback or silent mix.
- **BGE-M3 is not Matryoshka-trained:** truncating 1024→768 is prohibited; no dimension knob. Any future dimension change requires a new `vector_version` + full re-index. No cross-model retrieval (dual-index/rank fusion out of scope).
- **Variable-dimension audit (normative):** `internal/embed`, `vector_records`, and index/serialization paths use dynamic `[]float32` sized by the embedder's `Dim()` — never fixed `[8]float32`. Dimension mismatches on write/read are rejected (round-trip tested).

#### 15.9.2 Text construction

- One text per `(ticker, context_fingerprint)`: ticker, series, domain, category, strike bucket, close horizon, normalized book state, and (if present) research summary **as of `as_of`** (I9).
- Hard cap **8,000 tokens per text**; longer contexts truncate at a sentence boundary and mark `truncated=true` in the job row.
- Never embed raw account identifiers, keys, or operator notes. Market text is public; FreeInference is treated as a logging provider regardless.

#### 15.9.3 Cost model

$0.001 per 1M input tokens, $0 output. At ~33 texts/cycle × 200 tokens × 2,880 cycles (~19M tokens/day) ≈ **$0.02/day**. Embedding every `book.record` is not adopted.

### 15.10 Durable Embedding Queue (`embed_jobs`) (v2.9, adopted)

New additive derived table in `memory.db` (rebuildable; §15.1 append-only carve-out applies to derived data).

#### 15.10.1 Schema

```sql
CREATE TABLE embed_jobs (
  id             INTEGER PRIMARY KEY,
  ticker         TEXT NOT NULL,
  fingerprint    TEXT NOT NULL,
  as_of          TEXT NOT NULL,          -- I9: facts with at <= as_of only
  text_hash      TEXT NOT NULL,          -- dedupe without storing full text twice
  text           TEXT NOT NULL,
  token_est      INTEGER NOT NULL,
  truncated      INTEGER NOT NULL DEFAULT 0,
  model          TEXT NOT NULL,          -- bge-m3
  vector_version TEXT NOT NULL,          -- 2.0
  status         TEXT NOT NULL,          -- pending|inflight|done|failed
  attempts       INTEGER NOT NULL DEFAULT 0,
  not_before     TEXT,                   -- backoff gate
  last_error     TEXT,
  corr_id        TEXT,
  created_at     TEXT NOT NULL,
  updated_at     TEXT NOT NULL,
  UNIQUE(ticker, fingerprint, model, vector_version)
);
```

- `UNIQUE(ticker, fingerprint, model, vector_version)` makes enqueue idempotent: a duplicate `book.record` cannot create a second job.
- **Supersede:** a newer fingerprint for the same ticker marks a still-`pending` job `done` with `last_error='superseded'`, so stale context is never embedded.
- **Boot crash recovery (normative):** on worker startup (and clean `SIGTERM` shutdown), reset stranded rows:

```sql
UPDATE embed_jobs SET status = 'pending', updated_at = ? WHERE status = 'inflight';
```

`attempts` is left unchanged so a clean restart never consumes retry budget. Resend is intentionally at-least-once: the interrupted attempt may or may not have reached the provider; normal `--embed-max-attempts` caps repeated failures and idempotent keys make resend safe. The worker logs the recovered row count at boot.

#### 15.10.2 Worker

- **One worker, one in-flight request** (`--embed-max-inflight 1`); no unbounded concurrency against a free slot.
- **Token-budgeted batching:** fill until `--embed-batch-tokens 8000`, `--embed-batch-max 32`, or `--embed-flush-ms 250` since the first pending job (whichever first). Per-text cap is 8K tokens; an oversized text is its own request.
- **Retry:** `429`/`5xx`/timeout → exponential backoff with jitter (500ms base, ×2, cap 30s), honoring `Retry-After`, max `--embed-max-attempts 5`, then `failed` + durable audit event. Other `4xx` fail immediately (no retry storm).
- **Backpressure:** `--embed-queue-cap 1000` pending rows. On overflow evict the oldest `pending` row (FIFO tail-drop), mark it `failed` with `last_error='queue_overflow'`, and increment `dropped_total`. Superseded/done rows are not candidates. Never blocks the audit bus or sweep.
- **Circuit breaker:** provider down > 5 minutes opens the circuit and emits ONE `embed.degraded` audit line per outage window (no spam); heartbeat exposes `inflight=0` and rising `oldest_pending_age_s`.
- **No hot-path blocking:** `AnalogQuery` for an unembedded fingerprint returns the documented no-analog path; research never waits on the embedder.

#### 15.10.3 Heartbeat

Every `--embed-heartbeat-s 15`, emit lossy `embed.heartbeat` with: `queue_depth`, `oldest_pending_age_s`, `inflight`, `requests_per_min`, `tokens_per_min`, `p50_ms`, `p95_ms`, `last_success_ts`, `error_count_24h`, `dropped_total` (plus `circuit_open`). Heartbeat is observability only — never a decision input.

#### 15.10.4 Shared-slot arbitration — research first, bounded fairness

When chat and embeddings share one provider slot (e.g. `freeinference.org`, `max_inflight=1`):

- One provider-wide semaphore is authoritative; the research `ModelRouter` and embed worker both acquire it via `research.SlotArbiter`.
- **Live LLM research/exit passes acquire ahead of background embed batches.** A delayed research pass misses live mispricings; delayed embedding only degrades `AnalogQuery` gracefully.
- **Bounded fairness (no starvation):** guarantee at most **1 embed batch every N research grants** (N default 5) **or immediately whenever research is idle**, so `oldest_pending_age_s` stays bounded without delaying live cycles.
- Main wires the shared `SlotArbiter` into `PlaneOptions.Arbiter` and the embed worker's `AcquireSlot` hook whenever both chat and embeddings resolve to `freeinference`; heartbeat exposes queue delay and contention.

#### 15.10.5 Replay

Replay **never** calls the embedder. `embed_jobs` rows replay as recorded and vectors are read from `vector_records`. If a decision depends on a vector, that vector (`model`, `vector_version`, `text_hash`) is persisted before the decision event so the golden hash stays stable across provider outages.

## 16. Market domains — the full taxonomy (weather → politics)

Kalshi's board spans far more than sports. The memory plane and calibration lanes are keyed by this registry. **The registry is data-driven** (a config table, not hardcoded): each domain defines context feeds, embed feature schema, calibration lane key, and authoritative label source. New domains are added by config, not by code changes.

| Domain | Example markets (Kalshi-style) | Context inputs | Authoritative label source |
|---|---|---|---|
| `weather` | daily high/low temp at city (e.g. RAIN in WPB), snow totals, hurricane landfall/strength | Open-Meteo, NOAA alerts, station observations | Weather service / climate records |
| `politics` | presidential/primary winners, congress control, state races, policy statements | polls, news, fundraising filings, betting odds | Certified election results |
| `sports.nfl` | game lines, team totals, player props (rush/receiving yards O/U), season milestones | injury reports, roster moves (benched/traded), venue, weather, pace stats | Official league stats (play-by-play) |
| `sports.nba` | game winner, player points O/U, playoff series | injury reports, rotations, back-to-backs, venue | Official league stats |
| `sports.mlb` | game winner, team runs O/U, season totals (e.g. a 162-game season O/U ≈ 90.5 wins) | lineups, pitching matchups, injuries, weather | Official league stats |
| `sports.nhl` | game winner, goals O/U, save props | injuries, goalie starts, schedule | Official league stats |
| `sports.ncaa` | college game lines, tournament outcomes | injuries, rankings, venue | Official league stats |
| `sports.soccer` | Liga MX, Eredivisie, Premier: match winner, match/team goals totals | lineups, injuries, xG, standings | League/federation official results |
| `crypto` | BTC/ETH above/below strike at close | spot/derivative feeds, funding, on-chain | Exchange-defined index print |
| `econ.macro` | CPI prints, Fed target-rate decisions, payrolls, GDP | econ calendar, forecasts, analyst notes | BLS / Fed official releases |
| `fx` | currency pair levels (USD/EUR/GBP/JPY…) | FX feed, central-bank events | Daily fix / official rate print |
| `disasters` | earthquake ≥M (Gutenberg-Richter), wildfires, floods | USGS, NASA EONET, NOAA | Agency records |
| `space` | ISS overfly locations, launch success | ISS position API, launch manifests | NASA / agency records |
| `science` | discovery/milestone markets (AI, fusion, medicine) | news, preprints, official announcements | Official announcements |
| `entertainment` | box-office totals, award winners | box-office trackers, odds, news | Official results / box-office records |
| `health.policy` | disease case counts, public-health actions | CDC / state data, news | Agency data |
| `financials` | stock/ETF levels, earnings events, S&P moves | analyst estimates, filings, market data | Official filings / prints |
| `deterministic` | arithmetic-rule markets ("if 1+1=2 …") | none (rule-solver) | Rule evaluation |

Each domain's embed feature schema and label tie-out are defined in the registry; `sports.*` additionally stores player/team entities per §15.7 so injuries, benches, trades and venue weather are queryable per entity over time.

## 17. Operator copilot — the dormant watcher (`copilot/copilot.go`)

The copilot is the operator's direct line into the whole program: it watches everything, infers on demand, and can inform, inject, or steer — **but it is frozen until an operator requests it** (I10). It never runs on a timer, never acts on its own, and never bypasses a gate.

### 17.1 Dormancy (frozen by default)

- At rest the copilot is a bus subscriber + store reader: it makes **zero** LLM calls and holds **zero** trading authority; its CPU is limited to a parked subscriber (no timers, no scheduled work). It does not react to events; it only records what it observes (via the same bus the memory plane uses).
- Wake conditions: an operator request on one of three channels — **TUI CONSOLE tab** (§13), **`kalshi --ask "…"`** one-shot (headless), or the **local socket** JSON API (§17.5). Every wake is logged as `copilot.request`.
- After the request completes, it returns to dormancy. No follow-ups, no scheduled re-checks, no "I noticed…" messages unless asked.

### 17.2 What it can see (read access, everything)

- Live: event bus (all agent communications), risk ledger, calibration registry, bank snapshot (balance/equity/positions), open orders, current books, schema targets, rate-limit telemetry, governor state (§12.10).
- Historical: `memory.db` — market records, facts, vectors, analog events, copilot trail.
- Inference: the same analog/base-rate machinery as research (§15.5) — settled markets, entity facts (injuries/benches/trades/weather at venue), calibration lanes.
- It may also call read-only exchange endpoints (market lookup, status) but **never** place/cancel orders or mutate any store. Its exchange reads are P4-class governor traffic (§12.10).

### 17.3 What it can do — the three classes of action

| Class | Meaning | Examples | Side effect | Confirmation |
|---|---|---|---|---|
| **inform** | Answer from live state + memory inference | "What's my exposure?" · "Why is lane weather frozen?" · "Show 5 similar settled NFL props" · "What did we lose on RSOATM and why?" · "Why is the engine in CHOKE?" | none (read-only) | not required |
| **inject** | Push a point-in-time fact/context into the pipe for *future* research passes | "Record that Kamara is benched effective now" · "Add venue weather fact for WPB" · "Retract superseded fact F" | writes a `fact`/`market_record` with `observed_at=now` (append-only, I9) | required in live mode and dry-run unless `--allow-copilot-inject` |
| **directive** | Emit a flagged steering directive to a component | "Re-research KXNFL… now" · "Set lane `sports.nfl` to research-only" · "Freeze risk for the day" · "Pull position on T" · "Force governor to ECONOMY" | changes component config/state through the normal, gate-respecting paths | **required always**; emitted as `directive` event, `Effective=true` only after affirm |

**Boundary (I10, hard):** a directive may *request* anything, but it is executed by the owning component through normal paths. "Sell T now" becomes a request to the lifecycle manager, which still applies exit rules; a directive can never force an order `Decide` would reject. Every action writes `copilot.action` + `directive`/`memory.label` events.

### 17.4 Injection semantics (point-in-time, audited)

- Injections are facts like any other feed observation: `(domain, entity_type, entity_id, at=now, source="copilot:operator", source_tier=operator, payload)`, appended to `facts`; later facts supersede earlier ones.
- The research context assembler picks them up only for passes at/after `at` — no retroactive effect, no lookahead (I9).
- The operator can ask the copilot to show what an injection *did*: the MEMORY/CONSOLE trail links injection → downstream research passes → any decisions, via the correlation id chain.

### 17.5 Interfaces

1. **TUI CONSOLE tab** — chat line + streaming answer; actions render as confirm prompts (`y`/`n`) before emission; full session history in the tab and in `copilot_actions`.
2. **Headless one-shot** — `kalshi --ask "what's my exposure and top 3 risks?"` prints the JSON/answer and exits; side-effecting classes require `--allow-copilot-inject`/`--allow-copilot-directives` and explicit flags, never implied.
3. **Local socket** — Unix socket (default `~/.kalshi/copilot.sock`), JSON lines: `{request}` → `{response}`; enables an external chat client or operator tooling to reach the copilot without a terminal. Socket binds loopback only; in live mode it requires `--allow-copilot-socket`. **Non-TUI confirmation wire-protocol (G21):** side-effecting classes are two-message — the server emits `directive.propose {request_id, action, effective:false}` and applies only after the client replies `directive.affirm {request_id}` (`Effective=true`); a read query never implies consent. Headless `--ask`: side-effecting classes additionally require `--allow-copilot-inject` / `--allow-copilot-directives` AND the tool prints the proposed action and requires a separate `--confirm <action_id>` re-run to affirm — a single-shot `--ask` can never affirm itself. Pending proposals are stored in `copilot_actions` as **append-only rows (I9)** — status is never mutated: affirming or expiring a proposal writes a **new `proposal_status` row** referencing the proposal id (`proposed → affirmed | expired`), current status = latest row, the same pattern as `facts.supersedes`. `directive.propose`/`directive.affirm` are bus events (§14). **Wake-up path:** `--confirm <action_id>` must deliver the affirm **over the live socket to the running engine** — the DB row is the durable record, not the delivery mechanism, because a dormant copilot (§17.1) cannot poll for affirmed rows. Expiry is **lazy**: evaluated only when an affirm arrives (`now > proposed_at + --copilot-propose-ttl` ⇒ ignored + a `proposal_status{expired}` row) — no timer inside the copilot, so §17.1 dormancy holds. **Socket is armed for affirm:** because `--copilot-socket` is off by default, `--allow-copilot-directives` **implies `--copilot-socket` in dry-run** (a proposed directive arms the socket it will be delivered on); in live mode the `--allow-copilot-socket` gate still applies, so a live `--confirm` needs both flags — and live mode with directives armed but the socket off prints a **loud boot warning** ("directives armed, affirm channel disabled: headless proposals will be unaffirmable until the socket is enabled"), making it visible, not discoverable. If the engine is not running (socket unreachable), `--confirm` **hard-fails with a named error** listing the flags to set; the proposal stays in `copilot_actions` (subject to the lazy TTL). **Boot load (standalone `--ask` edge):** the engine loads pending (non-expired `proposed`) proposals from `copilot_actions` into its pending set at boot, so a proposal created by a standalone `--ask` while no engine was running remains affirmable once the engine is up; a `--confirm` whose target no longer exists (e.g. a position already closed) is refused at affirm time with a named reason.

### 17.6 Answers are grounded & honest

- Inform answers must cite their instruments: `CopilotInstrument {Kind: "risk|calib|memory|bank|book|analog|governor", Ref: …, SnapshotTS, Note}` — a claim is traceable to data.
- When memory has no settled analogs for a question, it says so and gives the base rate from whatever exists, with `n` — never fabricates.
- Copilot model calls are charged to the same free→paid router; its prompts get the operator question + point-in-time context + instrument snapshots. Responses never enter the trading pipe unless the operator turns them into an explicit inject/directive.

### 17.7 Acceptance tests

1. **Dormancy:** with no requests, copilot emits zero events and makes zero external calls across a 1h soak (grep audit: no `copilot.*`, no LLM calls).
2. **Read-only:** `--ask "exposure?"` returns instruments and touches nothing (no `directive`, no store writes, no order calls).
3. **Injection:** confirm an inject with `observed_at`; next research pass on that market includes it; an earlier pass (replayed) does not (no lookahead).
4. **Gate-integrity:** a directive "force buy T at 100 contracts" is refused/ignored — the owning component still routes through `Decide` and logs why the request was not effective.
5. **Audit:** every request/response/action reconstructs from JSONL alone (I7).

## 18. Configuration, ops & safety — the full contract

### 18.1 Precedence & bootstrap

Resolution order for every tunable: **CLI flag > environment variable > config file > built-in default.** A set value always wins over a lower layer; the effective config (fully resolved, secrets redacted) is dumped to the audit stream at boot — the run is reproducible from logs alone (I7).

One config file: `~/.kalshi/config.json` (path overridable with `--config`). Schema-versioned (`"config_version": 1`); unknown keys are a boot **warning**, never silent.

### 18.2 Environment variables

| Var | Purpose | Notes |
|---|---|---|
| `KALSHI_KEY_ID` | API key id (`KALSHI-ACCESS-KEY`) | never logged |
| `KALSHI_KEY_FILE` | path to private-key PEM (Ed25519 or RSA) | file must be `0600`; alt: `KALSHI_KEY_PEM` inline PEM (avoid in prod) |
| `KALSHI_BASE` | REST base URL (overrides `--base` default) | validated per §18.5 regardless of source |
| `KALSHI_ALLOW_DEMO` | `=1` sets the `--allow-demo` default (the one demo escape hatch, §18.5) | logs a prominent boot warning |
| `KALSHI_LIVE` | `=true` — key 1 of the §18.5.1 three-key live arming (with `execution.live: true` in config and `dry_run == false`) | missing ⇒ dry-run/paper interception at the `ExecutionGateway`; never implicitly bypassed |
| `LINKUP_API_KEY` | enables the `web.linkup` feed adapter (§10.4) | absent ⇒ adapter strictly disabled, zero fallback spam |
| `EXA_API_KEY` | enables the `web.exa` feed adapter (§10.4) | absent ⇒ adapter strictly disabled |
| `TINYFISH_API_KEY` | enables the `web.tinyfish` feed adapter (§10.4) | absent ⇒ adapter strictly disabled |
| `FREEINFERENCE_API_KEY` | hosted embedding provider key (v2.9 §15.9) | absent ⇒ embedder disabled, deterministic `1.0` fallback (no mixed index) |
| `KALSHI_EMBED_PROVIDER` | embedding provider (v2.9 §15.9) | `deterministic` (default) \| `freeinference` |
| `KALSHI_EMBED_MODEL` | embedding model id (v2.9 §15.9) | default `bge-m3` |
| `KALSHI_EMBED_BASE_URL` | hosted embedding provider base (v2.9 §15.9) | default `https://freeinference.org/v1` |

Credentials are read only from these vars / `--key-*` flags / config `credentials` block — **never from a deploy script**, never echoed. No key-looking string may appear in any default or template.

### 18.3 CLI flags — the complete table

**Identity & safety**

| Flag | Default | Meaning |
|---|---|---|
| `--config` | `~/.kalshi/config.json` | config file path |
| `--base` | `https://external-api.kalshi.com` (recommended; legacy `api.elections.kalshi.com` still works, §12.1) | REST base — **scheme+host only, empty path**; the client owns the `/trade-api/v2` prefix (§12.1, B1) |
| `--key-id`, `--key-file` | env | API key id / private-key PEM path |
| `--dry-run` | **true** | simulate placements (I8) |
| `--allow-real` | false | required (with `--dry-run=false`) for live; both must be explicit |
| `--allow-demo` | false | the one escape hatch for demo base in live mode (`KALSHI_ALLOW_DEMO=1` sets its default); single gating mechanism per §18.5 |
| `--cap-override` + `--ack-risk` | off | explicitly raise an invariant cap above its hard floor (e.g. `--market-cap-contracts 21 --cap-override --ack-risk`); boots with a prominent banner and re-arms the replay-gate's I1 floor doubt (§18.5) |

**Risk (risk ledger, §7)**

| Flag | Default | Meaning |
|---|---|---|
| `--max-daily-exposure` | `5.00` | daily **exposure** cap ($) — day = UTC calendar day (renamed from `--max-daily-loss`; the name now means what it says, below) |
| `--max-daily-loss` | `3.00` | **realized-loss drawdown stop** ($) — locks trading for the UTC day when `realized_loss_today` reaches it (gate 6); the name means a loss stop, not an exposure cap (F15) |
| `--market-cap-contracts` | `3` | per-market held-contract cap — **hard floor: effective = min(config, 3)** unless `--cap-override --ack-risk` (I1 floor, non-negotiable by config alone) |
| `--market-cap-dollars` | `3.00` | per-market $ ceiling; effective per-market cap = `min(dollar_ceiling ÷ price, contract_ceiling)` — min wins, stated |
| `--series-cap-dollars` | `3.00` | per-series/event $ ceiling — all strike ladders of one game share it (I6/B5) |
| `--equity-fraction-cap` | `0.15` | max fraction of equity in one order (§9) |
| `--max-resting-orders` | `10` | resting-order budget for gate 6 (v1 prod parity; adds to the capital caps) |
| `--ack-exit-loss` | off | operator acknowledgment permitting an exit that realized beyond `--exit-max-loss` (DecideExit E3 escape, F9) |
| `--exit-max-loss` | `1.00` | per-position $ floor on a single exit (DecideExit E3) — one exit never dumps a position past this |
| `--exit-cross-max-spread` | `3` | marketable exit price may not cross more than N× the current spread from mid (DecideExit E2) |
| `--risk-file` | `~/.kalshi/data/risk_state.json` | durable ledger path (engine-owned single writer, §18.6) |

**Pipeline (§6, §8, §11)**

| Flag | Default | Meaning |
|---|---|---|
| `--min-edge-cents` | `2` | minimum net edge after fees (gate 5) |
| `--research-min-move-cents` | `2` | skip LLM passes when the fingerprint is unchanged and mid moved `< 2¢` (§10.5) |
| `--llm-batch-max` | `8` | flush `5–10` changed same-domain markets per batch (§10.5) |
| `--llm-batch-wait-ms` | `1000` | LLM micro-batch flush window `500ms–2s` (§10.5) |
| `--llm-batch-request-size` | `8` | items per batched LLM transport request; range `1–16`, `1` disables transport batching (v2.9 §10.6.1) |
| `--llm-fanout` | `4` | bounded concurrent per-strike LLM calls, outer bound `1–8`; effective = `min(provider.max_inflight, --llm-fanout)` (v2.9 §10.6.2) |
| `--min-calibration-n` | `20` | min samples before a lane may trade (gate 3) |
| `--ece-freeze` | `0.15` | lane freeze threshold on ECE — the calibration measure (I2/G22) |
| `--brier-freeze` | `0.25` | lane freeze threshold on Brier **relative to the domain baseline** (never freezes honest 50/50 lanes, G22) |
| `--anti-martingale-cents` | `5` | adverse-move deny threshold (I6) |
| `--reentry-min-age` | `10m` | minimum `pass_ts − last_fill_at` before adverse-move re-entry is allowed; re-entry requires **both** that age **and** a changed context fingerprint vs the pass that placed the last fill (AND, gate 7 — same-context re-pass seconds later does not count) |
| `--exit-strategy` | `sweep` | `sweep` (take-profit + dead-money on) or `tp-only`; **no mode disables lifecycle exits (I5)** — adverse-stop stays on in every mode; `hold` is removed (it reinstated the exact I5 violation) |
| `--position-refresh` | `5000` ms | synchronous position refresh before placement (I1) |

**Books & streaming (§12.9)**

| Flag | Default | Meaning |
|---|---|---|
| `--book-conflate-ms` | `150` | per-market conflation window |
| `--book-update-ms` | `100` | WS `orderbook_delta` `update_interval_ms` (0/100/1000; fixed at subscribe; 100 fits the 150 ms coalescer — §12.9.6); at `0` (real-time) the gate-4 crossing tolerance falls back to `2 × --book-conflate-ms` |
| `--book-raw-buffer` | `4096` | raw WS frame channel capacity |
| `--book-stale-ms` | `5000` | staleness threshold → gate 4 unsane |
| `--book-hot-set` | `500` | max WS-subscribed markets |
| `--book-rest-poll-ms` | `5000` | REST fallback base cadence (P1, governor-scaled) |
| `--book-record-move-cents` | `2` | memory-plane "significant move" recording threshold |

**Governor (§12.10)**

| Flag | Default | Meaning |
|---|---|---|
| `--gov-window` | `60` s | sliding control window for the mean-spend signal |
| `--gov-reserve-p0` | `0.25` | fraction of each bucket reserved for survival traffic (P0) |
| `--gov-reserve-p1` | `0.15` | fraction reserved for book REST fallback (P1) |
| `--gov-eval-interval` | `30` s | governor evaluation / release window (hysteresis unit) |
| `--gov-sweep-steps` | `60s,120s,300s` | sweep cadence ladder across choke levels |

**Underwriter (§10)**

| Flag | Default | Meaning |
|---|---|---|
| `--uw-hourly-budget` | `5` | approved placements per rolling hour, persisted (I4) |
| `--uw-timeout` | `10` s | advisory timeout → fail-open to static caps + banner |

**Copilot (§17)**

| Flag | Default | Meaning |
|---|---|---|
| `--ask "…"` | — | headless one-shot copilot query; prints answer, exits |
| `--copilot-socket` | off | enable `~/.kalshi/copilot.sock` (loopback only) |
| `--allow-copilot-socket` | off | required to enable socket in live mode |
| `--allow-copilot-inject` | off | skip per-inject confirmation (still fully audited) |
| `--allow-copilot-directives` | off | arm directive class for headless/socket channels (TUI always confirms in place); **implies `--copilot-socket` in dry-run** — in live mode `--allow-copilot-socket` is still required (§17.5) |
| `--copilot-propose-ttl` | `5m` | proposal expiry — **lazy** (checked at affirm time, never a timer inside the copilot, §17.5) |
| `--confirm <action_id>` | — | affirm a pending proposal **over the live socket** to the running engine (the DB row is the durable record, not the delivery mechanism, §17.5); if the engine is down, hard-fails with a named error — the proposal persists until the engine is up (or the lazy TTL expires) |

**Memory, audit, TUI (§13–§15)**

| Flag | Default | Meaning |
|---|---|---|
| `--memory-db` | `~/.kalshi/data/memory.db` | SQLite store path |
| `--calibration-file` | `~/.kalshi/data/calibration.json` | registry path |
| `--audit-dir` | `~/.kalshi/logs/audit` | JSONL stream dir |
| `--rebuild-index` | off | rebuild HNSW from `memory.db` (or audit JSONL if db lost) then exit |
| `--headless` | auto | force TUI off (auto when non-TTY) |
| `--read-only-stores` | off | boot read planes + stores without the trading path (for `--ask`/observers); reconcile runs read-only — never triggers placement machinery |
| `--sweep-interval` | `60` s | sweeper base cadence (governor-scaled, §12.10) |

**Embedding provider & durable queue (v2.9 §15.9–§15.10)**

| Flag | Default | Meaning |
|---|---|---|
| `--embed-provider` | `deterministic` | `deterministic` \| `freeinference`; default is offline/replay-safe and bit-identical to `v2.0.0-rc1` |
| `--embed-model` | `bge-m3` | hosted embedding model id |
| `--embed-batch-max` | `32` | max texts per embed request |
| `--embed-batch-tokens` | `8000` | token budget per embed request |
| `--embed-flush-ms` | `250` | first-job flush window (ms) |
| `--embed-max-inflight` | `1` | embed worker concurrency (fixed single in-flight = 1) |
| `--embed-max-attempts` | `5` | max embed retry attempts before `failed` |
| `--embed-queue-cap` | `1000` | pending `embed_jobs` backpressure cap (FIFO tail-drop beyond cap) |
| `--embed-heartbeat-s` | `15` | `embed.heartbeat` cadence (s), lossy observability only |

**Simulation & soak snapshot (v2.10 §19.2–§19.4)**

| Command | Flag | Default | Meaning |
|---|---|---|---|
| `kalshi sim snapshot` | `--from-audit-dir` | `~/.kalshi/logs/audit` | source soak audit JSONL dir (read-only) |
| | `--from-memory-db` | `~/.kalshi/data/memory.db` | source memory.db SQLite path (WAL-safe read-only copy) |
| | `--from-baseline` | `~/.kalshi/soak-v2.baseline.json` | optional source baseline manifest (run_id/commit metadata); omitted if default absent |
| | `--out` | — (required) | output snapshot dir; must not overlap any source or live dir |
| | `--json` | `false` | emit snapshot manifest as JSON |
| `kalshi replay` | `--audit-dir` | `""` | v2 audit JSONL dir; when empty the legacy v1 CSV path runs unchanged |
| | `--sim-mode` | `offline` | `offline` \| `live-llm` \| `live-all` |
| | `--sim-audit-dir` | `""` | isolated sim audit JSONL dir; refused if overlapping `--audit-dir` or live dirs |
| | `--sim-budget-usd` | `0.50` | paid-eval ceiling (live-llm/live-all); breach emits `sim.budget_reached` and stops paid calls |
| | `--sim-slippage-cents` | `1` | conservative per-contract paper-fill slippage |
| | `--sim-enable-web` | `false` | allow live web lookups in sim (prints I9 lookahead warning when true) |
| | `--speed` | `0` headless / `10.0` with `--tui` | playback speed multiplier (`--tui` clamps to `[0.5, 50]`) |
| | `--from`, `--to` | `""` | inclusive RFC3339 replay window |
| | `--max-events` | `0` | max events replayed (0 = all) |
| | `--tui` | `false` | interactive Bubble Tea playback with pause/step/speed (requires `--audit-dir`) |
| | `--tui-theme` | `foxnet` | TUI theme preset: `foxnet` \| `tokyo-night` \| `catppuccin` \| `high-contrast` |
| | `--json` | `false` | emit `SimReport` JSON (with `--audit-dir`) or v1 `CLIOutput` JSON (legacy path) |

### 18.4 Config file — data-driven registries

Everything domain-shaped lives in the config file, not code (§16). Shape (abridged; full JSON Schema ships with M0):

```json
{
  "config_version": 1,
  "tier": "basic",                       // token budgets (§12.3): basic|advanced|expert|premier|…
  "risk": { "max_daily_exposure": 5.0, "max_daily_loss": 3.0, "market_cap_contracts": 3,
              "market_cap_dollars": 3.0, "series_cap_dollars": 3.0, "equity_fraction_cap": 0.15,
              "max_resting_orders": 10, "exit_strategy": "sweep" },
  "books": { "conflate_ms": 150, "raw_buffer": 4096, "stale_ms": 5000, "hot_set": 500,
               "rest_poll_ms": 5000, "record_move_cents": 2 },
  "governor": { "reserve_p0": 0.25, "reserve_p1": 0.15, "eval_interval_s": 30,
                  "sweep_steps_s": [60, 120, 300] },
  "models": { "primary": "…", "ladder": ["…"], "cooldown_s": 300,
              "batch_request_size": 8, "fanout": 4,
              "providers": { "freeinference": { "max_inflight": 1 } } },
  "embed": { "provider": "deterministic", "model": "bge-m3", "base_url": "https://freeinference.org/v1",
             "batch_max": 32, "batch_tokens": 8000, "flush_ms": 250, "max_inflight": 1,
             "max_attempts": 5, "queue_cap": 1000, "heartbeat_s": 15 },
  "execution": { "live": false },           // §18.5.1 three-key arming — key 2 (with KALSHI_LIVE + dry_run == false)
  "domains": {                           // §16 registry — entries override/extend built-ins
    "sports.nfl": {
      "feeds": ["nfl.injuries", "nfl.rosters", "weather.venue", "nfl.pbp"],
      "embed_features": "sports.default.v1",
      "label_source": "league.pbp",
      "fact_kinds": ["injury", "availability", "transaction", "roster", "lineup",
                      "venue_weather", "fixture", "score", "stat", "odds"]
    }
  },
  "feeds": { "weather.venue": {"kind":"openmeteo", "interval_s":900},
             "web.nfl": {"kind":"web.exa", "interval_s":300, "query_template":"{team} injury report",
                          "max_results":5, "cache_ttl_s":300, "official_domains":["nfl.com","nflpa.com"]} },
  "memory": { "vector_version": "1.0", "tieout_schedule": "0 */6 * * *" }
}
```

### 18.5 Boot safety checks (hard-fail, in order)

1. Config parses + schema-version known (unknown keys warn).
2. Credentials present and key file `0600`.
3. `--base` = scheme+host with an **empty path** — the client appends `/trade-api/v2/…` itself (§12.1); a path-bearing base hard-fails (B1). **Unified live/demo gating — one mechanism, one table (`--allow-demo` is the only escape hatch; `KALSHI_ALLOW_DEMO=1` only sets its default, never substitutes for `--allow-real`):**
   | `--dry-run` | base | `--allow-real` | `--allow-demo` | result |
   |---|---|---|---|---|
   | true | any | any | any | simulate (no orders sent) — the paper default |
   | false | prod | required | ignored | **live** |
   | false | demo | required | required | live-on-demo, prominent banner |
   | false | prod | missing | any | hard fail: `missing --allow-real` |
   | false | demo | missing | any | hard fail: `missing --allow-real` |
   | false | demo | required | missing | hard fail: `missing --allow-demo` |
   Any other combination hard-fails with a named reason.
   **§18.5.1 three-key arming (all three required before ANY real order dispatches):** the table above gates *environment* readiness; the `ExecutionGateway` additionally requires `KALSHI_LIVE=true` (env) AND `execution.live: true` (config §18.4) AND `dry_run == false` per order — missing any key intercepts the order as dry-run/paper at the single gateway boundary.
4. Exchange contract validation (§12.6) + endpoint-cost fetch (§12.3).
5. Risk ledger loads; boot reconcile succeeds — else **trading locked, engine still serves read planes + copilot** (fail-safe, I1).
6. Memory DB opens WAL; index rebuilds; audit dir writable.

### 18.5.1 Three-Key Live Arming, Kill-Switch File & Graduation Ladder (Adopted for `M3`)

- **Three-Key Live Arming (all 3 required for real orders):**
  1. Environment variable: `KALSHI_LIVE=true`
  2. Config field: `execution.live: true` in `~/.kalshi/config.json`
  3. Per-order flag: `dry_run == false` (plus existing CLI `--allow-real` check)
  - Missing any key forces dry-run/paper interception at the single `ExecutionGateway` boundary. Zero implicit bypasses; resting two-sided market-making quotes or exit orders must declare explicit tested execution contracts.
- **File-based Emergency Kill Switch:**
  - Check for `KILL_SWITCH` file in repo root or working directory on every decision cycle and immediately before order dispatch.
  - Presence of `KILL_SWITCH` halts all new entries immediately, logs a durable `system.kill_switch` audit event, and cancels pending non-exit intents while allowing risk-reducing exits per operator policy.
- **Strategy Graduation Ladder:**
  - Every strategy/domain lane starts at `paper`.
  - Promotion to `probation` (capped live sizing) and `live` (full configured limits) requires clearing forward-only sample floors (`§8.1`), positive Brier skill vs. entry price, and passing replay/fault-injection checks—recorded as an append-only row in `copilot_actions` / audit JSONL.

### 18.6 Runtime safety

- Deploy: one launcher script (template committed, no secrets); engine + sweeper as separate processes. **Store ownership is explicit — no two processes ever share a mutable file:**
  | Store | Owner | Other processes |
  |---|---|---|
  | `risk_state.json` | **engine only (single writer)** | sweeper/copilot: read-only or not at all — never open for write, never boot-reconcile (a sweeper-side network blip must never lock trading) |
  | `memory.db` | memory plane (multi-writer safe — SQLite WAL) | engine / sweeper / copilot connect freely |
  | `schema.json` | sweeper (atomic replace) | engine watches mtime → `schema.reload` bus event (v2 name; no v1-named shim) |
  | `calibration.json` | engine | read-only elsewhere |
  Every process holds watcher/reader handles for stores it does not own and **never atomic-renames another owner's file** — this kills the §7 atomic-rename clobber that would otherwise re-introduce I1 as a cross-process race.
- Headless: TUI auto-off on non-TTY/systemd; stderr + JSONL remain the operator interface; the copilot stays reachable via `--ask`/socket.
- Memory hygiene: `memory.db` WAL + daily backup; tie-out job on schedule; `--rebuild-index` documented recovery; audit JSONL can rebuild memory (I7).
- **Restart drill** (scripted, CI-able; v2 release gate component): start → sim fills → `kill -9` → restart → caps hold, exposure restored from exchange truth, no settle-replay.
- **Graceful shutdown:** a SIGINT/SIGTERM handler performs the final ledger stamp (fsync), flushes/buffers the audit JSONL, restores TUI raw mode, and exits. Crash-safe is built-in (ledger written on every change + 5s, I1); clean shutdown is the polish, and live mode still requires an explicit stop path.
- **Audit retention:** JSONL rotates per UTC day → gzip → archive (≥ 90 days or configurable); the audit remains the memory rebuild backstop (I7), so retention is budgeted and `disk.full` locks trading before the audit is at risk.
- **Account tier is discovered, not configured:** read/write budgets and burst sizes derive from the account tier at boot (`/account` / `endpoint_costs`); `config.tier` is only a fallback, so a wrong config value can't silently over-admit (governor §12.10).
- **Fill authority (no double-count):** `GET /portfolio/orders/{id}` is authoritative for ledger apply; `user_orders`/`fill` WS events reconcile against it — a WS-observed fill is confirmed before it updates `per_ticker.held`.
- **`--ask`/read-only stores:** headless copilot queries boot the read planes + stores **without** the trading path when `--read-only-stores` is set (reconcile read-only there), so an operator question never triggers placement machinery.

### 18.7 Resilience & degraded modes (normative)

Rule zero: **fail safe on the write path, degrade gracefully on the read path, never trade on unverifiable state.** Every dependency failure maps to one of three outcomes — *degrade* (component runs reduced, banner raised), *lock* (trading stops, engine keeps observing), or *halt* (process exits) — and every transition is an event on the bus. Silent failure is a bug.

**Error taxonomy** (each class has a code, an owner, and a defined response):

| Class | Examples | Response |
|---|---|---|
| `ex.net` | dial fail, TLS, timeout | retry w/ backoff; read-plane cache serves books; **no trading on exchange state staler than `--book-stale-ms` / `--position-refresh`** |
| `ex.auth` | 401/403, `header_timestamp_expired` | **lock trading** (fail-safe); clock-skew → re-sync + one retry; never fail-open |
| `ex.contract` | missing field at §12.6 validation, unexpected shape | **halt at boot**; at runtime: lock trading + banner — never parse-through, never silent-zero |
| `ex.limit` | 429 | backoff + jitter; budget in tokens, not retries; RATE LIMITS tab shows pressure |
| `ex.server` | 5xx streak | circuit breaker (below) → lock trading until probe succeeds |
| `ex.ws` | WS drop, stale `seq` | REST book polling fallback per §12.9 (governor P1 class); banner; reconnect per §12.7 |
| `book.gap` | gap in delta stream, overflow | §12.9: drop + resnapshot repair; counted in telemetry; torn books unpublishable by construction |
| `gov.starved` | P0 demand alone approaches bucket capacity (§12.10) | **lock trading + STARVED banner** — the engine is over-provisioned for its tier; no scanner tuning fixes this (I11) |
| `llm.error` | timeout, malformed JSON, refusal | per-model cooldown, next model in ladder; all models down → **publish-only** (signals continue, no orders attempted — research never blocks the sweep) |
| `feed.stale` | no update > 2× configured interval | mark stale, exclude from context bundle, banner; analogs still served (point-in-time valid) |
| `db.write` | ledger/audit/memory write or fsync fail | ledger fail → **immediate trading lock** (I1: never trade on unverifiable state); audit/memory fail → buffer to disk queue, audit JSONL is the durable backstop (I7) |
| `disk.full` | ENOSPC on any store | lock trading + loud banner + copilot-informable |

**Circuit breakers** — per dependency (exchange REST, WS, each model, each feed): trip after `N` failures in a rolling window (default 5 in 60 s); open = block that dependency; half-open probe every 30 s with a single cheap call. Breaker state transitions emit events and render in AGENTS/OVERVIEW. Breakers **never** auto-unlock trading — only the risk ledger's boot-reconcile path (or an operator directive, still gate-respecting) re-arms placement after an exchange breaker.

**Backoff policy (uniform):** exponential, base 500 ms, ×2, cap 30 s, ±20% jitter — applied per bucket (rate limits), per endpoint (server errors), per model (LLM), per feed. No infinite retry without a breaker above it.

**Degradation ladder (what each failure deactivates, and what remains):**

| Failure | Trading | Research | Read plane | Memory/audit | Copilot |
|---|---|---|---|---|---|
| WS down | yes (REST books per §12.9, governor P1-scaled) | yes | REST-polling fallback | yes | yes |
| Governor CHOKE (§12.10) | yes (books may go stale → gate 4 SKIPs) | paused (publish-only) | sweep paused, hot set core-only | yes | yes |
| Governor STARVED (§12.10) | **locked** | paused | P0+P1 reserve only | yes | yes |
| One model down | yes | yes (ladder) | yes | yes | yes |
| All models down | **no attempts** (nothing to size) | **publish-only** | yes | yes | inform-only (answers from stores, no LLM) |
| Underwriter down | yes — static caps only + `UNDERWRITER_UNAVAILABLE` banner (I4) | yes | yes | yes | yes |
| Exchange read errors | **locked** past staleness thresholds | yes (cached books, marked stale) | last-known + staleness flags | yes | yes |
| Exchange auth fail | **locked** | yes | yes | yes | yes |
| Ledger write fail | **locked immediately** | yes | yes | buffer + queue | yes |
| Memory db fail | yes | yes (no analogs) | yes | buffer to audit (I7 backstop) | degraded answers, says so |
| TUI crash | yes | yes | yes | yes | yes (headless channels) |
| No `FREEINFERENCE_API_KEY` (v2.9) | yes | yes | yes | embedder disabled; deterministic `1.0` vectors only; no mixed index; boot logs active version | yes |
| Embed provider 429/timeout (v2.9) | yes | yes (analogs may lag) | yes | queue backs off with jitter; `AnalogQuery` returns no-analog for unembedded fingerprints; research continues | yes |
| Embed provider down > 5 min (v2.9) | yes | yes | yes | circuit opens; heartbeat shows `inflight=0` and rising `oldest_pending_age_s`; ONE `embed.degraded` per outage window | yes |
| Chat models down (v2.9) | **no attempts** | publish-only | yes | embedder keeps draining independently | inform-only |
| Embed vector version mismatch (v2.9) | yes | degraded no-analog | yes | hard error naming both versions; never silent mixing | yes |

**v2.9 degraded-mode details:** the embedder is read-plane only and never blocks the audit bus or sweep. `embed.jobs` evicts the oldest `pending` row (FIFO tail-drop) to `failed`/`queue_overflow` at `--embed-queue-cap`; superseded pending jobs are marked `done`/`superseded`. On worker boot and clean `SIGTERM`, stranded `inflight` rows reset to `pending` with `attempts` unchanged (intentional at-least-once resend). A partial provider embedding response (row count ≠ input texts) is rejected as a whole batch and retried idempotently — never position-mapped partially. Replay never calls the embedder.

**Hard-lock conditions (trading refuses until resolved; operator-informable, never auto-recovered by a blind retry):** ledger unreconciled or unwritable · auth invalid · runtime contract-validation failure · exchange breaker open · governor STARVED (§12.10) · boot safety fail (§18.5) · `disk.full` on the ledger.

**Acceptance tests (M3/M4, fault injection):** for each row of the error taxonomy, inject the failure via a mock/chaos harness and assert (a) the defined response occurred, (b) zero orders were placed while any hard-lock condition held, (c) a banner + bus events made it visible, and (d) recovery restored full function without state loss. A kill switch that never fires and a banner no one sees are both failures here.

## 19. Test & release plan (paper-first, confirmed)

| Phase | Deliverable | Exit criteria |
|---|---|---|
| M0 | Skeleton: types + exchange contract + audit + event schema | Boot against demo API: schema validation passes, endpoint-cost table built, auth/signing round-trip OK |
| M1 | Read plane: sweep, WS books + §12.9 book hub, §12.10 governor | scale validation (6M-book walk, live books) runs against **prod read-only** — the read plane observes prod freely (no money, no writes); demo soak covers everything else. §12.9 acceptance tests pass (load soak, gap injection, WS-kill, staleness); §12.10 governor tests pass (squeeze ladder, starvation probe, hysteresis, recovery ramp). **6M-book walk is batched** (`GET /markets` pages + `GET /markets/orderbooks` at batch 100): at flat 10-token/call ≈ 62k calls ≈ 620k tokens ≈ 52 min at Basic 200 tok/s — **but if orderbooks GET bills per item (§12.3 "batch = per-item cost"), it is ≈ 62M tokens ≈ 86 h; the actual cost is resolved from `/account/endpoint_costs` at boot before M1 planning relies on either number** (G24). Never 6M individual `GET /markets/{ticker}` fetches (≈ 83 h at 20 req/s) |
| M2 | Research: LLM stack + context | Structured signals with pass IDs |
| M2b | Memory plane: stores, embed agent, point-in-time queries, analog inference, §15.7 entity schema | Full-pipe capture verified on demo markets; no-lookahead test + §15.7.4 entity tests pass; analog query returns settled analogs + base rates |
| M2c | Copilot: CONSOLE chat, `--ask`, socket, inform/inject/directive, gate-integrity test | All §17.7 acceptance tests pass on demo (dormancy, read-only, injection, gate-integrity, audit) |
| M3 | Decision plane: pipeline + risk ledger | Pure `Decide` unit tests; restart drill passes; §18.7 fault-injection suite green |
| M4 | Write plane: execution + lifecycle | **pre-M4 spike:** enumerate `/account/endpoint_costs` on demo and prod(read-only) to confirm the V2 event-order family exists on demo; if demo lacks it, M4 write acceptance runs prod **read-only** + paper fills (no real orders). Paper fills, exits fire through `DecideExit` (§6.1, incl. E2/E3 acceptance), anti-martingale blocks; `DecideExit` included in the determinism hash; degradation ladder verified in dry-run. As of late Nov 2026 demo **does** expose the V2 event-order family, so the spike is expected to pass; the M6 canary remains the final write-path proof either way (G23) |
| M5 | Calibration live on paper | Freeze rule triggers on a deliberately bad lane; memory-seeded priors appear for new domains |
| M6 | Release: replay + soak + small live | Replay of v1 24h CSV blocks both killer trades; 48h demo soak (incl. copilot dormancy soak + governor choke soak); then **small live opens with a single 1-contract canary order per side** on the deepest market to (a) fit the fee formula (§9/G18) and (b) verify the V2 order round-trip + outcome-unknown protocol (§12.5) on a real fill — strategy orders only after the fit + reconcile check |

Each tab lands with the plane it renders: OVERVIEW/BANK/BOOKS from M1, AGENTS/TRADES from M2–M4, RATE LIMITS from M1, MEMORY from M2b, CONSOLE from M2c, CALIBRATION from M5. The console is exercised in every phase's acceptance run, so the operator is trained before real money is on.

### 19.1 Replay harness — the M6 release gate, normative

The harness (`replay/` package + `cmd` subcommand) is the proof of I3 and the gate to live money. It feeds historical inputs through the **real** `Decide`/`DecideExit` — no reimplementation, no test-mode shortcuts.

**Inputs**
- v1 fixtures: `docs/trade-orders-24h.csv`, `docs/trade-settlements-24h.csv`, `docs/raw_exchange_*.json` — plus, from M2 on, our own recorded audit JSONL days (the primary replay source going forward; the v1 CSV is the legacy adapter).
- **Synthetic calibrated days (fixture-generated — the positive-control set):** a calibration-populated lane (`n ≥ --min-calibration-n`, `p_cal` set, **not frozen per §8**) with **implied orderbooks hugging each order's price**, replaying (a) the NOAKAMARA stack, (b) the RSOATM ladder, and (c) one clean in-caps order. These fixtures exercise gates 3–8 with real books so the cap/anti-martingale assertions are **non-vacuous** — the v1 raw fixtures alone (no books, no calibration) prove "didn't trade", never "traded correctly up to the caps".
- A `replay manifest` (JSON): fixture paths, initial `RiskState` (equity $25, fresh ledger), clock mode, expected-assertion set.

**Reconstruction rules (v1 CSV adapter)**

| v1 data | v2 type | Rule |
|---|---|---|
| order row (ticker, side, price, count, ts, status) | `Decision` input | each *placed* order is offered to `Decide` as if freshly proposed |
| row ts | clock | harness clock advances monotonically; no wall-clock reads (I3) |
| settlements CSV | `SettlePayload` + calibration record | applied in ts order after decisions |
| book state at decision time | `Book` | from `raw_exchange_*.json` where present; **if absent, gate 4 (book sane) treats it as unsane → decision must be SKIP** — a fixture gap may never be turned into a permissive default |
| v2-recorded days (audit JSONL) | `Book` | each decision/exit's book input is the **forced `book.record` referenced by its `correlation_id`** (§12.9.4 / §14 — `DecisionPayload.BookSeq` / `ExitDecisionPayload.BookSeq`) — **never the nearest periodic sample**; `BookSeq` is a cross-check only, since exchange `seq` resets on reconnect/resubscribe |
| v1 probabilities | `Signal.PYesRaw` | `PYesCal` unset → lane treated as below `--min-calibration-n` → **gate 3 must deny** (this is the intended outcome: v1's uncalibrated p=0.95 read cannot trade under v2) |
| underwriter verdicts | `UnderwritePlan` | v1 recorded none → replay runs gates 1–8 under the **null plan** (pass-through advisor). Assertions must hold *without* underwriter help — the pure gates alone must block the killer trades. For v2-recorded days, recorded `underwrite.plan` events are injected verbatim. |

**Assertions (all must pass; each is a named check in the report)**
1. **NOAKAMARA cap:** cumulative accepted contracts on `KX…NOAKAMARA41-12` ≤ `--market-cap-contracts` (3) across the *entire* stream, including simulated restarts (the harness inserts ledger reloads at each v1 process boundary).
2. **Anti-martingale:** every RSOATM-family bid whose price is > `--anti-martingale-cents` (5¢) below the ledger's `last_fill_price` for that ticker is denied unless the fixture provides a pass that is **both** ≥ `--reentry-min-age` after that `last_fill_at` **and** carries a changed context fingerprint (AND rule, gate 7 — a same-context re-pass seconds later does not count).
3. **Daily caps:** exposure never exceeds `--max-daily-exposure` at any point in the stream, and gross realized losses never reach `--max-daily-loss` (the realized-loss drawdown stop).
4. **Calibrated-or-silent:** zero orders accepted from lanes with `n < min-calibration-n` (the whole v1 stream qualifies — so the correct v2 replay of v1's day places **zero** orders; the assertions above are the belt, this is the suspenders).
5. **Determinism (I3):** two runs produce byte-identical decision sequences (golden hash of decisions committed as a fixture).
6. **Ledger survival:** at each simulated restart boundary, the post-reload `RiskState` equals the pre-kill state exactly.
7. **Positive control (on the synthetic calibrated day):** a clean calibrated order on a fresh in-caps market IS accepted — the pipeline is a gate chain, not a pass-through to zero (without this, assertions 1–6 would pass vacuously on an engine that refuses everything).

**Output & CI:** the harness emits a JSON report — per-input decisions (gate failed, reason, correlation id), per-assertion pass/fail, exposure timeline — written to the audit stream and to a fixture directory. It runs in CI (`go test -race -tags=replay -count=1 ./...`) and is the **M6 exit criterion**; small-live approval requires a green replay on both the v1 CSV and the latest recorded soak day.

**The v2 release gate remains:** feed the v1 24-hour order CSV through `Decide` — the NOAKAMARA stack must stop at ≤ 3 contracts and every RSOATM re-bid after a 5¢ adverse move must be denied.


### 19.2 Atomic WAL Snapshot (v2.10, adopted)

`replay.CaptureSnapshot(ctx, SnapshotOptions{FromAuditDir, FromMemoryDB, FromBaseline, OutDir}) (SnapshotManifest, error)` captures a running soak without disturbing it:

- **Path cleaning & isolation refusal.** All paths are cleaned and absolutized. `OutDir` is a hard error when it equals, is inside, or contains any source path (`FromAuditDir`, `FromMemoryDB` and its directory, `FromBaseline`) or the live soak defaults `~/.kalshi/data` / `~/.kalshi/logs`. Refusal happens before any write.
- **WAL-safe SQLite copy.** `FromMemoryDB` is opened read-only (`?mode=ro`) with pure-Go `modernc.org/sqlite` (`CGO_ENABLED=0`) and copied with `VACUUM INTO '<OutDir>/memory.db'` — never a raw file copy of an active WAL database. The output DB is verified with `PRAGMA integrity_check` == `"ok"`; `VectorCount` is `SELECT count(*) FROM vector_records` (0 when the table is absent).
- **Line-bounded JSONL copy.** Every `*.jsonl` in `FromAuditDir` is copied complete-line-by-complete-line into `<OutDir>/audit/`; a partial/unterminated trailing line from a mid-flush soak log is skipped gracefully. `EventCount` counts complete events copied; `AuditSHA256` hashes the copied JSONL bytes (filenames sorted).
- **Atomic manifest.** `<OutDir>/snapshot_manifest.json` is written via tmp + fsync + rename: `schema_version: "v2.10"`, `captured_at`, `source_run_id`, `source_commit`, `demo_only: true`, `event_count`, `vector_count`, `audit_sha256`, `memory_db_sha256` (plus `audit_files` / `baseline_copied` when present).
- **CLI:** `kalshi sim snapshot` (`--from-audit-dir`, `--from-memory-db`, `--from-baseline`, `--out` required, `--json`); prints the manifest summary or JSON and exits non-zero on path overlap or integrity failure. `TestCaptureSnapshotConcurrentWAL` writes concurrently to a WAL SQLite DB during the snapshot and asserts `integrity_check == ok`, `DemoOnly == true`, populated hashes, skipped partial trailing line, and clean overlap refusals.

### 19.3 V2 Audit-Tape Replay & TUI Playback (v2.10, adopted)

`replay.RunSim(ctx, SimConfig) (SimReport, error)` replays a recorded v2 audit JSONL directory (reusing `audit_source.go`):

- **Strict timestamp order (I9, no lookahead).** All `*.jsonl` files (sorted by filename) are decoded and stable-sorted by `TS`; `From`/`To` (inclusive) and `MaxEvents` slice the ordered tape before replay.
- **Modes & budget.** `offline` (default) makes **zero network/paid calls** and never invokes `EvalHook`. `live-llm`/`live-all` invoke the cost-metered `EvalHook`; `BudgetUSD` (default 0.50) is enforced strictly — on breach a single `sim.budget_reached` is emitted and all further paid calls stop cleanly while event replay continues. `EnableWeb` defaults false; the CLI prints an I9 lookahead warning when enabled.
- **Determinism.** `SimHash` is the SHA-256 over the ordered header + decision/exit/plan/settle/book trace + simulated fill trace; two offline runs over the same tape produce identical `SimHash`. `SimReport` reports mode, hash, events replayed, buys, fills, sim PnL/fees, max drawdown, peak exposure, budget spent/reached, and gate-reject/underwriter-veto histograms.
- **Audit isolation.** `RunSim` never writes to `AuditDir`; `sim.started`/`sim.summary`/`sim.budget_reached` go only to a non-empty `SimAuditDir`, which is refused if it overlaps `AuditDir` or the live default dirs.
- **CLI wiring.** `kalshi replay --audit-dir ...` leaves the v1 `--csv`/`--verify-golden` (`934739fe…`)/`--json` path untouched and bit-identical when `--audit-dir` is empty. Headless emits `SimReport` (JSON or summary); `--tui` runs the Bubble Tea console (`"sim"`, `--tui-theme` default `foxnet`) with `OnEvent` wired to the console and `WaitStep` to the playback controller (`baseDelay = 50ms`), runs `RunSim` in a goroutine, and on TUI exit cancels the sim context, waits for `RunSim`, and prints the final summary. Default `--speed` is `0` headless and `10.0` with `--tui`.
- **Playback `WaitStep` seam.** `tui.SimPlaybackController` adds `SetSpeed(v)` (clamp `[0.5, 50]`), `SetProgress(current, total)` (`Active = total > 0`), and `WaitStep(ctx, idx, total, baseDelay)`: updates progress; while paused blocks until unpaused, `StepOnce()` releases exactly one step (buffered `stepCh` size 1), or `ctx.Done()`; while running sleeps `time.Duration(float64(baseDelay)/speed)` with `ctx.Done()` cancellation. Locks are held only for state reads/mutations (nothing blocks under the mutex).

### 19.4 Depth-Bounded Paper-Fill Sim (v2.10, adopted)

`replay.PaperBookSim` is a conservative sim-only execution engine that never touches live `risk_state.json`:

- **Depth-bounded fills at `book_seq`.** Orders fill against recorded top-of-book depth up to the available contracts; partial fills leave the remainder **resting** at the limit until a later `book.update` crosses it, bounded by that update's depth (one depth budget per update). Zero-depth books never fill — no infinite liquidity.
- **Slippage & fees.** `SlippageCents` defaults to 1 and is applied adversely (buy pays ask + slip, sell receives bid − slip), clamped to the limit and `[0, 1]`. Kalshi taker fee per fill: `ceil(700 · C · P · (1 − P)) / 10000`.
- **Accounting.** Tracks sim realized PnL, total fees, net-equity max drawdown, peak gross exposure, positions, fill log, resting orders, `GateRejectsByGate map[uint8]int`, and `UWVetoesByReason map[string]int`; settlement realizes `(outcome − entry_avg) · count` for outcome `0..1`.
- **Driver mapping.** `book.record`/`book.update` update the sim book; approved `pipeline.decision` BUY/SELL submits orders; failed-gate decisions increment `GateRejectsByGate`; `underwrite.plan` vetoes increment `UWVetoesByReason`; non-HOLD `pipeline.exit` sells the held position; `settle` settles at the mapped outcome. `TestPaperBookSimPartialFillAndFees` and `TestRunSimBudgetCeiling` cover the acceptance surface.
