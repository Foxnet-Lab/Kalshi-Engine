# M0 Skeleton — status & review map

**M0 of `BUILD-SPEC-V2.md` §19:** *"Skeleton: types + exchange contract + audit + event schema."*
Code lives under `code/` (module `kalshi-v2`) per §4. **v2.7+v2.8 spec** (v2.6 decisions locked + proposed §8.1/§15.8/§18.5.1/§10.4/§10.5) + artifact-review follow-up fixes.

## What's here (vs spec)

| Code | Spec | Status |
|---|---|---|
| `internal/domain/types.go` (+ test) | §5 core model + §14 event schema + typed payloads | mirrors spec; `*float64` bids (B4), `EvExitDecision`, `BookSeq` linkage, `DirectivePayload.RequestID/Status` |
| `internal/audit/audit.go` (+ tests) | §14 event bus + per-UTC-day JSONL | Lossy/Durable delivery classes; fsync-batched **under the write lock**; bounded LRU day-handle cache; publish-after-close errors; per-boot `run_id` (wired in main) |
| `internal/exchange/client.go` (+ tests) | §12.2 signing, §12.3 costs, §12.6 boot validation, §12.8 telemetry | Ed25519/RSA-PSS/OpenSSH key detect; **0600 enforced**; passphrase via `KALSHI_KEY_PASSPHRASE`; query-strip pre-sign; docs-shape `endpoint_costs` (+`default_cost` fallback, both-keys-missing hard fail); **template cost matching** (concrete `/orders/{id}` paths); nested `[0]` field asserts + empty-group deferral; **fills group**; **rate-limit header probe**; typed `ErrClockSkew` (no blind retry); every call publishes `ratelimit` via bus Publisher |
| `internal/exchange/governor.go` (+ tests) | §12.10 (M0 buckets + M1 ladder) | continuous-refill Read/Write buckets; P0–P4 static reserve floors; ctx-aware blocking admission; every `authedGet` acquires tokens; **choke ladder (0–4) by headroom, release hysteresis (2 windows), STARVED on P0 saturation (I11), `governor.decision` events, lever notifications** |
| `internal/exchange/tier.go` (+ test) | §18.6 tier discovery | tier table (§12.3); discovery sources: `endpoint_costs.tier` → `X-Kalshi-Tier` header → fallback w/ banner; `SetTier` reconfigures governor budgets |
| `internal/exchange/wsprobe.go` (+ tests) | §12.1/§12.7 WS + user-ws boot probe | signed handshake over `{ts}GET/trade-api/ws/v2`; market host `orderbook_delta` round-trip; user host `fill`/`user_orders` accepted AND `orderbook_delta` rejected with **error 8** (allow-list locked); WARN-only at boot (streaming is M1); `DeriveWSURLs` |
| `cmd/kalshi/main.go` | §18.3/§18.5 boot safety, §19 M0 | base = scheme+host, empty path (B1); dry-run gating; `--no-net` needs no creds; wires bus→client telemetry; contract + header probe + costs + tier + WS probe at boot; `--tier`/`--ws-url`/`--user-ws-url`/`--ws-probe` flags |

## Verified (go1.27.5 linux/arm64)

- `go vet ./...`, `go build ./...`, `go test ./...` — green.
- Default boot (`--no-net`) runs; per-boot random `run_id`.
- Regression tests lock every artifact-review fix: docs-shape costs, renamed-field
  hard fail (names the field, other groups served), empty-group deferral, nil-bid
  round-trip, RSA-PSS vector, template costs, unknown-kind error, clock-skew
  no-retry (exactly 1 request), 0600 perms, header probe present/absent, governor
  reserve floors + refill, per-call telemetry, publish-after-close, bounded day
  cache, durable-never-dropped.
- `-race`: the review sandbox was VMA-limited (Android kernel, TSan needs 48-bit
  VMA, kernel has 39). **`go test -race ./...` now passes locally on this dev
  host AND runs on standard linux CI** (`.github/workflows/ci.yml` — the
  canonical race run; `make test-go-race`).

## Remaining TODOs (in order)

1. **Demo creds → true demo boot** (§19 M0 exit criterion; prod read-only boot
   verified — demo shape parity must be proven, not assumed, §12.6).
2. WS **streaming** hub (reconnect, deltas, conflation, hot set, book store) —
   the §12.9 pipeline; the boot probe is done, the hub is M1 (adopt SBE + `use_yes_price`
   + `market_positions`/`market_lifecycle_v2` channels per docs/API-OPPORTUNITIES.md).
3. Governor lever → app cadence wiring (sweep cadence / hot-set size / REST poll
   as the lever ladder §12.10) — `governor.SetLevers` is ready, the sweep/books
   wiring lands with M1.
4. Encrypted PKCS#8 keys (OpenSSH passphrase supported today).
5. Replay harness against the v1 CSV (§19.1) — with research/decision stubs (M2–M3).
6. **M4 write-plane backstops** (docs/API-OPPORTUNITIES.md #1): order groups,
   `cancel_order_on_pause`, native exit triggers, `exchange_index` echo.
7. `/live_data/weather|milestone|events` feeds + `/historical/*` for the deep
   researcher / memory plane (API-OPPORTUNITIES #5–#6, M2).

## Review-applied (2026-12-15, verified live)

- `DiscoverTier` now queries **`GET /account/limits`** (`usage_tier` + live
  per-second budgets) before the costs-field/header sources.
- Template cost matching handles Kalshi's live `:param` and `*endpoint` syntax
  (orders `2`, cfbenchmarks `50`); static overrides for `/events` and
  `/markets/trades` = 50; balance charges its own 1/s zero-burst bucket.

## M3 wiring status (2026-12-16, after M3-SPEC + M3-HOTFIX-1)

The M3 decision-plane packages are **standalone-tested with their own acceptance
suites**; wiring into the live read/write loop is an **M4 item**. What is wired
today vs. what is test-only:

| Package | Standalone tests | Wired in `cmd/kalshi` production path? |
|---|---|---|
| `internal/pipeline` (`Decide` Gates 1–10, `DecideExit` E1–E5) | yes (pure, deterministic, QPU shadow/active/frozen, exact fee) | **no** — pure functions, called nowhere at runtime yet |
| `internal/risk` (ledger `risk_state.json` v2, arming, KILL_SWITCH, graduation, §18.7 breakers) | yes (restart drill, three-key, kill-switch, graduation, fault injection, concurrent `-race -count=20`) | **partial** — `Open`/`Reconcile`/`Run` boot wiring + flags present; no live fills/settles feed it yet |
| `internal/exchange/p0getters.go` (`Inventory` → `risk.Inventory`) | yes (verbatim fixtures, signed positions, cursor paging, int64 `ts`) | **partial** — consumed by the boot reconcile only |
| `internal/calib` (§8.1 forward-only edge policy) | yes (5/10 floors, frozen, forward-only) | **no** — `EdgePolicies` populate `RiskState` via `SetLaneCalibration`, not yet driven by a live sample stream |
| `internal/memory/hypotheses.go` (§15.8) | yes (append-only, open/resolve, ≤3 reflection injection) | **no** — `RecordHypothesis`/`ResolveHypothesis` call sites land with the M4 research loop |
| `internal/embed` (`resolveHypotheses` on `EvSettle`) | yes | **no** — event-driven, fires when a settle event flows |
| `internal/research` (web seam §10.4 + batching §10.5) | yes (routing, TTL cache, change gate, event-level Researcher sharing) | **no** — `PlaneOptions.Web` populated from env keys, `BatchRead` unused at runtime |

**Exact M4 wiring points** (single-writer boundary for each):
`pipeline.Decide` + `pipeline.DecideExit` → the execution gateway; `calib.EdgePolicy.Record` on fills → `Ledger.SetLaneCalibration`; `Ledger.Graduate` on lane floors; `Ledger.RecordFill`/`RecordSettle` from the sweeper/WS fill stream (dedup via `seen_settlements`); `memory.Store.RecordHypothesis`/`ResolveHypothesis` from the research loop + `EvSettle`; `research.Pipeline.BatchRead` from a change-gated market watcher.

## M4 wiring status (2026-12-17, after BUILDER-A-SPEC)

The M4 write plane is now **wired** (branch `feat/m4-write-plane`): the six
M3 single-writer boundaries run through ONE `write.ExecutionGateway` +
`risk.Ledger` via `app.WireM4` (see table below for the 6). `exchange`
gained the signed V2 order endpoints (`POST/DELETE/PUT /portfolio/orders`,
`order_groups/create`, `with_exit_trigger`, §12.5 `ReconcileOrder`) with
verbatim fixtures; `kernel` risk ledger snapshots now correctly clone the
CalibN/EdgePolicies/LaneTiers maps (pre-existing copy bug fixed — Gate 3
calibration is observable). `internal/calib`, `internal/replay`,
`internal/tui` untouched.

| # | Boundary | Wiring |
|---|---|---|
| 1 | `Decide` / `DecideExit` → gateway | `M4Runtime.EvaluateAndDispatch` / `EvaluateExit` (paper-sim when not armed) |
| 2 | `calib.EdgePolicy.Record` → `Ledger.SetLaneCalibration` | `OnSettle` completes the §8.1 sample; `pushCalibration` throttled map push |
| 3 | `Ledger.Graduate` | `graduationCheck` (lane n ≥ 10 + Brier skill) per settle |
| 4 | `Ledger.RecordFill` / `RecordSettle` | `Gateway.OnFill` / `OnSettle` (seen_settlements dedup, I7) |
| 5 | `RecordHypothesis` / `ResolveHypothesis` | `recordHypothesis` on entry fills; `OnSettle` resolves open hypotheses |
| 6 | `research.Pipeline.BatchRead` | change-gated `QueueMarkets` → §10.5 batcher (batch-max + flush window) |

## How to run

```
cd code
go test ./...
go run ./cmd/kalshi --key-id <KALSHI_KEY_ID> --key-file ~/.ssh/id_ed25519            # demo (needs demo creds)
go run ./cmd/kalshi --base https://external-api.kalshi.com --key-id <ID> --key-file <K>  # prod read-only
go run ./cmd/kalshi --no-net                                                            # offline compile check
```
