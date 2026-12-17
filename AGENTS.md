# AGENTS.md — Foxnet-Lab/Kalshi-Engine

## Team & Loop Roles
- **Executive (Human):** Sets priorities, approves architectural changes, and signs off on merges.
- **Project Director (Orchestrator):** Triages audits against `BUILD-SPEC-V2.md`, writes unified Markdown implementation specs, grades diffs, and patches this file.
- **Antigravity (Kalshi API Specialist):** Audits `Kalshi-Engine` against `Foxnet-Lab/kalshi` for API bugs, spec drift, and underutilized endpoints/WS channels. Outputs findings using `docs/AUDIT-TEMPLATE.md`.
- **OpenCode (Builder):** Implements approved specs on feature branches, runs verification checks, and opens diffs/PRs.

## Normative Sources
- `BUILD-SPEC-V2.md` (v2.7+v2.8 proposed revision — adopts §8.1, §15.8, §18.5.1, §10.4 (web-search seam), §10.5 (change-gated batching); v2.6 decisions remain locked) is the source of truth for the four-plane architecture (Read, Decision, Write, Memory), invariants I1–I11, pure `Decide()` gate chain, token-budget governor (§12.10), and replay harness (§19.1).
- `docs/CODE-M0.md` tracks scaffold status and remaining M0/M1 tasks.
- `contracts/qpu_priors.schema.json` + `docs/QPU-ENHANCEMENT-SPEC.md` govern the offline QPU artifact-drop seam. Never couple runtime trading logic directly to Python/Qiskit; `code/` must fall back 100% classically if `artifacts/` is missing or stale.

## Engineering Rules
- **Minimalism & Safety:** Keep `code/` a static single-binary Go module (`kalshi-v2`). No root dependencies, no bloat, and zero destructive commands against live accounts or hardware.
- **Contract Discipline:** Any change to an artifact schema in `contracts/` must keep Draft-07 validation passing in both Go and Python tests.
- **Atomic Drops:** Runtime outputs written to `artifacts/` (gitignored) must use write-to-`*.tmp` then atomic rename.
- **Live-Wire Schema Parity:** All `exchange`, `sweep`, `research` (`/live_data/*`), and `cmd/kalshi` (`/events`, `/markets`) parsers and test fixtures must be verified against `Foxnet-Lab/kalshi` `specs/openapi.yaml` before handoff — string-encoded `*_fp` / `*_dollars` price-qty pairs (e.g. `[["0.4200","13.00"]]`), `status: "active"` on `/markets`, `yes_dollars` / `no_dollars` keys on `/markets/orderbooks`, AsyncAPI `update_subscription` envelopes (`action` + `sids` + `market_tickers`), logical `clock` vs epoch `sending_ts_ms` on WS frames, `EventData`/`Market.rules_primary` on `/events`, the `live_data.*` envelopes (`timeseries[]`, `calibrations[]`, `live_data.details`, `pbp.periods[]`, `live_datas[]`, `forecast_history`), query-array serialization (`explode: true` repeated keys vs CSV, plus `maxItems` caps on `/markets/orderbooks` and `/live_data/batch`), placeholder resolution (`{milestone_id}`/`{event_ticker}`/`{city}`) against live targets, and the `/historical/*` seam — `/historical/cutoff` decodes `GetHistoricalCutoffResponse.market_settled_ts` (never a `{"cutoff":...}` scalar), `/historical/markets` rows are `Market.status == "finalized"` (never query-filtered on `"settled"`), and `Market.result == "scalar"` resolves via `settlement_value_dollars` (clamped `[0,1]`; `""`/unparseable rows are void-skips, never fabricated `0.5`) (M2BC-AUD-06); feeds with no active target are skipped, never requested with literal `{...}` paths (M2-HOTFIX §6). Never use simplified float/key mocks (M1-HOTFIX §6).
- **Shared Feature & Prompt Parity:** Any context field added to `Context.Fingerprint` (feeds, memory facts, settled analogs) must ALSO be rendered in `Context.Prompt` (covered by `PromptHash`), and query-time feature encoders must share the exact function/version as index-time encoders (`embed.EncodeVector`/`embed.HashF`, `vector_version`) — never divergent hand-rolled encoders (M2BC-AUD-01).
- **Wiring Integration Tests:** Every runtime orchestrator package (`internal/app`, `cmd/kalshi`) must have `-race` integration tests covering end-to-end wiring before handoff (M1-HOTFIX-3 §6) — e.g. sweeper → hub → WS initial subscribe from empty boot, lever cadence scaling, and lifecycle shutdown paths. Concurrent boot/reconnect tests in `internal/app` and `internal/exchange` must pass `go test -race -count=20 -cpu=1,2,4` (M1-HOTFIX-4 §7).
- **Verification Before Handoff:** Every code change must pass:
  - `make test-go-race` (`go vet ./...` and `go test -race ./...` inside `code/`)
  - `make test-qpu` (`pytest` inside `qpu-worker/` if QPU/contract files changed)
  - `go run ./cmd/kalshi --no-net` boot smoke check

## Self-Improvement Rule
If an audit or PR review uncovers repeated drift, missing invariants, or a recurring test gap, propose a minimal diff to `AGENTS.md` alongside the fix.