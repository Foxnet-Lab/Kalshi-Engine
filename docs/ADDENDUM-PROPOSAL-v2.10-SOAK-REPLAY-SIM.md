# Addendum Proposal — v2.10: Soak Snapshot, V2 Audit-Tape Sim & Interactive TUI Playback

**Status:** ADOPTED in BUILD-SPEC-V2.md v2.10.
**Target spec:** `BUILD-SPEC-V2.md` (v2.10).
**Planes touched:** Replay/Ops (snapshot + simulator), Audit events, TUI playback, CLI. **No** Write-plane or risk change; the paper sim never touches live `risk_state.json`.
**Author:** build session, 2026-12-18. **Prerequisite:** v2.9 adopted build + 48h Demo soak tape (`v2.0.0-rc1` soak left untouched).
**Supersedes:** nothing. **Extends:** §19.1 replay harness, §13 TUI, §14 audit events, §18.3 CLI flags.

---

## 1. Motivation

1. **The soak is unreadable while it is running.** Copying `memory.db` with a raw file copy while the soak holds an active WAL database risks a torn copy; there was no atomic snapshot operation and no manifest binding the copied audit bytes to the copied vector store.
2. **Recorded v2 days could not be simulated.** The replay harness replays the v1 CSV and verifies the golden decision hash, but did not replay our own v2 audit JSONL days through a conservative paper-fill simulator with an isolated audit trail and a strict paid-call budget.
3. **The Bubble Tea TUI had no sim transport.** The v2.10 SIM-B playback controller had pause/resume/speed/step state but no seam to block the simulator loop, so the operator could not actually pause or single-step a replayed tape.

The addendum adds no new plane, no new invariant, and no relaxation of any existing one. It extends the replay harness (§19.1), the audit event schema (§14), the operator console (§13), and the CLI (§18.3).

---

## 2. Invariant impact

| Invariant | Impact | How it is preserved |
|---|---|---|
| **I3** replay exactness | **touched** | audit tape is loaded through `audit_source.go` and replayed in strict timestamp order (stable sort, I9); offline mode makes zero network/paid calls and emits a deterministic `SimHash` (SHA-256 over the decision/fill trace) |
| **I7** audit self-sufficiency | **touched** | snapshot copies audit JSONL line-bounded and hashes the copied bytes; `memory.db` is captured by WAL-safe `VACUUM INTO`; manifest records both hashes + `DemoOnly: true`; sim events are written **only** to an isolated `SimAuditDir`, never to the source `AuditDir` |
| **I9** point-in-time, no lookahead | **preserved** | events replay in strict timestamp order; `--sim-enable-web` is off by default and prints an explicit I9 lookahead warning when enabled; offline mode never evaluates externally |
| **I8** dry-run default | **none** | paper simulator is sim-only and never touches live `risk_state.json`; `CapturedAt` / manifest `DemoOnly: true` make snapshot provenance explicit |
| **I1 / I2 / I4 / I5 / I6** | **none** | no decision/gate/risk mutation; the paper fill engine exists only in `internal/replay` |

**Non-negotiable:** `no_side_position` is not referenced by this addendum and must not be modified. `CGO_ENABLED=0` is preserved throughout — SQLite access uses pure-Go `modernc.org/sqlite`; no new dependency is introduced. The running `v2.0.0-rc1` (`be84822`) Demo soak is untouched.

---

## 3. §19.2 Atomic WAL Snapshot

`replay.CaptureSnapshot(ctx, SnapshotOptions{FromAuditDir, FromMemoryDB, FromBaseline, OutDir}) (SnapshotManifest, error)`:

- **Path cleaning + refusal.** All paths are cleaned and absolutized. `OutDir` is a hard error when it equals, is inside, or contains any source path (`FromAuditDir`, `FromMemoryDB` and its directory, `FromBaseline`) or the live soak defaults `~/.kalshi/data` / `~/.kalshi/logs`. Refusal happens before any write.
- **WAL-safe SQLite copy.** Open `FromMemoryDB` read-only (`?mode=ro`) with `modernc.org/sqlite` and run `VACUUM INTO '<OutDir>/memory.db'` (never a raw file copy of an active WAL database). Verify `PRAGMA integrity_check` == `"ok"` on the output DB; `VectorCount` comes from `SELECT count(*) FROM vector_records` (0 when the table is absent).
- **Line-bounded JSONL copy.** Every `*.jsonl` in `FromAuditDir` is copied to `<OutDir>/audit/` one complete JSON line at a time; a partial/unterminated trailing line from a mid-flush soak log is skipped gracefully. `EventCount` is the number of complete events copied; `AuditSHA256` is the SHA-256 of the copied JSONL bytes (filenames sorted).
- **Atomic manifest.** `<OutDir>/snapshot_manifest.json` is written via tmp + fsync + rename with:
  - `schema_version: "v2.10"`, `captured_at` (UTC), `source_run_id`, `source_commit`, `demo_only: true`
  - `event_count`, `vector_count`, `audit_sha256`, `memory_db_sha256` (plus `audit_files`, `baseline_copied` when present).
- **CLI:** `kalshi sim snapshot` (`--from-audit-dir` default `~/.kalshi/logs/audit`, `--from-memory-db` default `~/.kalshi/data/memory.db`, `--from-baseline` default `~/.kalshi/soak-v2.baseline.json`, `--out` required, `--json`). Prints the manifest summary or JSON; exits non-zero on path overlap or integrity failure. The default baseline is omitted when absent and not explicitly passed; an explicitly passed missing baseline is an error.

---

## 4. §19.3 V2 Audit-Tape Replay & TUI Playback

`replay.RunSim(ctx, SimConfig) (SimReport, error)` replays a recorded v2 audit JSONL directory:

- **Input & ordering.** Loads every `*.jsonl` (sorted by filename) through the shared `audit_source.go` decoder and sorts events in **strict timestamp order** with a stable sort (I9 — no lookahead; equal timestamps keep file/line order). `From`/`To` (inclusive) and `MaxEvents` slice the ordered tape before replay.
- **Modes.** `offline` (default) makes **zero network/paid calls**; `live-llm`/`live-all` invoke the optional cost-metered `EvalHook`. `BudgetUSD` (default **0.50**) is a strict ceiling: when spent reaches the budget, `sim.budget_reached` is emitted once and all further paid calls stop cleanly (the event replay itself continues). `EnableWeb` defaults false; enabling it prints an I9 lookahead warning on the CLI.
- **Determinism.** `SimHash` is the SHA-256 over the ordered mode/header + per-event decision/exit/plan/settle/book trace + every simulated fill trace. Two offline runs over the same tape produce the identical `SimHash`. `SimReport` includes mode, sim hash, events replayed, buys, fills, sim PnL/fees, max drawdown, peak exposure, budget spent/reached, gate-reject histogram, underwriter-veto histogram, and timestamps.
- **Audit isolation.** `RunSim` **never writes to `AuditDir`**. `sim.started`, `sim.summary`, and (on breach) `sim.budget_reached` are emitted only into `SimAuditDir` when non-empty, and `SimAuditDir` is refused if it overlaps `AuditDir` or the live default dirs.
- **CLI wiring (`kalshi replay`).** Existing `--csv` / `--verify-golden` (`934739fe…`) / `--json` behavior is untouched and bit-identical when `--audit-dir` is empty. With `--audit-dir`: headless runs `RunSim` and emits `SimReport` (JSON or clean summary); `--tui` starts the Bubble Tea console (`"sim"`, `--tui-theme` default `foxnet`), wires `OnEvent` to the console and `WaitStep` to the playback controller (`baseDelay = 50ms`), runs `RunSim` in a goroutine, and on TUI exit cancels the sim context, waits for the goroutine, and prints the final summary. Default `--speed` is `0` headless and `10.0` with `--tui`.
- **TUI playback seam (`tui.SimPlaybackController`).** Adds `SetSpeed(v)` (clamped to `[0.5, 50]`), `SetProgress(current, total)` (`Active = total > 0`), and `WaitStep(ctx, idx, total, baseDelay)`: updates progress; while paused blocks until unpaused, `StepOnce()` releases exactly one step (buffered `stepCh` size 1), or `ctx.Done()`; while running sleeps `time.Duration(float64(baseDelay)/speed)` with `ctx.Done()` cancellation. All operations take the mutex only for the state mutation or read — nothing blocks under the lock.

---

## 5. §19.4 Depth-Bounded Paper-Fill Sim

`replay.PaperBookSim` is sim-only and never touches live `risk_state.json`:

- **Depth-bounded fills.** Orders fill against the recorded top-of-book at `book_seq` up to the recorded available depth; a partial fill leaves the **remainder resting** at its limit price until a later `book.update` crosses it (also bounded by that update's depth — one depth budget per update). A zero-depth book never fills (zero infinite liquidity).
- **Slippage.** `SlippageCents` defaults to **1** and is applied adversely (buys pay ask + slip, sells receive bid − slip), clamped to the order's limit price and `[0, 1]`.
- **Kalshi fees.** Taker fee per fill is `ceil(700 · C · P · (1 − P)) / 10000` (integer ten-thousandths, matching the pipeline fee math).
- **Accounting & telemetry.** Tracks realized sim PnL, total sim fees, net equity max drawdown, peak gross exposure, open/closed positions, fill log, resting orders, `GateRejectsByGate map[uint8]int`, and `UWVetoesByReason map[string]int`. Settlement credits `(outcome − entry_avg) · count` for outcome `0..1`.
- **Driver event mapping.** `book.record`/`book.update` update the simulated top-of-book; approved `pipeline.decision` BUY/SELL submits orders; `underwrite.plan` with non-`none` veto increments `UWVetoesByReason`; failed-gate decisions increment `GateRejectsByGate`; `pipeline.exit` (non-HOLD) sells the held position; `settle` settles at the mapped outcome.

---

## 6. §14 Sim & Snapshot Events

```go
const (
    EvSimStarted       EventType = "sim.started"        // v2.10 §19.3 — emitted only into isolated SimAuditDir
    EvSimSummary       EventType = "sim.summary"        // v2.10 §19.3 — deterministic SimHash + totals
    EvSimBudgetReached EventType = "sim.budget_reached" // v2.10 §19.3 — paid-eval ceiling hit; further paid calls stop
)

type SimStartedPayload struct { Mode, SourceDir, SnapshotSHA256 string; Speed, BudgetUSD float64; DemoOnly bool }
type SimSummaryPayload struct { SimHash string; EventsReplayed, Buys, Fills int; SimPnLUSD, SimFeesUSD, BudgetSpentUSD float64 }
type SimBudgetReachedPayload struct { BudgetUSD, SpentUSD float64; EventsReplayed int }
```

Sim events are written as JSONL day files `<SimAuditDir>/YYYY-MM-DD.jsonl` using the event's UTC timestamp and are **never** written into the source soak `AuditDir`. `DemoOnly` is always `true` for sim/snapshot output.

---

## 7. §18.3 CLI Flags (v2.10 additions)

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

---

## 8. Acceptance & gates

- `TestCaptureSnapshotConcurrentWAL` — concurrent WAL writer during snapshot; output `integrity_check == ok`; `DemoOnly == true`; manifest hashes populated; partial trailing line skipped; path-overlap refusals (including live `~/.kalshi/data`) cleanly errored.
- `TestRunSimOfflineDeterministicHash` — two runs on a v2 audit JSONL fixture yield identical `SimHash`, zero eval/network calls, strict timestamp order, `From`/`To`/`MaxEvents` slicing, isolated `SimAuditDir` emission, no sim events in source dir.
- `TestPaperBookSimPartialFillAndFees` — depth-bounded partial fill, resting remainder crossed by later update, slippage, exact fee deduction, PnL/drawdown/peak-exposure accounting, zero-depth guard, settlement.
- `TestRunSimBudgetCeiling` — `live-llm` hook stops immediately on ceiling and emits exactly one `sim.budget_reached`; under-budget run emits none.
- `TestWaitStepPauseStepAndCancel` (`-race`) — `WaitStep` blocks while paused, releases one step on `StepOnce`, resumes via `TogglePause`, unblocks cleanly on `ctx` cancel.
- `TestRunCLISimAuditDirHeadlessJSON` — `--audit-dir` headless JSON report and `SimHash` determinism, slicing, and unchanged `--verify-golden` `934739fe…` / PASS.
- Gates: `CGO_ENABLED=0 go build ./cmd/kalshi ./cmd/demo-preflight`; `go vet ./...`; replay golden bit-identity `934739fe764b7db3f01bbf56ca3e980e0bd19aa480a3c0e9ec8a1ca8aaaf3548` (`verdict PASS`); `go test -race -tags=replay -count=1 ./...`; `go test -race -count=20 -cpu=1,2,4 ./internal/replay ./internal/tui`; `./kalshi --no-net` exits 0; `make test-qpu` (`5 passed`).
