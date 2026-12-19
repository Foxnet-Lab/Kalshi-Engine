# Kalshi-Engine v2 — The Quantum-Backed Prediction-Market Machine

<p align="center">
  <img src="assets/kalshi-engine-banner.jpg" alt="FOXNET Kalshi-Engine — Quantum-Backed Forecasting" width="100%"/>
</p>

> **You bring the conviction. The engine brings the edge: live order books, a four-plane research stack, an underwriting brain that vetoes 4,800 bad bets so you don't have to — and an off-exchange *IBM Quantum* kernel that scores settled history while the market sleeps.**

Kalshi-Engine is a ground-up, paper-first autonomous trading engine for Kalshi prediction markets, built as a single **CGO-free static Go binary** plus an **isolated IBM Quantum (Qiskit) prior worker**.

It streams every book over WebSocket, injects real-world context from **six canonical Kalshi `/live_data/*` endpoints** (weather index + calibrations, milestone game stats, event live data, batch, forecast percentiles), routes research through a three-stage LLM ladder with per-model circuit breakers, sizes and vets each bet under a budgeted underwriter, and remembers **everything** — every trade, every claim, every settled outcome — in a WAL-backed memory plane it can replay at any point in time (I7/I9).

It also ships with an interactive **Bubble Tea TUI** (`--tui`, `--tui-theme`) on six tabs — **`CONSOLE`, `MEMORY`, `AGENTS`, `STATUS`, `TRADES`, `CALIBRATION`** — with four themes (`foxnet`, `tokyo-night`, `catppuccin`, `high-contrast`), responsive breakpoints, mouse/touch support, and an inline `/` copilot prompt — alongside the dormant operator copilot on a `0600` Unix socket and a token-budget governor that throttles the whole pit under choke.

Research and embeddings run on five built-in OpenAI-compatible LLM providers (OpenRouter, FreeInference, Google AI Studio, OpenCode Zen, OpenCode Go) with env-only API keys, six built-in web search APIs (`web.exa`, `web.linkup`, `web.brave`, `web.tavily`, `web.serper`, `web.tinyfish`) with priority failover, batched LLM research, and pluggable hosted embeddings (`bge-m3` over a crash-safe SQLite queue, deterministic offline default).

---

## The Four Planes (all real, all in `code/`)

<p align="center">
  <img src="assets/four-planes.jpg" alt="Four Planes — Read • Decision • Research • Memory — Zero CGO" width="100%"/>
</p>

- **Read** — Book hub (seq-gapped stream, snapshot-first WS client, REST fallback sweeper), 6 canonical `/live_data/*` endpoints, QPU prior loader. `M1-M2 shipped`
- **Decision** — Pure `Decide()` gates 1–10 + `DecideExit()` E1–E5, durable risk ledger, §8 calibration / §8.1 forward-only edge policy, lane freeze sentinels, sizing, exits. `M3 + M5 shipped`
- **Research** — Context assembler → Researcher → Communicator → Verifier pipeline, deterministic rule solver, v2 budgeted underwriter (I4), opt-in LLM underwriter advisor, 6-provider web search failover (`exa → linkup → brave → tavily → serper → tinyfish`), §10.6 transport batching + bounded fan-out, 5-provider OpenAI-compat router (zero external SDKs), research-first SlotArbiter. `M2 + v2.9 + WIRE-MERGE shipped`
- **Memory** — Pure-Go SQLite WAL stores (append-only, trigger-enforced), entity resolution (§15.7), analog vectors, §15.8 hypothesis/reflection loop, piece-of-the-past replay, pluggable Embedder (deterministic 8-dim default or hosted bge-m3 1024-dim) backed by a durable embed_jobs queue. `M2b + M5 + v2.9 shipped`
- **Operator** — Interactive Bubble Tea TUI (`--tui`, 4 themes, responsive landscape/portrait/mobile layout, mouse/touch tabs + wheel scroll, inline `/` copilot prompt, sim playback controls) + LLM/search-grounded copilot (inform / inject / two-phase directives, `0600` socket). `M2c + M5 + v2.10 shipped`
- **Write** — `ExecutionGateway`: single boundary for real orders under the §18.5.1 three-key gate, V2 order lifecycle, paper fills/exits, kill switch, graduation ladder. `M4 shipped (paper-first; live canary pending)`

<p align="center">
  <img src="assets/win-the-edge.jpg" alt="Win the Edge. Prove It Forward. — Paper-First • Three-Key Gate • Full Audit Replay" width="100%"/>
</p>

> **Honesty clause, because these are *gambling* markets:** the engine is **paper-first by default** (I8). Real orders require the full §18.5.1 three-key arming + `--allow-real` stack — nothing touches a live account by accident.

M3–M5 are implemented and race-tested. M6's deterministic replay gate, demo preflight probe, and soak/canary runbook are in place, while the 48h demo soak and 1-contract live canary remain pending gates before live sizing. Everything below runs in dry-run unless explicitly armed.

---

## THE QUANTUM EDGE — `qpu-worker/` + the engine seam

<p align="center">
  <img src="assets/quantum-priors.jpg" alt="Off-Exchange Quantum Priors — Zero Runtime QPU Dependency" width="100%"/>
</p>

Yes, actual quantum. Kalshi-Engine doesn't punt the hard part to a hype slide — it runs **Quantum Kernel priors on IBM Quantum hardware** (Open Plan) over the settled history, and it does it *without ever touching the trading loop*:

```
         settled history
              │
   qpu-worker/ (Qiskit, out-of-band)          ← trains strictly on SETTLED outcomes (I9)
              │  atomic qpu_priors.json drop (schema-validated by BOTH Go & Python)
              ▼
   code/internal/read/qpu_loader.go           ← ONE Read Plane seam, podium-grade guards
              │  qpu.priors bus event (as_of_ts, expires_at, backend, job_id, sha256)
              ▼
   §8 calibration lane (qpu_kernel): shadow → active
```

- **Zero runtime QPU dependency.** The Go binary never imports quantum libraries, never waits on a queue, never touches IBM APIs. Missing, stale, malformed, or **look-ahead-dated** priors? Rejected with a named `qpu_feed_*` code and the engine runs **100% classical** without a hiccup.
- **I9 point-in-time discipline, enforced in the loader:** every prior carries `as_of_ts` / `expires_at` — the loader refuses anything dated in the future (lookahead) or already expired (staleness). No peeking.
- **I7 audit, byte-for-byte:** every ingested artifact (IBM `job_id`, backend, shots, SHA-256) lands in the audit JSONL, so a replay re-executes the *event*, not the QPU.
- **Shadow → active lane:** new priors score in §8 calibration only; they earn the right to influence `Decide()` only when the lane stays calibrated (ECE/net-Brier gates) — the model must *prove* itself before it touches a size.
- **Make it so:**
  ```bash
  make qpu-aer    # offline worker on the sample dataset → artifacts/qpu_priors.json
  make qpu-ibm    # same pipeline, real IBM Quantum hardware (Open Plan creds)
  ```

---

## Scoreboard — what's already shipped

- **M0 boot** — Signed client, contract validation, endpoint-cost table, tier discovery, WS probe. `go run ./cmd/kalshi --no-net` boot smoke, offline-clean.
- **M1 streaming** — Book hub (stream-seq gap detection, dirty-all repair), persistent WS client (reconnect ladder, pre-ack diff queues, terminal-error re-arm), sweeper (P2 cursor walk), governor levers. `go test -race -count=20 -cpu=1,2,4` on app/exchange — clean.
- **M2 research** — Context assembler, 6 canonical `/live_data/*` endpoints, 3-stage LLM ladder with circuit breakers + cooldowns, deterministic rule parser (zero-LLM), budgeted underwriter v2 (I4, persisted, fail-open). Live-wire fixture tests vs `Foxnet-Lab/kalshi` `specs/openapi.yaml`.
- **M2b memory** — Pure-Go SQLite WAL (`modernc.org/sqlite`), append-only stores enforced by triggers, §15.7 entity schema, 8-dim versioned vectors, analog inference + priors (I9 no-lookahead). Verbatim audit-JSONL recovery test (I7), offline `--rebuild-index`.
- **M2c operator** — Dormant copilot (inform/inject/two-phase directives, lazy-TTL affirms, `0600` socket, `--ask`/`--confirm`), 6-tab multitab lipgloss TUI. All five §17.7 gating scenarios race-clean.
- **M3 decision** — Pure `Decide()` gates 1–10 + `DecideExit()` E1–E5, durable atomic risk ledger (`risk_state.json` v2), §8.1 forward-only edge policy, three-key live arming + `KILL_SWITCH`, graduation ladder. Gate/exit/restart/resilience tests + `-race -count=20` clean.
- **M4 write** — ExecutionGateway single boundary, V2 order lifecycle, paper fills/exits via `DecideExit`, anti-martingale blocks, exchange backstops (order groups/exit triggers). Write-plane race/acceptance tests.
- **M5 calibration** — §8 live calibration lanes (`ECE`/`Brier`/ROI), lane freeze wildcard sentinels, add-β `Calibrate` + memory-seeded priors, §15.8 hypotheses/reflections, `TRADES`/`CALIBRATION` tabs + telemetry attachment. Deterministic `Calibrate` + sentinel tests.
- **M6 release** — §19.1 deterministic replay harness (v1 CSV, v2 audit JSONL, synthetic control, 7 assertions, golden SHA-256), `kalshi replay` CLI, `demo-preflight` read-only probe, soak/canary runbook. 48h demo soak + 1-contract live canary pending (`docs/SOAK-CANARY-RUNBOOK.md`).
- **v2.9 & 5-provider LLM stack** — §10.6 batched Researcher transport (`--llm-batch-request-size`) + per-item fallback + batch-parse circuit breaker, bounded per-strike fan-out (`--llm-fanout`) with deterministic phase-major emission (I3/I7), §15.9/§15.10 pluggable `bge-m3` embedder + crash-safe `embed_jobs` queue + `embed.heartbeat`, §15.10.4 research-first `SlotArbiter`, and 5 built-in OpenAI-compatible providers (`openrouter`, `freeinference`, `google`, `opencode_zen`, `opencode_go`) with env-only keys. `Merged on main; race + replay golden green.`
- **Bubble Tea TUI & 6-provider web search** — Full Bubble Tea (`v1.3.11`) + Bubbles (`v0.21.1`) TUI (`--tui`, `--tui-theme`), 4 semantic themes (`foxnet`, `tokyo-night`, `catppuccin`, `high-contrast`), 3 responsive breakpoints (`≥120` / `72–119` / `<72`), mouse/touch tab clicks + wheel scroll, inline `/` copilot prompt (`inform:`/`inject:`/`directive:`/`confirm:`), 6 env-only web search APIs with failover (`exa → linkup → brave → tavily → serper → tinyfish`), and opt-in I4-compliant LLM underwriter advisor.
- **v2.10 soak-replay sim & TUI playback** — WAL-safe `kalshi sim snapshot` (`VACUUM INTO` + `PRAGMA integrity_check` + path-overlap refusal + `demo_only: true` manifest), `kalshi replay --audit-dir ...` (`offline` / `live-llm` / `live-all`, depth-bounded `PaperBookSim`, deterministic `SimHash`), and interactive `--tui` playback (`Space` pause/resume, `[`/`]` speed `0.5×–50×`, `.` single-step).

**Build cred:** `CGO_ENABLED=0 go build ./cmd/kalshi` → a static ELF with zero C. Every handoff gate: `go vet`, `go test -race -count=1 ./...`, `go test -race -tags=replay -count=1 ./...`, `go test -race -count=20 -cpu=1,2,4`, `make test-qpu`, and the `--no-net` boot.

---

## M3 → M6 status & release path

The v2.7/v2.8 normative additions are now implemented (not "next"):

- **§8.1 — Forward-Only Edge Policy (M3/M5 shipped):** the edge ledger counts **only** trades settled strictly after placement (`settle_ts > placed_at`). Small-sample floors (`<5` slice / `<10` lane) refuse to emit rules; negative ROI or Brier-worse-than-entry freezes a slice with `capital_weighted_roi` surfaced in the `CALIBRATION` tab; frozen lanes emit a wildcard sentinel so unseen series/buckets are blocked by Gate 3. No backtest, no backfill, no priors — nothing but forward-settled reality — ever waives the floor.

- **§18.5.1 — Three-Key Live Arming + Kill-Switch File (M3/M4 shipped):** real orders need `KALSHI_LIVE=true` **and** `execution.live: true` in config **and** `dry_run == false` (+ `--allow-real`) at the single ExecutionGateway boundary — zero implicit bypasses. A `KILL_SWITCH` file in the working directory halts every new entry mid-cycle and emits a durable `system.kill_switch` audit event. Every lane graduates `paper → probation → live` on forward-only proof.

- **§15.8 — Falsifiable Hypothesis & Reflection Loop (M5 shipped):** every filled directional entry auto-files a `hypotheses` row (linked to its `research_pass_id` + `context_fingerprint`); on settle, the engine appends a `hypothesis_resolutions` row, computes `brier_delta`, and writes a terse `reflections` lesson — up to **3 prior lessons** for the same series/domain flow back into the research prompt (point-in-time, `tied_out=true` only, covered by `PromptHash`). The engine literally learns from its own misses, in front of its own model, with receipts.

**Remaining M6 release gates:** run the **48h Demo soak** with live telemetry review, then the **1-contract live canary** per side (fee fit + V2 round-trip + reconcile) following [`docs/SOAK-CANARY-RUNBOOK.md`](./docs/SOAK-CANARY-RUNBOOK.md).

The §19.1 v1 24h CSV replay gate — replay the historic 55-order/10-settlement diary through the v2 pipeline with 0 accepted orders, NOAKAMARA cap, RSOATM anti-martingale AND-rule, daily caps, determinism golden hash, restart survival, and synthetic positive control — is green in CI (`go test -race -tags=replay -count=1 ./...`).

Relevant reading:

- [`AGENTS.md`](./AGENTS.md) — engineering rules + handoff gates
- [`contracts/qpu_priors.schema.json`](./contracts/qpu_priors.schema.json) — the shared quantum-artifact contract
- [`docs/CODE-M0.md`](./docs/CODE-M0.md) — status
- [`docs/SOAK-CANARY-RUNBOOK.md`](./docs/SOAK-CANARY-RUNBOOK.md) — M6 pre-flight, 48h soak, three-key arming, canary
- [`docs/ADDENDUM-PROPOSAL-v2.10-SOAK-REPLAY-SIM.md`](./docs/ADDENDUM-PROPOSAL-v2.10-SOAK-REPLAY-SIM.md) — v2.10 soak-replay simulator & TUI playback addendum (adopted)
- [`Foxnet-Lab/kalshi`](https://github.com/Foxnet-Lab/kalshi) — canonical wire specs (`specs/openapi.yaml` + `specs/asyncapi.yaml`)

---

## v2.9 Research Batching, Embeddings & 5-Provider Stack

- **Five built-in AI providers (pure `net/http`, zero SDKs):**
  - `openrouter` — `OPENROUTER_API_KEY`, default `max_inflight: 4` (supports multi-slash IDs like `openrouter/google/gemma-4-31b-it:free`)
  - `freeinference` — `FREEINFERENCE_API_KEY`, default `max_inflight: 1` (shares `SlotArbiter` with `bge-m3`; decodes inline `usage.quota`)
  - `google` (Google AI Studio) — `GEMINI_API_KEY` (fallback `GOOGLE_API_KEY`), default `max_inflight: 4`
  - `opencode_zen` — `OPENCODE_API_KEY` (fallback `OPENCODE_ZEN_API_KEY`), default `max_inflight: 4`
  - `opencode_go` — `OPENCODE_GO_API_KEY` (fallback `OPENCODE_API_KEY`), default `max_inflight: 4`
  - Keys are **env-only** (never read from `config.json`, never logged or dumped to audit). Missing keys skip cleanly; zero keyed providers run in `publish-only` mode.
- **6 Web Search APIs (env-only, priority failover):** `EXA_API_KEY` (`web.exa`) → `LINKUP_API_KEY` (`web.linkup`) → `BRAVE_API_KEY` (`web.brave`) → `TAVILY_API_KEY` (`web.tavily`) → `SERPER_API_KEY` (`web.serper`) → `TINYFISH_API_KEY` (`web.tinyfish`). Keys are env-only, missing keys skip cleanly, and the failover searcher also powers `inform:` copilot grounding and the opt-in LLM underwriter advisor.
- **§10.6 Transport Batching & Bounded Fan-Out:** batches Researcher prompts (default `8`, range `1–16`) with mandatory per-item validation, individual fallback, verbatim `llm.batch` audit records (I7), and a per-provider batch-parse circuit breaker. Strike fan-out (default `4`, max `8`) emits sequentially in phase-major input order so replay stays bit-identical.
- **§15.9 / §15.10 Pluggable Embeddings & Durable Queue:** defaults to offline/replay-safe `deterministic` 8-dim vectors; `--embed-provider freeinference` enables hosted `bge-m3` (1024-dim, 8K per-text truncation) drained through a crash-safe SQLite `embed_jobs` queue with FIFO overflow protection and `embed.heartbeat` telemetry.
- **§15.10.4 Shared-Slot `SlotArbiter`:** when chat and embeddings share `freeinference`, live LLM research preempts background embeds with bounded fairness so single-slot concurrency is never breached.

---

## v2.10 Soak-Replay Sim & Bubble Tea TUI

- **Snapshot (`kalshi sim snapshot`):** takes a read-only WAL-safe copy (`VACUUM INTO` + `PRAGMA integrity_check`) of an audit dir and `memory.db` into an isolated `--out` directory (`demo_only: true` manifest, refuses path overlap with live dirs).
- **Replay & Sim (`kalshi replay --audit-dir ...`):** replays captured v2 audit streams through `Decide()`/`DecideExit()` and a depth-bounded `PaperBookSim` in `offline` (bit-deterministic `SimHash`), `live-llm` (budget-capped via `--sim-budget-usd`), or `live-all` (`--sim-enable-web`, prints I9 lookahead warning) modes. Isolated from live §8.1 calibration.
- **Interactive TUI (`--tui`, `--tui-theme`):** works on live `--m1` runs and `--audit-dir` sim playback (`Space` pause/resume, `[`/`]` speed `0.5×–50×`, `.` single-step, `/` copilot prompt, `t` theme cycle, `1`–`6` or click/tap tabs).

---

## Quickstart

```bash
make test            # fast gate: go vet+unit (code/) + qpu pytest
make test-go-race    # race-enabled Go suite (CI's canonical run) — run separately
make qpu-setup       # qpu-worker/.venv + dev deps (fresh clone)
make qpu-aer         # offline quantum-kernel priors → artifacts/qpu_priors.json
make qpu-ibm         # same, on real IBM Quantum hardware (Open Plan creds)
```

```bash
cd code
go run ./cmd/kalshi --no-net                       # offline boot smoke (dry-run) — no creds needed
go run ./cmd/kalshi replay --verify-golden         # §19.1 deterministic replay gate (golden SHA-256)
go run ./cmd/demo-preflight --json                 # read-only Demo status/balance/V2 endpoint-cost probe
go test -race -tags=replay -count=1 ./...          # full suite incl. build-tag replay assertions
# paper full-stack (M1+M2) against the demo env — needs --key-id/--key-file:
go run ./cmd/kalshi \
  --base https://external-api.demo.kalshi.co \
  --key-id <KALSHI_ACCESS_KEY> \
  --key-file <pem> \
  --m1 --m2
go run ./cmd/kalshi --ask "inform:any NFL injury news?"   # copilot, no TUI needed
go run ./cmd/kalshi --rebuild-index                # rebuild the analog index from the audit log (I7)
# the QPU feed is a signed-REST seam — requires creds (run it from the repo
# root paths, or add --no-net if you only want the loader to no-op):
go run ./cmd/kalshi \
  --qpu-feed ../artifacts/qpu_priors.json \
  --qpu-lane-mode shadow
```

```bash
# paper full-stack with live LLM provider + hosted bge-m3 embeddings:
export OPENROUTER_API_KEY="<key>"        # or FREEINFERENCE_API_KEY / GEMINI_API_KEY / OPENCODE_*
export FREEINFERENCE_API_KEY="<key>"     # also drives --embed-provider freeinference
# optional web-search keys (priority failover) — any of:
# BRAVE_API_KEY / EXA_API_KEY / TAVILY_API_KEY / SERPER_API_KEY / LINKUP_API_KEY / TINYFISH_API_KEY
export BRAVE_API_KEY="<key>"             # optional
# --tui opens the interactive Bubble Tea console; omit --tui for headless daemon logs
go run ./cmd/kalshi \
  --base https://external-api.demo.kalshi.co \
  --key-id <KALSHI_ACCESS_KEY> \
  --key-file <pem> \
  --m1 --m2 \
  --tui --tui-theme foxnet \
  --llm-batch-request-size 8 \
  --llm-fanout 4 \
  --embed-provider freeinference
```

```bash
# v2.10 soak-replay sim: WAL-safe snapshot + interactive TUI playback
go run ./cmd/kalshi sim snapshot \
  --out ~/.kalshi/sim-snap/soak1
go run ./cmd/kalshi replay \
  --audit-dir ~/.kalshi/sim-snap/soak1/audit \
  --tui --speed 10 --tui-theme foxnet
```

---

## The Bible

- **`BUILD-SPEC-V2.md`** — the v2 ground-up rebuild spec:
  - Invariants I1–I11, pure `Decide()` gate chain, risk ledger
  - Calibration (§8), memory plane (§15), token-budget governor (§12.10)
  - Dormant copilot (§17), replay harness (§19.1), v2.10 soak-replay sim + playback (§19.2–§19.4)
  - v2.6 decisions locked; **v2.7+v2.8** adopts §8.1 / §15.8 / §18.5.1 / §10.4 / §10.5; **v2.9** adopts §10.6 / §15.9–§15.10; **v2.10** adopts §19.2–§19.4 soak-replay sim

- **`docs/QPU-ENHANCEMENT-SPEC.md`** — the full quantum-prior seam: mandates, invariant matrix, worker isolation.

- **`SPEC.md`** — the v1 post-mortem that started it all: 55 orders, 42 fills, **−$13.73** in 24h, and the three failure classes every design decision here exists to kill (un-enforced caps, overconfident sizing on the biggest bets, an underwriter that froze the pit on vetoes).

---

## Responsible-operator note

This is a **prediction-market betting engine**, not a savings account. It is **paper-first by design** (I8), shipping with dry-run as the default and live trading locked behind the three-key gate §18.5.1 + `--allow-real`.

The edge is fought for in the calibration lane before it ever reaches a size — that discipline is the whole point. Trade what you can afford to lose; the engine will not protect you from your own limits, and the v1 diary is a constant reminder of why the caps are enforced against the *live account*, not local memory.

**Win the edge. Prove it forward. Learn out loud.**