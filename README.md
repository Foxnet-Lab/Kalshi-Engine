# Kalshi-Engine v2 — The Quantum-Backed Prediction-Market Machine

<p align="center">
  <img src="assets/kalshi-engine-banner.jpg" alt="FOXNET Kalshi-Engine — Quantum-Backed Forecasting" width="100%"/>
</p>

> **You bring the conviction. The engine brings the edge: live order books, a four-plane research stack, an underwriting brain that vetoes 4,800 bad bets so you don't have to — and an off-exchange *IBM Quantum* kernel that scores settled history while the market sleeps.**

Kalshi-Engine is a ground-up, paper-first autonomous trading engine for Kalshi prediction markets, built as a single **CGO-free static Go binary** plus an **isolated IBM Quantum (Qiskit) prior worker**. It streams every book over WebSocket, injects real-world context from **six canonical Kalshi `/live_data/*` endpoints** (weather index + calibrations, milestone game stats, event live data, batch, forecast percentiles — the FX/econ/injury/ISS context feeds land with the deep researcher), routes research through a three-stage LLM ladder with per-model circuit breakers (vendor providers are wiring-in-progress — publish-only today), sizes and vets each bet under a budgeted underwriter, and remembers **everything** — every trade, every claim, every settled outcome — in a WAL-backed memory plane it can replay at any point in time (I7/I9).

It also ships with a per-agent (`RESEARCH`/`VERIFIER`/`COMMUNICATOR`/`UNDERWRITER`/`FEEDS`/`EMBEDDER`/`COPILOT`) multitab lipgloss TUI on six tabs — **`CONSOLE`, `MEMORY`, `AGENTS`, `STATUS`, `TRADES`, `CALIBRATION`** — a dormant operator copilot on a `0600` Unix socket, and a token-budget governor that throttles the whole pit under choke.

---

## 🧠 The Four Planes (all real, all in `code/`)

<p align="center">
  <img src="assets/four-planes.jpg" alt="Four Planes — Read • Decision • Research • Memory — Zero CGO" width="100%"/>
</p>

| Plane | What it does | Status |
|---|---|---|
| **Read** | Book hub (seq-gapped stream, snapshot-first WS client, REST fallback sweeper), 6 canonical `/live_data/*` endpoints, QPU prior loader | ✅ M1-M2 shipped |
| **Decision** | Pure `Decide()` gates 1–10 + `DecideExit()` E1–E5, durable risk ledger, §8 calibration / §8.1 forward-only edge policy, lane freeze sentinels, sizing, exits | ✅ M3 + M5 shipped |
| **Research** | Context assembler → Researcher → Communicator → Verifier pipeline, deterministic rule solver, v2 budgeted underwriter (I4) | ✅ M2 shipped |
| **Memory** | Pure-Go SQLite WAL stores (append-only, trigger-enforced), entity resolution (§15.7), analog vectors, §15.8 hypothesis/reflection loop, piece-of-the-past replay | ✅ M2b + M5 shipped |
| **Operator** | Copilot (inform / inject / two-phase directives, `0600` socket) + 6-tab multitab lipgloss TUI (`CONSOLE`/`MEMORY`/`AGENTS`/`STATUS`/`TRADES`/`CALIBRATION`) with live telemetry attachment | ✅ M2c + M5 shipped |
| **Write** | `ExecutionGateway`: single boundary for real orders under the §18.5.1 three-key gate, V2 order lifecycle, paper fills/exits, kill switch, graduation ladder | ✅ M4 shipped (paper-first; live canary pending) |

<p align="center">
  <img src="assets/win-the-edge.jpg" alt="Win the Edge. Prove It Forward. — Paper-First • Three-Key Gate • Full Audit Replay" width="100%"/>
</p>

> **Honesty clause, because these are *gambling* markets:** the engine is **paper-first by default** (I8). Real orders require the full §18.5.1 three-key arming + `--allow-real` stack — nothing touches a live account by accident. M3–M5 are implemented and race-tested; M6's deterministic replay gate, demo preflight probe, and soak/canary runbook are in place, while the 48h demo soak and 1-contract live canary remain pending gates before live sizing. Everything below runs in dry-run unless explicitly armed.

---

## ⚛️ THE QUANTUM EDGE — `qpu-worker/` + the engine seam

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

## 🏆 Scoreboard — what's already shipped

| Milestone | Delivered | Proof it works |
|---|---|---|
| **M0 boot** | Signed client, contract validation, endpoint-cost table, tier discovery, WS probe | `go run ./cmd/kalshi --no-net` boot smoke, offline-clean |
| **M1 streaming** | Book hub (stream-seq gap detection, dirty-all repair), persistent WS client (reconnect ladder, pre-ack diff queues, terminal-error re-arm), sweeper (P2 cursor walk), governor levers | `go test -race -count=20 -cpu=1,2,4` on app/exchange — clean |
| **M2 research** | Context assembler, 6 canonical `/live_data/*` endpoints (weather venue + calibrations, milestone game_stats, event live data, batch, forecast percentiles — `explode:true` query parity), 3-stage LLM ladder with circuit breakers + cooldowns (vendor providers upcoming — publish-only today), deterministic rule parser (zero-LLM), budgeted underwriter v2 (I4, persisted, fail-open) | Live-wire fixture tests vs `Foxnet-Lab/kalshi` `specs/openapi.yaml` |
| **M2b memory** | Pure-Go SQLite WAL (`modernc.org/sqlite`), append-only stores enforced by triggers, §15.7 entity schema (aliases, transitive merges, supersession), 8-dim versioned vectors, analog inference + priors (I9 no-lookahead) | Verbatim audit-JSONL recovery test (I7), offline `--rebuild-index` |
| **M2c operator** | Dormant copilot (inform/inject/two-phase directives, lazy-TTL affirms, `0600` socket, `--ask`/`--confirm`), 6-tab multitab lipgloss TUI (`CONSOLE`/`MEMORY`/`AGENTS`/`STATUS`/`TRADES`/`CALIBRATION`) | All five §17.7 gating scenarios race-clean |
| **M3 decision** | Pure `Decide()` gates 1–10 + `DecideExit()` E1–E5, durable atomic risk ledger (`risk_state.json` v2), §8.1 forward-only edge policy, three-key live arming + `KILL_SWITCH`, graduation ladder | Gate/exit/restart/resilience tests + `-race -count=20` clean |
| **M4 write** | ExecutionGateway single boundary, V2 order lifecycle, paper fills/exits via `DecideExit`, anti-martingale blocks, exchange backstops (order groups/exit triggers) | Write-plane race/acceptance tests (disjoint `feat/m4-write-plane` workstream, integrated pre-merge) |
| **M5 calibration** | §8 live calibration lanes (`ECE`/`Brier`/ROI), lane freeze wildcard sentinels, add-β `Calibrate` + memory-seeded priors, §15.8 hypotheses/reflections, `TRADES`/`CALIBRATION` tabs + telemetry attachment | Deterministic `Calibrate` + sentinel tests, memory prior tests, race-clean TUI telemetry |
| **M6 release** | §19.1 deterministic replay harness (v1 CSV, v2 audit JSONL, synthetic control, 7 assertions, golden SHA-256), `kalshi replay` CLI, `demo-preflight` read-only probe, soak/canary runbook | 48h demo soak + 1-contract live canary pending (`docs/SOAK-CANARY-RUNBOOK.md`) |

**Build cred:** `CGO_ENABLED=0 go build ./cmd/kalshi` → a static ELF with zero C. Every handoff gate: `go vet`, `go test -race -count=1 ./...`, `go test -race -tags=replay -count=1 ./...`, `go test -race -count=20 -cpu=1,2,4`, `make test-qpu`, and the `--no-net` boot.

---

## 🎯 M3 → M6 status & release path

The v2.7/v2.8 normative additions are now implemented (not "next"):

1. **§8.1 — Forward-Only Edge Policy (M3/M5 shipped):** the edge ledger counts **only** trades settled strictly after placement (`settle_ts > placed_at`). Small-sample floors (`<5` slice / `<10` lane) refuse to emit rules; negative ROI or Brier-worse-than-entry freezes a slice with `capital_weighted_roi` surfaced in the `CALIBRATION` tab; frozen lanes emit a wildcard sentinel so unseen series/buckets are blocked by Gate 3. No backtest, no backfill, no priors — nothing but forward-settled reality — ever waives the floor.
2. **§18.5.1 — Three-Key Live Arming + Kill-Switch File (M3/M4 shipped):** real orders need `KALSHI_LIVE=true` **and** `execution.live: true` in config **and** `dry_run == false` (+ `--allow-real`) at the single ExecutionGateway boundary — zero implicit bypasses. A `KILL_SWITCH` file in the working directory halts every new entry mid-cycle and emits a durable `system.kill_switch` audit event. Every lane graduates `paper → probation → live` on forward-only proof.
3. **§15.8 — Falsifiable Hypothesis & Reflection Loop (M5 shipped):** every filled directional entry auto-files a `hypotheses` row (linked to its `research_pass_id` + `context_fingerprint`); on settle, the engine appends a `hypothesis_resolutions` row, computes `brier_delta`, and writes a terse `reflections` lesson — up to **3 prior lessons** for the same series/domain flow back into the research prompt (point-in-time, `tied_out=true` only, covered by `PromptHash`). The engine literally learns from its own misses, in front of its own model, with receipts.

**Remaining M6 release gates:** run the **48h Demo soak** with live telemetry review, then the **1-contract live canary** per side (fee fit + V2 round-trip + reconcile) following [`docs/SOAK-CANARY-RUNBOOK.md`](./docs/SOAK-CANARY-RUNBOOK.md). The §19.1 v1 24h CSV replay gate — replay the historic 55-order/10-settlement diary through the v2 pipeline with 0 accepted orders, NOAKAMARA cap, RSOATM anti-martingale AND-rule, daily caps, determinism golden hash, restart survival, and synthetic positive control — is green in CI (`go test -race -tags=replay -count=1 ./...`).

Relevant reading: [`AGENTS.md`](./AGENTS.md) (engineering rules + handoff gates), [`contracts/qpu_priors.schema.json`](./contracts/qpu_priors.schema.json) (the shared quantum-artifact contract), [`docs/CODE-M0.md`](./docs/CODE-M0.md) (status), [`docs/SOAK-CANARY-RUNBOOK.md`](./docs/SOAK-CANARY-RUNBOOK.md) (M6 pre-flight, 48h soak, three-key arming, canary), and the canonical wire specs at [`Foxnet-Lab/kalshi`](https://github.com/Foxnet-Lab/kalshi) (`specs/openapi.yaml` + `specs/asyncapi.yaml`).

---

## 🚀 Quickstart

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
go run ./cmd/kalshi --base https://external-api.demo.kalshi.co \
  --key-id <KALSHI_ACCESS_KEY> --key-file <pem> --m1 --m2
go run ./cmd/kalshi --ask "inform:any NFL injury news?"   # copilot, no TUI needed
go run ./cmd/kalshi --rebuild-index                # rebuild the analog index from the audit log (I7)
# the QPU feed is a signed-REST seam — requires creds (run it from the repo
# root paths, or add --no-net if you only want the loader to no-op):
go run ./cmd/kalshi --qpu-feed ../artifacts/qpu_priors.json --qpu-lane-mode shadow
```

---

## 📚 The Bible

- **`BUILD-SPEC-V2.md`** — the v2 ground-up rebuild spec: invariants I1–I11, the pure `Decide()` gate chain, risk ledger, calibration (§8), memory plane (§15), token-budget governor (§12.10), dormant copilot (§17), replay harness (§19.1). v2.6 decisions locked; **v2.7+v2.8 proposed revision** adopts §8.1 / §15.8 / §18.5.1 / §10.4 (web-search seam) / §10.5 (change-gated batching).
- **`docs/QPU-ENHANCEMENT-SPEC.md`** — the full quantum-prior seam: mandates, invariant matrix, worker isolation.
- **`SPEC.md`** — the v1 post-mortem that started it all: 55 orders, 42 fills, **−$13.73** in 24h, and the three failure classes every design decision here exists to kill (un-enforced caps, overconfident sizing on the biggest bets, an underwriter that froze the pit on vetoes).

---

## ⚠️ Responsible-operator note

This is a **prediction-market betting engine**, not a savings account. It is **paper-first by design** (I8), shipping with dry-run as the default and live trading locked behind the three-key gate §18.5.1 + `--allow-real`. The edge is fought for in the calibration lane before it ever reaches a size — that discipline is the whole point. Trade what you can afford to lose; the engine will not protect you from your own limits, and the v1 diary is a constant reminder of why the caps are enforced against the *live account*, not local memory.

**Win the edge. Prove it forward. Learn out loud.**