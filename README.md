# Kalshi-Engine

**Complete specification and build review of `kalshi-scan` — an autonomous Kalshi prediction-market trading engine.**

`kalshi-scan` is a Go engine that researches prediction markets with Gemini 4 / OpenRouter Gemma-4 + a free-model router, streams live order books over WebSocket, injects real-world context (weather, sports injuries, FX, ISS, earthquakes) into every active book, sizes and vets each bet with an LLM underwriter, and executes real money on Kalshi — with a live TUI and a background schema sweeper walking the entire board.

> ⚠️ This repo is the **specification and post-mortem**, not the trading binary. The engine source lives at
> [`github.com/Foxnet-Lab/kalshi-scan`](https://github.com/Foxnet-Lab/kalshi-scan).

## Contents

- **`SPEC.md`** — the v1 post-mortem: architecture, every component, the 24-hour operational record, every trade (55 orders / 10 settlements), what worked, what didn't, loss decomposition, prioritized fixes.
- **`BUILD-SPEC-V2.md`** — the v2 ground-up rebuild spec (invariants I1–I11, four planes, pure `Decide` gate chain, risk ledger, calibration, memory plane, book hub, token governor, dormant copilot, replay harness). v2.6 decisions locked; **v2.7 proposed revision** adds §8.6 / §15.8 / §18.5.1.
- **`docs/QPU-ENHANCEMENT-SPEC.md`** + **`code/internal/read/qpu_loader.go`** + **`qpu-worker/`** — the offline IBM Quantum prior seam: a standalone Qiskit worker drops an atomic `qpu_priors.json` artifact (quantum-kernel probabilities over settled history) which the Go engine ingests via one Read Plane loader + a `qpu.priors` bus event — zero runtime QPU dependency, strict classical fallback. Shared contract: `contracts/qpu_priors.schema.json` (validated by both Go and Python tests).
- **`docs/`** — trade CSVs (24h), raw exchange snapshots, M0 code status, review passes.
- **`code/`** — the v2 Go module skeleton (M0: `domain` / `audit` / `exchange` / `read`), build-tested, `go test ./...` green.

## Quickstart

```
make test        # go vet+test (code/) AND pytest (qpu-worker/), both green
make qpu-aer     # offline worker on the sample dataset -> artifacts/qpu_priors.json
make qpu-ibm     # (needs IBM Quantum Open Plan creds) same, on real hardware
```

## TL;DR of the review

| | |
|---|---|
| Equity at window start | ~$25 |
| Equity now | **$11.30** |
| Settled P/L (24h, 10 markets) | **−$13.73 gross** (−$14.89 incl. $1.16 fees) |
| Orders / fills | 55 orders, 42 filled ($23.84) |
| Single biggest loss | **−$10.50** — 21 × $0.50 on one NFL market, stacked across ~15 engine restarts because risk caps counted in-memory per-process state, never the live Kalshi position |

Three failure classes: **(1) caps not enforced against the live account, (2) overconfident probabilities on the exact bets sized largest, (3) an LLM-underwriter gate that froze trading after the morning burst** (vetoing ~4,800 candidates, one placement in the afternoon, pulled minutes later).

See `SPEC.md` §6–§9 for the full evidence and the prioritized fix list.