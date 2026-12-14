# Kalshi-Engine

**Complete specification and build review of `kalshi-scan` — an autonomous Kalshi prediction-market trading engine.**

`kalshi-scan` is a Go engine that researches prediction markets with Gemini 4 / OpenRouter Gemma-4 + a free-model router, streams live order books over WebSocket, injects real-world context (weather, sports injuries, FX, ISS, earthquakes) into every active book, sizes and vets each bet with an LLM underwriter, and executes real money on Kalshi — with a live TUI and a background schema sweeper walking the entire board.

> ⚠️ This repo is the **specification and post-mortem**, not the trading binary. The engine source lives at
> [`github.com/Foxnet-Lab/kalshi-scan`](https://github.com/Foxnet-Lab/kalshi-scan).

## Contents

- **`SPEC.md`** — the full spec: architecture, every component, the runtime configuration, the 24-hour operational record, every trade the engine made (55 orders / 10 settlements), what worked, what didn't, the loss decomposition, and prioritized recommendations.
- **`docs/trade-orders-24h.csv`** — all 55 orders from the 24h window (exchange-authoritative).
- **`docs/trade-settlements-24h.csv`** — all 10 settlements with per-market P/L.
- **`docs/raw_exchange_*.json`** — raw exchange API snapshots (orders / settlements / positions / balance) taken 2026-12-14 02:36 UTC.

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