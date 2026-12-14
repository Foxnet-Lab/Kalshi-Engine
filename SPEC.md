# Kalshi-Engine — Build Specification & 24-Hour Trade Review

**Date:** 2026-12-14 (window: 2026-12-13 08:35 UTC → 2026-12-14 02:35 UTC)
**System under review:** `kalshi-scan` — an autonomous Kalshi prediction-market trading engine (Go) with Gemini/OpenRouter research, live WebSocket books, a deep-research context injector, a vector-store inference agent, a bookie/underwriter gate, and real-money execution on a small ($25) live account.
**Primary codebase:** `github.com/Foxnet-Lab/kalshi-scan` (99 commits, monorepo incl. `kalshi-gemini-harness/` subtree).
**Data sources:** Kalshi exchange API snapshots (`/portfolio/orders|settlements|positions|balance`, pulled 02:36 UTC), `agent_space.json` (65 MB state file), and 14 engine log files covering the window (`live25.log … live38.log`), sweeper logs, plus the TUI/ops tooling.

---

## 1. Executive Summary

The engine is a complete, genuinely working research → decision → execution loop: live books over WebSockets, a two-agent research stack (Gemini/OpenRouter), an LLM bookie, a kNN vector inference agent, a deep-researcher that injects real-world context (weather, sports injuries, ISS, earthquakes, NOAA alerts) into every active market, a live TUI, and a schema sweeper that walks the whole board. It placed real money and mostly behaved conservatively **except for one catastrophic failure**:

> **The account lost $13.73 (gross) on settled markets in 24h — 76% of that (−$10.50) was a single NFL market where 21 contracts at $0.50 were stacked across ~15 engine restarts because every risk cap counted *in-memory per-process* state that reset on restart, never the live Kalshi position.**

Equity is now **$11.30** (cash $5.53 + open positions $5.77). Three compounding failure classes: **(1) risk caps not enforced against the live account, (2) structurally overconfident probability estimates on the exact bets that were sized largest, and (3) a trading pipeline that, after the morning burst, stopped trading almost entirely** — the LLM underwriter vetoed ~4,800 candidates in the recorded day, and the only fresh order after midday (18:35) was pulled minutes later when its edge collapsed.

---

## 2. Architecture

```
                        ┌────────────────────────────────────────────────────┐
                        │                   OPERATOR / TUI                    │
                        │   Dashboard (P1) · Agent Output (P2) · 6-row grid   │
                        └───────────────▲──────────────────▲──────────────────┘
                                        │ stderr tee/agentLog│
   ┌───────────────────┐   ┌────────────┴───┐   ┌───────────┴───────┐
   │  SCHEMA SWEEPER   │   │    ENGINE       │   │   VECTOR STORE     │
   │ tmux kalshi-sweep │──▶│  tmux kalshi-   │   │  (HNSW, embedded    │
   │ walk 6.2M books → │   │  engine         │   │   market snapshots) │
   │ schema.json       │   │  --dual-agent   │   └──────────▲─────────┘
   └───────────────────┘   └───────┬─────────┘              │ kNN inference
                                   │                        │
        ┌──────────────────────────┼────────────────────────┘
        ▼                          ▼                          ▼
   ┌─────────┐   ┌──────────────┐   ┌───────────────┐   ┌─────────────┐
   │ RESEARCH │   │ DEEP-RESEARCH│   │   EXECUTOR    │   │  UNDERWRITER│
   │ pipeline │──▶│ context into │   │  (gate chain) │──▶│  (LLM bookie│
   │ Gemini + │   │ every book   │   │               │   │   free/paid)│
   │ OR free  │   │ no-key APIs  │   └──────┬────────┘   └─────────────┘
   │ router   │   └──────────────┘          │ authed POST /orders
   └──────┬───┘                             ▼
          │                         ┌─────────────────┐
          ▼                         │  KALSHI EXCHANGE │  WS books (6k markets,
   ┌───────────────┐                │  (real money)    │  settlements, positions)
   │  AGENT SPACE  │◀───────────────┤                 │
   │ signals/orders│                └─────────────────┘
   │ ledger/audit  │   ┌───────────────────┐
   └───────┬───────┘   │  SETTLE ALARM     │ every 30s polls settlements,
           │           │  + settle-label   │ stamps outcomes into store
           └──────────▶└───────────────────┘
```

**Processes (at snapshot time):**
| Process | Session | Command shape | Purpose |
|---|---|---|---|
| Engine | `tmux kalshi-engine` | `kalshi-scan --dual-agent --vector-infer --dry-run=false …` | research + execution, ~12 req/s read budget |
| Sweeper | `tmux kalshi-sweep` | `kalshi-scan --schema --schema-loop … --schema-rpm 480` | walks the board for liquid targets, ~8 req/s |

Combined they fit the Kalshi Basic-tier 200 read tokens/s (≈20 req/s) budget: engine 120 tok/s, sweeper 480 rpm (8 req/s).

---

## 3. Component Specification

### 3.1 CLI / configuration (`main.go`)

All flags below are exact names/defaults from the current build. Env vars: `GEMINI_API_KEY`, `OPENROUTER_API_KEY`, `KALSHI_API_KEY_ID`.

| Flag | Default | Purpose |
|---|---|---|
| `--dual-agent` | off | run the live research+execution engine |
| `--dry-run` | **true** | simulate orders; production used `--dry-run=false` explicitly |
| `--agent-duration` | 15s | runtime; `0` = run until killed |
| `--space-file` | `~/.kalshi/data/agent_space.json` | shared agent-state persistence |
| `--tui` / `--tui-tick` | true / 1000ms | live dashboard heartbeat |
| `--targets-from-schema` | "" | targets from `schema.json` (GUARANTEED/TIGHT) |
| `--gemini-key` | env | AI Studio key → Decision-1 verifier + legacy transport |
| `--openrouter-key` | env | BYOK for Gemma researcher/communicator via OpenRouter |
| `--or-researcher-model` | `google/gemma-4-31b-it` | researcher |
| `--or-communicator-model` | `google/gemma-4-26b-a4b-it` | communicator |
| `--or-free-backup` | true | fall through the `:free` model router on 429/drops |
| `--gemini-poll` | 20s | research poll interval (prod: 8s) |
| `--gemini-grounding` | false | Google Search grounding on research calls |
| `--gemini-verbose` | false | log every research result |
| `--gemini-verifier-level` | 0.7 | Decision-1 gate: `|verifier−2| ≥ 0.7` + conf ≥ 0.45 for ACTIVE |
| `--ws-books` | true | live orderbooks via WebSocket instead of REST polls |
| `--max-order-size` | 10 | max contracts per order (prod: 1) |
| `--max-contracts-per-market` | 3 | hard per-ticker cap (prod: 3) |
| `--pos-cap-scale` | 1.0 | operator multiplier on the per-market cap (prod: 1.0) |
| `--underwriter` | false | enable the LLM bookie gate (prod: on) |
| `--settle-alarm` | 0 | poll `/portfolio/settlements` every N (prod: 30s) |
| `--no-deep-researcher` | false | disable external-context injection |
| `--exec-min-edge` | 0.03 | min net edge after fee to place (prod: 0.03) |
| `--max-daily-loss` | 25.0 | stop trading after this exposure (prod: 5.00) |
| `--max-resting-orders` | 20 | cap on concurrent resting orders (prod: 10) |
| `--kill-after-losses` | 10 | lock trading after N edge-collapse pulls (prod: 5) |
| `--vector-infer` / `--vector-k` / `--vector-min-edge` | off / 50 / 0.04 | kNN inference agent over the vector store |
| `--vector-index` / `--vector-capacity` / `--vector-ef-search` | hnsw / 200k / 256 | HNSW tuning |
| `--base` | demo URL | **must** be `https://api.elections.kalshi.com/trade-api/v2` for real |
| `--key` / `--keyfile` | env / `~/.ssh/id_ed25519` | Ed25519 API signing |
| `--schema-rpm` | 480 | sweeper request cap (fills the Basic budget with the engine) |
| `--import-labels` / `--settle-label` / `--label-audit` / `--balance` | off | offline utilities |

**Production engine invocation** (the actual restart used in the window):

```
./kalshi-scan --dual-agent --vector-infer --dry-run=false --agent-duration 0
  --gemini-key $GEMINI_API_KEY --openrouter-key $OPENROUTER_API_KEY
  --or-researcher-model google/gemma-4-31b-it --or-communicator-model google/gemma-4-26b-a4b-it
  --or-free-backup --gemini-poll 8s --gemini-verbose --gemini-verifier-level 0.7
  --underwriter --max-contracts-per-market 3 --pos-cap-scale 1.0 --settle-alarm 30s
  --tui --tui-tick 1000ms --base https://api.elections.kalshi.com/trade-api/v2
  --key 2e1839fb-… --keyfile /home/user/.ssh/id_ed25519
  --targets-from-schema ~/.kalshi/data/schema.json --vector-store ~/.kalshi/data/vectors.json
  --space-file ~/.kalshi/data/agent_space.json
  --max-order-size 1 --exec-min-edge 0.03 --max-daily-loss 5 --max-resting-orders 10 --kill-after-losses 5
```

(stderr → `~/.kalshi/logs/liveNN.log`; stdout owned by the TUI on the tmux pane. The repo `deploy/run.sh.example` is the safer, **dry-run by default** variant with `--max-order-size 5 --max-daily-loss 10`.)

### 3.2 Research pipeline (`gemini_researcher.go`, `dual_agent.go`)

Per poll (8s), for each candidate series the pipeline runs, in order:

1. **Researcher** (`google/gemma-4-31b-it` BYOK, or a free-pool model on 429): given market + live book + deep-research context, emits a structured probability + rationale.
2. **Decision-1 verifier** (Gemini BYOK `--gemini-key`): scores the researcher claim 0–4 with confidence. Gate: **ACTIVE requires `|verifier − 2| ≥ 0.7` and conf ≥ 0.45** (a 0 = strong NO vs 4 = strong YES agreement check). Fallbacks: free `:free` deciders (`pplx-decider-v1.3`, `pplx-decider-flash`, `lingdt-decision-fast`) then a Gemma verifier.
3. **Communicator** (`google/gemma-4-26b-a4b-it`): reconciles researcher + verifier + book into a final `{"probability": …}` streamed to the `[COMMUNICATOR]` agent box.
4. **Persistence**: signal written into `AgentSpace.Signals` with `source`, `true_prob_yes/no`, `confidence`, `min_edge`, `max_buy_price`, `action` (ACTIVE/NEUTRAL/PULL), `verifier_level/conf`, rationale.

Observed action mix (all logs in window): **NEUTRAL 9,680 · ACTIVE 2,242 · PULL 173** — the pipeline was broadly conservative at the cycle level.

### 3.3 Free Model Router (`free_router.go`, `openrouter.go`)

Verified-live pools:

- **chat** (researcher/communicator fallback): `google/gemma-4-26b-a4b-it:free`, `google/gemma-4-31b-it:free`, `meta/muse-ember-1.1:free` (1M ctx), `nvidia/nemotron-3.5-lightning:free`, `nemotron-3.5-super-vl:free`, `nemotron-3-nano-omni-30b-a3b-reasoning:free`, `liquid/lfm-3-1.7b:free`, `nemotron-3-ultra-550b-a55b:free`, `recursive/flint-v1.1:free`, `scaledown/toolcall:free`
- **decision** (verifier fallback, `/api/alpha/decisions`): `perplexity/pplx-decider-flash-v1.3:free`, `perplexity/pplx-decider-v1.3:free`, `antdigital/lingdt-decision-fast-1.0:free`
- **embed**: `nvidia/nemotron-3.5-embed-1b:free`, `embed-8b:free` · **rerank**: `nemotron-3.5-rerank-8b`

`chatWithRouter` walks the pool on transient failures with **per-model 3-min cooldowns** after 429/5xx, sharing one router instance across researcher/communicator/verifier so cooldowns accumulate globally. `chatWithFallback` alternates free↔paid with exponential backoff. Embeddings are batched via `embedTextsOR` (`input` array) to save requests.

### 3.4 Deep Researcher (`deep_researcher.go`, `regions.go`)

Domain classifier picks the context stack; `globalEnvironment` pulls **no-key public APIs**: ISS position, USGS earthquakes, NASA EONET fires, sunrise-sunset, NOAA alerts, Open-Meteo weather, FX. `northAmericaRegion` resolves state/city anchors (incl. trailing-state forms like `KXSENATENYD`) to attach regional weather/alerts to each market. Context streams as `[DEEP-RESEARCH]` lines into the Researcher box (throttled ≤ 1/5s), with region weather **prepended** so it survives truncation. Missions "inject everything (weather → player injuries) into every active book" — seen live (e.g. rain markets received matching region weather).

### 3.5 Vector store / kNN inference (`vectors.json`, HNSW)

Embedded market snapshots with settled labels; `--settle-label` stamps real outcomes from `/portfolio/settlements`; `--label-audit` computes honest Brier. The kNN agent (`--vector-infer`, k=50, min edge 0.04) emits `vector_knn` signals that are **publish-only unless** confidence floor logic passes (0.60/0.70/0.80 by deviation). Observed: EMBEDDER 8,955 lines in the window; kNN inferences like `infer KXSTATE51… p=0.010 … edge=-0.005`.

### 3.6 Executor gate chain (`executor.go`)

For each candidate signal, in order:

1. **Source/confidence floors** — `vector_knn` needs conf ≥ 0.60–0.80 and min edge ≥ 0.25 (extreme probabilities demand more); the Gemini lane has its own gate upstream.
2. **Not already resting** on the ticker (`GetActiveOrdersForTicker` non-empty → skip).
3. **Position cap** — `held := GetHeldContracts(ticker)`; if `held ≥ capn = maxContractsPerMarket × posCapScale` → skip (compiles to **3 here**).
4. **Book fetch** via WS-books state + REST verify; unverified ticker → skip (refuse to trade).
5. **Underwriter** (see 3.7) → `Approved` veto, else skip.
6. **Size** — `maxBuy = min(max(plan.MaxContracts,1), capn−held, maxOrderSize=1)`.
7. **Edge (net of fee)** — BUY YES / BUY NO edge computed from researcher prob vs ask, minus exchange fee, must clear `max(execMinEdge, plan.MinEdgeRequired)`.
8. **Risk** — daily exposure `+newExpense ≤ maxDailyLoss`; resting-order budget ≤ `maxRestingOrders`; consecutive edge-collapse pulls < `killAfterLosses`; else lock trading.
9. **Place** — signed `POST /orders` (Ed25519), record `ManagedOrder`, stream `[EXECUTOR] Edge found … PLACING` to the agent box.

Pull path: reconcile detects edge collapse or expired thesis → `PULLING ORDER … Edge collapsed from +X% to −Y%`.

### 3.7 Underwriter / bookie (`underwriter.go`)

LLM agent (OpenRouter, free router primary → BYOK fallback) answering one structured JSON question per bet: `{approved, max_contracts, max_price, min_edge_required, reason}`. System prompt: **"Be conservative: small runway … max_contracts defaults to 1 unless the read is unusually strong. Never exceed 5."** Outputs clamped (`max_contracts` 1–5, `min_edge` 0–0.25, invalid `max_price` → no veto). **45 s per-ticker cache.** Logs `[UNDERWRITER] ticker approve=… n=… maxprice=… minedge=… via <model>`. Fails open (approve, size 1) when the model is unavailable so static caps remain the backstop.

### 3.8 AgentSpace / Ledger (`agentspace.go`)

- `Signals` (3,656 live), `Books` (10,368), `Orders` (persisted window — **see §5 caveat**), `Observations` (deep-research + feed per series), `audit_log` (sliding 200,000-entry ring), `updated`.
- `Ledger`: `balance_dollars`, `portfolio_value_dollars`, `equity_dollars`, `session_start_balance/equity`, `realized_pnl`, `fees_paid`, `open_positions`, `open_orders`. `GetPortfolio()` polls `/portfolio/balance` + `/portfolio/positions`; equity-based dashboard rows.

### 3.9 Settle alarm & labeling (`settle.go`)

`settleAlarmLoop` polls `/portfolio/settlements?limit=200` every `--settle-alarm`; logs `[SETTLE-ALARM] <ticker> resolved <yes|no> amt=N WE-HELD-M` for fresh tickers. `settle-label` CLI stamps all settlement outcomes into the vector store for exit-label quality.

### 3.10 Schema sweeper (`sweep_loop.go`, `--schema` mode)

Background process walking the full board: every `10m` a cheap book refresh, every 6th pass a full walk, `--schema-rpm 480`, flushing a progressive shortlist to `~/.kalshi/data/schema.json` (schema last reported **6,239,206 books scanned**). The engine consumes it via `proxySchemaReload` → `[SCHEMA-RELOAD]` (323 lines in window).

### 3.11 WebSocket books (`ws.go`)

Signed WS feed, conflated, streaming orderbook deltas for ~5,000–6,100 markets (`[WS-BOOKS] stream set -> N`), buffered and shared with the researcher + executor (no REST polling per decision).

### 3.12 TUI (`tui.go`, `tui_tokyo.go`)

Page 1 dashboard (equity rows, signals/books/orders counters, rule/heat); Page 2 live agent output — fixed 6-agent column order **UNDERWRITER | EXECUTOR | RESEARCHER | COMMUNICATOR | EMBEDDER | MISC**, each a **6-line box** with a `── AGENT ──` title row above content, newest at bottom, word-wrapped. Ctrl+Shift+1/2 switch; tick 1 s. Resize: SIGWINCH debounced (~200 ms) + geometry-change full `2J` clear + implausible-size guard (<24×9 never committed, §7.6) so tmux "false resolutions" can't shred the box border.

### 3.13 Deployment (`deploy/run.sh.example`, tmux)

Two tmux sessions (`kalshi-engine`, `kalshi-sweep`); env: `GEMINI_API_KEY`, `OPENROUTER_API_KEY`; `2>>` stderr logs; TUI owns stdout. Logs rotate per restart.

---

## 4. Operational Record — last 24h (from logs)

| Metric | Value |
|---|---|
| Engine processes launched in window | 14 (`live25…live38`; ~30+ across the full 24h incl. earlier runs) |
| Executor log lines | 4,886 (≈4,825 skips + placement lines) |
| Executor **skip reasons** | **underwriter declined 4,813** · ticker unverified 12 |
| Underwriter verdicts logged | **18,875** (approve=true 14,076 · approve=false 4,799 → 74.5% approve) |
| Executor placement attempts logged | **77** `Edge found → PLACING` lines; **21 of them re-arms of the same NFL market** (exactly its 21 fills); 1 live order (18:35) went RESTING then was pulled when its edge collapsed +14% → −52% |
| Daily-loss-cap refusals | **518** (`[EXECUTOR][RISK] Exposure 5.00 + 0.50 would exceed daily cap 5.00`) |
| Position-cap skips | 5 (`at position cap 3/3 held`) |
| Research activity | DEEP-RESEARCH 4,571 · COMMUNICATOR 2,188 · EMBEDDER 8,955 · WS-BOOKS 2,077 · [GEMINI] 2,164 |
| Gemini actions | NEUTRAL 9,680 · ACTIVE 2,242 · PULL 173 (all logs) |
| Schema sweeps | `[SCHEMA-RELOAD]` 323; schema walk reached 6.24M books |
| Settle-alarm logs | 153 lines (every settlement re-replayed per restart; `amt=0` bug, §7) |
| Panics / fatal errors | 0 (log-level) |

**Interpretation:** after the morning trading burst (≈08:35–12:37), the engine's *recorded* executor activity was almost entirely vetoes — the LLM underwriter froze new trading (declining "thin edge at 0.03", "market concluded", "illiquid" with reasonable-sounding reasons), and the one order it did place (18:35) was pulled 3 minutes later. **The engine functionally stopped trading in the afternoon**, which (by accident) also stopped further bleeding.

---

## 5. Trade Ledger — every move (exchange-authoritative)

Full data: `docs/trade-orders-24h.csv` (55 orders), `docs/trade-settlements-24h.csv` (10 settlements), `docs/raw_exchange_*.json`.

### 5.1 Orders

- **55 orders**, all placed in-window, **42 filled** ($23.84 spent, fill fees $0.63), 13 cancelled.
- Every fill is **BUY YES on favorites** (prices $0.23–$0.86, avg ≈ $0.63). The only sell attempt ever (an ask) was cancelled.
- 21 orders/fills hit **one ticker**: `KXNFLRRYDS-26DEC13NOCAR-NOAKAMARA41-12` at exactly **$0.50** (see §7.1).

### 5.2 The killer trade — NOAKAMARA41-12 (NFL rushing yards, no Kamara, O/U 41.5)

| Fills (21 × $0.50) | Times (UTC) |
|---|---|
| 2 | 08:35:05–08:35:06 |
| 3 | 09:30:16–09:30:17 |
| 3 | 09:39:01–09:39:03 |
| 2 | 09:49:11 |
| 1 | 09:54:16 |
| 1 | 10:02:59 |
| 6 | 10:39:29–10:39:46 |
| 3 | 11:11:24–11:17:53 (post-cap-fix top-up) |

Log evidence: **21** `Edge found on NOAKAMARA41-12 … -> PLACING BID 1 contracts` lines with TrueProb figures **0.95 (conf 0.78), 0.85 (0.71), 0.80 (0.61), 0.67 (0.59)**; **518** `Exposure 5.00 + 0.50 would exceed daily cap` refusals; 5 `at position cap 3/3 held` skips — **the per-ticker and daily caps were firing inside each process but the count reset on every restart**, so ~15 engine instances each re-armed the bet until 21 fills existed. Settled **NO** at 21:25 → **−$10.50**.

### 5.3 Settlements (10 markets; gross P/L)

| Market | Result | Cost | Revenue | P/L |
|---|---:|---:|---:|---:|
| KXNFLRRYDS…NOAKAMARA41-12 | NO | 10.50 | 0 | **−10.50** |
| KXLIGAFTOTAL…RSOATM-2 | NO | 1.67 | 0 | −1.67 |
| KXLIGAFTOTAL…RSOATM-3 | NO | 1.24 | 0 | −1.24 |
| KXUKRPLTOTAL…VRIKHA-2 | NO | 1.28 | 0 | −1.28 |
| KXIDNSLTOTAL…SAMPER-2 | NO | 0.56 | 0 | −0.56 |
| KXTHAIL1TOTAL…BGKCHO-2 | YES | 0.47 | 1.00 | +0.53 |
| KXHUNNB1TOTAL…ZALHON-2 | YES | 0.71 | 1.00 | +0.29 |
| KXINDSLTOTAL…MUMEB-2 | YES | 0.72 | 1.00 | +0.28 |
| KXEREDIVISIETOTAL…PSVTEL-3 | YES | 0.72 | 1.00 | +0.28 |
| KXIDNSLTOTAL…SAMPER-1 | YES | 0.86 | 1.00 | +0.14 |
| **Total** | 5W/5L | 18.73 | 5.00 | **−13.73** (fees +1.16 → −14.89 all-in) |

### 5.4 Open positions ($5.77 notional)

- `KXRAIN-26DEC13-WPB` — 3 sh @ 0.76 ($2.29), pending settle (rain WPB)
- `KXMLBSEASONGAMES-27-600` — 2 sh @ 0.74 ($1.48), MLB 2027 long-dated
- `KXNFLTOTAL-26DEC19CHIBUF-47` — 2 sh @ 0.67 ($1.34), Dec 19 game

### 5.5 Accounting

Equity now **$11.30** = cash $5.53 + open $5.77. Ledger session (started 11:35, session equity $21.14) reports `realized_pnl −9.84`, fees $0.096. The settled-markets gross −13.73 includes pre-session-start spend; the two figures measure different slices (session vs 24h) and both confirm: **the account lost roughly half its value in a day.**

---

## 6. What Worked

1. **The research loop was real and ran at scale.** 10k+ research cycles, live books behind every decision, deep-research context (weather, injuries, FX, ISS) flowing into 6,000+ books — the "research everything" mission was genuinely executed.
2. **The verifier gate was conservative at the decision level.** NEUTRAL dominated (9,680 vs 2,242 ACTIVE); `|verifier−2| ≥ 0.7` plus the free-decider fallback served verdicts continuously (verified from the router: pplx-decider 2.64/2.99, lingdt 2.22 levels).
3. **The free-model router worked under rate-limit pressure.** `:free` suffixes visible in production paths; per-model cooldowns kept research alive when the paid tier throttled. Embeddings batched to protect the request budget.
4. **The underwriter's guidance was directionally sane and small.** 74.5% approvals but `max_contracts` clamped small (1–5, default 1), vetoing "thin edge at 0.03" and illiquid/zero-depth books with persuasive reasoning. Where it let trades through, size stayed 1 contract.
5. **Small-edge, lower-confidence bets actually won.** All 5 winners were tiny-edge favorites (+3.5% to +7.5%; THAIL1 +0.53, HUNNB1 +0.29, MUMEB +0.28, PSVTEL +0.28, SAMPER-1 +0.14). The non-NFL settled book still lost a modest **−$3.23** (dragged by the RSOATM martingale, §7.5) on ~$8.20 of settled capital, but half the markets won — evidence the price-discovery loop can identify real mispricings when sizing and exits behave.
6. **Risk machinery fired when it could see the state.** 518 daily-loss-cap refusals and 5 position-cap skips prove the caps execute correctly within a process; the failure was state scoping (§7.1), not the gate logic.
7. **Ops/tooling matured.** Two-session deploy with budget split (12+8 req/s vs 20/s ceiling), sliding-window audit ring, settle alarms, live 6-line TUI with working resize/flexible geometry and page switching, zero panics at the log level.
8. **Discipline existed where it mattered.** 1-contract default sizing everywhere else, one resting order pulled when edge collapsed (−52%), no revenge trades in the recorded afternoon (the pipeline simply stopped).

---

## 7. What Didn't Work (with evidence)

1. **Risk caps were per-process, not per-account → the −$10.50 stack (76% of the loss).**
   `GetHeldContracts` and the exposure counter read **in-memory AgentSpace**, which (a) resets every restart and (b) is itself a trimmed window (the space file held 27 of 55 real orders — the NFL stack showed `WE-HELD-3` while the exchange held 21). Every restart re-armed the $0.50 NFL bet; 518 daily-cap refusals and 5 cap skips prove the gates fired but on stale counts. **Fundamental spec bug: caps must be enforced against `/portfolio/positions`.**

2. **Structurally overconfident probabilities → the biggest declared edges were the biggest losses.**
   The model claimed 0.95/0.85/0.80 YES on the NFL market that settled NO; +28–43% "edges" lost, while +3.5–7.5% edges won. Edge estimate is a per-market hallucinated quantity, uncorrected by a Brier/calibration prior, and it directly drove placement frequency (the stack kept re-arming as the signal re-appeared). No evidence the verifier gate discriminated — every traded order had verifier ≥ 2.77.

3. **The underwriter became a de-facto kill switch.**
   After the morning burst the recorded day shows ~4,800 vetoes ("edge after fees too thin at 0.03", "market appears concluded", "zero liquidity") and exactly one placement (pulled). The pipeline stopped trading for the better part of 15 hours. Veto text sometimes misread *close time/status* — declining active markets as "finalized".

4. **No exit strategy — buy-and-hold-to-settlement only.**
   Every position ran to settlement; the one profit-taking attempt (an ask) was cancelled. Winners paid full capital at risk for a 3–7% edge against a 4.8% combined fee drag ($1.16 on $23.84). Long-dated dead money: $1.48 in MLB 2027.

5. **Martingale re-entry into a losing thesis (RSOATM, −$2.91).**
   Two strike ladders bought three dips each (0.53→0.48→0.23 and 0.72→0.58→0.37). The book falling while we added is a signal, not an opportunity; the system had no "price moved against last fill → no re-bid" rule.

6. **Settle-alarm defects.**
   `amt=0` always (parses `settled_amount`, a field the exchange doesn't return — actual `value/revenue` was ignored, so even the +0.53 win logged "amt=0"); `seen`-set not persisted, so every restart re-logged all 10 settlements 14×; `WE-HELD` undercounted live positions (the fix for §7.1's visibility hole).

7. **Audit-trail and state integrity gaps.**
   One log file per restart (14 in the trade window, 45+ on disk over ~30 h) with no unified timeline; `agent_space.json` orders window trimmed to 27 of 55 real orders (so post-restart state undercounts the pile-up in §7.1); the 77 placement lines are spread across process instances and inline-timestamped inconsistently, so reconstructing a single coherent timeline required the exchange API, not the logs.

8. **Restart churn itself was a risk multiplier.**
   ~30 engine launches in 24h (dev iteration was healthy, but) each launch reset every risk counter at a moment of concentrated exposure — the direct enabler of §7.1.

9. **TUI resize "false resolutions" (fixed at window's end, `08744dd`/`8f18bdf`).**
   SIGWINCH landed mid-drag with stale/intermediate `ioctl` sizes; old-width frames auto-wrapped, shredding the left border; the `h<10 → 39` clamp painted bogus 39-row frames. Fixed with debounce + geometry-change full-clear + implausible-size guard — representative of the class of "terminal state vs process state" mismatches that cost real money elsewhere.

---

## 8. Loss Decomposition & Root-Cause Chain

```
−$10.50  NFL NOAKAMARA 41.5 rush yards  ← 21 × $0.50, re-armed across ~15 restarts
                                          (model p=0.95 → NO; caps counted in-memory only)
−$ 2.91  RSOATM Liga MX goals (2 ladders) ← martingale re-entries (6 fills)
−$ 1.28  VRIKHA Eredivisie goals         ← single fill
−$ 0.56  SAMPER-2 Indonesia goals        ← single fill
+$ 1.52  five small winners
────────────────────────────────────────
−$13.73  settled P/L (gross)  ·  −$14.89 with fees ($1.16)
────────────────────────────────────────
Equity: ~$25 → $11.30 (session ledger: $21.14 → $11.30, realized −$9.84)
```

Root-cause chain: **account-level state not consulted** (caps) → **overconfident single-thesis bet tolerated** → **restart churn re-arms it** → one binary wipes 76% of the P/L. Everything else was second-order.

---

## 9. Recommendations (priority order)

1. **Enforce caps against the live exchange position.** Before any order: query `/portfolio/positions` (or derive held from the full order history, not the trimmed space window); hard dollar ceiling per market (~$3) + per-day stop that survives restarts (persist to disk / read on boot).
2. **Persist risk state.** Space file should carry committed fills + exposure counters on every change (not just on clean shutdown) so a crash can't reset them; add a "start of day exposure" reconciliation at boot.
3. **Calibrate and size by uncertainty.** Track Brier per series/category; shrink or refuse when declared edge is large but historic calibration is poor; adopt Kelly-like sizing (`size ∝ edge/(1−p)`, capped ≤15% equity) instead of flat 1-contract.
4. **Add an exit path.** Market-making/lifecycle: expose partial takes at fair value when edge decays, stop holding winners to settlement; automatically abandon long-dated dead money.
5. **Anti-martingale rule.** No re-bid when the last fill's market moved >5¢ against us; require fresh independent research, not a re-fetch of the same signal.
6. **Fix the underwriter freeze.** Give it an explicit edge/status budget (veto "concluded" only on real status), a per-cycle quota (approve the top-K), and log the *downstream* decision so "approved but not placed" is visible.
7. **Operational hardening.** One append-only audit log per day (not per restart); fix settle-alarm `amt`/`seen`/`WE-HELD`; include exchange fill callbacks in the audit ring; reconcile the space-file order window against the API at boot.
8. **Ship dry-run → live with a paper restart test** that deliberately restarts mid-exposure and verifies the caps hold across the restart (the exact failure that cost $10.50).

---

## 10. Appendix — files & data sources

| Artifact | Location |
|---|---|
| Spec + trade CSV exports + exchange snapshots | this repo: `SPEC.md`, `docs/trade-orders-24h.csv`, `docs/trade-settlements-24h.csv`, `docs/raw_exchange_*.json` |
| Engine source (99 commits) | `github.com/Foxnet-Lab/kalshi-scan` |
| Agent state (65 MB) | `~/.kalshi/data/agent_space.json` |
| Vector store | `~/.kalshi/data/vectors.json` · schema `~/.kalshi/data/schema.json` |
| Engine logs (window) | `~/.kalshi/logs/live25.log … live38.log` (+ sweeper `sweep1-3.log`) |
| Deploy template | `kalshi-scanner/deploy/run.sh.example` |