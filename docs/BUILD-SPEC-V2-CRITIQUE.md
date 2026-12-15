# BUILD-SPEC-V2.md — Review & Gap Analysis

**Reviewer:** engine operator session · **Date:** 2026-12-14 · **Spec reviewed:** v1.8 (decisions locked), 913 lines
**Verdict:** strong, testable, and the right shape inside the contracts it fully specifies (§6, §7, §12.9, §12.10, §19.1 are genuinely build-ready). Five defects are **blocking** (§1), seven are **material gaps** (§2), and the rest are hardening notes (§3). Everything here is resolvable in the spec before code.

---

## 1. Blocking defects (resolve before M0/M1)

### B1. Shared mutable files across two processes → the exact I1 failure returns
`§18.6`: *"engine + sweeper as separate processes sharing `schema.json`, `risk_state.json`, `memory.db`"* — but `§7` specifies the risk ledger as one JSON file **"written on every state change and every 5s"** via atomic tmp+rename. **Two processes writing one file with atomic-rename is last-writer-wins clobbering** — the sweeper's write wipes the engine's exposure/held counters, or vice-versa. That is precisely the "process-local state lost on restart" bug class I1 kills, reintroduced as a cross-process race.
**Fix:** the sweeper is read-only by construction — it must **never** open the risk ledger for write and must **not** run boot reconcile (a sweeper-side network blip must not lock trading). Add an explicit ownership table: `risk_state.json` owned by the engine (single writer); `memory.db` is safe to share (SQLite WAL is multi-process safe); `schema.json` is sweeper-owned, engine-read.

### B2. `§6` vs `§18.3` contradict on what the underwriter budget counts
Gate 9 (`§6`): *"veto counted against hourly budget"*. Flag (`§18.3`): *`--uw-hourly-budget` = approved placements per rolling hour*.
These are opposite definitions. Counting **vetoes** against the budget would *reinforce* the v1 failure mode (veto-storm consumes the budget → even good candidates blocked → the freeze this rebuild is meant to kill, I4). Counting **approved placements** caps order flow, which is the intent.
**Fix:** budget = approved placements (I4's "advise with a budget" = budgeted *trading*, not budgeted *vetoing*); vetoes are metered only as a diagnostic (RATE LIMITS/AGENTS), never as a throttle.

### B3. `DecideExit` is referenced but never specified
`§19.1` feeds decisions through "the real `Decide`/`DecideExit`" and `§11` defines three exit paths — but **there is no Exit gate chain anywhere in the spec** (no eligibility/price-limit/stop-order semantics, no "max loss per exit", no spec for how a directive-forced "sell T now" interacts with exit rules). Exits realize the actual P/L: dead-money "sell into any liquidity" on a wide book and adverse-stop "exit" both move real money with **zero defined gates**.
**Fix:** write an `ExitChain` subsection (mirror of §6): e.g. E1 position exists & verified, E2 price sanity (never cross an insane spread — cap marketable exit at N× mid), E3 max-per-exit loss floor, E4 lifecycle reason recorded, E5 directive-forced exits still pass E2/E3 (I10).

### B4. The replay harness can only prove "didn't trade", never "traded correctly"
`§19.1` reconstruction: raw_exchange fixtures contain **no per-ticker orderbooks** (they are positions/orders/settlements/balance), so gate 4 (book sane) SKIPs every proposed order; gate 3 (calibrated-or-silent) zeroes the rest since v1 signals carry no calibration. The spec even concedes *"the correct v2 replay of v1's day places zero orders"* (assertion 4). Consequence: **assertions 1–3 (NOAKAMARA ≤3, anti-martingale, daily cap) pass vacuously** — a pipeline with the caps deleted still passes. The cap/anti-martingale logic is never exercised.
**Fix:** add synthetic calibrated fixtures — e.g. replay day "v1.5-sim": a *calibrated* lane (`p_cal` populated, n≥20) with implied books (bid/ask hugging each order's price) across the NOAKAMARA/RSOATM stream, and assert **positive control**: a "good" calibrated order on a fresh market IS placed (gate logic not just pass-through), while the killer orders still stop at caps. Vacuity is not a test.

### B5. No correlated-event cap — RSOATM dodges every invariant
The RSOATM loss (−$2.91) spanned **two ladder tickers** (RSOATM-2 and RSOATM-3) — each within per-market caps, so I1-per-market and I6 (same-ticker anti-martingale) never bind collectively. Same-game multiple strikes, same-event props, correlated ladder buys all leak through per-market caps.
**Fix:** add `series-level` and `event-level` exposure caps (e.g. `--series-cap-dollars`, default $3 = the per-market ceiling) and make I6's adverse-move window apply across strikes of the same series when they share the same underlying read.

---

## 2. Material gaps & ambiguities (resolve before M2–M4)

### G1. `§15` "append-only tables" (I9) vs "stamps vector_records labels" (UPDATes)
`§15.1` declares append-only tables; `§15.4` says settle events **"stamps `vector_records` labels"** — that is a row mutation. Vectors are derived/index data (`§15.6` "indices are derived data and freely rebuilt"), so a mutation exception is legitimate — but it must be stated, or a reviewer enforces I9 against the label stamp and blocks settlement.
**Fix:** explicitly carve out `vector_records` (and `analog_events`) as **derived, mutable, rebuildable** — I9's append-only discipline is about `market_records`/`facts`/`copilot_actions`. Or make settle create a new vector row + tombstone the old.

### G2. Calibration seeding vs `--min-calibration-n`: do seeded analogs count?
`§8`: lane seeds bins from memory priors so "a new domain isn't a blank slate if five similar settled markets exist" — but gate 3 blocks trading below `n≥20`. If seeded analog samples don't count toward 20, the seed is decorative until 20 self-settles; if they do, "20" needs a definition (weighted analog counts?). Also 10 bins / 20 samples ≈ 2/bin — noisy ECE → freeze flap risk.
**Fix:** define `n` as (self-settles + memory-seeded effective samples with a stated weight), and add shrinkage (e.g. add-β smoothing) so early bins aren't 0-or-1.

### G3. Demo/live gating is three mechanisms with no precedence
`§18.2` `KALSHI_ALLOW_DEMO` "permitting demo URL **with `--allow-real`**"; `§18.3` `--allow-demo` "permit demo base in live mode"; `§18.5` "if live: `--allow-real` set, base is prod URL, else `KALSHI_ALLOW_DEMO=1` + banner". `--allow-real` + demo base, or `--allow-demo`, or the env var — which combination is legal and which warns vs hard-fails is not decidable from the text.
**Fix:** one decision table (mode × base × flags → run/warn/fail), one flag (`--allow-demo`), env var merely sets that flag's default.

### G4. The fee formula is an asserted constant; maker/taker ignored
Gate 5 (`§6`/`§9`) uses `⌈0.07·P(1−P)·100⌉/100` and a single fee. Kalshi fees are fill-price-based and **taker≠maker** (taker pays, maker can receive) — one formula can't be both. An edge misjudged by 1–2¢ flips borderline bets (and v1's winners were all +3.5–7.5¢ edges).
**Fix:** treat the formula as a *boot-validated* assumption per `§12.6` — fit it from real `taker_fees_dollars`/`maker_fees_dollars` on a few fills so gate 5 is honest; gate uses worst-case taker fee, actual fill fees drive lifecycle P/L.

### G5. Demo parity of the V2 event-order family is unverified → M4 risk
`§12.4`: legacy `/portfolio/orders` mutations are `410 Gone`; v2 mandates `/portfolio/events/orders` — with the spec itself admitting final paths are "confirmed at build". **The demo environment may not expose the V2 order family** (they are recent prod additions). M0–M3 run on demo fine (read-only), but M4's write-plane acceptance on demo could hit 410/missing endpoints.
**Fix:** a pre-M4 spike "event-order endpoint check on demo + prod(read-only)": enumerate `/account/endpoint_costs` on both; if demo lacks them, run M4 write acceptance on prod read-only + paper fills (no real orders) — state it now so M4 isn't blocked.

### G6. M1 "6M-book walk" cannot run on demo (tiny board)
`§19` M1 exit = "6M-book walk, live books…" — the 6.2M count came from **prod** (v1 schema.json). Demo has a small board. Running the sweeper at scale means prod read-only — which is fine (no money) — but the spec only says "M0 boots against demo".
**Fix:** state the read plane's scale validation runs against **prod read-only** (no trading possible: write plane stays demo/paper until M6), and demo soak covers write + lifecycle.

### G7. I1's cap values are config-tunable — the invariant is only as strong as the config
`--market-cap-contracts` (default 3) is operator-configurable. If an operator sets it to 21, the invariant fails by config, not by bug. I1 says "risk decisions read durable state" — the *number itself* isn't guarded.
**Fix:** add an immutable safety floor the config cannot raise (e.g. effective cap = `min(config, 3)` unless a separate `--cap-override --ack-risk` is explicitly passed), so "NOAKAMARA ≤ 3" is truly non-negotiable as the replay gate asserts.

---

## 3. Hardening notes (code-review level, non-blocking)

1. **Graceful shutdown unspecified** — no SIGINT/SIGTERM handler for a final ledger stamp + audit flush + TUI raw-mode restore. Ledger is crash-safe by design (every 5s + on change), so this is polish, but the TUI leaves raw mode and live mode needs an explicit stop path.
2. **Audit JSONL retention/rotation unsolved** — I7 implies unbounded growth (a busy day could be 10s of MB); with `disk.full` → lock, a retention/archive policy (daily rotate → compress → archive, audit remains the memory rebuild backstop) should be specified.
3. **Tier from config vs actual account** — `config.tier` drives governor budgets; a wrong value either starves (STARVED lock — safe) or over-admits (429s — detected). Prefer deriving tier at boot from `/account`/`endpoint_costs` instead of trusting config.
4. **Replay clock vs book staleness** — gate 4 freshness uses receive-time vs `At`; in replay this must come from the harness clock (stated for gate 1 via Market.CloseAt, but say it for books too so a fixture can't be "fresh forever").
5. **`--ask` one-shot implies a full engine boot** (reconcile + stores) for a read-only answer; acceptable, but consider a `--read-only-stores` mode so `--ask` doesn't require trading-side boot.
6. **Copilot directive language vs gates** — "Set lane to research-only" / "Force governor to ECONOMY" are fine (gate-respecting), but the spec should state explicitly that *directive* cannot *raise* any cap the operator hasn't already passed at flag level (ties to G7).
7. **Determinism test scope** — assertion 5 hashes decision sequences; also include the *exits* (DecideExit) in the determinism hash once B3 lands, else exits are replay-free.
8. **WS `user_orders` channel vs `GET /portfolio/orders/{id}`** — both are valid fill sources; state which is authoritative for ledger updates (race: WS event vs REST poll ordering) so the risk ledger doesn't double-count a fill.
9. **Underwriter fail-open + I2** — timeout fail-open to static caps is correct only because gate 3 (calibrated-or-silent) still holds; say that explicitly (the caps are *not* the calibration backstop).
10. **Per-market `$` ceiling vs `contracts` ceiling interact** — with `--market-cap-dollars 3` and `--market-cap-contracts 3`, a $0.90 favorite hits dollars at 3 contracts anyway; verify the min() precedence is stated (it isn't today).

---

## 4. Positives worth locking in (no change needed)

- `§6` pure `Decide` with explicit gate order and `§19.1` golden-hash determinism is the right spine; I3 is build-ready.
- `§12.9` book hub (bounded ingest → gap-detecting applier → conflation → Latest/bus) is the strongest section — torn-book-impossible + staleness→SKIP already encodes "books that lie" as a hard error.
- `§12.10` governor: static (non-configurable) P0–P4 classes, reserve-before-shared admission, hysteresis, STARVED→lock is a genuinely novel, testable answer to the token-starvation class.
- `§15.7` entity schema with `at`/`effective_at` and alias-merge-without-delete is the right model for sports facts, and its acceptance tests (M2b) are concrete.
- `§18.7` error taxonomy → degrade/lock/halt mapping with fault-injection acceptance is the missing piece v1 never had.
- Boot contract validation (`§12.6`, "never silent-zero") directly encodes the `amt=0` bug.

**Recommended order of spec edits:** B1, B2, B5 (one edit block — they're all in §6/§7/§18.6) → G7 + B3 (invariant + ExitChain) → B4 fixtures → G1–G6 hardening → §3 notes. Then M0 can start with a closed spec.