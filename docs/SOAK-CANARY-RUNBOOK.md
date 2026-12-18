# Soak & Canary Runbook (M6 release gate)

Paper-first, evidence-forward. Do not skip a gate; each row below has a clear
pass/fail signal and a hard stop.

## 1. Pre-flight (offline + read-only Demo probe)

Run from `code/` (or adapt paths from repo root):

```bash
# Static build + vet + race suites (includes §19.1 replay under -tags=replay)
CGO_ENABLED=0 go build -o /tmp/kalshi ./cmd/kalshi
CGO_ENABLED=0 go build -o /tmp/demo-preflight ./cmd/demo-preflight
go vet ./...
go test -race -count=1 ./...
go test -race -tags=replay -count=1 ./...

# §19.1 deterministic replay gate (exit 0 = all 7 assertions + golden hash)
go run ./cmd/kalshi replay --verify-golden
# (or direct package CLI: go test -tags=replay ./internal/replay/...)

# Offline boot smoke — no credentials, exit 0 required
go run ./cmd/kalshi --no-net

# Demo credentials + read-only endpoint-cost / order surface / V2 endpoint probe
export KALSHI_KEY_ID="<demo-key-id>"
export KALSHI_KEY_FILE="$HOME/.keys/kalshi-demo.pem"   # mode 0600
go run ./cmd/demo-preflight --json
# Optional hard fail when Demo is in a maintenance/shard-0 pause:
#   go run ./cmd/demo-preflight --require-trading-active
```

**5 AI providers — env var quick reference (PROVIDERS-B, §18.2/§18.4):**

Only the provider(s) you actually use need keys; every provider resolves a
default `base_url` + `max_inflight` even without a key, and the engine skips
unkeyed providers at boot (publish-only if none are keyed). API keys are
env-only — they are never read from `config.json`, never serialized, and never
appear in the redacted config dump.

| Provider | Key env (primary) | Key env (fallback) | Base URL env | Default base URL | Default max_inflight |
|---|---|---|---|---|---|
| `openrouter` | `OPENROUTER_API_KEY` | — | `OPENROUTER_BASE_URL` | `https://openrouter.ai/api/v1` | `4` |
| `freeinference` | `FREEINFERENCE_API_KEY` | — | `FREEINFERENCE_BASE_URL` | `https://freeinference.org/v1` | `1` |
| `google` | `GEMINI_API_KEY` | `GOOGLE_API_KEY` | `GOOGLE_AI_BASE_URL` | `https://generativelanguage.googleapis.com/v1beta/openai` | `4` |
| `opencode_zen` | `OPENCODE_API_KEY` | `OPENCODE_ZEN_API_KEY` | `OPENCODE_ZEN_BASE_URL` | `https://opencode.ai/inference/openai/v1` | `4` |
| `opencode_go` | `OPENCODE_GO_API_KEY` | `OPENCODE_API_KEY` | `OPENCODE_GO_BASE_URL` | `https://opencode.ai/zen/go/v1` | `4` |

Precedence for base URLs: `CLI > env > config file > default`. Example:

```bash
export OPENROUTER_API_KEY="sk-…"
export GOOGLE_AI_BASE_URL="https://eu.generativelanguage.googleapis.com/v1beta/openai"
export FREEINFERENCE_API_KEY="$FREEINFERENCE_API_KEY"   # same key also drives --embed-provider freeinference
```

**Pre-flight pass:** replay `verdict: PASS` with golden
`934739fe764b7db3f01bbf56ca3e980e0bd19aa480a3c0e9ec8a1ca8aaaf3548`;
`--no-net` exit `0`; `demo-preflight` exit `0` and reports:

- `default_cost > 0` (expected `10`) from `/account/endpoint_costs`.
- The non-default V2 sentinel **`DELETE /portfolio/events/orders/{order_id}`**
  matched by exact method + path (accepts `{order_id}` or `:order_id`) with
  `cost == 2` and strictly scoped to `/portfolio/events/orders*` (never
  `/margin/*`, never ignoring the HTTP method).
- Default-cost (10-token) V2 write endpoints reported as `default_cost (10)`
  when omitted from `endpoint_costs[]`: `POST /portfolio/events/orders`,
  `POST /portfolio/events/orders/{order_id}/amend`,
  `POST /portfolio/events/orders/{order_id}/decrease`,
  `POST /portfolio/events/orders/with_exit_trigger`,
  `POST /portfolio/order_groups/create`.
- Read-only authorized probes `GET /portfolio/order_groups` (`200`) and
  `GET /portfolio/orders?limit=1` (`200`).
- `GET /exchange/status` HTTP `503` with a valid ExchangeStatus JSON body is
  reported as a maintenance/shard-0 pause (default pass; add
  `--require-trading-active` to exit `1` when `trading_active == false`).

Exit `2` = missing env creds; exit `1` = auth/API/transport failure, missing
sentinel, failed read probe, or (with `--require-trading-active`)
`trading_active=false` — stop and fix before soak.

## 2. 48-hour Demo soak

```bash
cd code
go run ./cmd/kalshi --base https://external-api.demo.kalshi.co \
  --key-id "$KALSHI_KEY_ID" --key-file "$KALSHI_KEY_FILE" \
  --m1 --m2 --dry-run=true
```

Monitor the TUI `STATUS` / `TRADES` / `CALIBRATION` / `MEMORY` tabs and the
per-UTC-day audit JSONL. Keep the process alive for 48 continuous hours.

**Pass criteria (all required):**

| Area | Pass | Fail / abort |
|---|---|---|
| Stability | 0 panics, 0 fatal exits, process stays up | any panic/crash |
| Memory | RSS/Go heap plateau after warm-up; no monotonic leak | unbounded RSS/heap growth or OOM |
| Book/WS | reconnect ladder recovers; hub drops/resnaps/gap repairs bounded and non-zero only on real disconnects; `ws.state` returns to `connected` | stuck reconnecting, unbounded drops/stale books |
| Governance | governor choke ladder evaluates without `STARVED` lock-loops; rate-limit telemetry present | sustained P0 starvation without banner/abort |
| Calibration | `CALIBRATION` tab reports per-lane forward `N`, ECE/Brier/ROI; any bad lane freezes to research-only; no `n<20` orders accepted | uncalibrated order accepted or frozen lane still trading |
| Hypothesis loop | `memory.hypothesis` rows created on entries; on settle `hypothesis_resolutions` + `memory.reflection` emitted (`tied_out=true` only); `MEMORY`/`STATUS` counts advance | missing reflections or `tied_out=false` seed leaking |
| Audit/memory | audit JSONL continuous per UTC day; memory WAL healthy; replay of latest day matches decisions | JSONL gap/corruption or unreproducible day |
| Risk | daily exposure/loss caps enforced; realized-loss stop locks at `--max-daily-loss`; no open state after restart mismatch | cap breach or restart state mismatch |

Record the soak end date, run_id(s), audit day files, RSS samples, and
`kalshi replay` result for the latest recorded audit day.

## 3. §18.5.1 Three-key live arming + KILL_SWITCH drill

Live orders require **all** of:

1. `KALSHI_LIVE=true` in the environment (Key 1),
2. `"execution": {"live": true}` in the effective config file (Key 2),
3. `--dry-run=false` (Key 3), plus `--allow-real`; on a demo base also
   `--allow-demo` or `KALSHI_ALLOW_DEMO=1`.

Never set any one key alone. `--dry-run=true` remains the default and always
intercepts placements.

```bash
# KILL_SWITCH drill (run in dry-run on demo first)
# KILL_SWITCH is detected in the repo root / working directory at boot and by
# the ledger's periodic check; entries halt immediately.
touch KILL_SWITCH
# expected: banner + system.kill_switch audit event; every new entry refused
# verify in audit JSONL and STATUS/TUI; then:
rm KILL_SWITCH
# expected: new entries allowed again; existing positions remain managed by
# DecideExit; audit every transition.
```

**Drill pass:** with `KILL_SWITCH` present no new `BUY` is accepted and a
durable `system.kill_switch` event is emitted; after removal, entries resume
only when the three-key stack is intentionally armed (or remain paper in
dry-run).

## 4. 1-contract live canary

**Entry gate:** replay green on v1 + latest soak day, 48h demo soak green,
`demo-preflight` green, KILL_SWITCH drill recorded, fee formula boot check
clean (or ready to fit from canary fill).

**Canary procedure:** on the deepest eligible market, place a single
**1-contract** order per side. Confirm:

- V2 order round-trip succeeds (`exchange_index` echoed, required
  `time_in_force`/`self_trade_prevention_type`, `reduce_only` IOC-only rules).
- Fill/fee matches the documented formula (`ceil(0.07·C·P·(1−P))` to $0.0001);
  fit the fee model from this fill and reconcile positions/cash.
- Outcome-unknown protocol: never blind-resubmit; reconcile via
  `/portfolio/orders` + fills before any retry.
- `TRADES`/`CALIBRATION`/audit event trail is complete; no `n<20` or frozen
  lane order.

**Abort immediately (flatten/halt via `KILL_SWITCH`):** any reconcile mismatch
(held/exposure/cash), unexpected order/fill/duplicate, fee/price anomaly,
auth/clock-skew error (`ErrClockSkew` — re-sync, never retry), risk lock or
daily-loss breach, panic, audit gap, or WS/order-state inconsistency. No
second canary side until the first 1-contract round-trip and reconciliation are
clean.
