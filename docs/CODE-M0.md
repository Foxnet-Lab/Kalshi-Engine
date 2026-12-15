# M0 Skeleton — status & review map

**M0 of `BUILD-SPEC-V2.md` §19:** *"Skeleton: types + exchange contract + audit + event schema."*
Code lives under `code/` (module `kalshi-v2`) per §4. **v2.5 spec** (HEAD of `BUILD-SPEC-V2.md`).

## What's here (vs spec)

| Code | Spec | Status |
|---|---|---|
| `internal/domain/types.go` | §5 core model + §14 event schema + typed payloads | types mirror the spec exactly (see review map) |
| `internal/audit/audit.go` (+ test) | §14 event bus + per-UTC-day JSONL | publish → fan-out + JSONL, day rollover, run_id/v stamping |
| `internal/exchange/client.go` (+ test) | §12.2 signing, §12.3 costs, §12.6 boot validation | Ed25519 PKCS#8 + RSA-PSS detect, query-strip pre-sign, `endpoint_costs` table, contract checks |
| `cmd/kalshi/main.go` | §18.3/§18.5 boot safety, §19 M0 | thin wiring; runs §12.6 + costs against demo; dry-run gating |
| this file | §19 M0 report | — |

## Review map — every §14 type is present and matches

`EventType` consts: all §14 events incl. **`EvBookRecord = "book.record"`** (audit+memory record, distinct from `EvBookUpdate` = observability-only) and **`EvExitDecision = "pipeline.exit"`** (from v2.5's `ExitDecisionPayload`).

Typed payloads: `ResearchReadPayload`, `VerifierVerdictPayload`, `CommunicatorEstimatePayload`, `UnderwritePlanPayload` (with §10 veto taxonomy), **`DecisionPayload` (carries `BookSeq` — the v2.3 replay linkage)**, **`ExitDecisionPayload {Action, Reason, BookSeq, GateFail}` (v2.5)**, `OrderEventPayload`, `FillPayload`, `SettlePayload`, `RateLimitPayload`, `GovernorDecisionPayload`, `WSStatePayload`, `BookUpdatePayload` + **`BookRecordPayload` (embedded `BookUpdatePayload` + `{sampler: periodic|forced, correlation_id}`)**, `FeedObservationPayload`, `MemoryLabelPayload`, `RiskLockPayload`, `CopilotRequest/Response/ActionPayload`, **`DirectivePayload` (with `RequestID`/`Status` — the v2.3 prose/type fix)**.

§5 model: `Market`, `Book` (**`Seq int64`** — the v2.0 fix), `Signal` (raw + cal + verifier + `ResearchPassID` + `Context`), `Position`, `Decision`, `Directive`, plus `RiskState`/`TickerRisk` (§7 shape, durability not yet in code).

## What the reviewer should check

1. **§5/§14 conformance** — every field name/type against the spec (esp. `BookSeq`, `ExitDecisionPayload`, `DirectivePayload.RequestID/Status`, `BookRecordPayload.Sampler`).
2. **§12.2 pre-sign text** — `sign()` uses `{ts}{METHOD}{query-stripped path}`; key type detected from parsed key, never the PEM header; test covers verify + wrong-order guard.
3. **§12.6 contract checks** — flat-path (`balance_dollars`) shape-asserted; **nested `[0]` paths are checked for presence only — deep resolution is the flagged M0 TODO** (the group is fetched and must parse; per-field assert for `markets[0].ticker` etc. is next).
4. **§12.3 costs** — `FetchEndpointCosts` builds the table; `Cost()` falls back to the §12.4 default 10.

## Known M0 TODOs (in order)

- Deep JSON-pointer resolution in `exchange.check` for `[0]`-nested fields (markets/positions/orders) — full §12.6 field assertion.
- Governor stub: `authedGet` still calls the HTTP layer directly; M0 runs outside the §12.10 token budget (acceptable for boot checks; wired in M1).
- No WS yet (M1), no `user-ws` handshake probe (M1), no replay adapter (M1+).
- `cmd/kalshi` has no `--base` prod guard beyond `trade-api/v2`; the §18.5 gating table (demo vs prod × allow-flags) is config-level, enforced at boot in M1 wiring.

## How to run

```
cd code
go test ./...
go run ./cmd/kalshi --key-id <KALSHI_KEY_ID> --key-file ~/.ssh/id_ed25519   # against demo, dry-run
go run ./cmd/kalshi --no-net ...                                             # offline type/compile check
```