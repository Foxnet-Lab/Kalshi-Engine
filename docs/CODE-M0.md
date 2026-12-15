# M0 Skeleton — status & review map

**M0 of `BUILD-SPEC-V2.md` §19:** *"Skeleton: types + exchange contract + audit + event schema."*
Code lives under `code/` (module `kalshi-v2`) per §4. **v2.6 spec** (HEAD of `BUILD-SPEC-V2.md`).
**M0 exit criterion §19 is now demonstrated:** boot against a live API passed on 2026-12-14
(`go run … --base https://external-api.kalshi.com` — §12.6 contract validation OK, `endpoint_costs`
table built from the real response, signed auth round-trip OK; demo needs demo creds, prod
read-only was used to prove the pipeline).

## What's here (vs spec)

| Code | Spec | Status |
|---|---|---|
| `internal/domain/types.go` (+ tests) | §5 core model + §14 event schema + typed payloads | mirrors spec exactly; nil-bid round-trip + GateFail-split tests |
| `internal/audit/audit.go` (+ tests) | §14 event bus + per-UTC-day JSONL | **delivery classes** (lossy drop-if-full / durable never-dropped, synchronous), fsync-batch, day-file handle cache, per-boot `run_id`; durable+rollover tests |
| `internal/exchange/client.go` (+ tests) | §12.2 signing, §12.3 costs, §12.6 boot validation | Ed25519 PKCS#8/OpenSSH + RSA-PSS detect, query-strip pre-sign, **docs-shape** `endpoint_costs` (default_cost fallback, hard-fail on both missing), **nested `[0]` resolution + empty-group deferral**; fixture tests incl. renamed-field catch |
| `cmd/kalshi/main.go` | §18.3/§18.5 boot safety, §19 M0 | host-only `--base` validation, dry-run gating, per-boot run_id, `--no-net` without creds |
| `docs/CODE-M0.md` | §19 M0 report | this file |

## Key fixes from the artifact review (in `d90c811`+ commit)

- **B1:** `--base` = scheme+host, empty path; `validateBase` rejects path-bearing bases and any literal `trade-api/v2` (client owns the prefix). The documented run command works.
- **B2:** `FetchEndpointCosts` parses the real `{"default_cost", "endpoint_costs":[{method,path,cost}]}` shape; `Cost()` falls back to the response's `default_cost`; both-keys-missing → hard fail.
- **B3:** nested `markets[0].ticker` etc. resolve (outer array → element 0 → leaf kind); **empty groups defer** the leaf assert (returned in the report) instead of hard-failing fresh accounts.
- **B4:** `BookUpdatePayload.YesBid/NoBid` are `*float64` — absent must not serialize to a real 0¢ level.
- **Key-format:** production key is OpenSSH; `loadKey` now handles `OPENSSH PRIVATE KEY` via `golang.org/x/crypto/ssh` (same path as v1) + PKCS#8 + PKCS#1.
- **Bus:** durable (memory/copilot-trail) vs lossy (TUI) delivery; delivery happens outside the mutex so a slow durable consumer cannot stall the audit write.

## What the reviewer should check now

1. `go test ./...` (all green: signing vector + wrong-order guard + RSA-PSS vector; fixtures incl. renamed-field hard-fail; bus durable/lossy/rollover; nil-bid round-trip; GateFail split).
2. Real boot evidence in the commit message / `go run` output: contract OK, 20 endpoints, default_cost=10.
3. `types.go` vs §5/§14 (incl. `EvExitDecision`, `BookRecordPayload{sampler}`, `DirectivePayload{RequestID,Status}`).

## Known M0 TODOs (in order)

- Demо creds for a true demo boot (the pipeline is proven on prod read-only).
- `fills` contract group + rate-limit-header sample + 401 `header_timestamp_expired` re-sync path (all §12.6 TODO).
- Key-file `0600` perms check; passphrase-protected keys.
- Governor stub + §12.8 telemetry (client holds no bus handle yet).
- WS + `user-ws` handshake probe (M1).

## How to run

```
cd code
go test ./...
go run ./cmd/kalshi --key-id <KALSHI_KEY_ID> --key-file ~/.ssh/id_ed25519            # demo (needs demo creds)
go run ./cmd/kalshi --base https://external-api.kalshi.com --key-id <ID> --key-file <K>  # prod read-only
go run ./cmd/kalshi --no-net                                                            # offline compile check
```