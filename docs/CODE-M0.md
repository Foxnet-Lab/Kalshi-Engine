# M0 Skeleton — status & review map

**M0 of `BUILD-SPEC-V2.md` §19:** *"Skeleton: types + exchange contract + audit + event schema."*
Code lives under `code/` (module `kalshi-v2`) per §4. **v2.6 spec** + artifact-review follow-up fixes.

## What's here (vs spec)

| Code | Spec | Status |
|---|---|---|
| `internal/domain/types.go` (+ test) | §5 core model + §14 event schema + typed payloads | mirrors spec; `*float64` bids (B4), `EvExitDecision`, `BookSeq` linkage, `DirectivePayload.RequestID/Status` |
| `internal/audit/audit.go` (+ tests) | §14 event bus + per-UTC-day JSONL | Lossy/Durable delivery classes; fsync-batched **under the write lock**; bounded LRU day-handle cache; publish-after-close errors; per-boot `run_id` (wired in main) |
| `internal/exchange/client.go` (+ tests) | §12.2 signing, §12.3 costs, §12.6 boot validation, §12.8 telemetry | Ed25519/RSA-PSS/OpenSSH key detect; **0600 enforced**; passphrase via `KALSHI_KEY_PASSPHRASE`; query-strip pre-sign; docs-shape `endpoint_costs` (+`default_cost` fallback, both-keys-missing hard fail); **template cost matching** (concrete `/orders/{id}` paths); nested `[0]` field asserts + empty-group deferral; **fills group**; **rate-limit header probe**; typed `ErrClockSkew` (no blind retry); every call publishes `ratelimit` via bus Publisher |
| `internal/exchange/governor.go` (+ test) | §12.10 (M0 scope) | continuous-refill Read/Write token buckets; P0–P4 static reserve floors (P0→0, P1→25%, P2+→40%); ctx-aware blocking admission; every `authedGet` acquires tokens. Choke ladder / levers / hysteresis / tier discovery = **M1** |
| `cmd/kalshi/main.go` | §18.3/§18.5 boot safety, §19 M0 | base = scheme+host, empty path (B1); dry-run gating; `--no-net` needs no creds; wires bus→client telemetry; contract + header probe + costs at boot |

## Verified (go1.27.5 linux/arm64)

- `go vet ./...`, `go build ./...`, `go test ./...` — green.
- Default boot (`--no-net`) runs; per-boot random `run_id`.
- Regression tests lock every artifact-review fix: docs-shape costs, renamed-field
  hard fail (names the field, other groups served), empty-group deferral, nil-bid
  round-trip, RSA-PSS vector, template costs, unknown-kind error, clock-skew
  no-retry (exactly 1 request), 0600 perms, header probe present/absent, governor
  reserve floors + refill, per-call telemetry, publish-after-close, bounded day
  cache, durable-never-dropped.
- `-race`: blocked in the review sandbox (Android kernel, TSan needs 48-bit VMA,
  kernel has 39). **Run `go test -race ./...` on standard linux CI.**

## Remaining TODOs (in order)

1. **Demo creds → true demo boot** (§19 M0 exit criterion; prod read-only boot
   already verified — demo shape parity must be proven, not assumed, §12.6).
2. WS market-data connection + `user-ws` handshake probe (§12.7/§12.1) — **M1**.
3. Governor choke ladder, levers, hysteresis, sliding windows (§12.10) + tier
   discovery at boot (§18.6) — **M1**; M0 governor owns the buckets already.
4. Balance dedicated-bucket modeling in the governor (currently read-classed,
   noted in code) — M1.
5. Encrypted PKCS#8 keys (OpenSSH passphrase supported today).

## How to run

```
cd code
go test ./...
go run ./cmd/kalshi --key-id <KALSHI_KEY_ID> --key-file ~/.ssh/id_ed25519            # demo (needs demo creds)
go run ./cmd/kalshi --base https://external-api.kalshi.com --key-id <ID> --key-file <K>  # prod read-only
go run ./cmd/kalshi --no-net                                                            # offline compile check
```
