# Addendum Proposal — v2.9: Embedding Provider, Research Batching & Durable Embed Queue

**Status:** PROPOSAL — not yet normative. Do not implement under the running `v2.0.0-rc1` soak.
**Target spec:** `BUILD-SPEC-V2.md` (v2.8), proposed as **v2.9**.
**Planes touched:** Research (Read), Memory (embed), Config/Ops. **No** Write-plane or risk change.
**Author:** build session, 2026-12-17. **Prerequisite:** 48h Demo soak green + `v2.0.0-rc1` tagged.

---

## 1. Motivation

Three facts from the live soak and the current code make this addendum necessary:

1. **The research plane is transport-inefficient.** §10.5 batches the *selection* of markets but not the *requests*. `Provider.Complete(ctx, prompt string)` is one prompt per HTTP call, and `BatchRead` fans out Communicator + Verifier **serially** per strike. At the soak's measured change rate (~65 mid-moves ≥2¢/min, 727 tickers) one 30 s cycle needs **70–100 sequential LLM calls**; even at 1 s/call that is 70–100 s, so the 30 s cadence is unattainable.
2. **The embedder is not pluggable.** §15.4 describes a deterministic feature encoder; `internal/embed` is synchronous per event with `VectorDim = 8`. There is no provider seam, no batching, no queue, and no way to use a hosted embedder without touching the hot path.
3. **A hosted embedder is now available on the same slot as the chat models.** BGE-M3 on FreeInference is OpenAI-compatible (`POST /v1/embeddings`), 1024-d, 8K context, $0.001/M input tokens. Sharing one provider means one key, one concurrency guard, and one failure domain — which must be designed, not assumed.

The addendum adds **no new plane, no new invariant, and no relaxation of any existing one.** It extends three existing seams: `research.Provider` (§18.7 routing), `embed` (§15.4), and `memory.db` (§15.1).

---

## 2. Invariant impact

| Invariant | Impact | How it is preserved |
|---|---|---|
| **I1** durable reconciled state | none | embed queue is derived data; never read by `Decide` |
| **I3** replay exactness | **touched** | replay reads stored vectors and recorded LLM responses; **never** calls the network; batch prompts recorded verbatim |
| **I7** audit self-sufficiency | **touched** | every batch request/response and every embed job outcome is an audited event; per-ticker `research.read` remains one-per-ticker |
| **I9** point-in-time, no lookahead | **touched** | embed jobs carry the context fingerprint and `as_of`; queue never embeds a fact observed after the job's `as_of` |
| **I8** dry-run default | none | embedder is read-only; no order path |
| **I6 / I5 / I2** | none | untouched |

**Non-negotiable:** `no_side_position` is not referenced by this addendum and must not be modified. `CGO_ENABLED=0` is preserved — the embedder is a pure `net/http` client, no ONNX, no cgo.

---

## 3. Proposed §10.6 — Research request batching & bounded fan-out

Extends §10.5. §10.5's change gate, `--llm-batch-max`, and `--llm-batch-wait-ms` are unchanged and remain the *selection* layer.

### 10.6.1 Transport batching (normative)

- `Provider` gains an optional interface; providers that do not implement it fall back to per-prompt calls:

```go
type BatchProvider interface {
    CompleteBatch(ctx context.Context, prompts []string) ([]string, error)
}
```

- A batch is sent as **one** chat completion whose user message contains a JSON array of labelled contexts and whose instruction demands `{"results":[{"id":..,"p_raw":..}]}`. Maximum **8** items per request (`--llm-batch-request-size`, range 1–16).
- **Per-item validation is mandatory.** Any id missing, duplicated, or out of `[0,1]` is retried **individually** through `Complete` before the pass may emit. A batch never degrades a single market's record.
- **Provenance stays per-ticker.** `PromptHash` is the individual context hash, not the batch hash; `PassID` is unique per ticker; one `research.read` per ticker (I7). The batch id is recorded on the request event only.
- **Determinism:** the batch prompt is recorded byte-for-byte in the audit event so replay can reproduce the exact request without re-deriving grouping.

### 10.6.2 Bounded parallel fan-out (normative)

- Communicator and Verifier calls for the strikes of one series group run **concurrently** under a semaphore of `--llm-fanout` (default **4**, max 8), reusing the existing `--workers` ceiling as the outer bound.
- Fan-out is per series group; a group's results are joined before the next group starts, so the researcher's shared read remains the ordering point.
- Every fanned-out call keeps its own correlation id and emits its own event; a failure in one strike never suppresses another strike's events.

### 10.6.3 What is explicitly rejected

- **Merging Communicator + Verifier into one call.** It halves calls but collapses the verifier's independence, which §6/§10 treat as a second opinion. Not adopted.
- **Provider-side `n>1`.** OpenAI-compatible `n` returns multiple samples of the *same* prompt, not multiple prompts. It does not reduce call count for distinct markets.

### 10.6.4 Expected effect

| Path | Calls per 30 s cycle (33 changed markets) | Wall clock @1 s/call |
|---|---:|---:|
| Today (serial, per-strike) | 70–100 | 70–100 s |
| + bounded fan-out (4) | 70–100 | ~18–25 s |
| + transport batching (8/req) | ~9–13 | ~9–13 s |
| Both | ~9–13 | **~3–5 s** |

---

## 4. Proposed §15.9 — Pluggable embedding provider seam

Replaces the hard-wired deterministic encoder as the *only* option. §15.4's feature channels and §15.3 point-in-time rules are unchanged.

### 15.9.1 Provider contract

```go
type Embedder interface {
    ID() string        // "bge-m3"
    Dim() int          // 1024
    Version() string   // vector_version this embedder writes, e.g. "2.0"
    Embed(ctx context.Context, texts []string) ([][]float32, error)
}
```

- **Default remains the deterministic encoder** (`ID: "deterministic"`, `Dim: 8`, `Version: "1.0"`). It is the offline/replay-safe path and the fallback.
- **Hosted provider:** `freeinference` (`https://freeinference.org/v1/embeddings`, `model: "bge-m3"`), 1024-d, 8K input, pure `net/http`.
- **`vector_version` is bound to the embedder, not to the flag.** `bge-m3` writes `2.0`; deterministic writes `1.0`. Index build and `AnalogQuery` filter on exact version (§15.4 already forbids silent mixing); a mismatch is a hard error, never a fallback.
- **BGE-M3 is not Matryoshka-trained.** Truncating 1024 → 768 is **prohibited**; there is no dimension knob. Any future dimension change is a new `vector_version` + full re-index.
- **No cross-model retrieval.** BGE document vectors are queried only by BGE query vectors. Dual-index + rank fusion is explicitly out of scope for v2.9.

### 15.9.2 Text construction

- One text per `(ticker, context_fingerprint)`: ticker, series, domain, category, strike bucket, close horizon, normalized book state, and (if present) the research summary **as of `as_of`**.
- Hard cap **8,000 tokens per text**; longer contexts are truncated at a sentence boundary with a `truncated=true` marker in the job row.
- Never embed raw account identifiers, keys, or operator notes. Market text is public; treat FreeInference as a logging provider regardless.

### 15.9.3 Cost model (for the budget guard)

$0.001 per 1M input tokens, $0 output.

| Load | Tokens/day | $/day |
|---|---:|---:|
| 33 texts/cycle × 200 tok × 2,880 cycles | ~19M | ~$0.02 |
| Every `book.record` (not adopted) | ~1.5B | ~$1.50 |

Embedding cost is not the constraint; request rate and slot contention are.

---

## 5. Proposed §15.10 — Durable embedding queue (`embed_jobs`)

New derived table in `memory.db` (rebuildable, §15.1 append-only carve-out applies to derived data).

### 15.10.1 Schema

```sql
CREATE TABLE embed_jobs (
  id             INTEGER PRIMARY KEY,
  ticker         TEXT NOT NULL,
  fingerprint    TEXT NOT NULL,
  as_of          TEXT NOT NULL,          -- I9: facts with at <= as_of only
  text_hash      TEXT NOT NULL,          -- dedupe without storing full text twice
  text           TEXT NOT NULL,
  token_est      INTEGER NOT NULL,
  truncated      INTEGER NOT NULL DEFAULT 0,
  model          TEXT NOT NULL,          -- bge-m3
  vector_version TEXT NOT NULL,          -- 2.0
  status         TEXT NOT NULL,          -- pending|inflight|done|failed
  attempts       INTEGER NOT NULL DEFAULT 0,
  not_before     TEXT,                   -- backoff gate
  last_error     TEXT,
  corr_id        TEXT,
  created_at     TEXT NOT NULL,
  updated_at     TEXT NOT NULL,
  UNIQUE(ticker, fingerprint, model, vector_version)
);
```

- `UNIQUE(ticker, fingerprint, …)` gives idempotent enqueue: a duplicate `book.record` cannot create a second job.
- A **newer fingerprint for the same ticker supersedes** a still-`pending` job (the old row is marked `done` with `last_error='superseded'`), so the queue never embeds stale context.
- `status` transitions are the only mutation on this table; it is derived data and may be rebuilt from `market_records` + `research.read`.

### 15.10.2 Worker

- **One worker, one in-flight request** (`--embed-max-inflight 1`). No unbounded concurrency against a free slot.
- **Token-budgeted batching:** fill until `--embed-batch-tokens 8000` **or** `--embed-batch-max 32` **or** `--embed-flush-ms 250` since the first pending job. Per-text cap 8K; a single oversized text is its own request.
- **Retry:** `429`/`5xx`/timeout → exponential backoff with jitter (500 ms base, ×2, cap 30 s), honor `Retry-After`, max `--embed-max-attempts 5`, then `failed` and a durable audit event. `4xx` other than 429 → immediate `failed` (no retry storm).
- **Backpressure:** `--embed-queue-cap 1000` pending rows. On overflow, drop the **oldest superseded-by-fingerprint** job first; never block the audit bus or the sweep.
- **No hot-path blocking:** `AnalogQuery` for a fingerprint whose vector is not `done` returns the documented no-analog path. The research pass never waits on the embedder.

### 15.10.3 Heartbeat

- Emit `embed.heartbeat` every `--embed-heartbeat-s 15` (lossy bus class) with: `queue_depth`, `oldest_pending_age_s`, `inflight`, `requests_per_min`, `tokens_per_min`, `p50_ms`, `p95_ms`, `last_success_ts`, `error_count_24h`, `dropped_total`.
- Heartbeat is **observability only** — never a decision input.

### 15.10.4 Shared-slot arbitration

When chat and embeddings share one provider slot:

- A single provider-wide semaphore (1) is authoritative; the router and the embedder both acquire it.
- **Embedding requests go first** in the FIFO. They are short and bounded (≤ 8K tokens, ~0.3–1.5 s), so prioritising them costs a research pass at most ~1 s; the reverse would delay every vector behind a multi-second LLM call.
- The heartbeat exposes queue delay so slot contention is visible, not inferred.

### 15.10.5 Replay

- Replay **never** calls the embedder. `embed_jobs` rows are replayed as recorded, and vectors are read from `vector_records`.
- If a decision depends on a vector, the vector (with `model`, `vector_version`, `text_hash`) is persisted before the decision event, so the golden hash is stable across provider outages.

---

## 6. Proposed registrations

### §18.2 environment

| Variable | Default | Meaning |
|---|---|---|
| `FREEINFERENCE_API_KEY` | unset | hosted provider key; absent ⇒ embedder disabled, deterministic fallback |
| `KALSHI_EMBED_MODEL` | `bge-m3` | embedder id |
| `KALSHI_EMBED_BASE_URL` | `https://freeinference.org/v1` | provider base |

### §18.3 flags

| Flag | Default | Meaning |
|---|---|---|
| `--embed-provider` | `deterministic` | `deterministic` \| `freeinference` |
| `--embed-model` | `bge-m3` | hosted model id |
| `--embed-batch-max` | `32` | max texts per request |
| `--embed-batch-tokens` | `8000` | token budget per request |
| `--embed-flush-ms` | `250` | first-job flush window |
| `--embed-max-inflight` | `1` | worker concurrency |
| `--embed-max-attempts` | `5` | retry cap |
| `--embed-queue-cap` | `1000` | pending-row backpressure cap |
| `--embed-heartbeat-s` | `15` | heartbeat cadence |
| `--llm-batch-request-size` | `8` | items per batched LLM request (1 disables transport batching) |
| `--llm-fanout` | `4` | concurrent per-strike calls (max 8) |

### §18.4 config

```json
{
  "embed": {
    "provider": "freeinference",
    "model": "bge-m3",
    "batch_max": 32,
    "batch_tokens": 8000,
    "flush_ms": 250,
    "max_inflight": 1
  },
  "models": { "batch_request_size": 8, "fanout": 4 }
}
```

### §14 events

```go
EvEmbedJob       EventType = "embed.job"        // enqueue|supersede|done|failed (durable)
EvEmbedRequest   EventType = "embed.request"    // batch sent: ids, token count, model, vector_version
EvEmbedHeartbeat EventType = "embed.heartbeat"  // lossy, 15s
EvLLMBatch       EventType = "llm.batch"        // batch sent: ids, prompt hash, model (durable)
```

Payloads are versioned independently; `embed.request` carries the full prompt bytes for replay (I7).

---

## 7. Proposed §18.7 degraded modes

| Failure | Behaviour |
|---|---|
| No `FREEINFERENCE_API_KEY` | embedder disabled; deterministic `1.0` vectors only; **no** mixed index — boot logs the active version |
| Embed provider 429/timeout | queue backs off; vectors lag; `AnalogQuery` returns no-analog for unembedded fingerprints; research continues |
| Embed provider down > 5 min | circuit opens; heartbeat shows `inflight=0`, `oldest_pending_age` rising; a single `embed.degraded` audit line per window (no spam) |
| Chat models down | `ErrAllModelsDown` → publish-only (§18.7 unchanged); embedder keeps draining independently |
| Version mismatch on index read | hard error naming both versions; never silent mixing |

---

## 8. Migration & rollout

1. **Post-soak only.** Land behind `--embed-provider deterministic` (default), so `v2.0.0-rc1` behaviour is bit-identical.
2. **Schema add is additive:** `embed_jobs` created lazily; existing `vector_records` untouched.
3. **Backfill** is a separate, resumable, rate-limited job over `market_records`; it writes `vector_version 2.0` rows and never rewrites `1.0` rows.
4. **Cutover** flips `--embed-provider freeinference` + `vector_version 2.0`; `AnalogQuery` reads only `2.0` once the backfill completes. Rollback = flip the flag back (both versions coexist, filtered).
5. **Replay fixtures** are regenerated deliberately when the embedder first affects a decision; the golden hash change is reviewed, not auto-accepted.
6. **Release gate:** the 48h soak must finish green *before* any of this merges. This addendum does not alter the current release path.

---

## 9. Acceptance tests

| Test | Asserts |
|---|---|
| `TestBatchProviderPerItemFallback` | a batch with one malformed item retries that item alone; every ticker still gets exactly one `research.read` |
| `TestFanoutIsolation` | one failing strike does not suppress another strike's `communicator.estimate` / `verifier.verdict` |
| `TestBatchPromptRecordedVerbatim` | replay reconstructs the batch request from the audit line without re-deriving grouping |
| `TestEmbedDedupeByFingerprint` | duplicate `book.record` creates one job; newer fingerprint supersedes a pending job |
| `TestEmbedNoMixedVersions` | `AnalogQuery` never returns a vector whose `vector_version` differs from the probe's |
| `TestEmbedReplayNoNetwork` | replay with the provider stubbed to panic completes from stored vectors |
| `TestEmbedBackpressure` | queue at cap drops superseded rows, never blocks the bus |
| `TestSharedSlotPriority` | with concurrency 1, an embed request issued during a chat call starts first after the current call and adds < 2 s |
| `TestEmbedFallbackOnMissingKey` | absent key boots deterministic `1.0`, no error spam, no mixed index |

---

## 10. Open questions (resolve before normative adoption)

1. **Does FreeInference accept an array `input`** on `/v1/embeddings`, and is the per-request cap 8K tokens total or per text? If total, `--embed-batch-tokens` must be lowered and batches split.
2. **Are there published RPM/concurrency limits**, or only "generous, renews 00:00 UTC"? The heartbeat is designed to discover this empirically, but the retry policy should be pinned to a number if one exists.
3. **Is `bge-m3` billed per text or per input token?** Quota accounting differs, cash does not at this scale.
4. **Prompt logging/retention** on the free tier: confirm market text is acceptable and keep operator notes out of embedded text.
5. **Batch determinism:** does the provider guarantee stable ordering of `results` by id? The per-item validation makes ordering irrelevant, but the prompt contract should say so.

---

## 11. Summary of normative additions

| New | Extends | Plane |
|---|---|---|
| §10.6 transport batching + bounded fan-out | §10.5 | Research |
| §15.9 embedder provider seam + `vector_version 2.0` | §15.4 | Memory |
| §15.10 durable `embed_jobs` queue + heartbeat | §15.1/§15.4 | Memory |
| §18.2/18.3/18.4 registrations | §18 | Config/Ops |
| §14 `embed.*` / `llm.batch` events | §14 | Audit |
| §18.7 embed degraded modes | §18.7 | Resilience |

No invariant is weakened; no plane boundary is crossed; the Write plane and `no_side_position` are untouched.
