# Kalshi Engine v2 — Offline IBM QPU Enhancement Specification

**Status:** Ready for Implementation
**Repository:** `Kalshi-Engine` (Single Monorepo)
**Scope:** Two strictly isolated deliverables inside one repo:
1. **Engine Seam (`code/` Go module):** One optional Read Plane file loader + Event Bus event to ingest external QPU priors in paper, demo, or production mode.
2. **Offline Worker (`qpu-worker/` Python package):** A standalone, out-of-band IBM Quantum (Qiskit) job runner that reads settled history, computes Quantum Kernel priors, and drops an atomic JSON artifact to disk.

---

## 1. Design Mandate & Hard Constraints

- **Zero Runtime QPU Dependency:** The Go binary must never import quantum libraries, call IBM APIs, or block on QPU queues. If the artifact file is missing, unreadable, malformed, or expired, `kalshi-v2` logs a warning and runs 100% classically without interruption.
- **Single Engine Seam:** All QPU data enters `kalshi-v2` through one Read Plane loader and flows onto the existing Event Bus (`audit/audit.go`) as a typed event. No special-case branches in `Decide()`, `DecideExit()`, or the Write Plane.
- **Unified Demo/Live Behavior:** The same `--qpu-feed` flag works identically in paper, demo, and live production modes (per G3/I8).

### Invariant Compliance Matrix

| Invariant | How This Spec Preserves It |
| :--- | :--- |
| **I2 (Calibrated or silent)** | QPU priors enter a dedicated calibration lane (`qpu_kernel`) governed by §8 ECE / net-Brier gates. If out-of-sample calibration degrades, §8 freezes the lane to research-only automatically. |
| **I3 (Pure, deterministic replay)** | `Decide(state, book, signal)` never reads the filesystem. It consumes the ingested `qpu.priors` bus event from state. Replaying a day (§19.1) replays the recorded bus event verbatim—no QPU re-execution required. |
| **I7 (Self-sufficient audit)** | Every ingested artifact (including IBM `job_id`, `backend`, `shots`, and `sha256`) is persisted to Audit JSONL via the Event Bus. |
| **I9 (Point-in-time memory)** | The Python worker trains strictly on **settled** market outcomes. Every prior carries an `as_of_ts` and `expires_at`; the Go loader rejects any prior with `as_of_ts > now` (lookahead guard) or `expires_at < now` (staleness guard). |

---

## 2. Monorepo Structure & Isolation Rules

The entire system lives in the single `Kalshi-Engine` monorepo with strict toolchain isolation:

```text
Kalshi-Engine/
├── BUILD-SPEC-V2.md
├── Makefile                     # Unified targets (go build/test, python test, run-qpu)
├── .gitignore                   # Ignores qpu-worker/.venv/, artifacts/, *.tmp
├── docs/
│   └── QPU-ENHANCEMENT-SPEC.md
├── contracts/
│   └── qpu_priors.schema.json   # Single source of truth validated by both Go & Python tests
├── artifacts/                   # Runtime drop zone (gitignored)
│   └── qpu_priors.json
├── code/                        # Go module root (kalshi-v2)
│   ├── go.mod
│   ├── read/qpu_loader.go
│   ├── read/qpu_loader_test.go
│   └── audit/events.go
└── qpu-worker/                  # Isolated Python project (never imported by Go)
    ├── pyproject.toml
    ├── config.yaml
    ├── extract.py
    ├── kernel_model.py
    ├── run_worker.py
    └── tests/
        └── test_worker.py
```

- **Go Engine (`code/`):** Remains a self-contained Go module (`code/go.mod`). Running `go build ./...` or `go test ./...` inside `code/` must never require Python, Qiskit, or network access.
- **Python Worker (`qpu-worker/`):** Lives at repo root as an isolated Python package managed via `pyproject.toml` (e.g., `uv` or `venv` in `qpu-worker/.venv`).
- **Shared Contract (`contracts/qpu_priors.schema.json`):** Define the JSON Schema for `qpu_priors.json` v1.0 here. Both Go (`code/read/qpu_loader_test.go`) and Python (`qpu-worker/tests/test_worker.py`) must validate their test fixtures against this single schema file so the seam never drifts.
- **Runtime Drop Zone (`artifacts/`):** Default path for `qpu_priors.json` is `./artifacts/qpu_priors.json`. Add `artifacts/` and `qpu-worker/.venv/` to the root `.gitignore`.
- **Root `Makefile`:** Add convenience targets so both sides are easy to run and test from repo root:
  - `make test-go` → `cd code && go test ./...`
  - `make test-qpu` → `cd qpu-worker && pytest`
  - `make test` → runs both `test-go` and `test-qpu`
  - `make qpu-aer` → runs `qpu-worker/run_worker.py --mode aer --output ../artifacts/qpu_priors.json`
  - `make qpu-ibm` → runs `qpu-worker/run_worker.py --mode ibm --output ../artifacts/qpu_priors.json`

---

## 3. Artifact Contract (`qpu_priors.json`)

This JSON file is the sole interface between `qpu-worker` and `kalshi-v2`.

### Schema (`v1.0`)

```json
{
  "schema_version": "1.0",
  "artifact_id": "qpu-20261215T060000Z-a1b2c3",
  "generated_at": "2026-12-15T06:00:00Z",
  "expires_at": "2026-12-15T18:00:00Z",
  "provenance": {
    "provider": "ibm_quantum",
    "mode": "qpu",
    "backend": "ibm_fez",
    "job_id": "cxyz123456789",
    "shots": 4096,
    "qubits": 12,
    "feature_map": "ZZFeatureMap(reps=2, entanglement=linear)",
    "train_settled_count": 412,
    "train_cutoff_ts": "2026-12-15T05:30:00Z"
  },
  "priors": [
    {
      "ticker": "KXNBA-26DEC15-LAL",
      "series": "KXNBA",
      "as_of_ts": "2026-12-15T05:45:00Z",
      "qpu_prob": 0.614,
      "kernel_confidence": 0.82,
      "analog_count": 14,
      "feature_hash": "sha256:9f86d081884c7d65..."
    }
  ]
}
```

### Validation Rules (Enforced by Go Loader)
1. `schema_version` must equal `"1.0"`.
2. `generated_at` and `expires_at` must be valid RFC3339 UTC timestamps with `expires_at > generated_at`.
3. `provenance.mode` must be `"aer"` (local simulator) or `"qpu"` (real IBM hardware).
4. For each entry in `priors`:
   - `ticker` and `series` must be non-empty.
   - `0.0 < qpu_prob < 1.0` (strictly bounded, no NaN/Inf).
   - `0.0 <= kernel_confidence <= 1.0`.
   - `as_of_ts <= now` (hard reject if in the future to protect I9).
   - `provenance.train_cutoff_ts <= as_of_ts` (no training leakage).

### Atomic File Drop Protocol
- `qpu-worker` must write to `<target_path>.tmp`, call `fsync`, and atomically rename via `os.replace("<target_path>.tmp", "<target_path>")`.
- `kalshi-v2` reads `<target_path>` read-only and never modifies or deletes it.

---

## 4. Deliverable 1: Go Engine Seam (`code/`)

### 4.1 CLI Flags (Add to §18 Configuration Contract)

| Flag | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `--qpu-feed` | `string` | `""` (disabled) | Path to `qpu_priors.json` (e.g., `./artifacts/qpu_priors.json`). Empty string disables the loader completely. |
| `--qpu-poll-interval` | `duration` | `30s` | How often the Read Plane checks the file's mtime/SHA-256 for updates. |
| `--qpu-lane-mode` | `string` | `"shadow"` | `"shadow"` (log & score in §8 calibration only; never affects sizing) or `"active"` (participates in `Decide` if §8 lane is unfrozen). |

### 4.2 Event Bus Type (`code/audit/events.go`)

Add a single new event constant and typed payload (see `code/internal/domain/qpu.go` for the implemented Go types — exact shapes per this spec):

```go
const EvQPUPriors = "qpu.priors"

type QPUProvenance struct { ... }
type QPUPriorEntry struct { ... }
type QPUPriorsPayload struct { ... }
```

### 4.3 Read Plane Loader (`code/read/qpu_loader.go`)

Implement a lightweight goroutine started only when `--qpu-feed != ""`:

1. **Poll Loop:** On boot and every `--qpu-poll-interval`:
   - `os.ReadFile(path)`. If `os.ErrNotExist`, log once at `INFO` (`qpu_feed_missing`) and return; do not error out.
   - Compute `sha256` of raw bytes. If equal to `lastIngestedSHA256`, no-op.
   - Unmarshal into `QPUPriorsPayload` and run all §3 Validation Rules.
   - If invalid or `now.After(payload.ExpiresAt)`, log at `WARN` with the specific rejection reason and **do not emit** onto the bus.
   - On success, set `payload.FileSHA256`, update `lastIngestedSHA256`, and emit `EvQPUPriors` onto the Event Bus.
2. **State Projection:**
   - The engine's in-memory `State` stores `QPUPriors map[string]QPUPriorEntry` keyed by `Ticker`, plus `QPUPriorsExpiresAt time.Time`.
   - When `Decide(state, book, signal)` runs:
     - Look up `state.QPUPriors[ticker]`.
     - If missing or `book.Timestamp > state.QPUPriorsExpiresAt`, fall back silently to the classical probability.
     - If present and valid:
       - In `shadow` mode: record the QPU prior into the `qpu_kernel` §8 calibration tracker for post-settlement ECE/net-Brier scoring, but pass the classical probability downstream.
       - In `active` mode: check Gate 3 (`qpu_kernel` lane not frozen per §8). If unfrozen, blend or select the calibrated `qpu_prob` using existing seeded-calibration shrinkage weights (G2). If frozen, fall back to classical.

### 4.4 Replay Harness Integration (§19.1)
- Because `EvQPUPriors` is persisted in Audit JSONL like any other Read Plane event, the replay harness feeds recorded `EvQPUPriors` events into `State` in timestamp order.
- Replay must never touch `--qpu-feed` on disk.

---

## 5. Deliverable 2: Standalone Python Worker (`qpu-worker/`)

### 5.1 Dependencies (`qpu-worker/pyproject.toml`)
- `qiskit`, `qiskit-ibm-runtime`, `qiskit-machine-learning`, `qiskit-aer`, `scikit-learn`, `numpy`, `jsonschema` (dev), `pytest` (dev)

### 5.2 Data Extraction (`qpu-worker/extract.py`)
- **Read-only access** to `kalshi-v2`'s Memory Plane SQLite/JSONL or Audit JSONL.
- **Training set:** Filter strictly for markets with a finalized settlement outcome (`label in {0, 1}`). Drop any unsettled or voided markets (I9).
- **Inference set:** Active/open candidate markets from the latest board snapshot.
- **Feature vector:** Extract numeric point-in-time features per market (e.g., mid-price, book imbalance/skew, spread, time-to-expiry hours, series encoding, external feed deltas). Record `train_cutoff_ts = max(settled_ts)` and per-market `as_of_ts`.

### 5.3 Quantum Kernel Pipeline (`qpu-worker/kernel_model.py`)
1. **Preprocessing (Fit on settled training set only):** `StandardScaler()` → `PCA(n_components=N)` (`8 <= N <= 16`) → `MinMaxScaler(feature_range=(0, π))`.
2. **Quantum Feature Map & Kernel:** `ZZFeatureMap(feature_dimension=N, reps=2, entanglement="linear")`; `FidelityQuantumKernel` backed by `ComputeUncompute(sampler=sampler)`.
3. **Backend Selection (`--mode`):** `--mode aer` → local sampler (free, instant); `--mode ibm` → `QiskitRuntimeService` + `SamplerV2(mode=backend)` (e.g. least-busy 100+ qubit Heron/Eagle). `options.default_shots = 4096`. Batch circuits within IBM Open Plan job limits and the 10-minute/month free budget. On IBM auth/quota/timeout → exit non-zero, **do not overwrite** the existing artifact.
4. **Probability Estimation:** Gram matrix $K_{\text{train}}$ (cacheable by `train_cutoff_ts`) + $K_{\text{pred}}$; fit a calibrated precomputed-kernel classifier on $K_{\text{train}}$ (SVC(precomputed) + isotonic); output `qpu_prob` per active ticker; `kernel_confidence` = mean top-k similarity to settled analogs; `analog_count` = count above threshold.

### 5.4 CLI Entrypoint (`qpu-worker/run_worker.py`)

```bash
python qpu-worker/run_worker.py --memory-dir ./data/memory --output ./artifacts/qpu_priors.json --mode aer --qubits 12 --shots 4096 --ttl-hours 12
```

- Writes `<output>.tmp` → flush → `fsync` → `os.replace` to `<output>`.
- Logs job id, circuit count, QPU runtime (if IBM), and number of priors emitted.

---

## 6. Acceptance Tests & Verification

### Go (`code/`) Tests
1. Disabled by default (no loader, zero QPU events).
2. Graceful degradation (missing/corrupt/expired/lookahead → warn, classical).
3. SHA-256 dedup (unchanged → one event; replaced → second).
4. Shadow vs Active gating (shadow byte-identical to classical; frozen → classical).
5. Deterministic replay (§19.1) from recorded bus events.
6. Contract alignment with `contracts/qpu_priors.schema.json`.

### Python (`qpu-worker/`) Tests
1. Zero leakage (`train_cutoff_ts <= min(as_of)`; unsettled never in train).
2. Aer end-to-end (30 settled + 5 active → artifact valid against the shared schema).
3. Atomic write safety (`.tmp` cleaned; target replaced atomically).

---

## 7. Rollout Sequence

1. **Stage 1 (Local Aer + Paper):** `make qpu-aer` on a cron; `kalshi-v2 --qpu-feed ./artifacts/qpu_priors.json --qpu-lane-mode shadow` in paper. Confirm Audit JSONL + replay pass.
2. **Stage 2 (IBM QPU + Demo/Shadow):** `make qpu-ibm` once daily before the main slate. Accumulate `qpu_kernel` §8 calibration.
3. **Stage 3 (Production Active):** once `qpu_kernel` beats classical net-Brier out-of-sample, flip `--qpu-lane-mode active`.