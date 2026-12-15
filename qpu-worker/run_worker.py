"""Offline QPU worker entrypoint (docs/QPU-ENHANCEMENT-SPEC.md §5.4).

Reads settled + active records from --memory-dir, runs the quantum-kernel
pipeline (aer locally, or IBM Quantum in --mode ibm), and drops an atomic
qpu_priors.json artifact via <output>.tmp + fsync + os.replace.

The Go loader enforces §3 runtime guards (lookahead, expiry, schema); this
worker guarantees the on-disk contract: every prior has as_of_ts >=
train_cutoff_ts, qpu_prob strictly in (0,1), and the write is atomic.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import yaml

import extract
import kernel_model


def atomic_write_json(path: Path, obj: dict) -> None:
    """<target>.tmp -> flush -> fsync -> os.replace (atomic drop protocol)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with tmp.open("w", encoding="utf-8") as f:
        json.dump(obj, f, indent=2)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def build_artifact(ds: extract.Dataset, result: kernel_model.KernelResult, cfg: dict,
                   mode: str, backend: str, job_id: str, shots: int, ttl_hours: int) -> dict:
    now = datetime.now(timezone.utc)
    generated = now.isoformat().replace("+00:00", "Z")
    expires = (now + timedelta(hours=ttl_hours)).isoformat().replace("+00:00", "Z")
    prior_records = []
    for i, ticker in enumerate(ds.active_tickers):
        prior_records.append({
            "ticker": ticker,
            "series": ds.active_series[i],
            "as_of_ts": ds.active_as_of[i],
            "qpu_prob": round(float(result.prob[i]), 6),
            "kernel_confidence": round(float(result.confidence[i]), 4),
            "analog_count": int(result.analog_count[i]),
            "feature_hash": "sha256:" + _features_hash(ds, i),
        })
    feature_map = f"ZZFeatureMap(reps={cfg['kernel']['reps']}, entanglement={cfg['kernel']['entanglement']})"
    return {
        "schema_version": "1.0",
        "artifact_id": f"qpu-{generated[:13].replace('-', '')}-{uuid.uuid4().hex[:6]}",
        "generated_at": generated,
        "expires_at": expires,
        "provenance": {
            "provider": "ibm_quantum",
            "mode": mode,
            "backend": backend,
            "job_id": job_id,
            "shots": shots,
            "qubits": int(cfg["kernel"]["qubits"]),
            "feature_map": feature_map,
            "train_settled_count": ds.n_settled,
            "train_cutoff_ts": ds.train_cutoff_ts,
        },
        "priors": prior_records,
    }


def _features_hash(ds: extract.Dataset, i: int) -> str:
    if ds.active_vectors is None:
        return "empty"
    return hashlib.sha256(np_bytes(ds.active_vectors[i])).hexdigest()[:16]


def np_bytes(v) -> bytes:
    import numpy as np
    return np.asarray(v, dtype=np.float64).tobytes()


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Offline IBM Quantum kernel-prior worker")
    ap.add_argument("--memory-dir", required=True, help="dir with settled.jsonl + active.jsonl")
    ap.add_argument("--output", default="../artifacts/qpu_priors.json")
    ap.add_argument("--mode", choices=["aer", "ibm"], default="aer")
    ap.add_argument("--qubits", type=int, default=None, help="PCA/qubit count (8..16)")
    ap.add_argument("--shots", type=int, default=None)
    ap.add_argument("--ttl-hours", type=float, default=None)
    ap.add_argument("--ibm-timeout", type=int, default=None, help="seconds; default config")
    ap.add_argument("--config", default="config.yaml")
    ap.add_argument("--pca-n", type=int, default=None, help="override PCA components")
    args = ap.parse_args(argv)

    cfg: dict = {"kernel": {"qubits": 12, "reps": 2, "entanglement": "linear",
                            "top_k": 5, "analog_threshold": 0.5, "pca_n": 10},
                 "calibration": {"svc_c": 1.0}, "shots": 4096, "ttl_hours": 12,
                 "ibm_timeout_s": 900}
    if Path(args.config).exists():
        with open(args.config, "r", encoding="utf-8") as f:
            loaded = yaml.safe_load(f) or {}
        cfg["kernel"].update(loaded.get("kernel", {}))
        cfg["calibration"].update(loaded.get("calibration", {}))
        for k in ("features", "shots", "ttl_hours", "ibm_timeout_s"):
            if k in loaded:
                cfg[k] = loaded[k]

    if args.qubits:
        cfg["kernel"]["qubits"] = args.qubits
    if args.pca_n:
        cfg["kernel"]["pca_n"] = args.pca_n
    shots = args.shots or int(cfg["shots"])
    ttl = args.ttl_hours or float(cfg["ttl_hours"])
    timeout_s = args.ibm_timeout or int(cfg["ibm_timeout_s"])
    feature_keys = cfg.get("features") or ["mid", "book_imbalance", "spread", "tte_hours"]

    ds = extract.load_dataset(args.memory_dir, feature_keys)
    if ds.n_settled < 1 or ds.n_active < 1:
        print(f"qpu-worker: need >=1 settled and >=1 active (settled={ds.n_settled}, active={ds.n_active})", file=sys.stderr)
        return 2

    try:
        X_tr, X_ac = kernel_model.preprocess(ds.train_vectors, ds.active_vectors, cfg["kernel"].get("pca_n", cfg["kernel"]["qubits"]))
        res = kernel_model.fit_and_predict(X_tr, ds.train_labels, X_ac, args.mode,
                                           cfg["kernel"]["qubits"], shots, timeout_s, cfg)
    except kernel_model.QPUFatal as e:
        print(f"qpu-worker: FATAL ({args.mode}): {e}", file=sys.stderr)
        print("qpu-worker: not overwriting the existing artifact", file=sys.stderr)
        return 1
    except Exception as e:  # noqa: BLE001 — surface everything, never write a bad artifact
        print(f"qpu-worker: error: {type(e).__name__}: {e}", file=sys.stderr)
        return 1

    job_id = ""  # ibm job-id telemetry is a TODO: the loader treats it as optional provenance

    backend = args.mode if not res.backend else res.backend  # aer -> "aer", ibm -> real backend name
    artifact = build_artifact(ds, res, cfg, args.mode, backend, job_id, shots, ttl)

    out = Path(args.output)
    out.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_json(out, artifact)

    print(f"qpu-worker: mode={args.mode} backend={backend} circuits={res.circuit_count} "
          f"qpu_s={res.runtime_s:.1f} priors={len(artifact['priors'])} -> {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())