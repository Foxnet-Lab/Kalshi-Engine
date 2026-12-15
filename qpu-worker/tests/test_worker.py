"""qpu-worker acceptance tests (docs/QPU-ENHANCEMENT-SPEC.md §6 Python).

1. Zero leakage: train_cutoff_ts <= min(prior.as_of_ts); unsettled never in train.
2. Aer end-to-end: 30 settled + 5 active -> artifact valid against the SHARED
   contracts/qpu_priors.schema.json.
3. Atomic write safety.
"""
from __future__ import annotations

import json
import os
import random
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pytest
from jsonschema import Draft7Validator

import extract
import kernel_model
import run_worker

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
SCHEMA = json.loads((REPO_ROOT / "contracts" / "qpu_priors.schema.json").read_text())


def _now_iso(dt: datetime | None = None) -> str:
    dt = dt or datetime.now(timezone.utc)
    return dt.isoformat().replace("+00:00", "Z")


def _featurize(mid: float, series: str) -> dict:
    # Two feature groups with separable mid values => kernel has signal.
    import math
    return {
        "mid": float(mid),
        "book_imbalance": round(random.uniform(-0.4, 0.4), 4),
        "spread": round(random.uniform(0.01, 0.15), 4),
        "tte_hours": round(random.uniform(0.5, 48.0), 2),
        "series_enc": round(extract.series_enc(series), 4),
        "feed_delta": round(random.uniform(-0.1, 0.1), 4),
    }


def build_memory_dir(tmp_path: Path, n_settled: int = 30, n_active: int = 5, settled_mid_lo: float = 0.45, settled_mid_hi: float = 0.55) -> Path:
    rnd = random.Random(7)
    now = datetime.now(timezone.utc)
    md = tmp_path / "memory"
    md.mkdir()
    with (md / "settled.jsonl").open("w") as f:
        for i in range(n_settled):
            mid = rnd.uniform(settled_mid_lo, settled_mid_hi) + (0.25 if i < n_settled // 2 else 0.0)
            label = 1.0 if i < n_settled // 2 else 0.0
            rec = {"ticker": f"KXSET-{i}", "series": "KXSET", "label": label,
                   "settled_ts": _now_iso(now - timedelta(hours=6 + i)), **_featurize(mid, "KXSET")}
            f.write(json.dumps(rec) + "\n")
        # An unsettled (voided/proxy) market: label not in {0,1} — MUST be dropped (I9).
        f.write(json.dumps({"ticker": "KXVOLID-1", "series": "KXVOLID", "label": 0.5,
                            "settled_ts": _now_iso(now - timedelta(hours=1)), **_featurize(0.5, "KXVOLID")}) + "\n")
    with (md / "active.jsonl").open("w") as f:
        for i in range(n_active):
            mid = rnd.uniform(0.3, 0.7)
            rec = {"ticker": f"KXACT-{i}", "series": "KXACT", "now_ts": _now_iso(now), **_featurize(mid, "KXACT")}
            f.write(json.dumps(rec) + "\n")
    return md


FEATURES = ["mid", "book_imbalance", "spread", "tte_hours", "series_enc", "feed_delta"]


def test_zero_leakage_unsettled_dropped():
    ds = extract.load_dataset(REPO_ROOT / "does-not-exist", FEATURES)
    assert ds.n_settled == 0 and ds.n_active == 0  # missing dir -> empty, no crash


def test_zero_leakage(tmp_path):
    md = build_memory_dir(tmp_path, n_settled=12, n_active=3)
    ds = extract.load_dataset(md, FEATURES)
    assert ds.n_settled == 12, "unsettled/voided market leaked into training set (I9)"
    assert ds.train_cutoff_ts is not None
    # train_cutoff (max settled_ts) must be <= every active as_of_ts.
    for as_of in ds.active_as_of:
        assert ds.train_cutoff_ts <= as_of, "training leakage: cutoff after as_of"


def test_atomic_write_safety(tmp_path, fs=None):
    out = tmp_path / "artifact" / "qpu_priors.json"
    obj = {"schema_version": "1.0", "provenance": {"mode": "aer"}, "priors": []}
    run_worker.atomic_write_json(out, obj)
    assert out.exists() and not out.with_suffix(".json.tmp").exists()
    assert json.loads(out.read_text())["schema_version"] == "1.0"
    # Replace atomically.
    obj2 = dict(obj, artifact_id="second")
    run_worker.atomic_write_json(out, obj2)
    assert json.loads(out.read_text())["artifact_id"] == "second"
    leftovers = list(out.parent.glob("*.tmp"))
    assert not leftovers, f"tmp files leaked: {leftovers}"


@pytest.mark.aer
def test_aer_end_to_end_validates_against_shared_schema(tmp_path):
    md = build_memory_dir(tmp_path, n_settled=30, n_active=5)
    out = tmp_path / "artifact" / "qpu_priors.json"
    rc = run_worker.main([
        "--memory-dir", str(md),
        "--output", str(out),
        "--mode", "aer",
        "--qubits", "8",
        "--pca-n", "6",
        "--shots", "512",
        "--ttl-hours", "12",
    ])
    assert rc == 0, "aer worker failed"
    artifact = json.loads(out.read_text())
    Draft7Validator(SCHEMA).validate(artifact)  # shared contract alignment (explicit draft-07)
    assert len(artifact["priors"]) == 5
    assert artifact["provenance"]["mode"] == "aer"
    assert artifact["provenance"]["train_settled_count"] == 30
    assert artifact["provenance"]["train_cutoff_ts"] <= min(p["as_of_ts"] for p in artifact["priors"])
    for p in artifact["priors"]:
        assert 0.0 < p["qpu_prob"] < 1.0
        assert 0.0 <= p["kernel_confidence"] <= 1.0


@pytest.mark.aer
def test_kernel_outputs_bounded(tmp_path):
    md = build_memory_dir(tmp_path, n_settled=20, n_active=2)
    ds = extract.load_dataset(md, FEATURES)
    X_tr, X_ac = kernel_model.preprocess(ds.train_vectors, ds.active_vectors, 6)
    res = kernel_model.fit_and_predict(X_tr, ds.train_labels, X_ac, "aer", 6, 256, 60,
                                       {"kernel": {"top_k": 5, "analog_threshold": 0.5, "qubits": 6},
                                        "calibration": {"svc_c": 1.0}})
    assert np.all((res.prob > 1e-4) & (res.prob < 1 - 1e-4))
    assert np.all((res.confidence >= 0.0) & (res.confidence <= 1.0))
    assert np.all(res.analog_count >= 0)