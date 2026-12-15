"""Data extraction (docs/QPU-ENHANCEMENT-SPEC.md §5.2).

Read-only access to the engine's Memory Plane export (or Audit JSONL) provided
as two newline-delimited JSON files in --memory-dir:

    settled.jsonl   one record per SETTLED market: {ticker, series, label, settled_ts, <features>}
    active.jsonl    one record per ACTIVE candidate: {ticker, series, now_ts, <features>}

Training set = records with label strictly in {0, 1} (settled). Unsettled or
voided markets (label None / 0.5 / absent) are dropped — I9. train_cutoff_ts =
max(settled_ts). Every prior gets as_of_ts = its active record's now_ts.
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import numpy as np

# Deterministic [0, π) series encoding so the same series always maps to the
# same angle across runs (replay-stable feature).
_PI = float(np.pi)


def series_enc(series: str) -> float:
    h = int(hashlib.sha1(series.encode("utf-8")).hexdigest()[:8], 16)
    return (h % 1000) / 1000.0 * _PI


@dataclass
class Dataset:
    feature_keys: list[str] = field(default_factory=list)
    train_vectors: np.ndarray | None = None
    train_labels: np.ndarray | None = None
    train_cutoff_ts: str | None = None
    active_tickers: list[str] = field(default_factory=list)
    active_series: list[str] = field(default_factory=list)
    active_as_of: list[str] = field(default_factory=list)
    active_vectors: np.ndarray | None = None
    active_labels: np.ndarray | None = None  # present only if the emulator supplies them

    @property
    def n_settled(self) -> int:
        return 0 if self.train_labels is None else int(self.train_labels.shape[0])

    @property
    def n_active(self) -> int:
        return len(self.active_tickers)


def _read_jsonl(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    out: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                out.append(json.loads(line))
            except json.JSONDecodeError:
                continue  # tolerate one malformed line; never crash the worker
    return out


def _to_vector(rec: dict[str, Any], keys: list[str]) -> list[float]:
    return [float(rec.get(k, 0.0)) for k in keys]


def _rc3339(s: str) -> str:
    # Normalize to a comparable RFC3339 UTC string; pass-through if already so.
    s = s.strip()
    if s.endswith("Z"):
        return s
    if "+00:00" in s:
        return s.replace("+00:00", "Z")
    return s


def load_dataset(memory_dir: str | Path, feature_keys: list[str]) -> Dataset:
    md = Path(memory_dir)
    ds = Dataset(feature_keys=feature_keys)

    settled: list[dict[str, Any]] = []
    for rec in _read_jsonl(md / "settled.jsonl"):
        # I9: training strictly on finalized outcomes; drop unsettled/voided.
        label = rec.get("label")
        if label is None or float(label) not in (0.0, 1.0):
            continue
        settled.append(rec)
    if settled:
        mats = np.asarray([_to_vector(r, feature_keys) for r in settled], dtype=float)
        labels = np.asarray([float(r["label"]) for r in settled], dtype=float)
        ds.train_vectors = mats
        ds.train_labels = labels
        ds.train_cutoff_ts = max(_rc3339(str(r["settled_ts"])) for r in settled)

    active = _read_jsonl(md / "active.jsonl")
    if active:
        ds.active_tickers = [r["ticker"] for r in active]
        ds.active_series = [r.get("series", "") for r in active]
        ds.active_as_of = [_rc3339(str(r.get("now_ts", ""))) for r in active]
        ds.active_vectors = np.asarray(
            [_to_vector(r, feature_keys) for r in active], dtype=float
        )
        if all(r.get("label") in (0, 1) for r in active) and any(
            "label" in r for r in active
        ):
            ds.active_labels = np.asarray(
                [float(r["label"]) for r in active], dtype=float
            )
    return ds


def sparsity_train_leakage_ok(ds: Dataset, now: str) -> bool:
    """Guard used by the zero-leakage test: train_cutoff <= min(as_of)."""
    if ds.train_cutoff_ts is None or not ds.active_as_of:
        return True
    return ds.train_cutoff_ts <= min(ds.active_as_of, default=now)