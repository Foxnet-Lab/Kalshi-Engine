"""Quantum kernel pipeline (docs/QPU-ENHANCEMENT-SPEC.md §5.3).

preprocess -> ZZFeatureMap -> FidelityQuantumKernel(ComputeUncompute)
-> precomputed SVC + isotonic calibration -> qpu_prob per active ticker.

Backends:
  --mode aer : qiskit.primitives.Sampler (legacy) — local, free, instant.
  --mode ibm : qiskit_ibm_runtime.SamplerV2(mode=backend) on an IBM Quantum
               Open Plan backend. On auth/quota/timeout failures the worker
               exits non-zero and NEVER overrides the existing artifact.
"""
from __future__ import annotations

import time
from dataclasses import dataclass

import numpy as np
from sklearn.decomposition import PCA
from sklearn.isotonic import IsotonicRegression
from sklearn.preprocessing import MinMaxScaler, StandardScaler
from sklearn.svm import SVC


@dataclass
class KernelResult:
    prob: np.ndarray          # (n_active,) calibrated qpu_prob, 0<p<1
    confidence: np.ndarray    # (n_active,) mean top-k kernel similarity
    analog_count: np.ndarray  # (n_active,) analogs above similarity threshold
    circuit_count: int
    runtime_s: float
    backend: str


class QPUFatal(Exception):
    """Fatal, non-retryable worker failure (auth, quota, queue timeout)."""


def _sampler_for(mode: str, qubits: int, shots: int, timeout_s: int):
    """Builds a sampler, or raises QPUFatal for IBM failures."""
    if mode == "aer":
        # Local statevector simulator — the 'aer' intent (free, instant).
        from qiskit.primitives import StatevectorSampler

        return StatevectorSampler()
    if mode == "ibm":
        try:
            from qiskit_ibm_runtime import QiskitRuntimeService, SamplerV2

            service = QiskitRuntimeService()
            backend = service.least_busy(
                min_qubits=qubits, operational=True, simulator=False
            )
            sampler = SamplerV2(mode=backend)
            sampler.options.default_shots = shots
        except Exception as e:  # auth error, quota, connection — worker exits
            raise QPUFatal(f"ibm backend unavailable: {e}") from e
        return sampler
    raise QPUFatal(f"unknown mode {mode!r} (aer|ibm)")


def preprocess(train: np.ndarray, active: np.ndarray, n_components: int) -> tuple[np.ndarray, np.ndarray]:
    """Fit ONLY on the settled training set (I9): StandardScaler -> PCA(N) ->
    MinMaxScaler(0, π) for angle encoding."""
    n_components = max(2, min(int(n_components), train.shape[1]))
    std = StandardScaler().fit(train)
    pca = PCA(n_components=n_components, random_state=7).fit(std.transform(train))
    mm = MinMaxScaler(feature_range=(0.0, float(np.pi))).fit(pca.transform(std.transform(train)))
    X_train = mm.transform(pca.transform(std.transform(train)))
    X_active = mm.transform(pca.transform(std.transform(active)))
    return X_train, X_active


def build_kernel(mode: str, n_features: int, qubits: int, shots: int, timeout_s: int, cfg: dict):
    from qiskit.circuit.library import ZZFeatureMap
    from qiskit_machine_learning.kernels import FidelityQuantumKernel
    from qiskit_machine_learning.state_fidelities import ComputeUncompute

    sampler = _sampler_for(mode, qubits, shots, timeout_s)
    reps = int(cfg.get("kernel", {}).get("reps", 2))
    entanglement = cfg.get("kernel", {}).get("entanglement", "linear")
    feature_map = ZZFeatureMap(
        feature_dimension=n_features, reps=reps, entanglement=entanglement
    )
    fidelity = ComputeUncompute(sampler=sampler)
    kernel = FidelityQuantumKernel(feature_map=feature_map, fidelity=fidelity)
    return kernel, sampler, n_features


def fit_and_predict(
    X_train: np.ndarray,
    y_train: np.ndarray,
    X_active: np.ndarray,
    mode: str,
    qubits: int,
    shots: int,
    timeout_s: int,
    cfg: dict,
) -> KernelResult:
    t0 = time.time()
    kernel, sampler, n_features = build_kernel(
        mode, X_train.shape[1], qubits, shots, timeout_s, cfg
    )

    # Gram matrices: train x train (for the SVC) and active x train (analogs).
    K_train = np.asarray(kernel.evaluate(x_vec=X_train))
    K_pred = np.asarray(kernel.evaluate(x_vec=X_active, y_vec=X_train))

    # Calibrated precomputed-kernel classifier: SVC decision scores -> isotonic
    # probability (direct isotonic fit; avoids the CalibratedClassifierCV +
    # precomputed-kernel cross-fold indexing pitfall).
    svc = SVC(kernel="precomputed", C=float(cfg.get("calibration", {}).get("svc_c", 1.0)))
    svc.fit(K_train, y_train)
    iso = IsotonicRegression(out_of_bounds="clip", y_min=1e-4, y_max=1 - 1e-4)
    iso.fit(svc.decision_function(K_train), y_train)
    scores = svc.decision_function(K_pred)
    prob = np.clip(iso.predict(scores), 1e-4, 1 - 1e-4)

    top_k = int(cfg.get("kernel", {}).get("top_k", 5))
    threshold = float(cfg.get("kernel", {}).get("analog_threshold", 0.5))
    conf = np.empty(K_pred.shape[0])
    n_analog = np.empty(K_pred.shape[0], dtype=int)
    for i in range(K_pred.shape[0]):
        sims = np.sort(K_pred[i])[::-1]
        k = min(top_k, sims.size)
        conf[i] = float(np.mean(sims[:k])) if k else 0.0
        n_analog[i] = int(np.count_nonzero(sims > threshold))

    n_circuits = int(K_train.shape[0] * (K_train.shape[0] - 1) // 2 + K_pred.shape[0] * K_train.shape[0])
    raw_backend = getattr(sampler, "backend", None)
    backend = "" if raw_backend is None else str(raw_backend)  # run_worker fills a non-empty default
    return KernelResult(
        prob=prob,
        confidence=np.clip(conf, 0.0, 1.0),
        analog_count=n_analog,
        circuit_count=n_circuits,
        runtime_s=time.time() - t0,
        backend=backend,
    )