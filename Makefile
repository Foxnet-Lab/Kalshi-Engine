# Kalshi-Engine root makefile (docs/QPU-ENHANCEMENT-SPEC.md §2).
# Go and Python are strictly isolated: `go build/test` never needs Python/Qiskit,
# `test-qpu` runs inside the qpu-worker venv.

PYTHON := .venv/bin/python

.PHONY: test-go test-go-race test-qpu test qpu-aer qpu-ibm qpu-setup demo-artifact

# --- Go engine (kalshi-v2) ---
test-go:
	cd code && go vet ./... && go test -timeout 120s ./...

# Race-enabled Go tests — canonical run is in CI (ubuntu-latest; dev sandboxes
# with a 39-bit VMA cannot run ThreadSanitizer, CODE-M0.md).
test-go-race:
	cd code && go test -race -timeout 300s ./...

# --- Offline QPU worker ---
qpu-setup:
	cd qpu-worker && uv venv --python 3.12 .venv && $(PYTHON) -m pip install -e '.[dev]'

test-qpu:
	cd qpu-worker && $(PYTHON) -m pytest -q

# --- all tests (both sides) ---
# `test` = fast gate (vet + unit tests + qpu pytest). The race-enabled Go suite
# is intentionally separate: run `make test-go-race` for ThreadSanitizer (the
# canonical CI run — dev sandboxes with a 39-bit VMA cannot run it, CODE-M0.md).
test: test-go test-qpu

# --- worker runs (drop an atomic artifact to artifacts/) ---
qpu-aer:
	cd qpu-worker && $(PYTHON) run_worker.py --memory-dir samples/qpu-demo-memory --output ../artifacts/qpu_priors.json --mode aer --qubits 8 --pca-n 6 --shots 512

qpu-ibm:
	cd qpu-worker && $(PYTHON) run_worker.py --memory-dir samples/qpu-demo-memory --output ../artifacts/qpu_priors.json --mode ibm

demo-artifact: qpu-aer