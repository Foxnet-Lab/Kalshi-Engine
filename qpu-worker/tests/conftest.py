"""Pytest config: make the worker modules importable regardless of CWD.
Run as `cd qpu-worker && pytest` (make test-qpu)."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))