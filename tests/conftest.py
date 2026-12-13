"""Pytest path setup for Phase 0 tooling.

Ensures the repo root (for ``fundamentals_etl`` / ``tools``) and the tests
directory (for sibling helpers like ``parity_utils``) are importable regardless
of the caller's working directory. Idempotent; does not alter ETL behavior.
"""

import sys
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[1]
_TESTS = Path(__file__).resolve().parent

for _p in (str(_ROOT), str(_TESTS)):
    if _p not in sys.path:
        sys.path.insert(0, _p)
