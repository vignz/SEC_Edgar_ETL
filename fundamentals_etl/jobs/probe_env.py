"""P0 environment probe.

Local checks are always safe. Network/MotherDuck checks are opt-in with
``--network`` and never print tokens.

Usage:
    python -m fundamentals_etl.jobs.probe_env
    python -m fundamentals_etl.jobs.probe_env --network
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from typing import Any, Dict

from fundamentals_etl.config import GOLDEN_DIR, REFERENCE_ROOT, reference_version


def check_local() -> Dict[str, Any]:
    """Verify the frozen reference package and golden masters are importable."""
    from tools.Stmt_Analysis import fin_json_report  # noqa: F401
    from tools.Stmt_Analysis.fin_metrics import (
        STATEMENT_FIELDS,
        TAG_CHAINS,
    )
    from tools.Stmt_Analysis.fin_signals import DEFAULT_MIN_13F_MANAGERS

    golden = sorted(p.name for p in GOLDEN_DIR.glob("golden_*"))
    return {
        "python": sys.version.split()[0],
        "reference_root": str(REFERENCE_ROOT),
        "reference_version": reference_version(),
        "tag_chains": len(TAG_CHAINS),
        "statement_fields": len(STATEMENT_FIELDS),
        "min_13f_managers": DEFAULT_MIN_13F_MANAGERS,
        "golden_files": golden,
        "imports_ok": True,
    }


def check_sec(timeout: float = 30.0) -> Dict[str, Any]:
    """Best-effort SEC reachability check. Requires SEC_USER_AGENT."""
    import requests

    ua = os.getenv("SEC_USER_AGENT")
    if not ua:
        return {"ok": False, "reason": "SEC_USER_AGENT is not set"}
    url = "https://www.sec.gov/files/company_tickers_exchange.json"
    try:
        r = requests.get(url, headers={"User-Agent": ua}, timeout=timeout)
        return {"ok": r.ok, "status": r.status_code, "bytes": len(r.content)}
    except Exception as exc:  # pragma: no cover - live network path
        return {"ok": False, "reason": str(exc)}


def check_motherduck(timeout: float = 30.0) -> Dict[str, Any]:
    """Best-effort MotherDuck connection check. Requires motherduck_token."""
    token = os.getenv("motherduck_token")
    if not token:
        return {"ok": False, "reason": "motherduck_token is not set"}
    try:
        import duckdb

        con = duckdb.connect("md:sec_serving", config={"motherduck_token": token})
        try:
            row = con.execute("SELECT 1").fetchone()
        finally:
            con.close()
        return {"ok": row == (1,)}
    except Exception as exc:  # pragma: no cover - live network path
        return {"ok": False, "reason": str(exc)}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--network",
        action="store_true",
        help="also check SEC and MotherDuck connectivity",
    )
    args = parser.parse_args(argv)

    result: Dict[str, Any] = {"local": check_local()}
    if args.network:
        result["sec"] = check_sec()
        result["motherduck"] = check_motherduck()

    print(json.dumps(result, indent=2, default=str))
    return 0 if result["local"].get("imports_ok") else 1


if __name__ == "__main__":
    raise SystemExit(main())