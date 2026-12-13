"""Baseline capture (optimization plan 0.4).

Two modes:

  kernels (default, local, no Spark)
      Freezes silver + canonical kernel outputs over the frozen oracle cases.
      Silver row-level expectations already live in the oracle fixture; here we
      record counts + content hashes (drift sentinel) and full canonical rows
      (canonical has no other fixture). Runnable now:
          .venv/Scripts/python.exe scripts/capture_baseline.py --mode kernels

  live (workspace, requires Spark + ingested data)
      Snapshots Delta tables (count, schema, sorted rows, hash) AFTER the
      pipeline stages have run. Run the stages first, e.g.:
          python -m fundamentals_etl.jobs.databricks_pipeline --stage silver_facts --limit 200
          python -m fundamentals_etl.jobs.databricks_pipeline --stage canonical   --limit 200
          ...
          python scripts/capture_baseline.py --mode live --limit 200
      Output: tests/fixtures/baseline/live/<table>.json

These baselines are the "before" side of every Phase 1-9 parity gate.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from fundamentals_etl import silver_facts as sf  # noqa: E402
from tests.parity_utils import (  # noqa: E402
    canonical_hash, parse_date_columns, sort_rows, table_snapshot,
)

ORACLE = ROOT / "tests" / "fixtures" / "oracle" / "silver_cases.json"
BASE = ROOT / "tests" / "fixtures" / "baseline"

HIST_KEYS = ["cik", "taxonomy", "tag", "unit", "end_date", "period_type", "accn", "source"]
CUR_KEYS = ["cik", "taxonomy", "tag", "unit", "end_date", "period_type"]
IDX_KEYS = ["cik", "period_end", "period_type"]
CANON_KEYS = ["cik", "period_end", "metric"]

TABLE_KEYS = {
    "silver.fact_history": HIST_KEYS,
    "silver.fact_current": CUR_KEYS,
    "silver.period_index": IDX_KEYS,
    "silver.canonical_metric": CANON_KEYS,
    "silver.filing_notes": ["cik", "accession"],
    "silver.insider_txn": ["accession", "issuer_cik", "transaction_date", "tx_code", "owner"],
    "silver.holding_13f": ["manager_cik", "report_period", "cusip"],
    "gold.metrics_annual": ["ticker", "period_end"],
    "gold.metrics_latest_quarter": ["ticker", "period_end"],
    "gold.fundamentals_doc": ["ticker", "schema_version"],
    "bronze.cf_fact": ["cik", "taxonomy", "tag", "unit", "end_date", "accn"],
    "bronze.fsds_num": ["adsh", "tag", "version", "ddate", "qtrs", "uom", "segments"],
}


def _silver_from_case(case):
    cf = parse_date_columns(case["cf_rows"], ["start_date", "end_date", "filed"])
    num = parse_date_columns(case["num_rows"], ["ddate"])
    sub = parse_date_columns(case["sub_rows"], ["filed"])
    med = date.fromisoformat(case["min_end_date"]) if case["min_end_date"] else None
    facts = list(sf.facts_from_companyfacts(cf, min_end_date=med))
    facts.extend(sf.facts_from_fsds(num, sub, min_end_date=med))
    hist = sf.build_fact_history(facts)
    return hist, sf.build_fact_current(hist), sf.build_period_index(hist)


def capture_kernels(out_dir: Path, case_limit: int = 12):
    from fundamentals_etl import canonical

    data = json.loads(ORACLE.read_text(encoding="utf-8"))
    cases = [c for c in data["cases"] if not c["name"].startswith("random_")][:case_limit]
    out_dir.mkdir(parents=True, exist_ok=True)

    silver_summary, canon_rows = [], []
    for case in cases:
        hist, cur, idx = _silver_from_case(case)
        silver_summary.append({
            "name": case["name"],
            "fact_history_count": len(hist),
            "fact_current_count": len(cur),
            "period_index_count": len(idx),
            "fact_history_sha256": canonical_hash(hist, HIST_KEYS),
            "fact_current_sha256": canonical_hash(cur, CUR_KEYS),
            "period_index_sha256": canonical_hash(idx, IDX_KEYS),
        })
        cik = int(cur[0]["cik"]) if cur else 1
        rows = canonical.canonicalize_cik(cik, cur, idx)
        canon_rows.append({
            "name": case["name"], "cik": cik, "row_count": len(rows),
            "sha256": canonical_hash(rows, CANON_KEYS),
            "rows": sort_rows(rows, CANON_KEYS),
        })

    (out_dir / "silver_summary.json").write_text(
        json.dumps(silver_summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    (out_dir / "canonical_baseline.json").write_text(
        json.dumps(canon_rows, indent=2, ensure_ascii=False, default=str) + "\n", encoding="utf-8")
    print(f"kernels baseline: {len(cases)} cases -> {out_dir}")
    return silver_summary, canon_rows


def capture_live(spark, out_dir: Path, tables=None):
    out_dir.mkdir(parents=True, exist_ok=True)
    targets = tables or list(TABLE_KEYS)
    written = []
    for t in targets:
        key = TABLE_KEYS.get(t, ["cik"])
        full = t if "." in t and t.split(".")[0] in ("sec",) else f"sec.{t}"
        try:
            snap = table_snapshot(spark, full, key)
        except Exception as exc:
            print(f"skip {full}: {exc}")
            continue
        name = t.replace(".", "_") + ".json"
        (out_dir / name).write_text(
            json.dumps(snap, indent=2, ensure_ascii=False, default=str) + "\n", encoding="utf-8")
        written.append((full, snap["row_count"]))
    print(f"live baseline: {written} -> {out_dir}")
    return written


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--mode", choices=("kernels", "live"), default="kernels")
    p.add_argument("--limit", type=int, default=200, help="live: label only; stages run separately")
    p.add_argument("--case-limit", type=int, default=12)
    p.add_argument("--tables", nargs="*", default=None)
    p.add_argument("--out", default=None)
    args = p.parse_args(argv)

    if args.mode == "kernels":
        out = Path(args.out) if args.out else BASE / "kernels"
        capture_kernels(out, args.case_limit)
        return 0

    from pyspark.sql import SparkSession  # lazy: live mode only
    spark = SparkSession.builder.getOrCreate()
    out = Path(args.out) if args.out else BASE / f"live_limit{args.limit}"
    capture_live(spark, out, args.tables)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
