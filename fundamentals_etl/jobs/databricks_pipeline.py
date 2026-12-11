"""Databricks pipeline entrypoint.

Stages are intentionally thin: they read/write Delta tables and call the pure
P2-P10 modules. Run one stage per task, or ``--stage all`` in a dry run.

Examples:
    python -m fundamentals_etl.jobs.databricks_pipeline --stage ingest
    python -m fundamentals_etl.jobs.databricks_pipeline --stage silver_facts --limit 20
    python -m fundamentals_etl.jobs.databricks_pipeline --stage all --dry-run
"""

from __future__ import annotations

import argparse
import os
import re
import sys
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional

from fundamentals_etl.config import SETTINGS
from fundamentals_etl import bronze, canonical, governance, gold, notes, ops, publish, silver_facts

STAGES = (
    "ingest", "bronze", "silver_facts", "canonical", "notes",
    "governance", "gold", "publish",
)


def _spark():
    try:
        from pyspark.sql import SparkSession
        return SparkSession.builder.getOrCreate()
    except Exception:
        return None


def _rows(df, limit: Optional[int] = None) -> List[Dict[str, Any]]:
    selected = df.limit(limit) if limit else df
    return [r.asDict(recursive=True) for r in selected.collect()]


def _schema_from_rows(rows: List[Dict[str, Any]]):
    """Fallback schema for a table that does not exist yet.

    Spark Connect cannot infer a type when every value of a column is None
    (CANNOT_DETERMINE_TYPE), which happens for e.g. ``period_index
    .superseded_by``. Such columns default to STRING; otherwise the type of
    the first non-null value is used.
    """
    from pyspark.sql import types as T

    py_types = {
        bool: T.BooleanType(),
        int: T.LongType(),
        float: T.DoubleType(),
        str: T.StringType(),
        bytes: T.BinaryType(),
        date: T.DateType(),
        datetime: T.TimestampType(),
    }
    fields = []
    for name in rows[0]:
        stype = None
        for row in rows:
            value = row.get(name)
            if value is not None:
                stype = py_types.get(type(value), T.StringType())
                break
        fields.append(T.StructField(name, stype or T.StringType(), True))
    return T.StructType(fields)


_SCHEMA_CACHE: Dict[str, Any] = {}


def _write_schema(spark, table: str, rows: List[Dict[str, Any]]):
    """Prefer the Delta table's registered schema; build one only if absent."""
    if table not in _SCHEMA_CACHE:
        try:
            _SCHEMA_CACHE[table] = spark.table(table).schema
        except Exception:
            _SCHEMA_CACHE[table] = _schema_from_rows(rows)
    return _SCHEMA_CACHE[table]


def _write(spark, table: str, rows: Iterable[Dict[str, Any]]) -> int:
    rows = list(rows)
    if not rows:
        return 0
    schema = _write_schema(spark, table, rows)
    spark.createDataFrame(rows, schema=schema).write.mode("append").saveAsTable(table)
    return len(rows)


def _manifest_path(args) -> Path:
    return Path(args.manifest)


def _cutoff(args) -> date:
    """Six-year default window; include leap-day slack."""
    years = max(1, int(getattr(args, "years", 6) or 6))
    return date.today() - timedelta(days=365 * years + 2)


def _ingest(args, spark, result) -> int:
    if args.dry_run:
        print("dry-run ingest: would resolve/download SEC sources")
        return 0
    from fundamentals_etl.sources.http import SecClient
    from fundamentals_etl.sources.manifest import Manifest
    from fundamentals_etl.sources.ingest import ingest as do_ingest
    from fundamentals_etl.jobs.ingest_sources import resolve_all

    client = SecClient(rate_per_sec=args.rate)
    manifest = Manifest.load(_manifest_path(args))
    sources = resolve_all(client, include_index=not args.stable_only)
    entries = do_ingest(sources, Path(args.dest), manifest, client)
    ops.write_manifest([e.to_dict() for e in entries], spark=spark,
                       json_path=_manifest_path(args))
    return len(entries)


def _bronze(args, spark, result) -> int:
    if args.dry_run:
        print("dry-run bronze: would parse raw SEC files")
        return 0
    raw = Path(args.raw_dir)
    manifest_id = args.manifest_id or "manual"
    cutoff = _cutoff(args)
    total = 0
    cf = raw / "companyfacts.zip"
    sub = raw / "submissions.zip"
    if cf.exists() and args.source in ("all", "companyfacts"):
        total += bronze.write_bronze(
            spark, f"{SETTINGS.bronze}.cf_fact",
            bronze.iter_companyfacts(cf, manifest_id, min_end_date=cutoff),
        )
    if sub.exists() and args.source in ("all", "submissions"):
        total += bronze.write_bronze(
            spark, f"{SETTINGS.bronze}.submissions",
            (r for t, r in bronze.iter_submissions(
                sub, manifest_id, min_filing_date=cutoff)
             if t == "bronze.submissions"),
        )
        total += bronze.write_bronze(
            spark, f"{SETTINGS.bronze}.filing",
            (r for t, r in bronze.iter_submissions(
                sub, manifest_id, min_filing_date=cutoff)
             if t == "bronze.filing"),
        )
    for path in sorted(raw.glob("*.zip")):
        name = path.name.lower()
        if name.endswith("_form13f.zip"):
            source, mapping = "f13", bronze._F13_TABLES
        elif name.endswith("_form345.zip"):
            source, mapping = "insider", bronze._INSIDER_TABLES
        elif "notes" in name:
            source, mapping = "fsnds", bronze._FSNDS_TABLES
        elif re.fullmatch(r"\d{4}q[1-4]\.zip", name):
            source, mapping = "fsds", bronze._FSDS_TABLES
        else:
            continue
        if args.source not in ("all", source):
            continue
        for table, member in mapping.items():
            total += bronze.write_bronze(
                spark, table,
                bronze.iter_zip_table(path, table, member, manifest_id,
                                      min_date=cutoff),
            )
    return total


def _silver_facts(args, spark, result) -> int:
    if args.dry_run:
        print("dry-run silver_facts: would build fact_history/current/period_index")
        return 0
    from pyspark.sql.functions import col
    cutoff = _cutoff(args)
    cf = spark.table(f"{SETTINGS.bronze}.cf_fact")
    sub = spark.table(f"{SETTINGS.bronze}.fsds_sub")
    num = spark.table(f"{SETTINGS.bronze}.fsds_num")
    ciks = [r[0] for r in cf.select("cik").distinct().limit(args.limit or 100000).collect()]
    total = 0
    for cik in ciks:
        cf_rows = [r.asDict() for r in cf.filter(col("cik") == cik).collect()]
        adshs = [r.asDict() for r in sub.filter(col("cik") == cik).collect()]
        ids = [r.get("adsh") for r in adshs if r.get("adsh")]
        num_rows = []
        if ids:
            num_rows = [r.asDict() for r in num.filter(col("adsh").isin(ids)).collect()]
        facts = list(silver_facts.facts_from_companyfacts(
            cf_rows, min_end_date=cutoff))
        facts.extend(silver_facts.facts_from_fsds(
            num_rows, adshs, min_end_date=cutoff))
        hist = silver_facts.build_fact_history(facts)
        cur = silver_facts.build_fact_current(hist)
        idx = silver_facts.build_period_index(hist)
        total += _write(spark, f"{SETTINGS.silver}.fact_history", hist)
        total += _write(spark, f"{SETTINGS.silver}.fact_current", cur)
        total += _write(spark, f"{SETTINGS.silver}.period_index", idx)
    return total


def _canonical(args, spark, result) -> int:
    if args.dry_run:
        print("dry-run canonical: would resolve TAG_CHAINS and run DERIVERS")
        return 0
    from pyspark.sql.functions import col
    cutoff = _cutoff(args)
    facts = spark.table(f"{SETTINGS.silver}.fact_current")
    index = spark.table(f"{SETTINGS.silver}.period_index")
    ciks = [r[0] for r in facts.select("cik").distinct().limit(args.limit or 100000).collect()]
    total = 0
    for cik in ciks:
        fact_rows = [r.asDict() for r in facts.filter(col("cik") == cik).collect()
                     if r["end_date"] is not None and r["end_date"] >= cutoff]
        index_rows = [r.asDict() for r in index.filter(col("cik") == cik).collect()
                      if r["period_end"] is not None and r["period_end"] >= cutoff]
        rows = canonical.canonicalize_cik(cik, fact_rows, index_rows)
        total += _write(spark, f"{SETTINGS.silver}.canonical_metric", rows)
    return total


def _notes(args, spark, result) -> int:
    if args.dry_run:
        print("dry-run notes: would parse FSNDS report frames")
        return 0
    from pyspark.sql.functions import col
    cutoff = _cutoff(args)
    subs = spark.table(f"{SETTINGS.bronze}.fsnds_sub")
    adshs = [r[0] for r in subs.select("adsh").distinct().limit(args.limit or 1000).collect()]
    total = 0
    for adsh in adshs:
        sub = [r.asDict() for r in subs.filter(col("adsh") == adsh).collect()]
        if not sub:
            continue
        if sub[0].get("period") is not None and sub[0]["period"] < cutoff:
            continue
        def take(table, member):
            return [r.asDict() for r in spark.table(f"{SETTINGS.bronze}.{table}")
                    .filter(col("adsh") == adsh).collect()]
        period = sub[0].get("period")
        notes_dict = notes.parse_filing_notes(
            int(sub[0].get("cik")), period, adsh,
            ren_rows=take("fsnds_ren", ""), pre_rows=take("fsnds_pre", ""),
            num_rows=take("fsnds_num", ""), dim_rows=take("fsnds_dim", ""),
            txt_rows=take("fsnds_txt", ""),
        )
        total += _write(spark, f"{SETTINGS.silver}.filing_notes",
                        [notes.filing_notes_row(notes_dict)])
    return total


def _governance(args, spark, result) -> int:
    if args.dry_run:
        print("dry-run governance: would normalize insider/13F")
        return 0
    from pyspark.sql.functions import col
    subs = spark.table(f"{SETTINGS.bronze}.insider_submission")
    ciks = [r[0] for r in subs.select("issuer_cik").distinct().limit(args.limit or 1000).collect()]
    total = 0
    for cik in ciks:
        def take(table):
            return [r.asDict() for r in spark.table(f"{SETTINGS.bronze}.{table}")
                    .filter(col("accession").isin(
                        [x[0] for x in subs.filter(col("issuer_cik") == cik)
                         .select("accession").collect()])).collect()]
        rows = governance.insider_rows(
            [r.asDict() for r in subs.filter(col("issuer_cik") == cik).collect()],
            take("insider_owner"), take("insider_nonderiv_trans"),
            take("insider_deriv_trans"), target_cik=int(cik), cap=200,
        )
        total += _write(spark, f"{SETTINGS.silver}.insider_txn", rows)
    return total


def _gold(args, spark, result) -> int:
    if args.dry_run:
        print("dry-run gold: would build metrics_annual/latest_quarter")
        return 0
    from pyspark.sql.functions import col
    cutoff = _cutoff(args)
    canonical_rows = spark.table(f"{SETTINGS.silver}.canonical_metric")
    ciks = [r[0] for r in canonical_rows.select("cik").distinct().limit(args.limit or 100000).collect()]
    total = 0
    for cik in ciks:
        rows = [r.asDict() for r in canonical_rows.filter(col("cik") == cik).collect()
                if r["period_end"] is not None and r["period_end"] >= cutoff]
        ticker = str(cik)  # dim_company join is a P8 refinement
        total += _write(spark, f"{SETTINGS.gold}.metrics_annual",
                        gold.metrics_annual_rows(cik, ticker, rows))
        latest = gold.metrics_latest_quarter_row(cik, ticker, rows)
        if latest:
            total += _write(spark, f"{SETTINGS.gold}.metrics_latest_quarter", [latest])
    return total


def _publish(args, spark, result) -> int:
    if args.dry_run:
        print("dry-run publish: would stage+swap fundamentals_doc")
        return 0
    docs = [r.asDict() for r in spark.table(f"{SETTINGS.gold}.fundamentals_doc").collect()]
    con = publish.connect_motherduck(args.database)
    return publish.publish_docs(con, docs, full_rebuild=args.full_rebuild)


_STAGE_FUNCS: Dict[str, Callable] = {
    "ingest": _ingest,
    "bronze": _bronze,
    "silver_facts": _silver_facts,
    "canonical": _canonical,
    "notes": _notes,
    "governance": _governance,
    "gold": _gold,
    "publish": _publish,
}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stage", choices=STAGES + ("all",), default="all")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--years", type=int, default=6,
                        help="Financial data window in years (default 6: 5 output + 1 prior)")
    parser.add_argument("--raw-dir", default="data/raw")
    parser.add_argument("--dest", default="data/raw")
    parser.add_argument("--manifest", default="data/manifest.json")
    parser.add_argument("--manifest-id", default=None)
    parser.add_argument("--source", default="all")
    parser.add_argument("--stable-only", action="store_true")
    parser.add_argument("--rate", type=float, default=9.0)
    parser.add_argument("--database", default="sec_serving")
    parser.add_argument("--full-rebuild", action="store_true")
    parser.add_argument("--run-id", default=ops.new_run_id())
    args = parser.parse_args(argv)

    spark = None if args.dry_run else _spark()
    if spark is not None:
        ops.ensure_ops_tables(spark)
    tasks = STAGES if args.stage == "all" else (args.stage,)
    for task in tasks:
        with ops.stage(run_id=args.run_id, job="fundamentals_etl", task=task,
                       spark=spark, manifest_id=args.manifest_id) as result:
            count = _STAGE_FUNCS[task](args, spark, result)
            result.rows_out = count
            print(f"{task}: {count} rows")
    return 0


if __name__ == "__main__":
    # Databricks serverless executes this file through an IPython kernel; any
    # SystemExit (even SystemExit(0)) is surfaced as a task failure. Raise
    # only for a non-zero code so a successful run exits cleanly.
    _code = main()
    if _code:
        raise SystemExit(_code)