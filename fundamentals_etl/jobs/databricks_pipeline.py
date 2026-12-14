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


def _num_output_rows(spark, table: str) -> int:
    try:
        row = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").collect()[0]
        return int((row["operationMetrics"] or {}).get("numOutputRows") or 0)
    except Exception:
        return 0


def _table_schema(spark, table: str):
    """DDL-authoritative schema (plan B4): registered Delta table first, else
    the explicit bronze/silver/gold registry. NEVER infer types from data (the
    old _schema_from_rows mapped Python int -> LongType against DDL INT)."""
    try:
        return spark.table(table).schema
    except Exception:
        pass
    from fundamentals_etl.schemas import resolve_schema, to_spark_schema

    prefix = SETTINGS.catalog + "."
    key = table[len(prefix):] if table.startswith(prefix) else table
    try:
        resolve_schema(key)
    except KeyError:
        raise RuntimeError(
            f"table {table} does not exist and has no registry schema; "
            f"apply ddl/ first (types are never inferred from data)"
        )
    return to_spark_schema(key)


def _write_df(spark, table: str, df, mode: str = "overwrite") -> int:
    """One atomic Delta commit for a stage's DataFrame output (plan H3).

    Casts by name to the DDL/registered schema. Used by the native/Arrow stages
    (Phases 3-6); 'overwrite' gives an idempotent full rebuild in a single commit.
    """
    from pyspark.sql import functions as F

    schema = _table_schema(spark, table)
    aligned = df.select(*[F.col(f.name).cast(f.dataType) for f in schema.fields])
    aligned.write.mode(mode).saveAsTable(table)
    return _num_output_rows(spark, table)


def _write_rows(spark, table: str, rows, mode: str = "append") -> int:
    """Row-list write with the DDL-authoritative schema (replaces _write)."""
    rows = list(rows)
    if not rows:
        return 0
    schema = _table_schema(spark, table)
    spark.createDataFrame(rows, schema=schema).write.mode(mode).saveAsTable(table)
    return len(rows)


class _StageWriter:
    """Buffer a stage's per-key row outputs and flush in bounded batches.

    Plan H3: replaces one createDataFrame+commit per CIK with ~1 commit per
    table (bounded by flush_rows for large stages). Append mode and row content
    are unchanged from the per-CIK writes, so output is identical; only the
    commit count drops. Phases 3-6 replace this with _write_df (native single
    commit, no driver materialization).
    """

    def __init__(self, spark, *, flush_rows: int = 200_000, mode: str = "append"):
        self.spark = spark
        self.flush_rows = flush_rows
        self.mode = mode
        self._buf: Dict[str, List] = {}
        self._schema: Dict[str, Any] = {}
        self.total = 0

    def add(self, table: str, rows) -> None:
        rows = list(rows)
        if not rows:
            return
        buf = self._buf.setdefault(table, [])
        buf.extend(rows)
        if len(buf) >= self.flush_rows:
            self._flush(table)

    def _flush(self, table: str) -> None:
        buf = self._buf.get(table)
        if not buf:
            return
        if table not in self._schema:
            self._schema[table] = _table_schema(self.spark, table)
        self.spark.createDataFrame(buf, schema=self._schema[table]).write.mode(
            self.mode).saveAsTable(table)
        self.total += len(buf)
        self._buf[table] = []

    def close(self) -> int:
        for table in list(self._buf):
            self._flush(table)
        return self.total


def _manifest_path(args) -> Path:
    return Path(args.manifest)


def _cutoff(args) -> date:
    """Six-year default window; include leap-day slack."""
    years = max(1, int(getattr(args, "years", 6) or 6))
    return date.today() - timedelta(days=365 * years + 2)


def _shard_arg(value: str) -> Tuple[int, int]:
    """Parse ``I/N`` for the Python-engine member/table fan-out."""
    try:
        index_s, count_s = value.split("/", 1)
        index, count = int(index_s), int(count_s)
    except (AttributeError, ValueError):
        raise argparse.ArgumentTypeError("--shard must look like I/N, e.g. 0/8")
    if count < 1 or index < 0 or index >= count:
        raise argparse.ArgumentTypeError("--shard needs 0 <= I < N and N >= 1")
    return index, count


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
    entries = do_ingest(sources, Path(args.dest), manifest, client,
                        force=not getattr(args, "conditional_get", False))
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
    shard = getattr(args, "shard", None)
    engine = getattr(args, "engine", "spark")
    marker_dir = raw / ".parse_markers"
    # Gate on archive version + structural params only. The rolling --years
    # cutoff is deliberately EXCLUDED: bronze is append-only, so re-parsing an
    # unchanged archive just because the 6-year window shifted a day would
    # duplicate the overlap. The cutoff is applied at first parse per archive
    # version; to change the window, force a rebuild (remove .parse_markers or
    # ingest a new archive version). manifest_id must be stable per archive
    # version (the default "manual" is) for reruns to skip.
    base_gate = {"manifest_id": manifest_id}

    if engine == "spark":
        if shard:
            raise ValueError("--shard is only supported with --engine python")
        from fundamentals_etl import spark_bronze
        return spark_bronze.run(
            spark,
            raw_dir=raw,
            source=args.source,
            manifest_id=manifest_id,
            cutoff=cutoff,
            staging_dir=getattr(args, "staging_dir", None),
            limit_files=getattr(args, "limit_files", None),
            repack_parts=getattr(args, "repack_parts", 128),
            marker_dir=marker_dir,
            gate_params=base_gate,
        )

    total = 0
    cf = raw / "companyfacts.zip"
    sub = raw / "submissions.zip"
    if cf.exists() and args.source in ("all", "companyfacts"):
        g = dict(base_gate, engine="python", source="companyfacts", shard=shard)
        if not bronze.already_parsed(marker_dir, cf, **g):
            rows = bronze.write_bronze(
                spark, f"{SETTINGS.bronze}.cf_fact",
                bronze.iter_companyfacts(cf, manifest_id, min_end_date=cutoff,
                                         shard=shard),
            )
            bronze.mark_parsed(marker_dir, cf, rows, **g)
            total += rows
    if sub.exists() and args.source in ("all", "submissions"):
        g = dict(base_gate, engine="python", source="submissions", shard=shard)
        if not bronze.already_parsed(marker_dir, sub, **g):
            # Single pass over submissions.zip feeds both output tables (1.1/H5).
            rows = bronze.write_bronze_grouped(
                spark,
                bronze.iter_submissions(sub, manifest_id, min_filing_date=cutoff,
                                        shard=shard),
            )
            bronze.mark_parsed(marker_dir, sub, rows, **g)
            total += rows
    for path in sorted(raw.glob("*.zip")):
        name = path.name.lower()
        if name.endswith("_form13f.zip"):
            source, mapping = "f13", bronze._F13_TABLES
        elif name.endswith("_form345.zip"):
            source, mapping = "insider", bronze._INSIDER_TABLES
        elif "notes" in name:
            source, mapping = "fsnds", bronze._FSNDS_TABLES
        elif bronze.is_fsds_name(name):
            source, mapping = "fsds", bronze._FSDS_TABLES
        else:
            continue
        if args.source not in ("all", source):
            continue
        g = dict(base_gate, engine="python", source=source, shard=shard)
        if bronze.already_parsed(marker_dir, path, **g):
            continue
        zip_rows = 0
        for table, member in bronze.shard_items(mapping, shard):
            zip_rows += bronze.write_bronze(
                spark, table,
                bronze.iter_zip_table(path, table, member, manifest_id,
                                      min_date=cutoff),
            )
        bronze.mark_parsed(marker_dir, path, zip_rows, **g)
        total += zip_rows
    return total


def _silver_facts(args, spark, result) -> int:
    if args.dry_run:
        print("dry-run silver_facts: would build fact_history/current/period_index")
        return 0
    cutoff = _cutoff(args)
    if getattr(args, "silver_engine", "python") == "spark":
        from fundamentals_etl import silver_spark
        return silver_spark.run(spark, SETTINGS.bronze, SETTINGS.silver, cutoff,
                                limit=args.limit, write_df=_write_df)
    from pyspark.sql.functions import col
    cf = spark.table(f"{SETTINGS.bronze}.cf_fact")
    sub = spark.table(f"{SETTINGS.bronze}.fsds_sub")
    num = spark.table(f"{SETTINGS.bronze}.fsds_num")
    ciks = [r[0] for r in cf.select("cik").distinct().limit(args.limit or 100000).collect()]
    w = _StageWriter(spark)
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
        w.add(f"{SETTINGS.silver}.fact_history", hist)
        w.add(f"{SETTINGS.silver}.fact_current", cur)
        w.add(f"{SETTINGS.silver}.period_index", idx)
    return w.close()


def _canonical(args, spark, result) -> int:
    if args.dry_run:
        print("dry-run canonical: would resolve TAG_CHAINS and run DERIVERS")
        return 0
    cutoff = _cutoff(args)
    if getattr(args, "canonical_engine", "python") == "spark":
        from fundamentals_etl import canonical_spark
        return canonical_spark.run(spark, SETTINGS.silver, cutoff,
                                   limit=args.limit, write_df=_write_df)
    from pyspark.sql.functions import col
    facts = spark.table(f"{SETTINGS.silver}.fact_current")
    index = spark.table(f"{SETTINGS.silver}.period_index")
    ciks = [r[0] for r in facts.select("cik").distinct().limit(args.limit or 100000).collect()]
    w = _StageWriter(spark)
    for cik in ciks:
        fact_rows = [r.asDict() for r in facts.filter(col("cik") == cik).collect()
                     if r["end_date"] is not None and r["end_date"] >= cutoff]
        index_rows = [r.asDict() for r in index.filter(col("cik") == cik).collect()
                      if r["period_end"] is not None and r["period_end"] >= cutoff]
        rows = canonical.canonicalize_cik(cik, fact_rows, index_rows)
        w.add(f"{SETTINGS.silver}.canonical_metric", rows)
    return w.close()


def _notes(args, spark, result) -> int:
    if args.dry_run:
        print("dry-run notes: would parse FSNDS report frames")
        return 0
    cutoff = _cutoff(args)
    if getattr(args, "notes_engine", "python") == "spark":
        from fundamentals_etl import notes_spark
        return notes_spark.run(spark, SETTINGS.bronze, SETTINGS.silver,
                               cutoff=cutoff, limit=args.limit, write_df=_write_df)
    from pyspark.sql.functions import col
    subs = spark.table(f"{SETTINGS.bronze}.fsnds_sub")
    adsh_q = subs.select("adsh").distinct()
    if args.limit is not None:
        adsh_q = adsh_q.limit(args.limit)
    adshs = [r[0] for r in adsh_q.collect()]
    w = _StageWriter(spark)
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
        num_rows = take("fsnds_num", "")
        # fsnds_dim has no adsh column (it is keyed by dimhash and referenced
        # from fsnds_num.dimh), so filtering it by adsh fails analysis. Fetch
        # only the dimension members this filing's numeric facts point at.
        dimh = sorted({r.get("dimh") for r in num_rows if r.get("dimh")})
        dim_rows = []
        if dimh:
            dim_rows = [r.asDict() for r in spark.table(f"{SETTINGS.bronze}.fsnds_dim")
                        .filter(col("dimhash").isin(dimh)).collect()]
        notes_dict = notes.parse_filing_notes(
            int(sub[0].get("cik")), period, adsh,
            ren_rows=take("fsnds_ren", ""), pre_rows=take("fsnds_pre", ""),
            num_rows=num_rows, dim_rows=dim_rows,
            txt_rows=take("fsnds_txt", ""),
        )
        w.add(f"{SETTINGS.silver}.filing_notes", [notes.filing_notes_row(notes_dict)])
    return w.close()


def _governance(args, spark, result) -> int:
    if args.dry_run:
        print("dry-run governance: would normalize insider/13F")
        return 0
    if getattr(args, "governance_engine", "python") == "spark":
        from fundamentals_etl import governance_spark
        return governance_spark.run(spark, SETTINGS.bronze, SETTINGS.silver,
                                    limit=args.limit, write_df=_write_df)
    from pyspark.sql.functions import col
    subs = spark.table(f"{SETTINGS.bronze}.insider_submission")
    cik_q = subs.select("issuer_cik").distinct()
    if args.limit is not None:
        cik_q = cik_q.limit(args.limit)
    ciks = [r[0] for r in cik_q.collect()]
    w = _StageWriter(spark)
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
        w.add(f"{SETTINGS.silver}.insider_txn", rows)
    return w.close()


def _gold(args, spark, result) -> int:
    if args.dry_run:
        print("dry-run gold: would build metrics_annual/latest_quarter")
        return 0
    from pyspark.sql.functions import col
    cutoff = _cutoff(args)
    canonical_rows = spark.table(f"{SETTINGS.silver}.canonical_metric")
    ciks = [r[0] for r in canonical_rows.select("cik").distinct().limit(args.limit or 100000).collect()]
    w = _StageWriter(spark)
    for cik in ciks:
        rows = [r.asDict() for r in canonical_rows.filter(col("cik") == cik).collect()
                if r["period_end"] is not None and r["period_end"] >= cutoff]
        ticker = str(cik)  # dim_company join is a P8 refinement
        w.add(f"{SETTINGS.gold}.metrics_annual",
              gold.metrics_annual_rows(cik, ticker, rows))
        latest = gold.metrics_latest_quarter_row(cik, ticker, rows)
        if latest:
            w.add(f"{SETTINGS.gold}.metrics_latest_quarter", [latest])
    return w.close()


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
    parser.add_argument("--engine", choices=("python", "spark"), default="spark",
                        help="bronze engine: distributed Spark reads or the "
                             "single-process Python streamers")
    parser.add_argument("--silver-engine", choices=("python", "spark"), default="python",
                        help="silver_facts engine: native Spark (Phase 3) or the "
                             "Python per-CIK oracle loop. Default python until the "
                             "workspace shadow gate passes.")
    parser.add_argument("--canonical-engine", choices=("python", "spark"), default="python",
                        help="canonical engine: Arrow groupBy.applyInPandas (Phase 4) "
                             "or the Python per-CIK oracle loop. Default python until "
                             "the workspace shadow gate passes.")
    parser.add_argument("--notes-engine", choices=("python", "spark"), default="python",
                        help="notes engine: Arrow applyInPandas per accession "
                             "(Phase 5) or the per-adsh Python oracle loop.")
    parser.add_argument("--governance-engine", choices=("python", "spark"), default="python",
                        help="insider governance engine: Arrow applyInPandas per "
                             "issuer CIK or the per-CIK Python oracle loop.")
    parser.add_argument("--shard", type=_shard_arg, default=None,
                        help="Python engine fan-out: I/N selects member/table "
                             "shard I of N")
    parser.add_argument("--staging-dir", default=None,
                        help="bronze spark engine: where ZIP members are "
                             "extracted (default: <raw-dir>/_extracted)")
    parser.add_argument("--limit-files", type=int, default=None,
                        help="bronze spark engine: repack only the first N "
                             "ZIP members (smoke tests)")
    parser.add_argument("--repack-parts", type=int, default=128,
                        help="bronze spark engine: NDJSON part files for the "
                             "companyfacts/submissions archives (default 128)")
    parser.add_argument("--stable-only", action="store_true")
    parser.add_argument("--conditional-get", action="store_true",
                        help="ingest: use conditional GETs (304) instead of the "
                             "default forced fresh download. Default forces a "
                             "fresh download each run (latest data, overwrites "
                             "raw) because serverless Volume writes may not persist.")
    parser.add_argument("--rate", type=float, default=9.0)
    parser.add_argument("--database", default="sec_serving")
    parser.add_argument("--full-rebuild", action="store_true")
    parser.add_argument("--run-id", default=ops.new_run_id())
    args = parser.parse_args(argv)

    spark = None if args.dry_run else _spark()
    if spark is not None:
        ops.ensure_ops_tables(spark)
    tasks = STAGES if args.stage == "all" else (args.stage,)
    run_log = ops.RunLog()
    try:
        for task in tasks:
            with ops.stage(run_id=args.run_id, job="fundamentals_etl", task=task,
                           spark=spark, manifest_id=args.manifest_id,
                           run_log=run_log) as result:
                count = _STAGE_FUNCS[task](args, spark, result)
                result.rows_out = count
                print(f"{task}: {count} rows")
    finally:
        # One run_log commit per run (M10); flush even if a stage failed.
        run_log.flush(spark)
    return 0


if __name__ == "__main__":
    # Databricks serverless executes this file through an IPython kernel; any
    # SystemExit (even SystemExit(0)) is surfaced as a task failure. Raise
    # only for a non-zero code so a successful run exits cleanly.
    _code = main()
    if _code:
        raise SystemExit(_code)