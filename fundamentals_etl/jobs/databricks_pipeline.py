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
from datetime import date, timedelta
from pathlib import Path
from typing import Callable, Dict

from fundamentals_etl.config import SETTINGS
from fundamentals_etl import ops, publish

STAGES = (
    "ingest", "bronze", "silver_facts", "dim_company", "canonical", "notes",
    "governance", "cusip_map", "holding_13f", "gold", "gold_summaries",
    "builder_inputs", "peer_baseline", "build", "publish",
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
    from fundamentals_etl import spark_bronze

    # Gate on archive version + manifest only. The rolling --years cutoff is
    # deliberately excluded: bronze is append-only, so re-parsing an unchanged
    # archive because the window shifted would duplicate the overlap.
    return spark_bronze.run(
        spark,
        raw_dir=raw,
        source=args.source,
        manifest_id=manifest_id,
        cutoff=_cutoff(args),
        staging_dir=getattr(args, "staging_dir", None),
        limit_files=getattr(args, "limit_files", None),
        repack_parts=getattr(args, "repack_parts", 128),
        marker_dir=raw / ".parse_markers",
        gate_params={"manifest_id": manifest_id},
    )


def _silver_facts(args, spark, result) -> int:
    if args.dry_run:
        print("dry-run silver_facts: would build fact_history/current/period_index")
        return 0
    from fundamentals_etl import silver_spark
    return silver_spark.run(spark, SETTINGS.bronze, SETTINGS.silver,
                            _cutoff(args), limit=args.limit, write_df=_write_df)


def _dim_company(args, spark, result) -> int:
    if args.dry_run:
        print("dry-run dim_company: would build silver.dim_company")
        return 0
    from fundamentals_etl import dim_company
    return dim_company.run(spark, SETTINGS.bronze, SETTINGS.ref, SETTINGS.silver,
                           write_df=_write_df)


def _canonical(args, spark, result) -> int:
    if args.dry_run:
        print("dry-run canonical: would resolve TAG_CHAINS and run DERIVERS")
        return 0
    from fundamentals_etl import canonical_spark
    return canonical_spark.run(spark, SETTINGS.silver, _cutoff(args),
                               limit=args.limit, write_df=_write_df)


def _notes(args, spark, result) -> int:
    if args.dry_run:
        print("dry-run notes: would parse FSNDS report frames")
        return 0
    from fundamentals_etl import notes_spark
    return notes_spark.run(spark, SETTINGS.bronze, SETTINGS.silver,
                           cutoff=_cutoff(args), limit=args.limit,
                           write_df=_write_df)


def _governance(args, spark, result) -> int:
    if args.dry_run:
        print("dry-run governance: would normalize insider/13F")
        return 0
    from fundamentals_etl import governance_spark
    return governance_spark.run(spark, SETTINGS.bronze, SETTINGS.silver,
                                limit=args.limit, write_df=_write_df)


def _cusip_map(args, spark, result) -> int:
    if args.dry_run:
        print("dry-run cusip_map: would resolve new 13F CUSIPs via OpenFIGI")
        return 0
    from fundamentals_etl import cusip_map_spark
    key = getattr(args, "openfigi_key", None) or os.getenv("OPENFIGI_API_KEY")
    return cusip_map_spark.run(spark, SETTINGS.bronze, SETTINGS.ref,
                               limit=args.limit, api_key=key, write_df=_write_df)


def _holding_13f(args, spark, result) -> int:
    if args.dry_run:
        print("dry-run holding_13f: would build silver.holding_13f")
        return 0
    from fundamentals_etl import holding_13f_spark
    return holding_13f_spark.run(spark, SETTINGS.bronze, SETTINGS.ref,
                                 SETTINGS.silver, limit=args.limit,
                                 write_df=_write_df)


def _gold(args, spark, result) -> int:
    if args.dry_run:
        print("dry-run gold: would build metrics_annual/latest_quarter")
        return 0
    from fundamentals_etl import gold_metrics_spark
    return gold_metrics_spark.run(
        spark, SETTINGS.silver, SETTINGS.gold,
        cutoff=_cutoff(args), limit=args.limit, write_df=_write_df)


def _gold_summaries(args, spark, result) -> int:
    if args.dry_run:
        print("dry-run gold_summaries: would build insider/13F summary tables")
        return 0
    from fundamentals_etl import gold_summaries_spark
    return gold_summaries_spark.run(spark, SETTINGS.silver, SETTINGS.gold,
                                    limit=args.limit, write_df=_write_df)


def _builder_inputs(args, spark, result) -> int:
    if args.dry_run:
        print("dry-run builder_inputs: would build gold.builder_inputs")
        return 0
    from fundamentals_etl import builder_inputs
    return builder_inputs.run(spark, SETTINGS.silver, SETTINGS.ref,
                              SETTINGS.gold, limit=args.limit,
                              write_df=_write_df)


def _peer_baseline(args, spark, result) -> int:
    if args.dry_run:
        print("dry-run peer_baseline: would write gold.peer_baseline")
        return 0
    from fundamentals_etl import peer_baseline_spark
    return peer_baseline_spark.run(spark, SETTINGS.silver, SETTINGS.gold,
                                   limit=args.limit, write_df=_write_df)


def _build(args, spark, result) -> int:
    if args.dry_run:
        print("dry-run build: would write gold.fundamentals_doc")
        return 0
    from fundamentals_etl import build_stage
    return build_stage.run(spark, SETTINGS.silver, SETTINGS.gold,
                           limit=args.limit, write_df=_write_df)


def _publish(args, spark, result) -> int:
    if args.dry_run:
        print("dry-run publish: would stage+swap docs/company/metrics/peer_baseline")
        return 0
    import shutil

    from pyspark.sql import functions as F

    docs_df = spark.table(f"{SETTINGS.gold}.fundamentals_doc").select(
        *publish.DOC_COLUMNS)
    # Serving tables declare these NOT NULL; never upload rows that cannot be
    # inserted (a NULL/blank ticker has no serving identity).
    docs_required = ("ticker", "schema_version", "as_of", "built_at",
                     "content_hash", "builder_version", "peer_set_version",
                     "config_version")
    docs_cond = F.col("ticker").isNotNull() & (F.trim("ticker") != "")
    for name in docs_required[1:]:
        docs_cond = docs_cond & F.col(name).isNotNull()
    docs_df = docs_df.filter(docs_cond)

    company_df = (spark.table(f"{SETTINGS.silver}.dim_company")
                  .select(*publish.COMPANY_COLUMNS)
                  .filter(F.col("ticker").isNotNull()
                          & (F.trim("ticker") != "")
                          & F.col("cik").isNotNull())
                  .dropDuplicates(["ticker"]))

    # gold.metrics_annual is the 126-metric Appendix A inventory; the serving
    # table's nullable altman_z_score is not in it. Publish NULL rather than
    # failing the whole swap.
    metrics_table = spark.table(f"{SETTINGS.gold}.metrics_annual")
    available = set(metrics_table.columns)
    missing = [c for c in publish.METRICS_COLUMNS if c not in available]
    if missing:
        print(f"publish: metrics_annual missing columns {missing}; "
              f"publishing NULL")
    metrics_df = metrics_table.select(*[
        F.col(c) if c in available else F.lit(None).cast("double").alias(c)
        for c in publish.METRICS_COLUMNS])
    metrics_df = metrics_df.filter(
        F.col("ticker").isNotNull() & (F.trim("ticker") != "")
        & F.col("cik").isNotNull() & F.col("fy_label").isNotNull()
        & F.col("period_end").isNotNull())

    peer_df = (spark.table(f"{SETTINGS.gold}.peer_baseline")
               .select(*publish.PEER_BASELINE_COLUMNS)
               .filter(F.col("sic_group").isNotNull()
                       & F.col("metric").isNotNull()
                       & F.col("as_of").isNotNull()))

    # Spark writes the serving data as Parquet; DuckDB/MotherDuck then loads
    # each table with a single set-based INSERT ... SELECT (bulk), instead of
    # one remote INSERT per row.
    run_key = re.sub(r"[^A-Za-z0-9._-]", "_", str(args.run_id))
    root = f"{SETTINGS.raw_path}/_publish/{run_key}"
    paths = {
        "fundamentals_doc": f"{root}/fundamentals_doc",
        "company": f"{root}/company",
        "metrics_annual": f"{root}/metrics_annual",
        "peer_baseline": f"{root}/peer_baseline",
    }
    try:
        docs_df.write.mode("overwrite").parquet(paths["fundamentals_doc"])
        company_df.write.mode("overwrite").parquet(paths["company"])
        metrics_df.write.mode("overwrite").parquet(paths["metrics_annual"])
        peer_df.write.mode("overwrite").parquet(paths["peer_baseline"])

        con = publish.connect_motherduck(args.database)
        publish.ensure_serving_tables(con)
        total = 0
        n = publish.publish_docs_parquet(
            con, f"{paths['fundamentals_doc']}/*.parquet",
            full_rebuild=args.full_rebuild,
            run_id=args.run_id, manifest_id=args.manifest_id)
        total += n
        print(f"publish: fundamentals_doc {n} rows")
        n = publish._publish_table_parquet(
            con, "company", f"{paths['company']}/*.parquet",
            publish.COMPANY_COLUMNS, key_cols=("ticker",),
            full_rebuild=args.full_rebuild,
            run_id=args.run_id, manifest_id=args.manifest_id)
        total += n
        print(f"publish: company {n} rows")
        n = publish._publish_table_parquet(
            con, "metrics_annual", f"{paths['metrics_annual']}/*.parquet",
            publish.METRICS_COLUMNS, key_cols=("ticker",),
            full_rebuild=args.full_rebuild,
            run_id=args.run_id, manifest_id=args.manifest_id)
        total += n
        print(f"publish: metrics_annual {n} rows")
        n = publish._publish_table_parquet(
            con, "peer_baseline", f"{paths['peer_baseline']}/*.parquet",
            publish.PEER_BASELINE_COLUMNS,
            key_cols=("sic_group", "metric", "as_of"), always_full=True,
            full_rebuild=args.full_rebuild,
            run_id=args.run_id, manifest_id=args.manifest_id)
        total += n
        print(f"publish: peer_baseline {n} rows")
        return total
    finally:
        shutil.rmtree(root, ignore_errors=True)


_STAGE_FUNCS: Dict[str, Callable] = {
    "ingest": _ingest,
    "bronze": _bronze,
    "silver_facts": _silver_facts,
    "dim_company": _dim_company,
    "canonical": _canonical,
    "notes": _notes,
    "governance": _governance,
    "cusip_map": _cusip_map,
    "holding_13f": _holding_13f,
    "gold": _gold,
    "gold_summaries": _gold_summaries,
    "builder_inputs": _builder_inputs,
    "peer_baseline": _peer_baseline,
    "build": _build,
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
    parser.add_argument("--openfigi-key", default=None,
                        help="OpenFIGI API key; defaults to OPENFIGI_API_KEY "
                             "(wired from the openfigi/api_key secret in jobs).")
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
    parser.add_argument("--database", default="md:sec_serving",
                        help="MotherDuck database (md:name) or a local DuckDB "
                             "path for offline publish tests.")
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