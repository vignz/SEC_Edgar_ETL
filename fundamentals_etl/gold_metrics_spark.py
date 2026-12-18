"""Distributed gold metrics (Phase A).

Replaces the per-CIK driver loop in ``--stage gold`` (one Spark job and one
``collect()`` per company, up to the old 100k cap) with one shuffle and one
Arrow group per CIK. This is the same pattern as ``canonical_spark`` /
``silver_spark`` and preserves output by construction: the frozen
``gold.metrics_annual_rows`` / ``gold.metrics_latest_quarter_row`` kernels are
called unchanged, on the same cutoff-filtered rows.

Rows are sorted by ``(period_end, metric)`` before the kernels run. The
canonical writer already emits that order, and the kernels use it for the
first-row period metadata and for the ``values_json`` key order. Sorting here
makes a group independent of shuffle order.

Both tables are written with the injected ``write_df`` (the pipeline's
``_write_df`` casts to the DDL schema and overwrites atomically). The old
driver loop appended, so reruns duplicated rows; this path replaces the table
contents instead.

Requires the project wheel on executors (the gold_serving_etl environment
installs it).
"""

from __future__ import annotations

import json
from datetime import date
from typing import Any, Dict, Iterable, List, Optional, Tuple

from . import gold
from .arrow_utils import frame


def _sorted(recs: Iterable[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Canonical writer order: (period_end, metric); stable for equal keys."""
    return sorted(recs, key=lambda r: (str(r.get("period_end") or ""),
                                       str(r.get("metric") or "")))


def kernel_rows(recs: Iterable[Dict[str, Any]]) -> Tuple[List[Dict[str, Any]], Optional[Dict[str, Any]]]:
    """Run the frozen kernels for one CIK's cutoff-filtered rows."""
    rows = _sorted(recs)
    if not rows:
        return [], None
    cik = int(rows[0]["cik"])
    ticker = rows[0].get("ticker") or str(cik)
    annual = gold.metrics_annual_rows(cik, ticker, rows)
    latest = gold.metrics_latest_quarter_row(cik, ticker, rows)
    return annual, latest


def group_frame(recs: Iterable[Dict[str, Any]], annual_cols: List[str],
                annual_dtypes: Dict[str, str], latest_cols: List[str],
                latest_dtypes: Dict[str, str]):
    """One ``applyInPandas`` batch: annual rows plus one prefixed latest row."""
    annual, latest = kernel_rows(recs)
    all_columns = list(annual_cols) + list(latest_cols) + ["_kind"]
    dtypes = {**annual_dtypes, **latest_dtypes, "_kind": "string"}
    rows: List[Dict[str, Any]] = [{**r, "_kind": "annual"} for r in annual]
    if latest:
        rows.append({**{f"q_{k}": v for k, v in latest.items()},
                     "_kind": "latest"})
    return frame(rows, all_columns, dtypes)


def run(spark, silver: str, gold_schema: str,
        cutoff: Optional[date] = None, limit: Optional[int] = None,
        write_df=None) -> int:
    """Build gold.metrics_annual and gold.metrics_latest_quarter distributed.

    ``limit`` is applied to the distinct CIK universe before filtering, which
    matches the old ``--limit`` oracle. Without a limit the full universe is
    processed (the old loop silently capped at 100,000 CIKs).
    """
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType, StructField, StructType

    annual_schema = spark.table(f"{gold_schema}.metrics_annual").schema
    latest_schema = spark.table(f"{gold_schema}.metrics_latest_quarter").schema
    annual_cols = [f.name for f in annual_schema.fields]
    annual_dtypes = {f.name: f.dataType.simpleString()
                     for f in annual_schema.fields}
    latest_cols = [f"q_{f.name}" for f in latest_schema.fields]
    latest_dtypes = {f"q_{f.name}": f.dataType.simpleString()
                     for f in latest_schema.fields}
    union_schema = StructType(
        list(annual_schema.fields)
        + [StructField(f"q_{f.name}", f.dataType, f.nullable)
           for f in latest_schema.fields]
        + [StructField("_kind", StringType(), True)]
    )

    rows = spark.table(f"{silver}.canonical_metric")
    if limit is not None:
        # Same universe as the Python oracle: distinct CIKs from the
        # unfiltered canonical table, then keep only those with live rows.
        ciks = rows.select("cik").distinct().limit(limit)
        rows = rows.join(ciks, "cik", "left_semi")
    rows = rows.filter(F.col("period_end").isNotNull())
    if cutoff is not None:
        rows = rows.filter(F.col("period_end") >= F.lit(cutoff))

    try:
        dim = (spark.table(f"{silver}.dim_company")
               .select("cik", "ticker")
               .filter(F.col("ticker").isNotNull())
               .dropDuplicates(["cik"]))
        rows = rows.join(dim, "cik", "left")
    except Exception:
        # The dimension is optional for P8; fall back to the CIK string.
        rows = rows.withColumn("ticker", F.lit(None).cast("string"))

    ticker_expr = F.when(
        F.col("ticker").isNull() | (F.trim(F.col("ticker")) == F.lit("")),
        F.col("cik").cast("string"),
    ).otherwise(F.col("ticker"))
    prepared = rows.select(
        F.col("cik"),
        ticker_expr.alias("ticker"),
        F.col("period_end"),
        F.col("metric"),
        F.col("value"),
        F.col("fiscal_year"),
        F.col("form"),
        F.col("filed_date"),
        F.col("accession_number"),
    )

    if prepared.limit(1).count() == 0:
        print("gold_metrics: no canonical rows; tables unchanged")
        return 0

    def udf(pdf):
        recs = json.loads(pdf.to_json(orient="records", date_format="iso"))
        return group_frame(recs, annual_cols, annual_dtypes,
                           latest_cols, latest_dtypes)

    combined = prepared.groupBy("cik", "ticker").applyInPandas(udf, union_schema)
    if write_df is None:
        def write_df(spark, table, df, mode="overwrite"):
            df.write.mode(mode).saveAsTable(table)
            return df.count()

    # One UDF pass feeds both tables; persist the (small) per-CIK output so
    # the second write reuses it instead of re-running the kernels.
    combined = combined.persist()
    try:
        annual_out = (combined.filter(F.col("_kind") == "annual")
                      .select(*annual_cols))
        latest_out = (combined.filter(F.col("_kind") == "latest")
                      .select(*[F.col(c).alias(c[2:]) for c in latest_cols]))
        total = write_df(spark, f"{gold_schema}.metrics_annual", annual_out)
        total += write_df(spark, f"{gold_schema}.metrics_latest_quarter",
                          latest_out)
    finally:
        combined.unpersist()
    return total