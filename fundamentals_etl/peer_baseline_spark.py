"""Gold peer percentile baselines (Phase 7).

Builds one ``TickerSnapshot`` per serving CIK (latest annual period), then
aggregates the reference p10/p25/p50/p75/p90 baselines by 2-digit SIC group
into ``gold.peer_baseline`` (the table published to MotherDuck).

Phase C removes the driver collect: the snapshot frame is regrouped by
``sic_group`` and the frozen ``gold.peer_baseline_rows`` kernel runs once per
SIC group under Arrow. Exact pandas quantile interpolation is preserved.
"""

from __future__ import annotations

import json
from datetime import date
from typing import Any, Optional

from tools.Stmt_Analysis.fin_metrics import classify_sector

from . import builder_inputs, gold
from .arrow_utils import frame


def sic_group(sic: Any) -> str:
    """Two-digit SIC industry group; ``unknown`` when absent/invalid."""
    try:
        return str(int(sic)).zfill(4)[:2]
    except Exception:
        return "unknown"


def build_peer_baseline_group(recs, columns, dtypes, as_of: date):
    """One SIC group's snapshot rows -> p10..p90 baseline rows.

    Uses the frozen ``gold.peer_baseline_rows`` kernel unchanged, so the pandas
    quantile interpolation and row shape match the old driver-side grouping.
    """
    recs = list(recs)
    if not recs:
        return frame([], columns, dtypes)
    group = str(recs[0].get("sic_group") or "unknown")
    members = [
        gold.TickerSnapshot(
            ticker=r.get("ticker"),
            period_end=r.get("period_end"),
            headline=json.loads(r.get("headline_json") or "{}"),
            ratios=[tuple(x) for x in json.loads(r.get("ratios_json") or "[]")],
            equity_depressed=bool(r.get("equity_depressed")),
            revenue=r.get("revenue"),
        )
        for r in recs
    ]
    return frame(gold.peer_baseline_rows(members, group, as_of, version="v1"),
                 columns, dtypes)


def run(spark, silver: str, gold_schema: str,
        as_of: Optional[date] = None, limit: Optional[int] = None,
        write_df=None) -> int:
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    when = as_of or date.today()
    if write_df is None:
        def write_df(spark, table, df, mode="overwrite"):
            df.write.mode(mode).saveAsTable(table)
            return df.count()

    snap_schema = T.StructType([
        T.StructField("ticker", T.StringType()),
        T.StructField("sic_group", T.StringType()),
        T.StructField("period_end", T.StringType()),
        T.StructField("headline_json", T.StringType()),
        T.StructField("ratios_json", T.StringType()),
        T.StructField("equity_depressed", T.BooleanType()),
        T.StructField("revenue", T.DoubleType()),
    ])
    snap_columns = [f.name for f in snap_schema.fields]
    snap_dtypes = {f.name: f.dataType.simpleString() for f in snap_schema.fields}

    dim = (spark.table(f"{silver}.dim_company")
           .select("cik",
                   F.col("ticker").alias("ticker"),
                   F.col("name").alias("d_name"),
                   F.col("sic").alias("d_sic"),
                   F.lit("dim").alias("_kind"))
           .filter(F.col("ticker").isNotNull())
           .dropDuplicates(["cik"]))
    dim_kt = dim.select("ticker", "cik")

    metrics = (spark.table(f"{silver}.canonical_metric")
               .join(dim_kt, "cik", "inner")
               .select("cik", "ticker",
                       *[F.col(c).alias(f"m_{c}") for c in (
                           "period_end", "metric", "value", "unit",
                           "metric_period_end", "fiscal_year",
                           "fiscal_period", "form", "filed_date",
                           "accession_number", "source_tag", "is_derived",
                           "null_reason", "attempted_tags", "scale", "meta")],
                       F.lit("metric").alias("_kind")))
    index = (spark.table(f"{silver}.period_index")
             .join(dim_kt, "cik", "inner")
             .select("cik", "ticker",
                     *[F.col(c).alias(f"i_{c}") for c in (
                         "period_end", "period_type", "duration_days",
                         "fiscal_year", "fiscal_period", "form", "accn",
                         "filed", "is_amendment", "superseded_by")],
                     F.lit("index").alias("_kind")))

    combined = (dim.unionByName(metrics, allowMissingColumns=True)
                .unionByName(index, allowMissingColumns=True))

    universe = spark.table(f"{silver}.canonical_metric").select("cik").distinct()
    if limit is not None:
        universe = universe.limit(limit)
    combined = combined.join(universe, "cik", "left_semi")

    def udf(pdf):
        recs = json.loads(pdf.to_json(orient="records", date_format="iso"))
        if not recs:
            return frame([], snap_columns, snap_dtypes)
        dimr = next((r for r in recs if r.get("_kind") == "dim"), {})
        mat = [{k[2:]: v for k, v in r.items() if k.startswith("m_")}
               for r in recs if r.get("_kind") == "metric"]
        idx = [{k[2:]: v for k, v in r.items() if k.startswith("i_")}
               for r in recs if r.get("_kind") == "index"]
        annual, _ = builder_inputs.period_metrics_series(
            mat, idx, dimr.get("d_sic"), dimr.get("d_name"))
        if not annual:
            return frame([], snap_columns, snap_dtypes)
        ticker = str(dimr.get("ticker") or dimr.get("cik")).upper()
        snap = gold.snapshot(ticker, annual[0],
                             classify_sector(dimr.get("d_sic"),
                                             dimr.get("d_name")))
        row = {
            "ticker": ticker,
            "sic_group": sic_group(dimr.get("d_sic")),
            "period_end": snap.period_end,
            "headline_json": json.dumps(snap.headline, default=str,
                                        separators=(",", ":")),
            "ratios_json": json.dumps(snap.ratios, default=str,
                                      separators=(",", ":")),
            "equity_depressed": bool(snap.equity_depressed),
            "revenue": snap.revenue,
        }
        return frame([row], snap_columns, snap_dtypes)

    snaps = combined.groupBy("cik").applyInPandas(udf, snap_schema).persist()

    schema = spark.table(f"{gold_schema}.peer_baseline").schema
    columns = [f.name for f in schema.fields]
    dtypes = {f.name: f.dataType.simpleString() for f in schema.fields}

    def baseline_udf(pdf):
        recs = json.loads(pdf.to_json(orient="records", date_format="iso"))
        return build_peer_baseline_group(recs, columns, dtypes, when)

    try:
        if snaps.limit(1).count() == 0:
            print("peer_baseline: no snapshots; table unchanged")
            return 0
        out = snaps.groupBy("sic_group").applyInPandas(baseline_udf, schema)
        return write_df(spark, f"{gold_schema}.peer_baseline", out)
    finally:
        snaps.unpersist()