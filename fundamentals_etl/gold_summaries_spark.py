"""Gold insider / 13F summaries (Phase 3).

Builds ``gold.insider_summary`` and ``gold.inst_13f_summary`` for every CIK in
``silver.canonical_metric`` (the serving universe), including issuers with no
insider or 13F rows (they get the reference "no activity / insufficient
coverage" summaries).

13F summaries run the frozen ``gold.inst_13f_summary_row`` logic per issuer
under Arrow; the reference ``institutional_signal`` owns the gate/anchor and
``reliable_13f_periods`` owns the flow reliability window. Insider summaries
also run per issuer under Arrow, with the universe left-joined so issuers with
no transactions still get the reference no-activity summary.
"""

from __future__ import annotations

import json
from datetime import date
from typing import Optional

from . import gold
from .arrow_utils import frame


def build_insider_summary_group(recs, columns, dtypes, insider_columns,
                                as_of: date):
    """One issuer group: universe marker plus every silver.insider_txn row.

    ``insider_summary_row`` serializes the full open-market row dicts into
    ``open_market_json``, so rows are rebuilt in the DDL column order (the
    order ``Row.asDict()`` had in the old driver collect) rather than only the
    fields the summary math reads.
    """
    recs = list(recs)
    if not recs:
        return frame([], columns, dtypes)
    universe = next((r for r in recs if r.get("_kind") == "universe"), {})
    rows = [{c: r.get(c) for c in insider_columns}
            for r in recs if r.get("_kind") == "insider"]
    # silver.insider_txn is written newest filing first; sort the group the
    # same way so open_market_json tie order matches the old table scan.
    rows.sort(key=lambda r: (str(r.get("filing_date") or ""),
                             str(r.get("accession") or "")), reverse=True)
    ticker = universe.get("ticker") or str(universe.get("cik"))
    return frame([gold.insider_summary_row(ticker, as_of, rows)],
                 columns, dtypes)


def run(spark, silver: str, gold_schema: str, as_of: Optional[date] = None,
        limit: Optional[int] = None, write_df=None) -> int:
    from pyspark.sql import functions as F

    when = as_of or date.today()
    if write_df is None:
        def write_df(spark, table, df, mode="overwrite"):
            df.write.mode(mode).saveAsTable(table)
            return df.count()

    # Serving universe: every CIK with canonical metrics, plus its ticker.
    universe = spark.table(f"{silver}.canonical_metric").select("cik").distinct()
    if limit is not None:
        universe = universe.limit(limit)
    try:
        dim = (spark.table(f"{silver}.dim_company")
               .select("cik", "ticker").filter(F.col("ticker").isNotNull()))
        universe = universe.join(dim, "cik", "left")
    except Exception:
        pass
    universe = universe.withColumn(
        "ticker",
        F.coalesce(F.col("ticker"),
                   F.concat(F.lit(""), F.col("cik").cast("string"))))
    total = 0
    if universe.limit(1).count() == 0:
        print("gold_summaries: canonical universe empty; tables unchanged")
        return 0

    # ── 13F summaries: one Arrow group per issuer ──────────────────────
    holdings = (spark.table(f"{silver}.holding_13f")
                .filter(F.col("issuer_cik").isNotNull())
                .select(F.col("issuer_cik").alias("cik"),
                        "manager_name", "manager_cik", "report_period",
                        "filing_date", "shares", "value_usd", "value_scale",
                        "cusip", "title_of_class"))
    combined = universe.join(holdings, "cik", "left")
    schema = spark.table(f"{gold_schema}.inst_13f_summary").schema
    columns = [f.name for f in schema.fields]
    dtypes = {f.name: f.dataType.simpleString() for f in schema.fields}

    def udf(pdf):
        recs = json.loads(pdf.to_json(orient="records", date_format="iso"))
        rows = [r for r in recs if r.get("manager_cik") is not None]
        ticker = recs[0].get("ticker") if recs else None
        return frame(
            [gold.inst_13f_summary_row(ticker, when, rows, now=when)],
            columns, dtypes)

    out = combined.groupBy("cik", "ticker").applyInPandas(udf, schema)
    total += write_df(spark, f"{gold_schema}.inst_13f_summary", out)

    # ── Insider summaries: one Arrow group per issuer ──────────────────
    schema = spark.table(f"{gold_schema}.insider_summary").schema
    columns = [f.name for f in schema.fields]
    dtypes = {f.name: f.dataType.simpleString() for f in schema.fields}

    insider_df = spark.table(f"{silver}.insider_txn")
    insider_columns = insider_df.columns
    base = (universe.select("cik", "ticker")
            .withColumn("_kind", F.lit("universe")))
    insider_combined = (
        insider_df
        .select(F.col("issuer_cik").alias("cik"), *insider_columns,
                F.lit("insider").alias("_kind"))
        .join(base.select("cik"), "cik", "left_semi")
        .unionByName(base, allowMissingColumns=True)
    )

    def insider_udf(pdf):
        recs = json.loads(pdf.to_json(orient="records", date_format="iso"))
        return build_insider_summary_group(
            recs, columns, dtypes, insider_columns, when)

    out = insider_combined.groupBy("cik").applyInPandas(insider_udf, schema)
    total += write_df(spark, f"{gold_schema}.insider_summary", out)

    return total