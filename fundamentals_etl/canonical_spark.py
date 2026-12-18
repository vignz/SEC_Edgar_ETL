"""Arrow-distributed canonical metrics (optimization plan Phase 4).

The resolver + 24 derivers are frozen reference code (``canonical.canonicalize_cik``
-> ``tools.Stmt_Analysis.fin_metrics``). They are NOT rewritten. This module only
changes *where* they run: one ``groupBy("cik").applyInPandas`` group per CIK,
executed in parallel on executors under Arrow, instead of a serial driver loop
with per-CIK collect/write (H1/H3).

Parity is preserved by construction (kernel unchanged) plus a JSON round-trip of
each group's input rows so the kernel receives native Python types. Without it,
pandas/Arrow would hand the kernel numpy.int64 / Timestamp values, and downstream
``json.dumps(default=str)`` would render e.g. fiscal_year as "2026" instead of 2026.
ISO date strings are safe: every kernel date consumer goes through ``_iso`` /
string comparison (select_index_rows, catalog_from_facts, filter_facts_for_series).

Requires the project wheel (fundamentals_etl + tools.Stmt_Analysis) on executors.
"""

from __future__ import annotations

import json
from datetime import date
from typing import Optional

import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from . import canonical
from .arrow_utils import frame


def canonical_frame(facts_df: DataFrame, index_df: DataFrame, schema,
                    cutoff: Optional[date] = None) -> DataFrame:
    """fact_current ⋃ period_index (tagged by _kind) -> canonical_metric via
    one Arrow group per CIK calling canonicalize_cik verbatim."""
    facts, index = facts_df, index_df
    if cutoff is not None:
        facts = facts.filter(F.col("end_date").isNotNull() & (F.col("end_date") >= F.lit(cutoff)))
        index = index.filter(F.col("period_end").isNotNull() & (F.col("period_end") >= F.lit(cutoff)))
    combined = (facts.withColumn("_kind", F.lit("fact"))
                .unionByName(index.withColumn("_kind", F.lit("index")),
                             allowMissingColumns=True))
    cols = [f.name for f in schema.fields]
    dtypes = {f.name: f.dataType.simpleString() for f in schema.fields}

    def run(pdf: "pd.DataFrame") -> "pd.DataFrame":
        # Native types via JSON round-trip (numpy/Timestamp trap). ISO dates are
        # consumed as strings by the kernel's _iso helpers.
        recs = json.loads(pdf.to_json(orient="records", date_format="iso"))
        cik = int(recs[0]["cik"])
        rows = canonical.canonicalize_cik(
            cik,
            [r for r in recs if r["_kind"] == "fact"],
            [r for r in recs if r["_kind"] == "index"])
        # The kernel emits ISO date strings and possibly numeric strings; Arrow
        # requires the declared types (date32/int/array<string>).
        return frame(rows, cols, dtypes)

    return combined.groupBy("cik").applyInPandas(run, schema)


def run(spark, silver: str, cutoff: Optional[date] = None,
        limit: Optional[int] = None, write_df=None) -> int:
    """Read silver fact_current + period_index, build canonical natively-distributed,
    write one commit via the injected _write_df."""
    facts = spark.table(f"{silver}.fact_current")
    index = spark.table(f"{silver}.period_index")
    if limit is not None:
        ciks = facts.select("cik").distinct().limit(limit)
        facts = facts.join(ciks, "cik", "left_semi")
        index = index.join(ciks, "cik", "left_semi")
    schema = spark.table(f"{silver}.canonical_metric").schema
    out = canonical_frame(facts, index, schema, cutoff)
    if write_df is None:
        def write_df(spark, table, df, mode="overwrite"):
            df.write.mode(mode).saveAsTable(table)
            return df.count()
    return write_df(spark, f"{silver}.canonical_metric", out)
