"""Distributed filing-notes build.

``notes.parse_filing_notes`` is pure Python (regex over tagged text), so this
does not rewrite it: it changes *where* it runs. All FSNDS tables are unioned
into one prefix-tagged frame and grouped by ``adsh``; one Arrow
``applyInPandas`` group per accession replaces the per-adsh driver loop.

``fsnds_dim`` has no accession column. Dimension rows are attached through
``fsnds_num.dimh -> fsnds_dim.dimhash`` and carried into each adsh group.

Requires the project wheel on executors (the silver_etl environment installs
``${var.etl_wheel}``); the parser imports ``fundamentals_etl.notes`` there.
"""

from __future__ import annotations

import json
from datetime import date
from typing import Any, Dict, List, Optional

import pandas as pd

from . import notes
from .arrow_utils import frame

REN_FIELDS = ("report", "shortname")
PRE_FIELDS = ("report", "line", "tag", "version", "plabel")
NUM_FIELDS = ("tag", "version", "ddate", "qtrs", "dimh", "value")
DIM_FIELDS = ("dimhash", "segments")
TXT_FIELDS = ("tag", "ddate", "value")


def _as_date(value: Any) -> Optional[date]:
    if value is None:
        return None
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value)[:10])


def build_notes_group(pdf: "pd.DataFrame", columns: List[str],
                      dtypes: Dict[str, str]) -> "pd.DataFrame":
    """Build one filing's notes row from its combined FSNDS rows."""
    recs = json.loads(pdf.to_json(orient="records", date_format="iso"))
    if not recs:
        return frame([], columns, dtypes)
    sub = next((r for r in recs if r.get("_kind") == "sub"), None)
    if sub is None or sub.get("sub_cik") is None:
        return frame([], columns, dtypes)

    def rows(kind: str, fields) -> List[Dict[str, Any]]:
        return [{f: r.get(f"{kind}_{f}") for f in fields}
                for r in recs if r.get("_kind") == kind]

    out = notes.parse_filing_notes(
        int(sub["sub_cik"]), _as_date(sub.get("sub_period")),
        recs[0].get("adsh"),
        ren_rows=rows("ren", REN_FIELDS),
        pre_rows=rows("pre", PRE_FIELDS),
        num_rows=rows("num", NUM_FIELDS),
        dim_rows=rows("dim", DIM_FIELDS),
        txt_rows=rows("txt", TXT_FIELDS),
    )
    return frame([notes.filing_notes_row(out)], columns, dtypes)


def run(spark, bronze: str, silver: str, cutoff: Optional[date] = None,
        limit: Optional[int] = None, write_df=None) -> int:
    """Read bronze FSNDS, build filing notes natively, write one commit."""
    from pyspark.sql import functions as F

    sub = (spark.table(f"{bronze}.fsnds_sub")
           .select(F.col("adsh"),
                   F.col("cik").alias("sub_cik"),
                   F.col("period").alias("sub_period"))
           .filter(F.col("adsh").isNotNull()))
    # Match the oracle exactly: --limit selects the first N distinct adshs from
    # the full table, *then* the cutoff drops stale filings (they yield no row).
    if limit is not None:
        sub = sub.join(sub.select("adsh").distinct().limit(limit), "adsh", "left_semi")
    if cutoff is not None:
        sub = sub.filter(F.col("sub_period").isNull()
                         | (F.col("sub_period") >= F.lit(cutoff)))
    key = sub.select("adsh").distinct()
    sub = sub.withColumn("_kind", F.lit("sub"))

    def tagged(table: str, kind: str, fields) -> Any:
        return (spark.table(f"{bronze}.{table}")
                .select("adsh",
                        *[F.col(f).alias(f"{kind}_{f}") for f in fields],
                        F.lit(kind).alias("_kind"))
                .join(key, "adsh", "left_semi"))

    ren = tagged("fsnds_ren", "ren", REN_FIELDS)
    pre = tagged("fsnds_pre", "pre", PRE_FIELDS)
    num = tagged("fsnds_num", "num", NUM_FIELDS)
    txt = tagged("fsnds_txt", "txt", TXT_FIELDS)

    # dim is global (keyed by dimhash); attach it to every adsh that references
    # one of its members, which is how the per-adsh loop's take() saw it.
    dim_refs = (num.select("adsh", F.col("num_dimh").alias("dimh"))
                .filter(F.col("dimh").isNotNull()).distinct())
    dim = (dim_refs.join(
        F.broadcast(spark.table(f"{bronze}.fsnds_dim").select(
            F.col("dimhash").alias("dim_dimhash"),
            F.col("segments").alias("dim_segments"))),
        F.col("dimh") == F.col("dim_dimhash"), "inner")
        .select("adsh", "dim_dimhash", "dim_segments")
        .withColumn("_kind", F.lit("dim")))

    combined = (sub.unionByName(ren, allowMissingColumns=True)
                .unionByName(pre, allowMissingColumns=True)
                .unionByName(num, allowMissingColumns=True)
                .unionByName(dim, allowMissingColumns=True)
                .unionByName(txt, allowMissingColumns=True))

    schema = spark.table(f"{silver}.filing_notes").schema
    columns = [f.name for f in schema.fields]
    dtypes = {f.name: f.dataType.simpleString() for f in schema.fields}

    def udf(pdf: "pd.DataFrame") -> "pd.DataFrame":
        return build_notes_group(pdf, columns, dtypes)

    out = combined.groupBy("adsh").applyInPandas(udf, schema)
    if write_df is None:
        def write_df(spark, table, df, mode="overwrite"):
            df.write.mode(mode).saveAsTable(table)
            return df.count()
    return write_df(spark, f"{silver}.filing_notes", out)