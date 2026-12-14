"""Distributed insider-transaction normalization.

``governance.insider_rows`` is the frozen reference normalizer (it already runs
on pandas). This keeps it unchanged and changes *where* it runs: the four
bronze tables are unioned into one prefix-tagged frame keyed by ``issuer_cik``
and grouped with Arrow ``applyInPandas`` instead of the per-CIK driver loop.

Requires the project wheel on executors (the silver_etl environment installs
``${var.etl_wheel}``); the kernel imports ``tools.Stmt_Analysis.fin_signals``.
"""

from __future__ import annotations

import json
from typing import Any, Dict, List, Optional

import pandas as pd

from . import governance
from .arrow_utils import frame

SUB_FIELDS = (
    "accession", "filing_date", "period_of_report", "document_type",
    "issuer_cik", "issuer_name", "issuer_trading_symbol", "aff10b5one",
    "form4_trans_reported", "manifest_id",
)
OWNER_FIELDS = (
    "accession", "owner_cik", "owner_name", "owner_relationship",
    "owner_title", "manifest_id",
)
NONDERIV_FIELDS = (
    "accession", "nonderiv_trans_sk", "security_title", "trans_date",
    "trans_code", "trans_shares", "trans_priceper_share",
    "trans_acquired_disp_cd", "shares_owned_following", "direct_indirect",
    "nature_of_ownership", "manifest_id",
)
DERIV_FIELDS = (
    "accession", "deriv_trans_sk", "security_title", "conv_exercise_price",
    "trans_date", "trans_code", "trans_shares", "trans_total_value",
    "trans_priceper_share", "trans_acquired_disp_cd",
    "shares_owned_following", "direct_indirect", "nature_of_ownership",
    "manifest_id",
)


def build_insider_group(pdf: "pd.DataFrame", columns: List[str],
                        dtypes: Dict[str, str]) -> "pd.DataFrame":
    """Normalize one issuer's submissions/owners/transactions."""
    recs = json.loads(pdf.to_json(orient="records", date_format="iso"))
    if not recs:
        return frame([], columns, dtypes)
    key = recs[0].get("_key")
    if key is None:
        return frame([], columns, dtypes)

    def rows(kind: str, prefix: str, fields) -> List[Dict[str, Any]]:
        return [{f: r.get(f"{prefix}_{f}") for f in fields}
                for r in recs if r.get("_kind") == kind]

    submissions = rows("sub", "sub", SUB_FIELDS)
    # A nullable INT arrives from pandas/JSON as float (1.0); _bool would see
    # "1.0" and read it as False, unlike the loop's int 1. Restore the type.
    for row in submissions:
        if row.get("aff10b5one") is not None:
            row["aff10b5one"] = int(row["aff10b5one"])

    out = governance.insider_rows(
        submissions,
        rows("owner", "own", OWNER_FIELDS),
        rows("nd", "nd", NONDERIV_FIELDS),
        rows("dv", "dv", DERIV_FIELDS),
        target_cik=int(key), cap=200,
    )
    return frame(out, columns, dtypes)


def run(spark, bronze: str, silver: str, limit: Optional[int] = None,
        write_df=None) -> int:
    """Read bronze insider tables, normalize natively, write one commit."""
    from pyspark.sql import functions as F

    subs = (spark.table(f"{bronze}.insider_submission")
            .select(F.col("issuer_cik").alias("_key"),
                    *[F.col(f).alias(f"sub_{f}") for f in SUB_FIELDS],
                    F.lit("sub").alias("_kind"))
            .filter(F.col("_key").isNotNull()))
    if limit is not None:
        subs = subs.join(subs.select("_key").distinct().limit(limit),
                         "_key", "left_semi")
    # accession -> issuer_cik; owners and transactions carry only the accession.
    acc = (subs.select(F.col("sub_accession").alias("accession"),
                       F.col("_key")).distinct())

    def tagged(table: str, kind: str, prefix: str, fields) -> Any:
        return (spark.table(f"{bronze}.{table}")
                .select(*[F.col(f).alias(f"{prefix}_{f}") for f in fields],
                        F.lit(kind).alias("_kind"))
                .join(acc, F.col(f"{prefix}_accession") == F.col("accession"),
                      "inner")
                .select(F.col("_key"), "_kind",
                        *[F.col(f"{prefix}_{f}") for f in fields]))

    owner = tagged("insider_owner", "owner", "own", OWNER_FIELDS)
    nd = tagged("insider_nonderiv_trans", "nd", "nd", NONDERIV_FIELDS)
    dv = tagged("insider_deriv_trans", "dv", "dv", DERIV_FIELDS)

    combined = (subs.select(F.col("_key"), "_kind",
                            *[F.col(f"sub_{f}") for f in SUB_FIELDS])
                .unionByName(owner, allowMissingColumns=True)
                .unionByName(nd, allowMissingColumns=True)
                .unionByName(dv, allowMissingColumns=True))

    schema = spark.table(f"{silver}.insider_txn").schema
    columns = [f.name for f in schema.fields]
    dtypes = {f.name: f.dataType.simpleString() for f in schema.fields}

    def udf(pdf: "pd.DataFrame") -> "pd.DataFrame":
        return build_insider_group(pdf, columns, dtypes)

    out = combined.groupBy("_key").applyInPandas(udf, schema)
    if write_df is None:
        def write_df(spark, table, df, mode="overwrite"):
            df.write.mode(mode).saveAsTable(table)
            return df.count()
    return write_df(spark, f"{silver}.insider_txn", out)