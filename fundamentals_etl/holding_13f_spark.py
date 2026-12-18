"""Distributed 13F holdings build (Phase 1).

Runs the frozen ``governance.holding_rows`` normalizer once per manager under
Arrow instead of materializing the whole census on the driver. The kernel keeps
every rule: 13F-NT and option exclusion, latest-amendment dedupe, CUSIP-level
aggregation, the 2023-01-11 value scale, and the 45-day provisional flag.

``issuer_cik`` is joined from ``ref.cusip_map`` after normalization (Phase 2
populates that map); unmapped CUSIPs are logged, not dropped.

Requires the project wheel on executors (the silver_etl environment installs
``${var.etl_wheel}``).
"""

from __future__ import annotations

import json
from datetime import date
from typing import Any, Dict, Optional

import pandas as pd

from . import governance
from .arrow_utils import frame

SUB_FIELDS = ("accession", "submission_type", "manager_cik",
              "period_of_report", "filing_date")
COV_FIELDS = ("accession", "filing_manager_name")
INFO_FIELDS = ("accession", "cusip", "title_of_class", "sshprnamt",
               "value", "put_call")


def _as_date(value: Any) -> Optional[date]:
    if value is None:
        return None
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value)[:10])


def build_holding_group(pdf: "pd.DataFrame", columns, dtypes,
                        as_of: date) -> "pd.DataFrame":
    """Normalize one manager's submissions/coverpages/infotable rows."""
    recs = json.loads(pdf.to_json(orient="records", date_format="iso"))
    if not recs:
        return frame([], columns, dtypes)

    def rows(kind: str, prefix: str, fields):
        return [{f: r.get(f"{prefix}_{f}") for f in fields}
                for r in recs if r.get("_kind") == kind]

    subs = rows("sub", "sub", SUB_FIELDS)
    info = rows("info", "info", INFO_FIELDS)
    # Fail loud instead of writing an empty silver table: the kernel keys its
    # submission lookup by accession, so a projection that loses it drops every
    # holding row silently.
    if info and not any(r.get("accession") for r in info):
        raise ValueError(
            "holding_13f: infotable rows carry no accession; check the "
            "info_accession projection in holding_13f_spark.run")
    # A nullable BIGINT arrives from pandas/JSON as float (1.0); the kernel
    # casts manager_cik to str, which would otherwise yield "1.0" for a JSON
    # round-trip but "1" from the per-CIK bronze loop. Restore the type.
    for row in subs:
        if row.get("manager_cik") is not None:
            row["manager_cik"] = int(row["manager_cik"])

    parsed, _unmapped = governance.holding_rows(
        subs,
        rows("cov", "cov", COV_FIELDS),
        info,
        source="bulk", data_as_of=as_of, now=as_of,
    )

    # holding_rows loses filing_date (normalize_13f_dataframe drops it during
    # the CUSIP aggregation). Carry the latest filing date for the chosen
    # (manager, period, CUSIP), ignoring excluded 13F-NT/option accessions.
    nt = {str(r.get("sub_accession")) for r in recs
          if r.get("_kind") == "sub"
          and "13F-NT" in str(r.get("sub_submission_type") or "").upper()}
    filed: Dict[tuple, str] = {}
    for r in recs:
        if r.get("_kind") != "info":
            continue
        if str(r.get("info_accession")) in nt:
            continue
        if str(r.get("info_put_call") or "").strip():
            continue
        cusip = str(r.get("info_cusip") or "").strip().upper()
        period = str(r.get("info_period") or "")[:10]
        filed_on = r.get("info_filed")
        if not cusip or not period or not filed_on:
            continue
        key = (cusip, period)
        if key not in filed or str(filed_on) > str(filed[key]):
            filed[key] = filed_on

    for row in parsed:
        cusip = str(row.get("cusip") or "").strip().upper()
        period = str(row.get("report_period"))[:10] if row.get("report_period") else ""
        row["filing_date"] = _as_date(filed.get((cusip, period)))
    return frame(parsed, columns, dtypes)


def run(spark, bronze: str, ref: str, silver: str,
        limit: Optional[int] = None, as_of: Optional[date] = None,
        write_df=None) -> int:
    from pyspark.sql import functions as F

    when = as_of or date.today()

    subs = (spark.table(f"{bronze}.f13_submission")
            .select(F.col("accession").alias("sub_accession"),
                    F.col("submission_type").alias("sub_submission_type"),
                    F.col("manager_cik").alias("_key"),
                    # SUB_FIELDS includes manager_cik; the UDF reconstructs the
                    # kernel's dict from sub_* names.
                    F.col("manager_cik").alias("sub_manager_cik"),
                    F.col("period_of_report").alias("sub_period_of_report"),
                    F.col("filing_date").alias("sub_filing_date"),
                    F.lit("sub").alias("_kind"))
            .filter(F.col("_key").isNotNull()))
    if limit is not None:
        subs = subs.join(subs.select("_key").distinct().limit(limit),
                         "_key", "left_semi")

    key = subs.select(F.col("sub_accession").alias("accession"), "_key",
                      F.col("sub_period_of_report").alias("report_period"),
                      F.col("sub_filing_date").alias("filing_date"))

    # Build the prefixed projections from the field lists the UDF reads, so a
    # field can never be aliased out of the group again (dropping accession
    # here silently produced zero holdings: the kernel keys subs by accession).
    cov = (spark.table(f"{bronze}.f13_coverpage")
           .select(*COV_FIELDS, F.lit("cov").alias("_kind"))
           .join(key, "accession", "inner")
           .select("_key", "_kind",
                   *[F.col(f).alias(f"cov_{f}") for f in COV_FIELDS]))

    info = (spark.table(f"{bronze}.f13_infotable")
            .select(*INFO_FIELDS, F.lit("info").alias("_kind"))
            .join(key, "accession", "inner")
            .select("_key", "_kind",
                    *[F.col(f).alias(f"info_{f}") for f in INFO_FIELDS],
                    F.col("report_period").alias("info_period"),
                    F.col("filing_date").alias("info_filed")))

    combined = (subs.select("_key", "_kind",
                            *[F.col(f"sub_{f}") for f in SUB_FIELDS])
                .unionByName(cov, allowMissingColumns=True)
                .unionByName(info, allowMissingColumns=True))

    schema = spark.table(f"{silver}.holding_13f").schema
    columns = [f.name for f in schema.fields]
    dtypes = {f.name: f.dataType.simpleString() for f in schema.fields}

    def udf(pdf: "pd.DataFrame") -> "pd.DataFrame":
        return build_holding_group(pdf, columns, dtypes, when)

    out = combined.groupBy("_key").applyInPandas(udf, schema)

    # CUSIP -> issuer CIK from the cached map; null until Phase 2 populates it.
    try:
        cm = (spark.table(f"{ref}.cusip_map")
              .filter(F.col("cusip").isNotNull())
              .groupBy(F.upper(F.trim(F.col("cusip"))).alias("_cusip"))
              .agg(F.max(F.struct(F.col("fetched_at"), F.col("confidence"),
                                  F.col("cik"))).alias("_m"))
              .select(F.col("_cusip"), F.col("_m.cik").alias("_issuer_cik")))
        out = (out.drop("issuer_cik")
               .join(cm, out["cusip"] == cm["_cusip"], "left")
               .drop("_cusip")
               .withColumn("issuer_cik", F.col("_issuer_cik").cast("bigint"))
               .drop("_issuer_cik"))
    except Exception:
        pass

    unmapped = (out.filter(F.col("issuer_cik").isNull()
                           & F.col("cusip").isNotNull()
                           & (F.col("cusip") != ""))
                .select("cusip").distinct())
    n_unmapped = unmapped.count()
    sample = [r[0] for r in unmapped.limit(10).collect()]
    print(f"holding_13f: {n_unmapped} unmapped CUSIPs; sample={sample}")

    if write_df is None:
        def write_df(spark, table, df, mode="overwrite"):
            df.write.mode(mode).saveAsTable(table)
            return df.count()
    return write_df(spark, f"{silver}.holding_13f", out)