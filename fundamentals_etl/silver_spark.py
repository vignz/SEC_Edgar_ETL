"""Native Spark silver facts/periods (optimization plan Phase 3).

Ports ``silver_facts.py`` (classify_period / facts_from_* / build_fact_history /
build_fact_current / build_period_index) to Catalyst expressions + windows. The
Python module remains the test oracle; this must reproduce it row-for-row.

Key parity rules preserved:
  * classify_period when-chain order and the 131-149 day "other" gap; instant
    when start/end null; 52/53-week (364/371) inside 350-380.
  * FSDS qtrs*91 start approximation; qtrs=0 -> instant; version taxonomy rules
    ("/" split, version==adsh -> custom, empty -> custom); segments/coreg trim
    exclusion; manifest_id coalesce(num, sub).
  * Python's stable sort inserts companyfacts before fsds. ``_src_rank`` makes
    Spark's window ordering deterministic the same way. Within a (filed, accn)
    tie the history order (start_date, then source insertion) decides "latest",
    so windows order by (filed, accn, start_date, src_rank).
  * AMBIGUOUS_TAG: strict ``>`` 0.5% * max(1, |latest|); null val on conflict.
  * period_index: keep-types filter, latest filed, fp empty -> FY/Q default,
    fiscal_year = end_date.year.

No per-CIK loop, no driver collect: one broadcast join + a few window shuffles.
"""

from __future__ import annotations

from datetime import date
from typing import Optional

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from .silver_facts import REL_TOLERANCE

KEEP_TYPES = ("annual", "quarter", "quarter_extended", "ytd")
_KEY = ["cik", "taxonomy", "tag", "unit", "end_date", "period_type"]


def _accn_k():
    return F.coalesce(F.col("accn"), F.lit(""))


def _src_rank():
    return F.when(F.col("source") == "fsds", 1).otherwise(0)


def cf_facts(cf_df: DataFrame, cutoff: Optional[date]) -> DataFrame:
    df = cf_df.filter(
        F.col("cik").isNotNull() & F.col("end_date").isNotNull() & F.col("val").isNotNull())
    if cutoff is not None:
        df = df.filter(F.col("end_date") >= F.lit(cutoff))
    return df.select(
        F.col("cik"),
        F.coalesce(F.col("taxonomy"), F.lit("")).alias("taxonomy"),
        F.coalesce(F.col("tag"), F.lit("")).alias("tag"),
        F.coalesce(F.col("unit"), F.lit("")).alias("unit"),
        F.col("start_date"), F.col("end_date"), F.col("val"),
        F.col("accn"), F.col("form"), F.col("filed"), F.col("fy"), F.col("fp"),
        F.lit("companyfacts").alias("source"), F.col("manifest_id"))


def fsds_facts(num_df: DataFrame, sub_df: DataFrame, cutoff: Optional[date]) -> DataFrame:
    num = num_df.filter(
        F.col("value").isNotNull() & F.col("ddate").isNotNull()
        & (F.trim(F.coalesce(F.col("segments"), F.lit(""))) == "")
        & (F.trim(F.coalesce(F.col("coreg"), F.lit(""))) == ""))
    if cutoff is not None:
        num = num.filter(F.col("ddate") >= F.lit(cutoff))
    sub = sub_df.select(
        "adsh", "cik", "form", "filed", "fy", "fp",
        F.col("manifest_id").alias("sub_manifest_id"))
    j = num.join(F.broadcast(sub), "adsh")
    v = F.trim(F.coalesce(F.col("version"), F.lit("")))
    q = F.coalesce(F.col("qtrs"), F.lit(0))
    return j.select(
        F.col("cik"),
        F.when(F.instr(v, "/") > 0, F.substring_index(v, "/", 1))
         .when(F.col("adsh").isNotNull() & (v == F.col("adsh")), F.lit("custom"))
         .when(v == "", F.lit("custom")).otherwise(v).alias("taxonomy"),
        F.coalesce(F.col("tag"), F.lit("")).alias("tag"),
        F.coalesce(F.col("uom"), F.lit("")).alias("unit"),
        F.when(q == 0, F.lit(None).cast("date"))
         .otherwise(F.date_sub(F.col("ddate"), q * 91)).alias("start_date"),
        F.col("ddate").alias("end_date"), F.col("value").alias("val"),
        F.col("adsh").alias("accn"), F.col("form"), F.col("filed"), F.col("fy"), F.col("fp"),
        F.lit("fsds").alias("source"),
        F.coalesce(F.col("manifest_id"), F.col("sub_manifest_id")).alias("manifest_id"))


def _classify(facts: DataFrame) -> DataFrame:
    dur = F.datediff(F.col("end_date"), F.col("start_date"))
    fu = F.upper(F.coalesce(F.col("form"), F.lit("")))
    annual = fu.startswith("10-K") | fu.startswith("20-F") | fu.startswith("40-F")
    quart = fu.startswith("10-Q")
    no_start = F.col("start_date").isNull() | F.col("end_date").isNull()
    return (facts
            .withColumn("period_type",
                        F.when(no_start, F.lit("instant"))
                        .when(annual & dur.between(350, 380), F.lit("annual"))
                        .when(quart & dur.between(80, 100), F.lit("quarter"))
                        .when(quart & dur.between(101, 130), F.lit("quarter_extended"))
                        .when(quart & dur.between(150, 290), F.lit("ytd"))
                        .otherwise(F.lit("other")))
            .withColumn("duration_days",
                        F.when(no_start, F.lit(0)).otherwise(dur).cast("int"))
            .withColumn("is_amendment",
                        F.coalesce(F.upper(F.col("form")).contains("/A"), F.lit(False))))


def build_facts(cf_df: DataFrame, num_df: DataFrame, sub_df: DataFrame,
                cutoff: Optional[date]) -> DataFrame:
    facts = cf_facts(cf_df, cutoff).unionByName(fsds_facts(num_df, sub_df, cutoff))
    return _classify(facts)


def build_history(facts: DataFrame) -> DataFrame:
    facts = facts.withColumn("_src_rank", _src_rank())
    w = (Window.partitionBy(*_KEY)
         .orderBy(F.col("start_date").asc_nulls_first(), F.col("end_date").asc(),
                  F.col("filed").asc_nulls_first(), _accn_k().asc(), F.col("_src_rank").asc()))
    wa = w.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
    hist = facts.withColumn("superseded_by",
                            F.when(F.row_number().over(w) < F.count("*").over(wa),
                                   F.last_value("accn").over(wa)).otherwise(F.lit(None)))
    return hist.select(
        "cik", "taxonomy", "tag", "unit", "start_date", "end_date", "val", "accn",
        "form", "filed", "fy", "fp", "period_type", "duration_days", "is_amendment",
        "superseded_by", "source", "manifest_id")


def build_current(hist: DataFrame) -> DataFrame:
    h = hist.withColumn("_src_rank", _src_rank())
    # latest = max by (filed, accn, start_date, src_rank) — replicates Python's
    # stable (filed, accn) sort over the history order.
    w = (Window.partitionBy(*_KEY)
         .orderBy(F.col("filed").asc_nulls_first(), _accn_k().asc(),
                  F.col("start_date").asc_nulls_first(), F.col("_src_rank").asc()))
    wa = w.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
    latest_val = F.last_value("val").over(wa)
    rn, cnt = F.row_number().over(w), F.count("*").over(wa)
    tol = F.lit(REL_TOLERANCE) * F.greatest(F.lit(1.0), F.abs(latest_val))
    h = h.withColumn("_conflict",
                     F.when((rn < cnt) & (F.abs(F.col("val") - latest_val) > tol), 1).otherwise(0))
    agg = h.groupBy(*_KEY).agg(
        F.max("_conflict").alias("_amb"),
        F.max(F.struct(F.col("filed"), _accn_k().alias("_accn_k"), F.col("start_date"),
                       F.col("_src_rank"), F.col("val"), F.col("accn"), F.col("form"),
                       F.col("duration_days"))).alias("_latest"))
    # Select in DDL column order (silver.fact_current); _write_df casts by name.
    return agg.select(
        F.col("cik"), F.col("taxonomy"), F.col("tag"), F.col("unit"),
        F.col("_latest.start_date").alias("start_date"), F.col("end_date"),
        F.when(F.col("_amb") > 0, F.lit(None).cast("double"))
         .otherwise(F.col("_latest.val")).alias("val"),
        F.col("_latest.accn").alias("accn"), F.col("_latest.form").alias("form"),
        F.col("_latest.filed").alias("filed"), F.col("period_type"),
        F.col("_latest.duration_days").alias("duration_days"),
        F.when(F.col("_amb") > 0, F.lit("AMBIGUOUS_TAG")).otherwise(F.lit(None)).alias("ambiguity"))


def build_index(hist: DataFrame) -> DataFrame:
    h = hist.filter(F.col("period_type").isin(*KEEP_TYPES)).withColumn("_src_rank", _src_rank())
    w = (Window.partitionBy("cik", "end_date", "period_type")
         .orderBy(F.col("filed").desc_nulls_last(), _accn_k().desc(),
                  F.col("start_date").desc_nulls_last(), F.col("_src_rank").desc()))
    h = h.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1)
    return h.select(
        "cik", F.col("end_date").alias("period_end"), "period_type", "duration_days",
        F.year(F.col("end_date")).alias("fiscal_year"),
        F.coalesce(F.nullif(F.col("fp"), F.lit("")),
                   F.when(F.col("period_type") == "annual", F.lit("FY"))
                    .otherwise(F.lit("Q"))).alias("fiscal_period"),
        "form", "accn", "filed", "is_amendment", "superseded_by")


def silver_frames(cf_df: DataFrame, num_df: DataFrame, sub_df: DataFrame,
                  cutoff: Optional[date] = None):
    """Return (fact_history, fact_current, period_index) DataFrames."""
    facts = build_facts(cf_df, num_df, sub_df, cutoff)
    hist = build_history(facts)
    return hist, build_current(hist), build_index(hist)


def run(spark, bronze: str, silver: str, cutoff: Optional[date] = None,
        limit: Optional[int] = None, write_df=None) -> int:
    """Read bronze tables, build silver natively, write one commit per table.

    ``limit`` (smoke tests) restricts to N CIKs sourced from bronze.submissions
    (M3: no distinct() over the 100M+ row cf_fact). write_df is injected by the
    pipeline (_write_df); defaults to a simple overwrite.
    """
    cf = spark.table(f"{bronze}.cf_fact")
    num = spark.table(f"{bronze}.fsds_num")
    sub = spark.table(f"{bronze}.fsds_sub")
    if limit is not None:
        ciks = spark.table(f"{bronze}.submissions").select("cik").distinct().limit(limit)
        cf = cf.join(ciks, "cik", "left_semi")
        sub = sub.join(ciks, "cik", "left_semi")
        num = num.join(sub.select("adsh").distinct(), "adsh", "left_semi")
    hist, cur, idx = silver_frames(cf, num, sub, cutoff)
    if write_df is None:
        def write_df(spark, table, df, mode="overwrite"):
            df.write.mode(mode).saveAsTable(table)
            return df.count()
    total = write_df(spark, f"{silver}.fact_history", hist)
    total += write_df(spark, f"{silver}.fact_current", cur)
    total += write_df(spark, f"{silver}.period_index", idx)
    return total
