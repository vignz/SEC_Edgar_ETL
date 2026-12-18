"""Silver company dimension (one primary ticker per CIK).

Sources, per SPEC §5.4/§7:
  * ``bronze.submissions`` — name, sic, sic_description, fye, tickers, exchanges
  * ``bronze.cf_fact`` dei facts — cover shares / public float (latest filed)
  * ``bronze.filing`` — 20-F/40-F detection for ``is_foreign_private_issuer``
  * ``ref.company_ticker`` — authoritative ticker <-> CIK <-> exchange index;
    ``submissions.tickers`` is the fallback

This is a current-state dimension (``valid_from`` = build date,
``valid_to`` = NULL). ``description``/``website`` have no bulk SEC source and
are left NULL; the builder contract allows N/A (SPEC §7).
"""

from __future__ import annotations

from datetime import date
from typing import Optional

SHARES_TAG = "EntityCommonStockSharesOutstanding"
FLOAT_TAG = "EntityPublicFloat"
FPI_FORMS = ("20-F", "40-F")


def run(spark, bronze: str, ref: str, silver: str,
        write_df=None, as_of: Optional[date] = None) -> int:
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    when = as_of or date.today()

    subs = spark.table(f"{bronze}.submissions")
    sic_desc = (F.col("sic_description") if "sic_description" in subs.columns
                else F.lit(None).cast("string"))
    subs = subs.select(
        "cik", "name", "sic", "fye", "tickers", "exchanges", "manifest_id",
        sic_desc.alias("sic_description"),
    )
    # bronze is append-only; the newest archive row wins per CIK.
    latest = Window.partitionBy("cik").orderBy(F.col("manifest_id").desc_nulls_last())
    subs = (subs.withColumn("_rn", F.row_number().over(latest))
                .filter(F.col("_rn") == 1).drop("_rn"))
    subs = subs.withColumn(
        "_ticker", F.when(F.size("tickers") > 0,
                          F.upper(F.trim(F.element_at("tickers", 1))))
    ).withColumn(
        "_exchange", F.when(F.size("exchanges") > 0,
                            F.element_at("exchanges", 1))
    )

    # Latest filed dei value per (cik, tag). Null filed sorts first, so a
    # non-null filing date always beats a null one.
    cf = spark.table(f"{bronze}.cf_fact").filter(
        (F.col("taxonomy") == "dei")
        & F.col("tag").isin(SHARES_TAG, FLOAT_TAG)
        & F.col("val").isNotNull())
    dei = cf.groupBy("cik", "tag").agg(
        F.max(F.struct(F.col("filed"), F.col("accn"), F.col("val"))).alias("_m"))
    dei = dei.select("cik", "tag", F.col("_m.val").alias("val"))
    shares = (dei.filter(F.col("tag") == SHARES_TAG)
              .select("cik", F.col("val").alias("cover_shares")))
    public_float = (dei.filter(F.col("tag") == FLOAT_TAG)
                    .select("cik", F.col("val").alias("public_float")))

    fpi = (spark.table(f"{bronze}.filing")
           .filter(F.col("form").isin(*FPI_FORMS))
           .select("cik").distinct()
           .withColumn("is_fpi", F.lit(True)))

    try:
        tick = (spark.table(f"{ref}.company_ticker")
                .select(F.col("cik"),
                        F.upper(F.trim(F.col("ticker"))).alias("ticker"),
                        F.col("exchange"))
                .filter(F.col("ticker").isNotNull() & (F.col("ticker") != "")))
        # One primary ticker per CIK (deterministic: smallest ticker string).
        tick = tick.groupBy("cik").agg(
            F.min("ticker").alias("ticker"), F.min("exchange").alias("exchange"))
    except Exception:
        tick = None

    df = subs.join(shares, "cik", "left").join(public_float, "cik", "left") \
             .join(fpi, "cik", "left")
    if tick is not None:
        df = df.join(tick, "cik", "left")
        df = df.withColumn("ticker", F.coalesce(F.col("ticker"), F.col("_ticker")))
        df = df.withColumn("exchange", F.coalesce(F.col("exchange"), F.col("_exchange")))
    else:
        df = df.withColumnRenamed("_ticker", "ticker") \
               .withColumnRenamed("_exchange", "exchange")

    out = df.select(
        F.col("cik"),
        F.col("ticker"),
        F.lit(None).cast("string").alias("share_class"),
        F.col("name"),
        F.col("sic"),
        F.col("exchange"),
        F.col("fye").alias("fiscal_year_end"),
        F.lit("USD").alias("reporting_currency"),
        F.coalesce(F.col("is_fpi"), F.lit(False)).alias("is_foreign_private_issuer"),
        F.col("cover_shares").cast("bigint").alias("cover_shares"),
        F.when(F.col("cover_shares").isNotNull(),
               F.lit(f"dei:{SHARES_TAG}")).alias("cover_shares_source"),
        F.lit(None).cast("string").alias("adr_ratio"),
        F.lit(True).alias("is_active"),
        F.lit(when).alias("valid_from"),
        F.lit(None).cast("date").alias("valid_to"),
        F.col("sic_description"),
        F.col("sic_description").alias("industry"),
        F.col("public_float"),
        F.lit(None).cast("string").alias("description"),
        F.lit(None).cast("string").alias("website"),
    )

    if write_df is None:
        def write_df(spark, table, df, mode="overwrite"):
            df.write.mode(mode).saveAsTable(table)
            return df.count()
    return write_df(spark, f"{silver}.dim_company", out)