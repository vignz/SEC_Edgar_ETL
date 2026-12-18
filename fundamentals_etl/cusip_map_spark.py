"""Populate ref.cusip_map: SEC-native join, then OpenFIGI fallback.

The SEC-native match is a distributed broadcast join, not a driver loop:

* tokenize submission names and 13F ``NAMEOFISSUER`` values in Spark;
* join on a canonical core-token key (noise/legal words removed);
* verify the exact reference predicate with array functions
  (company tokens subset of issuer tokens; extras are noise/legal);
* keep CUSIPs whose matched CIK set is a singleton.

OpenFIGI (CUSIP -> ticker -> CIK via ref.company_ticker) remains the fallback
for CUSIPs the SEC names cannot resolve.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Optional

from .governance import ticker_to_cik_map
from .schemas import to_spark_schema
from .sources.openfigi import OpenFIGIClient, cache_rows
from .sources.sec_names import NOISE_AND_LEGAL, issuer_tokens


def run(spark, bronze: str, ref: str, limit: Optional[int] = None,
        api_key: Optional[str] = None, write_df=None,
        client: Any = None, now: Optional[datetime] = None) -> int:
    from pyspark.sql import Window
    from pyspark.sql import functions as F
    from pyspark.sql.types import ArrayType, StringType

    when = now or datetime.now(timezone.utc).replace(tzinfo=None)
    schema = to_spark_schema("ref.cusip_map")
    token_udf = F.udf(issuer_tokens, ArrayType(StringType()))
    noise_legal = F.array(*[F.lit(t) for t in NOISE_AND_LEGAL])

    def key_expr(tokens):
        core = F.array_sort(F.array_except(tokens, noise_legal))
        return F.when(F.size(core) > 0, F.array_join(core, "\u0001"))

    def first_nonempty(name):
        arr = F.filter(F.col(name),
                       lambda x: x.isNotNull() & (F.trim(x) != F.lit("")))
        # get() is 0-based and returns NULL out of bounds; element_at throws.
        return F.get(arr, 0)

    requested = (spark.table(f"{bronze}.f13_infotable")
                 .select(F.upper(F.trim(F.col("cusip"))).alias("cusip"))
                 .filter(F.col("cusip").isNotNull() & (F.col("cusip") != ""))
                 .distinct())
    if limit is not None:
        requested = requested.limit(limit)

    # Latest submissions row per CIK, tokenized.
    subs = spark.table(f"{bronze}.submissions").select(
        "cik", "name", "tickers", "exchanges", "manifest_id")
    latest = Window.partitionBy("cik").orderBy(
        F.col("manifest_id").desc_nulls_last())
    subs = (subs.withColumn("_rn", F.row_number().over(latest))
                .filter(F.col("_rn") == 1).drop("_rn"))
    subs = (subs.withColumn("sub_tokens", token_udf(F.col("name")))
                .withColumn("core_key", key_expr(F.col("sub_tokens")))
                .filter(F.size("sub_tokens") > 0)
                .filter(F.col("core_key") != ""))
    # One metadata row per (key, CIK); duplicate CIKs on a key are the
    # ambiguity signal and are kept as separate candidate rows.
    sub_meta = (subs.select("core_key", "cik", "name", "tickers", "exchanges",
                            "sub_tokens")
                    .dropDuplicates(["core_key", "cik"]))

    names = (spark.table(f"{bronze}.f13_infotable")
             .select(F.upper(F.trim(F.col("cusip"))).alias("cusip"),
                     "name_of_issuer", "title_of_class")
             .filter(F.col("cusip").isNotNull() & (F.col("cusip") != "")
                     & F.col("name_of_issuer").isNotNull())
             .join(requested, "cusip", "left_semi")
             .withColumn("iss_tokens", token_udf(F.col("name_of_issuer")))
             .withColumn("core_key", key_expr(F.col("iss_tokens")))
             .filter(F.size("iss_tokens") > 0)
             .filter(F.col("core_key") != "")
             .dropDuplicates(["cusip", "name_of_issuer", "title_of_class"]))

    exact = (
        (F.size(F.array_except(F.col("sub_tokens"),
                               F.col("iss_tokens"))) == 0)
        & (F.size(F.array_except(
            F.col("iss_tokens"),
            F.array_union(F.col("sub_tokens"), noise_legal))) == 0)
    )
    matched = names.join(F.broadcast(sub_meta), "core_key", "inner").filter(exact)

    # Union candidates across every name variant of the CUSIP; unique only.
    sec = (matched.groupBy("cusip").agg(
               F.collect_set("cik").alias("ciks"),
               F.first("title_of_class", ignorenulls=True).alias("title_of_class"),
               F.first("tickers", ignorenulls=True).alias("tickers"),
               F.first("exchanges", ignorenulls=True).alias("exchanges"),
               F.first("name", ignorenulls=True).alias("name"))
           .filter(F.size("ciks") == 1))

    sec_rows = sec.select(
        F.col("cusip"),
        F.upper(F.trim(first_nonempty("tickers"))).alias("ticker"),
        F.get(F.col("ciks"), 0).cast("bigint").alias("cik"),
        F.col("name"),
        first_nonempty("exchanges").alias("exchange"),
        F.col("title_of_class").alias("share_class"),
        F.lit("sec_name").alias("source"),
        F.lit(when).alias("fetched_at"),
        F.lit(1.0).cast("double").alias("confidence"),
    ).persist()

    try:
        sec_count = sec_rows.count()
        try:
            existing = spark.table(f"{ref}.cusip_map")
            have = (existing.select(F.upper(F.trim(F.col("cusip"))).alias("cusip"))
                    .filter(F.col("cusip").isNotNull()).distinct())
        except Exception:
            existing = None
            have = None

        new = requested
        if have is not None:
            new = new.join(have, "cusip", "left_anti")
        new = new.join(sec_rows.select("cusip"), "cusip", "left_anti")
        new_cusips = [r[0] for r in new.collect()]

        figi_rows = []
        if new_cusips:
            if client is None and api_key:
                client = OpenFIGIClient(api_key=api_key)
            if client is None:
                print(f"cusip_map: no OpenFIGI key; {len(new_cusips)} CUSIPs "
                      f"remain for a later run")
            else:
                try:
                    tickers = [r.asDict() for r in
                               spark.table(f"{ref}.company_ticker")
                               .select("ticker", "cik").collect()]
                except Exception:
                    tickers = []
                ticker_cik = ticker_to_cik_map(tickers)
                if not ticker_cik:
                    print("cusip_map: ref.company_ticker empty; skipping OpenFIGI")
                else:
                    try:
                        mapped = client.map_cusips(new_cusips)
                        figi_rows = cache_rows(new_cusips, mapped, ticker_cik,
                                               when)
                    except Exception as exc:
                        print(f"cusip_map: OpenFIGI failed ({exc}); "
                              f"cache unchanged for those CUSIPs")

        if sec_count == 0 and not figi_rows:
            print("cusip_map: nothing new to cache")
            return 0

        new_df = sec_rows
        if figi_rows:
            figi_df = spark.createDataFrame(figi_rows, schema=schema)
            new_df = sec_rows.unionByName(figi_df, allowMissingColumns=True)
        merged = (new_df if existing is None
                  else existing.unionByName(new_df, allowMissingColumns=True))

        # SEC-name matches outrank OpenFIGI; then newest fetch, then confidence.
        rank = F.when(F.col("source") == "sec_name", F.lit(2)).otherwise(F.lit(1))
        w = Window.partitionBy("cusip").orderBy(
            rank.desc(), F.col("fetched_at").desc_nulls_last(),
            F.col("confidence").desc_nulls_last())
        merged = (merged.withColumn("_rn", F.row_number().over(w))
                  .filter(F.col("_rn") == 1).drop("_rn"))

        unmapped = merged.filter(F.col("cik").isNull()).select("cusip").distinct()
        n_unmapped = unmapped.count()
        sample = [r[0] for r in unmapped.limit(10).collect()]
        print(f"cusip_map: {sec_count} sec-name, {len(figi_rows)} openfigi new; "
              f"{n_unmapped} unmapped in cache; sample={sample}")

        if write_df is None:
            def write_df(spark, table, df, mode="overwrite"):
                df.write.mode(mode).saveAsTable(table)
                return df.count()
        return write_df(spark, f"{ref}.cusip_map", merged)
    finally:
        sec_rows.unpersist()