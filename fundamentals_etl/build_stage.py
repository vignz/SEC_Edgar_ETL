"""Gold document build (Phase 5).

For every ticker in ``gold.builder_inputs``, reconstruct the ``PeriodMetrics``
series, assemble a ``GoldInputs`` from the precomputed builder inputs plus the
Phase 3 summaries and ``silver.dim_company``, then call the frozen
``build_fundamentals_v1`` and write one ``gold.fundamentals_doc`` row.

Runs one Arrow group per ticker; a failing ticker is logged and skipped rather
than aborting the batch (SPEC §7). RequIRES the project wheel on executors.
"""

from __future__ import annotations

import json
from datetime import date, datetime, timezone
from typing import Any, Dict, Optional

import pandas as pd

from tools.Stmt_Analysis.fin_metrics import classify_sector

from . import build_docs, builder_inputs, ops
from .arrow_utils import frame
from .builder_adapter import GoldInputs


def _load(value: Any) -> Any:
    if value is None or isinstance(value, (dict, list)):
        return value
    try:
        return json.loads(value)
    except Exception:
        return value


def _df(value: Any) -> pd.DataFrame:
    parsed = _load(value)
    return pd.DataFrame(parsed) if isinstance(parsed, list) else pd.DataFrame()


def _dict(value: Any) -> Dict[str, Any]:
    parsed = _load(value)
    return parsed if isinstance(parsed, dict) else {}


def _list(value: Any) -> list:
    parsed = _load(value)
    return parsed if isinstance(parsed, list) else []


def _company_info(dim: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "name": dim.get("d_name") or "N/A",
        "cik": dim.get("cik"),
        "ticker": dim.get("ticker"),
        "sic": dim.get("d_sic") if dim.get("d_sic") is not None else "N/A",
        "sic_description": dim.get("d_sic_description") or "N/A",
        "industry": dim.get("d_industry") or "N/A",
        "exchanges": [dim["d_exchange"]] if dim.get("d_exchange") else [],
        "shares_outstanding": dim.get("d_cover_shares"),
        "public_float": dim.get("d_public_float"),
        "fiscal_year_end": dim.get("d_fye") or "N/A",
        "description": dim.get("d_description") or "N/A",
        "website": dim.get("d_website") or "N/A",
    }


def build_gold_inputs(recs) -> GoldInputs:
    """Assemble GoldInputs from one ticker's combined rows."""
    bi = next((r for r in recs if r.get("_kind") == "bi"), {})
    dim = next((r for r in recs if r.get("_kind") == "dim"), {})
    ins_sum = next((r for r in recs if r.get("_kind") == "ins_summary"), {})
    inst_sum = next((r for r in recs if r.get("_kind") == "inst_summary"), {})

    metric_rows = [{k[2:]: v for k, v in r.items() if k.startswith("m_")}
                   for r in recs if r.get("_kind") == "metric"]
    index_rows = [{k[2:]: v for k, v in r.items() if k.startswith("i_")}
                  for r in recs if r.get("_kind") == "index"]

    ticker = str(bi.get("ticker") or dim.get("ticker") or "").upper()
    cik = int(dim.get("cik") or 0)
    sic, name = dim.get("d_sic"), dim.get("d_name")
    annual, _quarterly = builder_inputs.period_metrics_series(
        metric_rows, index_rows, sic, name)
    notes = _dict(bi.get("b_notes_json"))

    return GoldInputs(
        ticker=ticker,
        cik=cik,
        series=annual,
        company_info=_company_info(dim),
        ratios=_df(bi.get("b_ratios_json")),
        growth=_df(bi.get("b_growth_json")),
        benchmarks=_df(bi.get("b_benchmarks_json")),
        insider_summary=_dict(ins_sum.get("x_summary_json")),
        insider_frame=_df(bi.get("b_insider_frame_json")),
        inst_holders=_df(bi.get("b_inst_holders_json")),
        inst_flow=_df(bi.get("b_inst_flow_json")),
        inst_flow_sampling=_dict(bi.get("b_inst_flow_sampling_json")),
        inst_signal=_dict(inst_sum.get("f_signal_json")),
        fetch_stats=_dict(inst_sum.get("f_fetch_stats_json")),
        peer_comp=_df(bi.get("b_peer_comp_json")),
        peer_pct=_dict(bi.get("b_peer_pct_json")),
        quarterly=_dict(bi.get("b_quarterly_json")),
        alerts=_list(bi.get("b_alerts_json")),
        segments=notes.get("segments"),
        debt_maturity=notes.get("debt_maturity"),
        potential_dilution=notes.get("potential_dilution"),
        narrative_flags=notes.get("narrative_flags"),
        cover_shares=(int(dim["d_cover_shares"])
                      if dim.get("d_cover_shares") is not None else None),
        cover_source=dim.get("d_cover_source"),
        adr_ratio=_load(dim.get("d_adr_ratio")),
        sector=classify_sector(sic, name),
        reporting_currency=dim.get("d_currency") or "USD",
        is_fpi=bool(dim.get("d_is_fpi")),
        valuation_basis=_dict(bi.get("b_valuation_json")),
    )


def build_doc_row(recs, built_at: datetime) -> Dict[str, Any]:
    """Build one gold.fundamentals_doc row from a ticker's combined rows."""
    inputs = build_gold_inputs(recs)
    bi = next((r for r in recs if r.get("_kind") == "bi"), {})
    as_of = builder_inputs._as_date(bi.get("b_as_of") or date.today())
    peers = []
    if inputs.peer_comp is not None and not inputs.peer_comp.empty:
        peers = [str(c) for c in inputs.peer_comp.columns
                 if c not in ("Metric", "_unit") and str(c) != inputs.ticker]
    doc = build_docs.build_fundamentals_v1(
        inputs, as_of=as_of, generated_utc=built_at, peers=peers,
        version_suffix="1")
    return build_docs.gold_doc_row(
        doc, built_at=built_at, builder_version="p9",
        peer_set_version="v1", config_version="v1")


def run(spark, silver: str, gold_schema: str,
        as_of: Optional[date] = None, limit: Optional[int] = None,
        write_df=None) -> int:
    from pyspark.sql import functions as F

    built_at = datetime.now(timezone.utc).replace(tzinfo=None)
    if write_df is None:
        def write_df(spark, table, df, mode="overwrite"):
            df.write.mode(mode).saveAsTable(table)
            return df.count()

    bi = (spark.table(f"{gold_schema}.builder_inputs")
          .select("ticker",
                  *[F.col(c).alias(f"b_{c}") for c in (
                      "as_of", "schema_version", "ratios_json", "growth_json",
                      "benchmarks_json", "quarterly_json",
                      "insider_frame_json", "inst_holders_json",
                      "inst_flow_json", "inst_flow_sampling_json",
                      "peer_comp_json", "peer_pct_json", "checks_json",
                      "alerts_json", "valuation_json", "notes_json")],
                  F.lit("bi").alias("_kind")))

    dim = (spark.table(f"{silver}.dim_company")
           .select("cik",
                   F.col("ticker").alias("ticker"),
                   F.col("name").alias("d_name"),
                   F.col("sic").alias("d_sic"),
                   F.col("sic_description").alias("d_sic_description"),
                   F.col("industry").alias("d_industry"),
                   F.col("public_float").alias("d_public_float"),
                   F.col("description").alias("d_description"),
                   F.col("website").alias("d_website"),
                   F.col("exchange").alias("d_exchange"),
                   F.col("fiscal_year_end").alias("d_fye"),
                   F.col("reporting_currency").alias("d_currency"),
                   F.col("is_foreign_private_issuer").alias("d_is_fpi"),
                   F.col("cover_shares").alias("d_cover_shares"),
                   F.col("cover_shares_source").alias("d_cover_source"),
                   F.col("adr_ratio").alias("d_adr_ratio"),
                   F.lit("dim").alias("_kind"))
           .filter(F.col("ticker").isNotNull())
           .dropDuplicates(["cik"]))

    ins_sum = (spark.table(f"{gold_schema}.insider_summary")
               .select("ticker",
                       F.col("summary_json").alias("x_summary_json"),
                       F.col("open_market_json").alias("x_open_market_json"),
                       F.col("window_json").alias("x_window_json"),
                       F.lit("ins_summary").alias("_kind")))

    inst_sum = (spark.table(f"{gold_schema}.inst_13f_summary")
                .select("ticker",
                        F.col("signal_json").alias("f_signal_json"),
                        F.col("holders_json").alias("f_holders_json"),
                        F.col("flow_json").alias("f_flow_json"),
                        F.col("flow_sampling_json").alias("f_flow_sampling_json"),
                        F.col("fetch_stats_json").alias("f_fetch_stats_json"),
                        F.col("managers_json").alias("f_managers_json"),
                        F.lit("inst_summary").alias("_kind")))

    dim_kt = dim.select("ticker", "cik")
    metrics = (spark.table(f"{silver}.canonical_metric")
               .join(dim_kt, "cik", "inner")
               .select("ticker",
                       *[F.col(c).alias(f"m_{c}") for c in (
                           "period_end", "metric", "value", "unit",
                           "metric_period_end", "fiscal_year",
                           "fiscal_period", "form", "filed_date",
                           "accession_number", "source_tag", "is_derived",
                           "null_reason", "attempted_tags", "scale", "meta")],
                       F.lit("metric").alias("_kind")))
    index = (spark.table(f"{silver}.period_index")
             .join(dim_kt, "cik", "inner")
             .select("ticker",
                     *[F.col(c).alias(f"i_{c}") for c in (
                         "period_end", "period_type", "duration_days",
                         "fiscal_year", "fiscal_period", "form", "accn",
                         "filed", "is_amendment", "superseded_by")],
                     F.lit("index").alias("_kind")))

    combined = (bi.unionByName(dim, allowMissingColumns=True)
                .unionByName(ins_sum, allowMissingColumns=True)
                .unionByName(inst_sum, allowMissingColumns=True)
                .unionByName(metrics, allowMissingColumns=True)
                .unionByName(index, allowMissingColumns=True))

    universe = spark.table(f"{gold_schema}.builder_inputs").select("ticker").distinct()
    if limit is not None:
        universe = universe.limit(limit)
    if universe.limit(1).count() == 0:
        print("build: builder_inputs empty; fundamentals_doc unchanged")
        return 0
    combined = combined.join(universe, "ticker", "left_semi")

    schema = spark.table(f"{gold_schema}.fundamentals_doc").schema
    columns = [f.name for f in schema.fields]
    dtypes = {f.name: f.dataType.simpleString() for f in schema.fields}
    failed = ops.failure_counter(spark, "build_failed")
    total = ops.failure_counter(spark, "build_total")

    def udf(pdf):
        recs = json.loads(pdf.to_json(orient="records", date_format="iso"))
        ticker = recs[0].get("ticker") if recs else None
        ops.counter_add(total)
        try:
            row = build_doc_row(recs, built_at)
        except Exception as exc:
            ops.counter_add(failed)
            print(f"build: ticker {ticker} failed ({exc}); skipped")
            return frame([], columns, dtypes)
        return frame([row], columns, dtypes)

    out = combined.groupBy("ticker").applyInPandas(udf, schema)
    rows = write_df(spark, f"{gold_schema}.fundamentals_doc", out)
    n_failed = ops.counter_value(failed)
    n_total = ops.counter_value(total)
    if n_failed:
        print(f"build: {n_failed}/{n_total} tickers failed; docs skipped")
        if ops.failure_threshold(n_failed, n_total):
            raise RuntimeError(
                f"build: {n_failed}/{n_total} tickers failed")
    return rows