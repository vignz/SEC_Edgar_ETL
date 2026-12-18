"""Gold builder inputs (Phase 4a).

Reconstructs ``PeriodMetrics`` series from ``silver.canonical_metric`` +
``silver.period_index`` and assembles one ``gold.builder_inputs`` row per CIK:
ratios, growth, benchmarks, checks, alerts, valuation basis, insider frame,
13F holders/flow, notes, and peer comparison for tickers in ``ref.peer_map``.

Deferred to Phase 4b: the exact reference ``get_quarterly_update`` shape/TTM
(the row carries the reference key shape with ``available=False``) and the
full peer scale-mismatch/check flags.
"""

from __future__ import annotations

import json
from datetime import date
from typing import Any, Dict, List, Optional, Sequence

from tools.Stmt_Analysis.fin_metrics import (
    FactsCatalog,
    MetricValue,
    NullReason,
    PeriodMetrics,
    PeriodRecord,
    Unit,
    classify_sector,
)

from . import gold, ops
from .arrow_utils import frame

Row = Dict[str, Any]

# Snapshot frame for the referenced peer tickers (same shape as
# peer_baseline_spark; kept local to avoid a circular import).
_PEER_SNAPSHOT_COLUMNS = ["ticker", "period_end", "headline_json",
                          "ratios_json", "equity_depressed", "revenue"]
_PEER_SNAPSHOT_DTYPES = {
    "ticker": "string", "period_end": "string", "headline_json": "string",
    "ratios_json": "string", "equity_depressed": "boolean",
    "revenue": "double",
}
_PEER_METRIC_FIELDS = (
    "period_end", "metric", "value", "unit", "metric_period_end",
    "fiscal_year", "fiscal_period", "form", "filed_date",
    "accession_number", "source_tag", "is_derived", "null_reason",
    "attempted_tags", "scale", "meta",
)
_PEER_INDEX_FIELDS = (
    "period_end", "period_type", "duration_days", "fiscal_year",
    "fiscal_period", "form", "accn", "filed", "is_amendment",
    "superseded_by",
)
# Columns read from silver.dim_company; checked against the table schema
# before use so a rename fails on the driver with a clear message.
_DIM_SOURCE_COLUMNS = (
    "cik", "ticker", "name", "sic", "fiscal_year_end",
    "reporting_currency", "is_foreign_private_issuer",
    "cover_shares", "cover_shares_source", "adr_ratio",
)
QUARTERLY_PLACEHOLDER: Row = {
    "available": False,
    "reason": "quarterly update not computed in Phase 4a",
    "period_end": None, "months_ytd": None, "prior_year_end": None,
    "annual_period_end": None, "newer_than_annual": False,
    "flow": [], "eps": None, "balance": [], "net_debt": None,
    "ttm": [], "ttm_basis": None, "ttm_ratios": {},
    "prior_base_distorted": None,
}


def _iso(value: Any) -> Optional[str]:
    if value is None:
        return None
    if isinstance(value, date):
        return value.isoformat()[:10]
    return str(value)[:10]


def _load_json(value: Any) -> Any:
    if value is None or isinstance(value, (dict, list)):
        return value
    try:
        return json.loads(value)
    except Exception:
        return value


def _unit(value: Any) -> Unit:
    try:
        return Unit(value or "USD")
    except Exception:
        return Unit.USD


def _null_reason(value: Any) -> Optional[NullReason]:
    if not value:
        return None
    try:
        return NullReason(value)
    except Exception:
        return None


def _unprefix(rec: Row, prefix: str) -> Row:
    return {k[len(prefix):]: v for k, v in rec.items() if k.startswith(prefix)}


def _as_date(value: Any) -> date:
    if isinstance(value, date) and not hasattr(value, "hour"):
        return value
    if hasattr(value, "date"):
        return value.date()
    return date.fromisoformat(str(value)[:10])


def _yoy_change(current: Optional[float],
                previous: Optional[float]) -> Optional[float]:
    if current is None or previous is None or previous == 0:
        return None
    return ((current - previous) / abs(previous)) * 100


def _one_time_scan(pm: Optional[PeriodMetrics]) -> Optional[Row]:
    if pm is None:
        return None
    one_time = pm.v("one_time_items_pretax")
    if one_time is None:
        return None
    ext = pm.v("gain_loss_debt_extinguishment") or 0.0
    return {"ot": one_time, "ext": ext,
            "op_impact": one_time - ext, "ni_impact": one_time}


_QUARTERLY_FLOW_KEYS = [
    ("Revenue", "revenue"),
    ("Gross Profit", "gross_profit"),
    ("Operating Income", "operating_income"),
    ("Net Income", "net_income"),
    ("Free Cash Flow", "free_cash_flow"),
    ("Share Repurchases", "share_repurchases"),
    ("Dividends Paid", "dividends_paid"),
]
_QUARTERLY_BALANCE_KEYS = [
    ("Cash & Equivalents", "cash_and_equivalents", "usd"),
    ("Marketable Securities (current)", "marketable_securities_current", "usd"),
    ("Marketable Securities (non-current)", "marketable_securities_noncurrent", "usd"),
    ("Operating Lease Liabilities", "operating_lease_liabilities", "usd"),
    ("Total Debt", "total_debt", "usd"),
    ("Stockholders' Equity", "stockholders_equity", "usd"),
    ("Total Assets", "total_assets", "usd"),
    ("Total Liabilities", "total_liabilities", "usd"),
    ("Current Ratio", "current_ratio", "ratio"),
]


def quarterly_update(annual_series: Sequence[PeriodMetrics],
                     quarterly_series: Sequence[PeriodMetrics]) -> Row:
    """Port of the reference ``get_quarterly_update`` (SPEC §8.6)."""
    out: Row = {
        "available": False, "reason": None, "period_end": None,
        "months_ytd": None, "prior_year_end": None,
        "annual_period_end": None, "newer_than_annual": False,
        "flow": [], "eps": None, "balance": [],
        "net_debt": None, "ttm": [], "ttm_basis": None,
        "ttm_ratios": {}, "prior_base_distorted": None,
    }
    if not quarterly_series:
        out["reason"] = "no 10-Q data available"
        return out

    periods = sorted(quarterly_series,
                     key=lambda pm: _as_date(pm.record.period_end))
    latest = periods[-1]
    latest_d = _as_date(latest.record.period_end)

    def _by_gap(from_d, lo, hi):
        cands = [pm for pm in periods
                 if lo <= (from_d - _as_date(pm.record.period_end)).days <= hi]
        return cands[-1] if cands else None

    prev_q = _by_gap(latest_d, 60, 130)
    prior_year = _by_gap(latest_d, 300, 430)
    prior_year_prev = (_by_gap(_as_date(prior_year.record.period_end), 60, 130)
                       if prior_year is not None else None)

    chain = 1
    i = len(periods) - 1
    while i > 0:
        gap = (_as_date(periods[i].record.period_end)
               - _as_date(periods[i - 1].record.period_end)).days
        if gap > 160:
            break
        chain += 1
        i -= 1

    out.update({
        "available": True,
        "period_end": str(latest.record.period_end),
        "months_ytd": chain * 3,
        "prior_year_end": (str(prior_year.record.period_end)
                           if prior_year is not None else None),
    })

    if annual_series:
        annual_end = max(_as_date(pm.record.period_end) for pm in annual_series)
        out["annual_period_end"] = str(annual_end)
        out["newer_than_annual"] = latest_d > annual_end

    def _diff(a, b):
        if a is None or b is None:
            return None
        return a - b

    for label, key in _QUARTERLY_FLOW_KEYS:
        ytd = latest.v(key)
        ytd_prior = prior_year.v(key) if prior_year is not None else None
        if prev_q is not None:
            quarter = _diff(ytd, prev_q.v(key))
        elif chain == 1:
            quarter = ytd
        else:
            quarter = None
        quarter_prior = None
        if prior_year is not None and prior_year_prev is not None:
            quarter_prior = _diff(prior_year.v(key), prior_year_prev.v(key))
        out["flow"].append({
            "label": label,
            "ytd": ytd, "ytd_prior": ytd_prior,
            "ytd_yoy": _yoy_change(ytd, ytd_prior),
            "quarter": quarter, "quarter_prior": quarter_prior,
            "quarter_yoy": _yoy_change(quarter, quarter_prior),
        })

    if prior_year is not None:
        ni, sh = latest.v("net_income"), latest.v("diluted_shares")
        ni_p, sh_p = prior_year.v("net_income"), prior_year.v("diluted_shares")
        if None not in (ni, sh, ni_p, sh_p) and sh and sh_p:
            eps, eps_p = ni / sh, ni_p / sh_p
            out["eps"] = {"ytd": eps, "ytd_prior": eps_p,
                          "ytd_yoy": _yoy_change(eps, eps_p)}

    if prior_year is not None:
        scan = _one_time_scan(prior_year)
        rev_p = prior_year.v("revenue")
        if scan is not None and rev_p:
            op_impact = scan["op_impact"]
            ni_impact = scan["ni_impact"]
            threshold = 0.05 * abs(rev_p)
            op_bad = abs(op_impact) > threshold
            ni_bad = abs(ni_impact) > threshold
            if op_bad or ni_bad:
                out["prior_base_distorted"] = {
                    "op_income_impact": op_impact,
                    "ni_income_impact": ni_impact,
                    "threshold": threshold,
                    "prior_revenue": rev_p,
                }
                p_oi = prior_year.v("operating_income")
                if p_oi is not None and op_bad:
                    out["prior_base_distorted"].update(
                        {"prior_oi": p_oi, "prior_oi_ex": p_oi - op_impact})
                p_ni = prior_year.v("net_income")
                p_sh = prior_year.v("diluted_shares")
                if p_ni is not None and ni_bad:
                    out["prior_base_distorted"].update(
                        {"prior_ni": p_ni, "prior_ni_ex": p_ni - ni_impact})
                    if p_sh:
                        out["prior_base_distorted"].update(
                            {"prior_eps": p_ni / p_sh,
                             "prior_eps_ex": (p_ni - ni_impact) / p_sh})
                c_scan = _one_time_scan(latest)
                rev_c = latest.v("revenue")
                if c_scan is not None and rev_c:
                    c_threshold = 0.05 * abs(rev_c)
                    c_op_bad = abs(c_scan["op_impact"]) > c_threshold
                    c_ni_bad = abs(c_scan["ni_impact"]) > c_threshold
                    if c_op_bad or c_ni_bad:
                        cur = {"op_income_impact": c_scan["op_impact"],
                               "ni_income_impact": c_scan["ni_impact"]}
                        c_oi = latest.v("operating_income")
                        if c_oi is not None and c_op_bad:
                            cur.update({"current_oi": c_oi,
                                        "current_oi_ex": c_oi - c_scan["op_impact"]})
                        c_ni = latest.v("net_income")
                        c_sh = latest.v("diluted_shares")
                        if c_ni is not None and c_ni_bad:
                            cur.update({"current_ni": c_ni,
                                        "current_ni_ex": c_ni - c_scan["ni_impact"]})
                            if c_sh:
                                cur.update(
                                    {"current_eps": c_ni / c_sh,
                                     "current_eps_ex": (c_ni - c_scan["ni_impact"]) / c_sh})
                        out["prior_base_distorted"]["current_distorted"] = cur
                label_key = {lbl: key for lbl, key in _QUARTERLY_FLOW_KEYS}
                for row in out["flow"]:
                    key = label_key.get(row["label"])
                    if key == "operating_income" and op_bad:
                        row["prior_distorted"] = True
                    elif key == "net_income" and ni_bad:
                        row["prior_distorted"] = True
                if out.get("eps") is not None and ni_bad:
                    out["eps"]["prior_distorted"] = True

    for label, key, kind in _QUARTERLY_BALANCE_KEYS:
        value = latest.v(key)
        if value is not None:
            out["balance"].append({"label": label, "value": value, "kind": kind})

    net_debt = latest.v("net_debt")
    if net_debt is not None:
        out["net_debt"] = net_debt

    if annual_series and prior_year is not None:
        annual_pm = annual_series[0]
        ann_end = _as_date(annual_pm.record.period_end)
        py_end = _as_date(prior_year.record.period_end)
        if 0 < (ann_end - py_end).days <= 160:
            ttm_vals: Dict[str, float] = {}
            for label, key in list(_QUARTERLY_FLOW_KEYS) + [
                    ("EBITDA", "ebitda"),
                    ("Operating Cash Flow", "operating_cash_flow")]:
                ann_v = annual_pm.v(key)
                ytd = latest.v(key)
                ytd_p = prior_year.v(key)
                if None in (ann_v, ytd, ytd_p):
                    continue
                ttm_vals[key] = ann_v + ytd - ytd_p
                out["ttm"].append({
                    "label": label, "key": key, "ttm": ttm_vals[key],
                    "annual": ann_v, "ytd": ytd, "ytd_prior": ytd_p,
                })
            out["ttm_basis"] = {
                "annual_period_end": str(ann_end),
                "ytd_period_end": str(latest_d),
                "prior_ytd_period_end": str(py_end),
            }
            eq = latest.v("stockholders_equity")
            ta = latest.v("total_assets")
            rev = ttm_vals.get("revenue")
            ni = ttm_vals.get("net_income")
            ebitda = ttm_vals.get("ebitda")
            if ni is not None and eq:
                out["ttm_ratios"]["roe"] = ni / eq
            if ni is not None and ta:
                out["ttm_ratios"]["roa"] = ni / ta
            if ni is not None and rev:
                out["ttm_ratios"]["net_margin"] = ni / rev
            if net_debt is not None and ebitda:
                out["ttm_ratios"]["net_debt_to_ebitda"] = net_debt / ebitda

    return out


def _scale_mismatched(target_ticker: str, target: Any,
                      peers: Sequence[Any]) -> Dict[str, bool]:
    """Peers whose revenue is >10x / <0.1x the target (SPEC §7)."""
    target_rev = getattr(target, "revenue", None)
    out: Dict[str, bool] = {}
    if not target_rev:
        return out
    for peer in peers:
        rev = getattr(peer, "revenue", None)
        out[peer.ticker] = bool(
            peer.ticker != target_ticker and rev
            and (rev > 10 * target_rev or rev < target_rev / 10))
    return out


def period_metrics_series(metric_rows: Sequence[Row],
                          index_rows: Sequence[Row],
                          sic: Any, name: Any) -> tuple:
    """Build (annual_newest_first[:5], quarterly_newest_first) PeriodMetrics."""
    metrics_by_end: Dict[str, List[Row]] = {}
    for r in metric_rows:
        end = _iso(r.get("period_end"))
        if end:
            metrics_by_end.setdefault(end, []).append(r)

    ends: Dict[str, List[Row]] = {}
    for r in index_rows:
        end = _iso(r.get("period_end"))
        if end:
            ends.setdefault(end, []).append(r)

    def _latest(rows: Sequence[Row]) -> Row:
        return sorted(
            rows,
            key=lambda r: (str(r.get("filed") or ""), str(r.get("accn") or "")),
            reverse=True)[0]

    chosen: List[Row] = []
    for end, rows in ends.items():
        annuals = [r for r in rows if r.get("period_type") == "annual"]
        if annuals:
            chosen.append(_latest(annuals))
            continue
        # 10-Q series in canonicalization preferred YTD over QTD.
        ytd = [r for r in rows if r.get("period_type") == "ytd"]
        pool = ytd or [r for r in rows
                       if r.get("period_type") in ("quarter", "quarter_extended")]
        chosen.append(_latest(pool or rows))

    annual: List[PeriodMetrics] = []
    quarterly: List[PeriodMetrics] = []
    for idx_row in chosen:
        end = _iso(idx_row.get("period_end"))
        if not end or end not in metrics_by_end:
            continue
        record = PeriodRecord(
            period_end=end,
            fiscal_year=idx_row.get("fiscal_year"),
            fiscal_period=idx_row.get("fiscal_period"),
            form_type=idx_row.get("form"),
            filed_date=_iso(idx_row.get("filed")),
            accession_number=idx_row.get("accn"),
        )
        pm = PeriodMetrics(record, FactsCatalog([]))
        for m in metrics_by_end[end]:
            metric = str(m.get("metric") or "")
            if not metric:
                continue
            pm.m[metric] = MetricValue(
                value=m.get("value"),
                unit=_unit(m.get("unit")),
                period_end=_iso(m.get("metric_period_end")),
                fiscal_year=m.get("fiscal_year"),
                fiscal_period=m.get("fiscal_period"),
                form_type=m.get("form"),
                filed_date=_iso(m.get("filed_date")),
                accession_number=m.get("accession_number"),
                source_tag=m.get("source_tag"),
                is_derived=bool(m.get("is_derived")),
                null_reason=_null_reason(m.get("null_reason")),
                attempted_tags=tuple(m.get("attempted_tags") or ()),
                scale=int(m.get("scale") or 1),
                meta=_load_json(m.get("meta")) if m.get("meta") else None,
            )
        sector = classify_sector(sic, name)
        pm.sector = sector
        pm.sector_key = sector.get("key")
        if idx_row.get("period_type") == "annual":
            annual.append(pm)
        else:
            quarterly.append(pm)

    annual.sort(key=lambda pm: pm.record.period_end, reverse=True)
    quarterly.sort(key=lambda pm: pm.record.period_end, reverse=True)
    return annual[:5], quarterly


def build_builder_row(recs: Sequence[Row], as_of: date,
                      peer_map: Optional[Dict[str, List[str]]] = None,
                      peer_snapshots: Optional[Dict[str, Any]] = None) -> Row:
    """Assemble one gold.builder_inputs row from a CIK's combined rows."""
    dim = next((r for r in recs if r.get("_kind") == "dim"), {})
    cik = int(dim.get("cik") or recs[0].get("cik"))
    ticker = str(dim.get("d_ticker") or cik).strip().upper()
    name, sic = dim.get("d_name"), dim.get("d_sic")

    metric_rows = [_unprefix(r, "m_") for r in recs if r.get("_kind") == "metric"]
    index_rows = [_unprefix(r, "i_") for r in recs if r.get("_kind") == "index"]
    insider_rows = [_unprefix(r, "s_") for r in recs if r.get("_kind") == "insider"]
    for r in insider_rows:
        r.setdefault("issuer_cik", cik)
    note_rows = [r for r in recs if r.get("_kind") == "notes"]
    inst_row = next((r for r in recs if r.get("_kind") == "inst"), {})

    annual, quarterly_series = period_metrics_series(
        metric_rows, index_rows, sic, name)
    sector = classify_sector(sic, name)
    try:
        q_update = quarterly_update(annual, quarterly_series)
    except Exception:
        q_update = dict(QUARTERLY_PLACEHOLDER)

    ratios = gold.ratios_table(annual[0], sector) if annual else []
    growth = gold.growth_table(annual)
    benchmarks = gold.benchmark_table(ratios)

    insider_summary = gold.insider_summary(insider_rows)
    inst_signal = _load_json(inst_row.get("g_signal_json")) or {}
    alerts = gold.basic_alerts(ratios, growth, insider_summary, inst_signal)
    try:
        checks = gold.checks_block(annual, ticker, growth) if annual else {}
    except Exception:
        checks = {}

    cover_shares = dim.get("d_cover_shares")
    valuation = gold.valuation_basis(
        annual, q_update,
        cover_shares=int(cover_shares) if cover_shares is not None else None,
        cover_source=dim.get("d_cover_source"),
        adr_ratio=_load_json(dim.get("d_adr_ratio")),
    )

    note = max(note_rows, key=lambda r: str(r.get("n_period_end") or ""),
               default=None)
    notes = None
    if note:
        notes = {
            "segments": _load_json(note.get("n_segments")),
            "debt_maturity": _load_json(note.get("n_debt_maturity")),
            "potential_dilution": _load_json(note.get("n_potential_dilution")),
            "narrative_flags": _load_json(note.get("n_narrative_flags")),
            "period_end": _iso(note.get("n_period_end")),
            "accession": note.get("n_accession"),
        }

    holders = _load_json(inst_row.get("g_holders_json")) or []
    flow = _load_json(inst_row.get("g_flow_json")) or []
    sampling = _load_json(inst_row.get("g_flow_sampling_json")) or {}

    peer_comp: List[Row] = []
    peer_pct: Dict[str, Any] = {}
    if annual and peer_map and peer_snapshots:
        target = gold.snapshot(ticker, annual[0], sector)
        peers = [peer_snapshots[p] for p in peer_map.get(ticker, [])
                 if p in peer_snapshots and p != ticker]
        if peers:
            peer_comp = gold.peer_frame(target, peers)
            peer_pct = gold.peer_percentiles(
                peer_comp, ticker, sector,
                equity_depressed={s.ticker: s.equity_depressed for s in peers},
                scale_mismatched=_scale_mismatched(ticker, target, peers))

    return gold.builder_inputs_row(
        ticker, as_of, "v1",
        ratios=ratios, growth=growth, benchmarks=benchmarks,
        quarterly=q_update,
        insider_frame=insider_rows,
        inst_holders=holders, inst_flow=flow, inst_flow_sampling=sampling,
        peer_comp=peer_comp, peer_pct=peer_pct,
        checks=checks, alerts=alerts, valuation=valuation, notes=notes,
    )


def build_peer_snapshot_group(recs, columns, dtypes):
    """One referenced peer ticker's rows -> a snapshot row.

    Reuses ``period_metrics_series`` + ``gold.snapshot`` verbatim, so the
    snapshot fed into peer comparison is identical to the old driver path.
    """
    recs = list(recs)
    if not recs:
        return frame([], columns, dtypes)
    dimr = next((r for r in recs if r.get("_kind") == "dim"), {})
    mat = [_unprefix(r, "m_") for r in recs if r.get("_kind") == "metric"]
    idx = [_unprefix(r, "i_") for r in recs if r.get("_kind") == "index"]
    annual, _ = period_metrics_series(mat, idx,
                                      dimr.get("d_sic"), dimr.get("d_name"))
    if not annual:
        return frame([], columns, dtypes)
    ticker = str(dimr.get("p_ticker") or dimr.get("cik")).upper()
    snap = gold.snapshot(ticker, annual[0],
                         classify_sector(dimr.get("d_sic"),
                                         dimr.get("d_name")))
    row = {
        "ticker": ticker,
        "period_end": snap.period_end,
        "headline_json": json.dumps(snap.headline, default=str,
                                    separators=(",", ":")),
        "ratios_json": json.dumps(snap.ratios, default=str,
                                  separators=(",", ":")),
        "equity_depressed": bool(snap.equity_depressed),
        "revenue": snap.revenue,
    }
    return frame([row], columns, dtypes)


def _peer_inputs(spark, silver: str, ref: str):
    """peer_map + snapshots for the tickers referenced by ref.peer_map.

    Only the referenced peer CIKs are pulled from canonical/index (broadcast
    join), grouped by Arrow per peer ticker; the old all-``dim_company``
    collect and two Spark queries per peer are gone.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    peer_map: Dict[str, List[str]] = {}
    snapshots: Dict[str, Any] = {}
    try:
        rows = [r.asDict() for r in spark.table(f"{ref}.peer_map").collect()]
    except Exception:
        return peer_map, snapshots
    for r in sorted(rows, key=lambda x: (str(x.get("ticker") or ""),
                                         x.get("rank") or 0)):
        t = str(r.get("ticker") or "").strip().upper()
        p = str(r.get("peer_ticker") or "").strip().upper()
        if t and p:
            peer_map.setdefault(t, []).append(p)
    if not peer_map:
        return peer_map, snapshots

    peers = sorted({p for ps in peer_map.values() for p in ps})
    try:
        dim = (spark.table(f"{silver}.dim_company")
               .select("cik", "name", "sic",
                       F.upper(F.trim(F.col("ticker"))).alias("ticker"))
               .filter(F.col("ticker").isNotNull()
                       & (F.col("ticker") != "")))
        wanted = spark.createDataFrame([(p,) for p in peers], ["ticker"])
        # One deterministic CIK per referenced ticker (smallest), replacing
        # the old collect-order dict.
        dim = (dim.join(wanted, "ticker", "inner")
               .withColumn("_rn", F.row_number().over(
                   Window.partitionBy("ticker").orderBy(F.col("cik").asc())))
               .filter(F.col("_rn") == 1).drop("_rn"))
    except Exception:
        return peer_map, snapshots

    pairs = dim.select(
        "cik",
        F.col("ticker").alias("p_ticker"),
        F.col("name").alias("d_name"),
        F.col("sic").alias("d_sic"),
    )
    metrics = (spark.table(f"{silver}.canonical_metric")
               .join(F.broadcast(pairs), "cik", "inner")
               .select("p_ticker", "d_name", "d_sic", "cik",
                       *[F.col(c).alias(f"m_{c}")
                         for c in _PEER_METRIC_FIELDS],
                       F.lit("metric").alias("_kind")))
    index = (spark.table(f"{silver}.period_index")
             .join(F.broadcast(pairs), "cik", "inner")
             .select("p_ticker", "d_name", "d_sic", "cik",
                     *[F.col(c).alias(f"i_{c}")
                       for c in _PEER_INDEX_FIELDS],
                     F.lit("index").alias("_kind")))
    combined = (pairs.withColumn("_kind", F.lit("dim"))
                .unionByName(metrics, allowMissingColumns=True)
                .unionByName(index, allowMissingColumns=True))

    spark_types = {"string": T.StringType(), "boolean": T.BooleanType(),
                   "double": T.DoubleType()}
    snap_schema = T.StructType([
        T.StructField(c, spark_types[_PEER_SNAPSHOT_DTYPES[c]])
        for c in _PEER_SNAPSHOT_COLUMNS
    ])

    def udf(pdf):
        recs = json.loads(pdf.to_json(orient="records", date_format="iso"))
        return build_peer_snapshot_group(
            recs, _PEER_SNAPSHOT_COLUMNS, _PEER_SNAPSHOT_DTYPES)

    for r in combined.groupBy("p_ticker").applyInPandas(udf, snap_schema).collect():
        snapshots[r["ticker"]] = gold.TickerSnapshot(
            ticker=r["ticker"],
            period_end=r["period_end"],
            headline=json.loads(r["headline_json"] or "{}"),
            ratios=[tuple(x) for x in json.loads(r["ratios_json"] or "[]")],
            equity_depressed=bool(r["equity_depressed"]),
            revenue=r["revenue"],
        )
    return peer_map, snapshots


def run(spark, silver: str, ref: str, gold_schema: str,
        as_of: Optional[date] = None, limit: Optional[int] = None,
        write_df=None) -> int:
    from pyspark.sql import functions as F

    when = as_of or date.today()
    if write_df is None:
        def write_df(spark, table, df, mode="overwrite"):
            df.write.mode(mode).saveAsTable(table)
            return df.count()

    peer_map, peer_snapshots = _peer_inputs(spark, silver, ref)

    metrics = spark.table(f"{silver}.canonical_metric").select(
        "cik",
        F.col("period_end").alias("m_period_end"),
        F.col("metric").alias("m_metric"),
        F.col("value").alias("m_value"),
        F.col("unit").alias("m_unit"),
        F.col("metric_period_end").alias("m_metric_period_end"),
        F.col("fiscal_year").alias("m_fiscal_year"),
        F.col("fiscal_period").alias("m_fiscal_period"),
        F.col("form").alias("m_form"),
        F.col("filed_date").alias("m_filed_date"),
        F.col("accession_number").alias("m_accession_number"),
        F.col("source_tag").alias("m_source_tag"),
        F.col("is_derived").alias("m_is_derived"),
        F.col("null_reason").alias("m_null_reason"),
        F.col("attempted_tags").alias("m_attempted_tags"),
        F.col("scale").alias("m_scale"),
        F.col("meta").alias("m_meta"),
        F.lit("metric").alias("_kind"))

    index = spark.table(f"{silver}.period_index").select(
        "cik",
        F.col("period_end").alias("i_period_end"),
        F.col("period_type").alias("i_period_type"),
        F.col("duration_days").alias("i_duration_days"),
        F.col("fiscal_year").alias("i_fiscal_year"),
        F.col("fiscal_period").alias("i_fiscal_period"),
        F.col("form").alias("i_form"),
        F.col("accn").alias("i_accn"),
        F.col("filed").alias("i_filed"),
        F.col("is_amendment").alias("i_is_amendment"),
        F.col("superseded_by").alias("i_superseded_by"),
        F.lit("index").alias("_kind"))

    dim_table = spark.table(f"{silver}.dim_company")
    missing = [c for c in _DIM_SOURCE_COLUMNS if c not in dim_table.columns]
    if missing:
        raise RuntimeError(f"dim_company missing columns: {missing}")
    dim = (dim_table
           .select("cik",
                   F.col("ticker").alias("d_ticker"),
                   F.col("name").alias("d_name"),
                   F.col("sic").alias("d_sic"),
                   F.col("fiscal_year_end").alias("d_fye"),
                   F.col("reporting_currency").alias("d_currency"),
                   F.col("is_foreign_private_issuer").alias("d_is_fpi"),
                   F.col("cover_shares").alias("d_cover_shares"),
                   F.col("cover_shares_source").alias("d_cover_source"),
                   F.col("adr_ratio").alias("d_adr_ratio"),
                   F.lit("dim").alias("_kind"))
           .dropDuplicates(["cik"]))

    insider = (spark.table(f"{silver}.insider_txn")
               .select(F.col("issuer_cik").alias("cik"),
                       *[F.col(c).alias(f"s_{c}") for c in (
                           "accession", "issuer", "tx_code", "tx_category",
                           "shares", "price", "value", "implied_price",
                           "owner", "position", "transaction_date",
                           "filing_date", "form_type", "is_10b5_1",
                           "calendar_quarter", "is_exercise_sell_pair",
                           "is_grant_sell_pair", "price_outlier",
                           "shares_remaining", "description", "tx_label",
                           "source", "data_as_of", "is_gap_fill")],
                       F.lit("insider").alias("_kind")))

    notes = (spark.table(f"{silver}.filing_notes")
             .select("cik",
                     F.col("period_end").alias("n_period_end"),
                     F.col("accession").alias("n_accession"),
                     F.col("segments").alias("n_segments"),
                     F.col("debt_maturity").alias("n_debt_maturity"),
                     F.col("potential_dilution").alias("n_potential_dilution"),
                     F.col("narrative_flags").alias("n_narrative_flags"),
                     F.col("source").alias("n_source"),
                     F.col("data_as_of").alias("n_data_as_of"),
                     F.col("built_at").alias("n_built_at"),
                     F.lit("notes").alias("_kind")))

    combined = (metrics.unionByName(index, allowMissingColumns=True)
                .unionByName(dim, allowMissingColumns=True)
                .unionByName(insider, allowMissingColumns=True)
                .unionByName(notes, allowMissingColumns=True))
    dim_kt = (spark.table(f"{silver}.dim_company")
              .select("cik", "ticker").filter(F.col("ticker").isNotNull()))
    inst = (spark.table(f"{gold_schema}.inst_13f_summary")
            .join(dim_kt, "ticker", "inner")
            .select("cik",
                    F.col("as_of").alias("g_as_of"),
                    F.col("signal_json").alias("g_signal_json"),
                    F.col("holders_json").alias("g_holders_json"),
                    F.col("flow_json").alias("g_flow_json"),
                    F.col("flow_sampling_json").alias("g_flow_sampling_json"),
                    F.col("fetch_stats_json").alias("g_fetch_stats_json"),
                    F.col("managers_json").alias("g_managers_json"),
                    F.lit("inst").alias("_kind")))
    combined = combined.unionByName(inst, allowMissingColumns=True)

    universe = spark.table(f"{silver}.canonical_metric").select("cik").distinct()
    if limit is not None:
        universe = universe.limit(limit)
    if universe.limit(1).count() == 0:
        print("builder_inputs: canonical universe empty; table unchanged")
        return 0
    combined = combined.join(universe, "cik", "left_semi")

    schema = spark.table(f"{gold_schema}.builder_inputs").schema
    columns = [f.name for f in schema.fields]
    dtypes = {f.name: f.dataType.simpleString() for f in schema.fields}
    failed = ops.failure_counter(spark, "builder_inputs_failed")
    total = ops.failure_counter(spark, "builder_inputs_total")

    def udf(pdf):
        recs = json.loads(pdf.to_json(orient="records", date_format="iso"))
        if not recs:
            return frame([], columns, dtypes)
        ops.counter_add(total)
        try:
            row = build_builder_row(recs, when, peer_map, peer_snapshots)
        except Exception as exc:
            ops.counter_add(failed)
            dimr = next((r for r in recs if r.get("_kind") == "dim"), {})
            cik = dimr.get("cik") or recs[0].get("cik")
            print(f"builder_inputs: cik {cik} failed ({exc}); empty row")
            row = gold.builder_inputs_row(str(dimr.get("d_ticker") or cik),
                                          when, "v1")
        return frame([row], columns, dtypes)

    out = combined.groupBy("cik").applyInPandas(udf, schema)
    rows = write_df(spark, f"{gold_schema}.builder_inputs", out)
    n_failed = ops.counter_value(failed)
    n_total = ops.counter_value(total)
    if n_failed:
        print(f"builder_inputs: {n_failed}/{n_total} cik failed; "
              f"empty rows written")
        if ops.failure_threshold(n_failed, n_total):
            raise RuntimeError(
                f"builder_inputs: {n_failed}/{n_total} CIKs failed")
    return rows