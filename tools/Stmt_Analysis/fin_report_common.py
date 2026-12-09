"""
fin_report_common.py
====================
Phase 3 (2026-11-23): shared report building blocks split out of fin_report —
JSON-native serialization (_json_safe/_df_records/_series_metrics_json/
_one_time_json), the deterministic valuation multiples, the open-market
trades view, and the curated peer sets. Used by both the JSON builder
(fin_json_report) and the markdown renderer (fin_report). Pure relocation;
behavior/output unchanged.
"""

from __future__ import annotations

from datetime import datetime, date as _date_cls
from typing import Any, Dict, List, Optional, Tuple

import numpy as np
import pandas as pd


# ── Matched peer sets (moved from stock_financial_analyzer, 2026-10-28) ──
# Business-matched peer groups for issuers where generic large caps are
# meaningless comparisons. Used ONLY when render_report() is called without
# a peer list (peers=None or empty). Peers are deliberately curated per
# business model — never auto-selected — so a uranium producer is never
# benchmarked against an unrelated mega-cap. Extend by segment as new
# domains are analyzed.
DEFAULT_PEER_SETS: Dict[str, Tuple[str, ...]] = {
    # Uranium miners (URG = Ur-Energy; the SIC gold/silver bucket is too
    # broad for metal-specific matching, so sets are keyed by ticker)
    "URG": ("CCJ", "UEC", "UUUU", "DNN", "NXE"),
    # Large-cap pharma, all 10-K filers (2026-10-29): foreign 40-F peers
    # leave too few populated peers and percentiles stay suppressed — the
    # <5-peer gate needs at least five peers WITH data.
    "NVO": ("LLY", "PFE", "JNJ", "MRK", "ABBV"),
    # Small/mid-cap AI & voice-software (review #6, item 7, 2026-10-31):
    # SOUN (~$170M revenue, voice AI, SIC 7372) is NOT operationally
    # comparable to PLTR ($4.5B revenue) — a curated set of sub-$1B-revenue
    # AI names keeps the <5-populated-peer percentile gate meaningful.
    "SOUN": ("BBAI", "AI", "CERI", "VERI", "INOD"),
}

def _json_safe(obj):
    """Recursively convert pandas/numpy/datetime values to JSON natives.

    NaN/NaT/inf -> None (a null leaf stays null, never 'NaN').
    Timestamps/dates -> ISO strings. DataFrames -> record lists.
    Unknown types fall back to str() so serialization can never fail on
    an exotic leaf (MetricValue meta dicts, XBRL objects, ...).
    """
    if obj is None:
        return None
    if isinstance(obj, bool):
        return obj
    if isinstance(obj, int):
        return obj
    if isinstance(obj, float):
        # Coerce to a plain float (P0.2): np.float64 SUBCLASSES float, so it
        # matches this branch before the np.floating one below. Returning obj
        # as-is leaked a numpy scalar whose repr ("np.float64(...)") surfaced
        # whenever the report dict was stringified rather than json.dumps'd.
        f = float(obj)
        return None if (f != f or f in (float("inf"), float("-inf"))) else f
    if isinstance(obj, str):  # also covers NullReason/Unit (str enums)
        return str(obj)
    if obj is pd.NaT or obj is pd.NA:
        # pd.NA (pandas nullable missing) must become null, never the string
        # "<NA>" (P0.2). `is` — pd.NA raises on truth-value tests.
        return None
    if isinstance(obj, np.bool_):
        return bool(obj)
    if isinstance(obj, np.integer):
        return int(obj)
    if isinstance(obj, np.floating):
        return _json_safe(float(obj))
    if isinstance(obj, (datetime, _date_cls)):
        try:
            return obj.isoformat()
        except Exception:
            return str(obj)
    if isinstance(obj, dict):
        return {str(k): _json_safe(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple, set, frozenset)):
        return [_json_safe(v) for v in obj]
    if isinstance(obj, (pd.Series, np.ndarray)):
        return [_json_safe(v) for v in list(obj)]
    if isinstance(obj, pd.DataFrame):
        return _df_records(obj)
    try:
        return str(obj)
    except Exception:
        return None


def _df_records(df, columns=None, max_rows=None):
    """DataFrame -> sanitized list of row dicts (optional column subset,
    optional top-N). Never raises: empty/None -> []."""
    if df is None:
        return []
    if not isinstance(df, pd.DataFrame):
        return _json_safe(df)
    if df.empty:
        return []
    d = df
    if columns:
        d = d[[c for c in columns if c in d.columns]]
    if max_rows is not None and len(d) > max_rows:
        d = d.head(max_rows)
    return _json_safe(d.to_dict("records"))


def _open_market_trades_records(tx, max_rows: int = 25) -> List[Dict[str, Any]]:
    """Open-market (P/S) trades for the JSON insider view: last 24 months,
    newest transaction first.

    Selection (2026-11-24): discretionary trades are chosen first, ranked by
    dollar value, and only then filled with 10b5-1 / mechanical-exercise rows.
    Previously a date-only sort let a string of tiny recent 10b5-1 sales fill
    the 25-row cap and push a larger discretionary sale out of the view. The
    emitted rows are still newest-first.

    P0.3 (2026-11-23): the list is date-windowed to 730 days; it is not
    value-sorted over the full fetched frame. Rows with no usable transaction
    date fall back to filing-date order; an unusable date column never raises.
    """
    if tx is None or tx.empty or "tx_code" not in tx.columns:
        return []
    om = tx[tx["tx_code"].isin(["P", "S"])]
    if om.empty:
        return []
    try:
        if "transaction_date" in om.columns:
            cutoff = pd.Timestamp.now() - pd.Timedelta(days=730)
            om = om[om["transaction_date"] >= cutoff]
            om = om.sort_values("transaction_date", ascending=False,
                                kind="stable")
        elif "filing_date" in om.columns:
            om = om.sort_values("filing_date", ascending=False, kind="stable")
    except Exception:
        pass  # unusable dates: keep frame order rather than fail the report
    if om.empty:
        return []

    _b51 = (om["is_10b5_1"].fillna(False).astype(bool)
            if "is_10b5_1" in om.columns
            else pd.Series(False, index=om.index))
    _mech = (om["is_exercise_sell_pair"].fillna(False).astype(bool)
             if "is_exercise_sell_pair" in om.columns
             else pd.Series(False, index=om.index))
    discretionary = om[~(_b51 | _mech)]
    other = om[_b51 | _mech]

    def _rank_by_value(frame):
        if frame.empty or "value" not in frame.columns:
            return frame
        ranked = frame.assign(
            _abs_value=pd.to_numeric(frame["value"], errors="coerce").abs())
        sort_cols = (["_abs_value", "transaction_date"]
                     if "transaction_date" in ranked.columns else ["_abs_value"])
        return ranked.sort_values(
            sort_cols, ascending=False, kind="stable",
            na_position="last").drop(columns=["_abs_value"])

    selected = _rank_by_value(discretionary).head(max_rows)
    if len(selected) < max_rows:
        fill = other.head(max_rows - len(selected))
        if not fill.empty:
            selected = pd.concat([selected, fill], axis=0)
    if "transaction_date" in selected.columns:
        selected = selected.sort_values(
            "transaction_date", ascending=False, kind="stable")
    return _df_records(
        selected,
        columns=("transaction_date", "filing_date", "owner", "position",
                 "tx_code", "shares", "price", "value", "is_10b5_1"),
        max_rows=max_rows)


def _compute_valuation_multiples(price, market_cap, enterprise_value,
                                 ttm, annual, shares_for_eps,
                                 book_value_per_share, equity_depressed):
    """Deterministic price multiples for valuation_inputs (P2.2, 2026-11-23).

    Flow denominators prefer TTM (``qu.ttm``) and fall back to the latest
    annual value; ``denominator_basis`` records which was used per metric.
    A multiple is null when its numerator/denominator is missing or (for
    P/E, EV/EBITDA, EV/sales, P/B) the denominator is non-positive — a
    negative-earnings P/E is NM, never a negative number. ``null_reasons``
    records why each null is null. P/B is flagged unreliable when the
    equity base is depressed (buyback-shrunk equity makes P/B meaningless).
    Yields (FCF, shareholder) may be negative — that is informative, not NM.
    All inputs are USD; the caller gates on a USD filer with a price.
    """
    def _flow(key):
        v = ttm.get(key)
        return v if v is not None else annual.get(key)

    def _basis(key):
        if ttm.get(key) is not None:
            return "ttm"
        return "annual" if annual.get(key) is not None else None

    out: Dict[str, Any] = {}
    reasons: Dict[str, str] = {}
    basis: Dict[str, Any] = {}

    def _pos_mult(num, den, key, nm_reason):
        if num is None:
            out[key] = None
            reasons[key] = "missing numerator"
        elif den is None:
            out[key] = None
            reasons[key] = "missing denominator"
        elif den <= 0:
            out[key] = None
            reasons[key] = nm_reason
        else:
            out[key] = num / den

    ni = _flow("net_income")
    eps = (ni / shares_for_eps) if (ni is not None and shares_for_eps) else None
    out["eps_ttm"] = eps
    basis["net_income"] = _basis("net_income")
    _pos_mult(price, eps, "pe_ttm", "negative or zero TTM earnings (NM)")

    ebitda = _flow("ebitda")
    basis["ebitda"] = _basis("ebitda")
    _pos_mult(enterprise_value, ebitda, "ev_ebitda_ttm",
              "negative or zero TTM EBITDA (NM)")

    rev = _flow("revenue")
    basis["revenue"] = _basis("revenue")
    _pos_mult(enterprise_value, rev, "ev_sales_ttm",
              "negative or zero TTM revenue (NM)")

    fcf = _flow("free_cash_flow")
    basis["free_cash_flow"] = _basis("free_cash_flow")
    _pos_mult(fcf, market_cap, "fcf_yield_ttm", "non-positive market cap")

    rep, div = _flow("share_repurchases"), _flow("dividends_paid")
    cap_ret = ((rep or 0.0) + (div or 0.0)
               if (rep is not None or div is not None) else None)
    basis["capital_returned"] = _basis("share_repurchases") or _basis("dividends_paid")
    _pos_mult(cap_ret, market_cap, "total_shareholder_yield_ttm",
              "non-positive market cap")

    _pos_mult(price, book_value_per_share, "price_to_book",
              "negative or zero book value (NM)")
    out["price_to_book_reliable"] = (
        (not equity_depressed) if out.get("price_to_book") is not None else None)

    out["denominator_basis"] = basis
    out["null_reasons"] = reasons
    out["methodology"] = ("TTM denominators preferred, latest annual fallback; "
                          "P/E uses TTM net income / diluted shares; EV = market "
                          "cap + net debt (debt + leases - cash - all securities); "
                          "yields = TTM flow / market cap; P/B flagged unreliable "
                          "when equity base is depressed")
    return out


def _series_metrics_json(series):
    """Typed PeriodMetrics series -> {labels, ends, filed_dates, forms,
    metrics}. Arrays are newest-first (series order). Every leaf of every
    period is included — no curation; nulls stay null with their reason.
    """
    labels, ends, filed, forms = [], [], [], []
    for pm in series:
        rec = pm.record
        ends.append(str(rec.period_end))
        labels.append(f"FY{rec.fiscal_year}" if rec.fiscal_year else str(rec.period_end))
        filed.append(rec.filed_date)
        forms.append(rec.form_type)
    names = sorted({n for pm in series for n in pm.m})
    metrics: Dict[str, Any] = {}
    for name in names:
        mvs = [pm.m.get(name) for pm in series]
        unit = next((mv.unit.value for mv in mvs
                     if mv is not None and mv.unit is not None), None)
        entry: Dict[str, Any] = {
            "unit": unit,
            "values": _json_safe([(mv.value if mv is not None else None)
                                  for mv in mvs]),
        }
        reasons = [(mv.null_reason.value
                    if (mv is not None and mv.null_reason is not None) else None)
                   for mv in mvs]
        if any(r is not None for r in reasons):
            entry["null_reasons"] = reasons
        if any(mv is not None and getattr(mv, "is_derived", False) for mv in mvs):
            entry["derived"] = True
        metrics[name] = entry
    return {"labels": labels, "ends": ends, "filed_dates": filed,
            "forms": forms, "metrics": metrics}


def _one_time_json(series):
    """Per-period one-time items + the adjusted (ex-one-time) view.

    Rows exist only for periods with non-zero one_time_items_pretax;
    adjusted_* keys appear only where the core emitted them (material
    years). Raw filed values are never replaced — always side by side.
    """
    out = []
    for pm in series:
        ot = pm.v("one_time_items_pretax")
        if ot is None or ot == 0:
            continue
        row: Dict[str, Any] = {
            "period_end": str(pm.record.period_end),
            "one_time_items_pretax": ot,
        }
        for k in ("impairment_charges", "restructuring_charges",
                  "adjusted_operating_income", "adjusted_ebitda",
                  "adjusted_net_income", "adjusted_net_debt_to_ebitda",
                  "adjusted_interest_coverage", "adjusted_nopat",
                  "adjusted_roic_gross", "normalized_net_income",
                  "normalized_nopat"):
            v = pm.v(k)
            if v is not None:
                row[k] = v
        out.append(row)
    return out or None


