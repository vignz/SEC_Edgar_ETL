"""
fin_json_report.py
==================
Phase 3 (2026-11-23): the structured JSON report builder (schema
fundamentals_v1), split out of fin_report. Machine-generated counterpart of
the markdown render_report: the SAME cached analyzer accessors, gathered
once, emitted as a typed JSON dict. Pure relocation; output unchanged.
"""

from __future__ import annotations

import json as _json
import logging
from datetime import datetime, date as _date_cls
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd

from .fin_report_common import (
    DEFAULT_PEER_SETS, _json_safe, _df_records, _open_market_trades_records,
    _compute_valuation_multiples, _series_metrics_json, _one_time_json,
)
from .fin_metrics import (
    checks_report_block, data_quality_block, summarize_failures,
)
from .fin_signals import DEFAULT_MIN_13F_MANAGERS

logger = logging.getLogger(__name__)


JSON_SCHEMA_NAME = "fundamentals_v1"

_JSON_FIELD_GLOSSARY: Dict[str, str] = {
    "gross_profit": ("revenue minus cost of revenue; constructed when the filer "
                     "reports no gross-profit line — cross-issuer gross-margin "
                     "comparisons ride on cost classification, treat with care"),
    "total_debt": ("sum of debt/borrowing/lease components from the typed chains "
                   "— never total_liabilities (combined Liab+Equity tags are "
                   "excluded)"),
    "net_debt": ("(total_debt + operating_lease_liabilities) - (cash + all "
                 "marketable securities)"),
    "one_time_items_pretax": ("pretax one-time items (impairment, restructuring, "
                              "contingent-consideration and debt-extinguishment "
                              "gains); above 5% of revenue the adjusted_* metrics "
                              "are emitted alongside, never replacing, the raw "
                              "values"),
    "altman_z_score": ("supplementary screen; the zone lives in meta — treat as "
                       "one input, not a verdict"),
    "equity_base_depressed": ("peer-comparison flag for ROE / Debt-to-Equity / "
                              "Equity-Multiplier rows when a company's equity "
                              "base is depressed; flagged rows are masked in peer "
                              "percentiles"),
    "cash_conversion_cycle": "DSO + DIO - DPO on a 365-day basis",
}

# Units that belong to the statements module (module 4); everything else
# (ratio / percent / days / per-share) is a derived-analytics leaf and
# goes to the ratio module (module 5).
_STATEMENT_UNITS = {"USD", "shares"}

def build_json_report(a, peers: Optional[List[str]] = None,
                      include_quarterly: bool = True,
                      years: Optional[int] = None,
                      price: Optional[float] = None,
                      price_as_of: Optional[str] = None,
                      price_source: Optional[str] = None,
                      version_suffix: str = "1") -> Dict[str, Any]:
    """Build the fundamentals_v1 JSON dict for one analyzer.

    Mirrors render_report's gather-once orchestration (same cached
    accessors) but returns structure instead of markdown. Pure addition:
    render_report itself is untouched.

    ``price`` (with ``price_as_of`` / ``price_source``) populates the
    derived market cap / enterprise value in valuation_inputs for USD
    filers; the module itself has no price feed.
    """
    if peers is None or (isinstance(peers, (list, tuple)) and not peers):
        peers = list(DEFAULT_PEER_SETS.get(a._identifier, ()))
    if years is None:
        years = 4

    info = a.get_company_info()
    series = a._get_metrics_series()
    ratios = a.get_ratios()
    growth = a.get_growth_metrics()
    benchmarks = a.get_ratio_benchmarks()
    insider = a.get_insider_summary()
    try:
        insider_tx = a.get_insider_frame()
    except Exception:
        insider_tx = pd.DataFrame()
    try:
        inst_holders = a.get_institutional_holders(limit=50)
    except Exception:
        inst_holders = pd.DataFrame()
    try:
        inst_flow = a.get_institutional_buyers_sellers(quarters=2, limit=100)
    except Exception:
        inst_flow = pd.DataFrame()

    # Derive the reporting currency BEFORE the peer fan-out. compare_peers
    # releases pinned XBRLS graphs at batch boundaries, and reporting_currency
    # reads the target's graph; computing it now caches the string, so the
    # later read is a cache hit instead of a target re-stitch. Output is
    # unchanged.
    rcy = "USD"
    try:
        rcy = a.reporting_currency or "USD"
    except Exception:
        pass

    peer_comp: Optional[pd.DataFrame] = None
    peer_percentiles: Dict[str, Dict[str, Any]] = {}
    peer_low_count = False
    peer_max_count = 0
    if peers:
        try:
            peer_comp = a.compare_peers(peers)
        except Exception as e:
            logger.warning("JSON peer comparison failed: %s", e)
        if peer_comp is not None and not peer_comp.empty:
            try:
                peer_percentiles = a._compute_peer_percentiles(peer_comp)
                peer_max_count = max(
                    (v.get("peer_count", 0) for v in peer_percentiles.values()),
                    default=0)
                if peer_max_count < 5:
                    peer_percentiles = {}
                    peer_low_count = True
            except Exception as e:
                logger.warning("JSON peer percentiles failed: %s", e)

    qu: Optional[Dict[str, Any]] = None
    if include_quarterly:
        try:
            qu = a.get_quarterly_update()
        except Exception as e:
            qu = {"available": False, "reason": str(e)}

    alerts = a.get_alerts(
        ratios=ratios, growth=growth,
        quarterly=qu if (qu and qu.get("available")) else None,
        insider_summary=insider, inst_flow=inst_flow)

    checks = checks_report_block(
        series, entity=a._identifier,
        growth_table=growth.to_dict("records") if not growth.empty else None)
    dq = data_quality_block(series)

    latest = series[0] if series else None
    rec0 = latest.record if latest else None
    fpi = False
    try:
        fpi = bool(a.is_foreign_private_issuer)
    except Exception:
        pass

    cover_shares = None
    cover_src = None
    try:
        cover_shares = a._get_cover_page_shares()
        cover_src = getattr(a, "cover_page_shares_source", None)
    except Exception:
        pass
    adr = None
    try:
        adr = a.get_adr_ratio()
    except Exception:
        pass
    sector = None
    try:
        sector = a.sector_profile()
    except Exception:
        pass
    segments = None
    try:
        segments = a.get_segment_data()
    except Exception:
        pass
    debt_mat = None
    try:
        debt_mat = a.get_debt_maturity()
    except Exception:
        pass
    dilution = None
    try:
        dilution = a.get_potential_dilution()
    except Exception:
        pass
    narrative = None
    try:
        narrative = a.get_narrative_flags()
    except Exception:
        pass

    ann = _series_metrics_json(series[:years]) if series else {
        "labels": [], "ends": [], "filed_dates": [], "forms": [], "metrics": {}}
    stmt_metrics = {k: v for k, v in ann["metrics"].items()
                    if (v.get("unit") or "") in _STATEMENT_UNITS}
    ratio_metrics = {k: v for k, v in ann["metrics"].items()
                     if k not in stmt_metrics}

    # ── insider open-market view (codes P/S feed the signal) ──
    # P0.3: last 24 months, newest transaction first (was value-sorted over
    # the full 4-year frame, surfacing years-old trades as current sentiment).
    om_trades: List[Dict[str, Any]] = _open_market_trades_records(insider_tx)
    window: Dict[str, Any] = {}
    if insider_tx is not None and not insider_tx.empty and "tx_code" in insider_tx.columns:
        _tx = insider_tx
        if "transaction_date" in _tx.columns:
            window = {
                "transactions_in_frame": int(len(_tx)),
                "first_date": _json_safe(_tx["transaction_date"].min()),
                "last_date": _json_safe(_tx["transaction_date"].max()),
            }

    # ── institutional (13F) coverage gate + raw rows ──
    # Phase 2 step 6 (2026-11-22): the canonical signal — anchor-period
    # CIK count on the full panel, universe-relative gate. The SAME
    # computation the markdown gates and sections read (was a name count
    # over the whole 2-quarter flow frame vs a fixed 100).
    _inst_sig: Dict[str, Any] = {}
    try:
        _inst_sig = a.get_institutional_signal() or {}
    except Exception:
        pass
    action_counts: Dict[str, int] = {}
    inst_latest_period = None
    if inst_flow is not None and not inst_flow.empty:
        if "action" in inst_flow.columns:
            action_counts = {str(k): int(v) for k, v in
                            inst_flow["action"].value_counts().items()}
        if "current_period" in inst_flow.columns:
            _per = inst_flow["current_period"].dropna()
            if len(_per):
                inst_latest_period = _json_safe(_per.max())
    if _inst_sig:
        inst_unique = int(_inst_sig.get("managers_found", 0))
        inst_usable = bool(_inst_sig.get("eligible"))
        if _inst_sig.get("latest_calendar_period"):
            inst_latest_period = _inst_sig["latest_calendar_period"]
    else:
        inst_unique = (int(inst_flow["manager_name"].nunique())
                       if inst_flow is not None and not inst_flow.empty
                       and "manager_name" in inst_flow.columns else 0)
        inst_usable = inst_unique >= DEFAULT_MIN_13F_MANAGERS
    # P1.1: NEW/CLOSED are sample-composition artifacts when coverage is
    # insufficient — drop them from the aggregate counts; keep the confirmed
    # both-present changes (INCREASED/DECREASED/UNCHANGED). The directional
    # signal and the "positions closed" alert are gated on the same eligibility.
    if not inst_usable:
        action_counts = {k: v for k, v in action_counts.items()
                         if k not in ("NEW", "CLOSED")}
    # Phase 1 step 4 (2026-11-22): per-quarter fetch attrition (EFTS total
    # vs fetched vs selected, downloads failed, unmatched filings, search
    # failures). Non-zero attrition means the coverage counts above are
    # LOWER bounds — the LLM must not read a thin sample as a thin universe.
    _fetch_diag: Dict[str, Any] = {}
    try:
        _fetch_diag = a.get_13f_fetch_stats() or {}
    except Exception:
        pass
    # Sample-composition disclosure (2026-11-22): when either side of the
    # QoQ comparison is a relevance-ranked top-N sample of the EFTS
    # universe (not a census), NEW/CLOSED include managers who merely
    # fell out of / entered the SAMPLE. Confirmed changes are
    # INCREASED/DECREASED/UNCHANGED for managers in both samples.
    _flow_sampling: Dict[str, Any] = {}
    try:
        _flow_sampling = inst_flow.attrs.get("sfa_13f_flow_sampling") or {}
    except Exception:
        pass
    _sampled_sides = [k for k, v in _flow_sampling.items()
                      if isinstance(v, dict) and v.get("sampled")]
    _flow_caveat = (
        "each compared quarter is a relevance-ranked sample of the EFTS "
        "universe (see fetch_diagnostics), not a full census: NEW/CLOSED "
        "include sample-composition changes, not confirmed entries/exits. "
        "INCREASED/DECREASED/UNCHANGED for managers present in both "
        "quarters' samples are confirmed; treat net flow direction as "
        "lower-confidence."
    ) if _sampled_sides else None
    if not inst_usable:
        _coverage_caveat = (
            "13F coverage is below the representative-sample gate; the "
            "institutional rows and top_holders are a sample of matched "
            "managers in the anchor quarter, not a complete holder census. "
            "Treat direction as context only.")
        _flow_caveat = (f"{_flow_caveat} {_coverage_caveat}".strip()
                        if _flow_caveat else _coverage_caveat)
    # Below the gate, NEW/CLOSED are sample-composition artifacts (the
    # action_counts already drop them). Filter the row list too so the rows
    # never contradict the suppressed counts.
    _managers_df = inst_flow
    if (not inst_usable and inst_flow is not None and not inst_flow.empty
            and "action" in inst_flow.columns):
        _managers_df = inst_flow[
            ~inst_flow["action"].isin(["NEW", "CLOSED"])]
    _anchor_period = _inst_sig.get("anchor_period")
    if _anchor_period is None:
        _anchor_period = inst_latest_period
    institutional: Dict[str, Any] = {
        "usable": inst_usable,
        "unique_managers_found": inst_unique,
        "required_for_representative_sample": DEFAULT_MIN_13F_MANAGERS,
        # Universe-relative gate disclosure (Phase 2 step 5): the anchor
        # quarter's EFTS universe, found/universe ratio, and which rule
        # passed (absolute_floor | census). coverage_quality is a
        # phrase-match proxy, not an exact holder-universe fraction.
        "expected_managers": _inst_sig.get("expected_managers"),
        "coverage_quality": _inst_sig.get("coverage_quality"),
        "gate_basis": _inst_sig.get("gate_basis"),
        "anchor_period": _anchor_period,
        "provisional_periods": _inst_sig.get("provisional_periods") or [],
        "latest_period_covered": inst_latest_period,
        "action_counts": action_counts,
        "fetch_diagnostics": _json_safe(_fetch_diag),
        "flow_sampling": _json_safe(_flow_sampling),
        "flow_caveat": _flow_caveat,
        "managers": _df_records(
            _managers_df,
            columns=("manager_name", "manager_cik", "action", "current_shares",
                     "previous_shares", "shares_change", "current_value",
                     "previous_value", "value_change", "current_period",
                     "previous_period"),
            max_rows=100),
        # Anchor-aligned top holders from the canonical signal (CUSIP-
        # aggregated, dollar-normalized, same quarter the gate counted).
        # Legacy slice-derived rows only when no signal is available.
        "top_holders": (
            _json_safe(_inst_sig.get("top_holders"))
            if _inst_sig.get("top_holders") else
            _df_records(
                inst_holders,
                columns=("manager_name", "manager_cik", "report_period",
                         "shares", "value", "title_of_class", "filing_date"),
                max_rows=20)),
    }

    # ── P0 consistency checks (target + peers) ──
    peer_checks: Dict[str, Any] = {}
    for _t, _fl in (getattr(a, "last_peer_checks", None) or {}).items():
        _sm = (getattr(a, "last_peer_checks_summary", None) or {}).get(_t) or {}
        peer_checks[_t] = {
            "failures": _json_safe(summarize_failures(_fl or [])),
            "skipped_count": len(_sm.get("skipped", []) or []),
        }
    p0_target = {
        "run": checks.get("total", 0),
        "passed": checks.get("passed", 0),
        "failures": _json_safe(summarize_failures(checks.get("failures", []) or [])),
        "skipped_count": len(checks.get("skipped", []) or []),
    }

    # ── null leaves grouped by field ──
    null_by_field: Dict[str, Any] = {}
    for _n in dq.get("nulls", []) or []:
        _f = str(_n.get("field", ""))
        if not _f:
            continue
        _e = null_by_field.setdefault(_f, {"reasons": set(), "periods": []})
        if _n.get("null_reason"):
            _e["reasons"].add(str(_n["null_reason"]))
        _pe = str(_n.get("period_end", "")) if _n.get("period_end") else None
        if _pe and _pe not in _e["periods"]:
            _e["periods"].append(_pe)
    null_by_field = {f: {"reasons": sorted(v["reasons"]), "periods": v["periods"]}
                     for f, v in sorted(null_by_field.items())}

    gaps: List[str] = []
    if segments is None:
        gaps.append("segment note not machine-readable / not extracted")
    if debt_mat is None:
        gaps.append("debt maturity ladder not machine-readable; only lease "
                    "maturities may exist")
    for _f, _e in null_by_field.items():
        if series and len(_e["periods"]) >= len(series) \
                and "NOT_APPLICABLE" not in _e["reasons"]:
            gaps.append(f"{_f}: null in every period "
                        f"({', '.join(_e['reasons'])})")

    # ── mechanically derivable validation flags ──
    vflags: List[Dict[str, Any]] = []
    if not growth.empty and {"Metric", "Previous"}.issubset(growth.columns):
        _prev = pd.to_numeric(growth["Previous"], errors="coerce")
        _neg = [str(_m) for _m, _p in zip(growth["Metric"], _prev)
                if pd.notna(_p) and _p < 0]
        if _neg:
            vflags.append({
                "id": "V-negative-base-yoy", "severity": "medium",
                "field": "modules[0].growth",
                "issue": ("YoY percentage computed on a negative prior base for: "
                           + ", ".join(_neg)
                           + " — the percentage is not meaningful"),
                "llm_guidance": ("read these YoY values as NM (negative base); "
                                 "use the level values instead"),
            })
    if qu and qu.get("prior_base_distorted"):
        vflags.append({
            "id": "V-prior-base-distorted", "severity": "medium",
            "field": "modules[0].latest_quarter",
            "issue": ("the prior-year fiscal-YTD comparison base includes "
                      "material one-time items — current YoY percentages "
                      "measure base distortion, not trajectory"),
            "llm_guidance": ("compare ex-one-time levels (latest_quarter."
                             "prior_base_distorted carries them) instead of YoY %"),
        })
    if rcy != "USD":
        vflags.append({
            "id": "V-currency", "severity": "medium", "field": "reporting_currency",
            "issue": (f"monetary amounts are in {rcy} (the issuer's filing "
                      "currency), not USD"),
            "llm_guidance": ("ratios/margins/growth are currency-agnostic; do "
                             "not compare absolute amounts with USD-reported "
                             "issuers"),
        })
    if peers and peer_comp is not None and not peer_comp.empty and peer_low_count:
        vflags.append({
            "id": "V-peer-percentiles-suppressed", "severity": "low",
            "field": "modules[1].peer_relative_benchmarks",
            "issue": (f"fewer than 5 populated peers (max {peer_max_count}) — "
                      "peer percentiles suppressed"),
            "llm_guidance": ("use the fixed-threshold benchmarks and the raw "
                             "peer rows, not percentiles"),
        })
    if not inst_usable:
        vflags.append({
            "id": "V-13f-coverage", "severity": "medium",
            "field": "modules[2].institutional",
            "issue": (_inst_sig.get("suppressed_reason")
                      or f"only {inst_unique} 13F managers found (below the "
                         f"{DEFAULT_MIN_13F_MANAGERS}-manager coverage gate)"),
            "llm_guidance": ("do not infer institutional accumulation or "
                             "distribution from these rows"),
        })
    # When coverage is below the gate, V-13f-coverage already explains the
    # limitation; emitting V-13f-sampled-flow as well read as a contradiction.
    if inst_usable and _sampled_sides:
        vflags.append({
            "id": "V-13f-sampled-flow", "severity": "medium",
            "field": "modules[2].institutional",
            "issue": ("13F buy/sell flow compares relevance-ranked samples "
                      "of the EFTS universe, not a full census "
                      f"({', '.join(_sampled_sides)} quarter(s) sampled)"),
            "llm_guidance": ("NEW/CLOSED counts include sample-composition "
                             "changes; weight net institutional flow "
                             "direction with reduced confidence and prefer "
                             "INCREASED/DECREASED of managers present in "
                             "both quarters"),
        })
    _ebd_peers = {t: bool(v) for t, v in
                  (getattr(a, "last_peer_equity_depressed", None) or {}).items()
                  if v}
    _ebd_target = bool(latest.v("equity_base_depressed")) if latest else False
    if _ebd_target or _ebd_peers:
        vflags.append({
            "id": "V-equity-base-depressed", "severity": "low",
            "field": "modules[1].equity_base_depressed",
            "issue": ("equity base depressed for: "
                      + ", ".join(([a._identifier] if _ebd_target else [])
                                   + list(_ebd_peers))
                      + " — ROE / Debt-to-Equity / Equity-Multiplier peer rows "
                        "are masked"),
            "llm_guidance": ("skip those peer rows; equity-depressed ROE is "
                             "not a health signal"),
        })
    if latest is not None and latest.m.get("altman_z_score") is not None:
        _az = latest.m["altman_z_score"]
        _zone = str(((_az.meta or {}).get("zone")) or "")
        if _az.value is not None and "distress" in _zone.lower():
            vflags.append({
                "id": "V-altman-zone", "severity": "low",
                "field": "annual_series.metrics.altman_z_score",
                "issue": f"Altman Z'' zone '{_zone}' — supplementary screen only",
                "llm_guidance": ("weigh it with coverage/liquidity/alerts; it is "
                                 "not a verdict"),
            })
    _mat_periods = [str(pm.record.period_end) for pm in series
                    if pm.m.get("adjusted_operating_income") is not None]
    if _mat_periods:
        vflags.append({
            "id": "V-one-time-items", "severity": "medium",
            "field": "modules[0].one_time_items",
            "issue": ("material one-time items in: " + ", ".join(_mat_periods)
                      + " — adjusted_* (ex-one-time) metrics emitted for those "
                        "periods alongside the raw values"),
            "llm_guidance": ("use the side-by-side raw/adjusted view; never "
                             "substitute the adjusted numbers for the filed "
                             "ones"),
        })

    limitations: List[str] = []
    if segments is None:
        limitations.append("no segment data")
    if debt_mat is None:
        limitations.append("no debt maturity ladder")
    if not inst_usable:
        limitations.append("13F coverage insufficient for an institutional "
                           "flow signal")
    if not (qu or {}).get("available"):
        limitations.append("no 10-Q update newer than the annual series")
    if rcy != "USD":
        limitations.append(f"amounts in {rcy} (issuer's filing currency)")
    limitations.append("no market price, valuation or forward estimates in this "
                       "module")

    dil_sh = latest.v("diluted_shares") if latest else None
    # P2.2: prefer the latest 10-Q net debt (current balance sheet) for EV;
    # fall back to the latest annual net debt. Same definition either way:
    # debt + leases - cash - all marketable securities.
    _nd = (qu or {}).get("net_debt")
    if _nd is None:
        _nd = latest.v("net_debt") if latest else None
    valuation: Dict[str, Any] = {
        "price": price,
        "price_as_of": price_as_of,
        "price_source": price_source,
        "shares_outstanding_cover": cover_shares,
        "diluted_shares_weighted_latest_annual": dil_sh,
    }
    if price is not None and cover_shares and rcy == "USD":
        _mcap = float(price) * float(cover_shares)
        valuation["market_cap_derived"] = _mcap
        _ev = (_mcap + float(_nd)) if _nd is not None else None
        if _ev is not None:
            valuation["enterprise_value_derived"] = _ev
        # P2.2: deterministic price multiples (TTM preferred, annual fallback).
        _ttm_map = {r["key"]: r["ttm"] for r in (qu or {}).get("ttm", [])
                    if r.get("ttm") is not None}
        _annual_map = ({k: latest.v(k) for k in
                        ("net_income", "ebitda", "revenue", "free_cash_flow",
                         "share_repurchases", "dividends_paid")}
                       if latest else {})
        _bvps = latest.v("book_value_per_share") if latest else None
        _eqd = bool(latest.v("equity_base_depressed")) if latest else False
        valuation["multiples"] = _compute_valuation_multiples(
            float(price), _mcap, _ev, _ttm_map, _annual_map,
            dil_sh or cover_shares, _bvps, _eqd)
    if price is None:
        valuation["note"] = ("no price feed in this module — pass price= (USD "
                             "filers) to derive market cap / enterprise value "
                             "here")

    now = datetime.now()
    report: Dict[str, Any] = {
        "schema": JSON_SCHEMA_NAME,
        "version": f"{now:%Y-%m-%d}.{version_suffix}",
        "as_of": f"{now:%Y-%m-%d}",
        "generated_utc": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "ticker": info.get("ticker", a._identifier),
        "company": info.get("name"),
        "cik": str(info.get("cik", "") or ""),
        "sic": info.get("sic"),
        "sic_description": info.get("sic_description"),
        "industry": info.get("industry"),
        "reporting_currency": rcy,
        "is_foreign_private_issuer": fpi,
        "fiscal_year_end": info.get("fiscal_year_end"),
        "conventions": {
            "money": (f"absolute amounts in the issuer's reporting currency "
                      f"({rcy}); full precision, NOT converted"),
            "ratios_and_growth": "fractions (0.183 = 18.3%)",
            "series_order": ("annual_series arrays follow periods.annual "
                              "order, newest first"),
            "null": ("value not available; data_quality.null_leaves_by_field "
                     "carries the reason"),
            "outflows_positive": ("costs, capex, share repurchases, dividends "
                                  "stored as positive magnitudes"),
            "tax_sign": ("income_tax_expense: positive = expense, negative = "
                         "benefit"),
        },
        "field_glossary": dict(_JSON_FIELD_GLOSSARY),
        "company_detail": {
            "exchanges": info.get("exchanges"),
            "website": info.get("website"),
            "description": info.get("description"),
            "shares_outstanding_cover": cover_shares,
            "shares_outstanding_cover_source": cover_src,
            "diluted_shares_weighted_latest_annual": dil_sh,
            "adr_ratio": _json_safe(adr),
            "sector_profile": _json_safe(sector),
        },
        "periods": {
            "annual": {
                "form": rec0.form_type if rec0 else None,
                "labels": ann["labels"],
                "ends": ann["ends"],
                "filed_dates": ann["filed_dates"],
            },
            "latest_quarter": ({
                "form": "10-Q",
                "period_end": qu.get("period_end"),
                "months_ytd": qu.get("months_ytd"),
                "newer_than_annual": qu.get("newer_than_annual"),
            } if (qu and qu.get("available")) else None),
            "ttm": ({
                "definition": ("latest annual + current fiscal YTD − prior-year "
                               "same-position YTD"),
                "basis": _json_safe(qu.get("ttm_basis")),
                "ends": qu.get("period_end"),
            } if (qu and qu.get("ttm")) else None),
        },
        "data_quality": {
            "source": ("SEC EDGAR (XBRL 10-K/10-Q statements, Form 4, 13F) via "
                       "typed extraction"),
            "annual_latest": ({
                "form": rec0.form_type, "period_end": rec0.period_end,
                "filed_date": rec0.filed_date,
                "accession_number": rec0.accession_number,
            } if rec0 else None),
            "quarterly_latest": ({
                "form": "10-Q", "period_end": qu.get("period_end"),
                "months_ytd": qu.get("months_ytd"),
            } if (qu and qu.get("available")) else None),
            "p0_consistency_checks": {
                "target": p0_target,
                "peers": peer_checks,
                "note": "the suite runs for the target and every peer in module 5",
            },
            "null_leaves_total": dq.get("null_count", 0),
            "null_leaves_by_field": null_by_field,
            "coverage_gates": {
                # Phase 3 step 8: three states — met (usable TTM signal),
                # no_discretionary_activity (informative absence, NOT a
                # gap), not met (empty/thin window — a real data gap).
                "form4": (
                    "met" if (insider or {}).get("eligible")
                    else "no_discretionary_activity (informative — not a data gap)"
                    if (insider or {}).get("signal") == "NO_DISCRETIONARY_ACTIVITY"
                    else f"not met ({(insider or {}).get('reason', 'no eligible open-market signal')})"),
                "form13f": ("met" if inst_usable else
                            f"NOT met ({_inst_sig.get('suppressed_reason') or f'{inst_unique} managers, {DEFAULT_MIN_13F_MANAGERS} required'})"),
            },
            "extraction_gaps": gaps,
        },
        "valuation_inputs": valuation,
        "modules": [
            {
                "id": 4,
                "method": "10-K / 10-Q financial statements (SEC EDGAR XBRL)",
                "annual_series": {
                    "labels": ann["labels"], "ends": ann["ends"],
                    "filed_dates": ann["filed_dates"], "forms": ann["forms"],
                    "metrics": stmt_metrics,
                },
                "growth": _df_records(growth),
                "latest_quarter": _json_safe(qu),
                "one_time_items": _one_time_json(series),
                "filing_notes": {
                    "segments": _json_safe(segments),
                    "debt_maturity": _json_safe(debt_mat),
                    "potential_dilution": _json_safe(dilution),
                    "narrative_flags": _json_safe(narrative),
                },
                "methodology": ("XBRL facts from SEC EDGAR filings, resolved "
                                "through ordered tag chains with label fallback; "
                                "every value carries unit, provenance and null "
                                "reason; the TTM span and the standalone quarter "
                                "are derived by consecutive-10-Q differencing"),
            },
            {
                "id": 5,
                "method": ("ratio analysis (profitability, liquidity, solvency, "
                           "cash flow, returns)"),
                "annual_series": {
                    "labels": ann["labels"], "ends": ann["ends"],
                    "metrics": ratio_metrics,
                },
                "ratios_latest_annual": _df_records(ratios),
                "ratio_benchmarks_fixed_thresholds": _df_records(benchmarks),
                "peer_relative_benchmarks": (
                    {"percentiles": _json_safe(peer_percentiles),
                     "max_peer_count": peer_max_count,
                     "suppressed_low_peer_count": peer_low_count}
                    if peers else None),
                "peer_comparison": (
                    {"companies": peers, "rows": _df_records(peer_comp)}
                    if (peer_comp is not None and not peer_comp.empty) else None),
                "equity_base_depressed": {
                    "target": _ebd_target,
                    "peers": _ebd_peers,
                },
                "ttm_ratios": _json_safe((qu or {}).get("ttm_ratios")),
                "methodology": ("ratios computed from the typed series; "
                                "margins/returns stored as fractions; returns use "
                                "average balances where a prior period exists; "
                                "peer percentiles suppressed below 5 populated "
                                "peers"),
            },
            {
                "id": 6,
                "method": "insider (Form 4) and institutional (13F) activity",
                "insider": {
                    "summary": _json_safe(insider),
                    "window": window,
                    "open_market_trades": om_trades,
                    "open_market_trades_scope": "last 24 months, newest first (max 25)",
                },
                "institutional": institutional,
                "methodology": ("SEC Form 4 and 13F filings; the open-market "
                                "signal counts transaction codes P and S only "
                                "(grants/exercises/withholding reported "
                                "separately). The Form 4 headline is the rolling "
                                "8-calendar-quarter (24-month) window; trailing_4q "
                                "is a 4-quarter sub-metric and full_window is the "
                                "longer context. NO_DISCRETIONARY_ACTIVITY "
                                "is an informative absence (compensation/10b5-1 "
                                "only, or no recent discretionary trades), NOT a "
                                "data gap; INSUFFICIENT_DATA is a real gap. "
                                "13F flow is coverage-gated"),
            },
        ],
        "alerts": _json_safe(alerts),
        "validation_flags": vflags,
        "common_limitations": limitations,
    }
    return _json_safe(report)


def render_json_text(a, **kwargs) -> str:
    """build_json_report(...) as an indented JSON string."""
    return _json.dumps(build_json_report(a, **kwargs), indent=2,
                       ensure_ascii=False, default=str)

