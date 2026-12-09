"""
fin_report.py
=============
LLM text-report renderer for StockFinancialAnalyzer.

Extracted from StockFinancialAnalyzer.to_llm_text (2026-10-28): the
1,406-line monolithic method became a thin orchestrator
(:func:`render_report`) plus one small render_* function per report
section, with the nested formatting helpers hoisted to module level and
the percent/days/ratio formatting triple unified in
:func:`format_ratio_value`.

Section functions take exactly the inputs they read (computed by the
``a``-analyzer or gathered once by the orchestrator) and append markdown
to a shared ``lines`` list, in the original section order. Rendering is
deterministic: no fetching happens here except through the analyzer's
cached accessors.

Usage
-----
    from tools.Stmt_Analysis import StockFinancialAnalyzer
    print(StockFinancialAnalyzer("AAPL", periods=5).to_llm_text(peers=["MSFT"]))
"""

from __future__ import annotations

import logging
import re
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

import numpy as np
import pandas as pd

from .fin_metrics import (
    IMPAIRMENT_MATERIALITY_REV_RATIO,
    NULL_REASON_DESCRIPTIONS,
    EQUITY_BASE_RATIO_NAMES,
    _to_float,
    checks_report_block,
    data_quality_block,
    series_to_dict,
    summarize_failures,
    validate_filing_metadata,
)
from .fin_signals import (
    DEFAULT_MIN_13F_MANAGERS,
)

# Phase 3: shared helpers + the JSON builder live in their own modules;
# re-exported here so existing importers (analyzer, tests) are unchanged.
from .fin_report_common import (  # noqa: E402,F401
    DEFAULT_PEER_SETS, _json_safe, _df_records, _open_market_trades_records,
    _compute_valuation_multiples, _series_metrics_json, _one_time_json,
)
from .fin_json_report import build_json_report, render_json_text  # noqa: E402,F401

logger = logging.getLogger(__name__)


# ── Metric-specific null reason description overrides ──────────────────
# When a (metric_key, null_reason) pair matches, this text replaces the
# generic NULL_REASON_DESCRIPTIONS entry at every rendering site.
_METRIC_NULL_DESC_OVERRIDES: Dict[Tuple[str, str], str] = {
    ("days_sales_outstanding", "NOT_REPORTED"): "no receivables reported",
    # 2026-10-31 (review #6, items 5/6): these suppressions used to
    # inherit DISTORTED_DENOMINATOR's roic_net 'net invested capital
    # collapsed' message — wrong field, wrong message.
    ("net_debt_to_ebitda", "DISTORTED_DENOMINATOR"): (
        "EBITDA negative or materially distorted by one-time items — "
        "ratio not meaningful; see One-Time Items & Adjusted View"),
    ("fcf_conversion", "NOT_APPLICABLE"): (
        "OCF <= 0 with sign-mismatched or missing FCF — FCF conversion "
        "not meaningful"),
    ("fcf_conversion", "NOT_DERIVABLE"): "operating cash flow unavailable",
    # 2026-10-31 (review #7, point 5): ETR-normalization suppression now
    # emits explicit NOT_APPLICABLE null leaves — point to the real reason
    # instead of the generic 'concept does not apply' text.
    ("normalized_net_income", "NOT_APPLICABLE"): (
        "ETR normalization suppressed — pretax base contains material "
        "one-time items; use the ex-one-time net income rows in "
        "'One-Time Items & Adjusted View'"),
    ("normalized_nopat", "NOT_APPLICABLE"): (
        "ETR normalization suppressed — the EBIT/pretax base contains "
        "material one-time items; see 'One-Time Items & Adjusted View'"),
}
# Display-name-keyed variant for the Financial Ratios section (which
# surfaces ratio display names, not internal metric keys).
_RATIO_NULL_DESC_OVERRIDES: Dict[Tuple[str, str], str] = {
    ("DSO (days)", "NOT_REPORTED"): "no receivables reported",
    # 2026-10-31 (review #6, item 5): ratio-table counterpart of the
    # Extended-Metrics override — DISTORTED_DENOMINATOR's generic text
    # is the roic_net 'net invested capital' message, wrong here.
    ("Net Debt to EBITDA", "DISTORTED_DENOMINATOR"): (
        "EBITDA negative or materially distorted by one-time items — "
        "ratio not meaningful; see One-Time Items & Adjusted View"),
    # 2026-10-31 (review #7, points 3/5): loss-year gates now reach the
    # ratio table (get_ratios passes null_reason) — give the two
    # NOT_APPLICABLE suppressions field-specific text instead of the
    # generic 'market-cap fields' message.
    ("Interest Coverage", "NOT_APPLICABLE"): (
        "operating income < 0 — coverage n/m in a loss year; the solvency "
        "signal lives in the alerts and the ex-one-time coverage in "
        "'One-Time Items & Adjusted View'"),
    ("Operating CF / Net Income", "NOT_APPLICABLE"): (
        "net income <= 0 — OCF/NI n/m in a loss year (negative OCF with a "
        "net loss indicates non-cash charges; see One-Time Items & "
        "Adjusted View when one-time-driven)"),
}

# ═══════════════════════════════════════════════════════════════════════
# Hoisted formatting helpers (were nested inside to_llm_text)
# ═══════════════════════════════════════════════════════════════════════

# Currency magnitude formatting (B/M/K tiers) — used by every USD column.
# '$' immediately before an amount (digit, '-' for negatives, or '(' as in
# '(-$1.2M)'). Used ONLY by the non-USD relabeling pass at the end of
# render_report — USD filers never hit it, so their reports are unchanged.
_CCY_RE = re.compile(r"\$(?=[\d(-])")


def _fmt_usd(val):
    if val is None:
        return "N/A"
    if abs(val) >= 1e9:
        return f"${val/1e9:.2f}B"
    if abs(val) >= 1e6:
        return f"${val/1e6:.2f}M"
    if abs(val) >= 1e3:
        return f"${val/1e3:.1f}K"
    return f"${val:,.2f}"

def _fmt_cell(val):
    try:
        f = _to_float(val)
        if f is not None:
            if abs(f) >= 1e9:
                return f"${f/1e9:.2f}B"
            if abs(f) >= 1e6:
                return f"${f/1e6:.2f}M"
            if abs(f) >= 1e3:
                return f"${f/1e3:.1f}K"
            return f"${f:,.2f}"
        if val is None:
            return "—"
        s = str(val).strip()
        return "—" if s in ("", "nan", "None", "<NA>") else s
    except Exception:
        return "—"

# Statement-cell formatter: currency tiers plus string/None fallbacks.
def _leaf(p, key):
    return (p["fields"].get(key) or {}).get("value")

# Capital-allocation table helpers (pure — take the period dict).
def _pct_of(p, num_key, den_key):
    num, den = _leaf(p, num_key), _leaf(p, den_key)
    if num is None or den in (None, 0):
        return "N/A"
    return f"{num / den * 100:.1f}%"
def _shares_cell(p):
    v = _leaf(p, "diluted_shares")
    return f"{v / 1e9:.2f}B" if v else "N/A"

# Insider % -of-holdings helper.
def _hold_pct(row):
    rem = _to_float(row.get("shares_remaining"))
    sh = _to_float(row.get("shares"))
    if rem is not None and rem > 0 and sh:
        return sh / (sh + rem)
    return None

# Institutional flow helpers (period range / signed value change).
def _period_str(row):
    curr_p = row.get("current_period")
    prev_p = row.get("previous_period")
    parts = []
    if prev_p is not None and not pd.isna(prev_p):
        parts.append(prev_p.strftime("%Y-%m-%d") if hasattr(prev_p, "strftime") else str(prev_p)[:10])
    if curr_p is not None and not pd.isna(curr_p):
        parts.append(curr_p.strftime("%Y-%m-%d") if hasattr(curr_p, "strftime") else str(curr_p)[:10])
    if not parts:
        return ""
    return f" | period: {' → '.join(parts)}"
def _val_str(val_chg):
    if val_chg is None or pd.isna(val_chg) or val_chg == 0:
        return ""
    av = abs(val_chg)
    if val_chg < 0:
        return f" (-${av/1e9:.2f}B)" if av >= 1e9 else (f" (-${av/1e6:.2f}M)" if av >= 1e6 else f" (-${av:,.0f})")
    else:
        return f" (+${av/1e9:.2f}B)" if av >= 1e9 else (f" (+${av/1e6:.2f}M)" if av >= 1e6 else f" (+${av:,.0f})")

def format_ratio_value(val: Any, unit_type: str) -> Optional[str]:
    """Format a ratio/metric value by unit — the ONE shared triple.

    Returns None when the value is None/NaN so callers can render their
    own null-reason text. Percent values are stored as fractions and
    displayed x100; days values are signed; everything else is a plain
    ratio (4dp). Shared by the report's ratio section, its peer-median
    line and StockFinancialAnalyzer.get_peer_relative_benchmarks so the
    three sites can never drift apart.
    """
    if val is None or (isinstance(val, float) and np.isnan(val)):
        return None
    if unit_type == "percent":
        return f"{val * 100:.2f}%"
    if unit_type == "days":
        return f"{val:+.1f} days"
    return f"{val:.4f}"

def render_report(a, peers: Optional[List[str]] = None,
                  include_quarterly: bool = True,
                  years: Optional[int] = None) -> str:
    """
    Render the complete LLM financial-health report for one analyzer.

    Thin orchestrator: gathers every input ONCE (company info, metrics,
    multi-year trend, ratios, growth, insider/institutional data, peer
    comparison, latest 10-Q), then delegates each report section to its
    render_* function in the original order. Alerts receive the
    already-computed inputs (no re-derivation).

    ``a`` is a StockFinancialAnalyzer instance (passed as first argument
    to every section renderer).
    """
    if peers is None or (isinstance(peers, (list, tuple)) and not peers):
        peers = list(DEFAULT_PEER_SETS.get(a._identifier, ()))
    if years is None:
        # Historical default: to_llm_text always rendered a 4-year trend
        # before the years= parameter existed.
        years = 4

    info = a.get_company_info()
    metrics = a.get_key_metrics()
    multi_year = a.get_key_metrics_multi_year(years=years)
    ratios = a.get_ratios()
    growth = a.get_growth_metrics()
    insider = a.get_insider_summary()
    # Insider transactions — ONE normalized frame feeds every insider
    # view below (summary, quarterly breakdown, top transactions,
    # 90-day table) so the views cannot disagree.
    try:
        insider_tx = a.get_insider_frame()
    except Exception:
        insider_tx = pd.DataFrame()

    # Institutional holdings & flow (13F)
    try:
        inst_holders = a.get_institutional_holders(limit=50)
    except Exception:
        inst_holders = pd.DataFrame()
    try:
        inst_flow = a.get_institutional_buyers_sellers(quarters=2, limit=100)
    except Exception:
        inst_flow = pd.DataFrame()
    # ── Peer data, prepared ONCE ──
    # compare_peers fetches every peer's statements (slow), runs the
    # full P0 suite per company and masks failing metric cells. The
    # results feed the header line, the Peer Comparison section and
    # the Data Quality & Governance section; the table is never
    # rebuilt mid-report.
    # Issue #10 (2026-10-27): no peer list supplied — fall back to a
    # business-matched set when one is defined for this issuer;
    # otherwise no peer section (fixed-threshold benchmarks only).
    if peers is None or (isinstance(peers, (list, tuple)) and not peers):
        peers = list(DEFAULT_PEER_SETS.get(a._identifier, ()))

    peer_comp: Optional[pd.DataFrame] = None
    if peers:
        try:
            peer_comp = a.compare_peers(peers)
        except Exception as e:
            logger.warning("Peer comparison failed: %s", e)

    # Peer-relative percentiles: when peer data is available, each ratio
    # is benchmarked against the peer set instead of fixed thresholds.
    # This avoids mis-flagging structural business-model features
    # (e.g. Apple's negative working capital / low current ratio) as
    # "below benchmark" against rules of thumb that assume a different
    # capital structure.
    peer_percentiles: Dict[str, Dict[str, Any]] = {}
    _peer_low_count = False
    _peer_max_count = 0
    if peer_comp is not None and not peer_comp.empty:
        try:
            peer_percentiles = a._compute_peer_percentiles(peer_comp)
            # Issue 5 fix: suppress degenerate percentiles when too few peers
            _peer_max_count = max((v.get("peer_count", 0) for v in peer_percentiles.values()), default=0)
            if _peer_max_count < 5:
                peer_percentiles = {}
                _peer_low_count = True
        except Exception as e:
            logger.warning("Peer percentile computation failed: %s", e)
    # ── As-of label: every annual ratio/metric section is stamped ──
    # Period-mixing fix (2026-10-26): ratios are anchored to the latest
    # ANNUAL period and each header must say so; the quarterly section
    # carries the newer current-dated view.
    _series = a._get_metrics_series()
    _asof = ""
    if _series:
        _rec = _series[0].record
        _fy = f"FY{_rec.fiscal_year}" if _rec.fiscal_year else (
            _rec.form_type or "period")
        _asof = f"({_fy} — as of {_rec.period_end})"
    # ── Latest quarterly update (10-Q companion) ──
    qu: Optional[Dict[str, Any]] = None
    if include_quarterly:
        try:
            qu = a.get_quarterly_update()
        except Exception as e:
            qu = {"available": False, "reason": str(e)}

    # Alerts receive the already-computed inputs (no re-derivation; the
    # quarterly dict is passed only when it carried data — otherwise
    # get_alerts fetches it itself, exactly like the old inline call).
    alerts = a.get_alerts(
        ratios=ratios,
        growth=growth,
        quarterly=qu if (qu and qu.get("available")) else None,
        insider_summary=insider,
        inst_flow=inst_flow,
    )

    # ── Typed series: extended metrics + capital allocation ──
    series = a._get_metrics_series()
    typed = series_to_dict(series) if series else []

    lines: List[str] = []
    render_header(a, lines, checks_report_block, datetime, growth, info, peers)
    render_company_overview(a, lines, _series, info)
    render_sector_profile(a, lines, _fmt_usd, _series, _asof)
    render_key_metrics(a, lines, NULL_REASON_DESCRIPTIONS, _asof, metrics, np)
    render_multi_year_trend(a, lines, _to_float, multi_year, np, years)
    render_ratios(a, lines, NULL_REASON_DESCRIPTIONS, _RATIO_NULL_DESC_OVERRIDES, _asof, _peer_low_count, _peer_max_count, format_ratio_value, peer_percentiles, ratios)
    render_one_time_items(a, lines, _fmt_usd, series)
    render_preferred_stock(a, lines, _fmt_usd, series)
    render_growth(a, lines, _asof, _to_float, growth, np)
    render_quarterly(a, lines, _asof, _fmt_usd, include_quarterly, qu)
    render_extended_metrics(a, lines, NULL_REASON_DESCRIPTIONS, _METRIC_NULL_DESC_OVERRIDES, _fmt_usd, typed)
    render_capital_allocation(a, lines, _fmt_usd, typed)
    render_cash_runway(a, lines, series, typed)
    render_convertible(a, lines)
    render_dilution(a, lines, _fmt_usd)
    render_narrative_flags(a, lines)
    render_filing_notes(a, lines)
    render_tax_quality(a, lines, _fmt_usd, typed)
    render_peer_comparison(a, lines, _to_float, peer_comp, peers)
    render_statements(a, lines, _fmt_cell, _to_float, re)
    render_insider_summary(a, lines, _series, info, insider)
    render_insider_quarterly(a, lines, insider)
    render_insider_top_tx(a, lines, _hold_pct, insider_tx, pd)
    render_recent_insider(a, lines, _to_float, np)
    # Phase 2 step 6 (2026-11-22): ONE canonical 13F coverage/flow signal
    # for every institutional section and gate — computed on the full
    # quarter panel with the EFTS universe, never re-derived per section.
    try:
        _inst_sig = a.get_institutional_signal()
    except Exception as _e:
        logger.warning("Canonical 13F signal unavailable: %s", _e)
        _inst_sig = None
    render_institutional(a, lines, DEFAULT_MIN_13F_MANAGERS, inst_holders, pd, _inst_sig)
    render_institutional_flow(a, lines, DEFAULT_MIN_13F_MANAGERS, _period_str, _val_str, inst_flow, inst_holders, pd, _inst_sig)
    render_data_quality(a, lines, _METRIC_NULL_DESC_OVERRIDES, _inst_sig, checks_report_block, data_quality_block, datetime, growth, insider, inst_holders, peers, series, summarize_failures, validate_filing_metadata)
    render_alerts(a, lines, alerts)
    # ── Reporting-currency relabeling (2026-10-29) ──────────────
    # Amounts are never converted: they stay in the filer's reporting
    # currency. USD filers skip this pass entirely (byte-identical
    # output). Non-USD filers (20-F/40-F, e.g. NVO in DKK) get every
    # '$<amount>' relabeled to the ISO code so the header banner and the
    # amounts agree; ratios are currency-agnostic and untouched.
    _rcy = getattr(a, "reporting_currency", "USD") or "USD"
    if _rcy != "USD":
        _repl = _rcy + " "
        # Sections whose amounts are USD regardless of the filer's
        # reporting currency: SEC Form 4 insider transactions and 13F
        # institutional holdings are filed in USD (NVO's ADRs trade on
        # the NYSE in USD), and convertible notes carry $1,000
        # contractual principal. Relabel every other section; skip from
        # each such '## ' header until the next section header.
        _skip_headers = ("## Insider", "## Institutional", "## Convertible")
        _skip = False
        _out = []
        for _ln in lines:
            if _ln.startswith("## "):
                _skip = _ln.startswith(_skip_headers)
            _out.append(_ln if _skip else _CCY_RE.sub(_repl, _ln))
        return "\n".join(_out)
    return "\n".join(lines)


# ═══════════════════════════════════════════════════════════════════════
# Report sections (one function per section, original order)
# ═══════════════════════════════════════════════════════════════════════

def render_header(a, lines, checks_report_block, datetime, growth, info, peers):
        lines.append(f"# Financial Analysis Report: {info.get('name', a._identifier)}")
        lines.append(f"Generated: {datetime.now().strftime('%Y-%m-%d %H:%M UTC')}")
        # Foreign private issuers (20-F/IFRS) report in their home
        # currency — every monetary value below is in that currency, NOT
        # converted to USD. Ratios, margins and growth rates are currency-
        # agnostic; absolute amounts are not comparable to USD peers.
        try:
            _rcy = a.reporting_currency
        except Exception:
            _rcy = "USD"
        if _rcy != "USD":
            lines.append(f"⚠ REPORTING CURRENCY: {_rcy} — all monetary amounts "
                         f"in this report are in {_rcy} (the issuer's filing "
                         "currency), NOT converted to USD. Ratios/margins/"
                         "growth are unaffected; do not compare absolute "
                         "amounts against USD-reported companies.")
        # Item 2: the header prints the REAL P0 check outcome (computed,
        # not hard-coded) — failures plus skipped-with-reason counts. The
        # counts cover the target AND every peer (CHK14): each peer ran
        # the full suite inside compare_peers above.
        try:
            _hdr_growth = growth
            _hdr_checks = checks_report_block(
                a._get_metrics_series(), entity=a._identifier,
                growth_table=_hdr_growth.to_dict("records") if not _hdr_growth.empty else None)
            _n_fail = len(_hdr_checks["failures"])
            _n_skip = len(_hdr_checks["skipped"])
            _n_co = 1
            if peers:
                for _t, _fl in (getattr(a, "last_peer_checks", None) or {}).items():
                    if _t == a._identifier:
                        continue  # target already counted above
                    _n_co += 1
                    _n_fail += len(_fl)
                    _sm = (getattr(a, "last_peer_checks_summary", None) or {}).get(_t) or {}
                    _n_skip += len(_sm.get("skipped", []))
            lines.append(f"P0 Data-Consistency Checks (target + peers, {_n_co} companies): "
                         f"{_n_fail} failure(s), {_n_skip} skipped — "
                         f"see Data Quality & Governance Signals")
        except Exception:
            pass
        lines.append("")

def render_company_overview(a, lines, _series, info):
        lines.append("## Company Overview")
        lines.append(f"- Name: {info.get('name', 'N/A')}")
        lines.append(f"- Ticker: {info.get('ticker', 'N/A')}")
        lines.append(f"- CIK: {info.get('cik', 'N/A')}")
        lines.append(f"- SIC: {info.get('sic', 'N/A')} - {info.get('sic_description', 'N/A')}")
        lines.append(f"- Industry: {info.get('industry', 'N/A')}")
        # Issue 4 fix: prefer cover-page shares outstanding
        # (dei:EntityCommonStockSharesOutstanding) from the latest filing;
        # fall back to company_info, then to diluted weighted-average shares.
        # Fix #2 (2026-10-29): foreign private issuers (20-F/40-F) mostly do
        # NOT tag dei:EntityCommonStockSharesOutstanding; the analyzer now
        # reads the count from the filing's cover R-file (one row per share
        # class, summed) and records the provenance in
        # cover_page_shares_source, which the renderer reports verbatim.
        shares = a._get_cover_page_shares()
        _shares_source = getattr(
            a, "cover_page_shares_source",
            "cover page (dei:EntityCommonStockSharesOutstanding)")
        if not shares:
            shares = info.get('shares_outstanding')
            _shares_source = "company info"
        if not shares and _series:
            # Last resort: weighted-average diluted shares from XBRL
            _sh = _series[0].v("diluted_shares")
            if _sh:
                shares = int(_sh)
                _shares_source = "weighted-average diluted (fallback)"
        if shares:
            lines.append(f"- Shares Outstanding: {shares:,} [{_shares_source}]")
        else:
            lines.append("- Shares Outstanding: N/A")
        # Show weighted-average diluted shares as a separate field
        if _series:
            _dil = _series[0].v("diluted_shares")
            if _dil:
                lines.append(f"- Diluted Shares (weighted avg, latest annual): {int(_dil):,}")
        # Fix #2 (2026-10-29): ADR context for 20-F/40-F filers — the
        # ADS-to-ordinary ratio from the cover page (NVO: 1 ADS = 1 B
        # share). Weighted-average counts from the statements are
        # ORDINARY shares; per-ADS economics need this ratio.
        try:
            _adr = a.get_adr_ratio()
            if _adr:
                lines.append(f"- ADR Ratio: 1 ADS = {_adr['ratio']} ordinary "
                             f"share(s) [{_adr['source']}]")
        except Exception:
            pass
        lines.append("")

def render_key_metrics(a, lines, NULL_REASON_DESCRIPTIONS, _asof, metrics, np):
        if not metrics.empty:
            lines.append(f"## Key Financial Metrics {_asof}")
            for _, row in metrics.iterrows():
                val = row["Value"]
                unit = row.get("Unit") if "Unit" in metrics.columns else None
                reason = row.get("NullReason") if "NullReason" in metrics.columns else None
                if val is None or (isinstance(val, float) and np.isnan(val)):
                    # No silent nulls (P0.6): every null states its reason + description.
                    rsn = reason or "MISSING_TAG"
                    desc = NULL_REASON_DESCRIPTIONS.get(rsn, rsn)
                    lines.append(f"- {row['Metric']}: null ({rsn} — {desc})")
                elif unit == "shares":
                    # Share counts are NEVER currency-formatted (P0.5).
                    lines.append(f"- {row['Metric']}: {val:,.0f} shares")
                elif unit == "percent":
                    lines.append(f"- {row['Metric']}: {val*100:.1f}%")
                elif isinstance(val, (int, float)):
                    if abs(val) >= 1e9:
                        lines.append(f"- {row['Metric']}: ${val/1e9:.2f}B")
                    elif abs(val) >= 1e6:
                        lines.append(f"- {row['Metric']}: ${val/1e6:.2f}M")
                    elif abs(val) >= 1e3:
                        lines.append(f"- {row['Metric']}: ${val/1e3:.1f}K")
                    else:
                        lines.append(f"- {row['Metric']}: ${val:,.2f}")
                else:
                    lines.append(f"- {row['Metric']}: {val}")
            # 2026-10-31 (review #6, item 3): headline figures above are
            # the RAW filed values — material one-time items must be
            # flagged HERE, at first sight, not only in the Ratios
            # asterisks and the One-Time section further down (SOUN:
            # reported EBITDA $10.9M includes a $163M earnout gain).
            try:
                _pm_km = (a._get_metrics_series() or [None])[0]
                _ot_km = _pm_km.v("one_time_items_pretax") if _pm_km else None
                _rev_km = _pm_km.v("revenue") if _pm_km else None
                if (_pm_km and _ot_km is not None and _ot_km != 0
                        and _rev_km
                        and abs(_ot_km) > 0.05 * _rev_km):
                    _ot_s = (f"${_ot_km/1e9:.2f}B" if abs(_ot_km) >= 1e9
                             else f"${_ot_km/1e6:.1f}M")
                    lines.append(
                        f"⚠ The figures above are reported (raw) values that "
                        f"include material one-time items (net {_ot_s}). See "
                        f"'One-Time Items & Adjusted View' for ex-one-time EBITDA, "
                        f"operating income, net income and margins.")
            except Exception:
                pass
            lines.append("")

        # ── Multi-year metrics trend table ──

def render_multi_year_trend(a, lines, _to_float, multi_year, np, years):
        if not multi_year.empty:
            lines.append(f"## Key Financial Metrics ({years}-Year Trend)")
            # Identify year columns (YYYY-MM-DD) and YoY columns
            year_cols = [c for c in multi_year.columns
                         if c != "Metric" and not c.startswith("YoY " )]
            yoy_cols = [c for c in multi_year.columns if c.startswith("YoY " )]

            if year_cols:
                # Build a markdown table
                header = "| Metric | " + " | ".join(year_cols)
                if yoy_cols:
                    header += " | " + " | ".join(yoy_cols)
                header += " |"
                lines.append(header)
                lines.append("|" + "---|" * (len(year_cols) + len(yoy_cols) + 1))

                for _, row in multi_year.iterrows():
                    cells = [row.get("Metric", "")]
                    for yc in year_cols:
                        val = row.get(yc)
                        if val is not None and not (isinstance(val, float) and np.isnan(val)):
                            if abs(val) >= 1e9:
                                cells.append(f"${val/1e9:.2f}B")
                            elif abs(val) >= 1e6:
                                cells.append(f"${val/1e6:.2f}M")
                            elif abs(val) >= 1e3:
                                cells.append(f"${val/1e3:.1f}K")
                            else:
                                cells.append(f"${val:,.2f}")
                        else:
                            cells.append("N/A")
                    for yc in yoy_cols:
                        val = row.get(yc)
                        if val is not None and not (isinstance(val, float) and np.isnan(val)):
                            # Issue 2.1/2.4: mark YoY as NM (Not Meaningful)
                            # when the base year is near-zero or values cross
                            # zero — the percentage is mathematically correct
                            # but misleading.
                            _j = yoy_cols.index(yc)
                            _cur_v = _to_float(row.get(year_cols[_j])) if _j < len(year_cols) else None
                            _base_v = _to_float(row.get(year_cols[_j + 1])) if _j + 1 < len(year_cols) else None
                            _is_nm = False
                            if _cur_v is not None and _base_v is not None:
                                # Near-zero base: base < 1% of current magnitude
                                if abs(_base_v) < 0.01 * abs(_cur_v) and abs(_cur_v) > 1000:
                                    _is_nm = True
                                # Sign flip: crossing zero
                                if (_base_v > 0) != (_cur_v > 0) and abs(_base_v) > 1000:
                                    _is_nm = True
                                # Negative base (2026-10-30): '-469%' on a loss
                                # base reads as growth language but is a level
                                # change (RIG: loss widened -$512M -> -$2,915M).
                                # NM for ANY negative base, loss-to-loss included;
                                # the raw columns either side carry the levels.
                                if _base_v < 0:
                                    _is_nm = True
                            if _is_nm:
                                cells.append("NM ⚠️")
                            else:
                                cells.append(f"{val:+.1f}%")
                        else:
                            cells.append("N/A")
                    lines.append("| " + " | ".join(str(c) for c in cells) + " |")
            lines.append("")

def render_ratios(a, lines, NULL_REASON_DESCRIPTIONS, _RATIO_NULL_DESC_OVERRIDES, _asof, _peer_low_count, _peer_max_count, format_ratio_value, peer_percentiles, ratios):
        if not ratios.empty:
            lines.append(f"## Financial Ratios {_asof}")
            if peer_percentiles:
                lines.append(
                    "_Benchmarks are peer-relative percentiles (not fixed thresholds). "
                    "\U0001f4ca = neutral direction (context-dependent, no traffic-light "
                    "judgment)._*\n")
            elif _peer_low_count:
                lines.append(
                    f"_Peer percentiles suppressed (only {_peer_max_count} peer(s) with data — "
                    f"minimum 5 required for meaningful ranking). "
                    f"Fixed-threshold benchmarks shown instead. "
                    f"See Peer Comparison table below for raw values._\n")
            # Impairment pointer (2026-10-30 review fix, P1): the raw ratio
            # list renders ABOVE the One-Time Items section; mark each ratio
            # whose inputs carry a material impairment charge with an
            # asterisk + footnote so a sequential LLM reader cannot take the
            # reported ratio at face value. Derived from the adjusted_* keys
            # the impairment deriver emits (never a hardcoded flag), so
            # clean issuers (no adjusted keys) render byte-identical.
            _affected = set()
            try:
                _srs = a._get_metrics_series()
                if _srs:
                    _pm0 = _srs[0]
                    for _rn, _ak in (
                            ("Operating Margin", ("adjusted_operating_income",)),
                            ("EBITDA Margin", ("adjusted_ebitda",)),
                            ("Net Margin", ("adjusted_net_income",)),
                            ("ROA (Return on Assets)", ("adjusted_net_income",)),
                            ("ROE (Return on Equity)", ("adjusted_net_income",)),
                            ("ROIC (Gross)", ("adjusted_roic_gross",))):
                        if any(_pm0.v(_k) is not None for _k in _ak):
                            _affected.add(_rn)
            except Exception:
                _affected = set()
            current_category = ""
            for _, row in ratios.iterrows():
                cat = row.get("Category", "")
                if cat != current_category:
                    lines.append(f"### {cat}")
                    current_category = cat
                val = row.get("Value")
                unit_type = row.get("Unit", "ratio")
                bench = row.get("Benchmark", "")
                ratio_name = row.get("Ratio", "")
                # Display name carries the impairment asterisk; lookups
                # (peer_percentiles) keep the raw ratio name.
                ratio_disp = ratio_name + "*" if ratio_name in _affected else ratio_name
                val_str = format_ratio_value(val, unit_type)
                if val_str is None:
                    _nr = row.get("NullReason")
                    if _nr:
                        _od = _RATIO_NULL_DESC_OVERRIDES.get((ratio_name, _nr))
                        _desc = _od or NULL_REASON_DESCRIPTIONS.get(_nr, _nr)
                        val_str = f"N/A ({_nr} — {_desc})"
                    else:
                        val_str = "N/A"
                # Peer-relative benchmark when available; fixed threshold otherwise
                pinfo = peer_percentiles.get(ratio_name) if peer_percentiles else None
                if pinfo:
                    med_str = format_ratio_value(pinfo["peer_median"], unit_type)
                    lines.append(
                        f"- {ratio_disp}: {val_str} "
                        f"(Peer median: {med_str}, {pinfo['status']})"
                    )
                else:
                    lines.append(f"- {ratio_disp}: {val_str} (Benchmark: {bench})")
            if _affected:
                lines.append(
                    "\\* Distorted by material one-time items (charge or gain) — "
                    "see 'One-Time Items & Adjusted View' below for the "
                    "ex-one-time figures of the marked ratios.")
            lines.append("")

def render_sector_profile(a, lines, _fmt_usd, series, _asof):
        # ── Sector Profile (review #5, 2026-10-31) ──────────────────
        # Archetype-aware analysis: the generic fixed-threshold ratio set
        # mis-fires for banks, REITs, insurers, utilities and MLPs (a
        # bank's 8-12x D/E is deposit funding; a REIT's GAAP net margin is
        # understated by depreciation). Renders ONLY when the SIC-based
        # profile is not 'none' (generic issuers emit no section —
        # byte-identical). Sector-structural ratios render n/m (SECTOR)
        # in the ratios section; this section explains what to use
        # instead and carries the archetype metric packs (bank NIM/loans/
        # deposits, REIT FFO/payout/BVPS, utility regulatory position).
        try:
            sector = a.sector_profile()
        except Exception:
            sector = {"key": None}
        if not sector.get("key") or not series:
            return
        pm = series[0]
        lines.append(f"## Sector Profile — {sector['label']} {_asof}")
        lines.append(
            "The generic fixed-threshold ratios below this section are"
            " calibrated for industrial/corporate issuers. For this issuer's"
            " archetype they are structural artifacts of the business model,"
            " not distress or quality signals — they are masked n/m (SECTOR)"
            " wherever they would mislead.")
        lines.append("")
        lines.append(f"{sector['note']}")
        masked = sorted(sector.get("ratio_suppress") or [])
        if masked:
            lines.append("")
            lines.append("Masked as n/m (SECTOR): " + ", ".join(masked) + ".")
        lines.append("")

        # ── Archetype metric packs (data-driven: rows only when the
        # underlying leaves resolved in this issuer's filing) ──
        rows: List[List[str]] = []
        pack = sector.get("pack")
        if pack == "bank":
            for label, key, fmt in (
                    ("Total interest income", "total_interest_income", _fmt_usd),
                    ("Net interest income", "net_interest_income", _fmt_usd),
                    ("Interest expense (funding cost)", "interest_expense", _fmt_usd),
                    ("Loans and leases receivable", "loans_and_leases_receivable", _fmt_usd),
                    ("Deposits", "deposits", _fmt_usd)):
                v = pm.v(key)
                if v is not None:
                    rows.append([label, fmt(v)])
            nim = pm.v("net_interest_margin")
            if nim is not None:
                rows.append(["Net interest margin (proxy: NII / avg total assets)",
                             f"{nim*100:.2f}%"])
            l2d = pm.v("loans_to_deposits")
            if l2d is not None:
                rows.append(["Loans to deposits", f"{l2d:.2f}x"])
            l2a = pm.v("loans_to_assets")
            if l2a is not None:
                rows.append(["Loans to assets", f"{l2a:.2f}x"])
            rows.append(["(Not extractable from face data — read the filing notes)",
                         "NIM on interest-earning assets, cost of deposits, loan-loss "
                         "provision / NCO ratio, CET1 & regulatory capital ratios"])
        elif pack == "reit":
            ffo_mv = pm.m.get("ffo")
            ffo = pm.v("ffo")
            if ffo is not None:
                approx = bool((ffo_mv.meta or {}).get("approximation")) if ffo_mv else False
                tag = " (approximation: NI + D&A — no FFO tag filed)" if approx else " (as tagged)"
                rows.append(["FFO" + tag, _fmt_usd(ffo)])
            fps = pm.v("ffo_per_share")
            if fps is not None:
                rows.append(["FFO per share", f"${fps:.2f}"])
            fpo = pm.v("ffo_payout")
            if fpo is not None:
                rows.append(["FFO payout (dividends paid / FFO)", f"{fpo*100:.0f}%"])
            bvps = pm.v("book_value_per_share")
            if bvps is not None:
                rows.append(["Book value per share (GAAP)", f"${bvps:.2f}"])
            rows.append(["(Not extractable from face data — read the filing notes)",
                         "same-store NOI, EBITDAre, NAREIT FFO components, occupancy"])
        elif pack == "utility":
            rnp = pm.v("regulatory_net_position")
            if rnp is not None:
                rows.append(["Regulatory net position (FAS 71: reg. assets - reg. liabilities)",
                             _fmt_usd(rnp)])
            rows.append(["(Not extractable from face data — read the filing notes)",
                         "rate base, allowed vs earned ROE per rate case, regulatory lag"])
        # Altman Z'' — supplementary distress screen, every archetype that
        # resolved the inputs (financials lack a classified BS → honest null).
        z = pm.v("altman_z_score")
        if z is not None:
            zmv = pm.m.get("altman_z_score")
            zone = (zmv.meta or {}).get("zone") if (zmv is not None and zmv.meta) else ""
            zone_desc = {"safe": "SAFE zone", "grey": "GREY zone",
                         "distress": "DISTRESS zone"}.get(zone or "", "")
            rows.append([f"Altman Z'' (book variant) — {zone_desc}", f"{z:.2f}"])
        if rows:
            lines.append("| Metric | Value |")
            lines.append("|---|---|")
            for r in rows:
                lines.append("| " + " | ".join(r) + " |")
            lines.append("")


def render_one_time_items(a, lines, _fmt_usd, series):
        # ── One-Time Items & Adjusted View (symmetric) ──────────────
        # fix #1 (2026-10-30): one-time GAINS are bridged out alongside
        # charges. SOUN FY2025: a $163M earnout-reversal GAIN (97% of
        # revenue) inside operating expenses; RIG FY2025: a $3.05B
        # impairment charge. Rendered ONLY when the NET one-time impact
        # (or an impairment alone) was material (> 5% of revenue,
        # IMPAIRMENT_MATERIALITY_REV_RATIO in fin_metrics) in at least
        # one period. Clean issuers (AAPL) emit no section at all —
        # byte-identical regression. Raw values are NEVER replaced: raw
        # and adjusted sit side by side so an LLM can weigh both (the
        # reported figures remain the filed GAAP numbers).
        if not series:
            return

        def _material(p):
            imp, rev = p.v("impairment_charges"), p.v("revenue")
            net = p.v("one_time_items_pretax")
            if rev is None or rev <= 0:
                return False
            if imp is not None and imp > IMPAIRMENT_MATERIALITY_REV_RATIO * rev:
                return True
            return (net is not None
                    and abs(net) > IMPAIRMENT_MATERIALITY_REV_RATIO * rev)

        if not any(_material(p) for p in series):
            return
        lines.append("## One-Time Items & Adjusted View")
        lines.append(
            "One-time items distort reported results in BOTH directions: charges "
            "(impairments, restructuring) depress operating income, EBITDA, margins, "
            "ROIC and interest coverage, while gains (earnout/contingent-consideration "
            "reversals, debt-extinguishment gains) inflate them. Neither affects "
            "operating/free cash flow. Reported figures elsewhere in this report are "
            "as filed; the adjusted rows below bridge the NET one-time impact out so "
            "the underlying picture is visible alongside the reported one — weigh "
            "both.")
        lines.append("")
        cols = [p.record.period_end for p in series]
        lines.append("| Line item | " + " | ".join(cols) + " |")
        lines.append("|" + "---|" * (len(cols) + 1))

        def _usd_row(label, key):
            cells = [label]
            for p in series:
                v = p.v(key)
                # 0 is a filed-but-empty component (SOUN 'Restructuring'
                # row carries 0.0): render as em-dash, not $0
                cells.append(_fmt_usd(v) if v not in (None, 0) else "—")
            lines.append("| " + " | ".join(cells) + " |")

        def _meta_row(label, meta_key):
            """Component stored on one_time_items_pretax.meta (income-
            impact sign: positive = gain)."""
            cells = [label]
            for p in series:
                mv = p.m.get("one_time_items_pretax")
                v = (mv.meta or {}).get(meta_key) if (mv and mv.meta) else None
                cells.append(_fmt_usd(v) if v not in (None, 0) else "—")
            lines.append("| " + " | ".join(cells) + " |")

        def _pct_row(label, key):
            cells = [label]
            for p in series:
                v = p.v(key)
                cells.append(f"{v*100:.1f}%" if v is not None else "—")
            lines.append("| " + " | ".join(cells) + " |")

        _usd_row("Impairment charges", "impairment_charges")
        _usd_row("Restructuring charges", "restructuring_charges")
        _meta_row("Gain/(loss) on earnout / contingent consideration (+ = gain)",
                  "contingent_consideration")
        _usd_row("Gain/(loss) on debt extinguishment (+ = gain)",
                 "gain_loss_debt_extinguishment")
        _usd_row("Net one-time items, pre-tax (+ = net gain)",
                 "one_time_items_pretax")
        _usd_row("Operating income (reported)", "operating_income")
        _usd_row("Operating income (ex-one-time items)", "adjusted_operating_income")
        _pct_row("Operating margin (reported)", "operating_margin")
        _pct_row("Operating margin (ex-one-time items)", "adjusted_operating_margin")
        _usd_row("EBITDA (reported)", "ebitda")
        _usd_row("EBITDA (ex-one-time items)", "adjusted_ebitda")
        _usd_row("Net income (reported)", "net_income")
        _usd_row("Net income (ex-one-time items)", "adjusted_net_income")
        lines.append("")
        latest = series[0]
        _net_l = latest.v("one_time_items_pretax")
        _rev_l = latest.v("revenue")
        if (_net_l is not None and _net_l != 0 and _rev_l
                and abs(_net_l) > IMPAIRMENT_MATERIALITY_REV_RATIO * _rev_l):
            if _net_l > 0:
                lines.append(
                    f"⚠ Reported results for {cols[0]} are INFLATED by net one-time "
                    f"GAINS of {_fmt_usd(_net_l)} ({_net_l/_rev_l:.0%} of revenue) — "
                    f"the ex-one-time rows are the better run-rate baseline.")
            else:
                lines.append(
                    f"⚠ Reported results for {cols[0]} are DEPRESSED by net one-time "
                    f"charges of {_fmt_usd(-_net_l)} ({-_net_l/_rev_l:.0%} of revenue) "
                    f"— treat the ex-one-time rows as an UPPER BOUND baseline only "
                    f"if the items are genuinely non-recurring (see the recurrence "
                    f"note below).")
        # 2026-10-31 (review #6, item 2): ETR-normalized net income is
        # suppressed for periods whose pretax base contains the material
        # one-time items above — tax-rate normalization on that distorted
        # base produced a THIRD, conflicting 'normalized' figure (SOUN:
        # ETR-normalized NI -$9.6M vs ex-one-time NI -$177M, off by
        # $167.5M). Use the ex-one-time net income rows above.
        _etr_sup_years = [p.record.period_end for p in series
                          if p.m.get("etr_normalization_suppressed")]
        if _etr_sup_years:
            lines.append(
                f"⚠ Net Income (normalized) is suppressed for "
                f"{', '.join(_etr_sup_years)}: the pretax base for those years "
                f"contains the material one-time items above, so ETR "
                f"normalization on that base would produce a third, "
                f"conflicting 'normalized' figure. Use the ex-one-time net "
                f"income rows above.")
        _adj_cov = latest.v("adjusted_interest_coverage")
        if _adj_cov is not None:
            lines.append(f"- Interest coverage (ex-one-time items): {_adj_cov:.2f}x "
                         f"— reported coverage is n/m (loss year)")
        _adj_nde = latest.v("adjusted_net_debt_to_ebitda")
        if _adj_nde is not None:
            lines.append(f"- Net debt / adjusted EBITDA: {_adj_nde:.2f}x — "
                         f"reported Net Debt / EBITDA is n/m (EBITDA < 0)")
        _adj_roic = latest.v("adjusted_roic_gross")
        if _adj_roic is not None:
            _raw_roic = latest.v("roic_gross")
            _raw_s = f"{_raw_roic*100:.1f}%" if _raw_roic is not None else "N/A"
            lines.append(f"- ROIC (Gross, ex-one-time items): {_adj_roic*100:.1f}% "
                         f"(reported: {_raw_s})")
        _n_material = sum(1 for p in series if _material(p))
        if _n_material >= 2:
            lines.append(
                f"⚠ One-time items were material in {_n_material} of the last "
                f"{len(series)} years — RECURRING for this issuer. In asset-heavy "
                f"cyclical industries, recurring impairments reflect ongoing "
                f"erosion of asset values, and recurring earnout/contingent-"
                f"consideration swings reflect deal-liability volatility: treat "
                f"ex-one-time figures as an UPPER BOUND on run-rate "
                f"profitability, not a clean baseline.")
        lines.append("")

def render_growth(a, lines, _asof, _to_float, growth, np):
        if not growth.empty:
            lines.append(f"## Growth Metrics {_asof}")
            for _, row in growth.iterrows():
                yoy = row.get("YoY Change (%)")
                if yoy is not None and not (isinstance(yoy, float) and np.isnan(yoy)):
                    # Issue 2.1/2.4: NM when base year near-zero or sign flip
                    _cur = _to_float(row.get("Current"))
                    _prev = _to_float(row.get("Previous"))
                    _is_nm = False
                    if _cur is not None and _prev is not None:
                        if abs(_prev) < 0.01 * abs(_cur) and abs(_cur) > 1000:
                            _is_nm = True
                        if (_prev > 0) != (_cur > 0) and abs(_prev) > 1000:
                            _is_nm = True
                        # Negative base (2026-10-30): NM for any negative
                        # prior — same rule as the trend table.
                        if _prev < 0:
                            _is_nm = True
                    yoy_str = "NM ⚠️" if _is_nm else f"{yoy:.1f}%"
                else:
                    yoy_str = "N/A"
                lines.append(f"- {row['Metric']}: YoY = {yoy_str}")
            lines.append("")

def render_preferred_stock(a, lines, _fmt_usd, series):
        # ── Preferred Stock & EPS to Common (fix #8, 2026-10-30) ──────
        # Preferred dividends reduce income available to COMMON
        # shareholders; the headline derived EPS (NI / diluted shares)
        # overstates earnings-to-common when preferreds are outstanding
        # (SOUN FY2023/FY2024: Series A). Renders ONLY when the series
        # carries preferred items — clean issuers see no section.
        # 2026-10-31 (review #6, item 9): render EVERY period once the
        # section triggers — years with no preferred get an explicit
        # 'none' row instead of silently disappearing (SOUN: the 2025
        # row was absent and read as 'data missing', not 'no preferred
        # outstanding'; $0-by-conversion is a fact, not a gap).
        rows = []
        _any_preferred = False
        for pm in series:
            dv, eq = pm.v("preferred_dividends"), pm.v("preferred_equity")
            _has = (dv is not None and dv != 0) or (eq is not None and eq != 0)
            ni, sh = pm.v("net_income"), pm.v("diluted_shares")
            hl = f"{ni / sh:.2f}" if (ni is not None and sh) else "N/A"
            if _has:
                _any_preferred = True
                rows.append((str(pm.record.period_end), eq, dv, hl,
                             pm.v("eps_common")))
            else:
                rows.append((str(pm.record.period_end), None, None, hl, None))
        if not _any_preferred:
            return
        lines.append("## Preferred Stock & EPS to Common")
        lines.append(
            "(Preferred dividends reduce income available to common "
            "shareholders; EPS-to-common = (Net Income − preferred "
            "dividends) / diluted shares. Preferred equity is outside "
            "common equity — per-share and ROE-to-common math must use "
            "these figures.)")
        lines.append("")
        lines.append("| Period | Preferred Equity | Preferred Dividends | EPS (headline) | EPS to Common |")
        lines.append("|---|---|---|---|---|")
        for pe, eq, dv, hl, ec in rows:
            _pref_cells = (f"{_fmt_usd(eq) if eq else '—'} | "
                           f"{_fmt_usd(dv) if dv else '—'}") if (eq or dv) \
                else "none | none"
            lines.append(
                f"| {pe} | {_pref_cells} | {hl} | "
                f"{('$' + f'{ec:.2f}') if ec is not None else '—'} |")
        # Latest-period explicit statement (review #6, item 9): no
        # preferred in the LATEST year is a fact, not a data gap.
        if not (rows and (rows[0][1] or rows[0][2])):
            lines.append(
                f"No preferred stock outstanding in the latest period "
                f"({rows[0][0] if rows else 'latest'}) — preferred no longer "
                f"affects EPS-to-common; 'none' rows above are years with no "
                f"preferred reported.")
        lines.append("")

def render_quarterly(a, lines, _asof, _fmt_usd, include_quarterly, qu):
        if include_quarterly:
            if qu.get("available") and qu.get("newer_than_annual"):
                pe = qu.get("period_end")
                py = qu.get("prior_year_end")
                lines.append("## Latest Quarterly Update (10-Q)")
                lines.append(
                    f"Form 10-Q for the period ended {pe} — "
                    f"{qu.get('months_ytd')}-month fiscal year-to-date. More recent "
                    f"than the annual (10-K) data above, which ends "
                    f"{qu.get('annual_period_end')}.")
                lines.append("")
                if qu.get("flow"):
                    lines.append("### Fiscal Year-to-Date vs Prior-Year Same Period")
                    lines.append(f"| Metric | FYTD to {pe} | Prior FYTD to {py or 'N/A'} | YoY |")
                    lines.append("|---|---|---|---|")
                    for r in qu["flow"]:
                        yoy = r.get("ytd_yoy")
                        if yoy is not None and (r.get("ytd_prior") or 0) < 0:
                            yoy_s = "NM ⚠️"  # negative base (fix #6, 2026-10-30)
                        elif yoy is not None and r.get("prior_distorted"):
                            yoy_s = f"{yoy:+.1f}% ⚠️"  # prior base one-time distortion
                        elif yoy is not None:
                            yoy_s = f"{yoy:+.1f}%"
                        else:
                            yoy_s = "N/A"
                        lines.append(f"| {r['label']} | {_fmt_usd(r.get('ytd'))} "
                                     f"| {_fmt_usd(r.get('ytd_prior'))} | {yoy_s} |")
                    lines.append("")
                    lines.append(f"### Standalone Quarter Ended {pe}")
                    lines.append("(derived by differencing consecutive 10-Q YTD columns)")
                    lines.append(f"| Metric | Quarter ended {pe} | Prior-year quarter | YoY |")
                    lines.append("|---|---|---|---|")
                    for r in qu["flow"]:
                        qyoy = r.get("quarter_yoy")
                        if qyoy is not None and (r.get("quarter_prior") or 0) < 0:
                            qyoy_s = "NM ⚠️"  # negative base (fix #6, 2026-10-30)
                        elif qyoy is not None and r.get("prior_distorted"):
                            qyoy_s = f"{qyoy:+.1f}% ⚠️"
                        elif qyoy is not None:
                            qyoy_s = f"{qyoy:+.1f}%"
                        else:
                            qyoy_s = "N/A"
                        lines.append(f"| {r['label']} | {_fmt_usd(r.get('quarter'))} "
                                     f"| {_fmt_usd(r.get('quarter_prior'))} | {qyoy_s} |")
                    lines.append("")
                eps = qu.get("eps")
                if eps and eps.get("ytd") is not None:
                    eyoy = eps.get("ytd_yoy")
                    if eyoy is not None and (eps.get("ytd_prior") or 0) < 0:
                        eyoy_s = "NM ⚠️"  # negative base (fix #6, 2026-10-30)
                    elif eyoy is not None and eps.get("prior_distorted"):
                        eyoy_s = f"{eyoy:+.1f}% ⚠️"
                    elif eyoy is not None:
                        eyoy_s = f"{eyoy:+.1f}%"
                    else:
                        eyoy_s = "N/A"
                    lines.append(
                        f"- EPS (diluted, {qu.get('months_ytd')}-month FYTD, derived = "
                        f"Net Income / diluted shares): ${eps['ytd']:.2f} vs "
                        f"${eps['ytd_prior']:.2f} prior-year ({eyoy_s} YoY)")
                # PRIOR_BASE_DISTORTED explanation (fix #6, 2026-10-30;
                # ex-one-time comparison added 2026-11-01, review #8
                # item 3): a positive prior base inflated/depressed by
                # material one-time items makes YoY a distortion
                # artefact, not a trajectory signal (SOUN H1-2025:
                # +$144.7M earnout gain inside prior-FYTD operating
                # income → -231.8% YoY). The annual 'One-Time Items &
                # Adjusted View' section cannot answer the FYTD question
                # (annual periods only), so the ex-one-time comparison
                # the flag prescribes is rendered HERE — as a LEVEL
                # CHANGE, never a percentage: the ex-one-time prior base
                # is often negative (SOUN −$94.69M) and a percentage on
                # a negative base is exactly the NM distortion this
                # framework suppresses everywhere else.
                _pbd = qu.get("prior_base_distorted")
                if _pbd:
                    _imp = (_pbd.get("ni_income_impact")
                            if _pbd.get("ni_income_impact") is not None
                            else _pbd.get("op_income_impact")) or 0.0
                    _dir = ("gains — prior base INFLATED"
                            if _imp > 0 else "charges — prior base DEPRESSED")
                    lines.append(
                        f"- ⚠ PRIOR_BASE_DISTORTED: the prior-year FYTD base "
                        f"included material one-time items (net income "
                        f"impact {_fmt_usd(_imp)}, > 5% of prior FYTD "
                        f"revenue; {_dir}). YoY marked ⚠️ is a base "
                        f"distortion, not a trajectory signal — use the "
                        f"ex-one-time comparison below.")
                    _cur = _pbd.get("current_distorted") or {}

                    def _lvl_change(cur_v, prior_ex):
                        # Level change, never a % (negative/zero ex-bases
                        # make percentages meaningless — see note above).
                        _d = cur_v - prior_ex
                        if _d > 0:
                            return f"+{_fmt_usd(_d)} improvement"
                        if _d < 0:
                            return f"-{_fmt_usd(-_d)} deterioration"
                        return "flat"

                    def _flow_ytd(lbl):
                        for _r in qu.get("flow") or []:
                            if _r.get("label", "").startswith(lbl):
                                return _r.get("ytd")
                        return None

                    if _pbd.get("prior_oi_ex") is not None:
                        _c_oi = (_cur.get("current_oi_ex")
                                 if _cur.get("current_oi_ex") is not None
                                 else _flow_ytd("Operating Income"))
                        if _c_oi is not None:
                            _c_sfx = (" (ex-one-time)"
                                      if _cur.get("current_oi_ex") is not None
                                      else "")
                            lines.append(
                                f"- Prior-year FYTD operating income "
                                f"ex-one-time: {_fmt_usd(_pbd['prior_oi_ex'])} "
                                f"(reported {_fmt_usd(_pbd.get('prior_oi'))}) "
                                f"vs current {_fmt_usd(_c_oi)}{_c_sfx} → "
                                f"YoY ex-one-time: "
                                f"{_lvl_change(_c_oi, _pbd['prior_oi_ex'])}")
                    if _pbd.get("prior_ni_ex") is not None:
                        _c_ni = (_cur.get("current_ni_ex")
                                 if _cur.get("current_ni_ex") is not None
                                 else _flow_ytd("Net Income"))
                        if _c_ni is not None:
                            _c_sfx = (" (ex-one-time)"
                                      if _cur.get("current_ni_ex") is not None
                                      else "")
                            lines.append(
                                f"- Prior-year FYTD net income ex-one-time: "
                                f"{_fmt_usd(_pbd['prior_ni_ex'])} (reported "
                                f"{_fmt_usd(_pbd.get('prior_ni'))}) vs current "
                                f"{_fmt_usd(_c_ni)}{_c_sfx} → YoY ex-one-time: "
                                f"{_lvl_change(_c_ni, _pbd['prior_ni_ex'])} "
                                f"(one-time impact is pretax; NI-level "
                                f"ex-figures are approximate)")
                    if _pbd.get("prior_eps_ex") is not None:
                        _pe = (qu.get("eps") or {}).get("ytd_prior")
                        _c_eps = (_cur.get("current_eps_ex")
                                  if _cur.get("current_eps_ex") is not None
                                  else (qu.get("eps") or {}).get("ytd"))
                        if _c_eps is not None and _pe is not None:
                            _d_eps = _c_eps - _pbd["prior_eps_ex"]
                            lines.append(
                                f"- EPS (derived): prior ex-one-time "
                                f"${_pbd['prior_eps_ex']:.2f} (reported "
                                f"${_pe:.2f}) vs current ${_c_eps:.2f} → "
                                f"{'+' if _d_eps >= 0 else '-'}"
                                f"${abs(_d_eps):.2f}/share "
                                f"{'improvement' if _d_eps >= 0 else 'deterioration'}")
                    if _cur and not any(
                            _pbd.get(_k) is not None
                            for _k in ("prior_oi_ex", "prior_ni_ex",
                                       "prior_eps_ex")):
                        # Current side distorted at a level the prior side
                        # is not — still surface it.
                        lines.append(
                            f"- Current-FYTD base also contains material "
                            f"one-time items (op-level impact "
                            f"{_fmt_usd(_cur.get('op_income_impact'))}, NI-level "
                            f"{_fmt_usd(_cur.get('ni_income_impact'))}).")
                if qu.get("balance"):
                    lines.append("")
                    lines.append(f"### Balance Sheet Snapshot as of {pe}")
                    for b in qu["balance"]:
                        if b.get("kind") == "ratio":
                            body = f"{b['value']:.2f}"
                        else:
                            body = _fmt_usd(b.get("value"))
                        lines.append(f"- {b['label']}: {body}")
                    nc = qu.get("net_debt")
                    if nc is not None:
                        lines.append(f"- Net Debt (debt + leases - cash - all securities): "
                                     f"{_fmt_usd(nc)} [derived]")

                # ── Current Snapshot: TTM flows + latest balance sheet ──
                # One consistent as-of view (2026-10-26 fix): trailing-
                # twelve-month flows combined with the newest balance sheet,
                # so headline ratios are not stale annual values.
                ttm_rows = qu.get("ttm") or []
                ttm_ratios = qu.get("ttm_ratios") or {}
                ttm_basis = qu.get("ttm_basis") or {}
                if ttm_rows or ttm_ratios:
                    lines.append("")
                    lines.append(
                        "### Current Snapshot (TTM + latest balance sheet)")
                    if ttm_basis:
                        lines.append(
                            f"TTM flows = annual period ended "
                            f"{ttm_basis.get('annual_period_end')} + FYTD to "
                            f"{ttm_basis.get('ytd_period_end')} − prior-year "
                            f"FYTD to {ttm_basis.get('prior_ytd_period_end')}. "
                            f"Balance-sheet inputs as of {pe}.")
                    if ttm_rows and (_pbd or {}).get("current_distorted"):
                        # TTM = annual FY + current FYTD − prior FYTD, so
                        # the current-FYTD one-time items pass through
                        # raw — same caution as the YoY above.
                        lines.append(
                            f"⚠ TTM flows inherit the current-FYTD one-time "
                            f"items raw — treat TTM profitability with the "
                            f"same ex-one-time caution as the YoY above.")
                    ttm_map = {r["label"]: r["ttm"] for r in ttm_rows}
                    for _label in ("Revenue", "Gross Profit",
                                   "Operating Income", "Net Income",
                                   "EBITDA", "Free Cash Flow",
                                   "Operating Cash Flow"):
                        _v = ttm_map.get(_label)
                        if _v is not None:
                            lines.append(f"- {_label} (TTM): {_fmt_usd(_v)}")
                    if "roe" in ttm_ratios:
                        lines.append(
                            f"- ROE (TTM net income ÷ equity as of {pe}): "
                            f"{ttm_ratios['roe'] * 100:.1f}% [derived]")
                    if "roa" in ttm_ratios:
                        lines.append(
                            f"- ROA (TTM net income ÷ total assets as of {pe}): "
                            f"{ttm_ratios['roa'] * 100:.1f}% [derived]")
                    if "net_margin" in ttm_ratios:
                        lines.append(
                            f"- Net Profit Margin (TTM): "
                            f"{ttm_ratios['net_margin'] * 100:.1f}% [derived]")
                    if "net_debt_to_ebitda" in ttm_ratios:
                        lines.append(
                            f"- Net Debt / EBITDA (net debt as of {pe} ÷ TTM EBITDA): "
                            f"{ttm_ratios['net_debt_to_ebitda']:.2f} [derived]")
                    _nd_now = qu.get("net_debt")
                    if _nd_now is not None:
                        lines.append(
                            f"- Net Debt (as of {pe}): {_fmt_usd(_nd_now)}")
                    if _asof:
                        lines.append(
                            f"Note: the Key Financial Metrics / Financial "
                            f"Ratios sections are annual {_asof}; this "
                            f"snapshot is the current-dated view.")
                lines.append("")

        # ── Typed series: extended metrics + capital allocation ──

def render_extended_metrics(a, lines, NULL_REASON_DESCRIPTIONS, _METRIC_NULL_DESC_OVERRIDES, _fmt_usd, typed):
        if typed:
            fields = typed[0]["fields"]

            # Metrics that exist only in the typed series (single extraction path)
            EXTENDED = [
                ("ROIC (Gross)", "roic_gross", "percent", "> 15% good"),
                ("ROIC (Net)", "roic_net", "percent", "supplementary; null when distorted"),
                ("NOPAT", "nopat", "usd", ""),
                ("NOPAT (normalized)", "normalized_nopat", "usd", "set when ETR anomalous; used for ROIC"),
                ("EBITDA", "ebitda", "usd", ""),
                ("EBIT", "ebit", "usd", ""),
                ("Impairment Charges", "impairment_charges", "usd",
                 "one-time, non-cash — see One-Time Items & Adjusted View"),
                ("R&D Expense", "research_and_development_expense", "usd", ""),
                ("SG&A Expense", "selling_general_and_admin_expense", "usd", ""),
                ("Share-based Compensation", "share_based_compensation", "usd", ""),
                ("SBC / Revenue", "sbc_to_revenue", "percent",
                 "dilution-funded cost — primary economic cost at software/AI issuers"),
                ("SBC / Opex", "sbc_to_opex", "percent",
                 "SBC ÷ (gross profit − operating income; operating income "
                 "ex-one-time when material; excludes COGS) — share of "
                 "operating spend paid in stock"),
                ("Share Repurchases", "share_repurchases", "usd", ""),
                ("Dividends Paid", "dividends_paid", "usd", ""),
                ("Total Capital Returned", "capital_returned", "usd", ""),
                ("Marketable Securities (non-current)", "marketable_securities_noncurrent", "usd", ""),
                ("Net Debt (debt + leases - cash - all securities)", "net_debt", "usd", ""),
                ("Insurance Reserves (current)", "insurance_reserves_current", "usd", "quasi-debt — not in total_debt; solvency-significant"),
                ("Insurance Reserves (non-current)", "insurance_reserves_noncurrent", "usd", "quasi-debt — not in total_debt; solvency-significant"),
                ("Short-term Borrowings (commercial paper)", "short_term_borrowings", "usd", ""),
                ("Term Debt (current)", "long_term_debt_current", "usd", ""),
                ("Term Debt (non-current)", "long_term_debt_noncurrent", "usd", ""),
                ("DSO (days)", "days_sales_outstanding", "days", ""),
                ("DIO (days)", "days_inventory_outstanding", "days", ""),
                ("DPO (days)", "days_payables_outstanding", "days", ""),
                ("Cash Conversion Cycle (days)", "cash_conversion_cycle", "days", "negative = suppliers finance operations"),
                ("FCF Conversion (FCF / OCF)", "fcf_conversion", "ratio", "> 0.8 good"),
                ("Effective Tax Rate", "effective_tax_rate", "percent", "~15-25% typical"),
                ("Cash Tax Conversion (cash/book)", "cash_tax_conversion", "ratio", "~1.0 normal; >1.5 or <0.5 = timing distortion"),
                ("Cash Taxes Paid", "cash_paid_for_taxes", "usd", ""),
                ("Net Income (normalized)", "normalized_net_income", "usd", "only set when ETR deviates > 5pp from median AND one-time items are immaterial"),
            ]
            lines.append(f"## Extended Metrics (typed series — as of "
                          f"{typed[0]['period']['period_end']})")
            for label, key, kind, bench in EXTENDED:
                leaf = fields.get(key) or {}
                val = leaf.get("value")
                if val is None:
                    rsn = leaf.get('null_reason') or "MISSING_TAG"
                    desc = _METRIC_NULL_DESC_OVERRIDES.get((key, rsn)) or \
                           NULL_REASON_DESCRIPTIONS.get(rsn, rsn)
                    lines.append(f"- {label}: null ({rsn} — {desc})")
                    continue
                if kind == "usd":
                    body = _fmt_usd(val)
                elif kind == "percent":
                    body = f"{val * 100:.1f}%"
                elif kind == "days":
                    body = f"{val:+.1f} days"
                else:
                    body = f"{val:.2f}"
                derived = " [derived]" if leaf.get("is_derived") else ""
                suffix = f" (Benchmark: {bench})" if bench else ""
                lines.append(f"- {label}: {body}{derived}{suffix}")
                # ETR-normalization note for ROIC (Gross)
                if key == "roic_gross" and leaf.get("meta"):
                    _meta = leaf["meta"] or {}
                    if _meta.get("etr_normalized"):
                        _raw = _meta.get("raw_roic")
                        _raw_s = f"{_raw * 100:.1f}%" if _raw is not None else "N/A"
                        _aetr = _meta.get("actual_etr")
                        _metr = _meta.get("median_etr")
                        lines.append(
                            f"  ⚠ ETR-normalized: raw ROIC {_raw_s} (ETR "
                            f"{_aetr * 100:.1f}% normalized to median "
                            f"{_metr * 100:.1f}%) — raw NOPAT > EBIT is "
                            f"economically impossible under a normal tax rate")

            # Quasi-debt solvency note: insurance reserves are not in
            # total_debt but materially affect solvency (Fix: 2026-10-29).
            _ins_curr = (fields.get("insurance_reserves_current") or {}).get("value")
            _ins_non = (fields.get("insurance_reserves_noncurrent") or {}).get("value")
            if _ins_curr is not None or _ins_non is not None:
                _ins_total = (_ins_curr or 0) + (_ins_non or 0)
                _td = (fields.get("total_debt") or {}).get("value") or 0
                _ebitda = (fields.get("ebitda") or {}).get("value")
                lines.append("")
                lines.append(
                    f"⚠ Quasi-debt: insurance reserves "
                    f"{_fmt_usd(_ins_total)} (current {_fmt_usd(_ins_curr)}, "
                    f"non-current {_fmt_usd(_ins_non)}) are NOT included in "
                    f"total_debt ({_fmt_usd(_td)}). For solvency assessment, "
                    f"effective obligations are ~{_fmt_usd(_td + _ins_total)}.")
                if _ebitda and _ebitda > 0:
                    _adj = (_td + _ins_total) / _ebitda
                    lines.append(
                        f"  Adjusted debt/EBITDA including insurance "
                        f"reserves: {_adj:.1f}x (vs reported "
                        f"{_td / _ebitda:.1f}x).")

            # Mezzanine / temporary-equity note (fix #9, 2026-10-30): SPAC
            # redemption common / redeemable preferred outside permanent
            # equity is a STRUCTURAL EXCEPTION, not an accounting
            # inconsistency — CHK05 bridges A = L + E + mezzanine with it.
            _mezz_rows = []
            for p in typed:
                _mz = (p["fields"].get("mezzanine_equity") or {}).get("value")
                if _mz:
                    _mezz_rows.append((str(p["period"].get("period_end", "")), _mz))
            if _mezz_rows:
                lines.append("")
                lines.append(
                    f"⚠ Structural exception: mezzanine (temporary) equity "
                    f"{_fmt_usd(_mezz_rows[0][1])} at {_mezz_rows[0][0]} — "
                    f"SPAC/potential-redemption or redeemable-preferred "
                    f"shares sit OUTSIDE permanent stockholders' equity. "
                    f"Not an accounting inconsistency; the balance-sheet "
                    f"identity is A = L + mezzanine + E.")
                for _pe2, _mz2 in _mezz_rows[1:3]:
                    lines.append(f"  Also {_fmt_usd(_mz2)} at {_pe2}.")

            lines.append("")

def render_capital_allocation(a, lines, _fmt_usd, typed):
        if typed:
            # ── Capital allocation across every period in the series ──
            lines.append("## Capital Allocation (multi-year)")
            period_labels = [str(p["period"].get("period_end", "")) for p in typed]
            lines.append("| Metric | " + " | ".join(period_labels) + " |")
            lines.append("|" + "---|" * (len(period_labels) + 1))

            def _leaf(p, key):
                return (p["fields"].get(key) or {}).get("value")

            def _cap_row(label, fn):
                cells = []
                for p in typed:
                    try:
                        cells.append(fn(p))
                    except Exception:
                        cells.append("N/A")
                lines.append("| " + label + " | " + " | ".join(cells) + " |")

            _cap_row("Share repurchases", lambda p: _fmt_usd(_leaf(p, "share_repurchases")))
            _cap_row("Dividends paid", lambda p: _fmt_usd(_leaf(p, "dividends_paid")))
            _cap_row("Total capital returned", lambda p: _fmt_usd(_leaf(p, "capital_returned")))

            def _pct_of(p, num_key, den_key):
                num, den = _leaf(p, num_key), _leaf(p, den_key)
                if num is None or den in (None, 0):
                    return "N/A"
                return f"{num / den * 100:.1f}%"

            _cap_row("Total returned, % of net income", lambda p: _pct_of(p, "capital_returned", "net_income"))
            _cap_row("Total returned, % of FCF", lambda p: _pct_of(p, "capital_returned", "free_cash_flow"))
            _cap_row("Buybacks, % of FCF", lambda p: _pct_of(p, "share_repurchases", "free_cash_flow"))

            def _shares_cell(p):
                v = _leaf(p, "diluted_shares")
                return f"{v / 1e9:.2f}B" if v else "N/A"

            _cap_row("Diluted shares (weighted avg)", _shares_cell)
            lines.append("")

def render_cash_runway(a, lines, series, typed):
        if typed:
            # ── Cash Runway / Burn Rate (for pre-profitability companies) ──
            _pm0 = series[0] if series else None
            if _pm0 is not None:
                _cash = _pm0.v("cash_and_equivalents")
                _ocf = _pm0.v("operating_cash_flow")
                _fcf = _pm0.v("free_cash_flow")
                _capex = _pm0.v("capital_expenditures")
                # Show runway when the company is burning cash (negative OCF or FCF)
                _burn = None
                _burn_label = ""
                if _fcf is not None and _fcf < 0:
                    _burn = _fcf
                    _burn_label = "Free Cash Flow"
                elif _ocf is not None and _ocf < 0:
                    _burn = _ocf
                    _burn_label = "Operating Cash Flow"
                if _cash is not None and _burn is not None and _burn < 0:
                    _runway_years = abs(_cash) / abs(_burn)
                    _runway_months = _runway_years * 12
                    _vintage = _pm0.record.period_end
                    lines.append(f"## Cash Runway & Burn Rate (as of {_vintage})")
                    if _cash >= 1e6:
                        lines.append(f"- Cash & Equivalents: ${_cash/1e6:.2f}M")
                    else:
                        lines.append(f"- Cash & Equivalents: ${_cash:,.0f}")
                    lines.append(f"- Annual Burn Rate ({_burn_label}): ${abs(_burn)/1e6:.2f}M/yr")
                    if _capex is not None and _capex > 0:
                        lines.append(f"- Capital Expenditures: ${_capex/1e6:.2f}M/yr")
                    if _runway_years >= 1:
                        lines.append(f"- **Cash Runway: {_runway_years:.1f} years ({_runway_months:.0f} months)** at current burn rate")
                    else:
                        lines.append(f"- **Cash Runway: {_runway_months:.0f} months** at current burn rate")
                    if _runway_years < 2:
                        lines.append("- ⚠️ Less than 2 years of cash remaining — may need capital raise")
                    # 2026-10-31 (review #6, item 1): SBC is an additional
                    # ECONOMIC cost the cash figures above exclude by
                    # construction (OCF adds SBC back as non-cash) — the cost
                    # is paid in DILUTION instead. Surface it when material
                    # so the runway is not read as the full economic picture
                    # (SOUN: $80.6M/yr ≈ 45% of the cash burn → effective
                    # economic runway ~1.5y, not 2.5y).
                    _sbc = _pm0.v("share_based_compensation")
                    _rev_rw = _pm0.v("revenue")
                    if (_sbc is not None and _sbc > 0 and _rev_rw
                            and _sbc > 0.05 * _rev_rw):
                        _eburn = abs(_burn) + _sbc
                        _erwy = abs(_cash) / _eburn if _eburn else None
                        lines.append(
                            f"- Share-based Compensation: ${_sbc/1e6:.1f}M/yr "
                            f"({_sbc/_rev_rw:.0%} of revenue) — an additional economic "
                            f"cost paid in DILUTION, excluded from the cash burn "
                            f"above (FCF treats SBC as non-cash by construction)")
                        if _erwy is not None:
                            _erwy_s = (f"{_erwy:.1f} years ({_erwy*12:.0f} months)"
                                       if _erwy >= 1 else f"{_erwy*12:.0f} months")
                            lines.append(
                                f"- ⚠️ Economic burn incl. SBC (cash burn + SBC): "
                                f"${_eburn/1e6:.1f}M/yr → effective economic "
                                f"runway {_erwy_s} — the cash runway above overstates "
                                f"the dilution-inclusive picture")
                    # Cross-reference latest 10-Q burn rate if available
                    try:
                        _qu_run = a.get_quarterly_update()
                        if _qu_run.get("available") and _qu_run.get("newer_than_annual"):
                            for _r in _qu_run.get("flow", []):
                                if _r.get("label") == "Free Cash Flow" and _r.get("ytd") is not None:
                                    _qu_fcf = _r["ytd"]
                                    _qu_months = _qu_run.get("months_ytd", 6)
                                    _qu_annualized = (_qu_fcf / _qu_months) * 12 if _qu_months else None
                                    _qu_pe = _qu_run.get("period_end", "")
                                    if _qu_annualized is not None and _qu_annualized < 0:
                                        # Issue 1 fix: use 10-Q balance-sheet cash +
                                        # securities, NOT the stale annual cash.
                                        _qu_cash = _cash
                                        _qu_cash_lbl = "cash (annual fallback)"
                                        for _b in _qu_run.get("balance", []):
                                            if _b["label"] == "Cash & Equivalents":
                                                _qu_cash = _b["value"]
                                                _qu_cash_lbl = "cash"
                                            if _b["label"] == "Marketable Securities (current)":
                                                _qu_cash += _b["value"]
                                                _qu_cash_lbl = "cash + securities"
                                        _qu_runway = abs(_qu_cash) / abs(_qu_annualized)
                                        _qu_runway_months = _qu_runway * 12
                                        lines.append(f"- Latest 10-Q ({_qu_pe}, {_qu_months}-mo FYTD): "
                                                     f"FCF ${_qu_fcf/1e6:.2f}M → annualized "
                                                     f"${abs(_qu_annualized)/1e6:.2f}M/yr "
                                                     f"→ runway ~{_qu_runway:.1f} years "
                                                     f"({_qu_runway_months:.0f} months, "
                                                     f"{_qu_cash_lbl} ${abs(_qu_cash)/1e6:.1f}M "
                                                     f"as of {_qu_pe})")
                                    break
                    except Exception:
                        pass
                    lines.append("")

def render_convertible(a, lines):

        # ── Convertible Debt Context (Issue 2 fix) ──
        # When the company has convertible notes, enrich the report with
        # face value, conversion price, coupon, maturity, etc. so the LLM
        # can assess dilution risk and debt structure beyond carrying value.
        try:
            conv = a._extract_convertible_note_details()
            if conv:
                lines.append("## Convertible Debt Details")
                # Fix #5 (2026-10-30): convertible facts carry a period. A
                # stale (retired) convert must never read as outstanding
                # debt — the extractor returns stale=True when the filing's
                # convertible facts predate the current balance-sheet date.
                _stale = bool(conv.get("stale"))
                _asof = conv.get("asof")
                _sasof = conv.get("stale_asof")
                if _stale:
                    lines.append(
                        f"⚠ STALE — convertible facts in this filing are last "
                        f"dated {_sasof or 'an earlier period'}, which precedes "
                        f"the current balance-sheet date {_asof or 'of this report'}: "
                        f"the instrument appears RETIRED / absent from the "
                        f"latest balance sheet. Do NOT count it as outstanding "
                        f"debt or potential dilution; the figures below are "
                        f"historical context only.")
                elif _asof:
                    lines.append(f"Facts as of the current balance-sheet date {_asof}.")
                cv = conv.get("carrying_value")
                fv = conv.get("face_value")
                disc = conv.get("unamortized_discount")
                cp = conv.get("conversion_price")
                cr = conv.get("conversion_ratio")
                coupon = conv.get("coupon_rate")
                er = conv.get("effective_rate")
                term_disp = conv.get("term_display")
                fval = conv.get("fair_value")
                proceeds = conv.get("proceeds")
                if cv is not None:
                    lines.append(f"- Carrying Value: ${cv/1e6:.2f}M")
                if fv is not None:
                    lines.append(f"- Face Value: ${fv/1e6:.2f}M")
                if disc is not None:
                    lines.append(f"- Unamortized Discount: ${disc/1e6:.2f}M")
                if cp is not None:
                    lines.append(f"- Conversion Price: ${cp:.4f}/share")
                if cr is not None:
                    # Ratio-basis consistency (2026-10-30 review fix, P4):
                    # RIG's DebtInstrumentConvertibleConversionRatio1 =
                    # 0.2907 is shares per $1 of principal (1 / $3.44
                    # price), NOT per $1,000 — the old fixed label
                    # overstated it 1000x. Derive the basis from the price
                    # whenever both exist.
                    if cp is not None and cp > 0:
                        per_1 = 1.0 / cp
                        if abs(cr - per_1) / per_1 < 0.02:
                            lines.append(f"- Conversion Ratio: {cr:.4f} shares per $1 principal "
                                         f"(= {cr*1000:.1f} shares per $1,000; consistent with the price)")
                        elif abs(cr - per_1 * 1000) / (per_1 * 1000) < 0.02:
                            lines.append(f"- Conversion Ratio: {cr:.2f} shares per $1,000 principal "
                                         f"(consistent with the price)")
                        else:
                            lines.append(f"- Conversion Ratio: {cr:.4f} (unit basis unverified — "
                                         f"inconsistent with the ${cp:.2f} conversion price; verify in the filing)")
                    else:
                        lines.append(f"- Conversion Ratio: {cr:.4f} shares per unit principal "
                                     f"(unit basis unverified — no price to cross-check)")
                if coupon is not None:
                    lines.append(f"- Coupon Rate: {coupon*100:.2f}%")
                if er is not None:
                    lines.append(f"- Effective Interest Rate: {er*100:.2f}%")
                if term_disp:
                    lines.append(f"- Term: {term_disp}")
                if fval is not None:
                    lines.append(f"- Fair Value: ${fval/1e6:.2f}M")
                if proceeds is not None:
                    lines.append(f"- Proceeds from Issuance: ${proceeds/1e6:.2f}M")
                # Dilution context (2026-10-30 review fix, P4): the share
                # base falls back to cover-page shares and then the
                # diluted-shares leaf — company_info shares_outstanding is
                # often None (RIG), which silently dropped this line even
                # though both alternatives are available.
                so = a.get_company_info().get("shares_outstanding")
                _so_basis = "shares outstanding"
                if not so or so <= 0:
                    try:
                        _cov = a._get_cover_page_shares()
                        if _cov and _cov > 0:
                            so = _cov
                            _so_basis = "cover-page shares outstanding"
                    except Exception:
                        pass
                if not so or so <= 0:
                    try:
                        _srd = a._get_metrics_series()
                        if _srd and _srd[0].v("diluted_shares"):
                            so = _srd[0].v("diluted_shares")
                            _so_basis = "diluted shares (weighted average)"
                    except Exception:
                        pass
                shares_if_conv = None
                if fv is not None and not _stale:
                    # (retired converts get no dilution math — fix #5)
                    if cp is not None and cp > 0:
                        shares_if_conv = fv / cp
                    elif cr is not None:
                        shares_if_conv = fv * cr
                        if so and so > 0 and shares_if_conv > so:
                            # ratio fact was per $1,000 principal
                            shares_if_conv = fv * cr / 1000.0
                if shares_if_conv is not None and so and so > 0:
                    dilution_pct = shares_if_conv / so * 100
                    lines.append(f"- Potential Dilution: {shares_if_conv/1e6:.2f}M shares "
                                 f"({dilution_pct:.1f}% of {so/1e6:.1f}M {_so_basis})")
                    if _so_basis != "diluted shares (weighted average)":
                        try:
                            _srd2 = a._get_metrics_series()
                            _dil = _srd2[0].v("diluted_shares") if _srd2 else None
                            if _dil and _dil > 0 and abs(_dil - so) / so > 0.02:
                                _pct2 = shares_if_conv / _dil * 100
                                lines.append(f"- Potential Dilution vs Diluted Base: "
                                             f"{_pct2:.1f}% of {_dil/1e6:.1f}M FY "
                                             f"weighted-average diluted shares")
                        except Exception:
                            pass
                # Discount context
                if fv is not None and cv is not None and fv > cv:
                    discount_amt = fv - cv
                    if disc is not None:
                        lines.append(f"- Note: Face value exceeds carrying value by "
                                     f"${discount_amt/1e6:.2f}M (unamortized discount); "
                                     f"carrying value reflects net of discount.")
                # Magnitude cross-check caveat (fix #5, 2026-10-30)
                _fvn = conv.get("face_vs_debt_note")
                if _fvn:
                    lines.append(f"- ⚠ Verify: {_fvn}")
                lines.append("")
        except Exception as e:
            logger.debug("Convertible debt section failed: %s", e)

def render_dilution(a, lines, _fmt_usd):
        # ── Potential Dilution — All Instruments (fix #7, 2026-10-30) ──
        # One aggregate number: outstanding converts + the warrants /
        # options / RSUs / contingent shares the filer EXCLUDED from
        # diluted EPS as anti-dilutive (for loss-makers that is ALL
        # potentially issuable instruments — diluted EPS above does not
        # contain them). Renders only when something resolves.
        try:
            d = a.get_potential_dilution()
        except Exception:
            d = None
        if not d or not d.get("total_shares"):
            return
        lines.append("## Potential Dilution (All Instruments)")
        lines.append(
            "(Aggregated FLOOR of all potentially issuable shares — "
            "outstanding convertible/exchangeable debt plus warrants, "
            "options, RSUs and contingently issuable shares excluded from "
            "diluted EPS as anti-dilutive. Source: "
            + (d.get("source") or "EPS anti-dilutive note") + ".)")
        lines.append("")
        for c in d.get("components") or []:
            if c.get("shares"):
                lines.append(f"- {c['label']}: {c['shares']/1e6:.2f}M shares")
        _pct = d.get("pct")
        _so = d.get("so")
        _line = (f"- **Fully-diluted (floor): {d['total_shares']/1e6:.2f}M "
                 f"shares")
        if _pct is not None and _so:
            _line += (f" = {_pct:.1f}% of {_so/1e6:.1f}M "
                      f"{d.get('so_basis') or 'shares'}**")
        else:
            _line += "**"
        lines.append(_line)
        _ef = d.get("eps_floor")
        if _ef is not None:
            lines.append(
                f"- Fully-diluted EPS floor: ${_ef:.2f} "
                f"({d.get('eps_floor_basis')})")
        lines.append(
            "- ⚠ Floor basis: no treasury-stock-method offset, no "
            "exercise-proceeds netting, no anti-dilution filtering — this "
            "is a worst-case ceiling on the share count, not a forecast; "
            "several classes may never convert or exercise. For a "
            "loss-maker the floor EPS is LESS negative than diluted EPS "
            "only because the loss spreads over more shares.")
        lines.append("")

def render_narrative_flags(a, lines):
        # ── Going-Concern Flag (fix #10 phase-1, 2026-10-30) ──────────
        # Phase-1 narrative scan of the latest 10-K/10-Q full text;
        # renders ONLY when CURRENT-level doubt is found (conditional
        # risk-factor boilerplate never renders). Covenant/subsequent-
        # events scans are phase 2.
        try:
            nf = a.get_narrative_flags()
        except Exception:
            nf = None
        gc = nf.get("going_concern") if nf else None
        if not gc or gc.get("doubt_level") != "current":
            return
        lines.append("## Going-Concern Flag")
        lines.append(
            f"Latest {gc['form']} (filed {gc['filed']}) contains "
            f"{gc['substantial_doubt_hits']} 'substantial doubt' and "
            f"{gc['going_concern_hits']} 'going concern' mentions with "
            f"current-tense doubt phrasing — the filing raises substantial "
            f"doubt about the company's ability to continue as a going "
            f"concern.")
        if gc.get("alleviated"):
            lines.append(
                "- Mitigation language present: management's plan appears "
                "to ALLEVIATE the doubt — but the filing still discloses "
                "it; liquidity is survival-critical and the plan must be "
                "executed.")
        else:
            lines.append(
                "- No clear mitigation language found — treat continued "
                "operation as at risk; liquidity runway (see Cash Runway), "
                "covenant compliance and subsequent-event disclosures are "
                "survival-critical.")
        if gc.get("snippet"):
            lines.append(f"- Filing excerpt: \"{gc['snippet']}\"")
        lines.append("")

def render_filing_notes(a, lines):
        # ── Note-level detail from the annual filing's rendered R-files ──
        # Scope expansion (2026-10-29): segment/product revenue splits and
        # the contractual debt-maturity schedule live in NOTE tables whose
        # XBRL facts are dimensional — not extractable from the face
        # statements — so they are read from the SEC's rendered R-files
        # (FilingSummary.xml → Rn.htm) instead. Each subsection renders only
        # when its note table is machine-readable.
        # Maturity-gap context (2026-10-30 review fix, P5): when the
        # year-by-year ladder is not machine-readable but the issuer
        # carries debt, surface the gap explicitly instead of staying
        # silent — for a levered issuer the maturity wall is
        # decision-critical.
        _td = None
        try:
            _sr = a._get_metrics_series()
            _td = _sr[0].v("total_debt") if _sr else None
        except Exception:
            pass
        _rcy = getattr(a, "reporting_currency", "USD") or "USD"
        try:
            seg = a.get_segment_data()
        except Exception as e:
            logger.debug("Segment data unavailable: %s", e)
            seg = None
        try:
            mat = a.get_debt_maturity()
        except Exception as e:
            logger.debug("Debt maturity data unavailable: %s", e)
            mat = None
        if not seg and not mat and not _td:
            return
        lines.append("## Segment & Product Detail (annual filing notes)"
                     if (seg or mat) else "## Annual Filing Notes")

        def _amt(v):
            # Reporting-currency amount (no $ sign — relabeled upstream)
            if v is None:
                return "—"
            if abs(v) >= 1e9:
                return f"{v/1e9:.2f}B"
            if abs(v) >= 1e6:
                return f"{v/1e6:.0f}M"
            return f"{v:,.0f}"

        if seg:
            if seg.get("segments"):
                lines.append("")
                lines.append(f"### Operating Segments (FY as of {seg['asof']})")
                lines.append("| Segment | Net sales | Prior year | YoY | "
                             "Operating profit | Operating margin |")
                lines.append("|---|---|---|---|---|---|")
                for s in seg["segments"]:
                    ns, nsp = s.get("net_sales"), s.get("net_sales_prior")
                    yoy = "—" if (ns is None or nsp in (None, 0)) \
                        else f"{(ns/nsp-1)*100:+.1f}%"
                    om = s.get("operating_margin")
                    om_s = "—" if om is None else f"{om:.1f}%"
                    lines.append(f"| {s['name']} | {_amt(ns)} | {_amt(nsp)} | "
                                 f"{yoy} | {_amt(s.get('operating_profit'))} | {om_s} |")
                lines.append("")
                lines.append(f"Amounts in {_rcy} as filed (R-file extraction; "
                             "verify against the filing's segment note).")
        elif mat:
            # Segment data not extracted but the section header was emitted
            # because maturities exist. Flag the gap so the LLM knows the
            # company may have segments that were not machine-readable,
            # not that segments don't exist (Fix: 2026-10-29).
            lines.append("")
            lines.append(
                "- ⚠ Segment data not extracted from filing notes — "
                "material gap for multi-segment companies. Refer to the "
                "segment note in the annual filing for the operating-"
                "segment breakdown (revenue mix, segment-level operating "
                "margin). This is an extraction limitation, not an "
                "indication that the company has no operating segments.")
        if seg and seg.get("products"):
            lines.append("")
            lines.append(f"### Product-level Net Sales (FY as of {seg['asof']})")
            lines.append(f"Top {len(seg['products'])} of "
                         f"{seg['products_total']} product rows:")
            lines.append("| Product | Net sales | Prior year | YoY |")
            lines.append("|---|---|---|---|")
            for r in seg["products"]:
                v, vp = r.get("net_sales"), r.get("net_sales_prior")
                yoy = "—" if (v is None or vp in (None, 0)) \
                    else f"{(v/vp-1)*100:+.1f}%"
                lines.append(f"| {r['name']} | {_amt(v)} | {_amt(vp)} | {yoy} |")
            lines.append("")
        # Phase 4: dimensional-facts segments (single-segment filers like
        # AAPL) carry geographic net sales + concentration flags. Additive.
        if seg and seg.get("geographic"):
            lines.append("")
            lines.append(f"### Geographic Net Sales (FY as of {seg['asof']})")
            lines.append("| Region | Net sales |")
            lines.append("|---|---|")
            for r in seg["geographic"]:
                lines.append(f"| {r['name']} | {_amt(r.get('net_sales'))} |")
            lines.append("")
        if seg and seg.get("concentration"):
            _c = seg["concentration"]
            _flags = []
            if _c.get("services_mix") is not None:
                _flags.append(f"services mix {_c['services_mix']:.1%}")
            if _c.get("iphone_share") is not None:
                _flags.append(f"iPhone share {_c['iphone_share']:.1%}")
            if _c.get("china_share") is not None:
                _flags.append(f"Greater China share {_c['china_share']:.1%}")
            if _flags:
                lines.append("")
                lines.append("Revenue concentration: " + ", ".join(_flags) + ".")
        if seg and seg.get("source") == "xbrl_dimensions":
            lines.append("")
            lines.append("Product/geographic revenue from XBRL dimensional facts "
                         "(ProductOrServiceAxis / StatementGeographicalAxis); "
                         f"amounts in {_rcy} as filed. Single-segment filer — "
                         "segment-level operating income is not disclosed.")
        if mat:
            lines.append("")
            lines.append("### Contractual Maturities (undiscounted cash flows)")
            _asof_line = f"Latest balance-sheet date: {mat['asof']}"
            if mat.get("asof_prior"):
                _asof_line += f" (prior-year comparative: {mat['asof_prior']})"
            lines.append(_asof_line)
            lines.append("| Bucket | Item | Latest | Prior year |")
            lines.append("|---|---|---|---|")
            for r in mat["rows"]:
                lines.append(f"| {r['bucket']} | {r['item']} | "
                             f"{_amt(r.get('v_latest'))} | "
                             f"{_amt(r.get('v_prior'))} |")
            lines.append("")
            lines.append("Contractual undiscounted cash flows as disclosed in "
                         "the borrowings/lease note (carrying values differ). "
                         f"Amounts in {_rcy} as filed (R-file extraction).")
        elif _td:
            lines.append("")
            lines.append("### Contractual Maturities (undiscounted cash flows)")
            lines.append(
                "- ⚠ Debt-maturity ladder not machine-readable from the filing "
                "notes (no year-by-year schedule extracted). For a levered "
                "issuer the maturity wall is decision-critical — refer to the "
                "debt note in the annual filing. This is an extraction "
                "limitation, not an absence of debt.")
        lines.append("")

def render_tax_quality(a, lines, _fmt_usd, typed):
        # ── Tax Quality: ETR bridge, cash vs book taxes, normalized growth ──
        if typed:
            has_etr = any((p["fields"].get("effective_tax_rate") or {}).get("value")
                         is not None for p in typed)
            if has_etr:
                lines.append("## Tax Quality")
                lines.append("")
                lines.append("### Effective Tax Rate Bridge")
                tx_labels = [str(p["period"].get("period_end", "")) for p in typed]
                lines.append("| Metric | " + " | ".join(tx_labels) + " |")
                lines.append("|" + "---|" * (len(tx_labels) + 1))

                def _tx_row(label, key, fmt):
                    cells = []
                    for p in typed:
                        v = (p["fields"].get(key) or {}).get("value")
                        if v is None:
                            cells.append("N/A")
                        elif fmt == "usd":
                            cells.append(_fmt_usd(v))
                        elif fmt == "percent":
                            cells.append(f"{v * 100:.1f}%")
                        elif fmt == "ratio":
                            cells.append(f"{v:.2f}x")
                        else:
                            cells.append(str(v))
                    lines.append(f"| {label} | " + " | ".join(cells) + " |")

                _tx_row("Pretax Income", "pretax_income", "usd")
                _tx_row("Income Tax Expense", "income_tax_expense", "usd")
                _tx_row("Effective Tax Rate", "effective_tax_rate", "percent")
                _tx_row("Cash Taxes Paid", "cash_paid_for_taxes", "usd")
                _tx_row("Cash Tax Conversion", "cash_tax_conversion", "ratio")
                _tx_row("Net Income (reported)", "net_income", "usd")
                _tx_row("Net Income (normalized)", "normalized_net_income", "usd")
                _tx_row("NOPAT (raw)", "nopat", "usd")
                _tx_row("NOPAT (normalized)", "normalized_nopat", "usd")
                lines.append("")

                # ETR anomaly flags
                for p in typed:
                    pe = str(p["period"].get("period_end", ""))
                    norm_leaf = p["fields"].get("normalized_net_income") or {}
                    if norm_leaf.get("value") is not None:
                        meta = norm_leaf.get("meta") or {}
                        actual_etr = meta.get("actual_etr", 0)
                        median_etr = meta.get("median_etr", 0)
                        delta = meta.get("etr_delta_pp", 0)
                        lines.append(
                            f"- ⚠️ ETR anomaly ({pe}): ETR {actual_etr*100:.1f}% vs "
                            f"median {median_etr*100:.1f}% (Δ {delta:+.1f}pp) — "
                            f"normalized NI {_fmt_usd(norm_leaf['value'])}")
                        # ROIC normalization note
                        roic_leaf = p["fields"].get("roic_gross") or {}
                        roic_meta = (roic_leaf.get("meta") or {})
                        if roic_meta.get("etr_normalized"):
                            raw_roic = roic_meta.get("raw_roic")
                            raw_s = f"{raw_roic*100:.1f}%" if raw_roic is not None else "N/A"
                            lines.append(
                                f"  ⚠ ROIC (Gross) also normalized: raw {raw_s} → "
                                f"{roic_leaf['value']*100:.1f}% (NOPAT adjusted "
                                f"from ETR {actual_etr*100:.1f}% to median "
                                f"{median_etr*100:.1f}%)")

                # Cash tax anomaly flags
                for p in typed:
                    pe = str(p["period"].get("period_end", ""))
                    anomaly = (p["fields"].get("cash_tax_anomaly") or {}).get("value")
                    if anomaly is not None:
                        tax = (p["fields"].get("income_tax_expense") or {}).get("value")
                        cash = (p["fields"].get("cash_paid_for_taxes") or {}).get("value")
                        excess = (cash - tax) if (cash and tax) else None
                        excess_str = f" (excess {_fmt_usd(excess)} depresses OCF/FCF)" if excess else ""
                        lines.append(
                            f"- ⚠️ Cash tax anomaly ({pe}): cash conversion "
                            f"{anomaly*100:.0f}% — cash taxes {_fmt_usd(cash)} vs "
                            f"provision {_fmt_usd(tax)}{excess_str}")

                # Normalized vs raw growth comparison (latest vs prior)
                if len(typed) >= 2:
                    raw_ni = [(p["fields"].get("net_income") or {}).get("value")
                              for p in typed]
                    norm_prior = (typed[1]["fields"].get("normalized_net_income")
                                  or {}).get("value")
                    if raw_ni[0] and raw_ni[1] and norm_prior:
                        raw_growth = (raw_ni[0] / raw_ni[1] - 1) * 100
                        norm_growth = (raw_ni[0] / norm_prior - 1) * 100
                        lines.append(
                            f"- Normalized NI growth: {norm_growth:+.1f}% vs "
                            f"reported {raw_growth:+.1f}% — "
                            f"base-year tax distortion {raw_growth - norm_growth:+.1f}pp")

                lines.append("")

def render_peer_comparison(a, lines, _to_float, peer_comp, peers):
        # ── Peer comparison (only when peer tickers are requested) ──
        # peer_comp was prepared ONCE at the top of this method; every cell
        # renders its raw value. A failing P0 invariant is reported in the
        # Data Quality & Governance section only — it never overwrites a
        # metric cell.
        if peers and peer_comp is not None and not peer_comp.empty:
            comp = peer_comp
            lines.append("## Peer Comparison")
            metric_col = "Metric" if "Metric" in comp.columns else None
            val_cols = [c for c in comp.columns if c not in (metric_col, "_unit")]
            # Fix #6 (2026-10-29): equity-based ratio cells mask
            # equity-depressed companies (negative/shrunken book equity —
            # e.g. ABBV) as n/m; their raw values (ROE 15,367%, equity
            # multiplier 4,893x) are capital-structure artifacts, and they
            # are excluded from the peer percentile benchmarks too.
            _dep = getattr(a, "last_peer_equity_depressed", None) or {}
            _equity_rows = EQUITY_BASE_RATIO_NAMES
            _dep_any = any(_dep.get(_c) for _c in val_cols)
            # 2026-10-31 (review #6, item 7): scale-mismatched peers
            # (revenue > 10x or < 1/10x the target — PLTR $4.5B vs SOUN
            # $168M) are a different business at a different scale. Cells
            # stay visible (the revenue row shows the gap); they are
            # excluded from peer-relative percentiles and footnoted here
            # so 'trails peers on every margin' is not read as
            # underperformance vs a comparable.
            _scl = getattr(a, "last_peer_scale_mismatched", None) or {}
            _scl_any = any(_scl.get(_c) for _c in val_cols)
            lines.append("| Metric | " + " | ".join(str(c) for c in val_cols) + " |")
            lines.append("|" + "---|" * (len(val_cols) + 1))
            # Ratio names that are stored as fractions and display as percent
            _percent_metrics = {
                "Gross Margin", "Operating Margin", "Net Margin", "EBITDA Margin",
                "ROA (Return on Assets)", "ROE (Return on Equity)",
                "ROIC (Gross)", "ROIC (Net)", "FCF Margin",
                "effective_tax_rate",
            }
            _share_metrics = {"Diluted Shares", "Basic Shares", "Shares Outstanding",
                              "diluted_shares", "basic_shares", "shares_outstanding"}
            _days_metrics = {"DSO (days)", "DIO (days)", "DPO (days)",
                            "Cash Conversion Cycle (days)"}
            _non_currency_units = {"ratio", "percent", "days", "shares"}
            for _, row in comp.iterrows():
                label = str(row.get(metric_col)) if metric_col else ""
                if label in ("None", "nan", ""):
                    label = "—"
                # Issue 5.4: _unit is "ratio" for ratio rows, nan for raw
                # metric rows.  Treat anything NOT in the non-currency set as
                # currency (so nan → currency, which is correct for raw USD
                # metrics like revenue, gross_profit, etc.).
                _row_unit = str(row.get("_unit", "")).strip().lower()
                _is_currency = _row_unit not in _non_currency_units
                cells = [label]
                for c in val_cols:
                    raw = row.get(c)
                    if isinstance(raw, str) and raw.startswith("n/a (failed"):
                        cells.append(raw)
                        continue
                    if isinstance(raw, str):
                        # Period End is a string date, show as-is
                        cells.append(raw)
                        continue
                    f = _to_float(raw)
                    if _dep.get(c) and label in _equity_rows:
                        # Fix #6: mask equity-depressed peers on equity rows
                        cells.append("n/m (equity-depressed)")
                    elif f is None:
                        cells.append("—")
                    elif label in _percent_metrics:
                        cells.append(f"{f * 100:.2f}%")
                    elif label in _share_metrics:
                        if abs(f) >= 1e9:
                            cells.append(f"{f/1e9:.2f}B shares")
                        elif abs(f) >= 1e6:
                            cells.append(f"{f/1e6:.2f}M shares")
                        else:
                            cells.append(f"{f:,.0f} shares")
                    elif label in _days_metrics:
                        cells.append(f"{f:+.1f} days")
                    elif label.startswith("Period End"):
                        cells.append(str(raw))
                    elif abs(f) >= 1e9:
                        cells.append(f"${f/1e9:.2f}B" if _is_currency else f"{f/1e9:.2f}B")
                    elif abs(f) >= 1e6:
                        cells.append(f"${f/1e6:.2f}M" if _is_currency else f"{f/1e6:.2f}M")
                    elif abs(f) >= 1e3:
                        cells.append(f"${f/1e3:.1f}K" if _is_currency else f"{f:,.2f}")
                    else:
                        cells.append(f"${f:,.2f}" if _is_currency else f"{f:,.2f}")
                lines.append("| " + " | ".join(cells) + " |")
            if _dep_any:
                lines.append("n/m (equity-depressed): book equity is negative "
                             "or shrunken vs net income, so equity-based "
                             "ratios (ROE, D/E, equity multiplier) are "
                             "capital-structure artifacts; those companies "
                             "are excluded from the peer percentile "
                             "benchmarks.")
            if _scl_any:
                _scl_peers = [c for c in val_cols if _scl.get(c)]
                lines.append(
                    f"⚠ scale-mismatched: {', '.join(_scl_peers)} — revenue "
                    f">10x or <1/10x the target company. These are "
                    f"business-model contrasts at a different scale, not "
                    f"performance comparables; they are excluded from the "
                    f"peer-relative percentile benchmarks below.")
            lines.append("")

def render_statements(a, lines, _fmt_cell, _to_float, re):
        for title, getter in (
            ("Income Statement", a.get_income_statement),
            ("Balance Sheet", a.get_balance_sheet),
            ("Cash Flow Statement", a.get_cash_flow),
        ):
            try:
                df = getter(view="standard")
            except Exception:
                df = None
            if df is None or df.empty:
                continue
            # Period columns only: ISO-date-prefixed headers (e.g.
            # "2025-12-31 (FY)"). get_financials() fallback frames carry
            # metadata columns (weight, level, balance, ...) that must not
            # be rendered as periods; keep the legacy blacklist as a
            # fallback for frames whose headers are not ISO dates.
            value_cols = [c for c in df.columns
                          if re.match(r"^\d{4}-\d{2}-\d{2}", str(c))]
            if not value_cols:
                value_cols = [c for c in df.columns
                              if c not in ("label", "concept", "standard_concept", "preferred_sign")]
            if not value_cols:
                continue
            # Issue 5.3: sort balance sheet into standard accounting order
            if title == "Balance Sheet":
                df = a._sort_balance_sheet(df)
            # Cross-year tag-taxonomy artifacts (2026-10-29, generic): a
            # balance-sheet row valued ONLY in the latest period sits on a
            # NEW XBRL concept — a filer retag, not a new line item (NVO
            # FY2025 split its revenue-provision liability into custom
            # nvo_SalesDeductions*Current/Noncurrent tags after years on
            # ifrs-full_CurrentProvisions). A >95% one-year collapse can be
            # the same retag seen from the old concept's side. Neither is a
            # real movement; flag both for footnote verification.
            _tag_flag_rows = set()
            _tag_pairs: List[Tuple[str, str]] = []
            if title == "Balance Sheet" and len(value_cols) > 1:
                _new_rows = []    # (label, latest value) — new XBRL concept
                _old_rows = []    # (label, prior value) — collapsed old concept
                for _, _frow in df.iterrows():
                    _v_new = _to_float(_frow.get(value_cols[0]))
                    _v_old = _to_float(_frow.get(value_cols[1]))
                    _lbl = _frow.get("label", "")
                    if _v_new is not None and all(
                            _to_float(_frow.get(_c)) is None
                            for _c in value_cols[1:]):
                        _tag_flag_rows.add(_lbl)
                        _new_rows.append((_lbl, _v_new))
                    elif (_v_new is not None and _v_old is not None
                          and abs(_v_old) > 0
                          and abs(_v_new) < 0.05 * abs(_v_old)):
                        _tag_flag_rows.add(_lbl)
                        _old_rows.append((_lbl, _v_old))
                # Enhancement #1 (2026-10-29): AUTO-PAIR retag rows — a new
                # XBRL concept whose latest value matches a collapsed old
                # concept's prior value (±10%) is one line item the filer
                # retagged (NVO FY2025: 'Sales deductions and product
                # returns' moved onto nvo_SalesDeductions* tags after years
                # on ifrs-full_CurrentProvisions). The generic tag-change
                # warning self-resolves into a named pair.
                _used_old = set()
                for _nl, _nv in _new_rows:
                    for _oi, (_ol, _ov) in enumerate(_old_rows):
                        if _oi in _used_old or _ov == 0 or _nv == 0:
                            continue
                        if abs(abs(_nv) - abs(_ov)) <= 0.15 * abs(_ov):
                            _tag_pairs.append((_nl, _ol))
                            _used_old.add(_oi)
                            break
            lines.append(f"## Full {title}")
            lines.append("| Line item | " + " | ".join(str(c) for c in value_cols) + " |")
            lines.append("|" + "---|" * (len(value_cols) + 1))
            for _, row in df.iterrows():
                label = str(row.get("label", "") or "—")
                if row.get("label", "") in _tag_flag_rows:
                    label += " ⚠️tag-change"
                # Issue 5.1: sign-normalize cost of sales to positive for
                # display (filers present it as a negative deduction; the
                # typed metric cost_of_revenue is already positive).
                _label_lc = label.lower()
                _is_cost_row = any(k in _label_lc for k in ("cost of sales", "cost of revenue", "cost of goods"))
                # Share-count rows are never currency-formatted (P0.5).
                # Detect by label OR by XBRL concept (e.g. us-gaap_
                # WeightedAverageNumberOfDilutedSharesOutstanding) — URG's
                # 'Basic'/'Diluted' rows carry no 'shares' wording at all
                # (issue #6, 2026-10-27).
                is_share_row = ("shares" in label.lower()
                                or "Shares" in str(row.get("concept", "") or ""))
                cells = [label]
                for c in value_cols:
                    v = row.get(c)
                    if _is_cost_row:
                        f = _to_float(v)
                        if f is not None and f < 0:
                            v = abs(f)  # display as positive magnitude
                    if is_share_row:
                        f = _to_float(v)
                        if f is None:
                            cells.append("—")
                        elif abs(f) >= 1e9:
                            cells.append(f"{f/1e9:.2f}B")
                        else:
                            cells.append(f"{f:,.0f}")
                    else:
                        cells.append(_fmt_cell(v))
                lines.append("| " + " | ".join(cells) + " |")
            if _tag_flag_rows:
                if _tag_pairs:
                    # Enhancement #1: matched by magnitude — explain, don't alarm
                    lines.append("⚠️ Tag-change (auto-paired): the following row "
                                 "pairs match one-for-one by value magnitude — "
                                 "the same line item the filer re-tagged onto a "
                                 "NEW XBRL concept in the latest period, not a "
                                 "real movement:")
                    for _nl, _ol in _tag_pairs:
                        lines.append(f"  • '{_ol}' → '{_nl}' (retag pair)")
                    lines.append("Auto-pairing matches values within ±15% (retags "
                                 "often move with one year of real growth too); "
                                 "verify against the filing footnotes.")
                    _unpaired = sorted(
                        _tag_flag_rows - {_x for _p in _tag_pairs for _x in _p})
                else:
                    _unpaired = sorted(_tag_flag_rows)
                if _unpaired:
                    lines.append("⚠️ Tag-change: rows marked ⚠️tag-change are valued only in "
                                 "the latest period (either a genuinely NEW line item — e.g. "
                                 "a new financing — or a NEW XBRL concept from a filer "
                                 "retag) or collapsed >95% vs the prior year (likely the old "
                                 "side of a retag). Verify year-over-year comparatives "
                                 "against the filing footnotes before reading them as "
                                 "movements.")
            lines.append("")

def render_insider_summary(a, lines, _series, info, insider):
        # ── Insider Activity Summary ──
        # Summary, quarterly table, top transactions and the 90-day table
        # below all derive from ONE normalized frame (get_insider_frame)
        # so the views cannot disagree.
        lines.append("## Insider Activity Summary")
        if getattr(a, "is_foreign_private_issuer", False):
            lines.append(
                "- ⚠️ Foreign private issuer (20-F/40-F filer): insiders report on the "
                "home market, not SEC Form 4 — the EDGAR-filed transactions below are "
                "structurally incomplete and NOT a representative governance signal.")
        if (getattr(a, "reporting_currency", "USD") or "USD") != "USD":
            lines.append(
                "- Note: Form 4 transaction values in this section are in USD as "
                "filed (US exchange trades), not the issuer's reporting currency.")
        lines.append(f"- Total Filings: {insider.get('total_filings', 0)}")
        _fx = insider.get('foreign_issuer_filings_excluded', 0) or 0
        if _fx:
            lines.append(f"- Excluded Filings (subject issuer is a different "
                         f"company the analyzed company holds >10% of — not "
                         f"insider activity here): {_fx}")
        lines.append(f"- Primary Activity: {insider.get('primary_activity', 'N/A')}")
        # Headline scope is the rolling 24-month window; say so and surface
        # the longer full window as explicit context below.
        _ttm_scope = insider.get('ttm_window')
        if _ttm_scope:
            lines.append(f"- Signal scope: rolling 24 months / 8 calendar quarters ({_ttm_scope})")
        lines.append(f"- Net Shares Traded (open-market, discretionary, 24-month): {insider.get('net_shares_traded', 0):,}")
        net_val = insider.get('net_value_traded', 0)
        if net_val and abs(net_val) >= 1e6:
            lines.append(f"- Net Value Traded (open-market, discretionary, 24-month): ${net_val/1e6:.2f}M")
        elif net_val:
            lines.append(f"- Net Value Traded (open-market, discretionary, 24-month): ${net_val:,.0f}")
        lines.append(f"- Total Purchases (open-market, discretionary, 24-month): {insider.get('total_purchases', 0)}")
        lines.append(f"- Total Sales (open-market, discretionary, 24-month): {insider.get('total_sales', 0)}")
        _fw = insider.get('full_window') or {}
        if _fw.get('transactions'):
            _fwns = _fw.get('net_shares', 0) or 0
            _fwv = _fw.get('net_value_usd', 0) or 0
            _fwvs = f"${_fwv/1e6:.2f}M" if abs(_fwv) >= 1e6 else f"${_fwv:,.0f}"
            lines.append(
                f"- Full-window context ({_fw.get('first_transaction_date')} to "
                f"{_fw.get('last_transaction_date')}, {_fw['transactions']} "
                f"discretionary tx): net {_fwns:+,.0f} shares / {_fwvs} — "
                f"context only, NOT the headline signal")

        # Owner-role buckets (2026-10-30 review fix, P2): the aggregate
        # headline mixes management conviction with strategic >10%
        # stake-building — split so each signal can be weighed on its own.
        _buckets = insider.get("owner_buckets") or {}
        _bucket_labels = {
            "management": "Management & Directors (open-market, discretionary)",
            "strategic_10pct": ("Strategic 10% Owners (stake building — "
                                "strategic, not management conviction)"),
            "other": "Other Reporting Owners (unclassified title)",
        }
        for _bk in ("management", "strategic_10pct", "other"):
            _b = _buckets.get(_bk)
            if not _b or not _b.get("transactions"):
                continue
            _bv = _b.get("net_value_usd") or 0.0
            _bvs = f"${_bv/1e6:.2f}M" if abs(_bv) >= 1e6 else f"${_bv:,.0f}"
            lines.append(f"- {_bucket_labels[_bk]}: {_b['transactions']} tx, "
                         f"net {_b['net_shares']:+,.0f} shares ({_bvs})")

        # Cross-owner duplicates (P2): a beneficial owner and each
        # controlled entity file their own Form 4 for the SAME trade —
        # collapsed to one economic transaction in the figures above.
        _xdup = insider.get("cross_owner_duplicates") or []
        if _xdup:
            _xd_owners = sorted({o for d in _xdup for o in d.get("owners", [])})
            lines.append(
                f"- ⚠️ Cross-Owner Duplicate Filings Collapsed: {len(_xdup)} "
                f"identical transaction(s) were reported by multiple related "
                f"reporting owners ({', '.join(_xd_owners[:6])}"
                f"{'…' if len(_xd_owners) > 6 else ''}) and are counted ONCE "
                f"in the net figures above.")

        # 10b5-1 open-market sales — separate bucket, never in the signal
        s10_n = insider.get('sales_10b5_1_count', 0) or 0
        s10_sh = insider.get('shares_sold_10b5_1', 0) or 0
        s10_v = insider.get('value_sold_10b5_1', 0) or 0
        if s10_n:
            s10_v_str = f"${s10_v/1e6:.1f}M" if abs(s10_v) >= 1e6 else f"${s10_v:,.0f}"
            lines.append(f"- 10b5-1 Plan Sales (separate bucket, excluded from signal): "
                         f"{s10_n} sales / {s10_sh:,.0f} shares / {s10_v_str}")

        # Same-day exercise-and-sell pairs — mechanical bucket, never in the
        # signal (issue #9, 2026-10-27): the S leg only converts shares
        # acquired the same day via option exercise (code M).
        mech = insider.get('mechanical_exercise_sell') or {}
        if mech.get('count'):
            m_v = mech.get('value_usd', 0) or 0
            m_v_str = f"${m_v/1e6:.1f}M" if abs(m_v) >= 1e6 else f"${m_v:,.0f}"
            lines.append(f"- Same-Day Exercise-and-Sell Pairs (mechanical, excluded from signal): "
                         f"{mech['count']} sales / {mech['shares']:,.0f} shares / {m_v_str}")

        # 2026-10-31 (review #6, item 10): same-day grant + open-market
        # sell — the insider received equity grants (code A) and sold on
        # the open market the SAME day (dilution-funded selling; SOUN
        # 2026-09-17: CEO/COO/CSO all sold at $6.33 on the day they
        # received large grants). Still counted as discretionary sales
        # above — flagged because the pattern is far more diagnostic
        # than generic open-market selling.
        gsp = insider.get('grant_sell_pairs') or {}
        if gsp.get('count'):
            g_v = gsp.get('value_usd', 0) or 0
            g_v_str = f"${g_v/1e6:.1f}M" if abs(g_v) >= 1e6 else f"${g_v:,.0f}"
            lines.append(f"- ⚠️ Same-Day Grant + Sell Pattern (dilution-funded; included in the discretionary signal): "
                         f"{gsp['count']} open-market sale(s) / {gsp['shares']:,.0f} shares / {g_v_str} "
                         f"on days the insider(s) also received equity grants "
                         f"({gsp.get('owners', 0)} owner(s))")

        # Non-discretionary / compensation-related transactions
        nd = insider.get('non_discretionary_events') or {}
        if nd.get('count'):
            lines.append(f"- Non-Discretionary / Compensation-Related (excluded from signal): "
                         f"{nd['count']} rows (grants A: {nd.get('grants_A', 0)}, "
                         f"option exercises M: {nd.get('exercises_M', 0)}, "
                         f"tax withholding F: {nd.get('tax_withholding_F', 0)}, "
                         f"gifts G: {nd.get('gifts_G', 0)})")

        # Sales as % of holdings (where the post-transaction share count is reported)
        pct_hold = insider.get('sales_pct_of_holdings')
        if pct_hold is not None:
            lines.append(f"- Discretionary Sales as % of Holdings (where reported): {pct_hold:.1%}")

        lines.append(f"- Unique Insiders: {insider.get('unique_insiders', 0)}")
        lines.append(f"- 10b5-1 Plans Present: {'Yes' if insider.get('has_10b5_1_plans') else 'No'}")

        # Net direction signal — with scale context (% of shares outstanding)
        # Raw share counts are meaningless without scale: 300k shares sold
        # against 15B shares outstanding is 0.002% — noise, not a signal.
        # The label carries the percentage so an LLM reader can judge
        # significance without consulting a separate alert.
        primary = insider.get('primary_activity', 'N/A')
        _net_shares_sig = insider.get('net_shares_traded', 0) or 0
        # Issue 4 fix: prefer cover-page shares outstanding
        _shares_out = a._get_cover_page_shares()
        if not _shares_out:
            _shares_out = info.get('shares_outstanding')
        if not _shares_out and _series:
            _shares_out = _series[0].v("diluted_shares")
        _pct_of_float = (abs(_net_shares_sig) / _shares_out
                         if _shares_out and _shares_out > 0 else None)
        _sup = insider.get('suppression_reason')
        _recon_ok = insider.get('quarterly_consistent', True)
        if _sup:
            # Plausibility ceiling (UBER false positive, 2026-10-29): the
            # net open-market magnitude is implausible for genuine insider
            # activity — the directional label is refused, never shipped
            # next to a flag.
            lines.append("- Signal: NEUTRAL (suppressed — implausible "
                         "net-sale magnitude; see Suppression Note)")
            lines.append(f"- Suppression Note: {_sup}")
        elif not _recon_ok:
            # Governance gate (UBER review, 2026-10-29): a summary whose
            # quarterly detail contradicts its totals is flagged, never
            # shipped — no directional label above a MISMATCH.
            lines.append("- Signal: SUPPRESSED — quarterly-vs-summary "
                         "reconciliation MISMATCH (detail contradicts the "
                         "totals; no directional label)")
        elif 'Selling' in str(primary):
            _scale = (f" ({_pct_of_float:.3%} of shares outstanding)"
                      if _pct_of_float is not None else "")
            _mat = insider.get('materiality_note')
            if _mat:
                # Symmetric materiality floor (2026-10-29): a net sale
                # below the floor is noise, not selling pressure — mirror
                # of the buying branch, so a 0.008%-of-outstanding net
                # sale never ships a naked BEARISH headline (UBER case).
                lines.append(f"- Signal: BEARISH (immaterial) (net insider "
                             f"selling, discretionary open-market){_scale} — {_mat}")
            else:
                _qualifier = (" — below 0.1% threshold, likely noise"
                              if _pct_of_float is not None and _pct_of_float < 0.001
                              else "")
                lines.append(f"- Signal: BEARISH (net insider selling, "
                             f"discretionary open-market){_scale}{_qualifier}")
        elif 'Buying' in str(primary):
            _scale = (f" ({_pct_of_float:.3%} of shares outstanding)"
                      if _pct_of_float is not None else "")
            _mat = insider.get('materiality_note')
            if _mat:
                lines.append(f"- Signal: BULLISH (immaterial) (net insider buying, "
                             f"discretionary open-market){_scale} — {_mat}")
            else:
                lines.append(f"- Signal: BULLISH (net insider buying, "
                             f"discretionary open-market){_scale}")
        elif insider.get('signal') == 'NO_DISCRETIONARY_ACTIVITY':
            # Phase 3 step 8: a truthful absence (compensation/10b5-1 only,
            # or no recent discretionary trades) — informative, not a gap.
            lines.append(f"- Signal: NO_DISCRETIONARY_ACTIVITY (informative, "
                         f"not a data gap — {insider.get('reason', 'no discretionary open-market activity')})")
        else:
            lines.append("- Signal: NEUTRAL / INSUFFICIENT (discretionary open-market)")

        # Invariant: the quarterly table must reconcile with these totals
        if insider.get('quarterly_consistent'):
            lines.append("- Quarterly-vs-Summary Reconciliation: OK (quarterly rows sum to the totals above)")
        else:
            lines.append("- Quarterly-vs-Summary Reconciliation: MISMATCH (quarterly rows do NOT sum to the totals above)")

def render_insider_quarterly(a, lines, insider):
        # ── Quarterly breakdown — same normalized frame as the summary ──
        quarterly_rows = insider.get('quarterly_open_market') or []
        if quarterly_rows:
            lines.append("")
            _qscope = insider.get('ttm_window')
            _qscope_s = f"; trailing 24 months {_qscope}" if _qscope else ""
            lines.append(f"### Quarterly Breakdown (calendar quarters{_qscope_s}; open-market Form 4 codes only)")
            lines.append("| Quarter | Buys (disc.) | Sales (disc.) | Sales (10b5-1) | Net Shares | Net Value |")
            lines.append("|---------|-------------|---------------|----------------|------------|-----------|")
            for qrow in quarterly_rows:
                ns = qrow.get("net_shares", 0) or 0
                nv = qrow.get("net_value_usd", 0) or 0
                nv_str = f"${nv/1e6:.1f}M" if abs(nv) >= 1e6 else f"${nv:,.0f}"
                lines.append(f"| {qrow['calendar_quarter']} | {int(qrow['purchases'])} | "
                             f"{int(qrow['sales'])} | {int(qrow.get('sales_10b5_1', 0))} | "
                             f"{ns:+,.0f} | {nv_str} |")
            lines.append("")
            lines.append("Discretionary = not under a 10b5-1 plan and not part of a "
                         "same-day exercise-and-sell pair (issue #9). Grants (A), option "
                         "exercises (M), tax withholding (F), gifts (G), same-day "
                         "exercise-and-sell S legs and other non-open-market codes are "
                         "excluded from this table and reported in the summary's "
                         "compensation / mechanical buckets.")
            # trailing_4q is a 4-quarter sub-metric inside the 24-month
            # headline; the longer full window is context in the summary.
            _ttm = insider.get('trailing_4q')
            if _ttm:
                _ns = _ttm.get('net_shares', 0) or 0
                _nv = _ttm.get('net_value_usd', 0) or 0
                _nv_s = f"${_nv/1e6:.1f}M" if abs(_nv) >= 1e6 else f"${_nv:,.0f}"
                lines.append("")
                lines.append(f"Trailing 4 quarters ({_ttm['quarters']}, discretionary "
                             f"open-market, quarters with no activity = 0): "
                             f"net {_ns:+,.0f} shares / {_nv_s} — a 4-quarter "
                             f"sub-metric inside the 24-month headline; the longer "
                             f"full window is reported as context in the Insider "
                             f"Activity Summary.")

def render_insider_top_tx(a, lines, _hold_pct, insider_tx, pd):
        # ── Top individual insider transactions — same frame, open-market only ──
        # Date-windowed to the last 24 months so stale transactions from
        # prior years don't appear in a "top" list that implies current
        # sentiment. 10b5-1 sales are tagged [10b5-1] and a footnote notes
        # they are excluded from the directional signal above.
        if not insider_tx.empty and "tx_code" in insider_tx.columns:
            om_tx = insider_tx[insider_tx["tx_category"] == "open_market"]
            _tx_cutoff = pd.Timestamp.now() - pd.Timedelta(days=730)
            if "transaction_date" in om_tx.columns:
                om_tx = om_tx[om_tx["transaction_date"] >= _tx_cutoff]

            for code, heading, verb in (("S", "Top 5 Insider Sales (open-market, last 24 months)", "Sold"),
                                         ("P", "Top 5 Insider Purchases (open-market, last 24 months)", "Bought")):
                top = om_tx[om_tx["tx_code"] == code].dropna(subset=["value"])
                top = top[top["value"] > 0].sort_values("value", ascending=False).head(5)
                if not top.empty:
                    lines.append("")
                    lines.append(f"### {heading}")
                    for _, row in top.iterrows():
                        name = row.get("owner") or "N/A"
                        pos = row.get("position") or ""
                        val = row.get("value") or 0
                        shares = row.get("shares") or 0
                        dt = row.get("transaction_date")
                        dt_s = dt.strftime("%Y-%m-%d") if dt is not None and pd.notna(dt) else "N/A"
                        val_str = f"${val/1e6:.2f}M" if val >= 1e6 else f"${val:,.0f}"
                        plan = " [10b5-1, excluded from signal]" if row.get("is_10b5_1") else ""
                        hp = _hold_pct(row)
                        hp_s = f" ({hp:.1%} of holdings)" if hp is not None else ""
                        lines.append(f"- {name} ({pos}): {verb} {shares:,.0f} shares for "
                                     f"{val_str} on {dt_s}{plan}{hp_s}")
        lines.append("")

def render_recent_insider(a, lines, _to_float, np):
        # ── Recent insider activity (last 90 days) ──
        try:
            recent = a.get_recent_insider_activity(days=90)
            lines.append("### Recent Insider Activity (last 90 days)")
            if recent is None or recent.empty:
                lines.append("- No insider transactions filed in the last 90 days")
            else:
                lines.append(f"- {len(recent)} transaction rows filed in the last 90 days "
                            "(open-market and compensation rows are labeled by category)")
                label_map = {"open_market": "Open market", "compensation": "Compensation (A/M)",
                             "tax_withholding": "Tax withholding (F)", "gift": "Gift (G)",
                             "conversion": "Conversion (C)", "disposition_to_issuer": "Disposition (D)",
                             "unknown": "Unclassified"}
                rcols = [c for c in ("filing_date", "owner", "position", "tx_code",
                                     "tx_category", "shares", "price", "value",
                                     "is_10b5_1") if c in recent.columns]
                header_names = {"filing_date": "Filed", "owner": "Insider", "position": "Position",
                                "tx_code": "Code", "tx_category": "Category", "shares": "Shares",
                                "price": "Price", "value": "Value", "is_10b5_1": "10b5-1"}
                lines.append("| " + " | ".join(header_names[c] for c in rcols) + " |")
                lines.append("|" + "---|" * len(rcols))
                for _, row in recent.iterrows():
                    cells = []
                    for c in rcols:
                        v = row.get(c)
                        if v is None or (isinstance(v, float) and np.isnan(v)):
                            cells.append("—")
                        elif c == "filing_date":
                            cells.append(str(v)[:10])
                        elif c in ("price", "value", "shares"):
                            f = _to_float(v)
                            if f is None:
                                cells.append("—")
                            elif c == "price":
                                cells.append(f"${f:,.2f}")
                            elif c == "value":
                                cells.append(f"${f:,.0f}")
                            else:
                                cells.append(f"{f:,.0f}")
                        elif c == "is_10b5_1":
                            cells.append("Yes" if v else "No")
                        elif c == "tx_category":
                            cells.append(label_map.get(str(v), str(v)))
                        else:
                            cells.append(str(v))
                    lines.append("| " + " | ".join(cells) + " |")
        except Exception as e:
            lines.append(f"### Recent Insider Activity: unavailable ({e})")
        lines.append("")

def render_institutional(a, lines, DEFAULT_MIN_13F_MANAGERS, inst_holders, pd, inst_sig=None):
        # ── Institutional Holdings & Flow ──
        if not inst_holders.empty:
            lines.append("## Institutional Holdings (13F)")
            # Phase 2 step 6: the canonical signal's anchor-period CIK
            # count — the SAME number the JSON gate and the data-quality
            # gate report (was a name count over the whole holders slice).
            if inst_sig is not None:
                n_managers = int(inst_sig.get("managers_found", 0))
            else:
                n_managers = inst_holders["manager_name"].nunique() if "manager_name" in inst_holders.columns else 0
            n_periods = inst_holders["report_period"].nunique() if "report_period" in inst_holders.columns else 0
            lines.append(f"- Unique Institutional Managers: {n_managers}")
            lines.append(f"- Reporting Periods Covered: {n_periods}")

            # Coverage caveat: when too few managers have filed, the holder
            # list is not representative — a $3M holder is not the "top"
            # position when the real whale hasn't filed yet.
            if inst_sig is not None:
                _inst_low_coverage = not inst_sig.get("eligible")
            else:
                _inst_low_coverage = n_managers < DEFAULT_MIN_13F_MANAGERS
            if _inst_low_coverage:
                _reason = (inst_sig or {}).get("suppressed_reason") or (
                    f"only {n_managers} managers found (< "
                    f"{DEFAULT_MIN_13F_MANAGERS} required for a representative "
                    f"sample)")
                lines.append(
                    f"- ⚠️ Coverage: {_reason}. Holder rankings, buyer/seller "
                    f"tables, and directional flow are suppressed.")
            if getattr(a, "is_foreign_private_issuer", False):
                lines.append(
                    "- ⚠️ Foreign private issuer: 13F captures US-listed (often ADR) "
                    "holders only — home-market institutions never appear. Coverage "
                    "counts and flow direction are structurally incomplete for this "
                    "issuer; do not use as a signal.")

            # Temporal coverage
            if "report_period" in inst_holders.columns:
                periods = inst_holders["report_period"].dropna().sort_values()
                if not periods.empty:
                    earliest = periods.iloc[0].strftime("%Y-%m-%d")
                    latest_p = periods.iloc[-1].strftime("%Y-%m-%d")
                    lines.append(f"- Coverage: {earliest} to {latest_p}")

            # Fetch attrition (Phase 1 step 4, 2026-11-22): only rendered
            # when something was actually lost, so clean runs stay
            # byte-identical. Non-zero attrition makes the coverage counts
            # above LOWER bounds, not a measure of the holder universe.
            try:
                _diag = a.get_13f_fetch_stats() or {}
                _dl_failed = sum(int(d.get("downloads_failed", 0) or 0)
                                 for d in _diag.values())
                _unmatched = sum(int(d.get("unmatched", 0) or 0)
                                 for d in _diag.values())
                _search_failed = sum(1 for d in _diag.values()
                                     if d.get("search_failed"))
                if _dl_failed or _unmatched or _search_failed:
                    lines.append(
                        f"- ⚠️ Fetch attrition: {_dl_failed} filing downloads "
                        f"failed, {_unmatched} downloaded filings did not match "
                        f"the issuer, {_search_failed} quarter searches failed "
                        f"— coverage counts are lower bounds")
            except Exception:
                pass

            # Issue 8: suppress Top 10 holders table when coverage is low
            if _inst_low_coverage:
                lines.append("")
                lines.append("- Top 10 Institutional Holders table suppressed due to insufficient coverage "
                             f"({n_managers} managers anchored; gate not met).")
            # Phase 2 step 6: render the canonical signal's top holders —
            # anchor-period, CUSIP-aggregated, dollar-normalized — so the
            # table can never show a DIFFERENT quarter than the gate
            # counted (the old slice's max period could be provisional).
            elif inst_sig is not None and inst_sig.get("top_holders"):
                lines.append("")
                lines.append(f"### Top 10 Institutional Holders (anchor quarter: {inst_sig.get('latest_calendar_period')})")
                for _h in inst_sig["top_holders"]:
                    _mgr = _h.get("manager_name", "N/A")
                    _val = _h.get("value_usd")
                    _shares = _h.get("shares")
                    _val_str = f"${_val/1e9:.2f}B" if _val and _val >= 1e9 else (f"${_val/1e6:.2f}M" if _val and _val >= 1e6 else "N/A")
                    _shares_str = f"{_shares:,.0f}" if _shares and not pd.isna(_shares) else "N/A"
                    lines.append(f"- {_mgr}: {_val_str} ({_shares_str} shares)")
            # Legacy path (no canonical signal): deduplicate the slice's
            # latest position per manager (aggregate multi-class holdings)
            elif "value" in inst_holders.columns and "manager_name" in inst_holders.columns and "report_period" in inst_holders.columns:
                latest_period = inst_holders["report_period"].max()
                latest_holders = inst_holders[inst_holders["report_period"] == latest_period].copy()
                if not latest_holders.empty:
                    latest_holders = latest_holders.groupby("manager_name").agg(
                        shares=("shares", "sum"),
                        value=("value", "sum"),
                    ).reset_index()
                    latest_holders = latest_holders.sort_values("value", ascending=False).head(10)

                    if not latest_holders.empty:
                        lines.append("")
                        lines.append(f"### Top 10 Institutional Holders (latest quarter: {latest_period.strftime('%Y-%m-%d')})")
                        for _, row in latest_holders.iterrows():
                            mgr = row.get("manager_name", "N/A")
                            val = row.get("value")
                            shares = row.get("shares")
                            val_str = f"${val/1e9:.2f}B" if val and val >= 1e9 else (f"${val/1e6:.2f}M" if val and val >= 1e6 else "N/A")
                            shares_str = f"{shares:,.0f}" if shares and not pd.isna(shares) else "N/A"
                            lines.append(f"- {mgr}: {val_str} ({shares_str} shares)")
            lines.append("")

def render_institutional_flow(a, lines, DEFAULT_MIN_13F_MANAGERS, _period_str, _val_str, inst_flow, inst_holders, pd, inst_sig=None):
        if not inst_flow.empty and "action" in inst_flow.columns:
            # Phase 2 step 6: the SAME canonical signal as the holdings
            # section and both gates (was a private name count over the
            # holders slice — a different number for the same data).
            if inst_sig is not None:
                _inst_low_coverage = not inst_sig.get("eligible")
            else:
                _n = (inst_holders["manager_name"].nunique()
                      if not inst_holders.empty and "manager_name" in inst_holders.columns
                      else 0)
                _inst_low_coverage = _n < DEFAULT_MIN_13F_MANAGERS

            lines.append("## Institutional Buy/Sell Activity")
            action_counts = inst_flow["action"].value_counts().to_dict()
            lines.append(f"- Total Managers Tracked: {len(inst_flow)}")
            lines.append(f"- New Positions: {action_counts.get('NEW', 0)}")
            lines.append(f"- Increased: {action_counts.get('INCREASED', 0)}")
            lines.append(f"- Decreased: {action_counts.get('DECREASED', 0)}")
            lines.append(f"- Closed: {action_counts.get('CLOSED', 0)}")

            if _inst_low_coverage:
                lines.append(
                    "- ⚠️ Coverage incomplete: buyer/seller tables suppressed. "
                    "'CLOSED' positions likely reflect managers who have not "
                    "yet filed, not actual exits.")

            # Sample-composition disclosure (2026-11-22): rendered only
            # when a compared quarter is a top-N sample, not a census.
            try:
                _fs = inst_flow.attrs.get("sfa_13f_flow_sampling") or {}
                if any(isinstance(v, dict) and v.get("sampled")
                       for v in _fs.values()):
                    lines.append(
                        "- ⚠️ Sampled coverage: each quarter is a "
                        "relevance-ranked sample of the EFTS universe, not "
                        "a full census — NEW/CLOSED include managers who "
                        "entered/left the SAMPLE, not confirmed "
                        "entries/exits. Confirmed changes are "
                        "INCREASED/DECREASED for managers present in both "
                        "quarters' samples; net flow direction is "
                        "lower-confidence.")
            except Exception:
                pass

            # Net flow signal — Phase 2 step 6: the direction is the
            # canonical signal's (share-based QoQ net over the reliable
            # anchor pair, universe-relative gate). The value totals below
            # remain descriptive sums over the flow table. Previously this
            # block re-derived its own direction from value_change sums
            # gated by a private name count — a third coverage computation
            # that could disagree with both gates.
            if inst_sig is not None:
                n_managers_found = int(inst_sig.get("managers_found", 0))
                _gate_ok = bool(inst_sig.get("eligible"))
            else:
                n_managers_found = (inst_holders["manager_name"].nunique()
                                    if "manager_name" in inst_holders.columns else 0)
                _gate_ok = n_managers_found >= DEFAULT_MIN_13F_MANAGERS
            if _gate_ok and "value_change" in inst_flow.columns:
                inflow = inst_flow.loc[inst_flow["action"].isin(["NEW", "INCREASED"]), "value_change"].sum()
                outflow = inst_flow.loc[inst_flow["action"].isin(["CLOSED", "DECREASED"]), "value_change"].sum()
                outflow_abs = abs(outflow) if outflow else 0
                inflow_abs = inflow if inflow else 0
                if inst_sig is not None:
                    direction = {"INFLOW": "INFLOW (net buying)",
                                 "OUTFLOW": "OUTFLOW (net selling)"}.get(
                                     inst_sig.get("signal"), "NEUTRAL")
                elif inflow_abs > outflow_abs:
                    direction = "INFLOW (net buying)"
                elif outflow_abs > inflow_abs:
                    direction = "OUTFLOW (net selling)"
                else:
                    direction = "NEUTRAL"
                lines.append(f"- Net Flow Direction: {direction}")
                lines.append(f"- Total Value Exited: ${outflow_abs/1e9:.2f}B" if outflow_abs >= 1e9 else (f"- Total Value Exited: ${outflow_abs/1e6:.2f}M" if outflow_abs >= 1e6 else f"- Total Value Exited: ${outflow_abs:,.0f}"))
                lines.append(f"- Total Value Added: ${inflow_abs/1e9:.2f}B" if inflow_abs >= 1e9 else (f"- Total Value Added: ${inflow_abs/1e6:.2f}M" if inflow_abs >= 1e6 else f"- Total Value Added: ${inflow_abs:,.0f}"))
            else:
                _reason = (inst_sig or {}).get("suppressed_reason") or (
                    f"{n_managers_found} managers found < "
                    f"{DEFAULT_MIN_13F_MANAGERS} required")
                lines.append(
                    f"- Net Flow Direction: INSUFFICIENT_COVERAGE "
                    f"({_reason}); directional signal suppressed")

            # ── Helper: format period range from a flow row ──

            # ── Helper: format value_change as dollar string ──

            # Top 5 buyers (by shares_change) — suppressed when coverage is low (Issue 8)
            if _inst_low_coverage:
                lines.append("")
                lines.append("- Top 5 Institutional Buyers table suppressed due to insufficient coverage.")
            else:
                lines.append("")
                lines.append("### Top 5 Institutional Buyers")
                buyers = inst_flow[inst_flow["action"].isin(["NEW", "INCREASED"])]
                if not buyers.empty and "shares_change" in buyers.columns:
                    top_buyers = buyers.dropna(subset=["shares_change"]).sort_values("shares_change", ascending=False).head(5)
                    if not top_buyers.empty:
                        for _, row in top_buyers.iterrows():
                            mgr = row.get("manager_name", "N/A")
                            chg = row.get("shares_change")
                            chg_str = f"{chg:+,.0f}" if chg is not None and not pd.isna(chg) else "N/A"
                            lines.append(f"- {mgr}: {chg_str} shares{_val_str(row.get('value_change'))} ({row.get('action', 'N/A')}){_period_str(row)}")
                    else:
                        lines.append("- No institutional buyers in this period")
                else:
                    lines.append("- No institutional buyers in this period")

            # Top 5 sellers (by shares_change) — suppressed when coverage is low (Issue 8)
            if _inst_low_coverage:
                lines.append("")
                lines.append("- Top 5 Institutional Sellers table suppressed due to insufficient coverage.")
            else:
                lines.append("")
                lines.append("### Top 5 Institutional Sellers")
                sellers = inst_flow[inst_flow["action"].isin(["CLOSED", "DECREASED"])]
                if not sellers.empty and "shares_change" in sellers.columns:
                    top_sellers = sellers.dropna(subset=["shares_change"]).sort_values("shares_change", ascending=True).head(5)
                    if not top_sellers.empty:
                        for _, row in top_sellers.iterrows():
                            mgr = row.get("manager_name", "N/A")
                            chg = row.get("shares_change")
                            if chg is not None and not pd.isna(chg) and chg != 0:
                                chg_str = f"{chg:+,.0f}"
                            elif chg is not None and not pd.isna(chg) and chg == 0:
                                chg_str = "0"
                            else:
                                chg_str = "N/A"
                            lines.append(f"- {mgr}: {chg_str} shares{_val_str(row.get('value_change'))} ({row.get('action', 'N/A')}){_period_str(row)}")
                    else:
                        lines.append("- No institutional sellers in this period")
                else:
                    lines.append("- No institutional sellers in this period")
            lines.append("")

def render_data_quality(a, lines, _METRIC_NULL_DESC_OVERRIDES, inst_sig, checks_report_block, data_quality_block, datetime, growth, insider, inst_holders, peers, series, summarize_failures, validate_filing_metadata):
        # ── Data quality & governance signals from the typed report ──
        if series:
            try:
                dq = data_quality_block(series)
                nulls = dq.get("nulls", []) if isinstance(dq, dict) else []
                n_null = dq.get("null_count", len(nulls)) if isinstance(dq, dict) else len(nulls)
                lines.append("## Data Quality & Governance Signals (typed report)")
                lines.append(f"- Null leaves: {n_null} (every null carries a reason + attempted tags)")
                for n in nulls[:20]:
                    tags = ", ".join(list(n.get("attempted_tags", []))[:3])
                    _dq_rsn = n.get("null_reason", "")
                    desc = _METRIC_NULL_DESC_OVERRIDES.get(
                               (n.get("field", ""), _dq_rsn)) or \
                           n.get("null_description", _dq_rsn)
                    lines.append(f"  - {n.get('field')} [{n.get('period_end')}]: "
                                 f"{_dq_rsn} — {desc} (tried: {tags}...)")
                if len(nulls) > 20:
                    lines.append(f"  - ... and {len(nulls) - 20} more null leaves")
                inc = checks_report_block(series, entity=a._identifier,
                                          growth_table=growth.to_dict("records") if not growth.empty else None)
                inc_list = inc["failures"]
                skipped_list = inc["skipped"]
                lines.append(f"- Inconsistencies (P0 checks): {len(inc_list)} raised "
                             f"(from {inc['total']} checks; {inc['passed']} passed, "
                             f"{len(skipped_list)} skipped with reason)")
                for issue in inc_list[:20]:
                    lines.append(f"  - [{issue.get('check_id')}] {issue.get('entity', '')} "
                                 f"[{issue.get('period', '')}]: {issue.get('message')}")
                if not inc_list:
                    lines.append("  - None — all runnable P0 checks passed")
                if len(inc_list) > 20:
                    lines.append(f"  - ... and {len(inc_list) - 20} more failures")
                for issue in skipped_list[:20]:
                    lines.append(f"  - {issue.get('message')} [{issue.get('check_id')}] "
                                 f"(period: {issue.get('period', '?')})")
                if len(skipped_list) > 20:
                    lines.append(f"  - ... and {len(skipped_list) - 20} more skipped checks")

                # CHK14: every peer runs the full P0 suite; its failures are
                # reported HERE per ticker (deduplicated and aggregated per
                # check across periods), never via print/stdout.
                if peers:
                    per_co = getattr(a, "last_peer_checks", None) or {}
                    lines.append("")
                    lines.append("### P0 Checks by Company (target + peers)")
                    for _t, _fl in per_co.items():
                        _summ = summarize_failures(_fl or [])
                        if not _summ:
                            lines.append(f"- {_t}: all runnable P0 checks passed")
                            continue
                        lines.append(f"- {_t}: {len(_summ)} failing check(s)")
                        for s in _summ:
                            _periods = ", ".join(s["periods"]) or "none"
                            lines.append(f"  - [{s['check_id']}] periods {_periods}: {s['message']}")
                fmi = [i for pm_ in series
                       for i in validate_filing_metadata(pm_.record, generation_time=datetime.now())]
                lines.append(f"- Filing metadata issues: {len(fmi)} (future filed_dates / lag violations)")
                for issue in fmi[:5]:
                    lines.append(f"  - {issue}")
                # Eligibility-gated signals — refused, never fabricated.
                # The Form 4 signal reuses the summary (same frame), so it
                # can never disagree with the insider tables above.
                try:
                    _f4scope = insider.get("ttm_window")
                    _f4scope_s = f", 24-month {_f4scope}" if _f4scope else ""
                    if insider.get("signal") == "NO_DISCRETIONARY_ACTIVITY":
                        # Phase 3 step 8: informative absence, NOT a gap.
                        lines.append(f"- Form 4 open-market signal: "
                                     f"NO_DISCRETIONARY_ACTIVITY (informative, not a "
                                     f"data gap — {insider.get('reason', 'no discretionary activity')})")
                    elif insider.get("eligible"):
                        lines.append(f"- Form 4 open-market signal: {insider.get('signal')} "
                                     f"(net open-market shares: {insider.get('net_shares_traded', 0):,.0f}{_f4scope_s}; "
                                     f"quarterly-vs-summary reconciliation: "
                                     f"{'OK' if insider.get('quarterly_consistent') else 'MISMATCH'})")
                    else:
                        lines.append(f"- Form 4 open-market signal: INSUFFICIENT "
                                     f"({insider.get('reason', 'too few discretionary open-market transactions')})")
                except Exception as e:
                    lines.append(f"- Form 4 open-market signal: unavailable ({e})")
                try:
                    # Phase 2 step 6: the canonical signal computed once
                    # in render_report — same number as every other gate.
                    sig13 = inst_sig
                    if sig13 is None:
                        lines.append("- 13F holdings signal: unavailable "
                                     "(canonical signal not computed)")
                    elif sig13.get("eligible"):
                        _cq = sig13.get("coverage_quality")
                        _exp = sig13.get("expected_managers")
                        _cq_str = (f"; coverage {_cq:.1%} of ~{_exp:,} filers"
                                   if _cq is not None and _exp else "")
                        lines.append(
                            f"- 13F holdings signal: {sig13.get('signal')} "
                            f"(anchor {sig13.get('anchor_period')}, "
                            f"{sig13.get('managers_found')} managers{_cq_str})")
                    else:
                        lines.append(f"- 13F holdings signal: INSUFFICIENT "
                                     f"({sig13.get('suppressed_reason', 'coverage gate not met')})")
                except Exception as e:
                    lines.append(f"- 13F holdings signal: unavailable ({e})")
                lines.append("")
            except Exception as e:
                logger.warning("Typed data-quality block failed: %s", e)

def render_alerts(a, lines, alerts):
        if alerts:
            lines.append("## Alerts")
            for alert in alerts:
                lines.append(f"- [{alert['severity']}] {alert['category']}: {alert['message']}")
            lines.append("")

