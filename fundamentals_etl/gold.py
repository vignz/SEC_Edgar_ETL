"""Gold metrics, peers, checks/alerts, valuation basis, and builder inputs.

Ratios/growth/benchmarks/peer percentiles are ported from the frozen
reference methods but operate on ``PeriodMetrics``/plain rows, so they do not
import edgartools.
"""

from __future__ import annotations

import json
import math
import re
from dataclasses import dataclass
from datetime import date, datetime, time
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

import pandas as pd

# Import fin_metrics first: it re-exports fin_checks at the bottom, which
# avoids the circular-import path when fin_checks is imported directly first.
from tools.Stmt_Analysis.fin_metrics import EQUITY_BASE_RATIO_NAMES, PeriodMetrics
from tools.Stmt_Analysis.fin_checks import checks_report_block
from tools.Stmt_Analysis.fin_signals import (
    institutional_signal,
    reliable_13f_periods,
)

Row = Dict[str, Any]

# 86 statement + 40 ratio metrics (Appendix A).
GOLD_METRIC_COLUMNS: Tuple[str, ...] = (
    "accounts_payable", "accounts_receivable_net", "accruals_ratio",
    "amortization", "asset_turnover", "book_value_per_share",
    "capital_expenditures", "capital_returned", "capex_to_revenue",
    "cash_and_equivalents",
    "cash_conversion_cycle", "cash_paid_for_interest", "cash_paid_for_taxes",
    "cash_ratio", "cost_of_revenue", "current_assets", "current_liabilities",
    "current_ratio", "days_inventory_outstanding", "days_payables_outstanding",
    "days_sales_outstanding", "debt_due_within_one_year", "debt_to_assets",
    "debt_to_equity", "deferred_revenue_current", "deferred_revenue_noncurrent",
    "deposits", "depreciation", "depreciation_and_amortization",
    "diluted_shares", "dividends_paid", "dupont_3_step", "dupont_5_step",
    "ebit", "ebitda", "ebitda_margin", "effective_tax_rate",
    "eps_growth_decomposition", "equity_base_depressed", "equity_bridge_explained",
    "equity_bridge_residual", "equity_method_income", "equity_multiplier",
    "fcf_conversion", "fcf_margin", "finance_lease_liabilities_current",
    "finance_lease_liabilities_noncurrent", "free_cash_flow",
    "funds_from_operations", "gain_loss_contingent_consideration",
    "gain_loss_debt_extinguishment", "goodwill", "gross_margin",
    "gross_profit", "impairment_charges", "income_tax_expense",
    "insurance_reserves_current", "insurance_reserves_noncurrent",
    "intangibles", "interest_coverage", "interest_expense",
    "interest_expense_net", "interest_income", "inventory_net",
    "invested_capital_gross", "invested_capital_net", "liabilities_to_assets",
    "loans_and_leases_receivable", "long_term_debt_current",
    "long_term_debt_noncurrent", "market_cap", "marketable_securities_current",
    "marketable_securities_noncurrent", "mezzanine_equity", "nci_income",
    "net_debt", "net_debt_to_ebitda", "net_income", "net_income_growth",
    "net_interest_income", "net_margin", "nonredeemable_nci", "nopat",
    "notes_payable_current", "notes_payable_noncurrent", "operating_cash_flow",
    "operating_cash_flow_to_net_income", "operating_income",
    "operating_lease_liabilities", "operating_margin",
    "other_comprehensive_income", "other_income_loss", "payments_for_ppe",
    "preferred_dividends", "preferred_equity", "pretax_income", "quick_ratio",
    "redeemable_nci", "regulatory_assets", "regulatory_liabilities",
    "research_and_development_expense", "restructuring_charges",
    "retained_earnings", "revenue", "roa", "roe", "roic", "roic_gross",
    "roic_net", "sbc_to_opex", "sbc_to_revenue", "segment_operating_income",
    "segment_revenue", "selling_general_and_admin_expense",
    "share_based_compensation", "share_count_effect", "share_repurchases",
    "short_term_borrowings", "short_term_debt_share", "stockholders_equity",
    "total_assets", "total_comprehensive_income", "total_debt",
    "total_interest_income", "total_liabilities", "total_shareholder_yield",
)

HEADLINE_METRICS = (
    "revenue", "gross_profit", "operating_income", "net_income",
    "pretax_income", "income_tax_expense", "effective_tax_rate",
    "cash_paid_for_taxes", "interest_expense", "operating_cash_flow",
    "capital_expenditures", "free_cash_flow", "ebitda", "total_assets",
    "total_liabilities", "total_debt", "stockholders_equity",
    "current_assets", "current_liabilities", "cash_and_equivalents",
    "marketable_securities_current", "accounts_receivable_net",
    "inventory_net", "diluted_shares",
)

RATIO_ORDER = (
    "Gross Margin", "Operating Margin", "Net Margin", "EBITDA Margin",
    "ROA (Return on Assets)", "ROE (Return on Equity)",
    "ROIC (Gross)", "ROIC (Net)",
    "Current Ratio", "Quick Ratio", "Cash Ratio",
    "Liabilities to Assets", "Debt to Assets", "Debt to Equity",
    "Net Debt to EBITDA", "Interest Coverage",
    "Asset Turnover", "Equity Multiplier",
    "FCF Margin", "Operating CF / Net Income", "CapEx / Revenue",
    "DSO (days)", "DIO (days)", "DPO (days)",
    "Cash Conversion Cycle (days)",
)

RATIO_BENCHMARKS = {
    "current ratio": (2.0, "higher"),
    "quick ratio": (1.0, "higher"),
    "cash ratio": (0.5, "higher"),
    "debt to equity": (1.0, "lower"),
    "debt to assets": (0.5, "lower"),
    "return on equity": (15.0, "higher"),
    "return on assets": (5.0, "higher"),
    "gross margin": (40.0, "higher"),
    "operating margin": (15.0, "higher"),
    "net profit margin": (10.0, "higher"),
    "asset turnover": (1.0, "higher"),
    "inventory turnover": (6.0, "higher"),
    "receivables turnover": (10.0, "higher"),
    "interest coverage": (3.0, "higher"),
    "price to earnings": (25.0, "lower"),
    "price to book": (3.0, "lower"),
    "price to sales": (3.0, "lower"),
    "dividend payout ratio": (50.0, "lower"),
    "free cash flow margin": (10.0, "higher"),
}

_RATIO_ALIASES = {
    "roe": "return on equity", "roa": "return on assets",
    "pe": "price to earnings", "peratio": "price to earnings",
    "pb": "price to book", "pbratio": "price to book",
    "ps": "price to sales", "psratio": "price to sales",
    "de": "debt to equity", "deratio": "debt to equity",
    "payoutratio": "dividend payout ratio",
    "fcfmargin": "free cash flow margin", "cashmargin": "free cash flow margin",
}

_RATIO_DIRECTIONS = {
    "grossmargin": "higher", "operatingmargin": "higher",
    "netmargin": "higher", "ebitdamargin": "higher",
    "roareturnonassets": "higher", "roereturnonequity": "higher",
    "roicgross": "higher", "roicnet": "higher",
    "currentratio": "neutral", "quickratio": "neutral", "cashratio": "neutral",
    "liabilitiestoassets": "lower", "debttoassets": "lower",
    "debttoequity": "lower", "netdebttoebitda": "lower",
    "interestcoverage": "higher", "assetturnover": "neutral",
    "equitymultiplier": "lower", "fcfmargin": "higher",
    "operatingcftonetincome": "higher", "capextorevenue": "neutral",
    "dsodays": "lower", "diodays": "lower", "dpodays": "neutral",
    "cashconversioncycledays": "neutral",
}


def _norm_ratio_name(name: Any) -> str:
    return re.sub(r"[^a-z]", "", str(name).lower())


def _find_benchmark(name: Any):
    key = _norm_ratio_name(name)
    key = _RATIO_ALIASES.get(key, key)
    for bname, (limit, direction) in RATIO_BENCHMARKS.items():
        nb = _norm_ratio_name(bname)
        if nb == key or nb in key or key in nb:
            return bname, limit, direction
    return None, None, None


def _benchmark_status(value: Any, limit: float, direction: str) -> str:
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return "No data"
    if direction == "higher":
        if value >= limit * 1.25:
            return "🟢 Strong (well above benchmark)"
        if value >= limit:
            return "🟢 Meets benchmark"
        if value >= limit * 0.5:
            return "🟡 Slightly below benchmark"
        return "🔴 Well below benchmark"
    if value <= limit * 0.75:
        return "🟢 Strong (well below limit)"
    if value <= limit:
        return "🟢 Within benchmark"
    if value <= limit * 1.5:
        return "🟡 Slightly above benchmark"
    return "🔴 Well above benchmark"


def _yoy(current: Optional[float], previous: Optional[float]) -> Optional[float]:
    if current is None or previous is None or previous == 0:
        return None
    return (current - previous) / abs(previous) * 100.0


def _cagr(start: Optional[float], end: Optional[float], periods: int) -> Optional[float]:
    if start is None or end is None or periods <= 0 or start <= 0 or end <= 0:
        return None
    return ((end / start) ** (1.0 / periods) - 1.0) * 100.0


def ratios_table(pm: PeriodMetrics, sector: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Port of get_ratios() for one latest annual period."""
    rows: List[Dict[str, Any]] = []

    def add(category: str, name: str, value: Optional[float],
            benchmark: str = "", unit: str = "ratio",
            null_reason: Optional[str] = None) -> None:
        rows.append({
            "Category": category, "Ratio": name,
            "Value": round(value, 6) if value is not None else None,
            "Unit": unit, "Benchmark": benchmark, "NullReason": null_reason,
        })

    def reason(metric: str) -> Optional[str]:
        mv = pm.m.get(metric)
        return mv.null_reason.value if mv is not None and mv.null_reason else None

    add("Profitability", "Gross Margin", pm.v("gross_margin"), "> 30% good", "percent")
    add("Profitability", "Operating Margin", pm.v("operating_margin"), "> 15% good", "percent")
    add("Profitability", "Net Margin", pm.v("net_margin"), "> 10% good", "percent")
    add("Profitability", "EBITDA Margin", pm.v("ebitda_margin"), "> 20% good", "percent")
    add("Profitability", "ROA (Return on Assets)", pm.v("roa"), "> 5% good", "percent")
    add("Profitability", "ROE (Return on Equity)", pm.v("roe"), "> 15% good", "percent")
    add("Profitability", "ROIC (Gross)", pm.v("roic_gross"), "> 10% good", "percent")
    add("Profitability", "ROIC (Net)", pm.v("roic_net"),
        "supplementary; null when distorted", "percent", reason("roic_net"))
    add("Liquidity", "Current Ratio", pm.v("current_ratio"), "1.5-3.0 healthy")
    add("Liquidity", "Quick Ratio", pm.v("quick_ratio"), "> 1.0 good")
    add("Liquidity", "Cash Ratio", pm.v("cash_ratio"), "> 0.5 good")
    add("Solvency", "Liabilities to Assets", pm.v("liabilities_to_assets"), "< 0.6 good")
    add("Solvency", "Debt to Assets", pm.v("debt_to_assets"), "< 0.5 good",
        null_reason=reason("debt_to_assets"))
    add("Solvency", "Debt to Equity", pm.v("debt_to_equity"), "< 1.0 good")
    add("Solvency", "Net Debt to EBITDA", pm.v("net_debt_to_ebitda"), "< 3.0 good",
        null_reason=reason("net_debt_to_ebitda"))
    add("Solvency", "Interest Coverage", pm.v("interest_coverage"), "> 3.0 good",
        null_reason=reason("interest_coverage"))
    add("Efficiency", "Asset Turnover", pm.v("asset_turnover"), "Varies by industry")
    add("Efficiency", "Equity Multiplier", pm.v("equity_multiplier"), "Lower is safer")
    add("Cash Flow", "FCF Margin", pm.v("fcf_margin"), "> 10% good", "percent")
    add("Cash Flow", "Operating CF / Net Income",
        pm.v("operating_cash_flow_to_net_income"), "> 1.0 healthy",
        null_reason=reason("operating_cash_flow_to_net_income"))
    add("Cash Flow", "CapEx / Revenue", pm.v("capex_to_revenue"), "Lower is better")
    add("Working Capital", "DSO (days)", pm.v("days_sales_outstanding"),
        "Lower = faster collection", "days", reason("days_sales_outstanding"))
    add("Working Capital", "DIO (days)", pm.v("days_inventory_outstanding"),
        "Lower = faster inventory turn", "days", reason("days_inventory_outstanding"))
    add("Working Capital", "DPO (days)", pm.v("days_payables_outstanding"),
        "Higher = longer supplier terms", "days")
    add("Working Capital", "Cash Conversion Cycle (days)",
        pm.v("cash_conversion_cycle"),
        "Negative = supplier-financed; model-dependent", "days")

    suppress = sector.get("ratio_suppress") or frozenset()
    for r in rows:
        if r["Ratio"] in suppress:
            r["Value"] = None
            r["NullReason"] = "SECTOR"
            r["Benchmark"] = "n/m — sector-structural"

    nim = pm.v("net_interest_margin")
    if nim is not None:
        add("Sector", "Net Interest Margin (proxy, NII/avg total assets)",
            nim, "vs. peer banks (percentiles)", "percent")
        l2d = pm.v("loans_to_deposits")
        if l2d is not None:
            add("Sector", "Loans to Deposits", l2d, "≈ 0.7-1.0 typical")
        l2a = pm.v("loans_to_assets")
        if l2a is not None:
            add("Sector", "Loans to Assets", l2a, "vs. peer banks")
    if pm.v("ffo") is not None:
        add("Sector", "FFO per Share", pm.v("ffo_per_share"), "compare to dividend/share")
        if pm.v("ffo_payout") is not None:
            add("Sector", "FFO Payout Ratio", pm.v("ffo_payout"),
                "< 0.9 sustainable", "percent")
    z = pm.v("altman_z_score")
    if z is not None:
        zone = (pm.m.get("altman_z_score").meta or {}).get("zone") \
            if pm.m.get("altman_z_score") else None
        add("Sector", "Altman Z'' (book variant)", z,
            f"safe > 2.6; grey 1.1-2.6; distress < 1.1 (zone: {zone})")
    return rows


def growth_table(series: Sequence[PeriodMetrics]) -> List[Dict[str, Any]]:
    if not series:
        return []
    current, prior = series[0], (series[1] if len(series) > 1 else None)
    oldest = series[-1]
    n = len(series) - 1
    defs = [
        ("Revenue", "revenue"), ("Net Income", "net_income"),
        ("Operating Income", "operating_income"), ("Gross Profit", "gross_profit"),
        ("Total Assets", "total_assets"), ("Total Equity", "stockholders_equity"),
    ]
    out = []
    for label, key in defs:
        c = current.v(key)
        p = prior.v(key) if prior else None
        o = oldest.v(key)
        out.append({
            "Metric": label, "Current": c, "Previous": p,
            "YoY Change (%)": round(_yoy(c, p), 2) if _yoy(c, p) is not None else None,
            "CAGR (%)": round(_cagr(o, c, n), 2) if _cagr(o, c, n) is not None else None,
        })
    eps_growth = current.v("eps_growth_decomposition")
    eps_c = eps_p = None
    if prior:
        sh_c, sh_p = current.v("diluted_shares"), prior.v("diluted_shares")
        ni_c, ni_p = current.v("net_income"), prior.v("net_income")
        if sh_c and sh_p and ni_c is not None and ni_p is not None:
            eps_c, eps_p = ni_c / sh_c, ni_p / sh_p
    out.append({
        "Metric": "EPS (derived growth)", "Current": eps_c, "Previous": eps_p,
        "YoY Change (%)": round(eps_growth * 100, 2) if eps_growth is not None else None,
        "CAGR (%)": None,
    })
    return out


def benchmark_table(ratios: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    out = []
    for row in ratios:
        name = row.get("Ratio")
        value = row.get("Value")
        bname, limit, direction = _find_benchmark(name)
        if limit is None:
            out.append({"Ratio": name, "Value": value, "Benchmark Metric": "— (no match)",
                        "Benchmark": "—", "Status": "No benchmark defined"})
            continue
        unit = str(row.get("Unit") or "").lower()
        compared = value
        if isinstance(value, (int, float)) and not math.isnan(value) \
                and (unit == "percent" or (0 < abs(value) < 1)) and limit > 1:
            compared = value * 100
        out.append({"Ratio": name, "Value": value, "Benchmark Metric": bname,
                    "Benchmark": limit, "Status": _benchmark_status(compared, limit, direction)})
    return out


@dataclass
class TickerSnapshot:
    ticker: str
    period_end: str
    headline: Dict[str, Optional[float]]
    ratios: List[Tuple[str, Optional[float], str]]
    equity_depressed: bool = False
    revenue: Optional[float] = None


def snapshot(ticker: str, pm: PeriodMetrics, sector: Dict[str, Any]) -> TickerSnapshot:
    ratios = [
        (r["Ratio"], r["Value"], r["Unit"])
        for r in ratios_table(pm, sector)
    ]
    headline = {k: pm.v(k) for k in HEADLINE_METRICS}
    return TickerSnapshot(
        ticker=ticker,
        period_end=pm.record.period_end,
        headline=headline,
        ratios=ratios,
        equity_depressed=bool(pm.v("equity_base_depressed")),
        revenue=pm.v("revenue"),
    )


def peer_frame(target: TickerSnapshot, peers: Sequence[TickerSnapshot]) -> List[Dict[str, Any]]:
    companies = [target] + list(peers)
    rows: List[Dict[str, Any]] = [
        {"Metric": "Period End (latest 10-K)",
         **{s.ticker: s.period_end for s in companies}}
    ]
    ratio_data: Dict[str, Dict[str, Any]] = {}
    for s in companies:
        for name, val, unit in s.ratios:
            ratio_data.setdefault(name, {"Metric": name, "_unit": unit})[s.ticker] = val
    for name in RATIO_ORDER:
        if name in ratio_data:
            rows.append(ratio_data[name])
    for name in sorted(ratio_data):
        if name not in RATIO_ORDER:
            rows.append(ratio_data[name])
    for metric in HEADLINE_METRICS:
        rows.append({"Metric": metric, **{s.ticker: s.headline.get(metric) for s in companies}})
    return rows


def peer_percentiles(
    frame: Sequence[Dict[str, Any]],
    target: str,
    sector: Dict[str, Any],
    *,
    equity_depressed: Optional[Dict[str, bool]] = None,
    scale_mismatched: Optional[Dict[str, bool]] = None,
) -> Dict[str, Dict[str, Any]]:
    equity_depressed = equity_depressed or {}
    scale_mismatched = scale_mismatched or {}
    if not frame:
        return {}
    val_cols = [c for c in frame[0] if c not in ("Metric", "_unit")]
    if target not in val_cols:
        return {}
    suppress = sector.get("ratio_suppress") or frozenset()
    out: Dict[str, Dict[str, Any]] = {}
    for row in frame:
        name = str(row.get("Metric") or "")
        if not name or name == "Period End (latest 10-K)":
            continue
        if suppress and (name in suppress or any(name in s for s in suppress)):
            continue
        try:
            target_val = float(row.get(target))
        except (TypeError, ValueError):
            continue
        if target_val != target_val:
            continue
        equity_row = name in EQUITY_BASE_RATIO_NAMES
        if equity_row and equity_depressed.get(target):
            continue
        peer_vals = []
        for c in val_cols:
            if c == target or scale_mismatched.get(c):
                continue
            if equity_row and equity_depressed.get(c):
                continue
            try:
                v = float(row.get(c))
            except (TypeError, ValueError):
                continue
            if v == v:
                peer_vals.append(v)
        if not peer_vals:
            continue
        direction = _RATIO_DIRECTIONS.get(_norm_ratio_name(name), "neutral")
        beaten = sum(1 for v in peer_vals if (
            target_val > v if direction != "lower" else target_val < v
        ))
        pct = beaten / len(peer_vals) * 100
        if direction == "neutral":
            status = f"📊 {pct:.0f}th percentile vs peers (neutral)"
        elif pct >= 75:
            status = f"🟢 Above peers ({pct:.0f}th percentile)"
        elif pct >= 25:
            status = f"🟡 In line with peers ({pct:.0f}th percentile)"
        else:
            status = f"🔴 Below peers ({pct:.0f}th percentile)"
        out[name] = {
            "percentile": pct,
            "peer_median": float(pd.Series(peer_vals).median()),
            "peer_min": min(peer_vals),
            "peer_max": max(peer_vals),
            "peer_count": len(peer_vals),
            "direction": direction,
            "status": status,
        }
    return out


def peer_baseline_rows(
    snapshots: Sequence[TickerSnapshot],
    sic_group: str,
    as_of: date,
    *,
    version: str = "v1",
) -> List[Dict[str, Any]]:
    """Percentile baselines by metric from a set of ticker snapshots."""
    values: Dict[str, List[float]] = {}
    for s in snapshots:
        for name, val, _unit in s.ratios:
            if val is None or (isinstance(val, float) and math.isnan(val)):
                continue
            values.setdefault(name, []).append(float(val))
    out: List[Dict[str, Any]] = []
    for name, vals in sorted(values.items()):
        if not vals:
            continue
        q = pd.Series(vals).quantile([0.1, 0.25, 0.5, 0.75, 0.9]).tolist()
        out.append({
            "sic_group": sic_group,
            "metric": name,
            "as_of": as_of,
            "n": len(vals),
            "p10": q[0], "p25": q[1], "p50": q[2], "p75": q[3], "p90": q[4],
            "version": version,
        })
    return out


def checks_block(series: Sequence[PeriodMetrics], entity: str,
                 growth: Optional[Sequence[Dict[str, Any]]] = None) -> Dict[str, Any]:
    return checks_report_block(series, entity=entity,
                               growth_table=list(growth) if growth else None)


def valuation_basis(
    series: Sequence[PeriodMetrics],
    quarterly: Optional[Dict[str, Any]] = None,
    cover_shares: Optional[float] = None,
    cover_source: Optional[str] = None,
    adr_ratio: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    latest = series[0] if series else None
    ttm = {r["key"]: r["ttm"] for r in (quarterly or {}).get("ttm", [])
           if r.get("ttm") is not None}
    annual = ({k: latest.v(k) for k in (
        "net_income", "ebitda", "revenue", "free_cash_flow",
        "share_repurchases", "dividends_paid")} if latest else {})
    net_debt = (quarterly or {}).get("net_debt")
    if net_debt is None and latest:
        net_debt = latest.v("net_debt")
    return {
        "price": None,
        "price_as_of": None,
        "price_source": None,
        "shares_outstanding_cover": cover_shares,
        "cover_shares_source": cover_source,
        "diluted_shares_weighted_latest_annual":
            latest.v("diluted_shares") if latest else None,
        "ttm": ttm,
        "annual": annual,
        "net_debt": net_debt,
        "book_value_per_share":
            latest.v("book_value_per_share") if latest else None,
        "equity_base_depressed":
            bool(latest.v("equity_base_depressed")) if latest else False,
        "adr_ratio": adr_ratio,
    }


def metrics_annual_rows(cik: int, ticker: str, canonical: Sequence[Row]) -> List[Row]:
    by_period: Dict[str, Dict[str, Any]] = {}
    for r in canonical:
        if r.get("period_end") is None or r.get("metric") not in GOLD_METRIC_COLUMNS:
            continue
        key = str(r["period_end"])[:10]
        row = by_period.setdefault(key, {
            "ticker": ticker, "cik": cik,
            "fy_label": f"FY{r.get('fiscal_year') or key[:4]}",
            "period_end": key, "form": r.get("form"),
            "filed": r.get("filed_date"), "accession": r.get("accession_number"),
            **{m: None for m in GOLD_METRIC_COLUMNS},
        })
        row[r["metric"]] = r.get("value")
    return sorted(by_period.values(), key=lambda r: r["period_end"])


def metrics_latest_quarter_row(
    cik: int, ticker: str, canonical: Sequence[Row],
    *, months_ytd: Optional[int] = None, newer_than_annual: Optional[bool] = None,
) -> Optional[Row]:
    quarterly = [r for r in canonical if r.get("period_end")]
    if not quarterly:
        return None
    latest = max(quarterly, key=lambda r: str(r["period_end"]))
    values = {
        r["metric"]: r.get("value")
        for r in quarterly if str(r.get("period_end"))[:10] == str(latest["period_end"])[:10]
    }
    return {
        "ticker": ticker, "cik": cik,
        "period_end": str(latest["period_end"])[:10],
        "months_ytd": months_ytd,
        "newer_than_annual": newer_than_annual,
        "values_json": json.dumps(values, default=str, separators=(",", ":")),
    }


def insider_summary(rows: Sequence[Row]) -> Dict[str, Any]:
    open_rows = [r for r in rows if r.get("tx_code") in ("P", "S")
                 and not r.get("is_10b5_1")]
    if not open_rows:
        return {
            "eligible": False, "signal": "NO_DISCRETIONARY_ACTIVITY",
            "net_shares_traded": 0.0, "net_value_traded": 0.0,
            "total_purchases": 0, "total_sales": 0,
            "unique_insiders": 0, "primary_activity": "None",
            "reason": "no discretionary open-market transactions",
        }
    purchases = [r for r in open_rows if r.get("tx_code") == "P"]
    sales = [r for r in open_rows if r.get("tx_code") == "S"]
    net_shares = sum(r.get("shares") or 0.0 for r in purchases) \
        - sum(r.get("shares") or 0.0 for r in sales)
    net_value = sum(r.get("value") or 0.0 for r in purchases) \
        - sum(r.get("value") or 0.0 for r in sales)
    signal = "BULLISH" if net_value > 0 else "BEARISH" if net_value < 0 else "NEUTRAL"
    return {
        "eligible": True, "signal": signal, "signal_basis": "discretionary_only",
        "net_shares_traded": net_shares, "net_value_traded": net_value,
        "total_purchases": len(purchases), "total_sales": len(sales),
        "unique_insiders": len({r.get("owner") for r in open_rows if r.get("owner")}),
        "primary_activity": "Net Buying" if net_value > 0 else "Net Selling" if net_value < 0 else "Balanced",
        "reason": None,
    }


def _now_dt(now: Any) -> datetime:
    """Coerce None/date/datetime/ISO to a naive datetime for the kernels."""
    if now is None:
        return datetime.now()
    if isinstance(now, datetime):
        return now
    if isinstance(now, date):
        return datetime.combine(now, time.min)
    try:
        return pd.to_datetime(now).to_pydatetime()
    except Exception:
        return datetime.now()


def _as_date(value: Any) -> Optional[date]:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    try:
        return pd.to_datetime(value).date()
    except Exception:
        return None


def _iso(value: Any) -> Optional[str]:
    d = _as_date(value)
    return d.isoformat() if d else None


def _raw_13f_value(row: Row) -> Optional[float]:
    """Undo the silver value_scale so normalize_13f_dataframe re-applies it.

    Silver stores ``value_usd`` already scaled. institutional_signal()
    normalizes by report period, so hand it the pre-scale value.
    """
    value = row.get("value_usd")
    if row.get("value_scale") == "thousands" and value is not None:
        return float(value) / 1000.0
    return value


def inst_13f_summary(rows: Sequence[Row], *, now: Optional[date] = None) -> Dict[str, Any]:
    now_dt = _now_dt(now)
    if not rows:
        signal = {
            "eligible": False, "signal": "INSUFFICIENT_COVERAGE",
            "managers_found": 0, "top_holders": [],
            "provisional_periods": [],
        }
        return {
            "usable": False, "signal": "INSUFFICIENT_COVERAGE",
            "unique_managers_found": 0, "top_holders": [],
            "signal_json": signal,
        }
    df = pd.DataFrame([{
        "manager_name": r.get("manager_name"),
        "manager_cik": r.get("manager_cik"),
        "report_period": r.get("report_period"),
        "filing_date": r.get("filing_date"),
        "shares": r.get("shares"),
        # normalize_13f_dataframe scales by period; pass the pre-scale value
        "value": _raw_13f_value(r),
        "cusip": r.get("cusip"),
        "title_of_class": r.get("title_of_class"),
    } for r in rows])
    sig = institutional_signal(df, now=now_dt)
    return {
        "usable": bool(sig.get("eligible")),
        "signal": sig.get("signal"),
        "unique_managers_found": sig.get("managers_found"),
        "expected_managers": sig.get("expected_managers"),
        "coverage_quality": sig.get("coverage_quality"),
        "gate_basis": sig.get("gate_basis"),
        "anchor_period": sig.get("anchor_period"),
        "top_holders": sig.get("top_holders") or [],
        "signal_json": sig,
    }


def inst_13f_holders(rows: Sequence[Row], *, anchor: Any = None,
                     limit: int = 50) -> List[Row]:
    """Manager-level holders at the signal anchor period (or latest)."""
    dated = [r for r in rows if _as_date(r.get("report_period")) is not None]
    if not dated:
        return []
    anchor_date = None
    if anchor:
        for r in dated:
            period = _as_date(r["report_period"])
            if str(pd.Period(pd.to_datetime(period), freq="Q")) == str(anchor):
                anchor_date = period
                break
    if anchor_date is None:
        anchor_date = max(_as_date(r["report_period"]) for r in dated)

    groups: Dict[Tuple, Row] = {}
    for r in dated:
        if _as_date(r["report_period"]) != anchor_date:
            continue
        key = (r.get("manager_name"), str(r.get("manager_cik")))
        g = groups.setdefault(key, {
            "manager_name": r.get("manager_name"),
            "manager_cik": str(r.get("manager_cik")),
            "report_period": anchor_date.isoformat(),
            "shares": 0.0, "value": 0.0,
            "title_of_class": r.get("title_of_class"),
            "filing_date": None,
        })
        g["shares"] += float(r.get("shares") or 0.0)
        g["value"] += float(r.get("value_usd") or 0.0)
        if not g["title_of_class"]:
            g["title_of_class"] = r.get("title_of_class")
        fd = _as_date(r.get("filing_date"))
        if fd and (g["filing_date"] is None or fd.isoformat() > g["filing_date"]):
            g["filing_date"] = fd.isoformat()

    out = sorted(groups.values(), key=lambda x: x["value"] or 0.0, reverse=True)
    return out[:limit]


def inst_13f_flow(rows: Sequence[Row], *, now: Optional[date] = None,
                  limit: int = 100) -> Tuple[List[Row], Dict[str, Any]]:
    """Manager buy/sell action frame between the latest two RELIABLE periods."""
    now_dt = _now_dt(now)
    dated = [r for r in rows if _as_date(r.get("report_period")) is not None]
    periods = sorted({_as_date(r["report_period"]) for r in dated}, reverse=True)
    reliable = {_as_date(p) for p in reliable_13f_periods(periods, now=now_dt)}
    reliable_periods = [p for p in periods if p in reliable]
    sampling: Dict[str, Any] = {
        "basis": "census",
        "periods": [p.isoformat() for p in periods],
        "reliable_periods": [p.isoformat() for p in reliable_periods],
        "managers_current": 0,
        "managers_previous": 0,
    }
    if len(reliable_periods) < 2:
        sampling["note"] = "fewer than two reliable periods"
        return [], sampling

    current, previous = reliable_periods[0], reliable_periods[1]

    def aggregate(period: date) -> Dict[str, Row]:
        out: Dict[str, Row] = {}
        for r in dated:
            if _as_date(r["report_period"]) != period:
                continue
            key = str(r.get("manager_cik"))
            g = out.setdefault(key, {
                "manager_name": r.get("manager_name"),
                "shares": 0.0, "value": 0.0,
            })
            g["shares"] += float(r.get("shares") or 0.0)
            g["value"] += float(r.get("value_usd") or 0.0)
        return out

    cur, prev = aggregate(current), aggregate(previous)
    sampling.update(
        managers_current=len(cur), managers_previous=len(prev),
        current_period=current.isoformat(),
        previous_period=previous.isoformat())

    flow: List[Row] = []
    for key in set(cur) | set(prev):
        c, p = cur.get(key), prev.get(key)
        if c is not None and p is None:
            action, shares_change, value_change = "NEW", c["shares"], c["value"]
        elif c is None and p is not None:
            action = "CLOSED"
            shares_change, value_change = -p["shares"], -p["value"]
        else:
            shares_change = (c["shares"] if c else 0.0) - (p["shares"] if p else 0.0)
            value_change = (c["value"] if c else 0.0) - (p["value"] if p else 0.0)
            if shares_change > 0:
                action = "INCREASED"
            elif shares_change < 0:
                action = "DECREASED"
            else:
                action = "UNCHANGED"
        flow.append({
            "manager_name": (c or p).get("manager_name"),
            "manager_cik": key,
            "action": action,
            "current_shares": c["shares"] if c else None,
            "previous_shares": p["shares"] if p else None,
            "shares_change": shares_change,
            "current_value": c["value"] if c else None,
            "previous_value": p["value"] if p else None,
            "value_change": value_change,
            "current_period": current.isoformat(),
            "previous_period": previous.isoformat(),
        })
    flow.sort(key=lambda x: abs(x.get("value_change") or 0.0), reverse=True)
    return flow[:limit], sampling


def _json_dump(value: Any) -> str:
    return json.dumps(value, default=str, separators=(",", ":"))


def inst_13f_summary_row(ticker: str, as_of: date, rows: Sequence[Row],
                         *, now: Optional[date] = None) -> Row:
    """One gold.inst_13f_summary row (holders/flow/signal/fetch stats)."""
    now_dt = _now_dt(now if now is not None else as_of)
    summary = inst_13f_summary(rows, now=now_dt)
    signal = summary.get("signal_json") or {}
    holders = inst_13f_holders(rows, anchor=summary.get("anchor_period"))
    flow, sampling = inst_13f_flow(rows, now=now_dt)
    stats = {
        "rows": len(rows),
        "periods": sorted({_iso(r.get("report_period")) for r in rows
                           if _iso(r.get("report_period"))}, reverse=True),
        "managers_found": summary.get("unique_managers_found"),
        "expected_managers": summary.get("expected_managers"),
        "coverage_quality": summary.get("coverage_quality"),
        "gate_basis": summary.get("gate_basis"),
        "anchor_period": summary.get("anchor_period"),
        "provisional_periods": signal.get("provisional_periods") if isinstance(signal, dict) else None,
    }
    managers = {
        "found": summary.get("unique_managers_found"),
        "expected": summary.get("expected_managers"),
        "coverage_quality": summary.get("coverage_quality"),
        "anchor_period": summary.get("anchor_period"),
    }
    return {
        "ticker": ticker,
        "as_of": as_of,
        "signal_json": _json_dump(summary),
        "holders_json": _json_dump(holders),
        "flow_json": _json_dump(flow),
        "flow_sampling_json": _json_dump(sampling),
        "fetch_stats_json": _json_dump(stats),
        "managers_json": _json_dump(managers),
    }


def insider_summary_row(ticker: str, as_of: date, rows: Sequence[Row]) -> Row:
    """One gold.insider_summary row (summary/open-market/window)."""
    summary = insider_summary(rows)
    open_market = [r for r in rows
                   if r.get("tx_code") in ("P", "S") and not r.get("is_10b5_1")]
    open_market.sort(key=lambda r: _iso(r.get("transaction_date")) or "",
                     reverse=True)
    window = {"scope": "trailing_8q", "quarters": 8, "as_of": _iso(as_of)}
    return {
        "ticker": ticker,
        "as_of": as_of,
        "summary_json": _json_dump(summary),
        "open_market_json": _json_dump(open_market),
        "window_json": _json_dump(window),
    }


def basic_alerts(
    ratios: Sequence[Dict[str, Any]],
    growth: Sequence[Dict[str, Any]],
    insider: Optional[Dict[str, Any]] = None,
    institutional: Optional[Dict[str, Any]] = None,
) -> List[Dict[str, Any]]:
    """Small deterministic alert set; the reference alert suite is larger."""
    out: List[Dict[str, Any]] = []
    by_ratio = {r.get("Ratio"): r.get("Value") for r in ratios}
    if (by_ratio.get("Net Margin") is not None
            and by_ratio["Net Margin"] < 0):
        out.append({"category": "Profitability", "severity": "HIGH",
                    "message": f"Negative net margin ({by_ratio['Net Margin']:.1%}) - company is unprofitable"})
    for g in growth:
        if g.get("Metric") == "Revenue" and g.get("YoY Change (%)") is not None \
                and g["YoY Change (%)"] < 0:
            out.append({"category": "Growth", "severity": "MEDIUM",
                        "message": f"Revenue declining YoY ({g['YoY Change (%)']:.1f}%)"})
    if (by_ratio.get("Debt to Equity") is not None
            and by_ratio["Debt to Equity"] > 2.0):
        out.append({"category": "Solvency", "severity": "HIGH",
                    "message": f"High debt-to-equity ({by_ratio['Debt to Equity']:.2f}x)"})
    if (by_ratio.get("Interest Coverage") is not None
            and by_ratio["Interest Coverage"] < 1.5):
        out.append({"category": "Solvency", "severity": "HIGH",
                    "message": f"Low interest coverage ({by_ratio['Interest Coverage']:.2f}x)"})
    if insider and insider.get("signal") == "BEARISH":
        out.append({"category": "Insider", "severity": "MEDIUM",
                    "message": "Net discretionary insider selling"})
    if institutional and institutional.get("signal") == "OUTFLOW":
        out.append({"category": "Institutional", "severity": "MEDIUM",
                    "message": "Institutional 13F net outflow"})
    return out


def builder_inputs_row(
    ticker: str,
    as_of: date,
    schema_version: str,
    *,
    ratios: Any = None,
    growth: Any = None,
    benchmarks: Any = None,
    quarterly: Any = None,
    insider_frame: Any = None,
    inst_holders: Any = None,
    inst_flow: Any = None,
    inst_flow_sampling: Any = None,
    peer_comp: Any = None,
    peer_pct: Any = None,
    checks: Any = None,
    alerts: Any = None,
    valuation: Any = None,
    notes: Any = None,
) -> Dict[str, Any]:
    def dump(value: Any) -> Optional[str]:
        if value is None:
            return None
        return json.dumps(value, default=str, separators=(",", ":"))

    return {
        "ticker": ticker,
        "as_of": as_of,
        "schema_version": schema_version,
        "ratios_json": dump(ratios),
        "growth_json": dump(growth),
        "benchmarks_json": dump(benchmarks),
        "quarterly_json": dump(quarterly),
        "insider_frame_json": dump(insider_frame),
        "inst_holders_json": dump(inst_holders),
        "inst_flow_json": dump(inst_flow),
        "inst_flow_sampling_json": dump(inst_flow_sampling),
        "peer_comp_json": dump(peer_comp),
        "peer_pct_json": dump(peer_pct),
        "checks_json": dump(checks),
        "alerts_json": dump(alerts),
        "valuation_json": dump(valuation),
        "notes_json": dump(notes),
    }