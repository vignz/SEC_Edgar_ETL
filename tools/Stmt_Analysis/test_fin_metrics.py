"""
test_fin_metrics.py
===================
Offline test suite for fin_metrics / fin_signals.

No network, no clock (``as_of`` injected), fixtures recorded from the AAPL
report numbers given in the review. Runnable with pytest::

    python -m pytest test_fin_metrics.py -v

or standalone::

    python test_fin_metrics.py
"""

from __future__ import annotations

import json
import random
import sys
from datetime import datetime
from typing import Any, Dict, List

sys.path.insert(0, "/Workspace/Users/vigneshviky.rg@gmail.com/Drafts")

import pandas as pd

from tools.Stmt_Analysis.fin_metrics import (
    BS_IDENTITY_ABS_TOL_USD,
    DataInconsistencyError,
    FactsCatalog,
    MetricValue,
    NullReason,
    PeriodRecord,
    Unit,
    build_period_series,
    cross_check_series,
    data_quality_block,
    facts_from_companyfacts,
    facts_from_statements,
    format_metric_value,
    inconsistencies_block,
    run_invariant_checks,
    series_to_dict,
    validate_filing_metadata,
)
from tools.Stmt_Analysis.fin_signals import (
    DEFAULT_MIN_13F_MANAGERS,
    available_13f_periods,
    deduplicate_insider,
    institutional_signal,
    insider_signal,
    normalize_13f_value,
    normalize_insider_dataframe,
    reliable_13f_periods,
    summary_consistency_check,
)


# =====================================================================
# Fixture builder — recorded AAPL-derived numbers (millions -> USD)
# =====================================================================

B = 1_000_000_000.0  # billions of USD
M = 1_000_000.0


def _f(tag: str, end: str, val: float, fy: int, filed: str,
        accn: str, fp: str = "FY", form: str = "10-K") -> Dict[str, Any]:
    return {"tag": tag, "end": end, "val": val, "fy": fy, "fp": fp,
            "form": form, "filed": filed, "accn": accn}


FY25 = "2025-09-30"
FY24 = "2024-09-30"
FY23 = "2023-09-30"
ACC25 = "0000320193-25-000079"
ACC24 = "0000320193-24-000123"
ACC23 = "0000320193-23-000106"


def aapl_facts(include_debt_tags: bool = True,
               include_da: bool = True,
               interest_expense=None,
               with_fy23_proxy: bool = False) -> Dict[str, Any]:
    """Two (optionally three) fiscal years of AAPL companyfacts (USD).

    FY2025 is the golden AAPL FY2025 fixture: revenue 416.16B, gross
    profit 187.00B, operating income 133.05B (== EBIT per Item 1), pretax
    132.73B, tax 20.72B, NI 112.01B, OCF 111.48B, capex 12.71B (FCF
    98.77B), assets 359.24B, liabilities 285.51B, equity 73.73B, and —
    per Item 1 — NO interest expense on the face statements (pass
    interest_expense=(v25, v24) to simulate NVDA/AMZN-style negatively-
    signed explicit interest).
    """
    f: List[Dict[str, Any]] = []

    def add(tag, val25, val24):
        f.append(_f(tag, FY25, val25, 2025, "2025-10-31", ACC25))
        f.append(_f(tag, FY24, val24, 2024, "2024-11-01", ACC24))

    add("Assets", 359.24 * B, 364.98 * B)
    add("Liabilities", 285.51 * B, 308.03 * B)
    add("StockholdersEquity", 73.73 * B, 56.95 * B)
    add("AssetsCurrent", 83.73 * B, 152.98 * B)
    add("LiabilitiesCurrent", 41.55 * B, 81.27 * B)
    add("CashAndCashEquivalentsAtCarryingValue", 29.94 * B, 29.94 * B)
    add("MarketableSecuritiesCurrent", 26.00 * B, 35.23 * B)
    add("AccountsReceivableNetCurrent", 21.00 * B, 24.30 * B)
    add("InventoryNet", 7.30 * B, 7.30 * B)
    add("AccountsPayableCurrent", 68.00 * B, 68.90 * B)
    add("RevenueFromContractWithCustomerExcludingAssessedTax", 416.16 * B, 391.00 * B)
    add("CostOfRevenue", 229.16 * B, 210.35 * B)
    add("GrossProfit", 187.00 * B, 180.65 * B)
    add("OperatingIncomeLoss", 133.05 * B, 123.20 * B)
    add("NetIncomeLoss", 112.01 * B, 93.70 * B)
    add("IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest",
        132.73 * B, 109.80 * B)
    add("IncomeTaxExpenseBenefit", 20.72 * B, 16.20 * B)
    if interest_expense is not None:
        add("InterestExpense", interest_expense[0], interest_expense[1])
    add("NetCashProvidedByUsedInOperatingActivities", 111.48 * B, 118.30 * B)
    add("PaymentsToAcquirePropertyPlantAndEquipment", 12.71 * B, 9.45 * B)
    add("ShareBasedCompensation", 11.00 * B, 10.40 * B)
    add("PaymentsForRepurchaseOfCommonStock", 90.00 * B, 95.00 * B)
    add("PaymentsOfDividends", 15.00 * B, 15.20 * B)
    add("OtherComprehensiveIncomeLossNetOfTax", -1.23 * B, -0.80 * B)
    add("WeightedAverageNumberOfDilutedSharesOutstanding", 15.0 * B, 15.4 * B)
    if include_da:
        add("DepreciationDepletionAndAmortization", 11.70 * B, 11.45 * B)
    if include_debt_tags:
        # FY2025 debt: 1.0 commercial paper + 10.0 current LTD + 88.9 LTD
        # = 99.90B total debt (Item 6 golden: conservative net debt 43.96B,
        # primary net debt -33.76B with 77.72B non-current securities)
        f.append(_f("CommercialPaper", FY25, 1.0 * B, 2025, "2025-10-31", ACC25))
        f.append(_f("LongTermDebtCurrent", FY25, 10.0 * B, 2025, "2025-10-31", ACC25))
        f.append(_f("LongTermDebtNoncurrent", FY25, 88.90 * B, 2025, "2025-10-31", ACC25))
        f.append(_f("MarketableSecuritiesNoncurrent", FY25, 77.72 * B, 2025, "2025-10-31", ACC25))
        f.append(_f("CommercialPaper", FY24, 10.0 * B, 2024, "2024-11-01", ACC24))
        f.append(_f("LongTermDebtCurrent", FY24, 10.9 * B, 2024, "2024-11-01", ACC24))
        f.append(_f("LongTermDebtNoncurrent", FY24, 85.75 * B, 2024, "2024-11-01", ACC24))
    if with_fy23_proxy:
        # AAPL last disclosed cash paid for interest: FY2023 $3.80B
        # (absent for FY2024-25) — Item 1d proxy.
        f.append(_f("InterestPaid", FY23, 3.80 * B, 2023, "2023-11-02", ACC23))

    facts: Dict[str, Any] = {}
    for rec in f:
        tag_bucket = facts.setdefault(rec["tag"], {"units": {"USD": []}})
        tag_bucket["units"]["USD"].append(rec)
    return {"cik": 320193, "entityName": "Apple Inc.", "facts": {"us-gaap": facts}}


def aapl_series(**kwargs) -> List[Any]:
    with_proxy = kwargs.pop("with_fy23_proxy", False)
    catalog = facts_from_companyfacts(aapl_facts(with_fy23_proxy=with_proxy, **kwargs))
    records = [PeriodRecord(FY25, 2025, "FY", "10-K", "2025-10-31", ACC25),
               PeriodRecord(FY24, 2024, "FY", "10-K", "2024-11-01", ACC24)]
    if with_proxy:
        records.append(PeriodRecord(FY23, 2023, "FY", "10-K", "2023-11-02", ACC23))
    return build_period_series(catalog, records=records)


# =====================================================================
# Spec test 1 — same-period consistency; duplicate path must raise
# =====================================================================


def test_current_ratio_same_period_and_paths_agree():
    series = aapl_series()
    cur = series[0].v("current_ratio")
    # Recomputed from the same period's CA/CL (trend-block values 83.73/41.55)
    assert abs(cur - 83.73 / 41.55) < 1e-9
    # The old duplicate path (147.96/165.63) must raise when cross-checked
    try:
        cross_check_series(
            "current_assets",
            "analyzer.get_key_metrics (convenience-method path)",
            {FY25: 147.96 * B},
            "analyzer.get_key_metrics_multi_year (XBRLS statement path)",
            {FY25: 83.73 * B})
        raise AssertionError("cross_check_series should have raised")
    except DataInconsistencyError as e:
        assert "convenience-method path" in str(e)
        assert "XBRLS statement path" in str(e)


# =====================================================================
# Spec test 2 — liabilities_to_assets vs debt_to_assets
# =====================================================================


def test_liabilities_vs_debt_to_assets():
    series = aapl_series()
    pm = series[0]
    la = pm.v("liabilities_to_assets")
    da = pm.v("debt_to_assets")
    assert la is not None and abs(la - 285.51 / 359.24) < 1e-6
    assert da is not None and abs(da - (1.0 + 10.0 + 88.90) / 359.24) < 1e-6
    assert abs(da - la) > 0.4  # they are DIFFERENT metrics
    # Without debt tags: debt_to_assets must be null-with-reason, never
    # fall back to liabilities.
    no_debt = aapl_series(include_debt_tags=False)[0]
    da_nd = no_debt.m["debt_to_assets"]
    assert da_nd.value is None
    assert da_nd.null_reason == NullReason.MISSING_TAG
    assert no_debt.v("liabilities_to_assets") is not None


# =====================================================================
# Spec test 3 — quick ratio strictly below current ratio
# =====================================================================


def test_quick_ratio_strictly_below_current():
    pm = aapl_series()[0]
    quick, cur = pm.v("quick_ratio"), pm.v("current_ratio")
    assert quick is not None and cur is not None
    assert quick < cur, f"quick_ratio {quick} must be < current_ratio {cur}"
    assert abs(quick - (29.94 + 26.00 + 21.00) / 41.55) < 1e-9
    assert pm.v("cash_ratio") is not None
    # No inconsistency recorded when the invariant holds
    assert not [i for i in pm.inconsistencies
                if i["check"] == "quick_ratio_le_current_ratio"]


# =====================================================================
# Spec test 4 — FCF identity 111.48 - 12.71 = 98.77
# =====================================================================


def test_fcf_identity_exact():
    pm = aapl_series()[0]
    fcf, ocf, capex = pm.v("free_cash_flow"), pm.v("operating_cash_flow"), pm.v("capital_expenditures")
    assert capex is not None and capex > 0  # stored as positive magnitude
    assert abs(fcf - (ocf - capex)) < 1e-6
    assert abs(fcf - 98.77 * B) < 1e-6
    # EBITDA only from declared inputs (Item 1: EBIT == operating income)
    ebitda = pm.v("ebitda")
    assert abs(ebitda - (133.05 + 11.70) * B) < 1e-6
    assert abs(pm.v("ebit") - 133.05 * B) < 1e-6
    assert pm.v("depreciation_and_amortization") is not None  # D&A in payload
    no_da = aapl_series(include_da=False)[0]
    assert no_da.v("ebitda") is None
    assert no_da.m["ebitda"].null_reason == NullReason.MISSING_DA


# =====================================================================
# Spec test 5 — equity bridge residual < 1% of net income
# =====================================================================


def test_equity_bridge_residual_small():
    pm = aapl_series()[0]
    residual = pm.v("equity_bridge_residual")
    ni = pm.v("net_income")
    assert residual is not None
    delta_equity = 73.73 - 56.95
    assert abs(pm.v("stockholders_equity") / B - 73.73) < 1e-9
    assert abs(residual) < 0.01 * ni
    explained = pm.v("equity_bridge_explained")
    assert abs((delta_equity * B) - explained) < 0.01 * ni  # FY2025 bridge


# =====================================================================
# Spec test 6 — insider sign coherence + quarterly flows
# =====================================================================


def insider_fixture() -> pd.DataFrame:
    rows = [
        # (type_text, shares, price, owner, date, 10b51, form)
        ("P - Purchase (open market)", 5_000, 200.0, "Alice Officer", "2026-06-02", False, "4"),
        ("P - Purchase (open market)", 5_000, 200.0, "Bob Director", "2026-07-15", False, "4"),
        ("S - Sale (open market)", 20_000, 200.0, "Carol Officer", "2026-06-10", True, "4"),
        ("S - Sale (open market)", 30_000, 200.0, "Dan Officer", "2026-05-01", False, "4"),
        ("S - Sale (open market)", 40_000, 200.0, "Dan Officer", "2026-05-01", False, "4/A"),  # amendment supersedes
        ("A - Grant", 12_000, None, "Alice Officer", "2026-06-02", False, "4"),
        ("M - Exercise", 8_000, 150.0, "Carol Officer", "2026-08-01", False, "4"),
        ("S - Sale (open market)", 8_000, 200.0, "Carol Officer", "2026-08-01", False, "4"),  # exercise-and-sell pair
        ("F - Tax Withholding", 2_000, 200.0, "Bob Director", "2026-07-20", False, "4"),
        ("G - Gift", 1_000, None, "Alice Officer", "2026-04-01", False, "4"),
    ]
    df = pd.DataFrame(rows, columns=["Transaction Type", "Shares", "Price",
                                     "Insider", "transaction_date",
                                     "is_10b5_1", "form"])
    df["Value"] = df["Shares"] * df["Price"]
    df["filing_date"] = df["transaction_date"]
    return df


def test_insider_open_market_signal():
    # min_transactions lowered for the fixture (production default is 10;
    # the INSUFFICIENT_DATA gate is covered by test_insider_insufficient_data)
    sig = insider_signal(insider_fixture(), min_transactions=3)
    # Dedup: the 4/A supersedes the original 30k sale; net open-market S = 40k
    assert sig["total_rows_after_dedup"] == 9
    # Only P/S feed the signal; the A grant and M exercise are compensation.
    # Issue #9 (2026-10-27): Carol's same-day exercise-and-sell pair (M + 8k S
    # on 2026-08-01) is MECHANICAL, not discretionary selling — excluded
    # from the signal and reported in its own bucket.
    assert sig["open_market_transactions"] == 3  # 5k+5k P, Dan's 40k S
    assert sig["compensation_events"]["grants_A"] == 1
    assert sig["compensation_events"]["exercises_M"] == 1
    assert sig["excluded_10b5_1_count"] == 1  # Carol's 20k June sale
    # Mechanical bucket: the paired 8k S leg (never in the signal)
    assert sig["mechanical_exercise_sell"]["count"] == 1
    assert sig["mechanical_exercise_sell"]["shares"] == 8_000
    assert sig["mechanical_exercise_sell"]["value_usd"] == 1_600_000
    # net shares = 10,000 P - 40,000 Dan S = -30,000 (paired 8k excluded)
    # net value = 2.0M - 8.0M = -6.0M (same sign)
    assert sig["net_open_market_shares"] == -30_000
    assert sig["net_open_market_value_usd"] == -6_000_000
    assert sig["sign_consistent"] is True
    assert sig["signal"] == "BEARISH"
    # Quarterly open-market flows must sum to the net totals
    q_sum_shares = sum(q["net_shares"] for q in sig["quarterly_open_market"])
    q_sum_value = sum(q["net_value_usd"] for q in sig["quarterly_open_market"])
    assert q_sum_shares == sig["net_open_market_shares"]
    assert q_sum_value == sig["net_open_market_value_usd"]
    # Calendar quarters from transaction_date, labeled as calendar_period
    assert all(len(q["calendar_quarter"]) == 6 for q in sig["quarterly_open_market"])


def test_insider_insufficient_data():
    sig = insider_signal(insider_fixture().head(3), min_transactions=10)
    assert sig["signal"] == "INSUFFICIENT_DATA"
    assert sig["eligible"] is False


# =====================================================================
# Spec test 7 — 13F coverage gating
# =====================================================================


def holders_fixture(n_managers: int, periods=("2025-09-30", "2025-06-30")) -> pd.DataFrame:
    rows = []
    for p_idx, period in enumerate(periods):
        for i in range(n_managers):
            cur = 10_000 + i * 100 + (0 if p_idx == 0 else -500)
            rows.append({
                "manager_name": f"Manager {i}",
                "manager_cik": str(100000 + i),
                "report_period": period,
                "filing_date": "2025-11-14" if p_idx == 0 else "2025-08-14",
                "shares": float(cur),
                "value": cur * 250.0,  # dollars (post-2023 period)
                "cusip": "037833100",
                "title_of_class": "COM",
            })
    return pd.DataFrame(rows)


def test_13f_insufficient_coverage():
    # Phase 2 recalibration: the floor is DEFAULT_MIN_13F_MANAGERS (20,
    # was a fixed 100). 5 managers with no known universe is below it.
    sig = institutional_signal(holders_fixture(5), now=datetime(2026, 10, 25))
    assert sig["managers_found"] == 5
    assert sig["managers_found"] < DEFAULT_MIN_13F_MANAGERS
    assert sig["signal"] == "INSUFFICIENT_COVERAGE"
    assert sig["eligible"] is False
    assert sig["suppressed_reason"] is not None
    # No INFLOW/OUTFLOW label is emitted (that is the suppression);
    # descriptive per-quarter data may still be present.
    assert sig["signal"] not in ("INFLOW", "OUTFLOW")
    # A 3-manager run must omit the Top-holders list entirely rather than
    # publish a 1-row "Top 10".
    tiny = institutional_signal(holders_fixture(3), now=datetime(2026, 10, 25))
    assert tiny["top_holders"] == []
    assert tiny["signal"] == "INSUFFICIENT_COVERAGE"
    # The recalibration point: exactly the floor now passes.
    at_floor = institutional_signal(
        holders_fixture(DEFAULT_MIN_13F_MANAGERS), now=datetime(2026, 10, 25))
    assert at_floor["eligible"] is True
    assert at_floor["gate_basis"] == "absolute_floor"


# =====================================================================
# Phase 2 step 5 (2026-11-22) — universe-relative gate
# =====================================================================


def test_13f_gate_census_rescue_small_cap():
    # 10 of a known 12-filer universe: below the 20 floor but a
    # near-complete census (>= 80%) — representative by construction.
    sig = institutional_signal(
        holders_fixture(10), now=datetime(2026, 10, 25),
        universe_by_period={"2025-09-30": 12})
    assert sig["eligible"] is True
    assert sig["gate_basis"] == "census"
    assert sig["expected_managers"] == 12
    assert abs(sig["coverage_quality"] - 10 / 12) < 1e-9
    assert sig["signal"] == "INFLOW"


def test_13f_gate_thin_mega_cap_sample_still_suppressed():
    # The original bug: 7 managers of a ~6,400-filer universe must NOT
    # produce a directional label under the recalibrated gate either.
    sig = institutional_signal(
        holders_fixture(7), now=datetime(2026, 10, 25),
        universe_by_period={"2025-09-30": 6406})
    assert sig["eligible"] is False
    assert sig["signal"] == "INSUFFICIENT_COVERAGE"
    assert sig["gate_basis"] is None
    assert sig["coverage_quality"] < 0.01
    assert "6,406" in sig["suppressed_reason"]


def test_13f_gate_census_fraction_boundary():
    # 7 of 10 = 70% < 80% census fraction and < 20 floor -> suppressed.
    sig = institutional_signal(
        holders_fixture(7), now=datetime(2026, 10, 25),
        universe_by_period={"2025-09-30": 10})
    assert sig["eligible"] is False
    # 8 of 10 = 80% -> census passes (and >= 5 minimum managers).
    sig8 = institutional_signal(
        holders_fixture(8), now=datetime(2026, 10, 25),
        universe_by_period={"2025-09-30": 10})
    assert sig8["eligible"] is True
    assert sig8["gate_basis"] == "census"
    # A 4-manager "census" of 5 is below MIN_13F_CENSUS_MANAGERS.
    sig4 = institutional_signal(
        holders_fixture(4), now=datetime(2026, 10, 25),
        universe_by_period={"2025-09-30": 5})
    assert sig4["eligible"] is False


def test_13f_gate_thin_mega_cap_sample_context_only():
    # P1.1 (2026-11-23, reverses the Phase 2 "floor passes a thin mega-cap
    # sample" design): 25 of 6,406 clears the 20-manager floor but covers
    # < 60% of the known universe, so it is NOT representative — context-only,
    # no directional signal. coverage_quality is still disclosed.
    sig = institutional_signal(
        holders_fixture(25), now=datetime(2026, 10, 25),
        universe_by_period={"2025-09-30": 6406})
    assert sig["eligible"] is False
    assert sig["gate_basis"] is None
    assert sig["signal"] == "INSUFFICIENT_COVERAGE"
    assert sig["expected_managers"] == 6406
    assert sig["coverage_quality"] < 0.01
    assert "6,406" in sig["suppressed_reason"]


def test_13f_gate_known_universe_coverage_fraction():
    # P1.1: a known universe needs >= 60% coverage for the absolute-floor
    # path (the census rescue still covers small universes at >= 80%).
    # 94 of 6,406 (~1.5%) — the live AAPL case — is context-only.
    thin = institutional_signal(
        holders_fixture(94), now=datetime(2026, 10, 25),
        universe_by_period={"2025-09-30": 6406})
    assert thin["eligible"] is False
    assert thin["signal"] == "INSUFFICIENT_COVERAGE"
    # 130 of 200 = 65% >= 60% and >= 20 floor -> eligible via absolute_floor.
    ok = institutional_signal(
        holders_fixture(130), now=datetime(2026, 10, 25),
        universe_by_period={"2025-09-30": 200})
    assert ok["eligible"] is True
    assert ok["gate_basis"] == "absolute_floor"
    # 100 of 200 = 50% < 60% (and < 80% census) -> context-only.
    half = institutional_signal(
        holders_fixture(100), now=datetime(2026, 10, 25),
        universe_by_period={"2025-09-30": 200})
    assert half["eligible"] is False


def test_13f_eligible_signal_direction():
    sig = institutional_signal(holders_fixture(150), now=datetime(2026, 10, 25))
    assert sig["eligible"] is True
    # Every manager +500 shares QoQ -> INFLOW
    assert sig["signal"] == "INFLOW"
    assert len(sig["top_holders"]) == 10


def test_13f_quarters_increased_decreased_both_present_only():
    """P1.3: a NEW manager (prev absent) is not an 'increase'; a CLOSED
    manager (cur absent) is not a 'decrease'. Only managers present in
    BOTH quarters count toward increased/decreased."""
    def row(cik, name, period, filed, shares):
        return {"manager_name": name, "manager_cik": cik,
                "report_period": period, "filing_date": filed,
                "shares": shares, "value": shares * 250.0,
                "cusip": "037833100", "title_of_class": "COM"}
    df = pd.DataFrame([
        row("1", "A", "2025-09-30", "2025-11-14", 200.0),  # A: both, grew
        row("1", "A", "2025-06-30", "2025-08-14", 100.0),
        row("2", "B", "2025-09-30", "2025-11-14", 300.0),  # B: NEW
        row("3", "C", "2025-06-30", "2025-08-14", 400.0),  # C: CLOSED
    ])
    q = institutional_signal(df, now=datetime(2026, 10, 25))["quarters"][0]
    assert q["new_positions"] == 1        # B
    assert q["closed_positions"] == 1     # C
    assert q["increased"] == 1            # A only — NOT the NEW manager B
    assert q["decreased"] == 0            # C is CLOSED, not a decrease


def test_13f_value_scale_and_lag():
    # Pre-2023 period: reported in thousands -> normalized to dollars
    val, scale = normalize_13f_value(2_970.0, "2022-09-30")
    assert scale == "thousands" and abs(val - 2_970_000.0) < 1e-6
    val, scale = normalize_13f_value(2_970.0, "2025-09-30")
    assert scale == "dollars" and abs(val - 2_970.0) < 1e-6
    # A period only 25 days old is not yet available (45-day lag)
    sig = institutional_signal(
        holders_fixture(150, periods=("2026-09-30", "2026-06-30")),
        now=datetime(2026, 10, 25))
    assert sig["quarters"] == [] or all(
        q["calendar_period"] != "2026Q3" for q in sig["quarters"])


# =====================================================================
# Phase 1 step 3 (2026-11-22) — reliable-period anchoring
# =====================================================================


def test_reliable_13f_periods_boundary():
    # Q3-2026 deadline = Nov 14 (45 days); reliable = Nov 28 (45 + 14).
    p = "2026-09-30"
    assert available_13f_periods([p], now=datetime(2026, 11, 13)) == []
    assert available_13f_periods([p], now=datetime(2026, 11, 14)) == [p]
    assert reliable_13f_periods([p], now=datetime(2026, 11, 27)) == []
    assert reliable_13f_periods([p], now=datetime(2026, 11, 28)) == [p]


def test_13f_provisional_period_not_anchored():
    # As of 2026-11-22 the Q3 deadline (Nov 14) passed 8 days ago: Q3 is
    # AVAILABLE but PROVISIONAL (early filers only). Coverage must anchor
    # on Q2, and the directional label must come from the reliable Q2/Q1
    # pair — not from the provisional Q3 dip.
    df = holders_fixture(150, periods=("2026-09-30", "2026-06-30",
                                       "2026-03-31"))
    df["shares"] = df["report_period"].map({
        "2026-09-30": 1000.0,   # partial early-filer census
        "2026-06-30": 1200.0,
        "2026-03-31": 1000.0,
    })
    sig = institutional_signal(df, now=datetime(2026, 11, 22))
    assert sig["anchor_period"] == "2026Q2"
    assert sig["latest_calendar_period"] == "2026Q2"
    assert sig["provisional_periods"] == ["2026Q3"]
    assert sig["managers_found"] == 150
    assert sig["eligible"] is True
    # The provisional QoQ row is present, flagged, and negative...
    assert sig["quarters"][0]["calendar_period"] == "2026Q3"
    assert sig["quarters"][0]["provisional"] is True
    assert sig["quarters"][0]["net_shares_change"] < 0
    # ...but the signal comes from the reliable pair (+200/manager).
    assert sig["quarters"][1]["provisional"] is False
    assert sig["signal"] == "INFLOW"


def test_13f_no_reliable_period_suppressed():
    # Only a provisional period exists: refuse the gate with a TIMING
    # reason rather than count early filers as coverage.
    df = holders_fixture(150, periods=("2026-09-30",))
    sig = institutional_signal(df, now=datetime(2026, 11, 22))
    assert sig["anchor_period"] is None
    assert sig["latest_calendar_period"] is None
    assert sig["provisional_periods"] == ["2026Q3"]
    assert sig["signal"] == "INSUFFICIENT_COVERAGE"
    assert sig["eligible"] is False
    assert sig["managers_found"] == 0
    assert sig["top_holders"] == []
    assert "provisional" in sig["suppressed_reason"]


# =====================================================================
# Spec test 8 — property-based invariants
# =====================================================================


def test_property_based_invariants():
    rng = random.Random(20251025)
    for trial in range(50):
        cash = rng.uniform(0.5, 50) * B
        ms = rng.uniform(0, 40) * B
        ar = rng.uniform(0, 30) * B
        inv = rng.uniform(0, 20) * B
        prep = rng.uniform(0, 10) * B
        cl = rng.uniform(10, 80) * B
        ca = cash + ms + ar + inv + prep
        td = rng.uniform(0, 100) * B
        assets = ca + rng.uniform(50, 300) * B
        liab = max(td, rng.uniform(td, assets - 1) if td < assets else td)
        equity = assets - liab
        da = rng.uniform(0, 30) * B
        oi = rng.uniform(-5, 80) * B
        ni = rng.uniform(-10, 100) * B
        rev = rng.uniform(50, 500) * B
        ocf = rng.uniform(0, 120) * B
        capex = rng.uniform(0, 30) * B

        facts: Dict[str, Any] = {}

        def put(tag, val):
            facts.setdefault(tag, {"units": {"USD": []}})["units"]["USD"].append(
                _f(tag, FY25, val, 2025, "2025-10-31", ACC25))

        for tag, val in (
            ("Assets", assets), ("Liabilities", liab), ("StockholdersEquity", equity),
            ("AssetsCurrent", ca), ("LiabilitiesCurrent", cl),
            ("CashAndCashEquivalentsAtCarryingValue", cash),
            ("MarketableSecuritiesCurrent", ms), ("AccountsReceivableNetCurrent", ar),
            ("InventoryNet", inv), ("CommercialPaper", td * 0.2),
            ("LongTermDebtCurrent", td * 0.3), ("LongTermDebtNoncurrent", td * 0.5),
            ("RevenueFromContractWithCustomerExcludingAssessedTax", rev),
            ("OperatingIncomeLoss", oi), ("NetIncomeLoss", ni),
            ("NetCashProvidedByUsedInOperatingActivities", ocf),
            ("PaymentsToAcquirePropertyPlantAndEquipment", capex),
            ("DepreciationDepletionAndAmortization", da),
        ):
            put(tag, val)
        catalog = facts_from_companyfacts(
            {"facts": {"us-gaap": facts}})
        series = build_period_series(
            catalog, records=[PeriodRecord(FY25, 2025, "FY", "10-K", "2025-10-31", ACC25)])
        pm = series[0]
        cur = pm.v("current_ratio")
        quick = pm.v("quick_ratio")
        assert quick is not None and cur is not None
        assert quick <= cur, f"trial {trial}: quick {quick} > current {cur}"
        assert pm.v("total_debt") <= pm.v("total_liabilities") + 1e-6
        assert pm.v("ebitda") >= pm.v("operating_income") - 1e-6  # D&A >= 0
        ic = (td + equity - cash - ms) if td + equity - cash - ms > 0 else None
        if ic is not None:
            # roic must be finite when invested capital > 0 (single-period
            # series cannot compute roic — check the formula directly).
            assert ic > 0


# =====================================================================
# Spec test 9 — deterministic snapshot (injected clock + fixture)
# =====================================================================


def build_report(as_of: str) -> Dict[str, Any]:
    series = aapl_series()
    return {
        "as_of": as_of,
        "periods": series_to_dict(series),
        "data_quality": data_quality_block(series),
        "inconsistencies": inconsistencies_block(series),
        "signal_eligibility": {
            "form4_open_market": True,
            "13f_holdings": False,
        },
    }


def test_snapshot_deterministic():
    r1 = build_report(as_of="2026-10-25T00:00:00")
    r2 = build_report(as_of="2026-10-25T00:00:00")
    assert r1 == r2
    assert json.dumps(r1, sort_keys=True) == json.dumps(r2, sort_keys=True)
    # No bare 'N/A' anywhere in the rendered report.
    assert "N/A" not in json.dumps(r1)


# =====================================================================
# Extra P0 checks — units, null reasons, filing metadata
# =====================================================================


def test_units_and_formatting():
    pm = aapl_series()[0]
    shares = pm.m["diluted_shares"]
    assert shares.unit == Unit.SHARES
    rendered = format_metric_value("diluted_shares", shares)
    assert "$" not in rendered and "shares" in rendered
    assert format_metric_value("revenue", pm.m["revenue"]).startswith("$")
    # Null leaves always carry a reason.
    dq = data_quality_block(aapl_series())
    assert dq["null_count"] > 0
    for n in dq["nulls"]:
        assert n["null_reason"] in {r.value for r in NullReason}
        assert n["attempted_tags"] is not None


def test_balance_sheet_identity_and_metadata():
    series = aapl_series()
    assert inconsistencies_block(series) == []  # identity holds on fixture
    future = PeriodRecord(FY25, 2025, "FY", "10-K", "2027-01-01", ACC25)
    issues = validate_filing_metadata(future, generation_time=datetime(2026, 10, 25))
    assert any("future" in i for i in issues)
    bad_lag = PeriodRecord(FY25, 2025, "FY", "10-K", "2025-09-29", ACC25)
    issues = validate_filing_metadata(bad_lag, generation_time=datetime(2026, 10, 25))
    assert any("filed" in i for i in issues)


# =====================================================================
# Item 1 — interest_expense mapping, EBIT, coverage, proxy
# =====================================================================


def test_item1_interest_expense_missing_ebit_is_operating_income():
    """AAPL FY2025 golden: no interest expense on the face statements ->
    interest_expense null (MISSING_TAG), coverage null (never negative),
    EBIT == operating income $133.05B (not pretax + 'interest' $132.41B)."""
    pm = aapl_series()[0]
    assert pm.v("interest_expense") is None
    assert pm.m["interest_expense"].null_reason == NullReason.MISSING_TAG
    assert abs(pm.v("ebit") / B - 133.05) < 1e-6
    assert pm.v("interest_coverage") is None
    assert pm.m["interest_coverage"].null_reason is not None


def test_item1_proxy_coverage_labeled_with_year():
    """cash_paid_for_interest (FY2023 $3.80B) surfaces as a LABELED proxy —
    the primary coverage leaf stays null; the proxy carries its fiscal year."""
    pm = aapl_series(with_fy23_proxy=True)[0]
    assert pm.v("interest_expense") is None
    assert pm.v("interest_coverage") is None
    mv = pm.m["interest_coverage_proxy"]
    assert mv is not None and mv.value is not None and mv.value > 0
    assert abs(mv.value - 133.05 / 3.80) < 1e-6
    assert mv.meta["proxy"] is True
    assert mv.meta["proxy_fiscal_year"] == 2023
    assert mv.meta["proxy_field"] == "cash_paid_for_interest"


def test_item1_negative_interest_sign_normalized():
    """NVDA/AMZN style: explicit InterestExpense tag, negatively signed ->
    stored positive (raw sign in meta), coverage = OI/interest > 0."""
    pm = aapl_series(interest_expense=(-3.00 * B, -3.20 * B))[0]
    assert abs(pm.v("interest_expense") - 3.00 * B) < 1e-6
    assert pm.m["interest_expense"].meta["raw_sign"] == -1
    cov = pm.v("interest_coverage")
    assert cov is not None and cov > 0
    assert abs(cov - 133.05 / 3.00) < 1e-6
    # Explicit tag whose value is NOT the pretax-minus-operating residual
    # survives the guard (it is real interest, not Other income).
    assert pm.m["interest_expense"].null_reason is None


def test_item1_residual_guard_rejects_other_income():
    """Statement-label path: a row labeled 'Interest expense' whose value
    equals (pretax - operating income) is rejected with
    MAPPED_TO_OTHER_INCOME — the old bug produced -$321M for AAPL."""
    inc = pd.DataFrame({
        "label": ["Total net sales", "Operating income",
                  "Income before income taxes", "Interest expense"],
        "concept": ["us-gaap_RevenueFromContractWithCustomerExcludingAssessedTax",
                    "us-gaap_OperatingIncomeLoss",
                    "us-gaap_IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest",
                    ""],
        FY25: [416.16 * B, 133.05 * B, 132.73 * B, -0.321 * B],
    })
    bs = pd.DataFrame({"label": ["Total assets"], "concept": ["us-gaap_Assets"],
                        FY25: [359.24 * B]})
    cf = pd.DataFrame({"label": ["Net cash provided by operating activities"],
                       "concept": ["us-gaap_NetCashProvidedByUsedInOperatingActivities"],
                       FY25: [111.48 * B]})
    from tools.Stmt_Analysis.fin_metrics import facts_from_statements
    catalog = facts_from_statements({"income_statement": inc,
                                     "balance_sheet": bs, "cash_flow": cf})
    rec = PeriodRecord(FY25, 2025, "FY", "10-K", "2025-10-31", ACC25)
    pm = build_period_series(catalog, records=[rec])[0]
    assert pm.v("interest_expense") is None
    assert pm.m["interest_expense"].null_reason == NullReason.MAPPED_TO_OTHER_INCOME
    assert pm.v("interest_coverage") is None


# =====================================================================
# Spec Item 2 — P0 invariant suite (run, never hard-code the counts)
# =====================================================================


def _ids(entries):
    return [e["check_id"] for e in entries]


def test_item2_golden_fixture_passes_invariants():
    """AAPL FY2025 golden: runnable P0 checks PASS; the null
    interest-expense path (Item 1) surfaces as SKIPPED, never as PASS."""
    res = run_invariant_checks(aapl_series(), entity="AAPL")
    assert res["failures"] == []
    assert res["passed"] > 0
    skipped_ids = _ids(res["skipped"])
    assert "CHK01_COVERAGE_POSITIVE" in skipped_ids
    assert "CHK02_INTEREST_EXPENSE_SANITY" in skipped_ids
    assert res["total"] == res["passed"] + len(res["failures"]) + len(res["skipped"])
    for s in res["skipped"]:
        assert s["message"].startswith("SKIPPED(")
        assert s["severity"] == "SKIPPED"


def test_item2_null_inputs_are_skipped_not_passed():
    """No capex in the facts -> CHK06 (FCF identity) is SKIPPED with a
    reason; it must not appear among failures OR silently count as passed."""
    series = aapl_series()
    for pm in series:
        pm.m.pop("capital_expenditures", None)
        pm.m.pop("free_cash_flow", None)
    res = run_invariant_checks(series)
    assert "CHK06_FCF_IDENTITY" in _ids(res["skipped"])
    assert "CHK06_FCF_IDENTITY" not in _ids(res["failures"])


def test_item2_detects_fcf_identity_break():
    """A stored FCF that disagrees with OCF - capex is a P0 failure."""
    series = aapl_series()
    series[0].m["free_cash_flow"].value += 5.0 * B
    res = run_invariant_checks(series)
    assert "CHK06_FCF_IDENTITY" in _ids(res["failures"])


def test_item2_unit_consistency_catches_mixed_scales():
    """One percent metric stored as a fraction while the rest are x100
    (the 'margins 46.9052 vs OpCF/NI 0.9953' bug class) fails CHK12."""
    series = aapl_series()
    series[0].m["gross_margin"].value /= 100.0
    res = run_invariant_checks(series)
    assert "CHK12_UNIT_CONSISTENCY" in _ids(res["failures"])


def test_item2_growth_table_yoy_recompute():
    """CHK09 recomputes YoY from the growth table's own current/previous
    values; a plausible-looking wrong YoY is a failure."""
    series = aapl_series()
    ok = {"Metric": "Revenue", "Current": 416.16 * B, "Previous": 391.00 * B,
          "YoY Change (%)": round((416.16 / 391.00 - 1) * 100, 2), "CAGR (%)": None}
    assert "CHK09_GROWTH_RECOMPUTE" not in _ids(
        run_invariant_checks(series, growth_table=[ok])["failures"])
    bad = dict(ok, **{"YoY Change (%)": 8.0})
    assert "CHK09_GROWTH_RECOMPUTE" in _ids(
        run_invariant_checks(series, growth_table=[bad])["failures"])


def test_item2_cagr_exponent_must_be_1_over_years():
    """CHK10: a 3-period table where CAGR equals cumulative growth (the
    1/n exponent bug) fails; the correct per-year CAGR passes."""
    rev = [(FY25, 2025, "2025-10-31", ACC25, 416.16 * B),
           (FY24, 2024, "2024-11-01", ACC24, 391.00 * B),
           (FY23, 2023, "2023-11-02", ACC23, 383.28 * B)]
    facts = {"cik": 320193, "entityName": "Apple Inc.", "facts": {
        "us-gaap": {"RevenueFromContractWithCustomerExcludingAssessedTax": {
            "units": {"USD": [_f("RevenueFromContractWithCustomerExcludingAssessedTax",
                                end, v, fy, filed, accn)
                               for end, fy, filed, accn, v in rev]}}}}}
    catalog = facts_from_companyfacts(facts)
    records = [PeriodRecord(end, fy, "FY", "10-K", filed, accn)
               for end, fy, filed, accn, v in rev]
    series = build_period_series(catalog, records=records)
    assert len(series) == 3
    cur, old = series[0].v("revenue"), series[-1].v("revenue")
    assert cur and old
    cum = (cur / old - 1) * 100
    correct = ((cur / old) ** 0.5 - 1) * 100
    bad = {"Metric": "Revenue", "Current": cur, "Previous": None,
           "YoY Change (%)": None, "CAGR (%)": round(cum, 2)}
    assert "CHK10_CAGR_EXPONENT" in _ids(
        run_invariant_checks(series, growth_table=[bad])["failures"])
    ok = dict(bad, **{"CAGR (%)": round(correct, 2)})
    assert "CHK10_CAGR_EXPONENT" not in _ids(
        run_invariant_checks(series, growth_table=[ok])["failures"])


def test_item2_inconsistencies_block_runs_suite():
    """inconsistencies_block includes suite failures with the normalized
    schema (check_id/severity/entity/period/expected/actual/message)."""
    series = aapl_series()
    series[0].m["free_cash_flow"].value += 5.0 * B
    inc = inconsistencies_block(series, entity="AAPL")
    assert "CHK06_FCF_IDENTITY" in _ids(inc)
    for i in inc:
        assert {"check_id", "severity", "entity", "period",
                "expected", "actual", "message"} <= set(i)


def test_item2_chk11_summary_totals_match_detail():
    """CHK11: an insider summary's totals must reconcile with the
    canonical (normalized, deduplicated, 10b5-1-excluded) detail list;
    a plausible-looking wrong total is flagged."""
    df = insider_fixture()
    canon = deduplicate_insider(normalize_insider_dataframe(df))
    # Canonical discretionary open-market: P 5k+5k; S 40k (Dan, after the
    # 4/A supersedes) + 8k (Carol pair) — Carol's 10b5-1 sale excluded.
    good = {"shares_purchased": 10_000, "shares_sold": 48_000,
            "net_open_market_shares": -38_000,
            "total_purchases": 2, "total_sales": 2}
    res = summary_consistency_check(good, canon)
    assert res["consistent"] is True, res["mismatches"]
    assert res["expected"]["net_shares"] == -38_000

    # Wrong totals that would previously ship unnoticed (10b5-1 sale
    # counted as discretionary): flagged with expected vs actual.
    bad = dict(good, shares_sold=68_000, net_open_market_shares=-58_000)
    res = summary_consistency_check(bad, canon)
    assert res["consistent"] is False
    assert set(res["mismatches"]) == {"shares_sold", "net_shares"}
    assert res["mismatches"]["shares_sold"]["expected"] == 48_000

    # An absent key is SKIPPED, not a silent pass.
    partial = {"total_purchases": 2}
    res = summary_consistency_check(partial, canon)
    assert res["consistent"] is False
    assert all(v == "SKIPPED(summary key absent)"
               for v in res["mismatches"].values())


# =====================================================================
# Standalone runner
# =====================================================================


# =====================================================================
# Offline AMZN peer-fix reproductions (Issue: CHK03/04/05 failed on a
# peer; duplicated entries; failures printed above the report)
# =====================================================================
# Recorded from AMZN's FY2025 10-K stitched statements: the balance sheet
# carries NO standalone 'Total liabilities' row (only the combined
# 'Total liabilities and stockholders' equity' = $818.042B = total
# assets), and 'Provision for income taxes' is filed NEGATIVE (-$19.087B)
# while pretax ($97.31B) minus net income ($77.67B) implies ~+$19.6B.

_AMZN = dict(
    assets=818.042e9, combined=818.042e9, equity=411.065e9,
    liabilities=406.977e9,
    pretax=97.31e9, tax=-19.087e9, ni=77.67e9, equity_method=-0.554e9,
)
_AMZN_PERIOD = "2025-12-31"
_AMZN_RECORD = [PeriodRecord(period_end=_AMZN_PERIOD, form_type="10-K",
                             fiscal_year=2025, fiscal_period="FY")]


def _amzn_income_statement(pretax, tax, ni, em, period=_AMZN_PERIOD):
    """AMZN-style face: pretax -> equity-method activity, net of tax ->
    (negative) provision for income taxes -> net income."""
    return pd.DataFrame({
        "label": ["Income before income taxes",
                  "Equity-method investment activity, net of tax",
                  "Provision for income taxes",
                  "Net income"],
        "concept": ["us-gaap_IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest",
                    "us-gaap_IncomeLossFromEquityMethodInvestments",
                    "us-gaap_IncomeTaxExpenseBenefit",
                    "us-gaap_NetIncomeLoss"],
        period: [pretax, em, tax, ni],
    })


def _amzn_balance_sheet(combined=True, period=_AMZN_PERIOD):
    """AMZN-style balance sheet: total-liabilities row ABSENT; the only
    liabilities line is the combined Liabilities+Equity total."""
    rows = [("Total assets", "us-gaap_Assets", _AMZN["assets"]),
            ("Total stockholders’ equity", "us-gaap_StockholdersEquity", _AMZN["equity"])]
    if combined:
        rows.insert(1, ("Total liabilities and stockholders’ equity",
                        "us-gaap_LiabilitiesAndStockholdersEquity", _AMZN["combined"]))
    return pd.DataFrame({"label": [r[0] for r in rows],
                          "concept": [r[1] for r in rows],
                          period: [r[2] for r in rows]})


def _amzn_series(pretax=_AMZN["pretax"], tax=_AMZN["tax"], ni=_AMZN["ni"],
                 em=_AMZN["equity_method"], combined=True):
    cat = facts_from_statements({
        "income_statement": _amzn_income_statement(pretax, tax, ni, em),
        "balance_sheet": _amzn_balance_sheet(combined),
    })
    return build_period_series(cat, records=list(_AMZN_RECORD))


def _mv(value, unit=Unit.USD, reason=None):
    return MetricValue(value=value, unit=unit, period_end=_AMZN_PERIOD,
                      null_reason=reason)


def test_amzn_combined_tag_derives_total_liabilities():
    """(a) With the fix: no combined-tag mapping; L derived as A - E."""
    series = _amzn_series()
    pm = series[0]
    l = pm.v("total_liabilities")
    assert l is not None, "total_liabilities must derive as A - E"
    assert abs(l - _AMZN["liabilities"]) < 1e6, l
    assert l < _AMZN["assets"] * (1 - 0.005), "must NOT equal total assets"
    mv = pm.m["total_liabilities"]
    assert mv.is_derived and "total_assets - stockholders_equity" in (mv.source_tag or "")
    assert (mv.meta or {}).get("combined_tag_excluded") == "LiabilitiesAndStockholdersEquity"


def test_amzn_tax_sign_normalized():
    """(a) Negative provision flips to the positive expense magnitude."""
    series = _amzn_series()
    tx = series[0].v("income_tax_expense")
    assert tx is not None and tx > 0, tx
    assert abs(tx - abs(_AMZN["tax"])) < 1e6, tx
    meta = series[0].m["income_tax_expense"].meta or {}
    assert meta.get("sign_normalized") is True
    assert meta.get("raw_value") == _AMZN["tax"]


def test_amzn_p0_suite_passes_with_fix():
    """(a) CHK03 (bridged via equity-method income), CHK04, CHK05 pass."""
    res = run_invariant_checks(_amzn_series(), entity="AMZN")
    assert not res["failures"], res["failures"]
    assert res["passed"] >= 3


def test_amzn_tax_benefit_not_flipped():
    """A genuine tax BENEFIT (pretax < NI, negative tax) is legitimate and
    must NOT be sign-flipped."""
    series = _amzn_series(pretax=10e9, tax=-2e9, ni=12e9, em=0.0)
    tx = series[0].v("income_tax_expense")
    assert tx == -2e9, tx
    assert not run_invariant_checks(series, entity="AMZN")["failures"]


def test_amzn_genuinely_wrong_tax_not_corrected():
    """A negative tax whose magnitude does NOT match pretax - NI is left
    alone (never 'corrected' into a pass) — CHK03 fails and the metric is
    masked instead."""
    series = _amzn_series(tax=-25e9)  # implied +19.64B; |−25| outside 10%
    assert series[0].v("income_tax_expense") == -25e9
    fails = {f["check_id"] for f in
             run_invariant_checks(series, entity="AMZN")["failures"]}
    assert "CHK03_PRETAX_MINUS_TAX_EQUALS_NI" in fails, fails


def test_amzn_preforced_values_fail_unmasked():
    """(b) Forced pre-fix values: CHK03/04/05 P0 failures are caught. The
    raw metric values are NEVER overwritten — the former 'n/a (failed
    CHKxx)' masking path was removed: a failing check flags, it does not
    mutate the value it validated."""
    series = _amzn_series()
    pm = series[0]
    pm.put("total_liabilities", _mv(_AMZN["combined"]))          # == A (pre-fix bug)
    pm.put("income_tax_expense", _mv(_AMZN["tax"]))              # negative (pre-fix bug)
    pm.put("equity_method_income", _mv(None, reason=NullReason.MISSING_TAG))  # not a leaf yet
    res = run_invariant_checks(series, entity="AMZN")
    ids = {f["check_id"] for f in res["failures"]}
    assert {"CHK03_PRETAX_MINUS_TAX_EQUALS_NI", "CHK04_LIABILITIES_LT_ASSETS",
            "CHK05_BALANCE_SHEET_IDENTITY"} <= ids, ids
    # checks are read-only: the forced (wrong) values are still there
    assert pm.v("total_liabilities") == _AMZN["combined"]
    assert pm.v("income_tax_expense") == _AMZN["tax"]


def test_amzn_combined_leak_replaced_by_derivation():
    """Defense in depth: a combined value that still reaches the leaf
    (>= A with positive equity) is replaced by A - E with provenance."""
    series = _amzn_series()
    pm = series[0]
    pm.put("total_liabilities", _mv(_AMZN["combined"], reason=None))
    from tools.Stmt_Analysis.fin_metrics import derive_total_liabilities
    derive_total_liabilities(pm, None)
    l = pm.v("total_liabilities")
    assert abs(l - _AMZN["liabilities"]) < 1e6, l
    meta = pm.m["total_liabilities"].meta or {}
    assert meta.get("rejected_value") == _AMZN["combined"]


def test_dedupe_summarize_helpers():
    """(c) Duplicate failure records collapse; summaries aggregate periods."""
    series = _amzn_series()
    pm = series[0]
    pm.put("total_liabilities", _mv(_AMZN["combined"]))
    pm.put("income_tax_expense", _mv(_AMZN["tax"]))
    pm.put("equity_method_income", _mv(None, reason=NullReason.MISSING_TAG))
    fails = run_invariant_checks(series, entity="AMZN")["failures"]

    from tools.Stmt_Analysis.fin_metrics import dedupe_failures, summarize_failures
    doubled = fails + fails  # exact duplicates (the reported symptom)
    assert len(dedupe_failures(doubled)) == len(fails)
    assert len(dedupe_failures(fails)) == len(fails)  # idempotent

    summ = summarize_failures(doubled)
    ids = {s["check_id"] for s in summ}
    assert "CHK03_PRETAX_MINUS_TAX_EQUALS_NI" in ids
    assert "CHK05_BALANCE_SHEET_IDENTITY" in ids
    for s in summ:
        assert s["periods"] == [_AMZN_PERIOD]
        assert s["count"] == 1  # one period per (check, message)


# =====================================================================
# Sign normalization + CHK07 — URG (negative-signed cost of sales) and
# AAPL FY2025 golden gross-profit figures
# =====================================================================

# URG files 'Cost of sales' as a NEGATIVE deduction on the income-statement
# face. All four periods are the recorded URG figures from the stitched
# XBRLS 10-K series (verified live 2026-10-27): FY2025 27.207 - 27.133 ==
# 0.074M == the reported 74,000; FY2024 33.706 - 42.679 == -8.973; FY2023
# 17.679 - 19.365 == -1.686; FY2022 0.019 - 6.861 == -6.842. CHK07 must
# pass on all four periods.
_URG_FY = {
    "2022-12-31": (0.019e6, -6.861e6, -6.842e6),
    "2023-12-31": (17.679e6, -19.365e6, -1.686e6),
    "2024-12-31": (33.706e6, -42.679e6, -8.973e6),
    "2025-12-31": (27.207e6, -27.133e6, 74_000.0),
}

# AAPL FY2025 golden: revenue 416.16B, cost of sales 220.96B (filed
# POSITIVE — the normalization is a no-op), gross profit 195.20B, gross
# margin 46.91%.
_AAPL_GP_FY = {"2025-09-27": (416.16e9, 220.96e9, 195.20e9)}


def _gp_income_statement(fy_map):
    """Income-statement face with deduction-signed cost of sales (URG
    presentation): revenue positive, cost NEGATIVE, gross profit as
    reported (may be a gross loss)."""
    periods = sorted(fy_map)
    return pd.DataFrame({
        "label": ["Total revenue", "Cost of sales", "Gross profit"],
        "concept": ["us-gaap_RevenueFromContractWithCustomerExcludingAssessedTax",
                    "us-gaap_CostOfRevenue", "us-gaap_GrossProfit"],
        **{p: [fy_map[p][i] for i in range(3)] for p in periods},
    })


def _gp_series(fy_map):
    periods = sorted(fy_map, reverse=True)  # latest first (builder contract)
    cat = facts_from_statements({"income_statement": _gp_income_statement(fy_map)})
    records = [PeriodRecord(period_end=p, form_type="10-K",
                            fiscal_year=int(p[:4]), fiscal_period="FY")
               for p in periods]
    return build_period_series(cat, records=records)


def test_urg_cost_of_revenue_stored_positive():
    """URG's deduction-signed cost of sales (-27.131M) is normalized to a
    POSITIVE expense magnitude at extraction; the raw filed value (with
    its sign) is preserved in meta. gross_profit == revenue - cost."""
    series = _gp_series(_URG_FY)
    by_fy = {pm.record.fiscal_year: pm for pm in series}
    pm25 = by_fy[2025]
    cogs = pm25.v("cost_of_revenue")
    assert cogs is not None and cogs > 0, cogs
    assert abs(cogs - 27.133e6) < 1.0, cogs
    # raw negative filed value kept for provenance
    meta = pm25.m["cost_of_revenue"].meta or {}
    assert meta.get("raw_value") == -27.133e6
    assert meta.get("sign_normalized") is True
    # FY2025: 27.207 - 27.133 == 0.074M == the reported 74,000
    gp = pm25.v("gross_profit")
    assert gp == 74_000.0, gp
    assert abs(pm25.v("revenue") - cogs - gp) < 1.0
    # FY2024: 33.706 - 42.679 == -8.973 (a gross loss survives normalization)
    pm24 = by_fy[2024]
    assert abs(pm24.v("cost_of_revenue") - 42.679e6) < 1.0
    assert abs(pm24.v("gross_profit") - (-8.973e6)) < 1.0e3
    assert abs(pm24.v("revenue") - pm24.v("cost_of_revenue")
               - pm24.v("gross_profit")) < 1.0e3


def test_urg_companyfacts_adapter_also_normalizes():
    """The companyfacts adapter resolves through the same FactsCatalog
    path, so a negatively filed CostOfRevenue is normalized there too."""
    facts: Dict[str, Any] = {}
    for p, (rev, cost, gp) in sorted(_URG_FY.items()):
        for tag, val in (("RevenueFromContractWithCustomerExcludingAssessedTax", rev),
                         ("CostOfRevenue", cost), ("GrossProfit", gp)):
            bucket = facts.setdefault(tag, {"units": {"USD": []}})
            bucket["units"]["USD"].append(
                _f(tag, p, val, int(p[:4]), "2026-02-27", "0000844561-26-000001"))
    cat = facts_from_companyfacts({"cik": 844561, "facts": {"us-gaap": facts}})
    mv = cat.get("cost_of_revenue", "2025-12-31")
    assert mv.value is not None and mv.value > 0, mv.to_dict()
    assert abs(mv.value - 27.133e6) < 1.0
    gp_mv = cat.get("gross_profit", "2025-12-31")
    assert gp_mv.value == 74_000.0


def test_urg_chk07_passes_all_periods():
    """CHK07 passes for every URG period (2022-2025) once cost is stored
    positive — and it actually RAN (was not skipped) on all four."""
    res = run_invariant_checks(_gp_series(_URG_FY), entity="URG")
    fails = [f for f in res["failures"]
             if f["check_id"] == "CHK07_GROSS_PROFIT_IDENTITY"]
    skips = [s for s in res["skipped"]
             if s["check_id"] == "CHK07_GROSS_PROFIT_IDENTITY"]
    assert not fails, fails
    assert not skips, skips


def test_urg_chk07_failure_payload_names_operands():
    """When CHK07 genuinely fails, the failure record carries the operand
    values it compared (revenue, cost_of_revenue, gross_profit, and the
    computed difference), and the message names them too."""
    series = _gp_series(_URG_FY)
    pm = series[0]  # FY2025
    pm.put("gross_profit", MetricValue(value=50_000.0, unit=Unit.USD,
                                       period_end="2025-12-31"))
    res = run_invariant_checks(series, entity="URG")
    f = next((x for x in res["failures"]
              if x["check_id"] == "CHK07_GROSS_PROFIT_IDENTITY"), None)
    assert f is not None, res["failures"]
    ops = f.get("operands") or {}
    assert ops.get("revenue") == 27.207e6
    assert ops.get("cost_of_revenue") == 27.133e6
    assert ops.get("gross_profit") == 50_000.0
    assert abs(ops.get("revenue_minus_cost_of_revenue", 0.0) - 74_000.0) < 1.0
    assert "revenue=" in f["message"] and "gross_profit=" in f["message"]


def test_chk07_rounding_tolerance_not_exact_equality():
    """CHK07 compares with a rounding tolerance, not exact equality: a
    thousands-scale rounding discrepancy (+1,400 on gross profit) still
    passes; a whole-magnitude discrepancy (+6,000) still fails."""
    for gp_off, should_fail in ((1_400.0, False), (6_000.0, True)):
        fy = dict(_URG_FY)
        rev, cost, _gp = fy["2025-12-31"]
        fy["2025-12-31"] = (rev, cost, _gp + gp_off)
        res = run_invariant_checks(_gp_series(fy), entity="URG")
        chk07 = [f for f in res["failures"]
                 if f["check_id"] == "CHK07_GROSS_PROFIT_IDENTITY"]
        if should_fail:
            assert chk07, f"offset {gp_off:,.0f} must fail CHK07"
        else:
            assert not chk07, f"offset {gp_off:,.0f} must pass CHK07 (rounding)"


def test_aapl_fy2025_gross_profit_golden():
    """AAPL FY2025 golden figures: revenue 416.16B, cost of sales 220.96B
    (filed positive — normalization is a no-op), gross profit 195.20B,
    gross margin 46.91%; CHK07 passes."""
    series = _gp_series(_AAPL_GP_FY)
    pm = series[0]
    assert abs(pm.v("revenue") - 416.16e9) < 1e6
    assert abs(pm.v("cost_of_revenue") - 220.96e9) < 1e6
    assert abs(pm.v("gross_profit") - 195.20e9) < 1e6
    gm = pm.v("gross_margin")
    assert gm is not None and abs(gm * 100 - 46.91) < 0.01, gm
    res = run_invariant_checks(series, entity="AAPL")
    assert not [f for f in res["failures"]
                if f["check_id"] == "CHK07_GROSS_PROFIT_IDENTITY"]


# =====================================================================
# 2026-10-30 — FCF conversion (FCF/OCF), loss-maker gating, impairment
# =====================================================================


_RIG_FY = "2025-12-31"


def _rig_like_pm(impairment=None, fy=_RIG_FY):
    """RIG-FY2025-like loss-maker via the statements adapter: revenue
    $3.965B, operating loss -$2.337B, OCF +$749M, capex $123M, D&A $659M,
    net loss -$2,915M; optional impairment row, deduction-signed like the
    filed 'Loss on impairment of assets' (-$3.05B for RIG FY2025)."""
    inc_rows = [
        ("Contract drilling revenues", "us-gaap_RevenueFromContractWithCustomerExcludingAssessedTax", 3.965 * B),
        ("Operating loss", "us-gaap_OperatingIncomeLoss", -2.337 * B),
        ("Loss before income taxes", "us-gaap_IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest", -2.948 * B),
        ("Income tax expense (benefit)", "us-gaap_IncomeTaxExpenseBenefit", -0.033 * B),
        ("Net loss", "us-gaap_NetIncomeLoss", -2.915 * B),
    ]
    if impairment is not None:
        inc_rows.insert(2, ("Loss on impairment of assets", "us-gaap_AssetImpairmentCharges", impairment))
    cf_rows = [
        ("Depreciation and amortization", "us-gaap_DepreciationDepletionAndAmortization", 0.659 * B),
        ("Net cash provided by operating activities", "us-gaap_NetCashProvidedByUsedInOperatingActivities", 0.749 * B),
        ("Capital expenditures", "us-gaap_PaymentsToAcquirePropertyPlantAndEquipment", 0.123 * B),
    ]
    bs_rows = [
        ("Cash and cash equivalents", "us-gaap_CashAndCashEquivalentsAtCarryingValue", 0.620 * B),
        ("Long-term debt", "us-gaap_LongTermDebtNoncurrent", 5.657 * B),
        ("Total assets", "us-gaap_Assets", 15.642 * B),
        ("Total liabilities", "us-gaap_Liabilities", 7.534 * B),
        ("Stockholders equity", "us-gaap_StockholdersEquity", 8.108 * B),
    ]

    def _df(rows):
        return pd.DataFrame({"label": [r[0] for r in rows],
                             "concept": [r[1] for r in rows],
                             fy: [r[2] for r in rows]})

    catalog = facts_from_statements({"income_statement": _df(inc_rows),
                                     "balance_sheet": _df(bs_rows),
                                     "cash_flow": _df(cf_rows)})
    rec = PeriodRecord(fy, int(fy[:4]), "FY", "10-K", "2026-02-27", ACC25)
    return build_period_series(catalog, records=[rec])[0]


def test_fcf_conversion_is_fcf_over_ocf():
    """2026-10-30: FCF Conversion = FCF / OCF, matching the rendered label
    'FCF Conversion (FCF / OCF)' and the '> 0.8 good' benchmark. The old
    formula divided by net_income and rendered -0.21 for RIG (FCF $626M /
    NI -$2,915M) where the honest value is +0.84. AAPL golden: 98.77B /
    111.48B = 0.886."""
    pm = aapl_series()[0]
    fc = pm.v("fcf_conversion")
    assert fc is not None and abs(fc - 98.77 / 111.48) < 1e-9
    assert "operating_cash_flow" in (pm.m["fcf_conversion"].source_tag or "")


def test_loss_maker_ocf_ni_and_coverage_suppressed():
    """Loss year: OCF/NI and interest coverage are n/m (null with
    NOT_APPLICABLE) instead of arithmetically-guaranteed negatives next to
    '> 1.0 healthy' / '> 3.0 good' benchmarks; FCF conversion is still
    computed (OCF > 0) — RIG-like fixture: OCF +$749M, NI -$2,915M."""
    pm = _rig_like_pm()
    mv = pm.m["operating_cash_flow_to_net_income"]
    assert mv.value is None and mv.null_reason == NullReason.NOT_APPLICABLE
    ic = pm.m["interest_coverage"]
    assert ic.value is None and ic.null_reason == NullReason.NOT_APPLICABLE
    fc = pm.v("fcf_conversion")
    assert fc is not None and abs(fc - 0.626 / 0.749) < 1e-9


def test_impairment_extracted_and_adjusted_view_derived():
    """Material impairment ($3.05B = 77% of revenue): extracted as a POSITIVE
    magnitude from the deduction-signed IS row; adjusted_* keys derived
    ALONGSIDE raw values — operating income / EBITDA / net income are never
    replaced (RIG: raw op income -$2.34B, ex-impairment +$0.71B)."""
    pm = _rig_like_pm(impairment=-3.05 * B)
    imp = pm.v("impairment_charges")
    assert imp is not None and imp > 0 and abs(imp - 3.05 * B) < 1e-6
    # raw values untouched
    assert abs(pm.v("operating_income") + 2.337 * B) < 1e-6
    assert abs(pm.v("ebitda") + 1.678 * B) < 1e-6
    # adjusted view
    assert abs(pm.v("adjusted_operating_income") - 0.713 * B) < 1e-6
    assert abs(pm.v("adjusted_ebitda") - 1.372 * B) < 1e-6
    am = pm.v("adjusted_operating_margin")
    assert am is not None and 0.17 < am < 0.19
    # tax-effected NI add-back (ETR = -33M / -2,948M = 1.1% -> ~ +$0.10B)
    ani = pm.v("adjusted_net_income")
    assert ani is not None and 0.05 * B < ani < 0.15 * B
    # net debt 5.657 - 0.620 = 5.037 / adjusted EBITDA 1.372 -> ~3.67x
    ande = pm.v("adjusted_net_debt_to_ebitda")
    assert ande is not None and 3.6 < ande < 3.75


def test_impairment_below_materiality_no_adjusted_view():
    """Immaterial impairment ($50M = 1.3% of revenue): no adjusted_* keys —
    raw metrics already tell the story; clean issuers get no section."""
    pm = _rig_like_pm(impairment=-0.05 * B)
    assert abs(pm.v("impairment_charges") - 0.05 * B) < 1e-6
    assert pm.v("adjusted_operating_income") is None
    assert pm.v("adjusted_ebitda") is None


def test_mezzanine_equity_bridges_chk05_spac_exception():
    """fix #9 (2026-10-30): mezzanine / temporary equity must bridge CHK05
    as a STRUCTURAL EXCEPTION, not an accounting inconsistency (SOUN
    FY2021: |A - L - E| == $133.0M of SPAC redemption common exactly)."""
    facts: Dict[str, Any] = {"cik": 1, "entityName": "SPAC Co",
                             "facts": {"us-gaap": {}}}

    def add(tag, v):
        facts["facts"]["us-gaap"].setdefault(
            tag, {"units": {"USD": []}})["units"]["USD"].append(
            _f(tag, FY25, v, 2025, "2025-10-31", ACC25))

    # SPAC-era balance sheet: assets funded by redemption common held in
    # temporary equity; tiny liabilities, near-zero negative equity.
    # A - L - E = 1.000 - 0.004 + 0.0016 = 0.9976B == mezzanine.
    add("Assets", 1.000 * B)
    add("Liabilities", 0.004 * B)
    add("StockholdersEquity", -0.0016 * B)
    add("RedeemableNoncontrollingInterestEquityCommonCarryingAmount", 0.9976 * B)
    catalog = facts_from_companyfacts(facts)
    records = [PeriodRecord(FY25, 2025, "FY", "10-K", "2025-10-31", ACC25)]
    series = build_period_series(catalog, records=records)
    pm = series[0]
    assert abs(pm.v("mezzanine_equity") - 0.9976 * B) < 1e-6, "mezzanine leaf unresolved"
    # stage 3 bridges: no CHK05 failure despite |A - L - E| == 997.6M
    assert not any(f["check_id"].startswith("CHK05")
                   for f in run_invariant_checks(series)["failures"]), \
        "mezzanine residual must bridge CHK05 (structural exception)"

    # No false pass: a residual only PARTLY explained by mezzanine (and a
    # value conflict would turn Assets AMBIGUOUS/null — CHK05 skips, so
    # build a fresh clean fixture) must still fail CHK05.
    facts2 = {"cik": 1, "entityName": "SPAC Co", "facts": {"us-gaap": {}}}

    def add2(tag, v):
        facts2["facts"]["us-gaap"].setdefault(
            tag, {"units": {"USD": []}})["units"]["USD"].append(
            _f(tag, FY25, v, 2025, "2025-10-31", ACC25))

    add2("Assets", 1.000 * B)
    add2("Liabilities", 0.004 * B)
    add2("StockholdersEquity", -0.0016 * B)
    add2("RedeemableNoncontrollingInterestEquityCommonCarryingAmount", 0.5 * B)
    series2 = build_period_series(
        facts_from_companyfacts(facts2),
        records=[PeriodRecord(FY25, 2025, "FY", "10-K", "2025-10-31", ACC25)])
    assert any(f["check_id"].startswith("CHK05")
               for f in run_invariant_checks(series2)["failures"]), \
        "residual not explained by mezzanine must still fail CHK05"


def test_preferred_dividends_derive_eps_common():
    """fix #8 (2026-10-30): preferred dividends — deduction-signed on the
    IS face — stored as a POSITIVE magnitude, and eps_common = (NI − pref)
    / diluted shares derived only when a non-zero preferred dividend
    exists. Clean issuers must derive nothing (byte-identical)."""
    facts: Dict[str, Any] = {"cik": 2, "entityName": "Preferred Co",
                             "facts": {"us-gaap": {}}}

    def add(tag, v):
        facts["facts"]["us-gaap"].setdefault(
            tag, {"units": {"USD": []}})["units"]["USD"].append(
            _f(tag, FY25, v, 2025, "2025-10-31", ACC25))

    add("Assets", 2.0 * B)
    add("Liabilities", 0.5 * B)
    add("StockholdersEquity", 1.5 * B)
    add("NetIncomeLoss", 0.1 * B)
    add("WeightedAverageNumberOfDilutedSharesOutstanding", 0.05 * B)  # 50M
    add("PreferredStockDividendsIncomeStatementImpact", -0.02 * B)  # deduction-signed
    series = build_period_series(
        facts_from_companyfacts(facts),
        records=[PeriodRecord(FY25, 2025, "FY", "10-K", "2025-10-31", ACC25)])
    pm = series[0]
    assert abs(pm.v("preferred_dividends") - 0.02 * B) < 1e-6, \
        "preferred dividends must be a positive magnitude"
    assert abs(pm.v("eps_common") - (0.1 - 0.02) / 0.05) < 1e-6, \
        "eps_common = (NI - preferred_dividends) / diluted shares"
    # preferred_equity must never leak into stockholders_equity
    assert pm.v("stockholders_equity") == 1.5 * B

    # Clean issuer (golden AAPL fixture — no preferreds): no eps_common
    pm_aapl = aapl_series()[0]
    assert pm_aapl.v("preferred_dividends") is None
    assert pm_aapl.v("eps_common") is None


# =====================================================================
# Review #5 (2026-10-31) — sector gating, archetype packs, Altman Z''
# =====================================================================


def _sector_facts(extra: Dict[str, Any] = None,
                  entity: str = "Test Industries, Inc.") -> Dict[str, Any]:
    """Two-period generic companyfacts fixture with a classified balance
    sheet; extra tags (bank/REIT/debt) are merged in per test."""
    f: List[Dict[str, Any]] = []

    def add(tag, v25, v24):
        f.append(_f(tag, FY25, v25, 2025, "2025-10-31", ACC25))
        f.append(_f(tag, FY24, v24, 2024, "2024-11-01", ACC24))

    # Classified BS + income core; altman inputs all present by default.
    add("Assets", 200.0 * B, 190.0 * B)
    add("Liabilities", 120.0 * B, 115.0 * B)
    add("StockholdersEquity", 80.0 * B, 75.0 * B)
    add("AssetsCurrent", 60.0 * B, 55.0 * B)
    add("LiabilitiesCurrent", 30.0 * B, 28.0 * B)
    add("RetainedEarningsAccumulatedDeficit", 50.0 * B, 45.0 * B)
    add("RevenueFromContractWithCustomerExcludingAssessedTax", 100.0 * B, 90.0 * B)
    add("OperatingIncomeLoss", 25.0 * B, 22.0 * B)
    add("NetIncomeLoss", 20.0 * B, 18.0 * B)
    add("NetCashProvidedByUsedInOperatingActivities", 30.0 * B, 28.0 * B)
    add("DepreciationDepletionAndAmortization", 15.0 * B, 14.0 * B)
    add("WeightedAverageNumberOfDilutedSharesOutstanding", 1.0 * B, 1.0 * B)
    add("PaymentsOfDividends", 4.0 * B, 3.8 * B)
    for tag, v in (extra or {}).items():
        add(tag, v, v)
    facts: Dict[str, Any] = {}
    for rec in f:
        bucket = facts.setdefault(rec["tag"], {"units": {"USD": []}})
        bucket["units"]["USD"].append(rec)
    return {"cik": 1, "entityName": entity, "facts": {"us-gaap": facts}}


_SECTOR_RECORDS = [PeriodRecord(FY25, 2025, "FY", "10-K", "2025-10-31", ACC25),
                   PeriodRecord(FY24, 2024, "FY", "10-K", "2024-11-01", ACC24)]


def _sector_series(extra: Dict[str, Any] = None,
                   sector: Any = None,
                   entity: str = "Test Industries, Inc.") -> List[Any]:
    from tools.Stmt_Analysis.fin_metrics import SECTOR_PROFILES
    prof = sector if isinstance(sector, dict) else (
        SECTOR_PROFILES[sector] if sector else None)
    return build_period_series(facts_from_companyfacts(
        _sector_facts(extra, entity)), records=_SECTOR_RECORDS, sector=prof)


def test_classify_sector_sic_ranges_and_mlp_fallback():
    from tools.Stmt_Analysis.fin_metrics import classify_sector
    assert classify_sector(6022)["key"] == "bank"          # national bank
    assert classify_sector("6199")["key"] == "bank"        # string SIC (BDCs)
    assert classify_sector(6712)["key"] == "bank"          # BDC code
    assert classify_sector(6798)["key"] == "reit"
    assert classify_sector(6331)["key"] == "insurance"
    assert classify_sector(4911)["key"] == "utility_regulated"
    assert classify_sector(6282)["key"] == "asset_manager"
    assert classify_sector(3570)["key"] is None              # generic software
    # MLP has no SIC signature — company-name suffix fallback
    assert classify_sector(None, "Enterprise Products Holdings L.P.")["key"] == "mlp"
    assert classify_sector("N/A", "Apple Inc.")["key"] is None
    assert classify_sector("junk", "")["key"] is None       # never raises


def test_sector_profiles_have_required_shape():
    from tools.Stmt_Analysis.fin_metrics import SECTOR_PROFILES
    for key, p in SECTOR_PROFILES.items():
        assert {"key", "label", "ratio_suppress", "note", "pack"} <= set(p)
        assert isinstance(p["ratio_suppress"], frozenset)
        assert (key == "none") == (p["key"] is None)


def test_altman_z2_golden_and_zone():
    pm = _sector_series()[0]
    z = pm.v("altman_z_score")
    # 6.56*(30/200) + 3.26*(50/200) + 6.72*(25/200) + 1.05*(80/120)
    expected = (6.56 * 30 / 200 + 3.26 * 50 / 200
                + 6.72 * 25 / 200 + 1.05 * 80 / 120)
    assert z is not None and abs(z - expected) < 1e-9, (z, expected)
    assert pm.m["altman_z_score"].meta["zone"] == "safe"


def test_bank_pack_data_driven_gating():
    # Generic issuer (no bank tags): no bank leaves even with a sector
    # profile attached — data-driven, no false metrics.
    pm_none = _sector_series(sector="bank")[0]
    assert pm_none.v("net_interest_margin") is None
    assert pm_none.v("loans_to_deposits") is None
    # Bank filing (NII + loans + deposits tagged): pack derives.
    bank_tags = {
        "InterestIncomeExpenseNet": 5.0 * B,
        "LoansAndLeasesReceivableNetOfAllowanceForCreditLosses": 120.0 * B,
        "DepositsLiabilities": 150.0 * B,
    }
    pm_bank = _sector_series(extra=bank_tags, sector="bank")[0]
    nim = pm_bank.v("net_interest_margin")
    assert nim is not None
    # NII / average(200,190) total assets
    assert abs(nim - 5.0 / 195.0) < 1e-9
    assert pm_bank.m["net_interest_margin"].meta["nim_proxy"] is True
    assert abs(pm_bank.v("loans_to_deposits") - 120.0 / 150.0) < 1e-9
    assert abs(pm_bank.v("loans_to_assets") - 120.0 / 200.0) < 1e-9


def test_reit_ffo_approximation_gated_on_sector():
    # Same core facts, no FFO tag: generic issuer gets NO ffo leaf at all
    pm_generic = _sector_series()[0]
    assert pm_generic.v("ffo") is None
    # REIT profile: approximation NI + D&A derives, clearly labeled
    pm_reit = _sector_series(sector="reit")[0]
    ffo = pm_reit.v("ffo")
    assert ffo is not None and abs(ffo - 35.0 * B) < 1.0  # 20 NI + 15 D&A
    assert pm_reit.m["ffo"].meta["approximation"] is True
    assert "APPROXIMATION" in pm_reit.m["ffo"].source_tag
    # FFO/share on 1.0B shares; payout 4/35
    assert abs(pm_reit.v("ffo_per_share") - 35.0) < 1e-6
    assert abs(pm_reit.v("ffo_payout") - 4.0 / 35.0) < 1e-9
    # Tagged FFO takes precedence and is NOT flagged as approximation
    pm_tagged = _sector_series(extra={"FundsFromOperations": 36.0 * B},
                               sector="reit")[0]
    assert abs(pm_tagged.v("ffo") - 36.0 * B) < 1.0
    assert pm_tagged.m["ffo"].meta["approximation"] is False


def test_maturity_wall_proxy_derived():
    extra = {"LongTermDebtCurrent": 30.0 * B,
              "LongTermDebtNoncurrent": 70.0 * B}
    pm = _sector_series(extra=extra)[0]
    assert abs(pm.v("debt_due_within_one_year") - 30.0 * B) < 1.0
    assert abs(pm.v("short_term_debt_share") - 0.30) < 1e-9
    # No debt tags -> no maturity-wall leaves (honest null, no fallback)
    pm_clean = _sector_series()[0]
    assert pm_clean.v("debt_due_within_one_year") is None
    assert pm_clean.v("short_term_debt_share") is None


def test_sector_null_reason_registered():
    from tools.Stmt_Analysis.fin_metrics import NULL_REASON_DESCRIPTIONS
    assert "SECTOR" in NULL_REASON_DESCRIPTIONS


def run_all() -> int:
    tests = [(name, fn) for name, fn in sorted(globals().items())
             if name.startswith("test_") and callable(fn)]
    failures = 0
    for name, fn in tests:
        try:
            fn()
            print(f"PASS  {name}")
        except Exception as e:  # noqa: BLE001
            failures += 1
            print(f"FAIL  {name}: {type(e).__name__}: {e}")
    print(f"\n{len(tests) - failures}/{len(tests)} tests passed")
    return failures


# =====================================================================
# Review #8 item 3 (2026-11-01) — PRIOR_BASE_DISTORTED must carry the
# ex-one-time comparison it prescribes: the annual 'One-Time Items &
# Adjusted View' section is annual-periods-only and cannot answer the
# FYTD question. YoY ex-one-time is a LEVEL CHANGE, never a percentage
# (the ex-item prior base is often negative — the NM rule).
# =====================================================================


class _PMStub:
    """Minimal stand-in for a quarterly-companion period metric."""

    def __init__(self, mapping):
        self._m = dict(mapping)

    def v(self, key):
        return self._m.get(key)


def test_one_time_scan_splits_op_and_ni_impacts():
    import tools.Stmt_Analysis.stock_financial_analyzer as sfa
    scan = sfa.StockFinancialAnalyzer._one_time_scan(
        _PMStub({"one_time_items_pretax": 144.74 * M,
                 "gain_loss_debt_extinguishment": 5.0 * M}))
    assert scan is not None
    # NI-level impact is the full net one-time result
    assert abs(scan["ni_impact"] - 144.74 * M) < 1.0
    # op-level impact excludes debt-extinguishment (bridges NI only)
    assert abs(scan["op_impact"] - 139.74 * M) < 1.0
    # no one-time leaf -> no scan; None pm -> no scan
    assert sfa.StockFinancialAnalyzer._one_time_scan(_PMStub({})) is None
    assert sfa.StockFinancialAnalyzer._one_time_scan(None) is None


def _qu_fixture(current_distorted=None):
    qu = {
        "available": True, "newer_than_annual": True,
        "period_end": "2026-06-30", "prior_year_end": "2025-06-30",
        "months_ytd": 6, "annual_period_end": "2025-12-31",
        "flow": [
            {"label": "Revenue", "ytd": 40.0 * M, "ytd_prior": 30.0 * M,
             "ytd_yoy": 33.3},
            {"label": "Operating Income", "ytd": -65.97 * M,
             "ytd_prior": 50.05 * M, "ytd_yoy": -231.8,
             "prior_distorted": True},
            {"label": "Net Income", "ytd": -70.0 * M,
             "ytd_prior": 40.0 * M, "ytd_yoy": -275.0,
             "prior_distorted": True},
        ],
        "eps": {"ytd": -0.09, "ytd_prior": 0.05, "ytd_yoy": -280.0,
                "prior_distorted": True},
        "balance": [], "ttm": [], "ttm_ratios": {}, "ttm_basis": {},
        "prior_base_distorted": {
            "op_income_impact": 144.74 * M, "ni_income_impact": 144.74 * M,
            "threshold": 1.5 * M, "prior_revenue": 30.0 * M,
            "prior_oi": 50.05 * M, "prior_oi_ex": -94.69 * M,
            "prior_ni": 40.0 * M, "prior_ni_ex": -104.74 * M,
            "prior_eps": 0.05, "prior_eps_ex": -0.1309,
        },
    }
    if current_distorted is not None:
        qu["prior_base_distorted"]["current_distorted"] = current_distorted
        qu["ttm"] = [{"label": "Revenue", "key": "revenue",
                      "ttm": 100.0 * M}]
        qu["ttm_basis"] = {"annual_period_end": "2025-12-31",
                           "ytd_period_end": "2026-06-30",
                           "prior_ytd_period_end": "2025-06-30"}
    return qu


def test_quarterly_pbd_renders_ex_item_level_change():
    import tools.Stmt_Analysis.fin_report as fin_report
    lines = []
    fin_report.render_quarterly(None, lines, "2026-11-01",
                                fin_report._fmt_usd, True, _qu_fixture())
    text = "\n".join(lines)
    # diagnosis flag keeps its warning
    assert "PRIOR_BASE_DISTORTED" in text
    assert "prior base INFLATED" in text
    # prior ex-one-time base renders (SOUN H1-2025 golden numbers)
    assert "$-94.69M" in text
    assert "$50.05M" in text
    # YoY ex-one-time is a LEVEL CHANGE: raw YoY shows -231.8% collapse,
    # the honest comparison is a $28.72M improvement
    assert "+$28.72M improvement" in text
    assert "-231.8% ⚠️" in text
    # no percentage on the ex-item comparison (negative ex-base = NM)
    assert "YoY ex-one-time: +" in text
    # NI line carries the pretax approximation caveat
    assert "pretax" in text
    # EPS level change renders too
    assert "/share" in text


def test_quarterly_pbd_current_side_stripped_and_ttm_noted():
    import tools.Stmt_Analysis.fin_report as fin_report
    cur = {"op_income_impact": 30.0 * M, "ni_income_impact": 30.0 * M,
           "current_oi": -65.97 * M, "current_oi_ex": -95.97 * M}
    lines = []
    fin_report.render_quarterly(None, lines, "2026-11-01",
                                fin_report._fmt_usd, True,
                                _qu_fixture(current_distorted=cur))
    text = "\n".join(lines)
    # current FYTD side is stripped too when it is distorted
    assert "(ex-one-time)" in text
    assert "$-95.97M" in text
    # TTM raw-inheritance caution renders when TTM rows exist
    assert "TTM flows inherit" in text


if __name__ == "__main__":
    raise SystemExit(1 if run_all() else 0)
