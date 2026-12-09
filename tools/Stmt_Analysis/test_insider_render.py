"""Offline render tests for the insider changes: 24-month-scoped headline,
full-window context line, and the NO_DISCRETIONARY_ACTIVITY
informative-absence branch. fin_report imports only fin_metrics/fin_signals
(no edgartools), so these stay lightweight.
"""

import json
from types import SimpleNamespace

import numpy as np
import pandas as pd

import tools.Stmt_Analysis.fin_report as fr


def _fake_analyzer():
    return SimpleNamespace(
        is_foreign_private_issuer=False,
        reporting_currency="USD",
        _get_cover_page_shares=lambda: 1_000_000_000,
    )


def _insider_dict(**over):
    base = {
        "total_filings": 5, "primary_activity": "Net Selling",
        "net_shares_traded": -30000, "net_value_traded": -6_000_000,
        "total_purchases": 0, "total_sales": 3,
        "ttm_window": "2026Q1..2026Q4", "scope": "trailing_8q",
        "full_window": {"transactions": 8, "net_shares": -166346,
                        "net_value_usd": -30_000_000,
                        "first_transaction_date": "2025-01-01",
                        "last_transaction_date": "2026-06-01"},
        "quarterly_open_market": [
            {"calendar_quarter": "2026Q2", "purchases": 0, "sales": 3,
             "sales_10b5_1": 0, "net_shares": -30000,
             "net_value_usd": -6_000_000}],
        "quarterly_consistent": True,
        "trailing_4q": {"quarters": "2026Q1..2026Q4",
                        "net_shares": -30000, "net_value_usd": -6_000_000},
        "signal": "BEARISH", "eligible": True, "reason": None,
        "suppression_reason": None, "materiality_note": None,
        "owner_buckets": {}, "cross_owner_duplicates": [],
        "sales_10b5_1_count": 0, "shares_sold_10b5_1": 0,
        "value_sold_10b5_1": 0,
        "mechanical_exercise_sell": {"count": 0},
        "grant_sell_pairs": {"count": 0},
        "non_discretionary_events": {"count": 0},
        "sales_pct_of_holdings": None, "unique_insiders": 2,
        "has_10b5_1_plans": False, "foreign_issuer_filings_excluded": 0,
    }
    base.update(over)
    return base


def test_render_summary_ttm_scope_and_full_window():
    lines = []
    fr.render_insider_summary(_fake_analyzer(), lines, [], {}, _insider_dict())
    text = "\n".join(lines)
    assert "Signal scope: rolling 24 months / 8 calendar quarters (2026Q1..2026Q4)" in text
    assert "discretionary, 24-month" in text
    assert "Full-window context" in text
    assert "NOT the headline" in text
    assert "BEARISH" in text


def test_render_summary_no_discretionary_activity():
    lines = []
    d = _insider_dict(signal="NO_DISCRETIONARY_ACTIVITY", eligible=False,
                      primary_activity="No discretionary activity",
                      reason="all 4 open-market transactions are 10b5-1 plan sales",
                      net_shares_traded=0, total_sales=0)
    fr.render_insider_summary(_fake_analyzer(), lines, [], {}, d)
    text = "\n".join(lines)
    assert "NO_DISCRETIONARY_ACTIVITY (informative, not a data gap" in text
    # The stale/absent case must NOT ship a naked BEARISH/BULLISH headline.
    assert "- Signal: BEARISH" not in text
    assert "- Signal: BULLISH" not in text


def test_render_quarterly_ttm_note():
    lines = []
    fr.render_insider_quarterly(_fake_analyzer(), lines, _insider_dict())
    text = "\n".join(lines)
    assert "trailing 24 months 2026Q1..2026Q4" in text
    assert "4-quarter sub-metric inside the 24-month headline" in text


# ── P0.2: JSON-native serialization (no numpy repr / "<NA>" leaks) ──────

def test_json_safe_numpy_and_na_are_plain_natives():
    obj = {"pe": np.float64(28.5), "n": np.int64(5), "flag": np.bool_(True),
           "nan": float("nan"), "inf": float("inf"), "na": pd.NA,
           "nat": pd.NaT, "ts": pd.Timestamp("2026-09-30")}
    safe = fr._json_safe(obj)
    # np.float64 subclasses float — it must still become a PLAIN float so a
    # str()/repr of the report never shows "np.float64(...)".
    assert type(safe["pe"]) is float
    assert type(safe["n"]) is int
    assert type(safe["flag"]) is bool
    assert safe["na"] is None and safe["nan"] is None
    assert safe["inf"] is None and safe["nat"] is None
    text = str(safe)
    assert "np." not in text and "<NA>" not in text
    json.dumps(safe)   # must not raise


# ── P0.3: open_market_trades date-windowed + newest-first ───────────────

def test_open_market_trades_date_window_and_sort():
    now = pd.Timestamp.now()
    recent = (now - pd.Timedelta(days=10)).strftime("%Y-%m-%d")
    mid = (now - pd.Timedelta(days=200)).strftime("%Y-%m-%d")
    old = (now - pd.Timedelta(days=900)).strftime("%Y-%m-%d")  # > 24 months

    def mk(date, code, value, owner):
        return {"transaction_date": pd.Timestamp(date),
                "filing_date": pd.Timestamp(date), "owner": owner,
                "position": "Director", "tx_code": code, "shares": 100,
                "price": value / 100, "value": value, "is_10b5_1": False}

    tx = pd.DataFrame([
        mk(old, "S", 9_000_000, "OldWhale"),     # largest value, but stale
        mk(mid, "S", 1_000_000, "MidSeller"),
        mk(recent, "P", 500_000, "RecentBuyer"),
        mk(recent, "A", 999, "Grant"),           # not open-market
    ])
    rows = fr._open_market_trades_records(tx)
    owners = [r["owner"] for r in rows]
    assert "OldWhale" not in owners        # 24-month window excludes it
    assert "Grant" not in owners           # P/S only
    # Newest first, NOT value-sorted (MidSeller's $1M would otherwise lead).
    assert owners == ["RecentBuyer", "MidSeller"]


def test_open_market_trades_prioritizes_large_discretionary_over_recent_10b5_1():
    """25 tiny recent 10b5-1 sales must not crowd a larger discretionary sale
    out of the fixed-width list."""
    now = pd.Timestamp.now()
    rows = []
    for i in range(30):
        rows.append({
            "transaction_date": now - pd.Timedelta(hours=i + 1),
            "filing_date": now - pd.Timedelta(hours=i + 1),
            "owner": f"Plan{i}", "position": "Officer", "tx_code": "S",
            "shares": 10, "price": 100.0, "value": 1_000.0,
            "is_10b5_1": True,
        })
    rows.append({
        "transaction_date": now - pd.Timedelta(days=100),
        "filing_date": now - pd.Timedelta(days=99),
        "owner": "Levinson", "position": "Director", "tx_code": "S",
        "shares": 100_000, "price": 280.0, "value": 28_000_000.0,
        "is_10b5_1": False,
    })
    out = fr._open_market_trades_records(pd.DataFrame(rows), max_rows=25)
    assert len(out) == 25
    assert "Levinson" in [r["owner"] for r in out]


def test_open_market_trades_empty_and_missing_columns():
    assert fr._open_market_trades_records(None) == []
    assert fr._open_market_trades_records(pd.DataFrame()) == []
    # No tx_code column -> [] (never raises).
    assert fr._open_market_trades_records(pd.DataFrame({"value": [1]})) == []


# ── P2.2: deterministic valuation multiples ─────────────────────────────

def test_valuation_multiples_ttm_preferred():
    ttm = {"net_income": 100.0, "ebitda": 150.0, "revenue": 400.0,
           "free_cash_flow": 90.0, "share_repurchases": 20.0,
           "dividends_paid": 10.0}
    annual = {"net_income": 80.0, "ebitda": 120.0, "revenue": 350.0}
    m = fr._compute_valuation_multiples(
        price=200.0, market_cap=2000.0, enterprise_value=2200.0,
        ttm=ttm, annual=annual, shares_for_eps=10.0,
        book_value_per_share=50.0, equity_depressed=False)
    # TTM EPS = 100/10 = 10 -> P/E 20 (NOT the annual 80/10 = 8 -> 25).
    assert m["eps_ttm"] == 10.0
    assert m["pe_ttm"] == 20.0
    assert m["denominator_basis"]["net_income"] == "ttm"
    assert m["ev_ebitda_ttm"] == 2200.0 / 150.0
    assert m["ev_sales_ttm"] == 2200.0 / 400.0
    assert m["fcf_yield_ttm"] == 90.0 / 2000.0
    assert m["total_shareholder_yield_ttm"] == 30.0 / 2000.0
    assert m["price_to_book"] == 200.0 / 50.0
    assert m["price_to_book_reliable"] is True
    assert m["null_reasons"] == {}


def test_valuation_multiples_negative_earnings_nm_and_depressed_equity():
    m = fr._compute_valuation_multiples(
        price=200.0, market_cap=2000.0, enterprise_value=2200.0,
        ttm={"net_income": -50.0, "ebitda": -10.0, "revenue": 400.0},
        annual={}, shares_for_eps=10.0,
        book_value_per_share=50.0, equity_depressed=True)
    assert m["pe_ttm"] is None                  # negative earnings -> NM
    assert "NM" in m["null_reasons"]["pe_ttm"]
    assert m["ev_ebitda_ttm"] is None           # negative EBITDA -> NM
    assert m["ev_sales_ttm"] == 2200.0 / 400.0   # positive revenue still works
    assert m["price_to_book_reliable"] is False  # depressed equity flag


def test_valuation_multiples_annual_fallback_and_missing():
    m = fr._compute_valuation_multiples(
        price=200.0, market_cap=2000.0, enterprise_value=None,
        ttm={}, annual={"net_income": 80.0, "revenue": 350.0},
        shares_for_eps=10.0, book_value_per_share=None,
        equity_depressed=False)
    assert m["eps_ttm"] == 8.0                   # annual fallback 80/10
    assert m["denominator_basis"]["net_income"] == "annual"
    assert m["ev_ebitda_ttm"] is None            # EV missing
    assert m["price_to_book"] is None            # book value missing
    assert "denominator" in m["null_reasons"]["price_to_book"]
