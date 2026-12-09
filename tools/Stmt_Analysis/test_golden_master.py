"""
test_golden_master.py
=====================
Phase 0 safety net for the Stmt_Analysis refactor: byte-identical output
golden masters. A stubbed analyzer (offline, deterministic, frozen clock)
feeds the REAL ``fin_report.build_json_report`` assembly + serialization and
the REAL ``fin_metrics`` typed-series extraction. Any refactor that changes
the output breaks these tests; an intentional change is accepted by
regenerating the reference files:

    python test_golden_master.py            # rewrite testdata/golden_*.json

The stub canned-data covers report ASSEMBLY (the part Phase 3 splits); the
typed series covers EXTRACTION + DERIVATION (the part Phases 1/6 touch).
Insider/13F signal logic is locked separately by test_fin_signals.py.

Runnable with pytest::

    python -m pytest test_golden_master.py -v
"""

from __future__ import annotations

import json
import os
from datetime import datetime
from pathlib import Path

import pandas as pd
import pytest

import tools.Stmt_Analysis.fin_report as fr
import tools.Stmt_Analysis.fin_json_report as fin_json_report
from tools.Stmt_Analysis.fin_metrics import series_to_dict
from tools.Stmt_Analysis.fin_signals import normalize_insider_dataframe
from tools.Stmt_Analysis.test_fin_metrics import aapl_series, insider_fixture

GOLDEN_DIR = Path(__file__).parent / "testdata"
FROZEN = datetime(2026, 11, 23, 12, 0, 0)


class _FrozenDT(datetime):
    @classmethod
    def now(cls, tz=None):
        return FROZEN if tz is None else FROZEN.replace(tzinfo=tz)


@pytest.fixture(autouse=True)
def _freeze_clock(monkeypatch):
    """Pin every clock the report reads so the golden output is stable.

    build_json_report lives in fin_json_report (its own ``datetime``); the
    markdown renderer uses fin_report.datetime. Patch both. Do NOT patch
    fin_report_common.datetime — _json_safe uses it for isinstance checks.
    """
    monkeypatch.setattr(fr, "datetime", _FrozenDT)
    monkeypatch.setattr(fin_json_report, "datetime", _FrozenDT)
    monkeypatch.setattr(pd.Timestamp, "now",
                        classmethod(lambda cls, tz=None:
                                    FROZEN if tz is None else FROZEN.replace(tzinfo=tz)))


SERIES = aapl_series()
INSIDER_TX = normalize_insider_dataframe(insider_fixture())

INSIDER_SUMMARY = {
    "total_filings": 10, "net_shares_traded": -30000, "net_value_traded": -6000000,
    "total_purchases": 2, "total_sales": 2, "total_shares_purchased": 10000,
    "total_shares_sold": 40000, "unique_insiders": 4, "primary_activity": "Net Selling",
    "signal": "BEARISH", "signal_basis": "discretionary_only; trailing_24m_primary",
    "scope": "trailing_8q", "ttm_window": "2025Q1..2026Q4", "eligible": True,
    "reason": None, "materiality_note": None, "suppression_reason": None,
    "sign_consistent": True, "quarterly_consistent": True,
    "sales_10b5_1_count": 1, "shares_sold_10b5_1": 20000, "value_sold_10b5_1": 4000000,
    "sales_pct_of_holdings": 0.25, "has_10b5_1_plans": True,
    "compensation_events": {"count": 2, "grants_A": 1, "exercises_M": 1, "exercise_sell_pairs": 1},
    "non_discretionary_events": {"count": 4, "grants_A": 1, "exercises_M": 1,
                                 "tax_withholding_F": 1, "gifts_G": 1, "conversions_C": 0,
                                 "dispositions_D": 0},
    "mechanical_exercise_sell": {"count": 1, "shares": 8000, "value_usd": 1600000},
    "grant_sell_pairs": {"count": 0, "shares": 0, "value_usd": 0, "owners": 0},
    "quarterly_open_market": [
        {"calendar_quarter": "2026Q2", "purchases": 1, "sales": 1, "sales_10b5_1": 1,
         "shares_sold_10b5_1": 20000, "net_shares": -15000, "net_value_usd": -3000000},
        {"calendar_quarter": "2026Q3", "purchases": 1, "sales": 1, "sales_10b5_1": 0,
         "shares_sold_10b5_1": 0, "net_shares": -15000, "net_value_usd": -3000000}],
    "trailing_4q": {"quarters": "2025Q4..2026Q3", "net_shares": -30000, "net_value_usd": -6000000},
    "full_window": {"transactions": 4, "purchases": 2, "sales": 2, "shares_purchased": 10000,
                    "shares_sold": 40000, "net_shares": -30000, "net_value_usd": -6000000,
                    "quarterly": [], "first_transaction_date": "2026-05-01",
                    "last_transaction_date": "2026-07-15"},
    "latest_discretionary_date": "2026-07-15",
    "owner_buckets": {}, "cross_owner_duplicates": [],
    "foreign_issuer_filings_excluded": 0,
    "summary_consistency": {"consistent": True, "expected": {}, "mismatches": {}},
    "recent_activity": [],
}

INST_SIGNAL = {
    "signal_module": "13f_holdings", "eligible": True, "signal": "INFLOW",
    "managers_found": 25, "min_managers_required": 20, "expected_managers": 30,
    "gate_basis": "absolute_floor", "coverage_quality": 25 / 30,
    "anchor_period": "2026Q2", "latest_calendar_period": "2026Q2",
    "provisional_periods": ["2026Q3"], "index_buffer_days": 14, "census_fraction": 0.8,
    "quarters": [{"calendar_period": "2026Q2", "provisional": False, "managers_reporting": 25,
                  "new_positions": 0, "closed_positions": 0, "increased": 25, "decreased": 0,
                  "net_shares_change": 12500.0}],
    "top_holders": [{"manager_name": "Manager 0", "shares": 12400.0, "value_usd": 3100000.0}],
    "suppressed_reason": None,
}


class _Stub:
    """Offline analyzer stand-in: real typed series, canned everything else."""
    _identifier = "GOLD"
    reporting_currency = "USD"
    is_foreign_private_issuer = False
    cover_page_shares_source = "cover_page"
    last_peer_checks = {}
    last_peer_checks_summary = {}
    last_peer_equity_depressed = {}

    def get_company_info(self):
        return {"ticker": "GOLD", "name": "Golden Test Co", "cik": "0000000000",
                "sic": "3571", "sic_description": "Electronic Computers",
                "industry": "Technology", "fiscal_year_end": "0930",
                "exchanges": ["NASDAQ"], "website": "https://example.invalid",
                "description": "Golden master test company.", "shares_outstanding": 15000000000}

    def _get_metrics_series(self): return SERIES
    def get_ratios(self): return pd.DataFrame(columns=["Metric", "Value"])
    def get_growth_metrics(self):
        return pd.DataFrame(columns=["Metric", "Current", "Previous", "YoY Change (%)", "CAGR (%)"])
    def get_ratio_benchmarks(self):
        return pd.DataFrame(columns=["Metric", "Value", "Benchmark", "Signal"])
    def get_insider_summary(self): return INSIDER_SUMMARY
    def get_insider_frame(self): return INSIDER_TX
    def get_institutional_holders(self, limit=50): return pd.DataFrame()

    def get_institutional_buyers_sellers(self, quarters=2, limit=100):
        df = pd.DataFrame([{"manager_name": "Manager 0", "manager_cik": "100000",
                            "action": "INCREASED", "current_shares": 12400.0,
                            "previous_shares": 11900.0, "shares_change": 500.0,
                            "current_value": 3100000.0, "previous_value": 2975000.0,
                            "value_change": 125000.0,
                            "current_period": pd.Timestamp("2026-06-30"),
                            "previous_period": pd.Timestamp("2026-03-31")}])
        df.attrs["sfa_13f_flow_sampling"] = {}
        return df

    def compare_peers(self, peers): return pd.DataFrame()
    def _compute_peer_percentiles(self, peer_comp): return {}

    def get_quarterly_update(self):
        return {"available": False, "reason": "no 10-Q data available", "period_end": None,
                "months_ytd": None, "prior_year_end": None, "annual_period_end": None,
                "newer_than_annual": False, "flow": [], "eps": None, "balance": [],
                "net_debt": None, "ttm": [], "ttm_basis": None, "ttm_ratios": {},
                "prior_base_distorted": None}

    def get_alerts(self, **kw): return []
    def _get_cover_page_shares(self): return 15000000000
    def get_adr_ratio(self): return None
    def sector_profile(self): return {"sector": "Technology", "industry": "Electronic Computers"}
    def get_segment_data(self): return None
    def get_debt_maturity(self): return None
    def get_potential_dilution(self): return None
    def get_narrative_flags(self): return None
    def get_institutional_signal(self): return INST_SIGNAL
    def get_13f_fetch_stats(self): return {}

    # Accessors the markdown renderer (render_report) additionally calls.
    def get_key_metrics(self):
        return pd.DataFrame(columns=["Metric", "Value", "Unit", "NullReason"])
    def get_key_metrics_multi_year(self, years=4): return pd.DataFrame()
    def get_income_statement(self, view="standard"): return pd.DataFrame()
    def get_balance_sheet(self, view="standard"): return pd.DataFrame()
    def get_cash_flow(self, view="standard"): return pd.DataFrame()
    def _extract_convertible_note_details(self): return None
    def get_recent_insider_activity(self, days=90): return pd.DataFrame()


def _build_report():
    return fr.build_json_report(_Stub(), peers=[], include_quarterly=True, years=4,
                                price=230.0, price_as_of="2026-11-23", price_source="Tradier")


def _report_text():
    return json.dumps(_build_report(), indent=2, ensure_ascii=False, default=str)


def _series_text():
    return json.dumps(series_to_dict(SERIES), indent=2, ensure_ascii=False, default=str)


def _markdown_text():
    return fr.render_report(_Stub(), peers=[], include_quarterly=True, years=4)


def _assert_matches_golden(actual: str, name: str):
    path = GOLDEN_DIR / name
    assert path.exists(), (
        f"golden file {path} missing — regenerate with: python test_golden_master.py")
    expected = path.read_text(encoding="utf-8")
    assert actual == expected, (
        f"{name} changed (byte-identical contract). If intentional, regenerate "
        f"with: python test_golden_master.py")


def test_json_report_golden_master():
    _assert_matches_golden(_report_text(), "golden_report.json")


def test_typed_series_golden_master():
    _assert_matches_golden(_series_text(), "golden_series.json")


def test_markdown_report_golden_master():
    _assert_matches_golden(_markdown_text(), "golden_markdown.txt")


def test_valuation_multiples_present_and_stable():
    """Spot-check the P2 valuation block survives assembly (additive fields)."""
    v = _build_report()["valuation_inputs"]
    assert v["market_cap_derived"] == 230.0 * 15000000000
    m = v["multiples"]
    assert m["pe_ttm"] == pytest.approx(30.80082135523614)
    assert m["price_to_book_reliable"] is False   # AAPL equity depressed


def test_13f_unusable_filters_managers_and_resolves_flags():
    """Below the coverage gate: NEW/CLOSED rows must not contradict the
    suppressed counts, the coverage caveat labels the sample, and the
    sampled-flow flag must not be emitted alongside the coverage flag."""
    class _UnusableStub(_Stub):
        def get_institutional_signal(self):
            return {
                **INST_SIGNAL,
                "eligible": False,
                "gate_basis": None,
                "coverage_quality": 0.015,
                "managers_found": 7,
                "suppressed_reason": "7 managers / 1.5% coverage",
            }

        def get_institutional_buyers_sellers(self, quarters=2, limit=100):
            def row(name, cik, action):
                return {
                    "manager_name": name, "manager_cik": cik, "action": action,
                    "current_shares": 10.0, "previous_shares": 10.0,
                    "shares_change": 0.0, "current_value": 1000.0,
                    "previous_value": 1000.0, "value_change": 0.0,
                    "current_period": pd.Timestamp("2026-06-30"),
                    "previous_period": pd.Timestamp("2026-03-31"),
                }
            df = pd.DataFrame([
                row("New Mgmt", "1", "NEW"),
                row("Closed Mgmt", "2", "CLOSED"),
                row("Held Mgmt", "3", "INCREASED"),
            ])
            df.attrs["sfa_13f_flow_sampling"] = {
                "current": {"period": "2026-06-30", "efts_total": 5000,
                            "filings_sampled": 100, "sampled": True},
                "previous": {"period": "2026-03-31", "efts_total": 5000,
                             "filings_sampled": 100, "sampled": True},
            }
            return df

    report = fin_json_report.build_json_report(
        _UnusableStub(), peers=[], include_quarterly=False,
        price=230.0, price_as_of="2026-11-23", price_source="Tradier")
    inst = report["modules"][2]["institutional"]
    assert inst["usable"] is False
    assert {m["action"] for m in inst["managers"]} == {"INCREASED"}
    assert "not a complete holder census" in (inst["flow_caveat"] or "")
    flag_ids = {f["id"] for f in report["validation_flags"]}
    assert "V-13f-coverage" in flag_ids
    assert "V-13f-sampled-flow" not in flag_ids
    assert inst["anchor_period"] == "2026Q2"


def _regenerate():
    GOLDEN_DIR.mkdir(parents=True, exist_ok=True)
    (GOLDEN_DIR / "golden_report.json").write_text(_report_text(), encoding="utf-8")
    (GOLDEN_DIR / "golden_series.json").write_text(_series_text(), encoding="utf-8")
    (GOLDEN_DIR / "golden_markdown.txt").write_text(_markdown_text(), encoding="utf-8")
    print("regenerated golden masters in", GOLDEN_DIR)


if __name__ == "__main__":
    # Standalone regeneration needs the clock frozen too (no pytest fixture).
    fr.datetime = _FrozenDT
    fin_json_report.datetime = _FrozenDT
    pd.Timestamp.now = classmethod(lambda cls, tz=None:
                                   FROZEN if tz is None else FROZEN.replace(tzinfo=tz))
    _regenerate()