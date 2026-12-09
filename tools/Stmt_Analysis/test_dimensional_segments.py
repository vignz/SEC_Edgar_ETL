"""
test_dimensional_segments.py
============================
Phase 4 (2026-11-23): offline tests for the XBRL dimensional-facts segment
extraction (product/geographic revenue + concentration flags). The pure
transform is tested directly; the fetch path is tested with a mocked
edgartools facts chain (no network). Live AAPL validation needs EDGAR_IDENTITY.
"""

from types import SimpleNamespace

import pandas as pd

# The mixin modules pull helpers from the analyzer, so the analyzer must
# load first (same order the real loader uses). Importing fin_notes alone
# first would deadlock the circular import.
import tools.Stmt_Analysis.stock_financial_analyzer  # noqa: F401
import tools.Stmt_Analysis.fin_notes as fin_notes_mod
from tools.Stmt_Analysis.fin_notes import NotesMixin


def _dim_df(rows):
    return pd.DataFrame(rows, columns=["dimension_member_label", "numeric_value", "period_end"])


def test_build_dimensional_segments_products_and_concentration():
    prod = _dim_df([
        ("iPhone", 200e9, "2025-09-30"),
        ("Services", 100e9, "2025-09-30"),
        ("Mac", 40e9, "2025-09-30"),
        ("iPad", 30e9, "2025-09-30"),
        ("Wearables, Home and Accessories", 30e9, "2025-09-30"),
    ])
    geo = _dim_df([
        ("Americas", 170e9, "2025-09-30"),
        ("Europe", 100e9, "2025-09-30"),
        ("Greater China", 70e9, "2025-09-30"),
        ("Japan", 30e9, "2025-09-30"),
        ("Rest of Asia Pacific", 30e9, "2025-09-30"),
    ])
    out = NotesMixin._build_dimensional_segments(prod, geo, "2025-09-30")
    assert out["source"] == "xbrl_dimensions"
    assert out["asof"] == "2025-09-30"
    assert out["products_total"] == 5
    assert out["products"][0]["name"] == "iPhone"        # largest first
    assert out["concentration"]["services_mix"] == 100e9 / 400e9
    assert out["concentration"]["iphone_share"] == 200e9 / 400e9
    assert out["concentration"]["china_share"] == 70e9 / 400e9
    assert len(out["geographic"]) == 5
    assert out["segments"] == []                         # single-segment filer


def test_build_dimensional_segments_empty_returns_none():
    assert NotesMixin._build_dimensional_segments(None, None, "2025-09-30") is None
    assert NotesMixin._build_dimensional_segments(pd.DataFrame(), pd.DataFrame(), None) is None


def test_build_dimensional_segments_geographic_only():
    geo = _dim_df([("Greater China", 70e9, "2025-09-30"), ("Americas", 170e9, "2025-09-30")])
    out = NotesMixin._build_dimensional_segments(None, geo, "2025-09-30")
    assert out["products"] == []
    assert out["concentration"]["services_mix"] is None
    assert out["concentration"]["china_share"] == 70e9 / 240e9


class _FakeQuery:
    def __init__(self, axis_dfs):
        self._axis_dfs = axis_dfs
        self._axis = None

    def by_concept(self, concept, exact=False):
        return self

    def by_dimension(self, axis):
        self._axis = axis
        return self

    def to_dataframe(self):
        return self._axis_dfs.get(self._axis, pd.DataFrame())


class _FakeFacts:
    def __init__(self, axis_dfs):
        self._axis_dfs = axis_dfs

    def query(self):
        return _FakeQuery(self._axis_dfs)


def test_dimensional_segments_fetch_path(monkeypatch):
    prod = _dim_df([("iPhone", 200e9, "2025-09-30"), ("Services", 100e9, "2025-09-30"),
                    ("iPhone", 180e9, "2024-09-30")])  # prior year filtered out
    geo = _dim_df([("Greater China", 70e9, "2025-09-30"), ("Americas", 170e9, "2025-09-30")])
    facts = _FakeFacts({"ProductOrServiceAxis": prod, "StatementGeographicalAxis": geo})
    filing = object()   # _get_xbrl_for_filing is stubbed below
    monkeypatch.setattr(fin_notes_mod, "_get_xbrl_for_filing",
                        lambda f: SimpleNamespace(facts=facts))
    obj = SimpleNamespace(
        _company=SimpleNamespace(get_filings=lambda form: [filing] if form == "10-K" else []),
        _get_metrics_series=lambda: [SimpleNamespace(record=SimpleNamespace(period_end="2025-09-30"))],
        _build_dimensional_segments=NotesMixin._build_dimensional_segments,
    )
    out = NotesMixin._dimensional_segments(obj)
    assert out["source"] == "xbrl_dimensions"
    # prior-year iPhone row excluded by the ref_end filter
    assert out["products_total"] == 2
    assert out["concentration"]["iphone_share"] == 200e9 / 300e9
    assert out["concentration"]["china_share"] == 70e9 / 240e9


def test_dimensional_segments_no_data_returns_none(monkeypatch):
    facts = _FakeFacts({})
    filing = object()
    monkeypatch.setattr(fin_notes_mod, "_get_xbrl_for_filing",
                        lambda f: SimpleNamespace(facts=facts))
    obj = SimpleNamespace(
        _company=SimpleNamespace(get_filings=lambda form: [filing] if form == "10-K" else []),
        _get_metrics_series=lambda: [],
    )
    assert NotesMixin._dimensional_segments(obj) is None