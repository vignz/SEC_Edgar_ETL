"""Output-neutral fetch/reuse helpers (Tier 1, 2026-11-24).

These tests pin the two properties the performance changes rely on:

* ``_company_filings`` uses the recent submissions block only when it is
  provably a prefix of the fully loaded list (recent count >= min_count);
  otherwise it falls back to the old full load. The caller therefore sees
  exactly the same filings as before.
* ``get_adr_ratio`` never downloads the Cover R-file for a domestic annual
  filer, where the result was always None.
"""

from __future__ import annotations

import os
from types import SimpleNamespace

import edgar
import pandas as pd
import pytest
from edgar.search.efts import EFTSResult

# Import the analyzer module first: it defines the module-level helpers and
# then imports the mixins, avoiding the package's intentional lazy-import
# cycle.
import tools.Stmt_Analysis.stock_financial_analyzer as sfa
import tools.Stmt_Analysis.fin_institutional as fin_inst_mod
from tools.Stmt_Analysis.fin_notes import NotesMixin


class _Filings(list):
    pass


class _FakeCompany:
    def __init__(self, recent, full):
        self.recent = _Filings(recent)
        self.full = _Filings(full)
        self.calls = []

    def get_filings(self, *, form=None, amendments=True,
                    trigger_full_load=True):
        self.calls.append((form, amendments, trigger_full_load))
        return self.recent if trigger_full_load is False else self.full


def test_company_filings_uses_recent_block_when_sufficient():
    company = _FakeCompany(range(5), range(10))
    out = sfa._company_filings(company, "10-K", min_count=5)
    assert len(out) == 5
    assert company.calls == [("10-K", True, False)]


def test_company_filings_falls_back_when_recent_is_short():
    company = _FakeCompany(range(2), range(10))
    out = sfa._company_filings(company, "10-K", min_count=5)
    assert len(out) == 10
    assert company.calls[-1] == ("10-K", True, True)


def test_company_filings_passes_amendments_flag_through():
    company = _FakeCompany(range(5), range(10))
    sfa._company_filings(company, "10-K", min_count=5, amendments=False)
    assert company.calls == [("10-K", False, False)]


def test_company_filings_supports_minimal_get_filings_signature():
    class Minimal:
        def get_filings(self, form):
            return _Filings(range(3))

    assert len(sfa._company_filings(Minimal(), "4", min_count=2)) == 3


def test_adr_ratio_skips_cover_for_domestic_annual_filer():
    class Domestic:
        _identifier = "DOMESTIC_TEST"
        _quarterly = False
        _periods = 5
        is_foreign_private_issuer = False

        def _fetch_filing_report(self, pattern):
            raise AssertionError("Cover R-file must not be fetched")

    assert NotesMixin.get_adr_ratio(Domestic()) is None


def test_adr_ratio_still_parses_foreign_cover():
    class Foreign:
        _identifier = "FOREIGN_TEST"
        _quarterly = False
        _periods = 5
        is_foreign_private_issuer = True
        _ADR_RATIOS = {}

        def _fetch_filing_report(self, pattern):
            return pd.DataFrame([[
                "Title of 12(b) Security",
                "American Depositary Receipts, each representing one B Share",
            ]])

    out = NotesMixin.get_adr_ratio(Foreign())
    assert out is not None and out["ratio"] == 1


def test_analyzer_reuses_supplied_company(monkeypatch):
    def boom(self):
        raise AssertionError("_load_company must be skipped")

    monkeypatch.setattr(sfa.StockFinancialAnalyzer, "_load_company", boom)
    dummy = object()
    analyzer = sfa.StockFinancialAnalyzer("AAPL", periods=5, _company=dummy)
    assert analyzer._company is dummy


# ---------------------------------------------------------------------
# B5: one parsed XBRL per accession, shared by all consumers
# ---------------------------------------------------------------------

def _fresh_cache(monkeypatch):
    fresh = sfa._SimpleCache()
    fresh._dir = None          # memory only
    monkeypatch.setattr(sfa, "_cache", fresh)
    return fresh


def test_xbrl_for_filing_reuses_by_accession(monkeypatch):
    _fresh_cache(monkeypatch)
    calls = []
    fake = object()

    class F:
        accession_no = "TEST-B5-ACC-1"

    def fake_from_filing(filing):
        calls.append(1)
        return fake

    monkeypatch.setattr(sfa.XBRL, "from_filing",
                        staticmethod(fake_from_filing))
    assert sfa._get_xbrl_for_filing(F()) is fake
    assert sfa._get_xbrl_for_filing(F()) is fake
    assert calls == [1]


def test_xbrl_for_filing_negative_caches_missing_xbrl(monkeypatch):
    _fresh_cache(monkeypatch)
    calls = []

    class F:
        accession_no = "TEST-B5-ACC-2"

    def fake_from_filing(filing):
        calls.append(1)
        return None

    monkeypatch.setattr(sfa.XBRL, "from_filing",
                        staticmethod(fake_from_filing))
    assert sfa._get_xbrl_for_filing(F()) is None
    assert sfa._get_xbrl_for_filing(F()) is None
    assert len(calls) == 1


def test_cover_page_shares_uses_shared_xbrl(monkeypatch):
    _fresh_cache(monkeypatch)
    a = sfa.StockFinancialAnalyzer.__new__(sfa.StockFinancialAnalyzer)
    a._identifier = "COVER_TEST"
    a._periods = 5
    a._quarterly = False
    a._company = object()

    class _Filing:
        def obj(self):
            raise AssertionError("f.obj() must not be called")

    monkeypatch.setattr(sfa, "_company_filings",
                        lambda *args, **kwargs: [_Filing()])

    class _Q:
        def to_dataframe(self, *cols):
            return pd.DataFrame({
                "concept": ["dei:EntityCommonStockSharesOutstanding"],
                "numeric_value": [12345],
            })

    class _XBRL:
        def query(self, name):
            assert name == "EntityCommonStockSharesOutstanding"
            return _Q()

    monkeypatch.setattr(sfa, "_get_xbrl_for_filing", lambda f: _XBRL())
    shares, source = a._cover_page_shares_cached()
    assert shares == 12345
    assert "cover page" in source


# ---------------------------------------------------------------------
# D5: parallel XBRL build preserves from_filings' order/amendment filter
# ---------------------------------------------------------------------

def test_get_xbrls_preserves_newest_first_order_and_drops_amendments(monkeypatch):
    _fresh_cache(monkeypatch)
    a = sfa.StockFinancialAnalyzer.__new__(sfa.StockFinancialAnalyzer)
    a._identifier = "ORDER_TEST"
    a._periods = 3
    a._quarterly = False
    a._company = object()

    class F(list):
        def latest(self, n):
            return self[:n]

        def filter(self, amendments=True):
            if amendments is False:
                return F([f for f in self
                          if not (f.form or "").endswith("/A")])
            return self

    newest = SimpleNamespace(filing_date="2026-01-01", form="10-K",
                             accession_no="new")
    amend = SimpleNamespace(filing_date="2025-06-01", form="10-K/A",
                            accession_no="amend")
    older = SimpleNamespace(filing_date="2025-01-01", form="10-K",
                            accession_no="old")
    monkeypatch.setattr(sfa, "_company_filings",
                        lambda *args, **kwargs: F([older, amend, newest]))
    monkeypatch.setattr(
        sfa, "_get_xbrl_for_filing",
        lambda f: SimpleNamespace(accession=f.accession_no))
    captured = {}

    def fake_from_xbrl_objects(xs):
        captured["xs"] = xs
        return "STITCH"

    monkeypatch.setattr(sfa.XBRLS, "from_xbrl_objects",
                        staticmethod(fake_from_xbrl_objects))
    assert a._get_xbrls() == "STITCH"
    assert [x.accession for x in captured["xs"]] == ["new", "old"]


# ---------------------------------------------------------------------
# E1: stable, versioned raw/derived cache namespaces
# ---------------------------------------------------------------------

def test_cache_namespace_paths_are_separate(tmp_path):
    c = sfa._SimpleCache()
    c._dir = str(tmp_path)
    raw = c._path("raw|same")
    derived = c._path("derived|same")
    assert raw != derived
    assert os.path.basename(raw).startswith(sfa._CACHE_NS_RAW)
    assert os.path.basename(derived).startswith(sfa._CACHE_NS)


def test_cache_clear_removes_both_namespaces(tmp_path):
    c = sfa._SimpleCache()
    c._dir = str(tmp_path)
    c._disk_set("raw|x", 1, 3600)
    c._disk_set("derived|y", 2, 3600)
    assert len(list(tmp_path.glob("*.pkl"))) == 2
    c.clear()
    assert not list(tmp_path.glob("*.pkl"))


def test_cache_identity_ignores_mtime_and_tracks_version(monkeypatch):
    first = sfa._cache_identity()
    monkeypatch.setattr(
        sfa.os, "stat",
        lambda path: SimpleNamespace(st_mtime_ns=1, st_size=1))
    assert sfa._cache_identity() == first
    monkeypatch.setattr(sfa, "_CACHE_SCHEMA_VERSION", "different")
    assert sfa._cache_identity() != first


def test_cache_key_starts_with_namespace():
    class I:
        _identifier = "X"
        _quarterly = False
        _periods = 5

    assert sfa._cache_key(I(), "m").startswith("derived|X|")
    assert sfa._cache_key(I(), "m", namespace="raw").startswith("raw|X|")


# ---------------------------------------------------------------------
# 13F: build Filing directly from the EFTS hit (no accession lookup)
# ---------------------------------------------------------------------

def test_direct_filing_from_efts_result_matches_library_metadata():
    result = EFTSResult(
        accession_number="0001234567-26-000001",
        form="13F-HR",
        filed="2026-08-14",
        company="Manager LP",
        cik="1234567",
    )
    filing = fin_inst_mod._direct_filing_from_result(result)
    assert isinstance(filing, edgar.Filing)
    assert filing.cik == 1234567
    assert filing.company == "Manager LP"
    assert filing.form == "13F-HR"
    assert filing.filing_date == "2026-08-14"
    assert filing.accession_no == "0001234567-26-000001"


def test_direct_filing_from_efts_result_without_cik_is_none():
    result = EFTSResult(
        accession_number="0001234567-26-000001",
        form="13F-HR",
        filed="2026-08-14",
        company="Manager LP",
        cik=None,
    )
    assert fin_inst_mod._direct_filing_from_result(result) is None


def test_direct_filing_from_non_efts_result_is_none():
    class FakeResult:
        accession_number = "0001234567-26-000001"
        form = "13F-HR"
        filed = "2026-08-14"
        company = "Manager LP"
        cik = "1234567"

    assert fin_inst_mod._direct_filing_from_result(FakeResult()) is None


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(pytest.main([__file__, "-q"]))