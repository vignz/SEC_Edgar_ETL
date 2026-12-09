"""
test_13f_panel.py
=================
Offline tests for the Phase 1 (2026-11-22) quarter-scoped 13F reverse
lookup: per-quarter EFTS windows, pre-download de-duplication, CUSIP-set /
normalized-name matching, attrition diagnostics, transport-failure cache
semantics, and reliable-period flow anchoring.

No network: edgar.search_filings is stubbed, the analyzer is constructed
without __init__ (no Company load), the module cache is replaced with a
fresh memory-only instance, and the clock is frozen at 2026-11-22 — eight
days past the Q3-2026 filing deadline, so Q3 is provisional and Q2 is the
latest reliable quarter.

Runnable with pytest::

    python -m pytest test_13f_panel.py -v
"""

from __future__ import annotations

from datetime import date, datetime
from types import SimpleNamespace

import pandas as pd
import pytest

import tools.Stmt_Analysis.stock_financial_analyzer as sfa
from tools.Stmt_Analysis.fin_signals import reliable_13f_periods as _real_reliable

FROZEN_NOW = datetime(2026, 11, 22, 12, 0, 0)
APPLE = "Apple Inc."
AAPL_CUSIP = "037833100"


# =====================================================================
# Stubs
# =====================================================================

class _Fake13F:
    def __init__(self, holdings: pd.DataFrame, period: str,
                 name: str = "Fake Manager"):
        self.holdings = holdings
        self.report_period = period
        self.management_company_name = name


class _FakeFiling:
    def __init__(self, obj, filing_date: str = "2026-08-10"):
        self._obj = obj
        self.filing_date = filing_date
        self.filing_url = "https://example.invalid/filing"

    def obj(self):
        return self._obj


class _FakeResult:
    def __init__(self, acc, cik, period, filed, filing=None,
                 company="Fake Manager", downloads=None):
        self.accession_number = acc
        self.cik = cik
        self.period = period
        self.filed = filed
        self.company = company
        self.form = "13F-HR"
        self._filing = filing
        self._downloads = downloads

    def get_filing(self):
        if self._downloads is not None:
            self._downloads.append(self.accession_number)
        if self._filing is None:
            raise RuntimeError("download failed")
        return self._filing


class _FakeSearch:
    def __init__(self, results, total=None, more=None):
        self.results = list(results)
        self.total = total if total is not None else len(self.results)
        self._more = list(more or [])

    def fetch_more(self, n):
        return _FakeSearch(self.results + self._more[:n], total=self.total)


def _holdings(rows):
    return pd.DataFrame(
        rows, columns=["Cusip", "Issuer", "SharesPrnAmount", "Value",
                       "Class", "Type"])


def _apple_row(cusip=AAPL_CUSIP, shares=1000.0, value=250_000.0,
               issuer="APPLE INC"):
    return [cusip, issuer, shares, value, "COM", "SOLE"]


def _result(acc, cik, period, filed, rows=None, downloads=None,
            issuer_name="Fake Manager"):
    holdings = _holdings(rows if rows is not None else [_apple_row()])
    filing = _FakeFiling(_Fake13F(holdings, period, issuer_name), filed)
    return _FakeResult(acc, cik, period, filed, filing, issuer_name,
                       downloads)


class _FrozenDatetime(datetime):
    @classmethod
    def now(cls, tz=None):
        return FROZEN_NOW if tz is None else FROZEN_NOW.replace(tzinfo=tz)


@pytest.fixture
def analyzer(monkeypatch):
    a = sfa.StockFinancialAnalyzer.__new__(sfa.StockFinancialAnalyzer)
    a._identifier = "AAPL"
    a._periods = 5
    a._quarterly = False
    a._cusips = set()
    a._company = SimpleNamespace(name=APPLE, cik=320193)
    fresh = sfa._SimpleCache()
    fresh._dir = None                      # memory-only: no disk mirror
    monkeypatch.setattr(sfa, "_cache", fresh)
    monkeypatch.setattr(sfa._rate_limiter, "acquire",
                        lambda tokens=1.0: None)
    monkeypatch.setattr(sfa, "_FETCH_WORKERS", 1)
    monkeypatch.setattr(sfa, "datetime", _FrozenDatetime)
    monkeypatch.setattr(
        sfa, "reliable_13f_periods",
        lambda periods, **kw: _real_reliable(periods, now=FROZEN_NOW))
    sfa.fetch_stats()                      # reset phase counters
    return a


@pytest.fixture
def stub_search(monkeypatch):
    """Install a fake edgar.search_filings; returns (calls, installer)."""
    calls = []

    def install(handler):
        def fake_search(**kwargs):
            calls.append(kwargs)
            return handler(kwargs)
        monkeypatch.setattr(sfa.edgar, "search_filings", fake_search)
        return calls

    return calls, install


# =====================================================================
# Quarter targeting (pure helper)
# =====================================================================

def test_target_quarters_deadline_passed():
    qs = sfa._13f_target_quarters(4, now=FROZEN_NOW)
    assert qs == [date(2026, 9, 30), date(2026, 6, 30),
                  date(2026, 3, 31), date(2025, 12, 31)]


def test_target_quarters_skips_pre_deadline_quarter():
    # Nov 10: the Q3 deadline (Nov 14) has NOT passed — Q3 is skipped
    # entirely (only early filers exist; not worth the hit budget).
    qs = sfa._13f_target_quarters(4, now=datetime(2026, 11, 10))
    assert qs == [date(2026, 6, 30), date(2026, 3, 31),
                  date(2025, 12, 31), date(2025, 9, 30)]
    # Deadline day itself counts (>= comparison).
    assert sfa._13f_target_quarters(1, now=datetime(2026, 11, 14)) == [
        date(2026, 9, 30)]


# =====================================================================
# Issuer-name normalization (pure helpers)
# =====================================================================

def test_issuer_tokens_normalization():
    assert sfa._issuer_tokens("Apple Inc.") == ["apple"]
    assert sfa._issuer_tokens("ALIBABA GROUP HLDG LTD") == [
        "alibaba", "group", "holding"]
    assert sfa._issuer_tokens("Uber Technologies, Inc") == [
        "uber", "technologies"]
    assert sfa._issuer_tokens(None) == []


def test_issuer_name_matches_variants():
    apple = sfa._issuer_tokens(APPLE)
    assert sfa._issuer_name_matches(apple, "APPLE INC")
    assert sfa._issuer_name_matches(apple, "Apple Inc. - Common Stock")
    assert sfa._issuer_name_matches(apple, "APPLE INC COM")
    baba = sfa._issuer_tokens("Alibaba Group Holding Limited")
    assert sfa._issuer_name_matches(baba, "ALIBABA GROUP HLDG LTD")
    uber = sfa._issuer_tokens("Uber Technologies, Inc")
    assert sfa._issuer_name_matches(uber, "UBER TECHNOLOGIES INC")


def test_issuer_name_matches_rejects_different_issuers():
    apple = sfa._issuer_tokens(APPLE)
    # Extra distinctive tokens are NOT noise: no false coverage.
    assert not sfa._issuer_name_matches(apple, "Apple Hospitality REIT Inc")
    assert not sfa._issuer_name_matches(apple, "Microsoft Corp")
    assert not sfa._issuer_name_matches(apple, "")
    first_bank = sfa._issuer_tokens("First Bank")
    assert not sfa._issuer_name_matches(first_bank, "First Bank of Springfield")
    assert not sfa._issuer_name_matches([], "APPLE INC")


# =====================================================================
# Quarter fetch: window, matching, dedup, attrition
# =====================================================================

def test_quarter_fetch_window_and_match(analyzer, stub_search):
    calls, install = stub_search
    install(lambda kw: _FakeSearch(
        [_result("A1", "111", "2026-06-30", "2026-08-10")]))
    df = analyzer._fetch_13f_quarter("2026-06-30", 100)
    assert len(calls) == 1
    kw = calls[0]
    assert kw["query"] == f'"{APPLE}"'
    assert kw["forms"] == "13F-HR"
    assert kw["start_date"] == "2026-06-30"
    assert kw["end_date"] == "2026-08-29"   # period_end + 60 days
    assert len(df) == 1
    assert df.iloc[0]["manager_cik"] == "111"
    assert df.iloc[0]["shares"] == 1000.0
    # Metadata survives the slim projection inside _fetch_one.
    assert df.iloc[0]["manager_name"] == "Fake Manager"
    assert df.iloc[0]["filing_url"] == "https://example.invalid/filing"
    # CUSIP bootstrapped from the match
    assert analyzer._cusips == {AAPL_CUSIP}
    diag = df.attrs["sfa_13f_diag"]
    assert diag["efts_total"] == 1
    assert diag["hits_selected"] == 1
    assert diag["downloads_ok"] == 1
    assert diag["downloads_failed"] == 0
    assert diag["unmatched"] == 0
    assert diag["matched_rows"] == 1


def test_quarter_dedup_amendment_and_foreign_period(analyzer, stub_search):
    calls, install = stub_search
    downloads = []
    hr = _result("A1", "111", "2026-06-30", "2026-08-10",
                 downloads=downloads)
    hra = _result("A2", "111", "2026-06-30", "2026-08-20",
                  downloads=downloads)
    # A late filing for a DIFFERENT period inside the window: skipped
    # before any download.
    other = _result("A3", "222", "2026-03-31", "2026-07-15",
                    downloads=downloads)
    install(lambda kw: _FakeSearch([hr, hra, other, hra]))  # A2 listed twice
    df = analyzer._fetch_13f_quarter("2026-06-30", 100)
    # Only the amendment (latest filed) is downloaded; the original, the
    # duplicate accession and the foreign period never cost a request.
    assert downloads == ["A2"]
    assert len(df) == 1
    assert df.iloc[0]["manager_cik"] == "111"
    assert df.attrs["sfa_13f_diag"]["hits_selected"] == 1


def test_quarter_multi_class_no_shortcircuit(analyzer, stub_search):
    calls, install = stub_search
    analyzer._cusips = {AAPL_CUSIP}      # one class already known
    rows = [_apple_row(cusip=AAPL_CUSIP),
            _apple_row(cusip="037833209", shares=500.0)]
    install(lambda kw: _FakeSearch(
        [_result("A1", "111", "2026-06-30", "2026-08-10", rows=rows)]))
    df = analyzer._fetch_13f_quarter("2026-06-30", 100)
    # Old cascade stopped at the first CUSIP hit; both classes now match.
    assert len(df) == 2
    assert analyzer._cusips == {AAPL_CUSIP, "037833209"}


def test_quarter_attrition_counters(analyzer, stub_search):
    calls, install = stub_search
    msft = _result("A1", "111", "2026-06-30", "2026-08-10",
                   rows=[_apple_row(cusip="594918104",
                                    issuer="Microsoft Corp")])
    broken = _FakeResult("A2", "222", "2026-06-30", "2026-08-11",
                         filing=None)
    good = _result("A3", "333", "2026-06-30", "2026-08-12")
    install(lambda kw: _FakeSearch([msft, broken, good]))
    df = analyzer._fetch_13f_quarter("2026-06-30", 100)
    diag = df.attrs["sfa_13f_diag"]
    assert diag["downloads_ok"] == 2       # msft + good parsed fine
    assert diag["downloads_failed"] == 1   # broken never produced holdings
    assert diag["unmatched"] == 1          # msft holds a different issuer
    assert diag["matched_rows"] == 1
    assert len(df) == 1
    # Per-phase counters land in fetch_stats() under the 13f_filing phase.
    stats = sfa.fetch_stats(reset=False)
    phase = stats.get("13f_filing", {})
    assert phase.get("13f_download_failed", 0) >= 1
    assert phase.get("13f_unmatched", 0) >= 1


def test_quarter_pagination_over_100_hits(analyzer, stub_search):
    calls, install = stub_search
    page1 = [_result(f"A{i}", str(100 + i), "2026-06-30", "2026-08-10")
             for i in range(100)]
    page2 = [_result(f"B{i}", str(300 + i), "2026-06-30", "2026-08-11")
             for i in range(50)]
    install(lambda kw: _FakeSearch(page1, total=150, more=page2))
    df = analyzer._fetch_13f_quarter("2026-06-30", 150)
    assert len(df) == 150                  # both pages, 150 unique managers
    assert df.attrs["sfa_13f_diag"]["efts_total"] == 150
    assert df.attrs["sfa_13f_diag"]["hits_fetched"] == 150


def test_quarter_excludes_options_and_principal_rows(analyzer, stub_search):
    """P1.2: options (PutCall) and principal-amount (Type=Principal) rows
    are not share counts — excluded from the panel so they cannot poison
    share aggregates / top_holders (the BNP 49,834 'shares' / $1.44B =
    ~$29k/share artifact). Plain shares rows (Type=Shares or legacy SOLE,
    no PutCall) are kept — fail-open."""
    calls, install = stub_search
    holdings = pd.DataFrame(
        [[AAPL_CUSIP, "APPLE INC", 1000.0, 250_000.0, "COM", "Shares", ""],
         [AAPL_CUSIP, "APPLE INC", 49834.0, 1.44e9, "COM", "Shares", "Call"],
         [AAPL_CUSIP, "APPLE INC", 50000.0, 5.0e7, "COM", "Principal", ""]],
        columns=["Cusip", "Issuer", "SharesPrnAmount", "Value", "Class",
                 "Type", "PutCall"])
    filing = _FakeFiling(_Fake13F(holdings, "2026-06-30", "BNP Paribas"),
                         "2026-08-10")
    res = _FakeResult("A1", "111", "2026-06-30", "2026-08-10", filing,
                      "BNP Paribas")
    install(lambda kw: _FakeSearch([res]))
    df = analyzer._fetch_13f_quarter("2026-06-30", 100)
    assert len(df) == 1                       # only the plain shares row
    assert df.iloc[0]["shares"] == 1000.0
    assert df.iloc[0]["share_type"] == "Shares"
    assert df.attrs["sfa_13f_diag"]["options_prn_excluded"] == 2


# =====================================================================
# Cache semantics (Phase 1 step 4)
# =====================================================================

def test_transport_failure_not_negative_cached(analyzer, stub_search):
    calls, install = stub_search

    def down(kw):
        raise RuntimeError("EFTS down")

    install(down)
    with pytest.raises(RuntimeError):
        analyzer._fetch_13f_quarter("2026-06-30", 100)
    # Nothing stored: the next caller retries instead of inheriting the
    # outage for the negative TTL.
    install(lambda kw: _FakeSearch(
        [_result("A1", "111", "2026-06-30", "2026-08-10")]))
    df = analyzer._fetch_13f_quarter("2026-06-30", 100)
    assert len(df) == 1
    assert len(calls) >= 2


def test_genuine_empty_is_negative_cached(analyzer, stub_search):
    calls, install = stub_search
    install(lambda kw: _FakeSearch([], total=0))
    first = analyzer._fetch_13f_quarter("2026-06-30", 100)
    second = analyzer._fetch_13f_quarter("2026-06-30", 100)
    assert first.empty and second.empty
    assert len(calls) == 1                 # second call served from cache


# =====================================================================
# Panel: concat, global positions, shared fetch, diagnostics
# =====================================================================

def _panel_handler(downloads=None):
    """Per-quarter results keyed by the search's start_date."""
    by_quarter = {
        "2026-09-30": [_result("Q3-1", "1", "2026-09-30", "2026-11-10",
                               downloads=downloads)],
        "2026-06-30": [
            _result("Q2-2", "2", "2026-06-30", "2026-08-12",
                    downloads=downloads),
            _result("Q2-1", "1", "2026-06-30", "2026-08-10",
                    downloads=downloads)],
        "2026-03-31": [_result("Q1-1", "1", "2026-03-31", "2026-05-10",
                               downloads=downloads)],
        "2025-12-31": [_result("Q4-1", "1", "2025-12-31", "2026-02-10",
                               downloads=downloads)],
    }

    def handler(kw):
        return _FakeSearch(by_quarter.get(kw["start_date"], []))
    return handler


def test_panel_concat_global_idx_and_shared_fetch(analyzer, stub_search):
    calls, install = stub_search
    install(_panel_handler())
    panel = analyzer._fetch_13f_panel(4, 100)
    assert len(calls) == 4                 # one search per quarter
    assert len(panel) == 5
    # Newest quarter first; global filing positions across quarters.
    assert list(panel["_result_idx"]) == [0, 1, 2, 3, 4]
    assert list(panel["manager_cik"]) == ["1", "2", "1", "1", "1"]
    periods = list(panel["report_period"])
    assert periods[0] == "2026-09-30"
    assert periods[1] == "2026-06-30"

    # Both public views slice the SAME cached panel: no new searches.
    holders = analyzer.get_institutional_holders(limit=2)
    assert len(holders) == 2               # first two filing positions
    assert "_result_idx" not in holders.columns
    flow = analyzer.get_institutional_buyers_sellers(quarters=2, limit=100)
    assert not flow.empty
    assert len(calls) == 4                 # still one panel fetch

    # Diagnostics aggregate per quarter and survive the cache round-trip.
    diag = panel.attrs["sfa_13f_diag"]
    assert set(diag) == {"2026-09-30", "2026-06-30", "2026-03-31",
                         "2025-12-31"}
    stats = analyzer.get_13f_fetch_stats()
    assert set(stats) == set(diag)
    assert stats["2026-06-30"]["hits_selected"] == 2


def test_panel_all_transport_failed_raises(analyzer, stub_search):
    calls, install = stub_search

    def down(kw):
        raise RuntimeError("EFTS down")

    install(down)
    with pytest.raises(RuntimeError, match="all 13F quarter searches"):
        analyzer._fetch_13f_panel(4, 100)
    # A full outage must not negative-cache: views return empty, and a
    # later working search is fetched fresh.
    assert analyzer.get_institutional_holders(limit=50).empty
    install(_panel_handler())
    assert not analyzer._fetch_13f_panel(4, 100).empty


def test_flow_excludes_provisional_period(analyzer, stub_search):
    calls, install = stub_search
    # Q3 (provisional at the frozen clock): only manager 1 has filed.
    # Q2 vs Q1 (reliable): manager 1 +10 shares, manager 2 -50 shares.
    by_quarter = {
        "2026-09-30": [_result("Q3-1", "1", "2026-09-30", "2026-11-10",
                               rows=[_apple_row(shares=100.0)])],
        "2026-06-30": [
            _result("Q2-1", "1", "2026-06-30", "2026-08-10",
                    rows=[_apple_row(shares=100.0)]),
            _result("Q2-2", "2", "2026-06-30", "2026-08-11",
                    rows=[_apple_row(shares=200.0)])],
        "2026-03-31": [
            _result("Q1-1", "1", "2026-03-31", "2026-05-10",
                    rows=[_apple_row(shares=90.0)]),
            _result("Q1-2", "2", "2026-03-31", "2026-05-11",
                    rows=[_apple_row(shares=250.0)])],
        "2025-12-31": [],
    }
    install(lambda kw: _FakeSearch(by_quarter.get(kw["start_date"], [])))
    flow = analyzer.get_institutional_buyers_sellers(quarters=2, limit=100)
    assert not flow.empty
    # The comparison is Q2 vs Q1 — NOT the partial Q3 census, which would
    # have manufactured a phantom CLOSED for manager 2.
    assert set(flow["action"]) == {"INCREASED", "DECREASED"}
    assert "CLOSED" not in set(flow["action"])
    assert set(flow["manager_cik"]) == {"1", "2"}
    assert (flow["current_period"] == pd.Timestamp("2026-06-30")).all()
    by_mgr = flow.set_index("manager_cik")
    assert by_mgr.loc["1", "shares_change"] == 10.0
    assert by_mgr.loc["2", "shares_change"] == -50.0
    # Full census (efts_total == hits_fetched): no sampling caveat.
    fs = flow.attrs["sfa_13f_flow_sampling"]
    assert fs["current"]["period"] == "2026-06-30"
    assert fs["current"]["sampled"] is False
    assert fs["previous"]["sampled"] is False


def test_canonical_signal_unifies_gate(analyzer, stub_search):
    calls, install = stub_search

    # 25 managers in each reliable quarter (Q2/Q1), 1 early filer in
    # provisional Q3, universe = 30 filers per quarter.
    def handler(kw):
        p = kw["start_date"]
        if p == "2026-09-30":
            rs = [_result("Q3-0", "999", p, "2026-11-10")]
        elif p in ("2026-06-30", "2026-03-31"):
            rs = [_result(f"{p}-{i}", str(100 + i), p, "2026-08-10")
                  for i in range(25)]
        else:
            rs = []
        return _FakeSearch(rs, total=30 if rs else 0)

    install(handler)
    sig = analyzer.get_institutional_signal()
    assert sig["anchor_period"] == "2026Q2"
    assert sig["managers_found"] == 25
    assert sig["expected_managers"] == 30
    assert sig["eligible"] is True             # absolute floor (20)
    assert sig["gate_basis"] == "absolute_floor"
    assert abs(sig["coverage_quality"] - 25 / 30) < 1e-9
    assert sig["provisional_periods"] == ["2026Q3"]
    # Flat QoQ (identical shares) -> NEUTRAL, not a fabricated direction.
    assert sig["signal"] == "NEUTRAL"
    # The flow view anchors on the SAME quarter the signal counted.
    flow = analyzer.get_institutional_buyers_sellers(quarters=2, limit=25)
    assert (flow["current_period"] == pd.Timestamp("2026-06-30")).all()
    assert flow["manager_cik"].nunique() == 25


def test_canonical_signal_census_rescue(analyzer, stub_search):
    calls, install = stub_search

    # 8 managers of a 10-filer universe: below the 20 floor, but an 80%
    # census passes — the small-cap case the fixed 100 could never serve.
    def handler(kw):
        p = kw["start_date"]
        if p in ("2026-06-30", "2026-03-31"):
            rs = [_result(f"{p}-{i}", str(100 + i), p, "2026-08-10")
                  for i in range(8)]
            return _FakeSearch(rs, total=10)
        return _FakeSearch([], total=0)

    install(handler)
    sig = analyzer.get_institutional_signal()
    assert sig["managers_found"] == 8
    assert sig["eligible"] is True
    assert sig["gate_basis"] == "census"
    assert sig["expected_managers"] == 10


def test_flow_sampling_disclosure(analyzer, stub_search):
    calls, install = stub_search
    # Same reliable Q2/Q1 comparison, but the EFTS universe is far larger
    # than the downloaded sample: NEW/CLOSED would be sample-composition
    # artifacts, so both sides must be flagged as sampled.
    by_quarter = {
        "2026-09-30": [],
        "2026-06-30": [_result("Q2-1", "1", "2026-06-30", "2026-08-10",
                               rows=[_apple_row(shares=100.0)])],
        "2026-03-31": [_result("Q1-1", "1", "2026-03-31", "2026-05-10",
                               rows=[_apple_row(shares=90.0)])],
        "2025-12-31": [],
    }

    def handler(kw):
        rs = by_quarter.get(kw["start_date"], [])
        return _FakeSearch(rs, total=5000 if rs else 0)

    install(handler)
    flow = analyzer.get_institutional_buyers_sellers(quarters=2, limit=100)
    assert not flow.empty
    fs = flow.attrs["sfa_13f_flow_sampling"]
    assert fs["current"]["period"] == "2026-06-30"
    assert fs["current"]["sampled"] is True
    assert fs["current"]["efts_total"] == 5000
    assert fs["current"]["filings_sampled"] == 1
    assert fs["previous"]["period"] == "2026-03-31"
    assert fs["previous"]["sampled"] is True


# =====================================================================
# Phase 1 (2026-11-23): the pinned graph is stitched ONCE and shared
# =====================================================================

def test_xbrls_stitched_once_and_shared(analyzer, monkeypatch):
    """The pin set must keep the stitched graph alive across consumers so a
    report pays ONE stitch, not one per statement view (the measured 3x
    re-stitch regression the old LRU store caused).

    D5 (2026-11-24) builds the per-filing XBRL objects through
    ``_get_xbrl_for_filing`` and stitches with ``from_xbrl_objects``, so the
    fake hooks those two points rather than ``from_filings``.
    """
    calls = []

    class _FakeFiling:
        filing_date = "2026-01-01"
        form = "10-K"
        accession_no = "0000000000-26-000001"

    class _FakeFilings(list):
        def latest(self, n): return self
        def filter(self, amendments=True): return self

    analyzer._company.get_filings = lambda form: _FakeFilings([_FakeFiling()])
    fake_xbrl = SimpleNamespace(statements=SimpleNamespace())
    fake_xbrls = SimpleNamespace(statements=SimpleNamespace())

    def fake_get_xbrl(filing):
        calls.append(1)
        return fake_xbrl

    monkeypatch.setattr(sfa, "_get_xbrl_for_filing", fake_get_xbrl)
    monkeypatch.setattr(sfa.XBRLS, "from_xbrl_objects",
                        staticmethod(lambda xs: fake_xbrls))
    first = analyzer._get_xbrls()
    second = analyzer._get_xbrls()
    assert first is fake_xbrls and second is fake_xbrls
    assert len(calls) == 1                  # stitched once, shared via the pin
    # The request boundary releases the pinned graph...
    assert sfa._cache.evict_pinned() >= 1
    # ...so a later report re-stitches (fresh work, not a stale pin).
    analyzer._get_xbrls()
    assert len(calls) == 2
