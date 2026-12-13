"""Silver oracle gate (optimization plan 0.6).

Two jobs:
  1. Drift guard — recompute the CURRENT Python silver kernels over the frozen
     fixtures and assert identical output. Any accidental kernel change fails.
  2. Phase 3 contract — the explicit boundary assertions below document the exact
     semantics the native Spark rewrite must reproduce (tolerance strictness,
     source tie-break, duration gaps, null ordering, fp defaults). The frozen
     ``expected`` rows in silver_cases.json are the row-level oracle.

Offline, deterministic, no Spark.
"""

import json
from datetime import date, timedelta
from pathlib import Path

import pytest

from fundamentals_etl import silver_facts as sf
from parity_utils import assert_rows_equal, parse_date_columns

FIXTURE = Path(__file__).resolve().parent / "fixtures" / "oracle" / "silver_cases.json"
DATA = json.loads(FIXTURE.read_text(encoding="utf-8"))

HIST_KEYS = ["cik", "taxonomy", "tag", "unit", "end_date", "period_type", "accn", "source"]
CUR_KEYS = ["cik", "taxonomy", "tag", "unit", "end_date", "period_type"]
IDX_KEYS = ["cik", "period_end", "period_type"]


def _rehydrate(case):
    cf = parse_date_columns(case["cf_rows"], ["start_date", "end_date", "filed"])
    num = parse_date_columns(case["num_rows"], ["ddate"])
    sub = parse_date_columns(case["sub_rows"], ["filed"])
    med = case["min_end_date"]
    med = date.fromisoformat(med) if med else None
    return cf, num, sub, med


def _run(case):
    cf, num, sub, med = _rehydrate(case)
    facts = list(sf.facts_from_companyfacts(cf, min_end_date=med))
    facts.extend(sf.facts_from_fsds(num, sub, min_end_date=med))
    hist = sf.build_fact_history(facts)
    return hist, sf.build_fact_current(hist), sf.build_period_index(hist)


@pytest.mark.parametrize("case", DATA["cases"], ids=[c["name"] for c in DATA["cases"]])
def test_kernel_matches_frozen_oracle(case):
    hist, cur, idx = _run(case)
    exp = case["expected"]
    assert_rows_equal(hist, exp["fact_history"], HIST_KEYS, label=f"{case['name']}.history")
    assert_rows_equal(cur, exp["fact_current"], CUR_KEYS, label=f"{case['name']}.current")
    assert_rows_equal(idx, exp["period_index"], IDX_KEYS, label=f"{case['name']}.index")


@pytest.mark.parametrize("b", DATA["classify_boundaries"],
                         ids=[f"{b['form']}_{b['start']}_{b['end']}" for b in DATA["classify_boundaries"]])
def test_classify_boundaries(b):
    start = date.fromisoformat(b["start"]) if b["start"] else None
    end = date.fromisoformat(b["end"])
    assert list(sf.classify_period(start, end, b["form"])) == b["expected"]


# ---------------------------------------------------------------------------
# Explicit Phase 3 contract assertions (hand-derived, independent of fixture)
# ---------------------------------------------------------------------------


def _f(val=100.0, filed=date(2026, 2, 1), accn="a1", start=date(2025, 1, 1),
       end=date(2025, 12, 31), form="10-K", source="companyfacts", fp="FY", unit="USD"):
    return sf.FactInput(cik=1, taxonomy="us-gaap", tag="Revenues", unit=unit,
                        start_date=start, end_date=end, val=val, accn=accn, form=form,
                        filed=filed, fy=end.year, fp=fp, source=source, manifest_id="m1")


def test_tolerance_is_strict_greater_than():
    # diff exactly 0.5% of latest (100.0) -> NOT ambiguous (strict >).
    hist = sf.build_fact_history([_f(val=100.5, accn="old"), _f(val=100.0, filed=date(2026, 3, 1), accn="new")])
    cur = sf.build_fact_current(hist)
    assert cur[0]["ambiguity"] is None and cur[0]["val"] == 100.0
    # diff just above -> ambiguous, val None.
    hist2 = sf.build_fact_history([_f(val=100.51, accn="old"), _f(val=100.0, filed=date(2026, 3, 1), accn="new")])
    cur2 = sf.build_fact_current(hist2)
    assert cur2[0]["ambiguity"] == "AMBIGUOUS_TAG" and cur2[0]["val"] is None


def test_tolerance_floor_uses_max_one():
    # latest 0.0 -> tol = 0.005 * max(1, 0) = 0.005
    hist = sf.build_fact_history([_f(val=0.006, accn="old"), _f(val=0.0, filed=date(2026, 3, 1), accn="new")])
    assert sf.build_fact_current(hist)[0]["ambiguity"] == "AMBIGUOUS_TAG"
    hist2 = sf.build_fact_history([_f(val=0.004, accn="old"), _f(val=0.0, filed=date(2026, 3, 1), accn="new")])
    assert sf.build_fact_current(hist2)[0]["ambiguity"] is None


def test_source_tiebreak_cf_before_fsds():
    # Identical (start,end,filed,accn): stable sort keeps companyfacts first,
    # fsds is latest. Phase 3 must add source_rank to replicate deterministically.
    cf = _f(val=100.0, accn="x1", source="companyfacts")
    fs = _f(val=100.0, accn="x1", source="fsds")
    hist = sf.build_fact_history([cf, fs])
    assert hist[0]["source"] == "companyfacts"
    assert hist[0]["superseded_by"] == "x1"
    assert hist[1]["source"] == "fsds" and hist[1]["superseded_by"] is None
    cur = sf.build_fact_current(hist)
    assert cur[0]["accn"] == "x1" and cur[0]["ambiguity"] is None


def test_duration_gap_131_to_149_is_other():
    assert sf.classify_period(date(2026, 1, 1), date(2026, 5, 12), "10-Q")[0] == "other"  # 131
    assert sf.classify_period(date(2026, 1, 1), date(2026, 5, 21), "10-Q")[0] == "other"  # 140
    assert sf.classify_period(date(2026, 1, 1), date(2026, 5, 11), "10-Q")[0] == "quarter_extended"  # 130


def test_null_filed_and_accn_sort_first():
    hist = sf.build_fact_history([_f(val=2.0, filed=date(2026, 2, 1), accn="a1"),
                                  _f(val=1.0, filed=None, accn=None)])
    assert hist[0]["filed"] is None and hist[0]["accn"] is None
    assert hist[0]["superseded_by"] == "a1"


def test_fp_empty_defaults_by_period_type():
    idx = sf.build_period_index(sf.build_fact_history([_f(fp="")]))
    assert idx[0]["fiscal_period"] == "FY"
    q = _f(start=date(2026, 1, 1), end=date(2026, 4, 1), form="10-Q", fp="")
    idxq = sf.build_period_index(sf.build_fact_history([q]))
    assert idxq[0]["fiscal_period"] == "Q"


def test_instant_and_other_excluded_from_index():
    facts = [_f(start=None, end=date(2026, 6, 30), form="10-Q"),
             _f(start=date(2026, 1, 1), end=date(2026, 5, 21), form="10-Q"),
             _f(start=date(2026, 1, 1), end=date(2026, 4, 1), form="10-Q", fp="Q1")]
    idx = sf.build_period_index(sf.build_fact_history(facts))
    assert {r["period_type"] for r in idx} == {"quarter"}


def test_amendment_flag_and_annual_classification():
    h = sf.build_fact_history([_f(form="10-K/A")])
    assert h[0]["is_amendment"] is True and h[0]["period_type"] == "annual"


def test_fsds_qtrs_start_approximation_and_instant():
    subs = [{"adsh": "a", "cik": 1, "form": "10-K", "filed": date(2026, 2, 1), "fy": 2025, "fp": "FY"}]
    n4 = [{"adsh": "a", "tag": "R", "version": "us-gaap/2025", "ddate": date(2025, 12, 31),
           "qtrs": 4, "uom": "USD", "segments": "", "coreg": "", "value": 1.0}]
    f4 = list(sf.facts_from_fsds(n4, subs))[0]
    assert f4.start_date == date(2025, 12, 31) - timedelta(days=364)
    n0 = [dict(n4[0], qtrs=0)]
    f0 = list(sf.facts_from_fsds(n0, subs))[0]
    assert f0.start_date is None
    assert sf.classify_period(f0.start_date, f0.end_date, f0.form)[0] == "instant"
