from datetime import date

from fundamentals_etl.silver_facts import (
    FactInput,
    build_fact_current,
    build_fact_history,
    build_period_index,
    classify_period,
    facts_from_companyfacts,
    facts_from_fsds,
    standalone_q4,
    standalone_quarter,
)


def _fact(
    tag="Revenues",
    start=date(2025, 1, 1),
    end=date(2025, 12, 31),
    val=100.0,
    filed=date(2026, 2, 1),
    accn="a1",
    form="10-K",
    source="companyfacts",
    period_type=None,
):
    f = FactInput(
        cik=1, taxonomy="us-gaap", tag=tag, unit="USD",
        start_date=start, end_date=end, val=val, accn=accn,
        form=form, filed=filed, fy=end.year, fp="FY",
        source=source, manifest_id="m1",
    )
    if period_type is None:
        return f
    # For tests that need a specific classified type.
    return f


def test_classify_periods():
    assert classify_period(date(2025, 9, 1), date(2026, 9, 1), "10-K") == ("annual", 365)
    # 52/53-week years
    assert classify_period(date(2025, 9, 4), date(2026, 9, 3), "10-K")[0] == "annual"
    assert classify_period(date(2024, 9, 1), date(2025, 9, 1), "10-K")[0] == "annual"
    # standard quarter
    assert classify_period(date(2026, 1, 1), date(2026, 4, 1), "10-Q") == ("quarter", 90)
    # 16-week Q4
    assert classify_period(date(2026, 1, 1), date(2026, 4, 23), "10-Q") == (
        "quarter_extended", 112
    )
    # fiscal YTD
    assert classify_period(date(2026, 1, 1), date(2026, 7, 1), "10-Q")[0] == "ytd"
    # balance-sheet instant
    assert classify_period(None, date(2026, 6, 30), "10-Q") == ("instant", 0)


def test_facts_from_companyfacts():
    rows = [{
        "cik": 1, "taxonomy": "us-gaap", "tag": "Revenues", "unit": "USD",
        "start_date": date(2025, 1, 1), "end_date": date(2025, 12, 31),
        "val": 100.0, "accn": "a1", "form": "10-K", "filed": date(2026, 2, 1),
        "fy": 2025, "fp": "FY", "manifest_id": "m1",
    }]
    facts = list(facts_from_companyfacts(rows))
    assert len(facts) == 1
    assert facts[0].source == "companyfacts"
    assert facts[0].manifest_id == "m1"

    assert list(facts_from_companyfacts(rows, min_end_date=date(2026, 1, 1))) == []
    assert len(list(facts_from_companyfacts(
        rows, min_end_date=date(2024, 1, 1)))) == 1


def test_facts_from_fsds_joins_sub_and_filters_segments():
    subs = [{
        "adsh": "a1", "cik": 1, "form": "10-K", "filed": date(2026, 2, 1),
        "fy": 2025, "fp": "FY", "manifest_id": "m1",
    }]
    nums = [
        {
            "adsh": "a1", "tag": "Revenues", "version": "us-gaap/2025",
            "ddate": date(2025, 12, 31), "qtrs": 4, "uom": "USD",
            "segments": "", "coreg": "", "value": 100.0, "manifest_id": "m1",
        },
        {
            "adsh": "a1", "tag": "Revenues", "version": "us-gaap/2025",
            "ddate": date(2025, 12, 31), "qtrs": 4, "uom": "USD",
            "segments": "Segment=Cloud;", "coreg": "", "value": 50.0,
            "manifest_id": "m1",
        },
        {
            "adsh": "a1", "tag": "CustomTag", "version": "a1",
            "ddate": date(2025, 12, 31), "qtrs": 4, "uom": "USD",
            "segments": "", "coreg": "", "value": 10.0, "manifest_id": "m1",
        },
    ]
    facts = list(facts_from_fsds(nums, subs))
    assert len(facts) == 2
    assert facts[0].taxonomy == "us-gaap"
    assert facts[1].taxonomy == "custom"
    assert facts[0].start_date == date(2025, 1, 1)  # qtrs*91 approximation
    assert facts[0].form == "10-K"

    # 6-year filter: exclude anything older than the cutoff.
    filtered = list(facts_from_fsds(
        nums, subs, min_end_date=date(2026, 1, 1)))
    assert filtered == []


def test_fact_history_superseded_by():
    f1 = _fact(val=100.0, filed=date(2026, 2, 1), accn="a1")
    f2 = _fact(val=101.0, filed=date(2026, 3, 1), accn="a2")
    history = build_fact_history([f1, f2])
    assert len(history) == 2
    assert history[0]["superseded_by"] == "a2"
    assert history[1]["superseded_by"] is None
    assert history[1]["filed"] == date(2026, 3, 1)


def test_fact_current_ambiguous_tag():
    f1 = _fact(val=100.0, filed=date(2026, 2, 1), accn="a1")
    f2 = _fact(val=101.0, filed=date(2026, 3, 1), accn="a2")
    current = build_fact_current(build_fact_history([f1, f2]))
    assert len(current) == 1
    assert current[0]["val"] is None
    assert current[0]["ambiguity"] == "AMBIGUOUS_TAG"


def test_fact_current_latest_filed_when_within_tolerance():
    f1 = _fact(val=100.0, filed=date(2026, 2, 1), accn="a1")
    f2 = _fact(val=100.2, filed=date(2026, 3, 1), accn="a2")
    current = build_fact_current(build_fact_history([f1, f2]))
    assert current[0]["val"] == 100.2
    assert current[0]["accn"] == "a2"
    assert current[0]["ambiguity"] is None


def test_companyfacts_and_fsds_same_period_do_not_conflict():
    cf = _fact(start=date(2025, 1, 1), end=date(2025, 12, 31), val=100.0,
               filed=date(2026, 2, 5), accn="cf1")
    fsds = _fact(start=date(2025, 1, 2), end=date(2025, 12, 31), val=100.0,
                 filed=date(2026, 2, 4), accn="fs1", source="fsds")
    history = build_fact_history([cf, fsds])
    current = build_fact_current(history)
    assert len(current) == 1
    assert current[0]["accn"] == "cf1"
    assert current[0]["ambiguity"] is None


def test_period_index_latest_filed_per_period():
    f1 = _fact(form="10-K", start=date(2025, 1, 1), end=date(2025, 12, 31),
               filed=date(2026, 2, 1), accn="a1")
    f2 = _fact(form="10-K/A", start=date(2025, 1, 1), end=date(2025, 12, 31),
               filed=date(2026, 3, 1), accn="a2")
    q = _fact(form="10-Q", start=date(2026, 1, 1), end=date(2026, 3, 31),
              filed=date(2026, 5, 1), accn="q1")
    history = build_fact_history([f1, f2, q])
    index = build_period_index(history)
    annual = [r for r in index if r["period_type"] == "annual"]
    assert len(annual) == 1
    assert annual[0]["accn"] == "a2"
    assert annual[0]["is_amendment"] is True
    assert annual[0]["fiscal_period"] == "FY"
    quarter = [r for r in index if r["period_type"] == "quarter"]
    assert len(quarter) == 1
    assert quarter[0]["period_end"] == date(2026, 3, 31)


def test_standalone_helpers():
    assert standalone_q4(400.0, 300.0) == 100.0
    assert standalone_q4(None, 300.0) is None
    assert standalone_quarter(120.0, 100.0) == 20.0
    assert standalone_quarter(120.0, None) is None