from datetime import date

from fundamentals_etl.governance import (
    OpenFIGIClient,
    apply_cusip_mapping,
    holding_rows,
    insider_rows,
    mark_provisional,
    merge_holding_rows,
    merge_insider_rows,
    ticker_to_cik_map,
)


def _sub(acc, filed, cik=1, issuer="Issuer", aff=0, doc="4"):
    return {
        "accession": acc, "filing_date": filed, "document_type": doc,
        "issuer_cik": cik, "issuer_name": issuer, "aff10b5one": aff,
        "period_of_report": filed,
    }


def _owner(acc, name="Insider", rel="Director", title="Director"):
    return {
        "accession": acc, "owner_cik": "10", "owner_name": name,
        "owner_relationship": rel, "owner_title": title,
    }


def _tx(acc, code="P", shares=100.0, price=10.0, day=date(2026, 7, 28)):
    return {
        "accession": acc, "trans_code": code, "trans_date": day,
        "trans_shares": shares, "trans_priceper_share": price,
        "shares_owned_following": 200.0, "security_title": "Common Stock",
    }


def test_insider_rows_cap_and_normalization():
    subs = [
        _sub("a1", date(2026, 1, 1), aff=1),
        _sub("a2", date(2026, 2, 1)),
        _sub("a3", date(2026, 3, 1)),
    ]
    owners = [_owner("a1"), _owner("a2"), _owner("a3")]
    tx = [
        _tx("a1", "P", 100, 10, date(2026, 1, 2)),
        _tx("a2", "S", 50, 20, date(2026, 2, 2)),
        _tx("a3", "P", 25, 30, date(2026, 3, 2)),
    ]
    rows = insider_rows(subs, owners, tx, [], target_cik=1, cap=2, source="bulk")
    assert len(rows) == 2
    assert {r["accession"] for r in rows} == {"a2", "a3"}
    a3 = next(r for r in rows if r["accession"] == "a3")
    assert a3["tx_code"] == "P"
    assert a3["value"] == 750.0
    assert a3["is_10b5_1"] is False
    assert a3["issuer_cik"] == 1
    assert a3["calendar_quarter"] == "2026Q1"


def test_insider_rows_flags_10b5_1():
    subs = [_sub("a1", date(2026, 1, 1), aff=1)]
    owners = [_owner("a1")]
    rows = insider_rows(subs, owners, [_tx("a1")], [], target_cik=1, cap=200)
    assert rows[0]["is_10b5_1"] is True
    assert rows[0]["owner"] == "Insider"
    assert rows[0]["position"].startswith("Director")


def _f13_sub(acc, period, filed, form="13F-HR", cik="1721242"):
    return {
        "accession": acc, "filing_date": filed, "submission_type": form,
        "manager_cik": cik, "period_of_report": period,
    }


def _f13_cover(acc, name="Manager LLC"):
    return {"accession": acc, "filing_manager_name": name}


def _f13_info(acc, cusip, value, shares=1000.0, title="COM", put=""):
    return {
        "accession": acc, "cusip": cusip, "value": value, "sshprnamt": shares,
        "title_of_class": title, "put_call": put,
    }


def test_13f_holdings_dedupe_scale_and_cusip_map():
    subs = [
        _f13_sub("a1", date(2026, 6, 30), date(2026, 8, 14)),
        _f13_sub("a2", date(2026, 6, 30), date(2026, 8, 15)),  # amendment
        _f13_sub("a3", date(2026, 6, 30), date(2026, 8, 16), form="13F-NT"),
    ]
    covers = [_f13_cover("a1"), _f13_cover("a2"), _f13_cover("a3")]
    infos = [
        _f13_info("a1", "14149Y108", 100.0, 5250.0),
        _f13_info("a2", "14149Y108", 388237.0, 5250.0),  # latest filing wins
        _f13_info("a1", "000000000", 50.0, 1.0, put="CALL"),  # option skipped
        _f13_info("a3", "999999999", 1.0, 1.0),  # 13F-NT skipped
    ]
    rows, unmapped = holding_rows(
        subs, covers, infos,
        cusip_map={"14149Y108": {"cik": 123}},
        now=date(2026, 9, 1),
    )
    assert len(rows) == 1
    row = rows[0]
    assert row["cusip"] == "14149Y108"
    assert row["value_usd"] == 388237.0
    assert row["issuer_cik"] == 123
    assert row["manager_name"] == "Manager LLC"
    assert row["is_provisional"] is False
    assert unmapped == []


def test_13f_value_scale_cutoff_and_unmapped():
    subs = [_f13_sub("a1", date(2022, 12, 31), date(2023, 2, 14))]
    covers = [_f13_cover("a1")]
    infos = [_f13_info("a1", "14149Y108", 1000.0, 10.0)]
    rows, unmapped = holding_rows(subs, covers, infos, now=date(2023, 3, 1))
    assert rows[0]["value_usd"] == 1_000_000.0  # pre-2023 thousands
    assert rows[0]["value_scale"] == "thousands"
    assert unmapped == ["14149Y108"]


def test_13f_provisional_lag():
    subs = [_f13_sub("a1", date(2026, 6, 30), date(2026, 8, 14))]
    covers = [_f13_cover("a1")]
    infos = [_f13_info("a1", "14149Y108", 100.0)]
    rows, _ = holding_rows(subs, covers, infos, now=date(2026, 7, 1))
    assert rows[0]["is_provisional"] is True

    rows, _ = holding_rows(subs, covers, infos, now=date(2026, 9, 1))
    assert rows[0]["is_provisional"] is False


class _FakeResponse:
    def __init__(self, payload):
        self.payload = payload

    def raise_for_status(self):
        return None

    def json(self):
        return self.payload


class _FakeSession:
    def __init__(self, payload):
        self.payload = payload
        self.calls = []

    def post(self, url, **kwargs):
        self.calls.append((url, kwargs))
        return _FakeResponse(self.payload)


def test_openfigi_mapping_and_ticker_to_cik():
    # map_cusips sorts CUSIPs: 000000000 first, 14149Y108 second.
    session = _FakeSession([
        {"data": []},
        {"data": [{"ticker": "CAH", "name": "Cardinal Health", "figi": "x"}]},
    ])
    client = OpenFIGIClient("key", session=session)
    mapped = client.map_cusips(["14149Y108", "000000000"])
    assert mapped["14149Y108"]["ticker"] == "CAH"
    assert "000000000" not in mapped
    assert len(session.calls) == 1

    tickers = ticker_to_cik_map([
        {"ticker": "CAH", "cik": 721371},
        {"ticker": "AMD", "cik": 2488},
    ])
    holdings = [{"cusip": "14149Y108"}, {"cusip": "000000000"}]
    rows, unmapped = apply_cusip_mapping(holdings, mapped, tickers)
    assert rows[0]["issuer_cik"] == 721371
    assert rows[1]["issuer_cik"] is None
    assert unmapped == ["000000000"]


def test_merge_and_provisional_helpers():
    bulk = [{"accession": "a1", "is_gap_fill": False}]
    gap = [{"accession": "a1"}]
    merged = merge_insider_rows(bulk, gap)
    assert len(merged) == 1
    assert merged[0]["is_gap_fill"] is True

    holdings = [{
        "manager_cik": "1", "report_period": date(2026, 6, 30),
        "cusip": "14149Y108", "is_gap_fill": False,
    }]
    gap_h = [{
        "manager_cik": "1", "report_period": date(2026, 6, 30),
        "cusip": "14149Y108",
    }]
    merged_h = merge_holding_rows(holdings, gap_h)
    assert len(merged_h) == 1
    assert merged_h[0]["is_gap_fill"] is True

    marked = mark_provisional(holdings, as_of=date(2026, 7, 1))
    assert marked[0]["is_provisional"] is True
    marked = mark_provisional(holdings, as_of=date(2026, 9, 1))
    assert marked[0]["is_provisional"] is False