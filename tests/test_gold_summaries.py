"""Gold insider/13F summary shape and rule tests (no Spark)."""

import json
from datetime import date

from fundamentals_etl import gold, gold_summaries_spark as gs
from fundamentals_etl.schemas import resolve_schema

NOW = date(2026, 2, 1)

SUMMARY_COLS = [c.name for c in resolve_schema("gold.insider_summary")]
SUMMARY_DTYPES = {c.name: c.dtype for c in resolve_schema("gold.insider_summary")}
INSIDER_COLS = [c.name for c in resolve_schema("silver.insider_txn")]


def _tx(accession, trans_date, *, filed="2026-01-11", code="P",
        shares=100.0, value=1000.0, owner="A"):
    row = {c: None for c in INSIDER_COLS}
    row.update({
        "accession": accession, "issuer_cik": 1, "issuer": "Test Issuer",
        "tx_code": code, "tx_category": "Open Market", "shares": shares,
        "value": value, "owner": owner, "transaction_date": trans_date,
        "filing_date": filed, "form_type": "4", "is_10b5_1": False,
        "description": "Common Stock", "tx_label": f"{code} Common Stock",
    })
    return {"_kind": "insider", "cik": 1, **row}


def _row(manager, period, shares, value, *, cusip="037833100",
         filed="2025-11-10"):
    return {
        "manager_name": f"Manager {manager}",
        "manager_cik": str(manager),
        "report_period": period,
        "filing_date": filed,
        "shares": shares,
        "value_usd": value,
        "value_scale": "dollars",
        "cusip": cusip,
        "title_of_class": "COM",
    }


def _flow_rows():
    rows = []
    rows += [_row(1, "2025-06-30", 100, 1000),
             _row(1, "2025-09-30", 150, 1500)]          # INCREASED
    rows += [_row(2, "2025-06-30", 50, 500),
             _row(2, "2025-09-30", 50, 500)]            # UNCHANGED
    rows += [_row(3, "2025-09-30", 80, 800)]            # NEW
    rows += [_row(4, "2025-06-30", 70, 700)]            # CLOSED
    rows += [_row(1, "2025-12-31", 999, 9999)]          # provisional Q4
    return rows


def test_flow_actions_use_latest_two_reliable_periods():
    flow, sampling = gold.inst_13f_flow(_flow_rows(), now=NOW)
    by = {f["manager_cik"]: f for f in flow}
    assert by["1"]["action"] == "INCREASED"
    assert by["1"]["shares_change"] == 50.0
    assert by["2"]["action"] == "UNCHANGED"
    assert by["3"]["action"] == "NEW"
    assert by["4"]["action"] == "CLOSED"
    assert sampling["current_period"] == "2025-09-30"
    assert sampling["previous_period"] == "2025-06-30"
    # 2025-12-31 has not passed the 45+14 day index buffer at 2026-02-01.
    assert "2025-12-31" not in sampling["reliable_periods"]


def test_holders_aggregate_by_manager_at_anchor():
    rows = [
        _row(1, "2025-09-30", 100, 1000),
        {**_row(1, "2025-09-30", 50, 500), "cusip": "037833209"},
        _row(2, "2025-09-30", 200, 2000),
        _row(1, "2025-06-30", 999, 9999),
    ]
    holders = gold.inst_13f_holders(rows, anchor="2025Q3")
    by = {h["manager_cik"]: h for h in holders}
    assert by["1"]["shares"] == 150.0
    assert by["1"]["value"] == 1500.0
    assert holders[0]["manager_cik"] == "2"        # sorted by value


def test_summary_row_empty_universe():
    row = gold.inst_13f_summary_row("TEST", NOW, [], now=NOW)
    summary = json.loads(row["signal_json"])
    assert summary["signal"] == "INSUFFICIENT_COVERAGE"
    assert json.loads(row["holders_json"]) == []
    assert json.loads(row["flow_json"]) == []
    stats = json.loads(row["fetch_stats_json"])
    assert stats["rows"] == 0


def test_summary_row_gate_basis_and_shapes():
    rows = []
    for i in range(20):
        rows.append(_row(i, "2025-06-30", 100, 1000))
        rows.append(_row(i, "2025-09-30", 110, 1100))
    row = gold.inst_13f_summary_row("TEST", NOW, rows, now=NOW)
    summary = json.loads(row["signal_json"])
    assert summary["gate_basis"] == "absolute_floor"
    assert summary["signal_json"]["eligible"] is True
    assert len(json.loads(row["holders_json"])) == 20
    flow = json.loads(row["flow_json"])
    assert {f["action"] for f in flow} == {"INCREASED"}
    assert json.loads(row["flow_sampling_json"])["basis"] == "census"
    assert json.loads(row["managers_json"])["found"] == 20


def test_insider_summary_row_shapes():
    rows = [
        {"tx_code": "P", "shares": 100, "value": 1000, "owner": "A",
         "is_10b5_1": False, "transaction_date": "2026-01-10"},
        {"tx_code": "S", "shares": 50, "value": 500, "owner": "B",
         "is_10b5_1": False, "transaction_date": "2026-01-12"},
        {"tx_code": "S", "shares": 999, "value": 9999, "owner": "C",
         "is_10b5_1": True, "transaction_date": "2026-01-13"},
    ]
    row = gold.insider_summary_row("TEST", NOW, rows)
    summary = json.loads(row["summary_json"])
    assert summary["signal"] == "BULLISH"
    assert summary["net_shares_traded"] == 50.0
    open_market = json.loads(row["open_market_json"])
    assert len(open_market) == 2                      # 10b5-1 excluded
    assert json.loads(row["window_json"])["scope"] == "trailing_8q"


def test_insider_group_without_transactions_is_no_activity():
    recs = [{"_kind": "universe", "cik": 1, "ticker": "TST"}]
    pdf = gs.build_insider_summary_group(
        recs, SUMMARY_COLS, SUMMARY_DTYPES, INSIDER_COLS, NOW)
    assert len(pdf) == 1
    summary = json.loads(str(pdf.iloc[0]["summary_json"]))
    assert summary["eligible"] is False
    assert summary["signal"] == "NO_DISCRETIONARY_ACTIVITY"
    assert json.loads(str(pdf.iloc[0]["open_market_json"])) == []


def test_insider_group_serializes_full_rows_in_ddl_order():
    recs = [
        {"_kind": "universe", "cik": 1, "ticker": "TST"},
        _tx("a1", "2026-01-10"),
    ]
    pdf = gs.build_insider_summary_group(
        recs, SUMMARY_COLS, SUMMARY_DTYPES, INSIDER_COLS, NOW)
    row = pdf.iloc[0]
    summary = json.loads(str(row["summary_json"]))
    assert summary["signal"] == "BULLISH"
    open_market = json.loads(str(row["open_market_json"]))
    assert len(open_market) == 1
    # open_market_json carries the whole silver row, like Row.asDict() did.
    assert list(open_market[0]) == INSIDER_COLS
    assert open_market[0]["issuer_cik"] == 1
    assert open_market[0]["description"] == "Common Stock"


def test_insider_group_tie_order_follows_newest_filing_then_accession():
    recs = [
        {"_kind": "universe", "cik": 1, "ticker": "TST"},
        _tx("a1", "2026-01-10", filed="2026-01-10"),
        _tx("a2", "2026-01-10", filed="2026-01-12"),
        _tx("a3", "2026-01-15", filed="2026-01-16"),
    ]
    pdf = gs.build_insider_summary_group(
        recs, SUMMARY_COLS, SUMMARY_DTYPES, INSIDER_COLS, NOW)
    open_market = json.loads(str(pdf.iloc[0]["open_market_json"]))
    assert [r["accession"] for r in open_market] == ["a3", "a2", "a1"]