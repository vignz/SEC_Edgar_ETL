import tempfile
from datetime import date, datetime
from pathlib import Path

import duckdb
import pandas as pd
import pytest

from fundamentals_etl import publish
from fundamentals_etl.build_docs import gold_doc_row
from fundamentals_etl.publish import ensure_serving_tables
from fundamentals_etl.read_client import ServingReader, compute_freshness


def _doc(ticker="TST"):
    return {
        "schema": "fundamentals_v1",
        "version": "2026-01-01.1",
        "as_of": "2026-01-01",
        "generated_utc": "2026-01-01T12:00:00Z",
        "ticker": ticker,
        "cik": "1",
        "valuation_inputs": {
            "shares_outstanding_cover": 100.0,
            "diluted_shares_weighted_latest_annual": 10.0,
            "net_debt": 50.0,
            "ttm": {},
            "annual": {
                "net_income": 100.0, "ebitda": 200.0,
                "revenue": 1000.0, "free_cash_flow": 50.0,
            },
            "book_value_per_share": 5.0,
            "equity_base_depressed": False,
        },
        "modules": [
            {"id": 4, "x": 1},
            {"id": 5, "x": 2},
            {"id": 6, "insider": {"signal": "NEUTRAL"},
             "institutional": {"usable": True}},
        ],
        "alerts": [],
    }


def _row(ticker="TST", **overrides):
    doc = _doc(ticker)
    doc.update(overrides)
    return gold_doc_row(
        doc,
        built_at=datetime(2026, 1, 1, 12, 0, 0),
        builder_version="p10",
        peer_set_version="v1",
        config_version="v1",
    )


def _con():
    con = duckdb.connect()
    ensure_serving_tables(con)
    return con


def _publish(con, rows, *, full_rebuild=False):
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "docs.parquet"
        pd.DataFrame(rows, columns=publish.DOC_COLUMNS).to_parquet(
            path, index=False)
        return publish.publish_docs_parquet(
            con, str(path), full_rebuild=full_rebuild)


def test_publish_and_read_with_price_injection():
    con = _con()
    assert _publish(con, [_row()]) == 1
    assert con.execute("SELECT COUNT(*) FROM fundamentals_doc").fetchone()[0] == 1

    reader = ServingReader(con)
    doc = reader.get(
        "TST", price=10.0, price_as_of="2026-01-02", price_source="Tradier",
        now=datetime(2026, 1, 1, 18, 0, 0),
    )
    assert doc["modules"][0]["x"] == 1
    assert doc["modules"][1]["x"] == 2
    assert doc["modules"][2]["insider"]["signal"] == "NEUTRAL"
    vi = doc["valuation_inputs"]
    assert vi["price"] == 10.0
    assert vi["market_cap_derived"] == 1000.0
    assert vi["enterprise_value_derived"] == 1050.0
    assert vi["multiples"]["pe_ttm"] == pytest.approx(1.0)
    assert vi["multiples"]["price_to_book"] == pytest.approx(2.0)
    assert vi["multiples"]["ev_ebitda_ttm"] == pytest.approx(5.25)
    assert doc["freshness"]["stale"] is False


def test_reader_not_found_and_cache():
    con = _con()
    _publish(con, [_row()])
    reader = ServingReader(con)
    assert reader.get("NOPE") is None
    first = reader.get("TST", price=10.0)
    second = reader.get("TST", price=11.0)
    assert first["valuation_inputs"]["price"] == 10.0
    assert second["valuation_inputs"]["price"] == 11.0
    assert first is not second


def test_publish_changed_only_and_full_rebuild():
    con = _con()
    assert _publish(con, [_row()]) == 1
    assert _publish(con, [_row()]) == 0  # unchanged content hash

    changed = _row()
    changed["content_hash"] = "different-hash"
    assert _publish(con, [changed]) == 1
    assert con.execute("SELECT COUNT(*) FROM fundamentals_doc").fetchone()[0] == 1

    assert _publish(con, [_row("A"), _row("B")], full_rebuild=True) == 2
    assert con.execute("SELECT COUNT(*) FROM fundamentals_doc").fetchone()[0] == 2


def test_invalid_document_is_skipped_and_prior_rows_remain():
    con = _con()
    _publish(con, [_row()])
    bad = _row("BAD")
    bad["built_at"] = None
    assert _publish(con, [bad]) == 0
    assert con.execute("SELECT COUNT(*) FROM fundamentals_doc").fetchone()[0] == 1
    assert con.execute(
        "SELECT COUNT(*) FROM fundamentals_doc WHERE ticker='BAD'"
    ).fetchone()[0] == 0


def test_freshness():
    fresh = compute_freshness(
        date(2026, 1, 1), datetime(2026, 1, 1, 12, 0, 0),
        now=datetime(2026, 1, 2, 0, 0, 0), stale_hours=36,
    )
    assert fresh["age_hours"] == 12.0
    assert fresh["stale"] is False

    stale = compute_freshness(
        date(2026, 1, 1), datetime(2026, 1, 1, 12, 0, 0),
        now=datetime(2026, 1, 3, 1, 0, 0), stale_hours=36,
    )
    assert stale["stale"] is True