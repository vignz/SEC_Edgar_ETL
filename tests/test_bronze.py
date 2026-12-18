"""Bronze metadata helpers used by the Spark bronze parser."""

import json

import pytest

from fundamentals_etl import bronze
from fundamentals_etl.config import SETTINGS
from fundamentals_etl.schemas import BRONZE_SCHEMAS


def test_is_fsds_name():
    assert bronze.is_fsds_name("2025q1.zip")
    assert bronze.is_fsds_name("2024Q4.ZIP")
    assert not bronze.is_fsds_name("2025q5.zip")
    assert not bronze.is_fsds_name("companyfacts.zip")


def test_parse_company_tickers(tmp_path):
    path = tmp_path / "company_tickers_exchange.json"
    path.write_text(json.dumps({
        "fields": ["cik", "name", "ticker", "exchange"],
        "data": [[320193, "Apple Inc.", "aapl", "Nasdaq"],
                 [None, "No CIK", "BAD", "NYSE"],
                 [1, "No Ticker", "", "NYSE"]],
    }), encoding="utf-8")
    rows = bronze.parse_company_tickers(path, "m1")
    assert rows == [{
        "cik": 320193, "ticker": "AAPL", "exchange": "Nasdaq",
        "name": "Apple Inc.", "as_of": rows[0]["as_of"],
        "source": "company_tickers_exchange", "manifest_id": "m1",
    }]
    assert bronze.parse_company_tickers(path, "m2")[0]["ticker"] == "AAPL"


def test_parse_company_tickers_requires_cik_and_ticker_fields(tmp_path):
    path = tmp_path / "company_tickers_exchange.json"
    path.write_text(json.dumps({"fields": ["name"], "data": []}),
                    encoding="utf-8")
    assert bronze.parse_company_tickers(path, "m1") == []


def test_resolve_bronze_table_accepts_qualified_and_two_part_names():
    delta, key = bronze.resolve_bronze_table(
        f"{SETTINGS.catalog}.bronze.cf_fact")
    assert delta == f"{SETTINGS.catalog}.bronze.cf_fact"
    assert key == "bronze.cf_fact"

    delta, key = bronze.resolve_bronze_table("bronze.fsds_num")
    assert delta == f"{SETTINGS.catalog}.bronze.fsds_num"
    assert key == "bronze.fsds_num"


def test_resolve_bronze_table_rejects_unknown_table():
    with pytest.raises(KeyError):
        bronze.resolve_bronze_table("bronze.nope")


def test_table_maps_reference_registered_schemas():
    for mapping in (bronze._FSDS_TABLES, bronze._FSNDS_TABLES,
                    bronze._INSIDER_TABLES, bronze._F13_TABLES):
        assert set(mapping) <= set(BRONZE_SCHEMAS)


def test_parse_marker_roundtrip_and_fingerprint(tmp_path):
    archive = tmp_path / "companyfacts.zip"
    archive.write_bytes(b"one")
    assert not bronze.already_parsed(tmp_path, archive, source="cf")
    marker = bronze.mark_parsed(tmp_path, archive, 10, source="cf")
    assert marker.exists()
    assert bronze.already_parsed(tmp_path, archive, source="cf")
    # A parameter change or archive change forces a re-parse.
    assert not bronze.already_parsed(tmp_path, archive, source="sub")
    archive.write_bytes(b"two")
    assert not bronze.already_parsed(tmp_path, archive, source="cf")