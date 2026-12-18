"""company_tickers_exchange parsing and dim_company schema guards."""

import json

from fundamentals_etl import bronze
from fundamentals_etl.schemas import resolve_schema


def test_parse_company_tickers(tmp_path):
    path = tmp_path / "company_tickers_exchange.json"
    path.write_text(json.dumps({
        "fields": ["cik", "name", "ticker", "exchange"],
        "data": [
            [320193, "Apple Inc.", "aapl", "Nasdaq"],
            [789019, "Microsoft Corp", "MSFT", "Nasdaq"],
            [1, "No Ticker Co", "", "NYSE"],
        ],
    }), encoding="utf-8")

    rows = bronze.parse_company_tickers(path, "m1")
    assert len(rows) == 2
    assert rows[0]["cik"] == 320193
    assert rows[0]["ticker"] == "AAPL"          # upper-cased
    assert rows[0]["exchange"] == "Nasdaq"
    assert rows[0]["source"] == "company_tickers_exchange"
    assert rows[0]["manifest_id"] == "m1"
    assert rows[0]["as_of"] is not None


def test_parse_company_tickers_missing_fields(tmp_path):
    path = tmp_path / "bad.json"
    path.write_text(json.dumps({"fields": ["name"], "data": [["x"]]}),
                    encoding="utf-8")
    assert bronze.parse_company_tickers(path, "m") == []


def test_company_ticker_schema_registered():
    assert [c.name for c in resolve_schema("ref.company_ticker")] == [
        "cik", "ticker", "exchange", "name", "as_of", "source", "manifest_id",
    ]


def test_dim_company_has_adapter_fields():
    cols = {c.name for c in resolve_schema("silver.dim_company")}
    assert {"sic_description", "industry", "public_float",
            "description", "website"} <= cols