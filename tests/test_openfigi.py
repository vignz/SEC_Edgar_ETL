"""OpenFIGI batching/selection/cache tests (no network)."""

from datetime import datetime

from fundamentals_etl.schemas import resolve_schema
from fundamentals_etl.sources.openfigi import (
    OpenFIGIClient,
    cache_rows,
    select_mapping,
)

NOW = datetime(2026, 12, 15, 1, 2, 3)


class _Resp:
    def __init__(self, status=200, payload=None, headers=None):
        self.status_code = status
        self._payload = payload if payload is not None else []
        self.headers = headers or {}

    def json(self):
        return self._payload

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


class _Session:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def post(self, url, **kwargs):
        self.calls.append((url, kwargs))
        return self.responses.pop(0)


def _item(ticker="AAPL", security="Common Stock", sector="Equity", exch="US"):
    return {"ticker": ticker, "name": "Apple Inc.", "securityType": security,
            "marketSector": sector, "exchCode": exch}


def test_select_mapping_prefers_common_stock():
    best, conf = select_mapping([
        _item(security="ADR"),
        _item(security="Common Stock"),
        {"ticker": "X", "securityType": "Corporate Bond", "marketSector": "Corp"},
    ])
    assert best["securityType"] == "Common Stock"
    assert conf == 1.0


def test_select_mapping_rejects_non_equity():
    assert select_mapping([{"securityType": "Corporate Bond",
                            "marketSector": "Corp"}]) == (None, 0.0)


def test_select_mapping_equity_without_ticker_is_low_confidence():
    best, conf = select_mapping([_item(ticker="", security="Common Stock")])
    assert best is not None
    assert conf == 0.5


def test_cache_rows_maps_ticker_to_cik_and_negative_caches():
    rows = cache_rows(
        ["037833100", "000000000"],
        {"037833100": [_item()]},
        {"AAPL": 320193},
        NOW,
    )
    assert rows[0]["cik"] == 320193
    assert rows[0]["ticker"] == "AAPL"
    assert rows[0]["share_class"] == "Common Stock"
    assert rows[1]["cik"] is None
    assert rows[1]["confidence"] == 0.0
    assert rows[1]["source"] == "openfigi"


def test_client_batches_and_retries_429():
    first = _Resp(429, headers={"Retry-After": "0"})
    ok = _Resp(200, payload=[{"data": [_item(ticker="AAA")]}, {"data": []}])
    session = _Session([first, ok])
    client = OpenFIGIClient(api_key="k", session=session, batch_size=2,
                            min_interval=0, max_retries=1, sleep=lambda s: None)
    # map_cusips sorts: 000000000 before 037833100.
    out = client.map_cusips(["037833100", "000000000"])
    assert out["000000000"][0]["ticker"] == "AAA"
    assert out["037833100"] == []
    assert len(session.calls) == 2
    assert len(session.calls[0][1]["json"]) == 2
    assert session.calls[0][1]["headers"]["X-OPENFIGI-APIKEY"] == "k"


def test_client_returns_all_share_class_rows():
    ok = _Resp(200, payload=[{"data": [_item(security="Common Stock"),
                                       _item(security="ADR")]}])
    client = OpenFIGIClient(api_key="k", session=_Session([ok]),
                            batch_size=2, min_interval=0,
                            sleep=lambda s: None)
    out = client.map_cusips(["037833100"])
    assert len(out["037833100"]) == 2


def test_cusip_map_schema_registered():
    cols = {c.name for c in resolve_schema("ref.cusip_map")}
    assert {"cusip", "ticker", "cik", "share_class", "source",
            "fetched_at", "confidence"} <= cols