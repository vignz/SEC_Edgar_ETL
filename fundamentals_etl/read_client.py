"""Serving read path: one-row lookup, section merge, freshness, price injection."""

from __future__ import annotations

import copy
import json
from collections import OrderedDict
from datetime import date, datetime, timezone
from typing import Any, Dict, Optional

from tools.Stmt_Analysis.fin_report_common import _compute_valuation_multiples

from .publish import connect_motherduck

_ROW_SQL = (
    "SELECT envelope, sec_financials, ratios, insider, institutional, alerts, "
    "as_of, built_at, content_hash, schema_version "
    "FROM fundamentals_doc WHERE ticker = ? AND schema_version = ?"
)


def _json(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, str):
        return json.loads(value)
    return value


def _as_date(value: Any) -> Optional[date]:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    try:
        return date.fromisoformat(str(value)[:10])
    except ValueError:
        return None


def _as_datetime(value: Any) -> Optional[datetime]:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None


def compute_freshness(
    as_of: Any,
    built_at: Any,
    *,
    now: Optional[datetime] = None,
    stale_hours: float = 36.0,
) -> Dict[str, Any]:
    built = _as_datetime(built_at)
    now = now or datetime.now(timezone.utc)
    if built is not None and built.tzinfo is None:
        built = built.replace(tzinfo=timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    age = ((now - built).total_seconds() / 3600.0) if built else None
    return {
        "as_of": as_of.isoformat() if isinstance(as_of, date) else as_of,
        "built_at": built.isoformat() if built else None,
        "age_hours": round(age, 2) if age is not None else None,
        "stale": bool(age is not None and age > stale_hours),
    }


def inject_valuation(
    doc: Dict[str, Any],
    price: float,
    price_as_of: Optional[str] = None,
    price_source: Optional[str] = None,
) -> Dict[str, Any]:
    """Fill valuation_inputs and price-dependent multiples at read time."""
    vi = doc.setdefault("valuation_inputs", {})
    vi["price"] = price
    vi["price_as_of"] = price_as_of
    vi["price_source"] = price_source

    cover = vi.get("shares_outstanding_cover")
    net_debt = vi.get("net_debt")
    market_cap = float(price) * float(cover) if cover else None
    enterprise = (market_cap + float(net_debt)
                  if market_cap is not None and net_debt is not None else None)
    if market_cap is not None:
        vi["market_cap_derived"] = market_cap
    if enterprise is not None:
        vi["enterprise_value_derived"] = enterprise

    shares = vi.get("diluted_shares_weighted_latest_annual") or cover
    vi["multiples"] = _compute_valuation_multiples(
        float(price),
        market_cap,
        enterprise,
        vi.get("ttm") or {},
        vi.get("annual") or {},
        shares,
        vi.get("book_value_per_share"),
        bool(vi.get("equity_base_depressed")),
    )
    return doc


class ServingReader:
    """TTL/LRU reader over fundamentals_doc."""

    def __init__(
        self,
        con,
        *,
        schema_version: str = "fundamentals_v1",
        cache_size: int = 256,
        ttl_seconds: float = 300.0,
        stale_hours: float = 36.0,
    ) -> None:
        self.con = con
        self.schema_version = schema_version
        self.cache_size = max(1, int(cache_size))
        self.ttl_seconds = float(ttl_seconds)
        self.stale_hours = float(stale_hours)
        self._cache: "OrderedDict[str, tuple[float, Dict[str, Any]]]" = OrderedDict()

    def _cache_get(self, key: str, now_ts: float) -> Optional[Dict[str, Any]]:
        item = self._cache.get(key)
        if item is None:
            return None
        ts, doc = item
        if now_ts - ts > self.ttl_seconds:
            self._cache.pop(key, None)
            return None
        self._cache.move_to_end(key)
        return copy.deepcopy(doc)

    def _cache_put(self, key: str, doc: Dict[str, Any], now_ts: float) -> None:
        self._cache[key] = (now_ts, copy.deepcopy(doc))
        self._cache.move_to_end(key)
        while len(self._cache) > self.cache_size:
            self._cache.popitem(last=False)

    def clear_cache(self) -> None:
        self._cache.clear()

    def _load(self, ticker: str) -> Optional[Dict[str, Any]]:
        row = self.con.execute(_ROW_SQL, [ticker, self.schema_version]).fetchone()
        if row is None:
            return None
        envelope, fin, rat, ins, inst, alerts, as_of, built_at, _hash, _schema = row
        doc = dict(_json(envelope) or {})
        doc["modules"] = [
            _json(fin),
            _json(rat),
            {"id": 6, "insider": _json(ins), "institutional": _json(inst)},
        ]
        doc["alerts"] = _json(alerts)
        doc["_serving"] = {
            "as_of": as_of,
            "built_at": built_at,
            "content_hash": _hash,
            "schema_version": _schema,
        }
        return doc

    def get(
        self,
        ticker: str,
        *,
        price: Optional[float] = None,
        price_as_of: Optional[str] = None,
        price_source: Optional[str] = None,
        now: Optional[datetime] = None,
    ) -> Optional[Dict[str, Any]]:
        key = ticker.upper().strip()
        now_ts = (now or datetime.now(timezone.utc)).timestamp()
        doc = self._cache_get(key, now_ts)
        if doc is None:
            doc = self._load(key)
            if doc is None:
                return None
            self._cache_put(key, doc, now_ts)
            doc = copy.deepcopy(doc)

        serving = doc.get("_serving") or {}
        if price is not None:
            inject_valuation(doc, price, price_as_of, price_source)
        doc["freshness"] = compute_freshness(
            serving.get("as_of"), serving.get("built_at"),
            now=now, stale_hours=self.stale_hours,
        )
        doc.pop("_serving", None)
        return doc


def open_reader(
    database: str = "sec_serving",
    *,
    token: Optional[str] = None,
    schema_version: str = "fundamentals_v1",
    **kwargs,
) -> ServingReader:
    return ServingReader(
        connect_motherduck(database, token=token),
        schema_version=schema_version,
        **kwargs,
    )