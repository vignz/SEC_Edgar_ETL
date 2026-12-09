"""Build fundamentals_v1 from precomputed gold inputs.

The builder is the reference ``build_json_report``; this module only supplies
the adapter, freezes the clock fields, computes a content hash, and splits the
document into the six serving sections.
"""

from __future__ import annotations

import copy
import hashlib
import json
from datetime import date, datetime
from typing import Any, Dict, Optional, Sequence

from tools.Stmt_Analysis.fin_json_report import build_json_report

from .builder_adapter import GoldInputs, PrefetchedAnalyzer

VOLATILE_KEYS = ("generated_utc", "version")
PRICE_KEYS = (
    "price", "price_as_of", "price_source", "market_cap_derived",
    "enterprise_value_derived", "multiples",
)


def build_fundamentals_v1(
    inputs: GoldInputs,
    *,
    as_of: date,
    generated_utc: Optional[datetime] = None,
    version_suffix: str = "1",
    peers: Sequence[str] = (),
    price: Optional[float] = None,
    price_as_of: Optional[str] = None,
    price_source: Optional[str] = None,
    years: int = 4,
) -> Dict[str, Any]:
    """Build the document with deterministic clock fields."""
    adapter = PrefetchedAnalyzer(inputs)
    doc = build_json_report(
        adapter,
        peers=list(peers),
        include_quarterly=True,
        years=years,
        price=price,
        price_as_of=price_as_of,
        price_source=price_source,
    )
    built = generated_utc or datetime.utcnow()
    doc["as_of"] = as_of.isoformat()
    doc["generated_utc"] = built.strftime("%Y-%m-%dT%H:%M:%SZ")
    doc["version"] = f"{as_of:%Y-%m-%d}.{version_suffix}"

    # Store the price-independent valuation basis next to the document so
    # the read client can inject price/multiples without recomputing ratios.
    if inputs.valuation_basis:
        vi = doc.setdefault("valuation_inputs", {})
        for key, value in inputs.valuation_basis.items():
            if key in ("market_cap_derived", "enterprise_value_derived", "multiples"):
                continue
            if key in ("price", "price_as_of", "price_source") and vi.get(key) is not None:
                continue
            vi[key] = value
    return doc


def content_hash(doc: Dict[str, Any]) -> str:
    """Hash price-independent document content.

    Excludes the build timestamp, date-based version, and all read-time
    price-derived valuation fields so two identical builds match.
    """
    content = copy.deepcopy(doc)
    for key in VOLATILE_KEYS:
        content.pop(key, None)
    valuation = content.get("valuation_inputs")
    if isinstance(valuation, dict):
        for key in PRICE_KEYS:
            valuation.pop(key, None)
    payload = json.dumps(
        content, sort_keys=True, separators=(",", ":"),
        ensure_ascii=False, default=str,
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def document_sections(doc: Dict[str, Any]) -> Dict[str, Any]:
    """Split the document into the MotherDuck/gold section columns."""
    modules = doc.get("modules") or []
    by_id = {m.get("id"): m for m in modules if isinstance(m, dict)}
    envelope = {
        k: v for k, v in doc.items()
        if k not in ("modules", "alerts")
    }
    module6 = by_id.get(6) or {}
    return {
        "envelope": envelope,
        "sec_financials": by_id.get(4),
        "ratios": by_id.get(5),
        "insider": module6.get("insider"),
        "institutional": module6.get("institutional"),
        "alerts": doc.get("alerts"),
    }


def _json(value: Any) -> Optional[str]:
    if value is None:
        return None
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), default=str)


def gold_doc_row(
    doc: Dict[str, Any],
    *,
    built_at: datetime,
    builder_version: str,
    peer_set_version: str,
    config_version: str,
) -> Dict[str, Any]:
    """Row shape for gold.fundamentals_doc / MotherDuck fundamentals_doc."""
    sections = document_sections(doc)
    annual_latest = (
        (doc.get("data_quality") or {}).get("annual_latest") or {}
    )
    return {
        "ticker": doc.get("ticker"),
        "schema_version": doc.get("schema"),
        "cik": int(doc.get("cik") or 0) if str(doc.get("cik") or "").isdigit() else None,
        "as_of": doc.get("as_of"),
        "latest_filing_date": annual_latest.get("period_end"),
        "built_at": built_at,
        "content_hash": content_hash(doc),
        "builder_version": builder_version,
        "peer_set_version": peer_set_version,
        "config_version": config_version,
        "envelope": _json(sections["envelope"]),
        "sec_financials": _json(sections["sec_financials"]),
        "ratios": _json(sections["ratios"]),
        "insider": _json(sections["insider"]),
        "institutional": _json(sections["institutional"]),
        "alerts": _json(sections["alerts"]),
    }