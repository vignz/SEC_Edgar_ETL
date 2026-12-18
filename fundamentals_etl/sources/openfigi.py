"""Batched OpenFIGI CUSIP -> ticker/name mapping (SPEC §3.6/§10.5).

Chain: CUSIP -> OpenFIGI ticker -> CIK via ``ref.company_ticker``.
Requests carry ``exchCode: US``; responses are filtered to US equity /
common-stock / ADR listings, and the best listing is cached per CUSIP.
Batches of 100, paced, with 429/5xx exponential backoff.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

ENDPOINT = "https://api.openfigi.com/v3/mapping"
BATCH_SIZE = 100
EQUITY_TYPES = {"COMMON STOCK", "ADR", "EDR", "GDR"}


@dataclass
class OpenFIGIClient:
    api_key: str = ""
    session: Any = None
    endpoint: str = ENDPOINT
    batch_size: int = BATCH_SIZE
    timeout: float = 60.0
    # Keyed OpenFIGI allows ~25 requests / 6s; 0.3s is conservative.
    min_interval: float = 0.3
    max_retries: int = 5
    sleep: Callable[[float], None] = time.sleep

    def __post_init__(self) -> None:
        if self.session is None:
            import requests
            self.session = requests.Session()

    def _retry_delay(self, resp: Any, attempt: int) -> float:
        value = None
        try:
            value = (getattr(resp, "headers", {}) or {}).get("Retry-After")
        except Exception:
            value = None
        try:
            if value is not None:
                return max(0.0, min(60.0, float(value)))
        except (TypeError, ValueError):
            pass
        return float(min(60, 2 ** attempt))

    def _post(self, batch: List[str]) -> List[Dict[str, Any]]:
        payload = [{"idType": "ID_CUSIP", "idValue": c, "exchCode": "US"}
                   for c in batch]
        headers = {"Content-Type": "application/json"}
        if self.api_key:
            headers["X-OPENFIGI-APIKEY"] = self.api_key
        for attempt in range(self.max_retries + 1):
            resp = self.session.post(self.endpoint, json=payload, headers=headers,
                                     timeout=self.timeout)
            status = int(getattr(resp, "status_code", 200) or 200)
            if status == 429 or status >= 500:
                if attempt >= self.max_retries:
                    resp.raise_for_status()
                self.sleep(self._retry_delay(resp, attempt))
                continue
            resp.raise_for_status()
            return resp.json()
        return []

    def map_cusips(self, cusips: Iterable[str]) -> Dict[str, List[Dict[str, Any]]]:
        """Return CUSIP -> all OpenFIGI data rows (multiple share classes)."""
        values = sorted({str(c).strip().upper() for c in cusips if str(c).strip()})
        out: Dict[str, List[Dict[str, Any]]] = {}
        total = len(values)
        for i in range(0, total, self.batch_size):
            batch = values[i:i + self.batch_size]
            for cusip, item in zip(batch, self._post(batch)):
                out[cusip] = list(item.get("data") or [])
            if i + self.batch_size < total:
                self.sleep(self.min_interval)
        return out


def select_mapping(items: Iterable[Dict[str, Any]]) -> Tuple[Optional[Dict[str, Any]], float]:
    """Best US equity/common-stock/ADR listing and its confidence.

    Returns ``(item, confidence)``; ``(None, 0.0)`` when no eligible listing.
    Confidence is 1.0 for a common-stock/ADR with a ticker, else 0.5.
    """
    best: Optional[Dict[str, Any]] = None
    best_score = -1
    best_conf = 0.0
    for item in items or []:
        sector = str(item.get("marketSector") or "").lower()
        sec = str(item.get("securityType") or "").upper()
        ticker = str(item.get("ticker") or "").strip()
        if sec == "COMMON STOCK":
            base = 4          # primary listing wins over ADR/depositary lines
        elif sec in EQUITY_TYPES:
            base = 3
        elif sector == "equity":
            base = 2
        else:
            continue
        score = base + (1 if ticker else 0) + (
            1 if str(item.get("exchCode") or "").upper() == "US" else 0)
        if score > best_score:
            best, best_score = item, score
            best_conf = 1.0 if (sec in EQUITY_TYPES and ticker) else 0.5
    return best, best_conf


def cache_rows(cusips: Iterable[str], mapped: Dict[str, List[Dict[str, Any]]],
               ticker_to_cik: Dict[str, int], fetched_at: Any,
               source: str = "openfigi") -> List[Dict[str, Any]]:
    """Rows shaped for ``ref.cusip_map`` for every requested CUSIP."""
    out: List[Dict[str, Any]] = []
    for cusip in cusips:
        best, confidence = select_mapping(mapped.get(cusip) or [])
        ticker = str((best or {}).get("ticker") or "").strip().upper()
        cik = ticker_to_cik.get(ticker) if ticker else None
        out.append({
            "cusip": cusip,
            "ticker": ticker or None,
            "cik": int(cik) if cik is not None else None,
            "name": (best or {}).get("name"),
            "exchange": (best or {}).get("exchCode"),
            "share_class": (best or {}).get("securityType"),
            "source": source,
            "fetched_at": fetched_at,
            "confidence": float(confidence),
        })
    return out