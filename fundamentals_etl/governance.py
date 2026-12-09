"""Insider (Form 3/4/5) and 13F silver normalization.

Reuses the frozen reference normalizers:
``fin_signals.normalize_insider_dataframe`` and
``fin_signals.normalize_13f_dataframe``.

OpenFIGI maps CUSIP -> ticker; the SEC ticker file maps ticker -> CIK.
Gap-fill rows are merged by natural key with the bulk rows, preferring the
gap-fill row for the same key.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date, datetime, time
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

import pandas as pd

from tools.Stmt_Analysis.fin_signals import (
    available_13f_periods,
    normalize_13f_dataframe,
    normalize_insider_dataframe,
    THIRTEEN_F_MIN_LAG_DAYS,
)

logger = logging.getLogger(__name__)

Row = Dict[str, Any]
_EPOCH = datetime(2100, 1, 1)


def _bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    return str(value).strip().lower() in {"1", "true", "y", "yes"}


def _date(value: Any) -> Optional[date]:
    if value is None:
        return None
    if isinstance(value, date) and not isinstance(value, datetime):
        return value
    if isinstance(value, datetime):
        return value.date()
    try:
        return pd.to_datetime(value).date()
    except Exception:
        return None


def _position(owner: Row) -> Optional[str]:
    rel = str(owner.get("owner_relationship") or "").strip()
    title = str(owner.get("owner_title") or "").strip()
    if rel and title and title.lower() not in rel.lower():
        return f"{rel}, {title}"
    return rel or title or None


def _insider_source_rows(
    submissions: Sequence[Row],
    owners: Sequence[Row],
    nonderiv: Sequence[Row],
    deriv: Sequence[Row],
    *,
    target_cik: Optional[int],
    cap: int,
) -> List[Row]:
    subs = {}
    for s in submissions:
        cik = s.get("issuer_cik")
        if target_cik is not None and cik is not None and int(cik) != int(target_cik):
            continue
        acc = s.get("accession")
        if acc:
            subs[acc] = s

    accessions = sorted(
        subs,
        key=lambda a: (_date(subs[a].get("filing_date")) or date.min, a),
        reverse=True,
    )[: max(1, int(cap))]
    kept = set(accessions)
    owner_by_acc = {}
    for o in owners:
        owner_by_acc.setdefault(o.get("accession"), o)

    rows: List[Row] = []
    for acc in accessions:
        sub = subs[acc]
        owner = owner_by_acc.get(acc, {})
        common = {
            "accession": acc,
            "issuer": sub.get("issuer_name"),
            "issuer_cik": target_cik if target_cik is not None else sub.get("issuer_cik"),
            "filing_date": _date(sub.get("filing_date")),
            "form": sub.get("document_type"),
            "is_10b5_1": _bool(sub.get("aff10b5one")),
            "owner": owner.get("owner_name"),
            "position": _position(owner),
        }
        for t in nonderiv:
            if t.get("accession") != acc:
                continue
            shares = t.get("trans_shares")
            price = t.get("trans_priceper_share")
            value = None
            if shares is not None and price is not None:
                value = float(shares) * float(price)
            rows.append({
                **common,
                "tx_code": t.get("trans_code"),
                "shares": shares,
                "price": price,
                "value": value,
                "transaction_date": _date(t.get("trans_date")) or common["filing_date"],
                "shares_remaining": t.get("shares_owned_following"),
                "description": t.get("security_title"),
                "tx_label": f"{t.get('trans_code') or ''} {t.get('security_title') or ''}".strip(),
            })
        for t in deriv:
            if t.get("accession") != acc:
                continue
            shares = t.get("trans_shares")
            price = t.get("trans_priceper_share")
            value = t.get("trans_total_value")
            if value is None and shares is not None and price is not None:
                value = float(shares) * float(price)
            rows.append({
                **common,
                "tx_code": t.get("trans_code"),
                "shares": shares,
                "price": price,
                "value": value,
                "transaction_date": _date(t.get("trans_date")) or common["filing_date"],
                "shares_remaining": t.get("shares_owned_following"),
                "description": t.get("security_title"),
                "tx_label": f"{t.get('trans_code') or ''} {t.get('security_title') or ''}".strip(),
            })
    return [r for r in rows if r["accession"] in kept]


def insider_rows(
    submissions: Iterable[Row],
    owners: Iterable[Row],
    nonderiv: Iterable[Row],
    deriv: Iterable[Row],
    *,
    target_cik: Optional[int] = None,
    cap: int = 200,
    source: str = "bulk",
    data_as_of: Optional[date] = None,
    is_gap_fill: bool = False,
) -> List[Row]:
    """Normalize one issuer's insider rows for silver.insider_txn."""
    source_rows = _insider_source_rows(
        list(submissions), list(owners), list(nonderiv), list(deriv),
        target_cik=target_cik, cap=cap,
    )
    if not source_rows:
        return []
    df = pd.DataFrame(source_rows)
    # normalize_insider_dataframe expects these column names.
    df = df.rename(columns={
        "tx_code": "Code",
        "shares": "Shares",
        "price": "Price",
        "value": "Value",
        "owner": "Insider",
        "position": "Position",
        "transaction_date": "transaction_date",
        "filing_date": "filing_date",
        "form": "form",
        "accession": "accession",
        "is_10b5_1": "is_10b5_1",
        "shares_remaining": "Remaining Shares",
        "description": "Description",
        "tx_label": "Transaction Type",
        "issuer": "issuer",
        "issuer_cik": "issuer_cik",
    })
    normalized = normalize_insider_dataframe(df)
    out: List[Row] = []
    for r in normalized.to_dict("records"):
        out.append({
            "accession": r.get("accession"),
            "issuer_cik": target_cik if target_cik is not None else r.get("issuer_cik"),
            "issuer": r.get("issuer"),
            "tx_code": r.get("tx_code"),
            "tx_category": r.get("tx_category"),
            "shares": r.get("shares"),
            "price": r.get("price"),
            "value": r.get("value"),
            "implied_price": r.get("implied_price"),
            "owner": r.get("owner"),
            "position": r.get("position"),
            "transaction_date": _date(r.get("transaction_date")),
            "filing_date": _date(r.get("filing_date")),
            "form_type": r.get("form_type"),
            "is_10b5_1": bool(r.get("is_10b5_1")),
            "calendar_quarter": r.get("calendar_quarter"),
            "is_exercise_sell_pair": bool(r.get("is_exercise_sell_pair")),
            "is_grant_sell_pair": bool(r.get("is_grant_sell_pair")),
            "price_outlier": bool(r.get("price_outlier")),
            "shares_remaining": r.get("shares_remaining"),
            "description": r.get("description"),
            "tx_label": r.get("tx_label"),
            "source": source,
            "data_as_of": data_as_of,
            "is_gap_fill": is_gap_fill,
        })
    return out


def _13f_source_rows(
    submissions: Sequence[Row],
    coverpages: Sequence[Row],
    infotable: Sequence[Row],
) -> List[Row]:
    subs = {s.get("accession"): s for s in submissions}
    covers = {c.get("accession"): c for c in coverpages}
    rows: List[Row] = []
    for h in infotable:
        acc = h.get("accession")
        sub = subs.get(acc)
        if sub is None:
            continue
        form = str(sub.get("submission_type") or "").upper()
        if "13F-NT" in form:
            continue
        if (h.get("put_call") or "").strip():
            continue
        cover = covers.get(acc, {})
        rows.append({
            "manager_name": cover.get("filing_manager_name") or sub.get("manager_name"),
            "manager_cik": sub.get("manager_cik"),
            "report_period": _date(sub.get("period_of_report")),
            "filing_date": _date(sub.get("filing_date")),
            "shares": h.get("sshprnamt"),
            "value": h.get("value"),
            "cusip": h.get("cusip"),
            "title_of_class": h.get("title_of_class"),
        })
    return rows


def holding_rows(
    submissions: Iterable[Row],
    coverpages: Iterable[Row],
    infotable: Iterable[Row],
    *,
    cusip_map: Optional[Dict[str, Any]] = None,
    source: str = "bulk",
    data_as_of: Optional[date] = None,
    is_gap_fill: bool = False,
    now: Optional[date] = None,
) -> Tuple[List[Row], List[str]]:
    """Normalize 13F holdings for silver.holding_13f.

    Returns ``(rows, unmapped_cusips)``. ``cusip_map`` maps CUSIP to either
    an issuer CIK, or a dict containing ``cik``.
    """
    source_rows = _13f_source_rows(list(submissions), list(coverpages), list(infotable))
    if not source_rows:
        return [], []
    df = normalize_13f_dataframe(pd.DataFrame(source_rows), now=_EPOCH)

    as_of = now or date.today()
    now_dt = datetime.combine(as_of, time.min)
    out: List[Row] = []
    unmapped: List[str] = []
    for r in df.to_dict("records"):
        cusip = str(r.get("cusip") or "").strip().upper()
        mapped = (cusip_map or {}).get(cusip)
        issuer_cik = None
        if isinstance(mapped, dict):
            issuer_cik = mapped.get("cik")
        elif mapped is not None:
            issuer_cik = mapped
        if issuer_cik is None and cusip:
            unmapped.append(cusip)
        period = _date(r.get("report_period"))
        reliable = bool(period and available_13f_periods([period], now=now_dt))
        out.append({
            "manager_cik": str(r.get("manager_cik")),
            "manager_name": r.get("manager_name"),
            "report_period": period,
            "filing_date": _date(r.get("filing_date")),
            "cusip": cusip,
            "title_of_class": r.get("title_of_class"),
            "shares": r.get("shares"),
            "value_usd": r.get("value_usd"),
            "value_scale": r.get("value_scale"),
            "put_call": r.get("put_call"),
            "issuer_cik": int(issuer_cik) if issuer_cik is not None else None,
            "source": source,
            "data_as_of": data_as_of or as_of,
            "is_gap_fill": is_gap_fill,
            "is_provisional": not reliable,
        })
    return out, sorted(set(unmapped))


def merge_insider_rows(bulk: Iterable[Row], gap: Iterable[Row]) -> List[Row]:
    """Merge bulk and gap-fill insider rows; gap wins for the same accession."""
    merged: Dict[str, Row] = {}
    for r in bulk:
        merged[str(r.get("accession"))] = r
    for r in gap:
        row = dict(r)
        row["is_gap_fill"] = True
        merged[str(row.get("accession"))] = row
    return list(merged.values())


def merge_holding_rows(bulk: Iterable[Row], gap: Iterable[Row]) -> List[Row]:
    """Merge bulk and gap-fill holdings; gap wins per manager/period/CUSIP."""
    merged: Dict[Tuple[str, Any, str], Row] = {}
    for r in bulk:
        merged[(str(r.get("manager_cik")), r.get("report_period"), r.get("cusip"))] = r
    for r in gap:
        row = dict(r)
        row["is_gap_fill"] = True
        merged[(str(row.get("manager_cik")), row.get("report_period"), row.get("cusip"))] = row
    return list(merged.values())


@dataclass
class OpenFIGIClient:
    """Minimal batched OpenFIGI CUSIP mapping client."""

    api_key: str
    session: Any = None
    url: str = "https://api.openfigi.com/v3/mapping"
    batch_size: int = 100
    timeout: float = 60.0

    def __post_init__(self) -> None:
        if self.session is None:
            import requests
            self.session = requests.Session()

    def map_cusips(self, cusips: Iterable[str]) -> Dict[str, Dict[str, Any]]:
        values = sorted({str(c).strip().upper() for c in cusips if c})
        out: Dict[str, Dict[str, Any]] = {}
        for i in range(0, len(values), self.batch_size):
            batch = values[i:i + self.batch_size]
            payload = [{"idType": "ID_CUSIP", "idValue": c, "exchCode": "US"} for c in batch]
            resp = self.session.post(
                self.url,
                json=payload,
                headers={
                    "Content-Type": "application/json",
                    "X-OPENFIGI-APIKEY": self.api_key,
                },
                timeout=self.timeout,
            )
            resp.raise_for_status()
            for cusip, item in zip(batch, resp.json()):
                data = item.get("data") or []
                if data:
                    out[cusip] = data[0]
        return out


def ticker_to_cik_map(rows: Iterable[Row]) -> Dict[str, int]:
    """Ticker -> CIK from SEC company_tickers_exchange rows."""
    out: Dict[str, int] = {}
    for r in rows:
        ticker = str(r.get("ticker") or "").strip().upper()
        cik = r.get("cik")
        if ticker and cik is not None:
            out[ticker] = int(cik)
    return out


def apply_cusip_mapping(
    holdings: Iterable[Row],
    figi_map: Dict[str, Dict[str, Any]],
    ticker_cik: Dict[str, int],
) -> Tuple[List[Row], List[str]]:
    """Set issuer_cik from OpenFIGI ticker -> SEC CIK."""
    out: List[Row] = []
    unmapped: List[str] = []
    for r in holdings:
        row = dict(r)
        cusip = str(row.get("cusip") or "").strip().upper()
        figi = figi_map.get(cusip) or {}
        ticker = str(figi.get("ticker") or "").upper()
        cik = ticker_cik.get(ticker)
        row["issuer_cik"] = cik
        if cik is None and cusip:
            unmapped.append(cusip)
        out.append(row)
    return out, sorted(set(unmapped))


def mark_provisional(rows: Iterable[Row], as_of: Optional[date] = None) -> List[Row]:
    """Mark 13F rows whose report period has not passed the 45-day lag."""
    now = datetime.combine(as_of or date.today(), time.min)
    out: List[Row] = []
    for r in rows:
        row = dict(r)
        period = _date(row.get("report_period"))
        reliable = bool(period and available_13f_periods([period], now=now))
        row["is_provisional"] = not reliable
        out.append(row)
    return out