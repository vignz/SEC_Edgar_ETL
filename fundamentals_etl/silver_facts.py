"""Silver facts, period classification, and current-version policy.

The functions are pure and operate on plain dict rows so they can be tested
offline and called from Spark per partition.
"""

from __future__ import annotations

import math
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Any, Dict, Iterable, Iterator, List, Optional, Sequence, Tuple

REL_TOLERANCE = 0.005

ANNUAL_FORMS = ("10-K", "20-F", "40-F")
QUARTER_FORMS = ("10-Q",)


@dataclass(frozen=True)
class FactInput:
    cik: int
    taxonomy: str
    tag: str
    unit: str
    start_date: Optional[date]
    end_date: date
    val: float
    accn: Optional[str]
    form: Optional[str]
    filed: Optional[date]
    fy: Optional[int]
    fp: Optional[str]
    source: str
    manifest_id: Optional[str] = None


def classify_period(
    start: Optional[date], end: Optional[date], form: Optional[str]
) -> Tuple[str, int]:
    """Return (period_type, duration_days).

    ``quarter_extended`` flags a 10-Q duration above 100 days (typically the
    16-week Q4); ``ytd`` is a 10-Q with a 150-290 day duration. Annual covers
    both 52-week (364) and 53-week (371) fiscal years.
    """
    if start is None or end is None:
        return "instant", 0
    duration = (end - start).days
    f = (form or "").upper()
    if any(f.startswith(x) for x in ANNUAL_FORMS) and 350 <= duration <= 380:
        return "annual", duration
    if any(f.startswith(x) for x in QUARTER_FORMS):
        if 80 <= duration <= 100:
            return "quarter", duration
        if 101 <= duration <= 130:
            return "quarter_extended", duration
        if 150 <= duration <= 290:
            return "ytd", duration
    return "other", duration


def facts_from_companyfacts(
    rows: Iterable[Dict[str, Any]],
    *,
    min_end_date: Optional[date] = None,
) -> Iterator[FactInput]:
    for r in rows:
        if r.get("cik") is None or r.get("end_date") is None or r.get("val") is None:
            continue
        if min_end_date is not None and r["end_date"] < min_end_date:
            continue
        yield FactInput(
            cik=int(r["cik"]),
            taxonomy=str(r.get("taxonomy") or ""),
            tag=str(r.get("tag") or ""),
            unit=str(r.get("unit") or ""),
            start_date=r.get("start_date"),
            end_date=r["end_date"],
            val=float(r["val"]),
            accn=r.get("accn"),
            form=r.get("form"),
            filed=r.get("filed"),
            fy=r.get("fy"),
            fp=r.get("fp"),
            source="companyfacts",
            manifest_id=r.get("manifest_id"),
        )


def _fsds_taxonomy(version: Optional[str], adsh: Optional[str]) -> str:
    v = (version or "").strip()
    if "/" in v:
        return v.split("/", 1)[0]
    if adsh and v == adsh:
        return "custom"
    return v or "custom"


def facts_from_fsds(
    num_rows: Iterable[Dict[str, Any]],
    sub_rows: Iterable[Dict[str, Any]],
    *,
    include_dimensional: bool = False,
    min_end_date: Optional[date] = None,
) -> Iterator[FactInput]:
    """Join FSDS ``num`` to ``sub`` and map qtrs to a period window.

    FSDS does not carry ``start``. For qtrs > 0 the start is approximated as
    end - qtrs*91 days; qtrs=0 is an instant balance-sheet fact.
    """
    subs = {r.get("adsh"): r for r in sub_rows if r.get("adsh")}
    for r in num_rows:
        if r.get("value") is None or r.get("ddate") is None:
            continue
        if not include_dimensional:
            if (r.get("segments") or "").strip():
                continue
            if (r.get("coreg") or "").strip():
                continue
        sub = subs.get(r.get("adsh"))
        if sub is None:
            continue
        qtrs = int(r.get("qtrs") or 0)
        end = r["ddate"]
        if min_end_date is not None and end < min_end_date:
            continue
        start = None if qtrs == 0 else end - timedelta(days=qtrs * 91)
        yield FactInput(
            cik=int(sub["cik"]),
            taxonomy=_fsds_taxonomy(r.get("version"), r.get("adsh")),
            tag=str(r.get("tag") or ""),
            unit=str(r.get("uom") or ""),
            start_date=start,
            end_date=end,
            val=float(r["value"]),
            accn=r.get("adsh"),
            form=sub.get("form"),
            filed=sub.get("filed"),
            fy=sub.get("fy"),
            fp=sub.get("fp"),
            source="fsds",
            manifest_id=r.get("manifest_id") or sub.get("manifest_id"),
        )


def _sort_key_fact(f: FactInput):
    return (
        f.cik, f.taxonomy, f.tag, f.unit,
        f.start_date or date.min, f.end_date,
        f.filed or date.min, f.accn or "",
    )


def build_fact_history(facts: Iterable[FactInput]) -> List[Dict[str, Any]]:
    """Every version of every fact, with superseded_by on older versions."""
    rows: List[Dict[str, Any]] = []
    for f in facts:
        period_type, duration = classify_period(f.start_date, f.end_date, f.form)
        rows.append({
            "cik": f.cik,
            "taxonomy": f.taxonomy,
            "tag": f.tag,
            "unit": f.unit,
            "start_date": f.start_date,
            "end_date": f.end_date,
            "val": f.val,
            "accn": f.accn,
            "form": f.form,
            "filed": f.filed,
            "fy": f.fy,
            "fp": f.fp,
            "period_type": period_type,
            "duration_days": duration,
            "is_amendment": bool(f.form and "/A" in f.form.upper()),
            "superseded_by": None,
            "source": f.source,
            "manifest_id": f.manifest_id,
        })
    rows.sort(key=lambda r: (
        r["cik"], r["taxonomy"], r["tag"], r["unit"],
        r["start_date"] or date.min, r["end_date"],
        r["filed"] or date.min, r["accn"] or "",
    ))

    # Key by period end and period type, not by the approximate FSDS start:
    # companyfacts and FSDS can disagree by a day on start while describing
    # the same fiscal period.
    groups: Dict[Tuple, List[Dict[str, Any]]] = defaultdict(list)
    for r in rows:
        groups[(
            r["cik"], r["taxonomy"], r["tag"], r["unit"],
            r["end_date"], r["period_type"],
        )].append(r)
    for group in groups.values():
        latest = group[-1]
        for r in group[:-1]:
            r["superseded_by"] = latest["accn"]
    return rows


def build_fact_current(history: Iterable[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Latest filed per natural key, with AMBIGUOUS_TAG on material conflicts."""
    groups: Dict[Tuple, List[Dict[str, Any]]] = defaultdict(list)
    for r in history:
        groups[(
            r["cik"], r["taxonomy"], r["tag"], r["unit"],
            r["end_date"], r["period_type"],
        )].append(r)

    out: List[Dict[str, Any]] = []
    for group in groups.values():
        group.sort(key=lambda r: (r["filed"] or date.min, r["accn"] or ""))
        latest = group[-1]
        ambiguous = any(
            abs(float(r["val"]) - float(latest["val"]))
            > REL_TOLERANCE * max(1.0, abs(float(latest["val"])))
            for r in group[:-1]
            if r.get("val") is not None
        )
        out.append({
            "cik": latest["cik"],
            "taxonomy": latest["taxonomy"],
            "tag": latest["tag"],
            "unit": latest["unit"],
            "start_date": latest["start_date"],
            "end_date": latest["end_date"],
            "val": None if ambiguous else latest["val"],
            "accn": latest["accn"],
            "form": latest["form"],
            "filed": latest["filed"],
            "period_type": latest["period_type"],
            "duration_days": latest["duration_days"],
            "ambiguity": "AMBIGUOUS_TAG" if ambiguous else None,
        })
    out.sort(key=lambda r: (
        r["cik"], r["taxonomy"], r["tag"], r["unit"],
        r["start_date"] or date.min, r["end_date"],
    ))
    return out


def build_period_index(history: Iterable[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """One row per company x period_end x period_type, latest filed wins."""
    keep = {"annual", "quarter", "quarter_extended", "ytd"}
    groups: Dict[Tuple, List[Dict[str, Any]]] = defaultdict(list)
    for r in history:
        if r["period_type"] not in keep:
            continue
        groups[(r["cik"], r["end_date"], r["period_type"])].append(r)

    out: List[Dict[str, Any]] = []
    for group in groups.values():
        group.sort(key=lambda r: (r["filed"] or date.min, r["accn"] or ""))
        latest = group[-1]
        is_annual = latest["period_type"] == "annual"
        fiscal_period = latest.get("fp") or ("FY" if is_annual else "Q")
        out.append({
            "cik": latest["cik"],
            "period_end": latest["end_date"],
            "period_type": latest["period_type"],
            "duration_days": latest["duration_days"],
            "fiscal_year": latest["end_date"].year,
            "fiscal_period": fiscal_period,
            "form": latest["form"],
            "accn": latest["accn"],
            "filed": latest["filed"],
            "is_amendment": latest["is_amendment"],
            "superseded_by": latest.get("superseded_by"),
        })
    out.sort(key=lambda r: (r["cik"], r["period_end"], r["period_type"]))
    return out


def standalone_q4(fy_value: Optional[float], nine_month_ytd: Optional[float]) -> Optional[float]:
    """Standalone Q4 = FY - 9-month YTD."""
    if fy_value is None or nine_month_ytd is None:
        return None
    return fy_value - nine_month_ytd


def standalone_quarter(
    ytd_current: Optional[float], ytd_prior_quarter: Optional[float]
) -> Optional[float]:
    """Standalone quarter = current YTD - prior quarter YTD."""
    if ytd_current is None or ytd_prior_quarter is None:
        return None
    return ytd_current - ytd_prior_quarter