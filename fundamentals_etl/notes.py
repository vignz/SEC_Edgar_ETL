"""Filing notes from FSNDS.

The reference engine reads rendered R-file tables. FSNDS provides the same
underlying information in normalized tables:

* ``ren``  -- report list / short names
* ``pre``  -- line order and preferred labels
* ``num``  -- numeric facts (with ``dimh``)
* ``dim``  -- dimension hash -> segment string
* ``txt``  -- tagged text blocks

The functions here are pure and take those row dicts. R-file fetching is an
optional bridge for exact table layout; the normal path is FSNDS.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from datetime import date
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

Row = Dict[str, Any]

SEGMENT_PATTERNS = (
    "Key figures", "Segment Information", "Operating Segment",
    "Segment Reporting", "Revenue by Segment", "Segment",
)
DEBT_PATTERNS = ("undiscounted", "maturit", "contractual cash flow")
DILUTION_PATTERNS = (
    "Net Loss Per Share", "Loss Per Share", "Earnings Per Share",
    "Income Per Share", "Net Income Per Share", "Per Share",
)
GOING_CONCERN_PATTERNS = ("Going Concern",)

REVENUE_TAGS = {
    "RevenueFromContractWithCustomerExcludingAssessedTax",
    "RevenueFromContractWithCustomerIncludingAssessedTax",
    "Revenues",
    "SalesRevenueNet",
}
OPERATING_TAGS = {
    "OperatingIncomeLoss",
    "ProfitLossFromOperatingActivities",
}


def _iso(value: Any) -> Optional[str]:
    if value is None:
        return None
    if isinstance(value, date):
        return value.isoformat()
    return str(value)[:10]


def _select_report(ren_rows: Iterable[Row], patterns: Sequence[str]) -> Optional[Row]:
    for row in ren_rows:
        short = str(row.get("shortname") or "").lower()
        if any(p.lower() in short for p in patterns):
            return row
    return None


def _member(segments: Optional[str]) -> str:
    """Last axis member in a FSNDS ``segments`` string."""
    if not segments:
        return ""
    parts = [p.strip() for p in str(segments).split(";") if "=" in p]
    if not parts:
        return str(segments).strip()
    return parts[-1].split("=", 1)[1].strip()


def _pick_value(candidates: List[Row], ddate: date) -> Optional[float]:
    vals = [r for r in candidates if r.get("ddate") == ddate and r.get("value") is not None]
    if not vals:
        return None
    # Prefer the longest duration (annual/YTD over QTD) when both exist.
    vals.sort(key=lambda r: int(r.get("qtrs") or 0), reverse=True)
    return float(vals[0]["value"])


@dataclass
class ReportFrame:
    report: int
    shortname: str
    asof: Optional[date]
    asof_prior: Optional[date]
    rows: List[Row] = field(default_factory=list)


def build_report_frame(
    ren_row: Row,
    pre_rows: Iterable[Row],
    num_rows: Iterable[Row],
    dim_rows: Iterable[Row],
) -> ReportFrame:
    report = int(ren_row.get("report") or 0)
    pre = [r for r in pre_rows if int(r.get("report") or -1) == report]
    pre.sort(key=lambda r: int(r.get("line") or 0))
    nums = [r for r in num_rows if r.get("ddate") is not None]
    dims = {r.get("dimhash"): r.get("segments") for r in dim_rows}

    by_tag: Dict[Tuple[str, str], List[Row]] = {}
    for n in nums:
        by_tag.setdefault((str(n.get("tag")), str(n.get("version"))), []).append(n)

    dates = sorted({n["ddate"] for n in nums}, reverse=True)
    asof = dates[0] if dates else None
    asof_prior = dates[1] if len(dates) > 1 else None

    rows: List[Row] = []
    for p in pre:
        tag = str(p.get("tag") or "")
        version = str(p.get("version") or "")
        candidates = by_tag.get((tag, version), [])
        if not candidates:
            continue
        v = _pick_value(candidates, asof) if asof else None
        vp = _pick_value(candidates, asof_prior) if asof_prior else None
        n0 = next((n for n in candidates if n.get("ddate") == asof), None)
        segments = dims.get((n0 or {}).get("dimh")) if n0 else None
        rows.append({
            "line": p.get("line"),
            "label": str(p.get("plabel") or "").strip(),
            "tag": tag,
            "version": version,
            "segments": segments or "",
            "value": v,
            "prior": vp,
            "ddate": asof,
        })
    return ReportFrame(
        report=report,
        shortname=str(ren_row.get("shortname") or ""),
        asof=asof,
        asof_prior=asof_prior,
        rows=rows,
    )


def segment_data(
    ren_rows: Iterable[Row],
    pre_rows: Iterable[Row],
    num_rows: Iterable[Row],
    dim_rows: Iterable[Row],
) -> Optional[Dict[str, Any]]:
    """Segment key figures from FSNDS; falls back to dimensional revenue."""
    ren = list(ren_rows)
    nums = list(num_rows)
    dims = list(dim_rows)
    report = _select_report(ren, SEGMENT_PATTERNS)
    if report is not None:
        segments = _segments_from_numbers(nums, dims, list(pre_rows))
        if segments:
            asof = max((n["ddate"] for n in nums if n.get("ddate")), default=None)
            return {
                "asof": _iso(asof),
                "segments": segments,
                "products": [],
                "products_total": 0,
                "source": "fsnds_segment_note",
            }

    return _dimensional_segments(nums, dims)


def _segments_from_numbers(
    num_rows: Sequence[Row],
    dim_rows: Sequence[Row],
    pre_rows: Sequence[Row] = (),
) -> List[Dict[str, Any]]:
    """Build segment rows directly from dimensional numeric facts.

    FSNDS ``pre`` is a line-item order, not one row per segment member; the
    member comes from ``num.dimh`` -> ``dim.segments``. The pre labels map
    custom extension tags to net sales / operating income.
    """
    dims = {r.get("dimhash"): r.get("segments") for r in dim_rows}
    labels = {
        str(p.get("tag")): str(p.get("plabel") or "").lower()
        for p in pre_rows if p.get("tag")
    }
    ordered = sorted(num_rows, key=lambda r: int(r.get("qtrs") or 0), reverse=True)
    dates = sorted({n["ddate"] for n in ordered if n.get("ddate")}, reverse=True)
    if not dates:
        return []
    latest, prior = dates[0], (dates[1] if len(dates) > 1 else None)

    segs: Dict[str, Dict[str, Any]] = {}
    order: List[str] = []
    for n in ordered:
        if n.get("ddate") != latest:
            continue
        if not (n.get("dimh") and n.get("dimh") in dims):
            continue
        member = _member(dims.get(n.get("dimh")))
        if not member:
            continue
        tag = str(n.get("tag") or "")
        label = labels.get(tag, "")
        is_revenue = tag in REVENUE_TAGS or (
            "net sales" in label or "revenue" in label
        )
        is_operating = tag in OPERATING_TAGS or (
            "operating profit" in label or "operating income" in label
            or "income from operations" in label
        )
        if not is_revenue and not is_operating:
            continue
        if member not in segs:
            segs[member] = {"name": member}
            order.append(member)
        target = segs[member]
        value = n.get("value")
        if value is None:
            continue
        if is_revenue and "net_sales" not in target:
            target["net_sales"] = float(value)
            prev = next(
                (p.get("value") for p in ordered
                 if p.get("ddate") == prior and p.get("dimh") == n.get("dimh")
                 and p.get("tag") == tag),
                None,
            )
            target["net_sales_prior"] = None if prev is None else float(prev)
        elif is_operating and "operating_profit" not in target:
            target["operating_profit"] = float(value)

    for seg in segs.values():
        ns = seg.get("net_sales")
        op = seg.get("operating_profit")
        if ns and op is not None:
            seg["operating_margin"] = op / ns
    return [segs[name] for name in order if segs[name].get("net_sales") is not None]


def _dimensional_segments(num_rows: Iterable[Row], dim_rows: Iterable[Row]) -> Optional[Dict[str, Any]]:
    dims = {r.get("dimhash"): r.get("segments") for r in dim_rows}
    picks: Dict[Tuple[str, date], Row] = {}
    asof: Optional[date] = None
    for n in num_rows:
        if str(n.get("tag")) not in REVENUE_TAGS:
            continue
        if not (n.get("dimh") and n.get("dimh") in dims):
            continue
        member = _member(dims.get(n.get("dimh")))
        if not member or n.get("value") is None or not n.get("ddate"):
            continue
        if asof is None or n["ddate"] > asof:
            asof = n["ddate"]
        key = (member, n["ddate"])
        prev = picks.get(key)
        if prev is None or int(n.get("qtrs") or 0) > int(prev.get("qtrs") or 0):
            picks[key] = n
    agg: Dict[str, float] = {}
    for (member, ddate), n in picks.items():
        if ddate != asof:
            continue
        agg[member] = agg.get(member, 0.0) + float(n["value"])
    if not agg:
        return None
    products = [
        {"name": name, "net_sales": value}
        for name, value in sorted(agg.items(), key=lambda kv: abs(kv[1]), reverse=True)
    ]
    return {
        "asof": _iso(asof),
        "segments": [],
        "products": products[:12],
        "products_total": len(products),
        "source": "fsnds_dimensions",
    }


def debt_maturity(
    ren_rows: Iterable[Row],
    pre_rows: Iterable[Row],
    num_rows: Iterable[Row],
    dim_rows: Iterable[Row],
) -> Optional[Dict[str, Any]]:
    """Maturity ladder from the borrowings note (year/Thereafter rows)."""
    report = _select_report(ren_rows, DEBT_PATTERNS)
    if report is None:
        return None
    frame = build_report_frame(report, pre_rows, num_rows, dim_rows)
    rows: List[Dict[str, Any]] = []
    for row in frame.rows:
        label = str(row.get("label") or "").strip()
        if not label:
            continue
        if re.fullmatch(r"(?:19|20)\d{2}", label) or "thereafter" in label.lower():
            if row.get("value") is None and row.get("prior") is None:
                continue
            rows.append({
                "bucket": label,
                "item": "Scheduled maturities (principal)",
                "v_latest": row.get("value"),
                "v_prior": row.get("prior"),
            })
    if len(rows) < 2:
        return None
    return {
        "asof": _iso(frame.asof),
        "asof_prior": _iso(frame.asof_prior),
        "rows": rows,
    }


def _parse_anti_dilutive(text: str, so: Optional[float]) -> Dict[str, Any]:
    out: Dict[str, Any] = {
        "total_shares": None, "pct": None, "so": so, "so_basis": None,
        "components": [], "eps_floor": None, "eps_floor_basis": None,
        "source": None,
    }
    clean = re.sub(r"[​‌‍⁠﻿]", "", text or "")
    clean = re.sub(r"[   ]", " ", clean)
    kw = re.search(r"anti-?dilutive", clean, re.I)
    if not kw:
        return out
    sec = clean[kw.start():]
    end = re.search(
        r"The table above|does not include|The shares issued|"
        r"outstanding as of|\(a\)For the year|were anti-?dilutive since|The Company",
        sec, re.I,
    )
    if end:
        sec = sec[:end.start()]

    scale = 1e6 if re.search(r"in millions", clean, re.I) else 1.0
    pair_re = re.compile(
        r"([A-Za-z][A-Za-z0-9 ()/&,'’\.-]{3,60}?)"
        r"((?:(?:\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d+(?:\.\d+)?|\s?—\s?)[ ]?){1,6})"
    )
    skip_lbl = re.compile(
        r"year ended|months ended|per share|weighted average|shares outstanding|"
        r"net loss|net income|effect of|numerator|denominator|the following|"
        r"as of the|attributable", re.I,
    )
    keep_lbl = re.compile(
        r"total|warrant|option|award|rsu|restricted|share-based|stock-based|"
        r"contingently|convertible|exchangeable|preferred|bond|note|debt", re.I,
    )
    num_re = re.compile(r"\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d+(?:\.\d+)?|—")
    note_rows: List[Dict[str, Any]] = []
    for mt in pair_re.finditer(sec):
        label = mt.group(1).strip(" .,;:—-")
        nums = num_re.findall(mt.group(2))
        if not nums or skip_lbl.search(label) or not keep_lbl.search(label):
            continue
        val = None
        for n in nums:
            if n == "—":
                val = 0.0
                break
            v = float(n.replace(",", ""))
            if len(n) == 4 and "." not in n and 1990 < v < 2100:
                continue
            val = v
            break
        if val is None:
            continue
        note_rows.append({
            "label": label[:60],
            "shares": val * scale,
            "convert": bool(re.search(r"convertible|exchangeable", label, re.I)),
        })

    note_total = next(
        (r["shares"] for r in note_rows if r["label"].lower().startswith("total")),
        None,
    )
    if note_total is not None:
        total = note_total
    else:
        total = sum(r["shares"] for r in note_rows
                    if not r["label"].lower().startswith("total"))
    if total <= 0:
        return out
    if so and so > 0 and total > 5.0 * so:
        return out
    out["total_shares"] = total
    out["source"] = "anti-dilutive EPS note"
    out["components"] = [
        {"label": r["label"], "shares": r["shares"]}
        for r in note_rows if r["shares"] and not r["label"].lower().startswith("total")
    ]
    if so and so > 0:
        out["pct"] = total / so * 100
    return out


def potential_dilution(
    ren_rows: Iterable[Row],
    txt_rows: Iterable[Row],
    *,
    so: Optional[float],
    net_income: Optional[float] = None,
    diluted_shares: Optional[float] = None,
    preferred_dividends: float = 0.0,
) -> Dict[str, Any]:
    """Anti-dilutive share table from FSNDS EPS/loss-per-share text blocks."""
    texts: List[str] = []
    for row in txt_rows:
        value = row.get("value")
        if not value:
            continue
        texts.append(str(value))
    # Prefer text blocks whose tag names the EPS note; otherwise scan all.
    tagged = [
        str(r.get("value")) for r in txt_rows
        if r.get("value") and re.search(r"per.?share|eps|dilutive", str(r.get("tag") or ""), re.I)
    ]
    source_text = " ".join(tagged or texts)
    out = _parse_anti_dilutive(source_text, so)
    total = out.get("total_shares")
    if total and net_income is not None and diluted_shares:
        out["eps_floor"] = (net_income - preferred_dividends) / (diluted_shares + total)
        out["eps_floor_basis"] = (
            f"net income ÷ (diluted {diluted_shares/1e6:.1f}M + potential "
            f"{total/1e6:.1f}M shares)"
        )
    return out


def _scan_going_concern(text: str) -> Optional[Dict[str, Any]]:
    low = text.lower()
    sd = low.count("substantial doubt")
    gc = low.count("going concern")
    if sd == 0 or gc == 0:
        return None
    strong = len(re.findall(
        r"there (?:is|was|exists|existed) substantial doubt"
        r"|(?:raises|raised|has raised)[^.]{0,120}substantial doubt"
        r"|substantial doubt[^.]{0,120}(?:exists|existed)",
        low,
    ))
    if strong == 0:
        return {
            "substantial_doubt_hits": sd, "going_concern_hits": gc,
            "doubt_level": "conditional_only", "alleviated": None, "snippet": None,
        }
    alleviated = bool(re.search(
        r"(?:alleviat\w*|mitigat\w*|dispel\w*)[^.]{0,140}substantial doubt"
        r"|substantial doubt[^.]{0,140}(?:alleviat\w*|mitigat\w*)",
        low,
    ))
    i = low.find("substantial doubt")
    snippet = " ".join(text[max(0, i - 150):i + 260].split())[:320]
    return {
        "substantial_doubt_hits": sd, "going_concern_hits": gc,
        "doubt_level": "current", "alleviated": alleviated, "snippet": snippet,
    }


def narrative_flags(txt_rows: Iterable[Row]) -> Dict[str, Any]:
    """Going-concern scan over tagged text blocks, latest first."""
    rows = sorted(
        [r for r in txt_rows if r.get("value")],
        key=lambda r: _iso(r.get("ddate")) or "",
        reverse=True,
    )
    out: Dict[str, Any] = {"going_concern": None, "scanned": []}
    for row in rows:
        scanned = f"{row.get('tag')} {_iso(row.get('ddate')) or ''}".strip()
        out["scanned"].append(scanned)
        res = _scan_going_concern(str(row["value"]))
        if res is None:
            continue
        out["going_concern"] = {
            **res,
            "tag": row.get("tag"),
            "ddate": _iso(row.get("ddate")),
        }
        if res.get("doubt_level") == "current":
            break
    return out


def parse_filing_notes(
    cik: int,
    period_end: date,
    accession: str,
    *,
    ren_rows: Iterable[Row],
    pre_rows: Iterable[Row],
    num_rows: Iterable[Row],
    dim_rows: Iterable[Row],
    txt_rows: Iterable[Row],
    cover_shares: Optional[float] = None,
    net_income: Optional[float] = None,
    diluted_shares: Optional[float] = None,
    preferred_dividends: float = 0.0,
) -> Dict[str, Any]:
    """Build the four filing_notes sections for one accession."""
    ren = list(ren_rows)
    pre = list(pre_rows)
    num = list(num_rows)
    dim = list(dim_rows)
    txt = list(txt_rows)
    asof = max(
        (r["ddate"] for r in num if r.get("ddate")),
        default=period_end,
    )
    return {
        "cik": cik,
        "period_end": period_end,
        "accession": accession,
        "segments": segment_data(ren, pre, num, dim),
        "debt_maturity": debt_maturity(ren, pre, num, dim),
        "potential_dilution": potential_dilution(
            ren, txt, so=cover_shares, net_income=net_income,
            diluted_shares=diluted_shares,
            preferred_dividends=preferred_dividends,
        ),
        "narrative_flags": narrative_flags(txt),
        "source": "fsnds",
        "data_as_of": _iso(asof),
        "narrative_scope": "tagged_text_blocks",
    }


def filing_notes_row(notes: Dict[str, Any]) -> Dict[str, Any]:
    """Flatten the notes dict into silver.filing_notes JSON columns."""
    return {
        "cik": notes["cik"],
        "period_end": notes["period_end"],
        "accession": notes["accession"],
        "segments": json.dumps(notes.get("segments"), default=str, separators=(",", ":")),
        "debt_maturity": json.dumps(notes.get("debt_maturity"), default=str, separators=(",", ":")),
        "potential_dilution": json.dumps(notes.get("potential_dilution"), default=str, separators=(",", ":")),
        "narrative_flags": json.dumps(notes.get("narrative_flags"), default=str, separators=(",", ":")),
        "source": notes.get("source"),
        "data_as_of": notes.get("data_as_of"),
        "built_at": None,
    }