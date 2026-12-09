"""Canonical metric resolution.

This module deliberately imports the frozen reference implementation:
``TAG_CHAINS``, ``STATEMENT_FIELDS``, ``FactsCatalog``, ``PeriodMetrics``,
``DERIVERS`` and ``build_period_series``. It does not reimplement formulas.

Inputs are silver fact rows (``silver.fact_current``) plus period-index rows.
Optional statement frames can be used to reproduce the label fallback via
``facts_from_statements``.
"""

from __future__ import annotations

import json
from datetime import date, datetime
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

from tools.Stmt_Analysis.fin_metrics import (
    Fact,
    FactsCatalog,
    PeriodRecord,
    build_period_series,
    classify_sector,
    facts_from_statements,
)

from .silver_facts import REL_TOLERANCE  # noqa: F401  (documented threshold)

Row = Dict[str, Any]


def _iso(value: Any) -> Optional[str]:
    if value is None:
        return None
    if isinstance(value, (date, datetime)):
        return value.isoformat()[:10]
    return str(value)[:10]


def catalog_from_facts(rows: Iterable[Row]) -> FactsCatalog:
    """Build a FactsCatalog from silver fact rows.

    Rows with ``val=None`` or an ``ambiguity`` marker are skipped: the
    AMBIGUOUS_TAG policy is already applied in silver.fact_current.
    """
    facts: List[Fact] = []
    for r in rows:
        if r.get("val") is None or r.get("ambiguity"):
            continue
        end = _iso(r.get("end_date"))
        tag = str(r.get("tag") or "")
        if not end or not tag:
            continue
        facts.append(Fact(
            tag=tag,
            value=float(r["val"]),
            period_end=end,
            form_type=r.get("form"),
            filed_date=_iso(r.get("filed")),
            accession_number=r.get("accn"),
            fiscal_year=r.get("fy"),
            fiscal_period=r.get("fp"),
            source=tag,
        ))
    return FactsCatalog(facts)


def catalog_from_statement_frames(
    statements: Dict[str, Any],
    *,
    fiscal_period: str = "FY",
    form_type: Optional[str] = None,
) -> FactsCatalog:
    """Reference statement-frame adapter for label fallback/custom tags."""
    return facts_from_statements(
        statements, fiscal_period=fiscal_period, form_type=form_type
    )


def merge_catalogs(*catalogs: FactsCatalog) -> FactsCatalog:
    """Merge fact catalogs; used to add statement-label fallback facts."""
    return FactsCatalog([fact for catalog in catalogs for fact in catalog.facts])


def select_index_rows(
    index_rows: Iterable[Row],
    period_types: Sequence[str],
    *,
    prefer_ytd: bool = False,
) -> List[Row]:
    """One period-index row per period_end, newest first.

    ``prefer_ytd`` picks the fiscal-YTD duration over the standalone quarter.
    The reference quarterly statement frames are YTD columns; passing both
    QTD and YTD for the same end makes FactsCatalog see two values for the
    same (tag, period_end).
    """
    wanted = set(period_types)
    selected: Dict[str, Row] = {}
    for r in index_rows:
        if r.get("period_type") not in wanted or r.get("period_end") is None:
            continue
        end = _iso(r["period_end"]) or ""
        prev = selected.get(end)
        if prev is None:
            selected[end] = r
            continue
        if prefer_ytd:
            prev_ytd = prev.get("period_type") == "ytd"
            cur_ytd = r.get("period_type") == "ytd"
            if cur_ytd and not prev_ytd:
                selected[end] = r
                continue
            if cur_ytd != prev_ytd:
                continue
        prev_key = (_iso(prev.get("filed")) or "", prev.get("accn") or "")
        cur_key = (_iso(r.get("filed")) or "", r.get("accn") or "")
        if cur_key > prev_key:
            selected[end] = r

    return sorted(
        selected.values(), key=lambda r: _iso(r["period_end"]) or "", reverse=True
    )


def _record_from_row(r: Row) -> PeriodRecord:
    return PeriodRecord(
        period_end=_iso(r["period_end"]) or "",
        fiscal_year=r.get("fiscal_year"),
        fiscal_period=r.get("fiscal_period"),
        form_type=r.get("form"),
        filed_date=_iso(r.get("filed")),
        accession_number=r.get("accn"),
    )


def records_from_index(
    index_rows: Iterable[Row],
    period_types: Sequence[str],
    *,
    prefer_ytd: bool = False,
) -> List[PeriodRecord]:
    return [
        _record_from_row(r)
        for r in select_index_rows(index_rows, period_types, prefer_ytd=prefer_ytd)
    ]


def filter_facts_for_series(
    fact_rows: Iterable[Row],
    selected_rows: Sequence[Row],
) -> List[Row]:
    """Keep facts whose end is in the selected periods and whose type matches.

    ``instant`` facts (balance sheet) are always kept at the selected ends;
    duration facts must match one of the selected period types.
    """
    ends = {_iso(r["period_end"]) for r in selected_rows}
    types = {r["period_type"] for r in selected_rows} | {"instant"}
    return [
        r for r in fact_rows
        if _iso(r.get("end_date")) in ends and r.get("period_type") in types
    ]


def build_series(
    facts: FactsCatalog,
    records: Sequence[PeriodRecord],
    *,
    form_type: str,
    sector: Optional[Dict[str, Any]] = None,
) -> List[Any]:
    """Run the reference deriver pipeline for the supplied periods."""
    if not records:
        return []
    return build_period_series(
        facts,
        records=list(records),
        periods=len(records),
        form_type=form_type,
        sector=sector,
    )


def canonical_rows(cik: int, series: Iterable[Any]) -> List[Row]:
    """Flatten PeriodMetrics series into silver.canonical_metric rows."""
    out: List[Row] = []
    for pm in series:
        for metric, mv in pm.m.items():
            meta = None
            if mv.meta is not None:
                meta = json.dumps(mv.meta, default=str, separators=(",", ":"))
            out.append({
                "cik": cik,
                "period_end": pm.record.period_end,
                "metric": metric,
                "value": mv.value,
                "unit": mv.unit.value,
                "metric_period_end": mv.period_end,
                "fiscal_year": mv.fiscal_year,
                "fiscal_period": mv.fiscal_period,
                "form": mv.form_type,
                "filed_date": mv.filed_date,
                "accession_number": mv.accession_number,
                "source_tag": mv.source_tag,
                "is_derived": bool(mv.is_derived),
                "null_reason": mv.null_reason.value if mv.null_reason else None,
                "attempted_tags": list(mv.attempted_tags or ()),
                "scale": int(mv.scale or 1),
                "meta": meta,
            })
    out.sort(key=lambda r: (r["period_end"], r["metric"]))
    return out


def canonicalize_cik(
    cik: int,
    fact_rows: Iterable[Row],
    index_rows: Iterable[Row],
    *,
    sector_sic: Any = None,
    sector_name: str = "",
    series_types: Sequence[Tuple[str, Sequence[str]]] = (
        ("10-K", ("annual",)),
        ("10-Q", ("quarter", "quarter_extended", "ytd")),
    ),
    extra_catalogs: Sequence[FactsCatalog] = (),
) -> List[Row]:
    """Build canonical rows for one CIK across annual and quarterly series.

    Each series gets its own catalog filtered to the selected period ends and
    period types. This is required because FactsCatalog keys facts by
    (tag, period_end), so mixing QTD and YTD facts at the same end would look
    like an ambiguous tag.
    """
    facts = list(fact_rows)
    index = list(index_rows)
    sector = classify_sector(sector_sic, sector_name)
    rows: List[Row] = []

    for form_type, period_types in series_types:
        selected = select_index_rows(
            index, period_types, prefer_ytd=(form_type.upper().startswith("10-Q"))
        )
        records = [_record_from_row(r) for r in selected]
        series_facts = filter_facts_for_series(facts, selected)
        catalog = catalog_from_facts(series_facts)
        if extra_catalogs:
            catalog = merge_catalogs(catalog, *extra_catalogs)
        series = build_series(catalog, records, form_type=form_type, sector=sector)
        rows.extend(canonical_rows(cik, series))

    rows.sort(key=lambda r: (r["period_end"], r["metric"]))
    return rows