"""Streaming bronze parsers.

Each parser yields rows shaped exactly like ``schemas.BRONZE_SCHEMAS[table]``.
No Spark schema inference is used: TSV conversion is driven by the explicit
column types, and companyfacts/submissions are mapped field by field.
"""

from __future__ import annotations

import csv
import io
import json
import math
import zipfile
from datetime import date, datetime
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, Iterator, List, Optional, Tuple

from .config import SETTINGS
from .schemas import BRONZE_SCHEMAS, Column, columns, to_spark_schema

# FSNDS txt.tsv holds rendered note text blocks that routinely exceed the csv
# module's 128 KiB default (``field larger than field limit (131072)``).
csv.field_size_limit(2**31 - 1)

Row = Dict[str, Any]

_FSDS_TABLES = {
    "bronze.fsds_sub": "sub.txt",
    "bronze.fsds_pre": "pre.txt",
    "bronze.fsds_num": "num.txt",
    "bronze.fsds_tag": "tag.txt",
}

_FSNDS_TABLES = {
    "bronze.fsnds_sub": "sub.tsv",
    "bronze.fsnds_tag": "tag.tsv",
    "bronze.fsnds_dim": "dim.tsv",
    "bronze.fsnds_num": "num.tsv",
    "bronze.fsnds_txt": "txt.tsv",
    "bronze.fsnds_ren": "ren.tsv",
    "bronze.fsnds_pre": "pre.tsv",
    "bronze.fsnds_cal": "cal.tsv",
}

_INSIDER_TABLES = {
    "bronze.insider_submission": "SUBMISSION.tsv",
    "bronze.insider_owner": "REPORTINGOWNER.tsv",
    "bronze.insider_nonderiv_trans": "NONDERIV_TRANS.tsv",
    "bronze.insider_nonderiv_holding": "NONDERIV_HOLDING.tsv",
    "bronze.insider_deriv_trans": "DERIV_TRANS.tsv",
    "bronze.insider_deriv_holding": "DERIV_HOLDING.tsv",
}

_F13_TABLES = {
    "bronze.f13_submission": "SUBMISSION.tsv",
    "bronze.f13_coverpage": "COVERPAGE.tsv",
    "bronze.f13_infotable": "INFOTABLE.tsv",
    "bronze.f13_othermanager": "OTHERMANAGER.tsv",
    "bronze.f13_summarypage": "SUMMARYPAGE.tsv",
}

# Date column used by the optional --years cutoff. Tables without a date
# column (labels, tag metadata, 13F holdings) are not filtered here.
_DATE_COLUMNS = {
    "bronze.fsds_sub": "filed",
    "bronze.fsds_num": "ddate",
    "bronze.fsnds_sub": "filed",
    "bronze.fsnds_num": "ddate",
    "bronze.fsnds_txt": "ddate",
    "bronze.insider_submission": "filing_date",
    "bronze.insider_nonderiv_trans": "trans_date",
    "bronze.insider_deriv_trans": "trans_date",
    "bronze.f13_submission": "filing_date",
}

# FSDS/FSNDS headers already match the schema names (lowercase). Insider and
# 13F headers are uppercase and use SEC element names, so map explicitly.
_INSIDER_MAPS = {
    "bronze.insider_submission": {
        "accession": "ACCESSION_NUMBER",
        "filing_date": "FILING_DATE",
        "period_of_report": "PERIOD_OF_REPORT",
        "document_type": "DOCUMENT_TYPE",
        "issuer_cik": "ISSUERCIK",
        "issuer_name": "ISSUERNAME",
        "issuer_trading_symbol": "ISSUERTRADINGSYMBOL",
        "aff10b5one": "AFF10B5ONE",
        "form4_trans_reported": "FORM4_TRANS_REPORTED",
    },
    "bronze.insider_owner": {
        "accession": "ACCESSION_NUMBER",
        "owner_cik": "RPTOWNERCIK",
        "owner_name": "RPTOWNERNAME",
        "owner_relationship": "RPTOWNER_RELATIONSHIP",
        "owner_title": "RPTOWNER_TITLE",
    },
    "bronze.insider_nonderiv_trans": {
        "accession": "ACCESSION_NUMBER",
        "nonderiv_trans_sk": "NONDERIV_TRANS_SK",
        "security_title": "SECURITY_TITLE",
        "trans_date": "TRANS_DATE",
        "trans_code": "TRANS_CODE",
        "trans_shares": "TRANS_SHARES",
        "trans_priceper_share": "TRANS_PRICEPERSHARE",
        "trans_acquired_disp_cd": "TRANS_ACQUIRED_DISP_CD",
        "shares_owned_following": "SHRS_OWND_FOLWNG_TRANS",
        "direct_indirect": "DIRECT_INDIRECT_OWNERSHIP",
        "nature_of_ownership": "NATURE_OF_OWNERSHIP",
    },
    "bronze.insider_nonderiv_holding": {
        "accession": "ACCESSION_NUMBER",
        "nonderiv_holding_sk": "NONDERIV_HOLDING_SK",
        "security_title": "SECURITY_TITLE",
        "shares_owned_following": "SHRS_OWND_FOLWNG_TRANS",
        "direct_indirect": "DIRECT_INDIRECT_OWNERSHIP",
        "nature_of_ownership": "NATURE_OF_OWNERSHIP",
    },
    "bronze.insider_deriv_trans": {
        "accession": "ACCESSION_NUMBER",
        "deriv_trans_sk": "DERIV_TRANS_SK",
        "security_title": "SECURITY_TITLE",
        "conv_exercise_price": "CONV_EXERCISE_PRICE",
        "trans_date": "TRANS_DATE",
        "trans_code": "TRANS_CODE",
        "trans_shares": "TRANS_SHARES",
        "trans_total_value": "TRANS_TOTAL_VALUE",
        "trans_priceper_share": "TRANS_PRICEPERSHARE",
        "trans_acquired_disp_cd": "TRANS_ACQUIRED_DISP_CD",
        "shares_owned_following": "SHRS_OWND_FOLWNG_TRANS",
        "direct_indirect": "DIRECT_INDIRECT_OWNERSHIP",
        "nature_of_ownership": "NATURE_OF_OWNERSHIP",
    },
    "bronze.insider_deriv_holding": {
        "accession": "ACCESSION_NUMBER",
        "deriv_holding_sk": "DERIV_HOLDING_SK",
        "security_title": "SECURITY_TITLE",
        "conv_exercise_price": "CONV_EXERCISE_PRICE",
        "shares_owned_following": "SHRS_OWND_FOLWNG_TRANS",
        "direct_indirect": "DIRECT_INDIRECT_OWNERSHIP",
        "nature_of_ownership": "NATURE_OF_OWNERSHIP",
    },
}

_F13_MAPS = {
    "bronze.f13_submission": {
        "accession": "ACCESSION_NUMBER",
        "filing_date": "FILING_DATE",
        "submission_type": "SUBMISSIONTYPE",
        "manager_cik": "CIK",
        "period_of_report": "PERIODOFREPORT",
    },
    "bronze.f13_coverpage": {
        "accession": "ACCESSION_NUMBER",
        "report_calendar_or_quarter": "REPORTCALENDARORQUARTER",
        "is_amendment": "ISAMENDMENT",
        "amendment_no": "AMENDMENTNO",
        "amendment_type": "AMENDMENTTYPE",
        "filing_manager_name": "FILINGMANAGER_NAME",
        "report_type": "REPORTTYPE",
        "form13f_file_number": "FORM13FFILENUMBER",
    },
    "bronze.f13_infotable": {
        "accession": "ACCESSION_NUMBER",
        "infotable_sk": "INFOTABLE_SK",
        "name_of_issuer": "NAMEOFISSUER",
        "title_of_class": "TITLEOFCLASS",
        "cusip": "CUSIP",
        "figi": "FIGI",
        "value": "VALUE",
        "sshprnamt": "SSHPRNAMT",
        "sshprnamt_type": "SSHPRNAMTTYPE",
        "put_call": "PUTCALL",
        "investment_discretion": "INVESTMENTDISCRETION",
        "other_manager": "OTHERMANAGER",
        "voting_auth_sole": "VOTING_AUTH_SOLE",
        "voting_auth_shared": "VOTING_AUTH_SHARED",
        "voting_auth_none": "VOTING_AUTH_NONE",
    },
    "bronze.f13_othermanager": {
        "accession": "ACCESSION_NUMBER",
        "othermanager_sk": "OTHERMANAGER_SK",
        "manager_cik": "CIK",
        "form13f_file_number": "FORM13FFILENUMBER",
        "crd_number": "CRDNUMBER",
        "sec_file_number": "SECFILENUMBER",
        "name": "NAME",
    },
    "bronze.f13_summarypage": {
        "accession": "ACCESSION_NUMBER",
        "other_included_managers_count": "OTHERINCLUDEDMANAGERSCOUNT",
        "table_entry_total": "TABLEENTRYTOTAL",
        "table_value_total": "TABLEVALUETOTAL",
        "is_confidential_omitted": "ISCONFIDENTIALOMITTED",
    },
}


def _str(value: Any) -> Optional[str]:
    if value is None:
        return None
    s = str(value).strip()
    return s or None


def _int(value: Any) -> Optional[int]:
    s = _str(value)
    if s is None:
        return None
    try:
        return int(float(s))
    except (TypeError, ValueError):
        return None


def _float(value: Any) -> Optional[float]:
    s = _str(value)
    if s is None:
        return None
    try:
        f = float(s)
    except (TypeError, ValueError):
        return None
    return None if math.isnan(f) else f


def _date(value: Any) -> Optional[date]:
    if isinstance(value, date):
        return value
    s = _str(value)
    if s is None:
        return None
    for fmt in ("%Y-%m-%d", "%Y%m%d", "%d-%b-%Y", "%d-%B-%Y"):
        try:
            return datetime.strptime(s, fmt).date()
        except ValueError:
            continue
    return None


def _timestamp(value: Any) -> Optional[datetime]:
    if isinstance(value, datetime):
        return value
    s = _str(value)
    if s is None:
        return None
    for fmt in (
        "%Y-%m-%d %H:%M:%S.%f",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%dT%H:%M:%S.%f",
    ):
        try:
            return datetime.strptime(s, fmt)
        except ValueError:
            continue
    return None


def _bool(value: Any) -> Optional[bool]:
    s = _str(value)
    if s is None:
        return None
    if s.lower() in {"1", "true", "y", "yes"}:
        return True
    if s.lower() in {"0", "false", "n", "no"}:
        return False
    return None


def _array(value: Any) -> Optional[List[str]]:
    if value is None:
        return None
    if isinstance(value, list):
        return [str(v) for v in value]
    s = _str(value)
    if s is None:
        return None
    try:
        parsed = json.loads(s)
        if isinstance(parsed, list):
            return [str(v) for v in parsed]
    except json.JSONDecodeError:
        pass
    return [part.strip() for part in s.split(",") if part.strip()]


_CONVERTERS: Dict[str, Callable[[Any], Any]] = {
    "string": _str,
    "bigint": _int,
    "int": _int,
    "double": _float,
    "date": _date,
    "timestamp": _timestamp,
    "boolean": _bool,
    "array<string>": _array,
}


def _convert(value: Any, col: Column) -> Any:
    return _CONVERTERS[col.dtype](value)


def _row(
    table: str,
    values: Dict[str, Any],
    manifest_id: str,
    source_map: Optional[Dict[str, str]] = None,
) -> Row:
    lookup = source_map or {}
    out = {
        col.name: _convert(values.get(lookup.get(col.name, col.name)), col)
        for col in columns(table)
    }
    out["manifest_id"] = manifest_id
    return out


def _iter_tsv(
    path: Path,
    member: str,
    table: str,
    manifest_id: str,
    source_map: Optional[Dict[str, str]] = None,
    min_date: Optional[date] = None,
) -> Iterator[Row]:
    date_col = _DATE_COLUMNS.get(table)
    with zipfile.ZipFile(path) as zf:
        with zf.open(member) as raw:
            text = io.TextIOWrapper(raw, encoding="utf-8", newline="")
            reader = csv.DictReader(text, delimiter="\t")
            if reader.fieldnames is None:
                raise ValueError(f"{path.name}:{member} has no header")
            reader.fieldnames = [
                (name or "").strip().lstrip("﻿") for name in reader.fieldnames
            ]
            for values in reader:
                row = _row(table, values, manifest_id, source_map)
                if min_date is not None and date_col:
                    row_date = row.get(date_col)
                    if row_date is not None and row_date < min_date:
                        continue
                yield row


def iter_zip_table(
    path: Path,
    table: str,
    member: str,
    manifest_id: str,
    *,
    min_date: Optional[date] = None,
) -> Iterator[Row]:
    """Stream one TSV table from a SEC ZIP (with header maps when needed)."""
    source_map = _INSIDER_MAPS.get(table) or _F13_MAPS.get(table)
    return _iter_tsv(path, member, table, manifest_id, source_map, min_date)


def _iter_grouped(
    path: Path,
    manifest_id: str,
    mapping: Dict[str, str],
    column_maps: Optional[Dict[str, Dict[str, str]]] = None,
    min_date: Optional[date] = None,
) -> Iterator[Tuple[str, Row]]:
    maps = column_maps or {}
    for table, member in mapping.items():
        for row in _iter_tsv(path, member, table, manifest_id,
                             maps.get(table), min_date):
            yield table, row


def iter_fsds(path: Path, manifest_id: str, *, min_date: Optional[date] = None):
    return _iter_grouped(path, manifest_id, _FSDS_TABLES, min_date=min_date)


def iter_fsnds(path: Path, manifest_id: str, *, min_date: Optional[date] = None):
    return _iter_grouped(path, manifest_id, _FSNDS_TABLES, min_date=min_date)


def iter_insider(path: Path, manifest_id: str, *, min_date: Optional[date] = None):
    return _iter_grouped(path, manifest_id, _INSIDER_TABLES, _INSIDER_MAPS, min_date)


def iter_f13(path: Path, manifest_id: str, *, min_date: Optional[date] = None):
    return _iter_grouped(path, manifest_id, _F13_TABLES, _F13_MAPS, min_date)


def _cik_from_name(name: str) -> Optional[int]:
    digits = "".join(ch for ch in Path(name).stem if ch.isdigit())
    return int(digits) if digits else None


def iter_companyfacts(
    path: Path,
    manifest_id: str,
    *,
    min_end_date: Optional[date] = None,
) -> Iterator[Row]:
    """Stream companyfacts JSON members into bronze.cf_fact rows.

    ``min_end_date`` applies the 6-year (or configurable) cutoff.
    """
    table = "bronze.cf_fact"
    with zipfile.ZipFile(path) as zf:
        for info in zf.infolist():
            if not info.filename.lower().endswith(".json"):
                continue
            try:
                data = json.loads(zf.read(info))
            except (json.JSONDecodeError, UnicodeDecodeError):
                continue
            cik = _int(data.get("cik")) or _cik_from_name(info.filename)
            if cik is None:
                continue
            facts = data.get("facts") or {}
            if not isinstance(facts, dict):
                continue
            for taxonomy, tags in facts.items():
                if not isinstance(tags, dict):
                    continue
                for tag, tag_data in tags.items():
                    if not isinstance(tag_data, dict):
                        continue
                    units = tag_data.get("units") or {}
                    if not isinstance(units, dict):
                        continue
                    for unit, entries in units.items():
                        if not isinstance(entries, list):
                            continue
                        for entry in entries:
                            if not isinstance(entry, dict):
                                continue
                            end = _date(entry.get("end"))
                            value = _float(entry.get("val"))
                            if end is None or value is None:
                                continue
                            if min_end_date is not None and end < min_end_date:
                                continue
                            yield _row(table, {
                                "cik": cik,
                                "taxonomy": taxonomy,
                                "tag": tag,
                                "unit": unit,
                                "start_date": _date(entry.get("start")),
                                "end_date": end,
                                "val": value,
                                "decimals": _int(entry.get("decimals")),
                                "accn": entry.get("accn"),
                                "fy": _int(entry.get("fy")),
                                "fp": entry.get("fp"),
                                "form": entry.get("form"),
                                "filed": _date(entry.get("filed")),
                                "frame": entry.get("frame"),
                                "source_file": info.filename,
                            }, manifest_id)


def iter_submissions(
    path: Path,
    manifest_id: str,
    *,
    min_filing_date: Optional[date] = None,
) -> Iterator[Tuple[str, Row]]:
    """Stream submissions JSON members into submissions + filing rows.

    ``min_filing_date`` trims the filings.recent parallel arrays to the
    requested window (6 years by default in the pipeline).
    """
    with zipfile.ZipFile(path) as zf:
        for info in zf.infolist():
            if not info.filename.lower().endswith(".json"):
                continue
            try:
                data = json.loads(zf.read(info))
            except (json.JSONDecodeError, UnicodeDecodeError):
                continue
            cik = _int(data.get("cik")) or _cik_from_name(info.filename)
            if cik is None:
                continue
            filings = data.get("filings") or {}
            recent = (filings.get("recent") or {}) if isinstance(filings, dict) else {}
            keep = list(range(len(recent.get("accessionNumber") or [])))
            dates = recent.get("filingDate") or []
            if min_filing_date is not None and dates:
                keep = [
                    i for i, d in enumerate(dates)
                    if _date(d) is None or _date(d) >= min_filing_date
                ]
            recent = {
                key: ([values[i] for i in keep if i < len(values)]
                      if isinstance(values, list) else values)
                for key, values in recent.items()
            }
            if isinstance(filings, dict):
                filings = {**filings, "recent": recent}

            yield "bronze.submissions", _row("bronze.submissions", {
                "cik": cik,
                "name": data.get("name") or data.get("entityName"),
                "sic": _int(data.get("sic")),
                "fye": data.get("fiscalYearEnd") or data.get("fye"),
                "tickers": data.get("tickers") or [],
                "exchanges": data.get("exchanges") or [],
                "filings_json": json.dumps(filings, separators=(",", ":")),
            }, manifest_id)

            accessions = recent.get("accessionNumber") or []
            for i, accession in enumerate(accessions):
                def at(key: str):
                    values = recent.get(key) or []
                    return values[i] if i < len(values) else None

                yield "bronze.filing", _row("bronze.filing", {
                    "cik": cik,
                    "accession": accession,
                    "form": at("form"),
                    "filing_date": _date(at("filingDate")),
                    "report_date": _date(at("reportDate")),
                    "primary_document": at("primaryDocument"),
                    "is_xbrl": _bool(at("isXBRL")),
                }, manifest_id)


def resolve_bronze_table(table: str) -> Tuple[str, str]:
    """Map ``[catalog.]bronze.table`` to (Delta name, schema-registry key).

    Callers use both forms: the bulk sources pass the fully qualified
    ``sec.bronze.*`` name, while the ZIP table maps use two-part
    ``bronze.*``. The schema registry is always catalog-free, and Delta
    writes must always carry the catalog so they cannot land in the
    default catalog.
    """
    parts = table.split(".")
    if len(parts) == 2:
        key = table
        delta_table = f"{SETTINGS.catalog}.{table}"
    elif len(parts) == 3:
        key = ".".join(parts[1:])
        delta_table = table
    else:
        raise KeyError(f"unknown bronze table: {table}")
    if key not in BRONZE_SCHEMAS:
        raise KeyError(f"unknown bronze table: {table}")
    return delta_table, key


def write_bronze(
    spark,
    table: str,
    rows: Iterable[Row],
    *,
    mode: str = "append",
    batch_size: int = 50_000,
) -> int:
    """Write rows to a Delta table with the explicit schema, in batches."""
    delta_table, schema_key = resolve_bronze_table(table)
    schema = to_spark_schema(schema_key)
    batch: List[Row] = []
    written = 0

    def flush() -> None:
        nonlocal batch, written
        if not batch:
            return
        df = spark.createDataFrame(batch, schema=schema)
        df.write.mode(mode).saveAsTable(delta_table)
        written += len(batch)
        batch = []

    for row in rows:
        batch.append(row)
        if len(batch) >= batch_size:
            flush()
    flush()
    return written