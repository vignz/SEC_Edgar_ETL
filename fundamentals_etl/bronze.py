"""Bronze metadata helpers shared by the Spark bronze parser.

Table/member maps, header maps, ticker parsing, and the parse-marker gate.
"""

from __future__ import annotations

import hashlib
import json
import re
from datetime import date
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from .config import SETTINGS
from .schemas import BRONZE_SCHEMAS

Row = Dict[str, Any]


def is_fsds_name(name: str) -> bool:
    """True for an FSDS ``YYYYqN.zip`` file name."""
    return bool(re.fullmatch(r"\d{4}q[1-4]\.zip", name.lower()))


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


def parse_company_tickers(
    path: Path,
    manifest_id: str,
    *,
    as_of: Optional[date] = None,
) -> List[Row]:
    """Parse the SEC ``company_tickers_exchange.json`` index.

    The file is ``{"fields": [...], "data": [[...], ...]}`` (not row-oriented),
    so it is parsed on the driver: ~10k rows. Output rows match
    ``schemas.REF_SCHEMAS["ref.company_ticker"]``.
    """
    payload = json.loads(Path(path).read_text(encoding="utf-8"))
    fields = [str(f).lower() for f in (payload.get("fields") or [])]
    if "cik" not in fields or "ticker" not in fields:
        return []
    idx = {name: i for i, name in enumerate(fields)}
    when = as_of or date.today()

    def at(rec: List[Any], name: str) -> Any:
        i = idx.get(name)
        return rec[i] if i is not None and i < len(rec) else None

    rows: List[Row] = []
    for rec in payload.get("data") or []:
        if not isinstance(rec, (list, tuple)):
            continue
        cik = _int(at(rec, "cik"))
        ticker = str(at(rec, "ticker") or "").strip().upper()
        if cik is None or not ticker:
            continue
        rows.append({
            "cik": cik,
            "ticker": ticker,
            "exchange": at(rec, "exchange"),
            "name": at(rec, "name"),
            "as_of": when,
            "source": "company_tickers_exchange",
            "manifest_id": manifest_id,
        })
    return rows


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


# ---------------------------------------------------------------------------
# Idempotency gate (plan 1.4 / H6, declared fix B2)
# ---------------------------------------------------------------------------
# A per-archive parse marker keyed by the archive's size+mtime AND the parse
# parameters (source, engine, cutoff, manifest_id, shard, limit_files,
# repack_parts). An unchanged archive with identical parameters is not
# re-parsed/re-written, so a second run writes 0 rows. Changing the archive or
# any parameter changes the fingerprint and forces a re-parse. This restores
# the SPEC S0 idempotency acceptance at the parse layer (the repack/extract
# markers only skipped re-extraction, not re-writing).


def archive_stamp(path: Path) -> Dict[str, int]:
    stat = path.stat()
    return {"size": stat.st_size, "mtime_ns": stat.st_mtime_ns}


def parse_fingerprint(path: Path, **params: Any) -> str:
    payload = {**archive_stamp(path), "params": params}
    blob = json.dumps(payload, sort_keys=True, default=str, separators=(",", ":"))
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()[:16]


def parse_marker_path(marker_dir: Path, path: Path, fingerprint: str) -> Path:
    return Path(marker_dir) / f".parsed-{path.name}-{fingerprint}.json"


def already_parsed(marker_dir: Path, path: Path, **params: Any) -> bool:
    return parse_marker_path(marker_dir, path, parse_fingerprint(path, **params)).exists()


def mark_parsed(marker_dir: Path, path: Path, rows: int, **params: Any) -> Path:
    fingerprint = parse_fingerprint(path, **params)
    marker = parse_marker_path(marker_dir, path, fingerprint)
    marker.parent.mkdir(parents=True, exist_ok=True)
    marker.write_text(json.dumps({
        "archive": path.name, "fingerprint": fingerprint,
        "rows": rows, "params": params,
    }, default=str, separators=(",", ":")), encoding="utf-8")
    return marker