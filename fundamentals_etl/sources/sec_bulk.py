"""Stable SEC bulk endpoints: companyfacts, submissions, tickers."""

from __future__ import annotations

from typing import List

from .ingest import SourceFile

SEC_BASE = "https://www.sec.gov"

SOURCES: List[SourceFile] = [
    SourceFile(
        key="companyfacts",
        url=f"{SEC_BASE}/Archives/edgar/daily-index/xbrl/companyfacts.zip",
        file_name="companyfacts.zip",
        kind="zip",
    ),
    SourceFile(
        key="submissions",
        url=f"{SEC_BASE}/Archives/edgar/daily-index/bulkdata/submissions.zip",
        file_name="submissions.zip",
        kind="zip",
    ),
    SourceFile(
        key="company_tickers_exchange",
        url=f"{SEC_BASE}/files/company_tickers_exchange.json",
        file_name="company_tickers_exchange.json",
        kind="json",
    ),
]


def resolve() -> List[SourceFile]:
    return list(SOURCES)