"""Financial Statement and Notes Data Sets (FSNDS): latest monthly/quarterly ZIP."""

from __future__ import annotations

from .http import SecClient
from .index import basename, extract_links, latest_month, latest_quarter
from .ingest import SourceFile

INDEX_URL = "https://www.sec.gov/data-research/financial-statement-notes-data-sets"
MONTHLY_PATTERN = r"/(\d{4})_(\d{2})_notes\.zip$"
QUARTERLY_PATTERN = r"/(\d{4})q([1-4])_notes\.zip$"


def resolve(client: SecClient) -> SourceFile:
    links = extract_links(client.get_text(INDEX_URL), INDEX_URL)
    url = latest_month(links, MONTHLY_PATTERN) or latest_quarter(links, QUARTERLY_PATTERN)
    if url is None:
        raise RuntimeError(f"no FSNDS ZIP found on {INDEX_URL}")
    return SourceFile(key="fsnds", url=url, file_name=basename(url), kind="zip")