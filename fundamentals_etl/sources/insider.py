"""Insider Transactions Data Sets (Forms 3/4/5): latest quarterly ZIP."""

from __future__ import annotations

from .http import SecClient
from .index import basename, extract_links, latest_quarter
from .ingest import SourceFile

INDEX_URL = "https://www.sec.gov/data-research/sec-markets-data/insider-transactions-data-sets"
ZIP_PATTERN = r"/(\d{4})q([1-4])_form345\.zip$"


def resolve(client: SecClient) -> SourceFile:
    links = extract_links(client.get_text(INDEX_URL), INDEX_URL)
    url = latest_quarter(links, ZIP_PATTERN)
    if url is None:
        raise RuntimeError(f"no insider ZIP found on {INDEX_URL}")
    return SourceFile(key="insider", url=url, file_name=basename(url), kind="zip")