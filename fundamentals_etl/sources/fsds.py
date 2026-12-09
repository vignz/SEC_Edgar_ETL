"""Financial Statement Data Sets (FSDS): latest quarterly face-statement ZIP."""

from __future__ import annotations

from .http import SecClient
from .index import basename, extract_links, latest_quarter
from .ingest import SourceFile

INDEX_URL = "https://www.sec.gov/dera/data/financial-statement-data-sets"
ZIP_PATTERN = r"/(\d{4})q([1-4])\.zip$"


def resolve(client: SecClient) -> SourceFile:
    links = extract_links(client.get_text(INDEX_URL), INDEX_URL)
    url = latest_quarter(links, ZIP_PATTERN)
    if url is None:
        raise RuntimeError(f"no FSDS ZIP found on {INDEX_URL}")
    return SourceFile(key="fsds", url=url, file_name=basename(url), kind="zip")