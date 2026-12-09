"""Form 13F Data Sets: latest quarterly ZIP by filename end date."""

from __future__ import annotations

from .http import SecClient
from .index import basename, extract_links, latest_13f
from .ingest import SourceFile

INDEX_URL = "https://www.sec.gov/data-research/sec-markets-data/form-13f-data-sets"


def resolve(client: SecClient) -> SourceFile:
    links = extract_links(client.get_text(INDEX_URL), INDEX_URL)
    url = latest_13f(links)
    if url is None:
        raise RuntimeError(f"no 13F ZIP found on {INDEX_URL}")
    return SourceFile(key="f13", url=url, file_name=basename(url), kind="zip")