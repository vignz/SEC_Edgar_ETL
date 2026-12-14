import io
import zipfile

import pytest
import requests

from fundamentals_etl.jobs.ingest_sources import resolve_all
from fundamentals_etl.sources import f13, fsds, fsnds, insider, sec_bulk
from fundamentals_etl.sources.http import InvalidZipError, SecClient
from fundamentals_etl.sources.ingest import SourceFile, ingest
from fundamentals_etl.sources.manifest import Manifest


def _zip_bytes(payload: bytes = b"ok") -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("a.txt", payload)
    return buf.getvalue()


class FakeResponse:
    def __init__(self, status_code=200, content=b"", headers=None):
        self.status_code = status_code
        self.content = content
        self.headers = headers or {}

    @property
    def text(self):
        return self.content.decode("utf-8", "replace")

    def iter_content(self, chunk_size=1024):
        yield self.content

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"{self.status_code}", response=self)


class FakeSession:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def get(self, url, **kwargs):
        self.calls.append((url, kwargs))
        if not self.responses:
            raise AssertionError(f"unexpected request: {url}")
        return self.responses.pop(0)


def _client(session, *, sleep=lambda _: None, **kwargs):
    return SecClient(
        user_agent="Test test@example.com",
        session=session,
        rate_per_sec=0,
        sleep=sleep,
        **kwargs,
    )


def test_download_writes_zip_and_manifest(tmp_path):
    body = _zip_bytes()
    session = FakeSession([
        FakeResponse(200, body, {"ETag": '"v1"', "Last-Modified": "Mon, 08 Dec 2026 06:00:00 GMT"}),
    ])
    client = _client(session)
    manifest = Manifest(tmp_path / "manifest.json")
    src = SourceFile("companyfacts", "https://example.test/companyfacts.zip", "companyfacts.zip", "zip")

    entries = ingest([src], tmp_path / "raw", manifest, client)

    assert entries[0].status == "downloaded"
    assert (tmp_path / "raw" / "companyfacts.zip").read_bytes() == body
    assert entries[0].sha256
    assert entries[0].etag == '"v1"'
    assert manifest.get("companyfacts").manifest_id == entries[0].manifest_id


def test_conditional_get_304_leaves_file(tmp_path):
    body = _zip_bytes()
    session = FakeSession([
        FakeResponse(200, body, {"ETag": '"v1"'}),
        FakeResponse(304),
    ])
    client = _client(session)
    manifest = Manifest(tmp_path / "manifest.json")
    src = SourceFile("fsds", "https://example.test/fsds.zip", "fsds.zip", "zip")

    first = ingest([src], tmp_path / "raw", manifest, client, force=False)
    second = ingest([src], tmp_path / "raw", manifest, client, force=False)

    assert first[0].status == "downloaded"
    assert second[0].status == "not_modified"
    assert second[0].sha256 == first[0].sha256
    assert session.calls[1][1]["headers"]["If-None-Match"] == '"v1"'
    assert (tmp_path / "raw" / "fsds.zip").read_bytes() == body


def test_missing_local_file_forces_redownload(tmp_path):
    # Regression: a 304 must not skip download when the local file is gone
    # (volume lost it). Otherwise bronze silently processes zero rows.
    body = _zip_bytes()
    session = FakeSession([
        FakeResponse(200, body, {"ETag": '"v1"'}),
        FakeResponse(200, body, {"ETag": '"v1"'}),  # forced full download, not 304
    ])
    client = _client(session)
    manifest = Manifest(tmp_path / "manifest.json")
    src = SourceFile("fsds", "https://example.test/fsds.zip", "fsds.zip", "zip")

    first = ingest([src], tmp_path / "raw", manifest, client)
    assert first[0].status == "downloaded"
    (tmp_path / "raw" / "fsds.zip").unlink()  # simulate the volume losing the file

    second = ingest([src], tmp_path / "raw", manifest, client)
    assert second[0].status == "downloaded"  # NOT not_modified
    assert "If-None-Match" not in session.calls[1][1]["headers"]
    assert (tmp_path / "raw" / "fsds.zip").read_bytes() == body


def test_invalid_zip_is_rejected_and_temp_removed(tmp_path):
    session = FakeSession([FakeResponse(200, b"not a zip")])
    client = _client(session)
    dest = tmp_path / "bad.zip"

    with pytest.raises(InvalidZipError):
        client.download("https://example.test/bad.zip", dest)

    assert not dest.exists()
    assert not dest.with_name(dest.name + ".part").exists()


def test_retry_on_429_then_success(tmp_path):
    sleeps = []
    body = _zip_bytes()
    session = FakeSession([
        FakeResponse(429, b"", {"Retry-After": "1"}),
        FakeResponse(200, body),
    ])
    client = _client(session, max_retries=1, sleep=sleeps.append)

    result = client.download("https://example.test/x.zip", tmp_path / "x.zip")

    assert result.status == "downloaded"
    assert len(session.calls) == 2
    assert sleeps == [1.0]


def test_index_resolvers_pick_latest():
    class FakeClient:
        def __init__(self, html):
            self.html = html

        def get_text(self, url):
            return self.html

    fsds_html = """
      <a href="/files/dera/data/financial-statement-data-sets/2026q2.zip">q2</a>
      <a href="/files/dera/data/financial-statement-data-sets/2026q3.zip">q3</a>
    """
    assert fsds.resolve(FakeClient(fsds_html)).url.endswith("2026q3.zip")

    fsnds_html = """
      <a href="/files/dera/data/financial-statement-notes-data-sets/2026_10_notes.zip">m10</a>
      <a href="/files/dera/data/financial-statement-notes-data-sets/2026_11_notes.zip">m11</a>
      <a href="/files/dera/data/financial-statement-notes-data-sets/2026q3_notes.zip">q3</a>
    """
    assert fsnds.resolve(FakeClient(fsnds_html)).url.endswith("2026_11_notes.zip")

    insider_html = """
      <a href="/files/datastandardsinnovation/data/insider-transactions-data-sets/2026q2_form345.zip">q2</a>
      <a href="/files/datastandardsinnovation/data/insider-transactions-data-sets/2026q3_form345.zip">q3</a>
    """
    assert insider.resolve(FakeClient(insider_html)).url.endswith("2026q3_form345.zip")

    f13_html = """
      <a href="/files/datastandardsinnovation/data/form-13f-data-sets/01mar2026-31may2026_form13f.zip">may</a>
      <a href="/files/datastandardsinnovation/data/form-13f-data-sets/01jun2026-31aug2026_form13f.zip">aug</a>
    """
    assert f13.resolve(FakeClient(f13_html)).url.endswith("31aug2026_form13f.zip")


def test_sec_bulk_sources_are_stable():
    sources = sec_bulk.resolve()
    assert [s.key for s in sources] == [
        "companyfacts",
        "submissions",
        "company_tickers_exchange",
    ]
    assert sources[0].url.endswith("companyfacts.zip")
    assert sources[1].url.endswith("submissions.zip")
    assert sources[2].url.endswith("company_tickers_exchange.json")


def test_resolve_all_stable_only_makes_no_index_requests():
    client = _client(FakeSession([]))
    sources = resolve_all(client, include_index=False)
    assert [s.key for s in sources] == [
        "companyfacts",
        "submissions",
        "company_tickers_exchange",
    ]