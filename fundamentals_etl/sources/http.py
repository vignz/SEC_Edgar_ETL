"""Shared SEC HTTP client: User-Agent, one global rate limiter, conditional GET.

No module-level network state. Tests inject a fake ``requests`` session and a
no-op sleep so the behavior is deterministic and offline.
"""

from __future__ import annotations

import hashlib
import os
import threading
import time
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Optional

import requests


class SecError(RuntimeError):
    """Base ingest error."""


class InvalidZipError(SecError):
    """Downloaded file is not a valid zip archive."""


class MissingUserAgentError(SecError):
    """SEC requires a descriptive User-Agent with contact information."""


def _databricks_secret(scope: str, key: str) -> Optional[str]:
    """Best-effort dbutils secret lookup; returns None outside Databricks."""
    try:
        from pyspark.dbutils import DBUtils  # type: ignore

        return DBUtils().secrets.get(scope, key)
    except Exception:
        pass
    try:
        import IPython  # type: ignore

        dbutils = IPython.get_ipython().user_ns.get("dbutils")
        if dbutils is not None:
            return dbutils.secrets.get(scope, key)
    except Exception:
        pass
    return None


def get_user_agent() -> str:
    """SEC_USER_AGENT, falling back to the sec/user_agent secret in Databricks."""
    ua = os.getenv("SEC_USER_AGENT") or _databricks_secret("sec", "user_agent")
    if not ua:
        raise MissingUserAgentError(
            "SEC_USER_AGENT is not set; use a descriptive UA with a contact email"
        )
    return ua


class RateLimiter:
    """Thread-safe token bucket; one instance per process/job."""

    def __init__(
        self,
        rate_per_sec: float = 9.0,
        *,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.rate = float(rate_per_sec)
        self._sleep = sleep
        self._clock = clock
        self._next = 0.0
        self._lock = threading.Lock()

    def acquire(self, tokens: int = 1) -> None:
        if self.rate <= 0:
            return
        interval = tokens / self.rate
        with self._lock:
            now = self._clock()
            wait = self._next - now
            if wait > 0:
                self._sleep(wait)
                now = self._clock()
            self._next = max(now, self._next) + interval


@dataclass
class DownloadResult:
    status: str  # downloaded | not_modified
    url: str
    path: Optional[Path]
    sha256: Optional[str]
    bytes_written: int
    etag: Optional[str]
    last_modified: Optional[str]
    manifest_id: Optional[str]


class SecClient:
    """SEC HTTP client with conditional GET, retries, and zip validation."""

    def __init__(
        self,
        *,
        user_agent: Optional[str] = None,
        session: Optional[requests.Session] = None,
        rate_per_sec: float = 9.0,
        timeout: float = 180.0,
        max_retries: int = 3,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.user_agent = user_agent or get_user_agent()
        self.session = session or requests.Session()
        self.timeout = timeout
        self.max_retries = max_retries
        self._sleep = sleep
        self.limiter = RateLimiter(rate_per_sec, sleep=sleep)

    def _request(self, url: str, headers: dict[str, str], *, stream: bool):
        last_exc: Optional[Exception] = None
        for attempt in range(self.max_retries + 1):
            self.limiter.acquire()
            try:
                resp = self.session.get(
                    url, headers=headers, timeout=self.timeout, stream=stream
                )
            except requests.RequestException as exc:
                last_exc = exc
                if attempt >= self.max_retries:
                    raise
                self._sleep(2**attempt)
                continue

            if resp.status_code in (403, 429, 500, 502, 503, 504) and attempt < self.max_retries:
                retry_after = resp.headers.get("Retry-After")
                try:
                    delay = float(retry_after) if retry_after else 2**attempt
                except ValueError:
                    delay = 2**attempt
                self._sleep(delay)
                continue
            return resp

        raise SecError(f"request failed after retries: {url}") from last_exc

    def get_text(self, url: str) -> str:
        headers = {"User-Agent": self.user_agent}
        resp = self._request(url, headers, stream=False)
        resp.raise_for_status()
        return resp.text

    def download(
        self,
        url: str,
        dest: Path,
        *,
        prior_etag: Optional[str] = None,
        prior_last_modified: Optional[str] = None,
        verify_zip: bool = True,
    ) -> DownloadResult:
        headers = {"User-Agent": self.user_agent}
        if prior_etag:
            headers["If-None-Match"] = prior_etag
        if prior_last_modified:
            headers["If-Modified-Since"] = prior_last_modified

        resp = self._request(url, headers, stream=True)
        if resp.status_code == 304:
            return DownloadResult(
                status="not_modified",
                url=url,
                path=dest if dest.exists() else None,
                sha256=None,
                bytes_written=0,
                etag=prior_etag,
                last_modified=prior_last_modified,
                manifest_id=None,
            )

        resp.raise_for_status()
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = dest.with_name(dest.name + ".part")
        hasher = hashlib.sha256()
        written = 0
        try:
            with tmp.open("wb") as fh:
                for chunk in resp.iter_content(chunk_size=1024 * 1024):
                    if not chunk:
                        continue
                    fh.write(chunk)
                    hasher.update(chunk)
                    written += len(chunk)
            if verify_zip and dest.suffix.lower() == ".zip":
                try:
                    with zipfile.ZipFile(tmp) as zf:
                        bad = zf.testzip()
                        if bad is not None:
                            raise InvalidZipError(f"corrupt zip member: {bad}")
                except zipfile.BadZipFile as exc:
                    raise InvalidZipError(f"not a zip: {dest.name}") from exc
            tmp.replace(dest)
        except Exception:
            tmp.unlink(missing_ok=True)
            raise

        sha = hasher.hexdigest()
        manifest_id = hashlib.sha256(f"{url}|{sha}".encode()).hexdigest()[:16]
        return DownloadResult(
            status="downloaded",
            url=url,
            path=dest,
            sha256=sha,
            bytes_written=written,
            etag=resp.headers.get("ETag"),
            last_modified=resp.headers.get("Last-Modified"),
            manifest_id=manifest_id,
        )