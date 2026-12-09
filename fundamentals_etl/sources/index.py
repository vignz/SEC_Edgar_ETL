"""Small helpers for resolving download URLs from SEC index pages."""

from __future__ import annotations

import re
from datetime import date, datetime
from typing import Iterable, List, Optional, Tuple
from urllib.parse import urljoin, urlparse

HREF_RE = re.compile(r'href=["\']([^"\']+)["\']', re.IGNORECASE)


def extract_links(html: str, base_url: str) -> List[str]:
    """Absolute URLs from href attributes, preserving page order."""
    out: List[str] = []
    seen = set()
    for href in HREF_RE.findall(html or ""):
        url = urljoin(base_url, href)
        if url not in seen:
            seen.add(url)
            out.append(url)
    return out


def basename(url: str) -> str:
    return urlparse(url).path.rsplit("/", 1)[-1]


def latest_quarter(urls: Iterable[str], pattern: str) -> Optional[str]:
    """Latest YYYYqN URL matching ``pattern`` (captures year, quarter)."""
    regex = re.compile(pattern)
    best: Optional[Tuple[int, int, str]] = None
    for url in urls:
        m = regex.search(url)
        if not m:
            continue
        year, quarter = int(m.group(1)), int(m.group(2))
        key = (year, quarter, url)
        if best is None or key > best:
            best = key
    return best[2] if best else None


def latest_month(urls: Iterable[str], pattern: str) -> Optional[str]:
    """Latest YYYY_MM URL matching ``pattern`` (captures year, month)."""
    regex = re.compile(pattern)
    best: Optional[Tuple[int, int, str]] = None
    for url in urls:
        m = regex.search(url)
        if not m:
            continue
        year, month = int(m.group(1)), int(m.group(2))
        key = (year, month, url)
        if best is None or key > best:
            best = key
    return best[2] if best else None


_MONTHS = {
    "jan": 1, "feb": 2, "mar": 3, "apr": 4, "may": 5, "jun": 6,
    "jul": 7, "aug": 8, "sep": 9, "oct": 10, "nov": 11, "dec": 12,
}


def parse_13f_range(filename: str) -> Optional[Tuple[date, date]]:
    """Parse ``01jun2026-31aug2026_form13f.zip`` into (start, end) dates."""
    m = re.search(
        r"(\d{2})([a-z]{3})(\d{4})-(\d{2})([a-z]{3})(\d{4})_form13f\.zip$",
        filename,
        re.IGNORECASE,
    )
    if not m:
        return None
    try:
        start = date(int(m.group(3)), _MONTHS[m.group(2).lower()], int(m.group(1)))
        end = date(int(m.group(6)), _MONTHS[m.group(5).lower()], int(m.group(4)))
        return start, end
    except (KeyError, ValueError):
        return None


def latest_13f(urls: Iterable[str]) -> Optional[str]:
    """Latest 13F ZIP by the end date encoded in its filename."""
    best: Optional[Tuple[date, str]] = None
    fallback: Optional[str] = None
    for url in urls:
        name = basename(url)
        if not name.lower().endswith("_form13f.zip"):
            continue
        if fallback is None:
            fallback = url
        parsed = parse_13f_range(name)
        if parsed is None:
            continue
        end = parsed[1]
        if best is None or end > best[0]:
            best = (end, url)
    return best[1] if best else fallback