"""Source-file descriptor and the ingest loop."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, List

from .http import SecClient
from .manifest import Manifest, ManifestEntry, utc_now


@dataclass(frozen=True)
class SourceFile:
    key: str
    url: str
    file_name: str
    kind: str  # zip | json


def ingest(
    sources: Iterable[SourceFile],
    dest_dir: Path,
    manifest: Manifest,
    client: SecClient,
) -> List[ManifestEntry]:
    """Download sources with conditional GET; update and save the manifest.

    A 304 leaves the existing file untouched and records ``not_modified``.
    """
    dest_dir.mkdir(parents=True, exist_ok=True)
    out: List[ManifestEntry] = []
    for src in sources:
        prior = manifest.by_url(src.url)
        dest_path = dest_dir / src.file_name
        # A conditional 304 is meaningless if the local file is missing (e.g. the
        # volume lost it, or a prior run wrote to ephemeral storage). Force a full
        # download when the destination is absent so downstream bronze always has
        # input instead of silently processing zero rows.
        if not dest_path.exists():
            prior = None
        result = client.download(
            src.url,
            dest_path,
            prior_etag=prior.etag if prior else None,
            prior_last_modified=prior.last_modified if prior else None,
        )
        if result.status == "not_modified":
            entry = ManifestEntry(
                key=src.key,
                file_name=src.file_name,
                source=src.kind,
                url=src.url,
                status="not_modified",
                sha256=prior.sha256 if prior else None,
                content_length=prior.content_length if prior else None,
                etag=prior.etag if prior else None,
                last_modified=prior.last_modified if prior else None,
                downloaded_at=utc_now(),
                parse_status=prior.parse_status if prior else "pending",
                manifest_id=prior.manifest_id if prior else None,
            )
        else:
            entry = ManifestEntry(
                key=src.key,
                file_name=src.file_name,
                source=src.kind,
                url=src.url,
                status="downloaded",
                sha256=result.sha256,
                content_length=result.bytes_written,
                etag=result.etag,
                last_modified=result.last_modified,
                downloaded_at=utc_now(),
                parse_status="pending",
                manifest_id=result.manifest_id,
            )
        manifest.upsert(entry)
        manifest.save()  # persist after each file so a later failure keeps progress
        out.append(entry)
    return out