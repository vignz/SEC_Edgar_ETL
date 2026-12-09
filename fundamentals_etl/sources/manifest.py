"""Download manifest: local JSON for tests/jobs, convertible to ops.manifest."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, Optional


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


@dataclass
class ManifestEntry:
    key: str
    file_name: str
    source: str
    url: str
    status: str = "downloaded"
    sha256: Optional[str] = None
    content_length: Optional[int] = None
    etag: Optional[str] = None
    last_modified: Optional[str] = None
    downloaded_at: Optional[str] = None
    parse_status: str = "pending"
    manifest_id: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "ManifestEntry":
        fields = {f for f in cls.__dataclass_fields__}  # type: ignore[attr-defined]
        return cls(**{k: v for k, v in data.items() if k in fields})


@dataclass
class Manifest:
    path: Path
    entries: Dict[str, ManifestEntry] = field(default_factory=dict)

    @classmethod
    def load(cls, path: Path) -> "Manifest":
        if not path.exists():
            return cls(path=path)
        raw = json.loads(path.read_text(encoding="utf-8"))
        entries = {
            key: ManifestEntry.from_dict(value) for key, value in raw.get("entries", {}).items()
        }
        return cls(path=path, entries=entries)

    def save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "entries": {key: entry.to_dict() for key, entry in self.entries.items()},
            "updated_at": utc_now(),
        }
        tmp = self.path.with_name(self.path.name + ".tmp")
        tmp.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        tmp.replace(self.path)

    def get(self, key: str) -> Optional[ManifestEntry]:
        return self.entries.get(key)

    def by_url(self, url: str) -> Optional[ManifestEntry]:
        return next((e for e in self.entries.values() if e.url == url), None)

    def upsert(self, entry: ManifestEntry) -> None:
        self.entries[entry.key] = entry

    def rows(self) -> Iterable[Dict[str, Any]]:
        for entry in self.entries.values():
            yield entry.to_dict()