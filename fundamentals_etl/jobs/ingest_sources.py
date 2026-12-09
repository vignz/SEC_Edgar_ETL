"""P2 ingest entry point.

Examples:
    # Stable bulk only (companyfacts, submissions, tickers)
    python -m fundamentals_etl.jobs.ingest_sources --stable-only

    # All sources (resolves FSDS/FSNDS/insider/13F index pages too)
    python -m fundamentals_etl.jobs.ingest_sources
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import List

from fundamentals_etl.sources import f13, fsds, fsnds, insider, sec_bulk
from fundamentals_etl.sources.http import SecClient
from fundamentals_etl.sources.ingest import SourceFile, ingest
from fundamentals_etl.sources.manifest import Manifest


def resolve_all(client: SecClient, *, include_index: bool = True) -> List[SourceFile]:
    sources = sec_bulk.resolve()
    if include_index:
        sources.extend([
            fsds.resolve(client),
            fsnds.resolve(client),
            insider.resolve(client),
            f13.resolve(client),
        ])
    return sources


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dest", type=Path, default=Path("data/raw"))
    parser.add_argument("--manifest", type=Path, default=Path("data/manifest.json"))
    parser.add_argument(
        "--stable-only",
        action="store_true",
        help="skip FSDS/FSNDS/insider/13F index resolution",
    )
    parser.add_argument(
        "--skip",
        default="",
        help="comma-separated source keys to skip",
    )
    parser.add_argument("--rate", type=float, default=9.0, help="SEC requests/second")
    args = parser.parse_args(argv)

    client = SecClient(rate_per_sec=args.rate)
    manifest = Manifest.load(args.manifest)
    sources = resolve_all(client, include_index=not args.stable_only)
    skip = {s.strip() for s in args.skip.split(",") if s.strip()}
    sources = [s for s in sources if s.key not in skip]

    entries = ingest(sources, args.dest, manifest, client)
    print(json.dumps([e.to_dict() for e in entries], indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())