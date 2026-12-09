"""Seed ref.* CSV files from the frozen reference constants.

Run from the repo root:
    python seeds/seed_ref.py --out seeds/out --version v1
"""

from __future__ import annotations

import argparse
import csv
import json
from datetime import date
from pathlib import Path

from tools.Stmt_Analysis.fin_metrics import (
    ABSOLUTE_MAGNITUDE_FIELDS,
    SECTOR_PROFILES,
    STATEMENT_FIELDS,
    TAG_CHAINS,
    _SECTOR_SIC_RANGES,
)
from tools.Stmt_Analysis.fin_report_common import DEFAULT_PEER_SETS

ROOT = Path(__file__).resolve().parents[1]


def _taxonomy(tag: str) -> str:
    if tag.startswith("ifrs-full_"):
        return "ifrs-full"
    if tag.startswith("dei_"):
        return "dei"
    return "us-gaap"


def seed(out_dir: Path, version: str, as_of: date) -> dict[str, int]:
    out_dir.mkdir(parents=True, exist_ok=True)

    tag_rows = []
    for metric, tags in TAG_CHAINS.items():
        for priority, tag in enumerate(tags, start=1):
            tag_rows.append({
                "metric": metric,
                "priority": priority,
                "taxonomy": _taxonomy(tag),
                "tag": tag,
                "period_type": "",
                "sign_rule": "abs" if metric in ABSOLUTE_MAGNITUDE_FIELDS else "signed",
                "version": version,
            })

    field_rows = []
    for concept, sd in STATEMENT_FIELDS.items():
        field_rows.append({
            "concept": concept,
            "statement": sd.statement,
            "unit": sd.unit.value,
            "label_terms": json.dumps(list(sd.label_terms)),
            "label_excludes": json.dumps(list(sd.label_excludes)),
            "absolute": bool(sd.absolute),
            "version": version,
        })

    profile_rows = []
    for key, profile in SECTOR_PROFILES.items():
        ranges = _SECTOR_SIC_RANGES.get(key, ())
        if ranges:
            for lo, hi in ranges:
                profile_rows.append({
                    "sic_lo": lo,
                    "sic_hi": hi,
                    "profile_key": key,
                    "label": profile.get("label") or "",
                    "ratio_suppress": json.dumps(sorted(profile.get("ratio_suppress") or [])),
                    "note": profile.get("note") or "",
                    "pack": profile.get("pack") or "",
                    "version": version,
                })
        else:
            profile_rows.append({
                "sic_lo": "",
                "sic_hi": "",
                "profile_key": key,
                "label": profile.get("label") or "",
                "ratio_suppress": json.dumps(sorted(profile.get("ratio_suppress") or [])),
                "note": profile.get("note") or "",
                "pack": profile.get("pack") or "",
                "version": version,
            })

    peer_rows = []
    for ticker, peers in DEFAULT_PEER_SETS.items():
        for rank, peer in enumerate(peers, start=1):
            peer_rows.append({
                "ticker": ticker,
                "peer_ticker": peer,
                "rank": rank,
                "method": "curated",
                "peer_set_version": version,
                "reviewed": True,
                "as_of": as_of.isoformat(),
            })

    specs = [
        ("tag_chain.csv", tag_rows,
         ["metric", "priority", "taxonomy", "tag", "period_type", "sign_rule", "version"]),
        ("statement_field.csv", field_rows,
         ["concept", "statement", "unit", "label_terms", "label_excludes", "absolute", "version"]),
        ("sector_profile.csv", profile_rows,
         ["sic_lo", "sic_hi", "profile_key", "label", "ratio_suppress", "note", "pack", "version"]),
        ("peer_map.csv", peer_rows,
         ["ticker", "peer_ticker", "rank", "method", "peer_set_version", "reviewed", "as_of"]),
    ]
    counts = {}
    for name, rows, fields in specs:
        with (out_dir / name).open("w", encoding="utf-8", newline="") as fh:
            writer = csv.DictWriter(fh, fieldnames=fields)
            writer.writeheader()
            writer.writerows(rows)
        counts[name] = len(rows)
    return counts


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=ROOT / "seeds" / "out")
    parser.add_argument("--version", default="v1")
    parser.add_argument("--as-of", type=date.fromisoformat, default=date.today())
    args = parser.parse_args(argv)
    counts = seed(args.out, args.version, args.as_of)
    print(json.dumps(counts, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())