"""P12 parity job: compare two document directories and write a diff report."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from fundamentals_etl.parity import compare_corpus, load_documents, write_report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--expected", required=True, type=Path)
    parser.add_argument("--actual", required=True, type=Path)
    parser.add_argument("--out", default=Path("data/parity_report.json"), type=Path)
    parser.add_argument(
        "--allowlist", default="",
        help="comma-separated regexes for declared v2 differences",
    )
    parser.add_argument("--tolerance", type=float, default=0.0)
    args = parser.parse_args(argv)

    expected = load_documents(args.expected)
    actual = load_documents(args.actual)
    allowlist = [p.strip() for p in args.allowlist.split(",") if p.strip()]
    result = compare_corpus(
        expected, actual, allowlist=allowlist, tolerance=args.tolerance
    )
    write_report(result, args.out)
    print(json.dumps({
        "tickers": result.tickers,
        "exact": result.exact,
        "declared": result.declared,
        "unexplained": result.unexplained,
        "missing": result.missing,
        "report": str(args.out),
    }, indent=2))
    return 0 if result.unexplained == 0 and not result.missing else 1


if __name__ == "__main__":
    raise SystemExit(main())