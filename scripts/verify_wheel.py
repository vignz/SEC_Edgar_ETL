"""Verify the built wheel contains the LATEST source (hash-match every module).

A static wheel filename can hide a stale build. This compares the SHA-256 of every
packaged .py against the working-tree file, and flags any source module that was
not packaged. Exit non-zero on any mismatch/missing so it can gate an upload.

Usage:
    uv build --wheel                      # always clean-build first: rm -rf dist
    .venv/Scripts/python.exe scripts/verify_wheel.py
    .venv/Scripts/python.exe scripts/verify_wheel.py --whl dist/other.whl
"""

from __future__ import annotations

import argparse
import glob
import hashlib
import sys
import zipfile
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PACKAGES = ("fundamentals_etl", "tools")


def _sha(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--whl", default=None, help="wheel path (default: newest dist/*.whl)")
    args = p.parse_args(argv)

    whl = args.whl or (sorted(glob.glob(str(ROOT / "dist" / "*.whl")))[-1]
                       if glob.glob(str(ROOT / "dist" / "*.whl")) else None)
    if not whl or not Path(whl).exists():
        print("NO WHEEL FOUND in dist/ — run: rm -rf dist && uv build --wheel")
        return 2
    whl = Path(whl)
    mtime = datetime.fromtimestamp(whl.stat().st_mtime, tz=timezone.utc)
    z = zipfile.ZipFile(whl)
    packaged = [n for n in z.namelist() if n.endswith(".py")]

    mismatch, missing, ok = [], [], 0
    for n in packaged:
        src = ROOT / n
        if not src.exists():
            missing.append(n)
            continue
        if _sha(z.read(n)) != _sha(src.read_bytes()):
            mismatch.append(n)
        else:
            ok += 1

    # source modules that should be packaged but are not
    wheelset = set(packaged)
    not_packaged = []
    for pkg in PACKAGES:
        for src in (ROOT / pkg).rglob("*.py"):
            rel = src.relative_to(ROOT).as_posix()
            if rel not in wheelset:
                not_packaged.append(rel)

    meta = next((n for n in z.namelist() if n.endswith(".dist-info/METADATA")), None)
    req_py = None
    if meta:
        for line in z.read(meta).decode("utf-8").splitlines():
            if line.startswith("Requires-Python:"):
                req_py = line.split(":", 1)[1].strip()
                break
    print(f"wheel:        {whl.name}")
    print(f"built (UTC):  {mtime.isoformat(timespec='seconds')}")
    print(f"size:         {whl.stat().st_size} bytes")
    print(f"Requires-Python: {req_py}  (must allow the serverless Python; env v6 = 3.11/3.12)")
    print(f"modules OK:   {ok}")
    print(f"mismatch:     {len(mismatch)}  {mismatch[:10]}")
    print(f"missing src:  {len(missing)}  {missing[:10]}")
    print(f"not packaged: {len(not_packaged)}  {not_packaged[:10]}")
    for marker in ("fundamentals_etl/silver_spark.py", "fundamentals_etl/canonical_spark.py"):
        print(f"has {marker}: {marker in wheelset}")

    if mismatch or missing or not_packaged:
        print("RESULT: STALE/INCOMPLETE — rebuild (rm -rf dist && uv build --wheel) before upload")
        return 1
    print("RESULT: FRESH — wheel matches working tree exactly")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
