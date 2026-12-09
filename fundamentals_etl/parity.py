"""Parity and shadow comparison for fundamentals_v1 documents.

T1 is the existing golden-master exact test. This module provides:
* structural document diff (paths, missing/extra/value differences)
* corpus diff with an explicit declared-change allowlist (v2)
* shadow comparison (precomputed vs live)
* the FUNDAMENTALS_SOURCE policy with live fallback and rollback
"""

from __future__ import annotations

import json
import math
import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple

Document = Dict[str, Any]
Diff = Dict[str, Any]


def _is_float(v: Any) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def _same_float(a: float, b: float, tolerance: float) -> bool:
    if isinstance(a, float) and math.isnan(a):
        return isinstance(b, float) and math.isnan(b)
    if tolerance <= 0:
        return a == b
    return abs(a - b) <= tolerance * max(1.0, abs(a), abs(b))


def diff_documents(
    expected: Any,
    actual: Any,
    *,
    path: str = "$",
    tolerance: float = 0.0,
    max_diffs: Optional[int] = None,
) -> List[Diff]:
    """Structural diff. ``tolerance=0`` is exact for v1 parity."""
    out: List[Diff] = []

    def add(kind: str, p: str, exp: Any = None, act: Any = None) -> None:
        if max_diffs is not None and len(out) >= max_diffs:
            return
        out.append({"path": p, "kind": kind, "expected": exp, "actual": act})

    def walk(exp: Any, act: Any, p: str) -> None:
        if max_diffs is not None and len(out) >= max_diffs:
            return
        if type(exp) is not type(act) and not (
            _is_float(exp) and _is_float(act)
        ):
            add("type", p, type(exp).__name__, type(act).__name__)
            return
        if isinstance(exp, dict):
            for key in sorted(set(exp) | set(act)):
                child = f"{p}.{key}"
                if key not in exp:
                    add("missing_in_expected", child, None, act[key])
                elif key not in act:
                    add("missing_in_actual", child, exp[key], None)
                else:
                    walk(exp[key], act[key], child)
            return
        if isinstance(exp, list):
            if len(exp) != len(act):
                add("length", p, len(exp), len(act))
            for i in range(min(len(exp), len(act))):
                walk(exp[i], act[i], f"{p}[{i}]")
            return
        if _is_float(exp) and _is_float(act):
            if not _same_float(float(exp), float(act), tolerance):
                add("value", p, exp, act)
            return
        if exp != act:
            add("value", p, exp, act)

    walk(expected, actual, path)
    return out


def _matches(path: str, patterns: Sequence[str]) -> bool:
    return any(re.search(p, path) for p in patterns)


@dataclass
class CorpusResult:
    tickers: int = 0
    exact: int = 0
    declared: int = 0
    unexplained: int = 0
    missing: List[str] = field(default_factory=list)
    diffs: Dict[str, List[Diff]] = field(default_factory=dict)

    def as_dict(self) -> Dict[str, Any]:
        return {
            "tickers": self.tickers,
            "exact": self.exact,
            "declared": self.declared,
            "unexplained": self.unexplained,
            "missing": self.missing,
            "diffs": self.diffs,
        }


def compare_corpus(
    expected: Dict[str, Document],
    actual: Dict[str, Document],
    *,
    allowlist: Sequence[str] = (),
    tolerance: float = 0.0,
) -> CorpusResult:
    """Compare every ticker; allowlisted paths are declared, not failures."""
    result = CorpusResult()
    result.missing = sorted(set(expected) - set(actual))
    for ticker in sorted(set(expected) & set(actual)):
        result.tickers += 1
        diffs = diff_documents(expected[ticker], actual[ticker], tolerance=tolerance)
        if not diffs:
            result.exact += 1
            continue
        unexplained = [d for d in diffs if not _matches(d["path"], allowlist)]
        if unexplained:
            result.unexplained += 1
            result.diffs[ticker] = unexplained
        else:
            result.declared += 1
            result.diffs[ticker] = diffs
    return result


def shadow_compare(
    precomputed: Callable[[str], Optional[Document]],
    live: Callable[[str], Optional[Document]],
    tickers: Iterable[str],
    *,
    allowlist: Sequence[str] = (),
    tolerance: float = 0.0,
) -> CorpusResult:
    """Run both paths; record live failures and document differences."""
    expected: Dict[str, Document] = {}
    actual: Dict[str, Document] = {}
    errors: Dict[str, str] = {}
    for ticker in tickers:
        key = ticker.upper()
        try:
            live_doc = live(key)
        except Exception as exc:
            errors[key] = str(exc)
            continue
        pc = precomputed(key)
        if pc is None:
            errors[key] = "precomputed document missing"
            continue
        expected[key] = live_doc or {}
        actual[key] = pc
    result = compare_corpus(expected, actual, allowlist=allowlist,
                            tolerance=tolerance)
    if errors:
        result.diffs["_errors"] = [
            {"path": "$", "kind": "live_error", "expected": None, "actual": msg}
            for msg in errors.values()
        ]
        result.unexplained += len(errors)
    return result


def write_report(result: CorpusResult, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(result.as_dict(), indent=2, default=str),
                    encoding="utf-8")


def load_documents(path: Path) -> Dict[str, Document]:
    """Load a directory of ``<TICKER>.json`` files or a single JSON mapping."""
    if path.is_dir():
        out = {}
        for file in sorted(path.glob("*.json")):
            doc = json.loads(file.read_text(encoding="utf-8"))
            ticker = str(doc.get("ticker") or file.stem).upper()
            out[ticker] = doc
        return out
    data = json.loads(path.read_text(encoding="utf-8"))
    if isinstance(data, dict) and "ticker" in data:
        return {str(data["ticker"]).upper(): data}
    return {str(k).upper(): v for k, v in data.items()}


VALID_SOURCES = ("live", "precomputed", "shadow")


def document_source(value: Optional[str] = None) -> str:
    source = (value or os.getenv("FUNDAMENTALS_SOURCE", "precomputed")).strip().lower()
    if source not in VALID_SOURCES:
        raise ValueError(
            f"FUNDAMENTALS_SOURCE must be one of {VALID_SOURCES}, got {source!r}")
    return source


def resolve_document(
    ticker: str,
    *,
    precomputed: Callable[[str], Optional[Document]],
    live: Callable[[str], Optional[Document]],
    source: Optional[str] = None,
    on_shadow: Optional[Callable[[str, CorpusResult], None]] = None,
    allowlist: Sequence[str] = (),
) -> Optional[Document]:
    """Source policy with rollback.

    - live: live only
    - precomputed: precomputed, falling back to live on a miss
    - shadow: return precomputed, compare with live, report differences
    """
    mode = document_source(source)
    key = ticker.upper()
    if mode == "live":
        return live(key)
    pc = precomputed(key)
    if mode == "precomputed":
        return pc if pc is not None else live(key)

    try:
        live_doc = live(key)
    except Exception:
        live_doc = None
    result = compare_corpus(
        {key: live_doc or {}}, {key: pc or {}}, allowlist=allowlist
    )
    if on_shadow is not None:
        on_shadow(key, result)
    return pc if pc is not None else live_doc