"""Phase 0 parity toolkit (optimization plan 0.5).

Offline-safe: ``pyspark`` is never imported at module load, so the pure
row/schema/hash helpers work in unit tests without Spark. The Spark-dependent
helpers take a live session/DF and are used by the baseline capture script and
the Phase 3+ equivalence gates.

Consumers:
  - tests/test_silver_oracle.py  (kernel drift guard / Phase 3 oracle)
  - scripts/capture_baseline.py  (table + kernel snapshots)
  - Phase 3+ Spark-vs-Python parity gates
"""

from __future__ import annotations

import hashlib
import json
from datetime import date, datetime
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple

# ---------------------------------------------------------------------------
# Pure row helpers (no Spark)
# ---------------------------------------------------------------------------


def normalize_value(value: Any) -> Any:
    """Dates/datetimes -> ISO strings; tuples -> lists; recurse into containers.

    Floats are left untouched: the parity contract is exact serialized equality,
    so no rounding is applied here.
    """
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, tuple):
        return [normalize_value(v) for v in value]
    if isinstance(value, list):
        return [normalize_value(v) for v in value]
    if isinstance(value, dict):
        return {k: normalize_value(v) for k, v in value.items()}
    return value


def normalize_row(row: Dict[str, Any]) -> Dict[str, Any]:
    return {k: normalize_value(v) for k, v in row.items()}


def _sort_key(row: Dict[str, Any], key_cols: Sequence[str]) -> Tuple:
    prim = tuple("" if row.get(k) is None else str(row.get(k)) for k in key_cols)
    # Full-row canonical JSON as a deterministic tie-breaker so rows that share
    # the natural key still compare order-independently but reproducibly.
    return prim, json.dumps(row, sort_keys=True, separators=(",", ":"), default=str)


def sort_rows(rows: Iterable[Dict[str, Any]], key_cols: Sequence[str]) -> List[Dict[str, Any]]:
    return sorted((normalize_row(r) for r in rows), key=lambda r: _sort_key(r, key_cols))


def rows_equal(
    actual: Iterable[Dict[str, Any]],
    expected: Iterable[Dict[str, Any]],
    key_cols: Sequence[str],
) -> Tuple[bool, List[Dict[str, Any]], List[Dict[str, Any]]]:
    a = sort_rows(actual, key_cols)
    e = sort_rows(expected, key_cols)
    return a == e, a, e


def assert_rows_equal(
    actual: Iterable[Dict[str, Any]],
    expected: Iterable[Dict[str, Any]],
    key_cols: Sequence[str],
    label: str = "rows",
) -> None:
    ok, a, e = rows_equal(actual, expected, key_cols)
    if ok:
        return
    lines = [f"{label}: mismatch (actual {len(a)} rows, expected {len(e)} rows)"]
    for i in range(max(len(a), len(e))):
        ar = a[i] if i < len(a) else None
        er = e[i] if i < len(e) else None
        if ar != er:
            lines.append(f"  first diff at sorted index {i}:")
            lines.append(f"    actual:   {ar}")
            lines.append(f"    expected: {er}")
            break
    raise AssertionError("\n".join(lines))


def parse_date_columns(rows: Iterable[Dict[str, Any]], cols: Sequence[str]) -> List[Dict[str, Any]]:
    """Parse ISO date strings back to ``date`` objects in the given columns.

    Fixture JSON stores dates as ISO strings; the silver kernels compare dates
    natively, so inputs must be rehydrated before calling them.
    """
    out = []
    for r in rows:
        r = dict(r)
        for c in cols:
            v = r.get(c)
            if isinstance(v, str) and v:
                r[c] = date.fromisoformat(v[:10])
            elif v == "":
                r[c] = None
        out.append(r)
    return out


# ---------------------------------------------------------------------------
# Schema helpers (accept Spark StructType or plain (name, type, nullable))
# ---------------------------------------------------------------------------


def _fields(schema: Any) -> List[Tuple[str, str, bool]]:
    if hasattr(schema, "fields"):  # Spark StructType
        return [(f.name, f.dataType.simpleString(), f.nullable) for f in schema.fields]
    return [(n, t, nu) for (n, t, nu) in schema]


def schema_diff(actual: Any, expected: Any) -> List[Tuple]:
    a = {n: (t, nu) for n, t, nu in _fields(actual)}
    e = {n: (t, nu) for n, t, nu in _fields(expected)}
    diffs: List[Tuple] = []
    for n in sorted(set(a) | set(e)):
        if n not in a:
            diffs.append((n, "missing_in_actual", None, e[n]))
        elif n not in e:
            diffs.append((n, "extra_in_actual", a[n], None))
        elif a[n] != e[n]:
            diffs.append((n, "type_or_nullable", a[n], e[n]))
    return diffs


def assert_schema_equal(actual: Any, expected: Any, label: str = "schema") -> None:
    d = schema_diff(actual, expected)
    if d:
        raise AssertionError(f"{label} diff: {d}")


# ---------------------------------------------------------------------------
# Determinism / hashing
# ---------------------------------------------------------------------------


def canonical_hash(rows: Iterable[Dict[str, Any]], key_cols: Sequence[str]) -> str:
    payload = json.dumps(
        sort_rows(rows, key_cols), sort_keys=True, separators=(",", ":"),
        default=str, ensure_ascii=False,
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def assert_hash_stable(build_fn: Callable[[], Any], runs: int = 2, label: str = "build") -> Any:
    """Call ``build_fn`` ``runs`` times; assert identical results (determinism)."""
    results = [build_fn() for _ in range(runs)]
    first = results[0]
    for i, r in enumerate(results[1:], 1):
        if r != first:
            raise AssertionError(f"{label}: run {i} differs from run 0 (non-deterministic)")
    return first


# ---------------------------------------------------------------------------
# Spark-dependent helpers (session/DF passed in; no module-level pyspark import)
# ---------------------------------------------------------------------------


def assert_frames_equal(
    spark: Any,
    df: Any,
    expected_rows: Iterable[Dict[str, Any]],
    key_cols: Sequence[str],
    *,
    table: Optional[str] = None,
    label: str = "frame",
) -> None:
    """Collect a Spark DF and assert null-safe, order-independent row equality
    against Python oracle rows. Optionally diff the DF schema vs the registered
    Delta table schema."""
    actual = [r.asDict(recursive=True) for r in df.collect()]
    if table is not None:
        assert_schema_equal(df.schema, spark.table(table).schema, label=f"{label}.schema")
    assert_rows_equal(actual, expected_rows, key_cols, label=label)


def assert_except_all_empty(spark: Any, df_a: Any, df_b: Any, *, label: str = "exceptAll") -> None:
    ab = df_a.exceptAll(df_b).count()
    ba = df_b.exceptAll(df_a).count()
    if ab or ba:
        raise AssertionError(f"{label}: a-b={ab}, b-a={ba}")


def table_snapshot(spark: Any, table: str, key_cols: Sequence[str]) -> Dict[str, Any]:
    """Baseline snapshot of a Delta table: count, schema, sorted rows, hash."""
    df = spark.table(table)
    rows = [r.asDict(recursive=True) for r in df.collect()]
    return {
        "table": table,
        "row_count": len(rows),
        "schema": _fields(df.schema),
        "rows": sort_rows(rows, key_cols),
        "sha256": canonical_hash(rows, key_cols),
    }
