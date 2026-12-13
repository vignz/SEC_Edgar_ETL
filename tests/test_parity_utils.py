"""Offline tests for the Phase 0 parity toolkit (plan 0.5).

Spark-dependent helpers are exercised with minimal fakes so the suite stays
network-free and Spark-free (SPEC 0.3).
"""

from datetime import date, datetime

import pytest

from parity_utils import (
    assert_hash_stable,
    assert_rows_equal,
    assert_schema_equal,
    canonical_hash,
    normalize_row,
    parse_date_columns,
    schema_diff,
    sort_rows,
    assert_frames_equal,
    assert_except_all_empty,
    table_snapshot,
)


def test_normalize_dates_and_containers():
    row = {"d": date(2026, 9, 3), "ts": datetime(2026, 9, 3, 12, 0), "t": (1, 2), "n": None}
    n = normalize_row(row)
    assert n["d"] == "2026-09-03"
    assert n["ts"] == "2026-09-03T12:00:00"
    assert n["t"] == [1, 2]
    assert n["n"] is None


def test_sort_rows_null_safe_and_deterministic():
    rows = [
        {"cik": 1, "tag": "b", "filed": None, "val": 2.0},
        {"cik": 1, "tag": "a", "filed": date(2026, 1, 1), "val": 1.0},
        {"cik": 1, "tag": "a", "filed": None, "val": 3.0},
    ]
    s = sort_rows(rows, ["cik", "tag", "filed"])
    # null filed sorts first ("" sentinel); ties broken by full-row JSON
    assert s[0]["tag"] == "a" and s[0]["filed"] is None
    assert s[1]["tag"] == "a" and s[1]["filed"] == "2026-01-01"
    assert s[2]["tag"] == "b"
    assert sort_rows(reversed(rows), ["cik", "tag", "filed"]) == s


def test_assert_rows_equal_order_independent():
    a = [{"cik": 1, "v": 1.0}, {"cik": 2, "v": 2.0}]
    b = [{"cik": 2, "v": 2.0}, {"cik": 1, "v": 1.0}]
    assert_rows_equal(a, b, ["cik"])


def test_assert_rows_equal_detects_diff():
    with pytest.raises(AssertionError, match="mismatch"):
        assert_rows_equal([{"cik": 1, "v": 1.0}], [{"cik": 1, "v": 9.0}], ["cik"])


def test_parse_date_columns():
    rows = [{"end_date": "2026-09-03", "filed": "", "start_date": None}]
    p = parse_date_columns(rows, ["end_date", "filed", "start_date"])[0]
    assert p["end_date"] == date(2026, 9, 3)
    assert p["filed"] is None
    assert p["start_date"] is None


def test_schema_diff_and_assert():
    actual = [("cik", "bigint", True), ("val", "double", True)]
    expected = [("cik", "bigint", True), ("val", "double", True)]
    assert schema_diff(actual, expected) == []
    assert_schema_equal(actual, expected)
    bad = [("cik", "bigint", True), ("val", "string", True)]
    d = schema_diff(bad, expected)
    assert d and d[0][0] == "val"
    with pytest.raises(AssertionError):
        assert_schema_equal(bad, expected)


def test_canonical_hash_stable_across_order():
    a = [{"cik": 1, "v": 1.0}, {"cik": 2, "v": 2.0}]
    b = list(reversed(a))
    assert canonical_hash(a, ["cik"]) == canonical_hash(b, ["cik"])


def test_assert_hash_stable():
    assert_hash_stable(lambda: {"x": 1})
    counter = {"n": 0}

    def nondet():
        counter["n"] += 1
        return {"x": counter["n"]}

    with pytest.raises(AssertionError, match="non-deterministic"):
        assert_hash_stable(nondet)


# ---- minimal Spark fakes (no pyspark installed locally) ----


class _FakeRow:
    def __init__(self, d):
        self._d = d

    def asDict(self, recursive=True):
        return dict(self._d)


class _FakeDF:
    def __init__(self, rows, schema=None, except_count=0):
        self._rows = rows
        self.schema = schema or [("cik", "bigint", True), ("v", "double", True)]
        self._except_count = except_count

    def collect(self):
        return [_FakeRow(r) for r in self._rows]

    def exceptAll(self, other):
        return _FakeDF([], self.schema, self._except_count)

    def count(self):
        return self._except_count


class _FakeSpark:
    def __init__(self, df):
        self._df = df

    def table(self, name):
        return self._df


def test_assert_frames_equal_with_fake_spark():
    df = _FakeDF([{"cik": 1, "v": 1.0}])
    spark = _FakeSpark(df)
    assert_frames_equal(spark, df, [{"cik": 1, "v": 1.0}], ["cik"], table="t")
    with pytest.raises(AssertionError):
        assert_frames_equal(spark, df, [{"cik": 1, "v": 2.0}], ["cik"])


def test_assert_except_all_empty_fake():
    df = _FakeDF([])
    assert_except_all_empty(None, df, df)
    bad = _FakeDF([], except_count=1)
    with pytest.raises(AssertionError):
        assert_except_all_empty(None, bad, df)


def test_table_snapshot_fake():
    df = _FakeDF([{"cik": 2, "v": 2.0}, {"cik": 1, "v": 1.0}])
    snap = table_snapshot(_FakeSpark(df), "sec.silver.x", ["cik"])
    assert snap["row_count"] == 2
    assert snap["rows"][0]["cik"] == 1
    assert len(snap["sha256"]) == 64
