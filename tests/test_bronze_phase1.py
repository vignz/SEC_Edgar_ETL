"""Phase 1 bronze-hardening tests (plan 1.1-1.4).

Offline / no Spark: the Spark-expression paths (cast pruning, parallel repack
integration into the Spark engine) are verified in the workspace via exceptAll
against the Phase 0 baseline; here we prove the pure logic and the Python-engine
behavior that the changes rely on.
"""

import json
import zipfile
from types import SimpleNamespace

import pytest

from fundamentals_etl import bronze, spark_bronze
from fundamentals_etl.config import SETTINGS
from fundamentals_etl.jobs import databricks_pipeline as dp


def _two_part(delta_name):
    prefix = SETTINGS.catalog + "."
    return delta_name[len(prefix):] if delta_name.startswith(prefix) else delta_name


@pytest.fixture(autouse=True)
def _fake_spark_schema(monkeypatch):
    """The writer/gate logic under test is schema-independent; pyspark is not
    installed locally. Stub the lazy schema builder so write_bronze/_bronze run
    offline. Real schema + row parity is verified in the workspace via exceptAll
    against the Phase 0 baseline (and test_bronze.test_schema_columns_match_rows)."""
    monkeypatch.setattr(bronze, "to_spark_schema", lambda key: ("schema", key))


# ---------------------------------------------------------------------------
# 1.2 cast-pruning predicate (pure)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("src,target,expected", [
    ("date", "date", True),
    ("timestamp", "timestamp", True),
    ("long", "long", True),
    ("integer", "integer", True),
    ("string", "string", False),   # must keep trim + empty->null
    ("double", "double", False),   # must keep isnan guard
    ("boolean", "boolean", False),
    ("long", "integer", False),
    ("date", "string", False),
    (None, "date", False),
])
def test_can_prune_cast(src, target, expected):
    assert spark_bronze._can_prune_cast(src, target) is expected


# ---------------------------------------------------------------------------
# 1.3 parallel repack
# ---------------------------------------------------------------------------


def _make_zip(path, files):
    with zipfile.ZipFile(path, "w") as zf:
        for name, data in files.items():
            zf.writestr(name, data)
    return path


def _rows(paths):
    out = []
    for p in paths:
        for line in p.read_text(encoding="utf-8").splitlines():
            if line.strip():
                out.append(json.loads(line))
    return out


def test_parallel_repack_content_equivalence(tmp_path):
    members = {f"CIK{i:010d}.json": json.dumps({"cik": i, "facts": {}}) for i in range(10)}
    members["pretty.json"] = json.dumps({"cik": 99, "facts": {}}, indent=2)  # reserialized
    members["bad_utf8.json"] = b"\xff\xfe\x00"                               # unusable
    members["bad_json.json"] = "{not valid json\n}"                          # unusable (multiline)
    zip_path = _make_zip(tmp_path / "cf.zip", members)

    # Ground truth: exactly the members _one_line_json keeps.
    expected = []
    with zipfile.ZipFile(zip_path) as zf:
        for name in zf.namelist():
            line = spark_bronze._one_line_json(zf.read(name))
            if line is not None:
                expected.append(json.loads(line))

    dest = tmp_path / "parts"
    spark_bronze.repack_zip(zip_path, dest, parts=4, max_workers=3)
    got = _rows(sorted(dest.glob("part-*.ndjson")))
    assert sorted(r["cik"] for r in got) == sorted(r["cik"] for r in expected)
    assert len(got) == len(expected) == 11  # 10 + pretty, minus 2 unusable
    assert (dest / ".repack.json").exists()


def test_parallel_repack_no_duplicates_many_members(tmp_path):
    members = {f"{i}.json": json.dumps({"cik": i}) for i in range(200)}
    zip_path = _make_zip(tmp_path / "cf.zip", members)
    dest = tmp_path / "parts"
    spark_bronze.repack_zip(zip_path, dest, parts=8, max_workers=4)
    got = _rows(sorted(dest.glob("part-*.ndjson")))
    ciks = sorted(r["cik"] for r in got)
    assert ciks == list(range(200))  # complete, no dupes


def test_parallel_repack_marker_idempotent(tmp_path):
    zip_path = _make_zip(tmp_path / "cf.zip", {"a.json": '{"cik": 1}'})
    dest = tmp_path / "parts"
    spark_bronze.repack_zip(zip_path, dest, parts=2, max_workers=2)
    (dest / "part-0000.ndjson").write_text('{"cik": 999}\n', encoding="utf-8")
    spark_bronze.repack_zip(zip_path, dest, parts=2, max_workers=2)
    assert {"cik": 999} in _rows(sorted(dest.glob("part-*.ndjson")))  # not rebuilt


def test_repack_limit_branch_still_exact(tmp_path):
    # limit counts USABLE members in archive order (sequential branch preserved).
    members = {"0.json": b"\xff", "1.json": '{"cik": 1}', "2.json": '{"cik": 2}',
               "3.json": '{"cik": 3}'}
    zip_path = _make_zip(tmp_path / "cf.zip", members)
    dest = tmp_path / "parts"
    spark_bronze.repack_zip(zip_path, dest, parts=2, limit=2)
    got = _rows(sorted(dest.glob("part-*.ndjson")))
    assert sorted(r["cik"] for r in got) == [1, 2]  # skipped unusable, took 2 usable


# ---------------------------------------------------------------------------
# 1.1 grouped single-pass writer
# ---------------------------------------------------------------------------


class _Writer:
    def __init__(self, sink, rows):
        self.sink, self.rows = sink, rows

    def mode(self, m):
        return self

    def saveAsTable(self, t):
        self.sink.append((t, list(self.rows)))


class _DF:
    def __init__(self, sink, rows):
        self.write = _Writer(sink, rows)


class _Spark:
    def __init__(self):
        self.writes = []

    def createDataFrame(self, rows, schema=None):
        return _DF(self.writes, rows)


def _submissions_zip(path):
    payload = {
        "cik": 2488, "name": "AMD", "sic": 3674, "fiscalYearEnd": "1231",
        "tickers": ["AMD"], "exchanges": ["Nasdaq"],
        "filings": {"recent": {
            "accessionNumber": ["a1", "a2"], "filingDate": ["2026-08-05", "2026-05-05"],
            "reportDate": ["2026-06-30", "2026-03-31"], "form": ["10-Q", "10-Q"],
            "primaryDocument": ["x.htm", "y.htm"], "isXBRL": [1, 1]}},
    }
    return _make_zip(path, {"CIK0000002488.json": json.dumps(payload)})


def _cf_zip(path):
    payload = {"cik": 1, "entityName": "X", "facts": {"us-gaap": {"Revenues": {"units": {
        "USD": [{"start": "2025-01-01", "end": "2025-12-31", "val": 100.0,
                 "accn": "a1", "form": "10-K", "filed": "2026-02-01"}]}}}}}
    return _make_zip(path, {"CIK0000000001.json": json.dumps(payload)})


def test_grouped_writer_matches_two_pass(tmp_path):
    zip_path = _submissions_zip(tmp_path / "submissions.zip")
    spark = _Spark()
    n = bronze.write_bronze_grouped(spark, bronze.iter_submissions(zip_path, "m1"))
    grouped = {}
    for t, rows in spark.writes:
        grouped.setdefault(_two_part(t), []).extend(rows)
    ref = {}
    for t, r in bronze.iter_submissions(zip_path, "m1"):
        ref.setdefault(t, []).append(r)
    assert grouped == ref
    assert n == sum(len(v) for v in ref.values())


def test_grouped_writer_batches_preserve_rows(tmp_path):
    zip_path = _submissions_zip(tmp_path / "submissions.zip")
    spark = _Spark()
    bronze.write_bronze_grouped(spark, bronze.iter_submissions(zip_path, "m1"), batch_size=1)
    grouped = {}
    for t, rows in spark.writes:
        grouped.setdefault(_two_part(t), []).extend(rows)
    assert len(grouped["bronze.filing"]) == 2
    assert len(grouped["bronze.submissions"]) == 1
    assert len(spark.writes) >= 3  # flushed per row


# ---------------------------------------------------------------------------
# 1.4 idempotency gate
# ---------------------------------------------------------------------------


def test_fingerprint_changes_with_params_and_stamp(tmp_path):
    p = tmp_path / "a.zip"
    p.write_bytes(b"x")
    fp = bronze.parse_fingerprint(p, source="cf", engine="python")
    assert fp == bronze.parse_fingerprint(p, source="cf", engine="python")
    assert fp != bronze.parse_fingerprint(p, source="cf", engine="spark")
    assert fp != bronze.parse_fingerprint(p, source="sub", engine="python")
    p.write_bytes(b"yy")  # size change -> new fingerprint
    assert fp != bronze.parse_fingerprint(p, source="cf", engine="python")


def test_already_parsed_mark_roundtrip(tmp_path):
    p = tmp_path / "a.zip"
    p.write_bytes(b"x")
    md = tmp_path / "markers"
    assert not bronze.already_parsed(md, p, source="cf")
    bronze.mark_parsed(md, p, 5, source="cf")
    assert bronze.already_parsed(md, p, source="cf")
    assert not bronze.already_parsed(md, p, source="sub")


def _args(raw, source="all"):
    return SimpleNamespace(dry_run=False, raw_dir=str(raw), manifest_id="m1",
                           source=source, engine="python", shard=None, years=6)


def test_bronze_submissions_single_pass(tmp_path, monkeypatch):
    raw = tmp_path / "raw"
    raw.mkdir()
    _submissions_zip(raw / "submissions.zip")
    calls = {"n": 0}
    orig = bronze.iter_submissions

    def counting(*a, **k):
        calls["n"] += 1
        return orig(*a, **k)

    monkeypatch.setattr(bronze, "iter_submissions", counting)
    spark = _Spark()
    dp._bronze(_args(raw, source="submissions"), spark, None)
    assert calls["n"] == 1  # parsed once, not twice (H5)


def test_bronze_second_run_writes_zero(tmp_path):
    raw = tmp_path / "raw"
    raw.mkdir()
    _cf_zip(raw / "companyfacts.zip")
    _submissions_zip(raw / "submissions.zip")
    spark = _Spark()
    args = _args(raw)
    first = dp._bronze(args, spark, None)
    assert first > 0
    n_writes = len(spark.writes)
    second = dp._bronze(args, spark, None)
    assert second == 0
    assert len(spark.writes) == n_writes  # no new writes on rerun (B2)


def test_bronze_gate_ignores_rolling_window(tmp_path):
    # Append-only idempotency: a shifted --years window must NOT re-parse an
    # unchanged archive (that would duplicate the overlap).
    raw = tmp_path / "raw"
    raw.mkdir()
    _cf_zip(raw / "companyfacts.zip")
    spark = _Spark()
    assert dp._bronze(_args(raw, source="companyfacts"), spark, None) > 0
    n = len(spark.writes)
    args10 = _args(raw, source="companyfacts")
    args10.years = 10
    assert dp._bronze(args10, spark, None) == 0
    assert len(spark.writes) == n


def test_bronze_reparses_when_archive_changes(tmp_path):
    raw = tmp_path / "raw"
    raw.mkdir()
    cf = raw / "companyfacts.zip"
    _cf_zip(cf)
    spark = _Spark()
    args = _args(raw, source="companyfacts")
    assert dp._bronze(args, spark, None) > 0
    # Change the archive (new version) -> gate must re-parse.
    _cf_zip(cf)  # rewrite changes mtime/size
    import os
    st = cf.stat()
    os.utime(cf, ns=(st.st_atime_ns, st.st_mtime_ns + 1_000_000))
    assert dp._bronze(args, spark, None) > 0
