"""Phase 2 write-path tests (plan H3 / M10 / B4).

Offline / no Spark: schema resolution, buffered writing, and run-log batching
are proven here with fakes. _write_df's cast-by-name and the native single-commit
overwrite are exercised in the workspace (Phases 3-6) against the baseline.
"""

import json
from types import SimpleNamespace

import pytest

import fundamentals_etl.schemas as schemas
from fundamentals_etl import ops
from fundamentals_etl.jobs import databricks_pipeline as dp


# ---------------------------------------------------------------------------
# B4: explicit silver/gold registry, never infer from data
# ---------------------------------------------------------------------------


def test_silver_gold_registry_present():
    for t in ("silver.fact_history", "silver.fact_current", "silver.period_index",
              "silver.canonical_metric", "silver.filing_notes", "silver.insider_txn",
              "gold.metrics_latest_quarter", "gold.fundamentals_doc"):
        assert t in schemas.ALL_SCHEMAS


def test_canonical_metric_registry_types():
    cols = {c.name: c.dtype for c in schemas.resolve_schema("silver.canonical_metric")}
    assert cols["cik"] == "bigint"
    assert cols["fiscal_year"] == "int"          # not bigint (the old inference drift)
    assert cols["attempted_tags"] == "array<string>"
    assert cols["metric_period_end"] == "date"


def test_metrics_annual_from_inventory_not_retyped():
    cols = schemas.resolve_schema("gold.metrics_annual")
    assert len(cols) == 7 + 126
    assert [c.name for c in cols[:7]] == [
        "ticker", "cik", "fy_label", "period_end", "form", "filed", "accession"]
    assert all(c.dtype == "double" for c in cols[7:])


def test_unknown_schema_raises():
    with pytest.raises(KeyError):
        schemas.resolve_schema("silver.nope")


def test_table_schema_prefers_registered_delta():
    schema = object()
    spark = SimpleNamespace(table=lambda name: SimpleNamespace(schema=schema))
    assert dp._table_schema(spark, "sec.silver.fact_current") is schema


def test_table_schema_falls_back_to_registry(monkeypatch):
    monkeypatch.setattr(schemas, "to_spark_schema", lambda key: ("schema", key))

    def missing(name):
        raise KeyError(name)

    spark = SimpleNamespace(table=missing)
    assert dp._table_schema(spark, "sec.silver.fact_current") == ("schema", "silver.fact_current")


def test_table_schema_unknown_raises_not_infers():
    def missing(name):
        raise KeyError(name)

    spark = SimpleNamespace(table=missing)
    with pytest.raises(RuntimeError, match="apply ddl/"):
        dp._table_schema(spark, "sec.silver.nope")


# ---------------------------------------------------------------------------
# H3: buffered stage writer reduces commits, preserves rows + append mode
# ---------------------------------------------------------------------------


class _Writer:
    def __init__(self, sink, rows):
        self.sink, self.rows, self.m = sink, rows, None

    def mode(self, m):
        self.m = m
        return self

    def saveAsTable(self, t):
        self.sink.append((t, list(self.rows), self.m))


class _DF:
    def __init__(self, sink, rows):
        self.write = _Writer(sink, rows)


class _Spark:
    def __init__(self):
        self.writes = []

    def createDataFrame(self, rows, schema=None):
        return _DF(self.writes, rows)


@pytest.fixture
def stub_schema(monkeypatch):
    monkeypatch.setattr(dp, "_table_schema", lambda spark, table: ("schema", table))


def test_write_rows_single_commit(stub_schema):
    spark = _Spark()
    n = dp._write_rows(spark, "sec.silver.fact_current", [{"cik": 1}, {"cik": 2}])
    assert n == 2
    assert len(spark.writes) == 1
    t, rows, m = spark.writes[0]
    assert t == "sec.silver.fact_current" and rows == [{"cik": 1}, {"cik": 2}] and m == "append"
    assert dp._write_rows(spark, "sec.silver.fact_current", []) == 0
    assert len(spark.writes) == 1  # empty -> no commit


def test_stage_writer_buffers_then_flushes(stub_schema):
    spark = _Spark()
    w = dp._StageWriter(spark, flush_rows=3)
    w.add("t", [{"cik": 1}])
    w.add("t", [{"cik": 2}])
    assert spark.writes == []           # buffered, no commit yet
    w.add("t", [{"cik": 3}])            # threshold reached
    assert len(spark.writes) == 1
    w.add("t", [{"cik": 4}])
    assert w.close() == 4
    assert len(spark.writes) == 2       # threshold flush + close flush
    rows = [r for _, rs, _ in spark.writes for r in rs]
    assert [r["cik"] for r in rows] == [1, 2, 3, 4]
    assert all(m == "append" for _, _, m in spark.writes)


def test_stage_writer_one_commit_per_table(stub_schema):
    # Simulate per-CIK adds: 10 keys -> ONE commit (was 10 commits before H3).
    spark = _Spark()
    w = dp._StageWriter(spark)
    for cik in range(10):
        w.add("sec.silver.fact_current", [{"cik": cik}])
        w.add("sec.silver.period_index", [{"cik": cik}])
    assert spark.writes == []
    assert w.close() == 20
    assert len(spark.writes) == 2       # one per table, not 20
    by_table = {}
    for t, rs, _ in spark.writes:
        by_table.setdefault(t, []).extend(rs)
    assert len(by_table["sec.silver.fact_current"]) == 10
    assert len(by_table["sec.silver.period_index"]) == 10


# ---------------------------------------------------------------------------
# M10: run-log batching
# ---------------------------------------------------------------------------


def test_runlog_batches_to_one_spark_commit(monkeypatch):
    monkeypatch.setattr(ops, "_run_log_schema", lambda: ("schema",))
    spark = _Spark()
    rl = ops.RunLog()
    rl.add({"run_id": "r", "task": "a", "rows_out": 1})
    rl.add({"run_id": "r", "task": "b", "rows_out": 2})
    assert rl.flush(spark) == 2
    assert len(spark.writes) == 1       # one commit for the whole run
    t, rows, m = spark.writes[0]
    assert t.endswith("ops.run_log") and len(rows) == 2 and m == "append"
    assert rl.rows == []                # buffer drained


def test_runlog_json_one_write(tmp_path, monkeypatch):
    monkeypatch.setenv("OPS_JSON_PATH", str(tmp_path / "ops.json"))
    rl = ops.RunLog()
    rl.add({"run_id": "r", "task": "a", "rows_out": 1})
    rl.add({"run_id": "r", "task": "b", "rows_out": 2})
    assert rl.flush(None) == 2
    data = json.loads((tmp_path / "ops.json").read_text())
    assert len(data) == 2
    assert {r["task"] for r in data} == {"a", "b"}


def test_stage_buffers_with_runlog(tmp_path, monkeypatch):
    monkeypatch.setenv("OPS_JSON_PATH", str(tmp_path / "ops.json"))
    rl = ops.RunLog()
    with ops.stage(run_id="r", job="j", task="t", spark=None, run_log=rl) as res:
        res.rows_out = 5
    assert not (tmp_path / "ops.json").exists()   # buffered, not yet written
    assert len(rl.rows) == 1
    rl.flush(None)
    data = json.loads((tmp_path / "ops.json").read_text())
    assert len(data) == 1 and data[0]["rows_out"] == 5


def test_stage_without_runlog_writes_immediately(tmp_path, monkeypatch):
    # Backward compatibility: existing immediate behavior unchanged.
    monkeypatch.setenv("OPS_JSON_PATH", str(tmp_path / "ops.json"))
    with ops.stage(run_id="r", job="j", task="t", spark=None) as res:
        res.rows_out = 7
    data = json.loads((tmp_path / "ops.json").read_text())
    assert len(data) == 1 and data[0]["rows_out"] == 7
