import json
from pathlib import Path

from fundamentals_etl import ops


class _FakeWriter:
    def __init__(self, sink):
        self.sink = sink

    def mode(self, value):
        return self

    def saveAsTable(self, table):
        self.sink.append(table)


class _FakeSpark:
    def __init__(self):
        self.sql_calls = []
        self.tables = []

    def sql(self, statement):
        self.sql_calls.append(statement)

    def createDataFrame(self, rows):
        return _FakeDF(self.tables, rows)


class _FakeDF:
    def __init__(self, sink, rows):
        self.sink = sink
        self.rows = rows
        self.write = _FakeWriter(sink)


def test_ensure_ops_tables_and_stage_logging():
    spark = _FakeSpark()
    ops.ensure_ops_tables(spark)
    assert len(spark.sql_calls) == 3

    with ops.stage(run_id="r1", job="etl", task="ingest", spark=spark) as result:
        result.rows_in = 2
        result.rows_out = 3

    assert any(t.endswith("ops.run_log") for t in spark.tables)


def test_manifest_json_fallback(tmp_path, monkeypatch):
    path = tmp_path / "manifest.json"
    monkeypatch.setenv("OPS_MANIFEST_PATH", str(path))
    n = ops.write_manifest([
        {"manifest_id": "m1", "file_name": "x.zip", "source": "zip"},
    ])
    assert n == 1
    data = json.loads(path.read_text())
    assert data[0]["manifest_id"] == "m1"


def test_run_log_json_fallback(tmp_path, monkeypatch):
    path = tmp_path / "ops.json"
    monkeypatch.setenv("OPS_JSON_PATH", str(path))
    with ops.stage(run_id="r1", job="etl", task="bronze") as result:
        result.rows_out = 10
    data = json.loads(path.read_text())
    assert data[0]["table"].endswith("ops.run_log")
    assert data[0]["rows_out"] == 10