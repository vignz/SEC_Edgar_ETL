import json

from fundamentals_etl.jobs.databricks_pipeline import main


def test_dry_run_all_stages(tmp_path, monkeypatch):
    path = tmp_path / "ops.json"
    monkeypatch.setenv("OPS_JSON_PATH", str(path))
    code = main(["--stage", "all", "--dry-run", "--run-id", "test-run"])
    assert code == 0
    data = json.loads(path.read_text(encoding="utf-8"))
    assert len(data) == 15
    assert {r["task"] for r in data} == {
        "ingest", "bronze", "silver_facts", "dim_company", "canonical",
        "notes", "governance", "cusip_map", "holding_13f", "gold",
        "gold_summaries", "builder_inputs", "peer_baseline", "build",
        "publish",
    }
    assert all(r["status"] == "success" for r in data)


def test_dry_run_single_stage(tmp_path, monkeypatch):
    path = tmp_path / "ops.json"
    monkeypatch.setenv("OPS_JSON_PATH", str(path))
    assert main(["--stage", "bronze", "--dry-run", "--run-id", "r2"]) == 0
    data = json.loads(path.read_text(encoding="utf-8"))
    assert len(data) == 1
    assert data[0]["task"] == "bronze"