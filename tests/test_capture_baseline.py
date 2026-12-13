"""Offline tests for the baseline capture tool (plan 0.4)."""

import json

from scripts.capture_baseline import TABLE_KEYS, capture_kernels


def test_table_keys_cover_pipeline_outputs():
    for t in ("silver.fact_history", "silver.fact_current", "silver.period_index",
              "silver.canonical_metric", "gold.metrics_annual"):
        assert t in TABLE_KEYS and TABLE_KEYS[t]


def test_kernel_baseline_is_deterministic(tmp_path):
    a = tmp_path / "a"
    b = tmp_path / "b"
    capture_kernels(a, case_limit=4)
    capture_kernels(b, case_limit=4)
    sa = json.loads((a / "silver_summary.json").read_text())
    sb = json.loads((b / "silver_summary.json").read_text())
    assert sa == sb
    ca = json.loads((a / "canonical_baseline.json").read_text())
    cb = json.loads((b / "canonical_baseline.json").read_text())
    assert [x["sha256"] for x in ca] == [x["sha256"] for x in cb]
    assert all(x["row_count"] > 0 for x in ca)
