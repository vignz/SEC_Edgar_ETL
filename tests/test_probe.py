from fundamentals_etl.jobs.probe_env import check_local


def test_local_reference_is_importable():
    result = check_local()
    assert result["imports_ok"] is True
    assert result["reference_version"] == "dae6e88"
    assert result["tag_chains"] == 74
    assert result["statement_fields"] == 73
    assert result["min_13f_managers"] == 20
    assert "golden_report.json" in result["golden_files"]
    assert "golden_series.json" in result["golden_files"]