import json
from pathlib import Path

import pytest

from fundamentals_etl.parity import (
    compare_corpus,
    diff_documents,
    document_source,
    load_documents,
    resolve_document,
    shadow_compare,
    write_report,
)


def test_exact_documents_have_no_diffs():
    doc = {"a": 1, "b": [1, 2], "c": {"d": None}}
    assert diff_documents(doc, doc) == []


def test_nested_and_type_diffs():
    expected = {"a": {"b": 1}, "l": [1, 2], "x": "s"}
    actual = {"a": {"b": 2}, "l": [1], "x": 3}
    diffs = diff_documents(expected, actual)
    paths = {d["path"] for d in diffs}
    assert "$.a.b" in paths
    assert "$.l" in paths
    assert "$.x" in paths


def test_tolerance_mode():
    assert diff_documents({"x": 100.0}, {"x": 100.4}, tolerance=0.0)
    assert not diff_documents({"x": 100.0}, {"x": 100.4}, tolerance=0.005)


def test_corpus_allowlist_classification():
    expected = {"A": {"x": 1, "filed_dates": ["2025-01-01"]}}
    actual = {"A": {"x": 1, "filed_dates": ["2026-01-01"]}}
    result = compare_corpus(expected, actual)
    assert result.unexplained == 1

    result = compare_corpus(expected, actual, allowlist=[r"^\$\.filed_dates"])
    assert result.unexplained == 0
    assert result.declared == 1


def test_shadow_compare_reports_errors_and_diffs():
    def pre(t):
        return {"ticker": t, "x": 1}

    def live(t):
        if t == "BAD":
            raise RuntimeError("live failed")
        return {"ticker": t, "x": 2}

    result = shadow_compare(pre, live, ["A", "BAD"])
    assert "A" in result.diffs or result.unexplained
    assert result.unexplained >= 1
    assert "_errors" in result.diffs


def test_source_policy_and_resolution(monkeypatch):
    monkeypatch.setenv("FUNDAMENTALS_SOURCE", "live")
    assert document_source() == "live"
    assert resolve_document(
        "A", precomputed=lambda t: {"x": 1}, live=lambda t: {"x": 2}
    ) == {"x": 2}

    monkeypatch.setenv("FUNDAMENTALS_SOURCE", "precomputed")
    assert resolve_document(
        "A", precomputed=lambda t: {"x": 1}, live=lambda t: {"x": 2}
    ) == {"x": 1}
    assert resolve_document(
        "A", precomputed=lambda t: None, live=lambda t: {"x": 2}
    ) == {"x": 2}

    captured = []
    monkeypatch.setenv("FUNDAMENTALS_SOURCE", "shadow")
    doc = resolve_document(
        "A",
        precomputed=lambda t: {"ticker": t, "x": 1},
        live=lambda t: {"ticker": t, "x": 2},
        on_shadow=lambda t, r: captured.append((t, r)),
    )
    assert doc["x"] == 1
    assert captured and captured[0][0] == "A"

    with pytest.raises(ValueError):
        document_source("nonsense")


def test_load_documents_and_write_report(tmp_path):
    docs = tmp_path / "docs"
    docs.mkdir()
    (docs / "A.json").write_text(json.dumps({"ticker": "A", "x": 1}))
    (docs / "B.json").write_text(json.dumps({"ticker": "B", "x": 2}))
    loaded = load_documents(docs)
    assert set(loaded) == {"A", "B"}

    result = compare_corpus(loaded, loaded)
    out = tmp_path / "report.json"
    write_report(result, out)
    report = json.loads(out.read_text())
    assert report["exact"] == 2
    assert report["unexplained"] == 0