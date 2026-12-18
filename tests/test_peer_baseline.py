"""Peer-baseline grouping and percentile helpers."""

import json
from datetime import date

import pytest

from fundamentals_etl import gold, peer_baseline_spark
from fundamentals_etl.schemas import resolve_schema


def test_sic_group():
    assert peer_baseline_spark.sic_group(3674) == "36"
    assert peer_baseline_spark.sic_group("3674") == "36"
    assert peer_baseline_spark.sic_group(None) == "unknown"
    assert peer_baseline_spark.sic_group("bad") == "unknown"


def test_peer_baseline_rows_percentiles():
    snaps = [
        gold.TickerSnapshot("A", "2025-12-31", {},
                            [("Net Margin", 0.1, "percent")], False, 100.0),
        gold.TickerSnapshot("B", "2025-12-31", {},
                            [("Net Margin", 0.2, "percent")], False, 200.0),
    ]
    rows = gold.peer_baseline_rows(snaps, "36", date(2026, 3, 1))
    row = next(r for r in rows if r["metric"] == "Net Margin")
    assert row["sic_group"] == "36"
    assert row["n"] == 2
    assert row["p50"] == pytest.approx(0.15)
    assert row["version"] == "v1"


PEER_COLS = [c.name for c in resolve_schema("gold.peer_baseline")]
PEER_DTYPES = {c.name: c.dtype for c in resolve_schema("gold.peer_baseline")}


def _snap_rec(ticker, sic, value, revenue=100.0):
    return {
        "ticker": ticker,
        "sic_group": sic,
        "period_end": "2025-12-31",
        "headline_json": "{}",
        "ratios_json": json.dumps([["Net Margin", value, "percent"]]),
        "equity_depressed": False,
        "revenue": revenue,
    }


def test_peer_baseline_group_matches_kernel_quantiles():
    recs = [_snap_rec("A", "36", 0.1, 100.0),
            _snap_rec("B", "36", 0.2, 200.0)]
    pdf = peer_baseline_spark.build_peer_baseline_group(
        recs, PEER_COLS, PEER_DTYPES, date(2026, 3, 1))
    assert list(pdf.columns) == PEER_COLS
    assert len(pdf) == 1
    row = pdf.iloc[0]
    assert row["sic_group"] == "36"
    assert row["metric"] == "Net Margin"
    assert int(row["n"]) == 2
    assert float(row["p50"]) == pytest.approx(0.15)
    assert str(row["version"]) == "v1"


def test_peer_baseline_group_normalizes_null_sic():
    recs = [_snap_rec("A", None, 0.1)]
    pdf = peer_baseline_spark.build_peer_baseline_group(
        recs, PEER_COLS, PEER_DTYPES, date(2026, 3, 1))
    assert str(pdf.iloc[0]["sic_group"]) == "unknown"


def test_peer_baseline_group_empty_is_typed_empty():
    pdf = peer_baseline_spark.build_peer_baseline_group(
        [], PEER_COLS, PEER_DTYPES, date(2026, 3, 1))
    assert len(pdf) == 0
    assert list(pdf.columns) == PEER_COLS