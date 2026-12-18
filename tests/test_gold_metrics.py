"""Gold metrics Phase A: kernel parity and engine dispatch.

The Spark read/join/shuffle is exercised in the workspace; these tests pin the
per-group logic: rows are sorted into canonical order, the frozen kernels are
called unchanged, and the combined Arrow frame keeps every declared column.
"""

import json
from types import SimpleNamespace

from fundamentals_etl import gold, gold_metrics_spark as gms
from fundamentals_etl.jobs import databricks_pipeline as dp
from fundamentals_etl.schemas import resolve_schema


def _rec(period, metric, value, *, fiscal_year=None, ticker="TST", cik=1):
    return {
        "cik": cik,
        "ticker": ticker,
        "period_end": period,
        "metric": metric,
        "value": value,
        "fiscal_year": fiscal_year or int(period[:4]),
        "form": "10-K" if period.endswith("12-31") else "10-Q",
        "filed_date": "2026-02-15",
        "accession_number": f"a-{period}-{metric}",
    }


RECS = [
    _rec("2025-12-31", "revenue", 100.0, fiscal_year=2025),
    _rec("2025-12-31", "net_income", 10.0, fiscal_year=2025),
    _rec("2025-12-31", "custom_metric", 7.0, fiscal_year=2025),
    _rec("2024-12-31", "revenue", 90.0, fiscal_year=2024),
    _rec("2024-12-31", "net_income", 9.0, fiscal_year=2024),
]

ANNUAL = resolve_schema("gold.metrics_annual")
LATEST = resolve_schema("gold.metrics_latest_quarter")
ANNUAL_COLS = [c.name for c in ANNUAL]
ANNUAL_DTYPES = {c.name: c.dtype for c in ANNUAL}
LATEST_COLS = [f"q_{c.name}" for c in LATEST]
LATEST_DTYPES = {f"q_{c.name}": c.dtype for c in LATEST}


def test_kernel_rows_matches_direct_kernel_calls():
    annual, latest = gms.kernel_rows(RECS)
    ordered = gms._sorted(RECS)
    assert annual == gold.metrics_annual_rows(1, "TST", ordered)
    assert latest == gold.metrics_latest_quarter_row(1, "TST", ordered)


def test_annual_rows_keep_all_inventory_columns_and_skip_non_inventory():
    annual, _ = gms.kernel_rows(RECS)
    assert len(annual) == 2
    assert set(gold.GOLD_METRIC_COLUMNS).issubset(annual[0])
    assert "custom_metric" not in annual[0]
    assert annual[0]["period_end"] == "2024-12-31"
    assert annual[1]["period_end"] == "2025-12-31"
    assert annual[1]["revenue"] == 100.0
    assert annual[1]["ticker"] == "TST" and annual[1]["cik"] == 1


def test_latest_quarter_includes_non_inventory_metrics():
    _, latest = gms.kernel_rows(RECS)
    assert latest["period_end"] == "2025-12-31"
    values = json.loads(latest["values_json"])
    assert values == {"custom_metric": 7.0, "net_income": 10.0, "revenue": 100.0}


def test_latest_json_is_independent_of_input_order():
    forward = gms.kernel_rows(RECS)[1]["values_json"]
    backward = gms.kernel_rows(list(reversed(RECS)))[1]["values_json"]
    assert forward == backward


def test_missing_ticker_falls_back_to_cik_string():
    rows = [_rec("2025-12-31", "revenue", 1.0, ticker=None)]
    annual, latest = gms.kernel_rows(rows)
    assert annual[0]["ticker"] == "1"
    assert latest["ticker"] == "1"


def test_group_frame_has_annual_and_prefixed_latest_rows():
    pdf = gms.group_frame(RECS, ANNUAL_COLS, ANNUAL_DTYPES,
                          LATEST_COLS, LATEST_DTYPES)
    assert list(pdf.columns) == ANNUAL_COLS + LATEST_COLS + ["_kind"]
    kinds = [str(v) for v in pdf["_kind"].tolist()]
    assert kinds.count("annual") == 2
    assert kinds.count("latest") == 1
    latest_row = pdf[[str(v) == "latest" for v in kinds]].iloc[0]
    assert str(latest_row["q_period_end"])[:10] == "2025-12-31"
    assert latest_row["q_ticker"] == "TST"


def test_group_frame_empty_batch():
    pdf = gms.group_frame([], ANNUAL_COLS, ANNUAL_DTYPES,
                          LATEST_COLS, LATEST_DTYPES)
    assert len(pdf) == 0
    assert list(pdf.columns) == ANNUAL_COLS + LATEST_COLS + ["_kind"]


def test_gold_dispatch_uses_spark_engine(monkeypatch):
    seen = {}

    def fake_run(spark, silver, gold_schema, cutoff=None, limit=None,
                 write_df=None):
        seen.update(silver=silver, gold=gold_schema, cutoff=cutoff,
                    limit=limit, write_df=write_df)
        return 9

    monkeypatch.setattr(gms, "run", fake_run)
    args = SimpleNamespace(dry_run=False, limit=3, years=6)
    assert dp._gold(args, object(), None) == 9
    assert seen["silver"] == dp.SETTINGS.silver
    assert seen["gold"] == dp.SETTINGS.gold
    assert seen["cutoff"] == dp._cutoff(args)
    assert seen["limit"] == 3
    assert seen["write_df"] is dp._write_df


def test_gold_dispatch_dry_run_does_not_touch_spark():
    args = SimpleNamespace(dry_run=True, limit=None, years=6)
    assert dp._gold(args, None, None) == 0