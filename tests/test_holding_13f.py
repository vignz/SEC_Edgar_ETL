"""Parity guards for the 13F silver batch builder.

``build_holding_group`` is the Arrow/UDF half of holding_13f_spark; the Spark
run() is a thin read/join/groupBy wrapper. These tests pin the rules delegated
to the frozen ``governance.holding_rows`` kernel plus the filing-date carry.
"""

from datetime import date

import pandas as pd
import pytest

from fundamentals_etl import holding_13f_spark
from fundamentals_etl.schemas import resolve_schema

COLS = [c.name for c in resolve_schema("silver.holding_13f")]
DTYPES = {c.name: c.dtype for c in resolve_schema("silver.holding_13f")}
AS_OF = date(2026, 3, 1)


def _rows(period="2025-12-31", filed="2026-02-14", value=15000.0,
          put_call=None, form="13F-HR", accession="A1"):
    return [
        {"_kind": "sub", "_key": 1, "sub_accession": accession,
         "sub_submission_type": form, "sub_manager_cik": 1,
         "sub_period_of_report": period, "sub_filing_date": filed},
        {"_kind": "cov", "_key": 1, "cov_accession": accession,
         "cov_filing_manager_name": "Manager X"},
        {"_kind": "info", "_key": 1, "info_accession": accession,
         "info_cusip": "037833100", "info_title_of_class": "COM",
         "info_sshprnamt": 100.0, "info_value": value,
         "info_put_call": put_call, "info_period": period,
         "info_filed": filed},
    ]


def _pdf(recs):
    return pd.DataFrame(recs)


def _one(recs, as_of=AS_OF):
    out = holding_13f_spark.build_holding_group(_pdf(recs), COLS, DTYPES, as_of)
    assert len(out) == 1
    return out.iloc[0]


def test_dollars_scale_and_filing_date():
    row = _one(_rows())
    assert row["manager_cik"] == "1"
    assert row["manager_name"] == "Manager X"
    assert row["cusip"] == "037833100"
    assert float(row["shares"]) == 100.0
    assert float(row["value_usd"]) == 15000.0
    assert row["value_scale"] == "dollars"
    assert str(row["filing_date"])[:10] == "2026-02-14"
    assert bool(row["is_provisional"]) is False   # 60 days >= 45


def test_thousands_scale_before_2023():
    row = _one(_rows(period="2022-12-31", filed="2023-02-14", value=15.0))
    assert float(row["value_usd"]) == 15000.0
    assert row["value_scale"] == "thousands"


def test_provisional_within_45_days():
    row = _one(_rows(period="2026-02-01", filed="2026-02-20"))
    assert bool(row["is_provisional"]) is True    # 28 days < 45


def test_excludes_13f_nt_and_option_rows():
    assert len(holding_13f_spark.build_holding_group(
        _pdf(_rows(form="13F-NT")), COLS, DTYPES, AS_OF)) == 0
    assert len(holding_13f_spark.build_holding_group(
        _pdf(_rows(put_call="Call")), COLS, DTYPES, AS_OF)) == 0


def test_same_cusip_rows_collapse_like_kernel():
    # normalize_13f_dataframe sorts by filing_date and drops duplicates on
    # (manager_cik, report_period, cusip) *before* its groupBy, so duplicate
    # same-CUSIP rows keep the first one. Mirror the reference exactly.
    second = {"_kind": "info", "_key": 1, "info_accession": "A1",
              "info_cusip": "037833100", "info_title_of_class": "COM CL B",
              "info_sshprnamt": 50.0, "info_value": 5000.0,
              "info_put_call": None, "info_period": "2025-12-31",
              "info_filed": "2026-02-14"}
    row = _one(_rows() + [second])
    assert float(row["shares"]) == 100.0
    assert float(row["value_usd"]) == 15000.0


def test_latest_amendment_wins_and_filing_date_follows():
    recs = _rows(accession="A1", filed="2026-02-14", value=100.0)
    recs += _rows(accession="A2", filed="2026-02-20", value=200.0)
    row = _one(recs)
    assert float(row["value_usd"]) == 200.0
    assert str(row["filing_date"])[:10] == "2026-02-20"


def test_missing_info_accession_fails_loudly_instead_of_zero_rows():
    # Regression: the Spark projection once selected info_* columns without
    # info_accession, so every row was skipped and silver.holding_13f stayed
    # empty while the task reported SUCCESS.
    recs = _rows()
    recs[2].pop("info_accession")
    with pytest.raises(ValueError, match="no accession"):
        holding_13f_spark.build_holding_group(
            _pdf(recs), COLS, DTYPES, AS_OF)