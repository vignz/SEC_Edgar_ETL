"""Gold document assembly tests (no Spark)."""

import json
from datetime import date, datetime

from fundamentals_etl import build_stage, builder_inputs, gold

AS_OF = date(2026, 3, 1)
BUILT = datetime(2026, 3, 2, 6, 0, 0)
SIC = 3674
METRICS = {
    "revenue": 200.0, "net_income": 20.0, "operating_income": 30.0,
    "gross_profit": 80.0, "total_assets": 1000.0,
    "stockholders_equity": 500.0, "diluted_shares": 100.0,
    "operating_cash_flow": 25.0, "capital_expenditures": 5.0,
    "free_cash_flow": 20.0, "ebitda": 35.0, "total_liabilities": 500.0,
    "current_assets": 200.0, "current_liabilities": 100.0,
    "cash_and_equivalents": 50.0, "total_debt": 100.0, "net_debt": 50.0,
    "book_value_per_share": 5.0,
}


def _base_recs():
    recs = [{
        "_kind": "dim", "cik": 1, "ticker": "TEST",
        "d_name": "Test Inc.", "d_sic": SIC, "d_sic_description": "Test SIC",
        "d_industry": "Technology", "d_public_float": 1e9,
        "d_description": "Test company", "d_website": "example.test",
        "d_exchange": "Nasdaq", "d_fye": "1231", "d_currency": "USD",
        "d_is_fpi": False, "d_cover_shares": 1000,
        "d_cover_source": "dei", "d_adr_ratio": None,
    }]
    for year, end in ((2025, "2025-12-31"), (2024, "2024-12-31")):
        for name, value in METRICS.items():
            recs.append({
                "_kind": "metric", "cik": 1, "ticker": "TEST",
                "m_period_end": end, "m_metric": name,
                "m_value": value if year == 2025 else value * 0.9,
                "m_unit": "shares" if name == "diluted_shares" else "USD",
                "m_metric_period_end": end, "m_fiscal_year": year,
                "m_fiscal_period": "FY", "m_form": "10-K",
                "m_filed_date": f"{year + 1}-02-01",
                "m_accession_number": f"a{year}", "m_source_tag": name,
                "m_is_derived": False, "m_null_reason": None,
                "m_attempted_tags": [], "m_scale": 1, "m_meta": None,
            })
        recs.append({"_kind": "index", "cik": 1, "ticker": "TEST",
                     "i_period_end": end, "i_period_type": "annual",
                     "i_fiscal_year": year, "i_fiscal_period": "FY",
                     "i_form": "10-K", "i_accn": f"a{year}",
                     "i_filed": f"{year + 1}-02-01"})
    recs.append({"_kind": "insider", "cik": 1, "ticker": "TEST",
                 "s_tx_code": "P", "s_shares": 10.0, "s_value": 100.0,
                 "s_owner": "A", "s_is_10b5_1": False,
                 "s_transaction_date": "2026-01-10"})
    recs.append({"_kind": "notes", "cik": 1, "ticker": "TEST",
                 "n_period_end": "2025-12-31", "n_accession": "a2025",
                 "n_segments": '{"segments": []}',
                 "n_debt_maturity": "null", "n_potential_dilution": "null",
                 "n_narrative_flags": '{"going_concern": null}'})
    return recs


def _recs_with_builder_inputs():
    recs = _base_recs()
    bi_row = builder_inputs.build_builder_row(recs, AS_OF)
    recs.append({"_kind": "bi", "ticker": "TEST",
                 **{f"b_{k}": v for k, v in bi_row.items()}})
    recs.append({"_kind": "ins_summary", "ticker": "TEST",
                 "x_summary_json": json.dumps(gold.insider_summary(
                     [{"tx_code": "P", "shares": 10.0, "value": 100.0,
                       "owner": "A", "is_10b5_1": False}]))})
    recs.append({"_kind": "inst_summary", "ticker": "TEST",
                 "f_signal_json": "{}", "f_fetch_stats_json": "{}"})
    return recs


def test_build_gold_inputs():
    inputs = build_stage.build_gold_inputs(_recs_with_builder_inputs())
    assert inputs.ticker == "TEST"
    assert inputs.cik == 1
    assert len(inputs.series) == 2
    assert inputs.series[0].v("revenue") == 200.0
    assert inputs.ratios is not None and not inputs.ratios.empty
    assert inputs.quarterly.get("available") is False
    assert inputs.cover_shares == 1000


def test_build_doc_row_and_hash_stability():
    recs = _recs_with_builder_inputs()
    row = build_stage.build_doc_row(recs, BUILT)
    assert row["ticker"] == "TEST"
    assert row["schema_version"] == "fundamentals_v1"
    assert row["content_hash"]
    assert json.loads(row["sec_financials"])["id"] == 4
    assert json.loads(row["envelope"])["ticker"] == "TEST"

    later = build_stage.build_doc_row(
        recs, datetime(2026, 3, 3, 7, 30, 0))
    assert later["content_hash"] == row["content_hash"]