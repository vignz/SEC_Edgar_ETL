"""Builder-input series reconstruction and row-shape tests (no Spark)."""

import json
from datetime import date

from fundamentals_etl import builder_inputs, gold
from fundamentals_etl.schemas import resolve_schema
from tools.Stmt_Analysis.fin_metrics import classify_sector

AS_OF = date(2026, 3, 1)
SIC = 3674
METRICS = {
    "revenue": ("USD", lambda y: 200.0 if y == 2025 else 180.0),
    "net_income": ("USD", lambda y: 20.0 if y == 2025 else 18.0),
    "operating_income": ("USD", lambda y: 30.0 if y == 2025 else 27.0),
    "gross_profit": ("USD", lambda y: 80.0 if y == 2025 else 70.0),
    "total_assets": ("USD", lambda y: 1000.0 if y == 2025 else 900.0),
    "stockholders_equity": ("USD", lambda y: 500.0 if y == 2025 else 450.0),
    "diluted_shares": ("shares", lambda y: 100.0),
    "operating_cash_flow": ("USD", lambda y: 25.0 if y == 2025 else 22.0),
    "capital_expenditures": ("USD", lambda y: 5.0 if y == 2025 else 4.0),
}


def _annual_ends():
    return ((2025, "2025-12-31"), (2024, "2024-12-31"))


def _metric_rows():
    rows = []
    for year, end in _annual_ends():
        for name, (unit, value) in METRICS.items():
            rows.append({
                "period_end": end, "metric": name, "value": value(year),
                "unit": unit, "metric_period_end": end,
                "fiscal_year": year, "fiscal_period": "FY", "form": "10-K",
                "filed_date": f"{year + 1}-02-01", "accession_number": f"a{year}",
                "source_tag": name, "is_derived": False, "null_reason": None,
                "attempted_tags": [], "scale": 1, "meta": None,
            })
    return rows


def _index_rows():
    return [
        {"period_end": "2025-12-31", "period_type": "annual",
         "fiscal_year": 2025, "fiscal_period": "FY", "form": "10-K",
         "accn": "a2025", "filed": "2026-02-01"},
        {"period_end": "2024-12-31", "period_type": "annual",
         "fiscal_year": 2024, "fiscal_period": "FY", "form": "10-K",
         "accn": "a2024", "filed": "2025-02-01"},
    ]


def _recs(cik=1, ticker="TEST"):
    recs = [{"_kind": "dim", "cik": cik, "d_ticker": ticker,
             "d_name": "Test Inc.", "d_sic": SIC, "d_cover_shares": 1000,
             "d_cover_source": "dei"}]
    for year, end in _annual_ends():
        for name, (unit, value) in METRICS.items():
            recs.append({
                "_kind": "metric", "cik": cik,
                "m_period_end": end, "m_metric": name, "m_value": value(year),
                "m_unit": unit, "m_metric_period_end": end,
                "m_fiscal_year": year, "m_fiscal_period": "FY",
                "m_form": "10-K", "m_filed_date": f"{year + 1}-02-01",
                "m_accession_number": f"a{year}", "m_source_tag": name,
                "m_is_derived": False, "m_null_reason": None,
                "m_attempted_tags": [], "m_scale": 1, "m_meta": None,
            })
    for r in _index_rows():
        recs.append({"_kind": "index", "cik": cik,
                     "i_period_end": r["period_end"], "i_period_type": "annual",
                     "i_fiscal_year": r["fiscal_year"], "i_fiscal_period": "FY",
                     "i_form": "10-K", "i_accn": r["accn"],
                     "i_filed": r["filed"]})
    recs.append({"_kind": "insider", "cik": cik, "s_tx_code": "P",
                 "s_shares": 10.0, "s_value": 100.0, "s_owner": "A",
                 "s_is_10b5_1": False, "s_transaction_date": "2026-01-10"})
    recs.append({"_kind": "notes", "cik": cik, "n_period_end": "2025-12-31",
                 "n_accession": "a2025", "n_segments": '{"segments": []}',
                 "n_debt_maturity": "null", "n_potential_dilution": "null",
                 "n_narrative_flags": '{"going_concern": null}'})
    return recs


def test_dim_source_columns_exist_in_registered_schema():
    # Guards the `fye` vs `fiscal_year_end` drift that failed the Spark plan.
    cols = {c.name for c in resolve_schema("silver.dim_company")}
    assert set(builder_inputs._DIM_SOURCE_COLUMNS) <= cols


def test_period_metrics_series_newest_first():
    annual, quarterly = builder_inputs.period_metrics_series(
        _metric_rows(), _index_rows(), SIC, "Test Inc.")
    assert [pm.record.period_end for pm in annual] == [
        "2025-12-31", "2024-12-31"]
    assert annual[0].v("revenue") == 200.0
    assert annual[0].v("net_income") == 20.0
    assert quarterly == []


def test_build_builder_row_shapes():
    row = builder_inputs.build_builder_row(_recs(), AS_OF)
    assert row["ticker"] == "TEST"
    assert json.loads(row["ratios_json"])
    growth = json.loads(row["growth_json"])
    assert growth[0]["Metric"] == "Revenue"
    assert growth[0]["Current"] == 200.0
    assert json.loads(row["benchmarks_json"])
    assert "checks_json" in row
    assert len(json.loads(row["insider_frame_json"])) == 1
    notes = json.loads(row["notes_json"])
    assert notes["segments"] == {"segments": []}
    valuation = json.loads(row["valuation_json"])
    assert valuation["shares_outstanding_cover"] == 1000
    assert json.loads(row["quarterly_json"])["available"] is False
    assert json.loads(row["peer_comp_json"]) == []


_Q_VALUES = {
    "2025-09-30": {"revenue": 150.0, "gross_profit": 60.0,
                   "operating_income": 20.0, "net_income": 15.0,
                   "free_cash_flow": 10.0, "share_repurchases": 2.0,
                   "dividends_paid": 1.0, "ebitda": 25.0,
                   "operating_cash_flow": 20.0, "one_time_items_pretax": 0.0},
    "2025-06-30": {"revenue": 120.0, "gross_profit": 48.0,
                   "operating_income": 16.0, "net_income": 12.0,
                   "free_cash_flow": 8.0, "share_repurchases": 1.0,
                   "dividends_paid": 1.0, "ebitda": 20.0,
                   "operating_cash_flow": 16.0, "one_time_items_pretax": 0.0},
    "2024-09-30": {"revenue": 140.0, "gross_profit": 56.0,
                   "operating_income": 19.0, "net_income": 14.0,
                   "free_cash_flow": 9.0, "share_repurchases": 2.0,
                   "dividends_paid": 1.0, "ebitda": 24.0,
                   "operating_cash_flow": 19.0, "one_time_items_pretax": 20.0},
    "2024-06-30": {"revenue": 110.0, "gross_profit": 44.0,
                   "operating_income": 14.0, "net_income": 11.0,
                   "free_cash_flow": 7.0, "share_repurchases": 1.0,
                   "dividends_paid": 1.0, "ebitda": 18.0,
                   "operating_cash_flow": 14.0, "one_time_items_pretax": 0.0},
}
_Q_BALANCE = {
    "diluted_shares": 100.0, "cash_and_equivalents": 50.0,
    "marketable_securities_current": 20.0,
    "marketable_securities_noncurrent": 30.0,
    "operating_lease_liabilities": 10.0, "total_debt": 100.0,
    "stockholders_equity": 500.0, "total_assets": 1000.0,
    "total_liabilities": 500.0, "current_ratio": 1.5, "net_debt": 10.0,
    "gain_loss_debt_extinguishment": 0.0,
}


def _q_metric_rows():
    rows = []
    for end, values in _Q_VALUES.items():
        unit = "shares" if False else "USD"
        for name, value in {**values, **_Q_BALANCE}.items():
            rows.append({
                "period_end": end, "metric": name, "value": value,
                "unit": "shares" if name == "diluted_shares" else unit,
                "metric_period_end": end,
                "fiscal_year": int(end[:4]), "fiscal_period": "Q",
                "form": "10-Q", "filed_date": end,
                "accession_number": f"q{end}", "source_tag": name,
                "is_derived": False, "null_reason": None,
                "attempted_tags": [], "scale": 1, "meta": None,
            })
    return rows


def _q_index_rows():
    return [{"period_end": end, "period_type": "ytd",
             "fiscal_year": int(end[:4]), "fiscal_period": "Q",
             "form": "10-Q", "accn": f"q{end}", "filed": end}
            for end in _Q_VALUES]


def _annual_metric_rows():
    values = {"revenue": 180.0, "gross_profit": 70.0,
              "operating_income": 27.0, "net_income": 18.0,
              "free_cash_flow": 20.0, "share_repurchases": 3.0,
              "dividends_paid": 2.0, "ebitda": 30.0,
              "operating_cash_flow": 25.0, "one_time_items_pretax": 0.0,
              **_Q_BALANCE}
    return [{
        "period_end": "2024-12-31", "metric": name, "value": value,
        "unit": "shares" if name == "diluted_shares" else "USD",
        "metric_period_end": "2024-12-31", "fiscal_year": 2024,
        "fiscal_period": "FY", "form": "10-K", "filed_date": "2025-02-01",
        "accession_number": "a2024", "source_tag": name, "is_derived": False,
        "null_reason": None, "attempted_tags": [], "scale": 1, "meta": None,
    } for name, value in values.items()]


def _annual_index_rows():
    return [{"period_end": "2024-12-31", "period_type": "annual",
             "fiscal_year": 2024, "fiscal_period": "FY", "form": "10-K",
             "accn": "a2024", "filed": "2025-02-01"}]


def test_quarterly_update_and_ttm():
    annual, _ = builder_inputs.period_metrics_series(
        _annual_metric_rows(), _annual_index_rows(), SIC, "Test Inc.")
    _, quarterly = builder_inputs.period_metrics_series(
        _q_metric_rows(), _q_index_rows(), SIC, "Test Inc.")
    out = builder_inputs.quarterly_update(annual, quarterly)

    assert out["available"] is True
    assert out["period_end"] == "2025-09-30"
    assert out["prior_year_end"] == "2024-09-30"
    assert out["months_ytd"] == 6
    assert out["annual_period_end"] == "2024-12-31"
    assert out["newer_than_annual"] is True

    revenue = next(r for r in out["flow"] if r["label"] == "Revenue")
    assert revenue["ytd"] == 150.0
    assert revenue["ytd_prior"] == 140.0
    assert revenue["quarter"] == 30.0
    assert revenue["quarter_prior"] == 30.0
    assert abs(revenue["ytd_yoy"] - 7.142857) < 1e-5

    assert out["eps"]["ytd"] == 0.15
    assert out["eps"]["ytd_prior"] == 0.14
    assert out["prior_base_distorted"]["op_income_impact"] == 20.0
    assert out["prior_base_distorted"]["prior_oi_ex"] == -1.0
    assert out["net_debt"] == 10.0
    assert any(b["label"] == "Cash & Equivalents" and b["value"] == 50.0
               for b in out["balance"])
    ttm = {r["key"]: r["ttm"] for r in out["ttm"]}
    assert ttm["revenue"] == 190.0       # 180 + 150 - 140
    assert ttm["net_income"] == 19.0     # 18 + 15 - 14
    assert ttm["ebitda"] == 31.0         # 30 + 25 - 24
    assert out["ttm_basis"]["annual_period_end"] == "2024-12-31"
    assert abs(out["ttm_ratios"]["net_margin"] - 0.1) < 1e-9


def test_peer_scale_mismatch():
    from types import SimpleNamespace

    target = SimpleNamespace(ticker="TEST", revenue=100.0)
    peers = [SimpleNamespace(ticker="P1", revenue=5.0),
             SimpleNamespace(ticker="P2", revenue=200.0),
             SimpleNamespace(ticker="P3", revenue=5000.0)]
    flags = builder_inputs._scale_mismatched("TEST", target, peers)
    assert flags["P1"] is True
    assert flags["P2"] is False
    assert flags["P3"] is True


PEER_COLS = builder_inputs._PEER_SNAPSHOT_COLUMNS
PEER_DTYPES = builder_inputs._PEER_SNAPSHOT_DTYPES


def _peer_group_recs(ticker="PEER", cik=2, sic=SIC, name="Peer Inc."):
    recs = [{"_kind": "dim", "cik": cik, "p_ticker": ticker,
             "d_name": name, "d_sic": sic}]
    for m in _metric_rows():
        recs.append({"_kind": "metric", "cik": cik, "p_ticker": ticker,
                     **{f"m_{k}": v for k, v in m.items()}})
    for i in _index_rows():
        recs.append({"_kind": "index", "cik": cik, "p_ticker": ticker,
                     **{f"i_{k}": v for k, v in i.items()}})
    return recs


def test_peer_snapshot_group_matches_direct_snapshot():
    annual, _ = builder_inputs.period_metrics_series(
        _metric_rows(), _index_rows(), SIC, "Peer Inc.")
    expected = gold.snapshot(
        "PEER", annual[0], classify_sector(SIC, "Peer Inc."))
    pdf = builder_inputs.build_peer_snapshot_group(
        _peer_group_recs(), PEER_COLS, PEER_DTYPES)
    assert list(pdf.columns) == PEER_COLS
    assert len(pdf) == 1
    row = pdf.iloc[0]
    assert str(row["ticker"]) == "PEER"
    assert str(row["period_end"]) == expected.period_end
    assert json.loads(str(row["headline_json"])) == expected.headline
    assert json.loads(str(row["ratios_json"])) == [
        list(x) for x in expected.ratios]
    assert bool(row["equity_depressed"]) == expected.equity_depressed
    assert float(row["revenue"]) == expected.revenue


def test_peer_snapshot_group_without_annual_is_typed_empty():
    recs = [{"_kind": "dim", "cik": 2, "p_ticker": "PEER",
             "d_name": "Peer Inc.", "d_sic": SIC}]
    pdf = builder_inputs.build_peer_snapshot_group(
        recs, PEER_COLS, PEER_DTYPES)
    assert len(pdf) == 0
    assert list(pdf.columns) == PEER_COLS


def test_build_builder_row_with_seeded_peer():
    peer_annual, _ = builder_inputs.period_metrics_series(
        _metric_rows(), _index_rows(), SIC, "Peer Inc.")
    sector = classify_sector(SIC, "Peer Inc.")
    peer_snapshot = gold.snapshot("PEER", peer_annual[0], sector)
    row = builder_inputs.build_builder_row(
        _recs(), AS_OF,
        peer_map={"TEST": ["PEER"]},
        peer_snapshots={"PEER": peer_snapshot})
    peer_comp = json.loads(row["peer_comp_json"])
    assert peer_comp
    assert any("PEER" in r for r in peer_comp)