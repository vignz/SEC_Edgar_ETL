import json
from datetime import date

from fundamentals_etl.gold import (
    GOLD_METRIC_COLUMNS,
    basic_alerts,
    benchmark_table,
    builder_inputs_row,
    checks_block,
    growth_table,
    insider_summary,
    metrics_annual_rows,
    peer_baseline_rows,
    peer_frame,
    peer_percentiles,
    ratios_table,
    snapshot,
    valuation_basis,
)
from tools.Stmt_Analysis.fin_metrics import (
    Fact,
    FactsCatalog,
    PeriodRecord,
    build_period_series,
    classify_sector,
)


def _series(scale=1.0):
    facts = []
    for end, filed, accn, s in [
        (date(2024, 12, 31), date(2025, 2, 15), "a2024", 1.0),
        (date(2025, 12, 31), date(2026, 2, 15), "a2025", 1.2 * scale),
    ]:
        vals = {
            "Revenues": 100 * s,
            "CostOfRevenue": 40 * s,
            "OperatingIncomeLoss": 20 * s,
            "NetIncomeLoss": 10 * s,
            "Assets": 200 * s,
            "Liabilities": 80 * s,
            "StockholdersEquity": 120 * s,
            "CashAndCashEquivalentsAtCarryingValue": 20 * s,
            "NetCashProvidedByUsedInOperatingActivities": 15 * s,
            "PaymentsToAcquirePropertyPlantAndEquipment": 5 * s,
            "WeightedAverageNumberOfDilutedSharesOutstanding": 10.0,
            "LongTermDebtNoncurrent": 30 * s,
            "InterestExpense": 1.0,
            "IncomeTaxExpenseBenefit": 2 * s,
            "IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest": 12 * s,
            "AccountsReceivableNetCurrent": 10 * s,
            "InventoryNet": 5 * s,
            "AccountsPayableCurrent": 4 * s,
            "AssetsCurrent": 50 * s,
            "LiabilitiesCurrent": 20 * s,
            "MarketableSecuritiesCurrent": 0.0,
        }
        for tag, value in vals.items():
            facts.append(Fact(
                tag=tag, value=value, period_end=end.isoformat(),
                form_type="10-K", filed_date=filed.isoformat(),
                accession_number=accn, fiscal_year=end.year, fiscal_period="FY",
            ))
    records = [
        PeriodRecord("2025-12-31", 2025, "FY", "10-K", "2026-02-15", "a2025"),
        PeriodRecord("2024-12-31", 2024, "FY", "10-K", "2025-02-15", "a2024"),
    ]
    return build_period_series(
        FactsCatalog(facts), records=records, periods=2, form_type="10-K",
        sector=classify_sector(3674, "Test"),
    )


def test_ratios_growth_benchmarks():
    series = _series()
    sector = classify_sector(3674, "Test")
    ratios = ratios_table(series[0], sector)
    assert any(r["Ratio"] == "Gross Margin" and abs(r["Value"] - 0.6) < 1e-9 for r in ratios)
    assert any(r["Ratio"] == "Net Margin" and abs(r["Value"] - 0.1) < 1e-9 for r in ratios)

    growth = growth_table(series)
    revenue = next(g for g in growth if g["Metric"] == "Revenue")
    assert revenue["Current"] == 120.0
    assert revenue["Previous"] == 100.0
    assert revenue["YoY Change (%)"] == 20.0

    bench = benchmark_table(ratios)
    assert any(b["Ratio"] == "Gross Margin" and b["Status"] for b in bench)


def test_peer_frame_and_percentiles():
    sector = classify_sector(3674, "Test")
    target = snapshot("TGT", _series(1.0)[0], sector)
    peer = snapshot("PEER", _series(0.8)[0], sector)
    frame = peer_frame(target, [peer])
    assert frame[0]["Metric"] == "Period End (latest 10-K)"
    assert "TGT" in frame[0] and "PEER" in frame[0]
    assert any(r["Metric"] == "Gross Margin" for r in frame)
    assert any(r["Metric"] == "revenue" for r in frame)

    pct = peer_percentiles(frame, "TGT", sector)
    assert "Gross Margin" in pct
    assert pct["Gross Margin"]["peer_count"] == 1
    assert pct["Gross Margin"]["direction"] == "higher"

    baseline = peer_baseline_rows([target, peer], "3674", date(2026, 2, 15))
    assert any(r["metric"] == "Gross Margin" and r["n"] == 2 for r in baseline)


def test_metrics_annual_rows_has_126_columns():
    canonical = []
    for metric in GOLD_METRIC_COLUMNS:
        canonical.append({
            "period_end": "2025-12-31", "metric": metric, "value": 1.0,
            "fiscal_year": 2025, "form": "10-K", "filed_date": "2026-02-15",
            "accession_number": "a1",
        })
    rows = metrics_annual_rows(1, "TST", canonical)
    assert len(rows) == 1
    assert set(GOLD_METRIC_COLUMNS).issubset(rows[0])
    assert rows[0]["ticker"] == "TST"
    assert len(GOLD_METRIC_COLUMNS) == 126


def test_checks_and_valuation_basis():
    series = _series()
    checks = checks_block(series, "TST", growth_table(series))
    assert {"failures", "skipped", "passed", "total"}.issubset(checks)

    basis = valuation_basis(series, cover_shares=10_000.0)
    assert basis["price"] is None
    assert basis["shares_outstanding_cover"] == 10_000.0
    assert basis["diluted_shares_weighted_latest_annual"] == 10.0
    assert basis["net_debt"] is not None
    assert basis["annual"]["revenue"] == 120.0


def test_insider_summary_and_basic_alerts():
    rows = [
        {"tx_code": "P", "shares": 100.0, "value": 1000.0, "owner": "A", "is_10b5_1": False},
        {"tx_code": "S", "shares": 50.0, "value": 500.0, "owner": "B", "is_10b5_1": False},
    ]
    summary = insider_summary(rows)
    assert summary["eligible"] is True
    assert summary["net_shares_traded"] == 50.0
    assert summary["signal"] == "BULLISH"

    alerts = basic_alerts(
        [{"Ratio": "Net Margin", "Value": -0.1},
         {"Ratio": "Debt to Equity", "Value": 2.5}],
        [{"Metric": "Revenue", "YoY Change (%)": -5.0}],
        summary,
    )
    assert any(a["category"] == "Profitability" for a in alerts)
    assert any(a["category"] == "Growth" for a in alerts)
    assert any(a["category"] == "Solvency" for a in alerts)


def test_builder_inputs_row_serializes():
    row = builder_inputs_row(
        "TST", date(2026, 2, 15), "fundamentals_v1",
        ratios=[{"Ratio": "Gross Margin", "Value": 0.6}],
        growth=[{"Metric": "Revenue", "Current": 120.0}],
        peer_pct={"Gross Margin": {"percentile": 80.0}},
        valuation={"price": None},
        notes={"segments": None},
    )
    assert row["ticker"] == "TST"
    assert json.loads(row["ratios_json"])[0]["Ratio"] == "Gross Margin"
    assert json.loads(row["peer_pct_json"])["Gross Margin"]["percentile"] == 80.0
    assert json.loads(row["valuation_json"])["price"] is None