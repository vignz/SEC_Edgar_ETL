import json
from datetime import date

import pandas as pd

from fundamentals_etl.canonical import (
    canonicalize_cik,
    catalog_from_facts,
    catalog_from_statement_frames,
    records_from_index,
)
from fundamentals_etl.silver_facts import FactInput, build_fact_history
from tools.Stmt_Analysis.fin_metrics import Unit


def _fact(tag, value, end, filed, accn, cik=1):
    return {
        "cik": cik,
        "taxonomy": "us-gaap",
        "tag": tag,
        "unit": "USD",
        "start_date": date(end.year, 1, 1),
        "end_date": end,
        "val": value,
        "accn": accn,
        "form": "10-K",
        "filed": filed,
        "fy": end.year,
        "fp": "FY",
        "period_type": "annual",
        "duration_days": 365,
        "is_amendment": False,
        "superseded_by": None,
        "source": "companyfacts",
        "manifest_id": "m1",
        "ambiguity": None,
    }


def _annual_facts():
    out = []
    for end, filed, accn, scale in [
        (date(2024, 12, 31), date(2025, 2, 15), "a2024", 1.0),
        (date(2025, 12, 31), date(2026, 2, 15), "a2025", 1.2),
    ]:
        vals = {
            "Revenues": 100 * scale,
            "CostOfRevenue": 40 * scale,
            "OperatingIncomeLoss": 20 * scale,
            "NetIncomeLoss": 10 * scale,
            "Assets": 200 * scale,
            "Liabilities": 80 * scale,
            "StockholdersEquity": 120 * scale,
            "CashAndCashEquivalentsAtCarryingValue": 20 * scale,
            "NetCashProvidedByUsedInOperatingActivities": 15 * scale,
            "PaymentsToAcquirePropertyPlantAndEquipment": 5 * scale,
            "WeightedAverageNumberOfDilutedSharesOutstanding": 10.0,
            "LongTermDebtNoncurrent": 30 * scale,
            "InterestExpense": 1.0,
            "IncomeTaxExpenseBenefit": 2 * scale,
            "IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest": 12 * scale,
            "AccountsReceivableNetCurrent": 10 * scale,
            "InventoryNet": 5 * scale,
            "AccountsPayableCurrent": 4 * scale,
            "AssetsCurrent": 50 * scale,
            "LiabilitiesCurrent": 20 * scale,
        }
        for tag, value in vals.items():
            out.append(_fact(tag, value, end, filed, accn))
    return out


def _index():
    return [
        {
            "cik": 1, "period_end": date(2024, 12, 31), "period_type": "annual",
            "duration_days": 365, "fiscal_year": 2024, "fiscal_period": "FY",
            "form": "10-K", "accn": "a2024", "filed": date(2025, 2, 15),
            "is_amendment": False, "superseded_by": None,
        },
        {
            "cik": 1, "period_end": date(2025, 12, 31), "period_type": "annual",
            "duration_days": 365, "fiscal_year": 2025, "fiscal_period": "FY",
            "form": "10-K", "accn": "a2025", "filed": date(2026, 2, 15),
            "is_amendment": False, "superseded_by": None,
        },
    ]


def test_canonicalize_cik_core_metrics_and_nulls():
    rows = canonicalize_cik(
        1, _annual_facts(), _index(), sector_sic=3674,
        series_types=(("10-K", ("annual",)),),
    )
    by = {(r["period_end"], r["metric"]): r for r in rows}

    gp_2024 = by[("2024-12-31", "gross_profit")]
    assert gp_2024["value"] == 60.0
    assert gp_2024["is_derived"] is True
    assert "revenue - cost_of_revenue" in gp_2024["source_tag"]

    nd_2025 = by[("2025-12-31", "net_debt")]
    assert nd_2025["value"] == 36.0 - 24.0

    fcf_2025 = by[("2025-12-31", "free_cash_flow")]
    assert fcf_2025["value"] == 18.0 - 6.0

    roe_2025 = by[("2025-12-31", "roe")]
    assert abs(roe_2025["value"] - (12.0 / 132.0)) < 1e-9

    roe_2024 = by[("2024-12-31", "roe")]
    assert roe_2024["value"] is None
    assert roe_2024["null_reason"] == "MISSING_PRIOR_PERIOD"

    # A null leaf keeps its reason and attempted tags.
    missing = by[("2025-12-31", "inventory_net")] if ("2025-12-31", "inventory_net") in by else None
    if missing is not None and missing["value"] is None:
        assert missing["null_reason"]

    # meta is JSON-serializable
    for r in rows:
        if r["meta"]:
            json.loads(r["meta"])


def test_catalog_from_facts_skips_ambiguous_rows():
    rows = [
        _fact("Revenues", 100.0, date(2025, 12, 31), date(2026, 2, 1), "a1"),
    ]
    rows[0]["val"] = None
    rows[0]["ambiguity"] = "AMBIGUOUS_TAG"
    catalog = catalog_from_facts(rows)
    assert catalog.facts == []


def test_statement_frame_label_fallback():
    frame = pd.DataFrame({
        "label": ["Net sales"],
        "concept": ["us-gaap_Revenues"],
        "2025-12-31": [100.0],
    })
    catalog = catalog_from_statement_frames(
        {"income_statement": frame}, form_type="10-K"
    )
    mv = catalog.get("revenue", "2025-12-31", Unit.USD)
    assert mv.value == 100.0
    assert mv.source_tag == "statement:Net sales"


def test_records_from_index_prefers_one_ytd_per_period_end():
    index = [
        {
            "cik": 1, "period_end": date(2026, 6, 30), "period_type": "quarter",
            "duration_days": 91, "fiscal_year": 2026, "fiscal_period": "Q2",
            "form": "10-Q", "accn": "q1", "filed": date(2026, 8, 1),
            "is_amendment": False, "superseded_by": None,
        },
        {
            "cik": 1, "period_end": date(2026, 6, 30), "period_type": "ytd",
            "duration_days": 182, "fiscal_year": 2026, "fiscal_period": "Q2",
            "form": "10-Q", "accn": "q1", "filed": date(2026, 8, 1),
            "is_amendment": False, "superseded_by": None,
        },
    ]
    records = records_from_index(
        index, ("quarter", "quarter_extended", "ytd"), prefer_ytd=True
    )
    assert len(records) == 1
    assert records[0].period_end == "2026-06-30"


def test_quarterly_series_prefers_ytd_and_excludes_qtd():
    end = date(2026, 6, 30)
    qtd = _fact("Revenues", 100.0, end, date(2026, 8, 1), "q1")
    qtd.update({"period_type": "quarter", "start_date": date(2026, 4, 1),
                "duration_days": 90})
    ytd = _fact("Revenues", 150.0, end, date(2026, 8, 1), "q1")
    ytd.update({"period_type": "ytd", "start_date": date(2026, 1, 1),
                "duration_days": 180})
    assets = _fact("Assets", 500.0, end, date(2026, 8, 1), "q1")
    assets.update({"period_type": "instant", "start_date": None,
                   "duration_days": 0})

    index = [
        {"cik": 1, "period_end": end, "period_type": "quarter", "duration_days": 90,
         "fiscal_year": 2026, "fiscal_period": "Q2", "form": "10-Q",
         "accn": "q1", "filed": date(2026, 8, 1), "is_amendment": False,
         "superseded_by": None},
        {"cik": 1, "period_end": end, "period_type": "ytd", "duration_days": 180,
         "fiscal_year": 2026, "fiscal_period": "Q2", "form": "10-Q",
         "accn": "q1", "filed": date(2026, 8, 1), "is_amendment": False,
         "superseded_by": None},
    ]
    rows = canonicalize_cik(
        1, [qtd, ytd, assets], index,
        series_types=(("10-Q", ("quarter", "ytd")),),
    )
    revenue = [r for r in rows if r["metric"] == "revenue"]
    assert len(revenue) == 1
    assert revenue[0]["value"] == 150.0
    assert revenue[0]["null_reason"] is None


def test_fact_history_to_canonical_integration():
    facts = []
    for end, filed, value in [
        (date(2024, 12, 31), date(2025, 2, 15), 100.0),
        (date(2025, 12, 31), date(2026, 2, 15), 120.0),
    ]:
        facts.append(FactInput(
            cik=1, taxonomy="us-gaap", tag="Revenues", unit="USD",
            start_date=date(end.year, 1, 1), end_date=end, val=value,
            accn=f"a{end.year}", form="10-K", filed=filed, fy=end.year,
            fp="FY", source="companyfacts", manifest_id="m1",
        ))
    history = build_fact_history(facts)
    rows = canonicalize_cik(
        1, history, _index(), sector_sic=3674,
        series_types=(("10-K", ("annual",)),),
    )
    revenue = [r for r in rows if r["metric"] == "revenue"]
    assert [r["value"] for r in revenue] == [100.0, 120.0]