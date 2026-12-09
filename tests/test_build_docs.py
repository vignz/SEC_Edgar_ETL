import json
from datetime import date, datetime
from pathlib import Path

import tools.Stmt_Analysis.test_golden_master as gm
from fundamentals_etl.build_docs import (
    build_fundamentals_v1,
    content_hash,
    document_sections,
    gold_doc_row,
)
from fundamentals_etl.builder_adapter import GoldInputs

ROOT = Path(__file__).resolve().parents[1]
GOLDEN = ROOT / "tools" / "Stmt_Analysis" / "testdata" / "golden_report.json"


def _inputs():
    stub = gm._Stub()
    return GoldInputs(
        ticker="GOLD",
        cik=0,
        series=gm.SERIES,
        company_info=stub.get_company_info(),
        ratios=stub.get_ratios(),
        growth=stub.get_growth_metrics(),
        benchmarks=stub.get_ratio_benchmarks(),
        insider_summary=gm.INSIDER_SUMMARY,
        insider_frame=gm.INSIDER_TX,
        inst_holders=stub.get_institutional_holders(),
        inst_flow=stub.get_institutional_buyers_sellers(),
        inst_signal=gm.INST_SIGNAL,
        fetch_stats={},
        peer_comp=stub.compare_peers([]),
        peer_pct={},
        quarterly=stub.get_quarterly_update(),
        alerts=[],
        cover_shares=stub._get_cover_page_shares(),
        cover_source=stub.cover_page_shares_source,
        sector=stub.sector_profile(),
        reporting_currency="USD",
        is_fpi=False,
    )


def test_t1_golden_document_exact():
    doc = build_fundamentals_v1(
        _inputs(),
        as_of=date(2026, 11, 23),
        generated_utc=datetime(2026, 11, 23, 12, 0, 0),
        price=230.0,
        price_as_of="2026-11-23",
        price_source="Tradier",
    )
    actual = json.dumps(doc, indent=2, ensure_ascii=False, default=str)
    expected = GOLDEN.read_text(encoding="utf-8")
    assert actual == expected


def test_content_hash_is_stable_across_clock_and_price():
    a = build_fundamentals_v1(
        _inputs(), as_of=date(2026, 11, 23),
        generated_utc=datetime(2026, 11, 23, 12, 0, 0),
        price=230.0,
    )
    b = build_fundamentals_v1(
        _inputs(), as_of=date(2026, 11, 23),
        generated_utc=datetime(2026, 11, 24, 9, 30, 0),
        price=240.0,
    )
    assert a["generated_utc"] != b["generated_utc"]
    assert content_hash(a) == content_hash(b)


def test_document_sections_and_gold_row():
    doc = build_fundamentals_v1(
        _inputs(), as_of=date(2026, 11, 23),
        generated_utc=datetime(2026, 11, 23, 12, 0, 0),
        price=230.0,
    )
    sections = document_sections(doc)
    assert set(sections) == {
        "envelope", "sec_financials", "ratios", "insider",
        "institutional", "alerts",
    }
    assert sections["sec_financials"]["id"] == 4
    assert sections["ratios"]["id"] == 5

    row = gold_doc_row(
        doc,
        built_at=datetime(2026, 11, 23, 12, 0, 0),
        builder_version="p9",
        peer_set_version="v1",
        config_version="v1",
    )
    assert row["ticker"] == "GOLD"
    assert row["content_hash"] == content_hash(doc)
    assert json.loads(row["envelope"])["schema"] == "fundamentals_v1"
    assert json.loads(row["sec_financials"])["id"] == 4
    assert json.loads(row["insider"])["summary"]["signal"] == "BEARISH"