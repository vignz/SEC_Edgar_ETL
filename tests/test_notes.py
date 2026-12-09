import json
from datetime import date

from fundamentals_etl.notes import (
    debt_maturity,
    filing_notes_row,
    narrative_flags,
    parse_filing_notes,
    potential_dilution,
    segment_data,
)


def _ren(report, shortname):
    return {"report": report, "shortname": shortname, "rfile": "H"}


def _pre(report, line, label, tag, version="us-gaap/2025"):
    return {
        "report": report, "line": line, "label": label, "plabel": label,
        "tag": tag, "version": version, "stmt": "", "inpth": 0, "negating": 0,
    }


def _num(tag, value, ddate, *, dimh="0x0", qtrs=4, version="us-gaap/2025"):
    return {
        "adsh": "a1", "tag": tag, "version": version, "ddate": ddate,
        "qtrs": qtrs, "uom": "USD", "dimh": dimh, "iprx": 0,
        "value": value, "dimn": 0, "coreg": "",
    }


def test_segment_data_from_dimensional_numbers():
    ren = [_ren(1, "Segment Information")]
    dims = [
        {"dimhash": "d1", "segments": "StatementBusinessSegmentsAxis=Cloud;"},
        {"dimhash": "d2", "segments": "StatementBusinessSegmentsAxis=Devices;"},
    ]
    nums = [
        _num("RevenueFromContractWithCustomerExcludingAssessedTax", 1000.0, date(2025, 12, 31), dimh="d1"),
        _num("RevenueFromContractWithCustomerExcludingAssessedTax", 500.0, date(2025, 12, 31), dimh="d2"),
        _num("RevenueFromContractWithCustomerExcludingAssessedTax", 800.0, date(2024, 12, 31), dimh="d1"),
        _num("RevenueFromContractWithCustomerExcludingAssessedTax", 400.0, date(2024, 12, 31), dimh="d2"),
        _num("OperatingIncomeLoss", 200.0, date(2025, 12, 31), dimh="d1"),
        _num("OperatingIncomeLoss", 50.0, date(2025, 12, 31), dimh="d2"),
    ]

    result = segment_data(ren, [], nums, dims)

    assert result["asof"] == "2025-12-31"
    assert result["source"] == "fsnds_segment_note"
    by = {s["name"]: s for s in result["segments"]}
    assert by["Cloud"]["net_sales"] == 1000.0
    assert by["Cloud"]["net_sales_prior"] == 800.0
    assert by["Cloud"]["operating_profit"] == 200.0
    assert by["Cloud"]["operating_margin"] == 0.2
    assert by["Devices"]["net_sales"] == 500.0


def test_segment_data_falls_back_to_dimensional_products():
    ren = []
    dims = [
        {"dimhash": "d1", "segments": "ProductOrServiceAxis=iPhone;"},
        {"dimhash": "d2", "segments": "ProductOrServiceAxis=Services;"},
    ]
    nums = [
        _num("Revenues", 100.0, date(2025, 12, 31), dimh="d1"),
        _num("Revenues", 50.0, date(2025, 12, 31), dimh="d2"),
    ]
    result = segment_data(ren, [], nums, dims)
    assert result["source"] == "fsnds_dimensions"
    assert result["products"][0]["name"] == "iPhone"
    assert result["products"][0]["net_sales"] == 100.0


def test_debt_maturity_year_rows():
    ren = [_ren(2, "Maturities of long-term debt")]
    pre = [
        _pre(2, 1, "2026", "LongTermDebtMaturitiesRepaymentsOfPrincipalInNextTwelveMonths"),
        _pre(2, 2, "2027", "LongTermDebtMaturitiesRepaymentsOfPrincipalInYearTwo"),
    ]
    nums = [
        _num("LongTermDebtMaturitiesRepaymentsOfPrincipalInNextTwelveMonths", 100.0, date(2025, 12, 31), qtrs=0),
        _num("LongTermDebtMaturitiesRepaymentsOfPrincipalInYearTwo", 200.0, date(2025, 12, 31), qtrs=0),
    ]
    result = debt_maturity(ren, pre, nums, [])
    assert result["asof"] == "2025-12-31"
    assert [r["bucket"] for r in result["rows"]] == ["2026", "2027"]
    assert result["rows"][0]["v_latest"] == 100.0


def test_narrative_flags_current_going_concern():
    txt = [{
        "tag": "SubstantialDoubtAboutGoingConcernTextBlock",
        "version": "us-gaap/2025", "ddate": date(2025, 11, 30), "qtrs": 1,
        "value": "There is substantial doubt about going concern. Management has a plan.",
    }]
    result = narrative_flags(txt)
    assert result["going_concern"]["doubt_level"] == "current"
    assert result["going_concern"]["tag"].startswith("SubstantialDoubt")
    assert result["scanned"]


def test_potential_dilution_anti_dilutive_table():
    txt = [{
        "tag": "EarningsPerShareTextBlock", "ddate": date(2025, 12, 31),
        "value": "The following were anti-dilutive: Total anti-dilutive shares 1,000,000",
    }]
    result = potential_dilution(
        [], txt, so=10_000_000.0, net_income=5_000_000.0,
        diluted_shares=9_000_000.0,
    )
    assert result["total_shares"] == 1_000_000.0
    assert result["pct"] == 10.0
    assert result["eps_floor"] is not None


def test_parse_filing_notes_and_row_shape():
    ren = [_ren(1, "Segment Information")]
    dims = [{"dimhash": "d1", "segments": "StatementBusinessSegmentsAxis=Cloud;"}]
    pre = []
    nums = [
        _num("RevenueFromContractWithCustomerExcludingAssessedTax", 1000.0,
             date(2025, 12, 31), dimh="d1"),
    ]
    txt = [{
        "tag": "SubstantialDoubtAboutGoingConcernTextBlock",
        "ddate": date(2025, 12, 31),
        "value": "There is substantial doubt about going concern.",
    }]
    notes = parse_filing_notes(
        1, date(2025, 12, 31), "a1",
        ren_rows=ren, pre_rows=pre, num_rows=nums, dim_rows=dims, txt_rows=txt,
        cover_shares=10_000_000.0,
    )
    assert notes["source"] == "fsnds"
    assert notes["narrative_scope"] == "tagged_text_blocks"
    assert notes["segments"]["segments"][0]["name"] == "Cloud"

    row = filing_notes_row(notes)
    assert json.loads(row["segments"])["segments"][0]["name"] == "Cloud"
    assert json.loads(row["narrative_flags"])["going_concern"]["doubt_level"] == "current"