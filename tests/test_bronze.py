import json
import zipfile
from datetime import date
from pathlib import Path

import pytest

from fundamentals_etl import bronze
from fundamentals_etl.config import SETTINGS
from fundamentals_etl.schemas import BRONZE_SCHEMAS, columns


def _zip(path: Path, files: dict[str, str]) -> Path:
    with zipfile.ZipFile(path, "w") as zf:
        for name, content in files.items():
            zf.writestr(name, content)
    return path


def _source_cols(table: str) -> list[str]:
    if table in bronze._INSIDER_MAPS:
        return list(bronze._INSIDER_MAPS[table].values())
    if table in bronze._F13_MAPS:
        return list(bronze._F13_MAPS[table].values())
    return [c.name for c in columns(table) if c.name != "manifest_id"]


def _tsv(table: str, values: dict[str, object]) -> str:
    cols = _source_cols(table)
    header = "\t".join(cols)
    row = "\t".join(str(values.get(c, "")) for c in cols)
    return header + "\n" + row + "\n"


def test_companyfacts_parser_includes_custom_tag(tmp_path):
    entry = {
        "start": "2026-01-01", "end": "2026-06-30", "val": 100.0,
        "accn": "0000002488-26-000123", "fy": 2026, "fp": "Q2",
        "form": "10-Q", "filed": "2026-08-05", "frame": "CY2026Q2",
        "decimals": 0,
    }
    payload = {
        "cik": 2488,
        "entityName": "ADVANCED MICRO DEVICES INC",
        "facts": {
            "us-gaap": {
                "Revenues": {"units": {"USD": [entry]}},
                "AmortizationOfAcquisitionRelatedIntangiblesCOGS": {
                    "units": {"USD": [dict(entry, val=260000000.0)]}
                },
            }
        },
    }
    path = _zip(tmp_path / "companyfacts.zip", {"CIK0000002488.json": json.dumps(payload)})

    rows = list(bronze.iter_companyfacts(path, "m1"))

    assert len(rows) == 2
    assert {r["tag"] for r in rows} == {
        "Revenues", "AmortizationOfAcquisitionRelatedIntangiblesCOGS"
    }
    assert all(set(r) == {c.name for c in columns("bronze.cf_fact")} for r in rows)
    custom = next(r for r in rows if r["tag"].startswith("Amortization"))
    assert custom["val"] == 260000000.0
    assert custom["filed"].isoformat() == "2026-08-05"
    assert custom["manifest_id"] == "m1"


def test_companyfacts_min_end_date_filter(tmp_path):
    old = {"start": "2018-01-01", "end": "2018-12-31", "val": 1.0,
           "accn": "old", "fy": 2018, "fp": "FY", "form": "10-K",
           "filed": "2019-02-01"}
    new = {"start": "2025-01-01", "end": "2025-12-31", "val": 2.0,
           "accn": "new", "fy": 2025, "fp": "FY", "form": "10-K",
           "filed": "2026-02-01"}
    payload = {"cik": 1, "entityName": "X",
               "facts": {"us-gaap": {"Revenues": {"units": {"USD": [old, new]}}}}}
    path = _zip(tmp_path / "cf.zip", {"CIK0000000001.json": json.dumps(payload)})

    rows = list(bronze.iter_companyfacts(
        path, "m1", min_end_date=date(2024, 1, 1)
    ))
    assert len(rows) == 1
    assert rows[0]["val"] == 2.0


def test_submissions_min_filing_date_filter(tmp_path):
    payload = {
        "cik": 1, "name": "X",
        "filings": {"recent": {
            "accessionNumber": ["old", "new"],
            "filingDate": ["2019-02-01", "2026-02-01"],
            "reportDate": ["2018-12-31", "2025-12-31"],
            "form": ["10-K", "10-K"],
            "primaryDocument": ["old.htm", "new.htm"],
            "isXBRL": [1, 1],
        }},
    }
    path = _zip(tmp_path / "sub.zip", {"CIK0000000001.json": json.dumps(payload)})
    rows = [
        r for t, r in bronze.iter_submissions(
            path, "m1", min_filing_date=date(2024, 1, 1)
        ) if t == "bronze.filing"
    ]
    assert len(rows) == 1
    assert rows[0]["accession"] == "new"


def test_submissions_parser_flattens_filings(tmp_path):
    payload = {
        "cik": 2488,
        "name": "ADVANCED MICRO DEVICES INC",
        "sic": 3674,
        "fiscalYearEnd": "1231",
        "tickers": ["AMD"],
        "exchanges": ["Nasdaq"],
        "filings": {
            "recent": {
                "accessionNumber": ["0000002488-26-000123"],
                "filingDate": ["2026-08-05"],
                "reportDate": ["2026-06-30"],
                "form": ["10-Q"],
                "primaryDocument": ["amd-20260627.htm"],
                "isXBRL": [1],
            }
        },
    }
    path = _zip(tmp_path / "submissions.zip", {"CIK0000002488.json": json.dumps(payload)})

    grouped = {}
    for table, row in bronze.iter_submissions(path, "m1"):
        grouped.setdefault(table, []).append(row)

    assert len(grouped["bronze.submissions"]) == 1
    assert len(grouped["bronze.filing"]) == 1
    sub = grouped["bronze.submissions"][0]
    filing = grouped["bronze.filing"][0]
    assert sub["tickers"] == ["AMD"]
    assert sub["sic"] == 3674
    assert filing["form"] == "10-Q"
    assert filing["is_xbrl"] is True
    assert filing["report_date"].isoformat() == "2026-06-30"


def test_fsds_parser_reads_custom_tag_and_segments(tmp_path):
    sub = _tsv("bronze.fsds_sub", {
        "adsh": "0000002488-26-000123", "cik": 2488, "name": "AMD", "sic": 3674,
        "fye": "1231", "form": "10-Q", "period": "20260630", "fy": 2026,
        "fp": "Q2", "filed": "20260805", "accepted": "2026-08-04 17:40:00.0",
        "prevrpt": 0, "detail": 1, "instance": "amd.xml",
    })
    pre = _tsv("bronze.fsds_pre", {
        "adsh": "0000002488-26-000123", "report": 2, "line": 3, "stmt": "IS",
        "inpth": 0, "rfile": "H",
        "tag": "AmortizationOfAcquisitionRelatedIntangiblesCOGS",
        "version": "0000002488-26-000123", "plabel": "Amortization", "negating": 0,
    })
    num = _tsv("bronze.fsds_num", {
        "adsh": "0000002488-26-000123",
        "tag": "AmortizationOfAcquisitionRelatedIntangiblesCOGS",
        "version": "0000002488-26-000123", "ddate": "20260630", "qtrs": 4,
        "uom": "USD", "segments": "EquityComponents=AdditionalPaidInCapital;",
        "coreg": "", "value": 260000000, "footnote": "",
    })
    tag = _tsv("bronze.fsds_tag", {
        "tag": "AmortizationOfAcquisitionRelatedIntangiblesCOGS",
        "version": "0000002488-26-000123", "custom": 1, "abstract": 0,
        "datatype": "monetary", "iord": "I", "crdr": "D", "tlabel": "Amortization", "doc": "",
    })
    path = _zip(tmp_path / "fsds.zip", {
        "sub.txt": sub, "pre.txt": pre, "num.txt": num, "tag.txt": tag,
    })

    grouped = {}
    for table, row in bronze.iter_fsds(path, "m1"):
        grouped.setdefault(table, []).append(row)

    assert set(grouped) == {
        "bronze.fsds_sub", "bronze.fsds_pre", "bronze.fsds_num", "bronze.fsds_tag"
    }
    assert len(grouped["bronze.fsds_num"]) == 1
    row = grouped["bronze.fsds_num"][0]
    assert row["tag"].startswith("Amortization")
    assert row["segments"] == "EquityComponents=AdditionalPaidInCapital;"
    assert row["value"] == 260000000.0
    assert row["ddate"].isoformat() == "2026-06-30"


def test_fsnds_parser_reads_going_concern_text(tmp_path):
    values = {
        "bronze.fsnds_sub": {
            "adsh": "0001062993-26-000180", "cik": 1062993, "name": "Issuer",
            "sic": 1000, "fye": "1231", "form": "10-Q", "period": "20251130",
            "fy": 2025, "fp": "Q3", "filed": "20260102",
            "accepted": "2026-01-02 16:16:00.0", "instance": "x.xml",
            "pubfloatusd": 1.0, "floatdate": "20251231",
            "floataxis": "", "floatmems": "",
        },
        "bronze.fsnds_tag": {
            "tag": "SubstantialDoubtAboutGoingConcernTextBlock",
            "version": "us-gaap/2025", "custom": 0, "datatype": "textblock",
            "tlabel": "Going Concern", "doc": "",
        },
        "bronze.fsnds_dim": {"dimhash": "0x0", "segments": "", "segt": 0},
        "bronze.fsnds_num": {
            "adsh": "0001062993-26-000180", "tag": "Assets", "version": "us-gaap/2025",
            "ddate": "20251130", "qtrs": 0, "uom": "USD", "dimh": "0x0",
            "iprx": 0, "value": 100.0, "footnote": "", "footlen": 0, "dimn": 0,
            "coreg": "", "durp": 0.0, "datp": 0.0, "dcml": -3,
        },
        "bronze.fsnds_txt": {
            "adsh": "0001062993-26-000180",
            "tag": "SubstantialDoubtAboutGoingConcernTextBlock",
            "version": "us-gaap/2025", "ddate": "20251130", "qtrs": 1, "iprx": 0,
            "lang": "en-US", "dcml": -3, "durp": 0.0, "datp": 0.0,
            "dimh": "0x0", "dimn": 0, "coreg": "", "escaped": 0, "srclen": 100,
            "txtlen": 90, "footnote": "", "footlen": 0, "context": "c-1",
            "value": "There is substantial doubt about going concern.",
        },
        "bronze.fsnds_ren": {
            "adsh": "0001062993-26-000180", "report": 7, "rfile": "H",
            "menucat": "N", "shortname": "Going Concern", "longname": "Going Concern",
            "roleuri": "http://x/role/GoingConcern", "parentroleuri": "",
            "parentreport": 0, "ultparentrpt": 0,
        },
        "bronze.fsnds_pre": {
            "adsh": "0001062993-26-000180", "report": 7, "line": 1, "stmt": "",
            "inpth": 0, "tag": "SubstantialDoubtAboutGoingConcernTextBlock",
            "version": "us-gaap/2025", "prole": "terseLabel",
            "plabel": "Going Concern", "negating": 0,
        },
        "bronze.fsnds_cal": {
            "adsh": "0001062993-26-000180", "grp": 1, "arc": 1,
            "ptag": "Assets", "pversion": "us-gaap/2025",
            "ctag": "AssetsCurrent", "cversion": "us-gaap/2025",
            "roleuri": "", "parentroleuri": "", "parentreport": 0, "ultparentrpt": 0,
        },
    }
    files = {bronze._FSNDS_TABLES[t]: _tsv(t, v) for t, v in values.items()}
    path = _zip(tmp_path / "fsnds.zip", files)

    grouped = {}
    for table, row in bronze.iter_fsnds(path, "m1"):
        grouped.setdefault(table, []).append(row)

    assert set(grouped) == set(values)
    text = grouped["bronze.fsnds_txt"][0]["value"]
    assert "substantial doubt" in text.lower()
    assert grouped["bronze.fsnds_ren"][0]["shortname"] == "Going Concern"
    assert grouped["bronze.fsnds_num"][0]["ddate"].isoformat() == "2025-11-30"


def test_insider_parser_maps_headers(tmp_path):
    values = {
        "bronze.insider_submission": {
            "ACCESSION_NUMBER": "0000002488-26-000123", "FILING_DATE": "31-JUL-2026",
            "PERIOD_OF_REPORT": "29-JUL-2026", "DOCUMENT_TYPE": "4",
            "ISSUERCIK": "2488", "ISSUERNAME": "AMD", "ISSUERTRADINGSYMBOL": "AMD",
            "AFF10B5ONE": "0", "FORM4_TRANS_REPORTED": "1",
        },
        "bronze.insider_owner": {
            "ACCESSION_NUMBER": "0000002488-26-000123", "RPTOWNERCIK": "1",
            "RPTOWNERNAME": "Insider", "RPTOWNER_RELATIONSHIP": "Director",
            "RPTOWNER_TITLE": "Director",
        },
        "bronze.insider_nonderiv_trans": {
            "ACCESSION_NUMBER": "0000002488-26-000123", "NONDERIV_TRANS_SK": "1",
            "SECURITY_TITLE": "Common Stock", "TRANS_DATE": "28-JUL-2026",
            "TRANS_CODE": "P", "TRANS_SHARES": "100", "TRANS_PRICEPERSHARE": "10.5",
            "TRANS_ACQUIRED_DISP_CD": "A", "SHRS_OWND_FOLWNG_TRANS": "200",
            "DIRECT_INDIRECT_OWNERSHIP": "D", "NATURE_OF_OWNERSHIP": "",
        },
        "bronze.insider_nonderiv_holding": {
            "ACCESSION_NUMBER": "0000002488-26-000123", "NONDERIV_HOLDING_SK": "1",
            "SECURITY_TITLE": "Common Stock", "SHRS_OWND_FOLWNG_TRANS": "200",
            "DIRECT_INDIRECT_OWNERSHIP": "D", "NATURE_OF_OWNERSHIP": "",
        },
        "bronze.insider_deriv_trans": {
            "ACCESSION_NUMBER": "0000002488-26-000123", "DERIV_TRANS_SK": "1",
            "SECURITY_TITLE": "Option", "CONV_EXERCISE_PRICE": "5",
            "TRANS_DATE": "28-JUL-2026", "TRANS_CODE": "M", "TRANS_SHARES": "10",
            "TRANS_TOTAL_VALUE": "50", "TRANS_PRICEPERSHARE": "5",
            "TRANS_ACQUIRED_DISP_CD": "A", "SHRS_OWND_FOLWNG_TRANS": "10",
            "DIRECT_INDIRECT_OWNERSHIP": "D", "NATURE_OF_OWNERSHIP": "",
        },
        "bronze.insider_deriv_holding": {
            "ACCESSION_NUMBER": "0000002488-26-000123", "DERIV_HOLDING_SK": "1",
            "SECURITY_TITLE": "Option", "CONV_EXERCISE_PRICE": "5",
            "SHRS_OWND_FOLWNG_TRANS": "10", "DIRECT_INDIRECT_OWNERSHIP": "D",
            "NATURE_OF_OWNERSHIP": "",
        },
    }
    files = {bronze._INSIDER_TABLES[t]: _tsv(t, v) for t, v in values.items()}
    path = _zip(tmp_path / "insider.zip", files)

    grouped = {}
    for table, row in bronze.iter_insider(path, "m1"):
        grouped.setdefault(table, []).append(row)

    assert set(grouped) == set(values)
    submission = grouped["bronze.insider_submission"][0]
    assert submission["issuer_cik"] == 2488
    assert submission["filing_date"].isoformat() == "2026-07-31"
    tx = grouped["bronze.insider_nonderiv_trans"][0]
    assert tx["trans_code"] == "P"
    assert tx["trans_shares"] == 100.0
    assert tx["trans_priceper_share"] == 10.5

    direct = list(bronze.iter_zip_table(
        path, "bronze.insider_nonderiv_trans", "NONDERIV_TRANS.tsv", "m1"
    ))
    assert direct[0]["accession"] == "0000002488-26-000123"
    assert direct[0]["trans_code"] == "P"


def test_13f_parser_maps_headers(tmp_path):
    values = {
        "bronze.f13_submission": {
            "ACCESSION_NUMBER": "0001721242-26-000005", "FILING_DATE": "31-JUL-2026",
            "SUBMISSIONTYPE": "13F-HR", "CIK": "0001721242",
            "PERIODOFREPORT": "30-JUN-2026",
        },
        "bronze.f13_coverpage": {
            "ACCESSION_NUMBER": "0001721242-26-000005",
            "REPORTCALENDARORQUARTER": "30-JUN-2026", "ISAMENDMENT": "",
            "AMENDMENTNO": "", "AMENDMENTTYPE": "",
            "FILINGMANAGER_NAME": "Manager LLC", "REPORTTYPE": "13F HOLDINGS REPORT",
            "FORM13FFILENUMBER": "028-00000",
        },
        "bronze.f13_infotable": {
            "ACCESSION_NUMBER": "0001721242-26-000005", "INFOTABLE_SK": "1",
            "NAMEOFISSUER": "CARDINAL HEALTH INC", "TITLEOFCLASS": "COM",
            "CUSIP": "14149Y108", "FIGI": "", "VALUE": "388237",
            "SSHPRNAMT": "5250", "SSHPRNAMTTYPE": "SH", "PUTCALL": "",
            "INVESTMENTDISCRETION": "SOLE", "OTHERMANAGER": "",
            "VOTING_AUTH_SOLE": "5250", "VOTING_AUTH_SHARED": "0",
            "VOTING_AUTH_NONE": "0",
        },
        "bronze.f13_othermanager": {
            "ACCESSION_NUMBER": "0001721242-26-000005", "OTHERMANAGER_SK": "1",
            "CIK": "0000872259", "FORM13FFILENUMBER": "028-02825",
            "CRDNUMBER": "", "SECFILENUMBER": "", "NAME": "Bahl & Gaynor LLC",
        },
        "bronze.f13_summarypage": {
            "ACCESSION_NUMBER": "0001721242-26-000005",
            "OTHERINCLUDEDMANAGERSCOUNT": "0", "TABLEENTRYTOTAL": "91",
            "TABLEVALUETOTAL": "147088596", "ISCONFIDENTIALOMITTED": "N",
        },
    }
    files = {bronze._F13_TABLES[t]: _tsv(t, v) for t, v in values.items()}
    path = _zip(tmp_path / "f13.zip", files)

    grouped = {}
    for table, row in bronze.iter_f13(path, "m1"):
        grouped.setdefault(table, []).append(row)

    assert set(grouped) == set(values)
    submission = grouped["bronze.f13_submission"][0]
    assert submission["manager_cik"] == 1721242
    assert submission["period_of_report"].isoformat() == "2026-06-30"
    info = grouped["bronze.f13_infotable"][0]
    assert info["cusip"] == "14149Y108"
    assert info["value"] == 388237.0
    assert grouped["bronze.f13_coverpage"][0]["filing_manager_name"] == "Manager LLC"


def test_schema_columns_match_rows():
    assert len(BRONZE_SCHEMAS) == 26
    for table, cols in BRONZE_SCHEMAS.items():
        assert cols, table
        assert cols[-1].name == "manifest_id", table
        assert len({c.name for c in cols}) == len(cols), table


def test_resolve_bronze_table_accepts_qualified_and_two_part_names():
    delta, key = bronze.resolve_bronze_table(f"{SETTINGS.catalog}.bronze.cf_fact")
    assert delta == f"{SETTINGS.catalog}.bronze.cf_fact"
    assert key == "bronze.cf_fact"

    delta, key = bronze.resolve_bronze_table("bronze.fsds_num")
    assert delta == f"{SETTINGS.catalog}.bronze.fsds_num"
    assert key == "bronze.fsds_num"


def test_resolve_bronze_table_rejects_unknown_table():
    with pytest.raises(KeyError, match="unknown bronze table"):
        bronze.resolve_bronze_table(f"{SETTINGS.catalog}.bronze.nope")


def test_in_shard_partitions_names_without_overlap():
    names = [f"companyfacts/CIK{i:010d}.json" for i in range(50)]
    for count in (1, 2, 5, 8):
        seen = []
        for index in range(count):
            shard = (index, count)
            hit = [name for name in names if bronze.in_shard(name, shard)]
            assert all(bronze.in_shard(name, shard) for name in hit)
            seen.extend(hit)
        assert sorted(seen) == sorted(names)


def test_shard_items_filters_tables():
    items = bronze.shard_items(bronze._FSDS_TABLES, (0, 4))
    assert 0 < len(items) <= len(bronze._FSDS_TABLES)
    assert all(bronze.in_shard(table, (0, 4)) for table, _ in items)


def test_companyfacts_shards_partition_members(tmp_path):
    members = {}
    for index in range(12):
        payload = {
            "cik": index + 1,
            "entityName": f"C{index}",
            "facts": {"us-gaap": {"Revenues": {"units": {"USD": [{
                "start": "2025-01-01", "end": "2025-12-31",
                "val": float(index + 1), "accn": f"a{index}",
                "form": "10-K", "filed": "2026-02-01",
            }]}}}},
        }
        members[f"CIK{index + 1:010d}.json"] = json.dumps(payload)
    path = _zip(tmp_path / "cf.zip", members)

    full = list(bronze.iter_companyfacts(path, "m1"))
    for count in (2, 5):
        sharded = []
        for index in range(count):
            sharded.extend(bronze.iter_companyfacts(
                path, "m1", shard=(index, count)))
        assert sorted(r["accn"] for r in sharded) == sorted(r["accn"] for r in full)


def test_is_fsds_name():
    assert bronze.is_fsds_name("2026q3.zip")
    assert not bronze.is_fsds_name("2026q3_notes.zip")
    assert not bronze.is_fsds_name("01jun2026-31aug2026_form13f.zip")
    assert not bronze.is_fsds_name("2026q3_form345.zip")