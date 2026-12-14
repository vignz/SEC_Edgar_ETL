"""Parity guard for the notes Spark UDF batch builder.

The Spark run() is a thin read/union/groupBy wrapper; the risky part is the
prefix-split and the JSON round-trip inside the Arrow batch. This feeds the UDF
only the columns it carries (as ISO strings), then compares against the old
per-adsh path: ``notes.parse_filing_notes`` called with full bronze-shaped rows
and native ``date`` objects. Any loss of a column or a date-type regression
shows up as a diff.
"""

import json
from datetime import date

import pandas as pd

from fundamentals_etl import notes, notes_spark
from fundamentals_etl.schemas import resolve_schema

COLS = [c.name for c in resolve_schema("silver.filing_notes")]
DTYPES = {c.name: c.dtype for c in resolve_schema("silver.filing_notes")}

SUB = {"cik": 1, "period": date(2025, 12, 31)}
REN = [
    {"report": 1, "shortname": "Segment Information"},
    {"report": 2, "shortname": "Long-term Debt Maturities"},
]
PRE = [
    {"report": 1, "line": 1, "tag": "Revenues", "version": "v1",
     "plabel": "Revenue"},
    {"report": 2, "line": 1, "tag": "Debt2026", "version": "v1",
     "plabel": "2026"},
    {"report": 2, "line": 2, "tag": "Debt2027", "version": "v1",
     "plabel": "2027"},
]
NUM = [
    {"tag": "Revenues", "version": "v1", "ddate": date(2025, 12, 31),
     "qtrs": 4, "dimh": "D1", "value": 100.0},
    {"tag": "Revenues", "version": "v1", "ddate": date(2024, 12, 31),
     "qtrs": 4, "dimh": "D1", "value": 90.0},
    {"tag": "Debt2026", "version": "v1", "ddate": date(2025, 12, 31),
     "qtrs": 0, "dimh": None, "value": 10.0},
    {"tag": "Debt2027", "version": "v1", "ddate": date(2025, 12, 31),
     "qtrs": 0, "dimh": None, "value": 20.0},
]
DIM = [{"dimhash": "D1",
        "segments": "us-gaap:StatementBusinessSegmentsAxis=us-gaap:CloudMember"}]
TXT = [
    {"tag": "GoingConcern", "ddate": date(2025, 12, 31),
     "value": "The company has substantial doubt about its ability to "
              "continue as a going concern."},
    {"tag": "EarningsPerShareTextBlock", "ddate": date(2025, 12, 31),
     "value": "Anti-dilutive shares excluded from diluted EPS totaled "
              "1,000,000 shares."},
]


def _pdf():
    recs = [{"_kind": "sub", "adsh": "A1", "sub_cik": SUB["cik"],
             "sub_period": SUB["period"]}]
    for kind, rows in (("ren", REN), ("pre", PRE), ("num", NUM),
                       ("dim", DIM), ("txt", TXT)):
        recs += [{"_kind": kind, "adsh": "A1",
                  **{f"{kind}_{k}": v for k, v in r.items()}} for r in rows]
    return pd.DataFrame(recs)


def _expected():
    # What the old loop passed: every bronze column, native date objects.
    return notes.filing_notes_row(notes.parse_filing_notes(
        1, SUB["period"], "A1",
        ren_rows=[{**r, "manifest_id": "m1"} for r in REN],
        pre_rows=[{**r, "stmt": "IS", "negating": 0, "manifest_id": "m1"}
                  for r in PRE],
        num_rows=[{**r, "uom": "USD", "manifest_id": "m1"} for r in NUM],
        dim_rows=[{**r, "segt": 0, "manifest_id": "m1"} for r in DIM],
        txt_rows=[{**r, "version": "v1", "manifest_id": "m1"} for r in TXT],
    ))


def test_notes_udf_matches_old_loop_output():
    out = notes_spark.build_notes_group(_pdf(), COLS, DTYPES)
    assert len(out) == 1
    row = out.iloc[0]
    exp = _expected()

    assert row["accession"] == "A1"
    assert row["cik"] == 1
    assert row["period_end"] == date(2025, 12, 31)
    assert row["data_as_of"] == date(2025, 12, 31)
    assert row["source"] == "fsnds"
    for col in ("segments", "debt_maturity", "potential_dilution",
                "narrative_flags"):
        assert json.loads(row[col]) == json.loads(exp[col]), col

    # These ensure the fixture actually exercised the parsing paths.
    assert json.loads(row["segments"])["segments"]
    assert len(json.loads(row["debt_maturity"])["rows"]) == 2
    assert json.loads(row["narrative_flags"])["going_concern"]


def test_notes_udf_handles_missing_period_and_no_dims():
    pdf = pd.DataFrame([
        {"_kind": "sub", "adsh": "A2", "sub_cik": 2, "sub_period": None},
        {"_kind": "ren", "adsh": "A2", "ren_report": 1,
         "ren_shortname": "Balance Sheet"},
        {"_kind": "num", "adsh": "A2", "num_tag": "Cash", "num_version": "v",
         "num_ddate": date(2025, 12, 31), "num_qtrs": 0, "num_dimh": None,
         "num_value": 5.0},
    ])
    out = notes_spark.build_notes_group(pdf, COLS, DTYPES)
    assert len(out) == 1
    assert out.iloc[0]["period_end"] is None or pd.isna(out.iloc[0]["period_end"])