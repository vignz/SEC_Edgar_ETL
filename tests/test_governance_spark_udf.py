"""Parity guard for the insider Spark UDF batch builder.

Feeds the Arrow batch the same prefixed rows the per-CIK loop collects and
asserts ``governance.insider_rows`` output is unchanged.
"""

import pandas as pd

from fundamentals_etl import governance, governance_spark
from fundamentals_etl.schemas import resolve_schema

COLS = [c.name for c in resolve_schema("silver.insider_txn")]
DTYPES = {c.name: c.dtype for c in resolve_schema("silver.insider_txn")}

SUB = {
    "accession": "A1", "filing_date": "2025-03-01", "period_of_report": "2025-02-28",
    "document_type": "4", "issuer_cik": 1, "issuer_name": "Acme Inc.",
    "issuer_trading_symbol": "ACME", "aff10b5one": 1,
    "form4_trans_reported": 1, "manifest_id": "m1",
}
OWNER = {
    "accession": "A1", "owner_cik": "9", "owner_name": "Jane Doe",
    "owner_relationship": "Officer", "owner_title": "CFO", "manifest_id": "m1",
}
NONDERIV = {
    "accession": "A1", "nonderiv_trans_sk": 1, "security_title": "Common Stock",
    "trans_date": "2025-02-28", "trans_code": "P", "trans_shares": 100.0,
    "trans_priceper_share": 10.0, "trans_acquired_disp_cd": "A",
    "shares_owned_following": 1100.0, "direct_indirect": "D",
    "nature_of_ownership": None, "manifest_id": "m1",
}


def _pdf():
    return pd.DataFrame([
        {"_kind": "sub", "_key": 1,
         **{f"sub_{k}": v for k, v in SUB.items()}},
        {"_kind": "owner", "_key": 1,
         **{f"own_{k}": v for k, v in OWNER.items()}},
        {"_kind": "nd", "_key": 1,
         **{f"nd_{k}": v for k, v in NONDERIV.items()}},
    ])


def test_insider_udf_matches_kernel():
    out = governance_spark.build_insider_group(_pdf(), COLS, DTYPES)
    expected = governance.insider_rows(
        [SUB], [OWNER], [NONDERIV], [], target_cik=1, cap=200)

    assert len(out) == len(expected) == 1
    row, exp = out.iloc[0], expected[0]
    for col in ("accession", "issuer_cik", "issuer", "tx_code", "owner",
                "position", "form_type", "source"):
        assert row[col] == exp[col], col
    assert row["shares"] == exp["shares"]
    assert row["price"] == exp["price"]
    assert row["value"] == exp["value"]
    assert row["transaction_date"] == exp["transaction_date"]
    assert row["filing_date"] == exp["filing_date"]
    assert row["is_10b5_1"] is True and exp["is_10b5_1"] is True


def test_insider_udf_empty_group_keeps_schema():
    # A submission with no transactions normalizes to zero rows.
    pdf = pd.DataFrame([
        {"_kind": "sub", "_key": 1,
         **{f"sub_{k}": v for k, v in SUB.items()}},
    ])
    out = governance_spark.build_insider_group(pdf, COLS, DTYPES)
    assert len(out) == 0
    assert list(out.columns) == COLS