"""Arrow batch typing guards for applyInPandas outputs.

The kernels return Python values (ISO date strings, numeric strings, lists).
applyInPandas requires the returned pandas batch to match the declared Spark
schema, so these tests pin the Arrow types produced by ``arrow_utils.frame``.
"""

import pyarrow as pa

from fundamentals_etl.arrow_utils import frame
from fundamentals_etl.schemas import resolve_schema


def _schema(table):
    cols = [c.name for c in resolve_schema(table)]
    dtypes = {c.name: c.dtype for c in resolve_schema(table)}
    return cols, dtypes


def _arrow(table, rows):
    cols, dtypes = _schema(table)
    df = frame(rows, cols, dtypes)
    sch = {f.name: str(f.type)
           for f in pa.Table.from_pandas(df, preserve_index=False).schema}
    return df, sch


def test_canonical_batch_types_match_ddl():
    row = {
        "cik": 1, "period_end": "2025-12-31", "metric": "revenue",
        "value": 100.0, "unit": "USD", "metric_period_end": "2025-12-31",
        "fiscal_year": "2025",  # numeric string from the kernel is acceptable
        "fiscal_period": "FY", "form": "10-K", "filed_date": "2026-02-01",
        "accession_number": "a1", "source_tag": "Revenues",
        "is_derived": False, "null_reason": None,
        "attempted_tags": ["Revenues", "SalesRevenueNet"],
        "scale": 1, "meta": None,
    }
    df, sch = _arrow("silver.canonical_metric", [row])
    assert sch["period_end"] == "date32[day]"
    assert sch["metric_period_end"] == "date32[day]"
    assert sch["filed_date"] == "date32[day]"
    assert sch["fiscal_year"] == "int32"
    assert sch["scale"] == "int32"
    assert sch["value"] == "double"
    assert sch["is_derived"] == "bool"
    assert sch["attempted_tags"] == "list<item: string>"
    assert df.iloc[0]["fiscal_year"] == 2025
    assert df.iloc[0]["attempted_tags"] == ["Revenues", "SalesRevenueNet"]


def test_empty_batches_have_no_arrow_null_columns():
    for table in ("silver.canonical_metric", "silver.filing_notes",
                  "silver.insider_txn"):
        _, sch = _arrow(table, [])
        assert "null" not in sch.values(), table
        assert "date32[day]" in sch.values(), table