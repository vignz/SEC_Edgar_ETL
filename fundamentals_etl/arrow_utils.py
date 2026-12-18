"""Arrow batch helpers for ``groupBy(...).applyInPandas`` outputs.

The per-key kernels return plain Python dicts. Building the result with
``pd.DataFrame(rows, columns=...)`` alone leaves all-null columns as Arrow
null type, which fails Spark's declared-schema enforcement (an issuer with no
transactions, for example, yields empty DATE columns). Each column is therefore
constructed as an explicit Arrow-backed pandas series so the batch types always
match the Spark schema.
"""

from __future__ import annotations

import math
from typing import Any, Dict, Iterable, List, Mapping

import pandas as pd
import pyarrow as pa

_ARROW_TYPES = {
    "string": pa.string(),
    "bigint": pa.int64(),
    "int": pa.int32(),
    "double": pa.float64(),
    "date": pa.date32(),
    "timestamp": pa.timestamp("us"),
    "boolean": pa.bool_(),
    "array<string>": pa.list_(pa.string()),
}


def _string_list(value: Any):
    """Normalize a list column cell; pandas uses None/NaN/pd.NA for missing."""
    if value is None or value is pd.NA:
        return None
    if isinstance(value, float) and math.isnan(value):
        return None
    return [str(v) for v in value]


def frame(rows: Iterable[Dict[str, Any]], columns: List[str],
          dtypes: Mapping[str, str]) -> pd.DataFrame:
    """Return a DataFrame shaped for an applyInPandas batch.

    ``dtypes`` maps column name -> Spark ``dataType.simpleString()``.
    """
    source = pd.DataFrame(list(rows), columns=columns)
    data: Dict[str, pd.Series] = {}
    for name in columns:
        dtype = dtypes.get(name, "string")
        values = source[name]
        if dtype == "date":
            values = pd.to_datetime(values, errors="coerce").dt.date
        elif dtype == "timestamp":
            values = pd.to_datetime(values, errors="coerce")
        elif dtype == "double":
            values = pd.to_numeric(values, errors="coerce").astype("float64")
        elif dtype in ("bigint", "int"):
            values = pd.to_numeric(values, errors="coerce").astype("Int64")
        elif dtype == "boolean":
            values = values.astype("boolean")
        elif dtype == "array<string>":
            values = values.apply(_string_list)
        else:
            values = values.astype("string")
        arrow = pa.array(values, type=_ARROW_TYPES.get(dtype, pa.string()),
                         from_pandas=True)
        data[name] = pd.Series(pd.arrays.ArrowExtensionArray(arrow),
                               index=source.index)
    return pd.DataFrame(data, index=source.index)[columns]