"""Phase 4 canonical Arrow parity gate.

The kernel (canonical.canonicalize_cik) is unchanged; this proves the Arrow
distribution + JSON round-trip reproduces it exactly. Inputs are the frozen silver
oracle's fact_current / period_index per case; expected is canonicalize_cik run
directly on those same rows. Runs on Databricks (cluster session) or local Spark
with Java 17/21 + pyarrow; skips cleanly otherwise.
"""

import json
import os
import sys
from pathlib import Path

import pytest

pytest.importorskip("pyspark")
pytest.importorskip("pyarrow")

from fundamentals_etl import canonical, canonical_spark  # noqa: E402
from fundamentals_etl.schemas import to_spark_schema  # noqa: E402
from parity_utils import assert_rows_equal, parse_date_columns  # noqa: E402

FIXTURE = Path(__file__).resolve().parent / "fixtures" / "oracle" / "silver_cases.json"
DATA = json.loads(FIXTURE.read_text(encoding="utf-8"))
CANON_KEYS = ["cik", "period_end", "metric"]
CANON_SCHEMA = to_spark_schema("silver.canonical_metric")


def _jdk17():
    base = Path.home() / ".jdks"
    if base.exists():
        for d in sorted(base.glob("jdk-17*")):
            if (d / "bin" / "java.exe").exists():
                return d
    return None


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    from pyspark.sql import SparkSession

    created = False
    if os.getenv("DATABRICKS_RUNTIME_VERSION"):
        s = SparkSession.builder.getOrCreate()
    else:
        jdk = _jdk17()
        if jdk:
            os.environ["JAVA_HOME"] = str(jdk)
            os.environ["PATH"] = str(jdk / "bin") + os.pathsep + os.environ.get("PATH", "")
        os.environ["PYSPARK_PYTHON"] = sys.executable
        os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
        warehouse = tmp_path_factory.mktemp("warehouse")
        try:
            s = (SparkSession.builder.master("local[2]").appName("canonical-parity")
                 .config("spark.sql.session.timeZone", "UTC")
                 .config("spark.ui.enabled", "false")
                 .config("spark.sql.shuffle.partitions", "4")
                 .config("spark.driver.host", "127.0.0.1")
                 .config("spark.driver.bindAddress", "127.0.0.1")
                 .config("spark.sql.warehouse.dir", str(warehouse))
                 .getOrCreate())
            s.sparkContext.setLogLevel("ERROR")
            created = True
        except Exception as exc:
            pytest.skip(f"local Spark unavailable (Java 17/21 + working Python workers): {exc}")
    yield s
    if created:
        s.stop()


def _df(spark, table, rows, date_cols):
    schema = to_spark_schema(table)
    cols = [f.name for f in schema.fields]
    parsed = parse_date_columns(rows, date_cols)
    return spark.createDataFrame([{c: r.get(c) for c in cols} for r in parsed], schema=schema)


@pytest.mark.parametrize("case", DATA["cases"], ids=[c["name"] for c in DATA["cases"]])
def test_arrow_canonical_matches_kernel(spark, case):
    fc = case["expected"]["fact_current"]
    pi = case["expected"]["period_index"]
    cik = int(fc[0]["cik"]) if fc else (int(pi[0]["cik"]) if pi else 1)
    expected = canonical.canonicalize_cik(cik, fc, pi)

    fc_df = _df(spark, "silver.fact_current", fc, ["start_date", "end_date", "filed"])
    pi_df = _df(spark, "silver.period_index", pi, ["period_end", "filed"])
    out = canonical_spark.canonical_frame(fc_df, pi_df, CANON_SCHEMA, cutoff=None)
    actual = [r.asDict() for r in out.collect()]
    assert_rows_equal(actual, expected, CANON_KEYS, label=f"{case['name']}.canonical")


def test_native_types_not_numpy_strings(spark):
    # The JSON round-trip must yield native ints (fiscal_year), not "2026" strings,
    # and attempted_tags must be a list. Guards the numpy/Timestamp trap.
    case = next(c for c in DATA["cases"] if c["expected"]["fact_current"])
    fc = case["expected"]["fact_current"]
    pi = case["expected"]["period_index"]
    fc_df = _df(spark, "silver.fact_current", fc, ["start_date", "end_date", "filed"])
    pi_df = _df(spark, "silver.period_index", pi, ["period_end", "filed"])
    rows = [r.asDict() for r in canonical_spark.canonical_frame(fc_df, pi_df, CANON_SCHEMA).collect()]
    assert rows, "expected non-empty canonical output"
    fy = [r["fiscal_year"] for r in rows if r["fiscal_year"] is not None]
    assert fy and all(isinstance(v, int) and not isinstance(v, str) for v in fy)
    assert all(isinstance(r["attempted_tags"], list) for r in rows)
    assert [f.name for f in canonical_spark.canonical_frame(fc_df, pi_df, CANON_SCHEMA).schema.fields] == \
           [c.name for c in CANON_SCHEMA.fields]
