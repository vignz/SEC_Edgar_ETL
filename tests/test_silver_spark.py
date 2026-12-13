"""Phase 3 native-silver parity gate (plan 0.6 oracle / option A).

Runs the native Spark implementation against the FROZEN Python oracle fixtures
and asserts row-for-row equality (null-safe, order-independent). Requires a local
SparkSession + Java 17/21; skips cleanly when unavailable so the offline suite
stays green.

Provision (option A):
  - portable JDK 17 in ~/.jdks/jdk-17*  (auto-detected below)
  - uv pip install "pyspark==4.0.1"
"""

import json
import os
import sys
from datetime import date
from pathlib import Path

import pytest

pytest.importorskip("pyspark")

from fundamentals_etl import silver_spark  # noqa: E402
from fundamentals_etl.schemas import to_spark_schema  # noqa: E402
from parity_utils import assert_rows_equal, parse_date_columns  # noqa: E402

FIXTURE = Path(__file__).resolve().parent / "fixtures" / "oracle" / "silver_cases.json"
DATA = json.loads(FIXTURE.read_text(encoding="utf-8"))

HIST_KEYS = ["cik", "taxonomy", "tag", "unit", "end_date", "period_type", "accn", "source"]
CUR_KEYS = ["cik", "taxonomy", "tag", "unit", "end_date", "period_type"]
IDX_KEYS = ["cik", "period_end", "period_type"]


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
        # On a Databricks cluster use the active session; do NOT force local
        # mode, override Java/PYSPARK_PYTHON, or stop the shared session.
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
            s = (SparkSession.builder.master("local[2]").appName("silver-parity")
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


def _bronze_df(spark, table, rows, date_cols):
    schema = to_spark_schema(table)
    cols = [f.name for f in schema.fields]
    parsed = parse_date_columns(rows, date_cols)
    full = [{c: r.get(c) for c in cols} for r in parsed]
    return spark.createDataFrame(full, schema=schema)


@pytest.mark.parametrize("case", DATA["cases"], ids=[c["name"] for c in DATA["cases"]])
def test_native_silver_matches_oracle(spark, case):
    cf = _bronze_df(spark, "bronze.cf_fact", case["cf_rows"], ["start_date", "end_date", "filed"])
    num = _bronze_df(spark, "bronze.fsds_num", case["num_rows"], ["ddate"])
    sub = _bronze_df(spark, "bronze.fsds_sub", case["sub_rows"], ["filed"])
    cutoff = date.fromisoformat(case["min_end_date"]) if case["min_end_date"] else None

    hist, cur, idx = silver_spark.silver_frames(cf, num, sub, cutoff)
    exp = case["expected"]
    assert_rows_equal([r.asDict() for r in hist.collect()], exp["fact_history"],
                      HIST_KEYS, label=f"{case['name']}.history")
    assert_rows_equal([r.asDict() for r in cur.collect()], exp["fact_current"],
                      CUR_KEYS, label=f"{case['name']}.current")
    assert_rows_equal([r.asDict() for r in idx.collect()], exp["period_index"],
                      IDX_KEYS, label=f"{case['name']}.index")


def test_native_output_columns_match_ddl(spark):
    case = DATA["cases"][0]
    cf = _bronze_df(spark, "bronze.cf_fact", case["cf_rows"], ["start_date", "end_date", "filed"])
    num = _bronze_df(spark, "bronze.fsds_num", case["num_rows"], ["ddate"])
    sub = _bronze_df(spark, "bronze.fsds_sub", case["sub_rows"], ["filed"])
    hist, cur, idx = silver_spark.silver_frames(cf, num, sub, None)
    for df, table in ((hist, "silver.fact_history"), (cur, "silver.fact_current"),
                      (idx, "silver.period_index")):
        assert [f.name for f in df.schema.fields] == [c.name for c in to_spark_schema(table).fields]
