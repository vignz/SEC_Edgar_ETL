"""Regression: timestamp formats with a quoted 'T' literal must not break SQL.

Bug: _try_timestamp embedded the format in F.expr("...'{fmt}'"), so a pattern
like yyyy-MM-dd'T'HH:mm:ss.SSS produced PARSE_SYNTAX_ERROR at 'T' on tables with
a TIMESTAMP column (fsds_sub/fsnds_sub.accepted). Fix passes the format as a
literal column via F.try_to_timestamp. Runs on Databricks; skips without pyspark.
"""

import os
import sys
from datetime import datetime
from pathlib import Path

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import TimestampType  # noqa: E402

from fundamentals_etl import spark_bronze  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    created = False
    if os.getenv("DATABRICKS_RUNTIME_VERSION"):
        s = SparkSession.builder.getOrCreate()
    else:
        for d in sorted((Path.home() / ".jdks").glob("jdk-17*")):
            if (d / "bin" / "java.exe").exists():
                os.environ["JAVA_HOME"] = str(d)
                os.environ["PATH"] = str(d / "bin") + os.pathsep + os.environ.get("PATH", "")
                break
        os.environ["PYSPARK_PYTHON"] = sys.executable
        os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
        try:
            s = (SparkSession.builder.master("local[1]").appName("ts-parse")
                 .config("spark.ui.enabled", "false")
                 .config("spark.driver.host", "127.0.0.1")
                 .getOrCreate())
            created = True
        except Exception as exc:
            pytest.skip(f"local Spark unavailable: {exc}")
    yield s
    if created:
        s.stop()


def test_quoted_T_timestamp_format_parses(spark):
    df = spark.createDataFrame([("2026-08-04T17:40:00.000",)], ["accepted"])
    out = df.select(spark_bronze._try_timestamp("accepted", "yyyy-MM-dd'T'HH:mm:ss.SSS").alias("ts"))
    assert out.first()["ts"] == datetime(2026, 8, 4, 17, 40, 0)


def test_convert_col_timestamp_iso(spark):
    df = spark.createDataFrame([("2026-08-04T17:40:00.0",)], ["accepted"])
    out = df.select(spark_bronze._convert_col("accepted", TimestampType()).alias("ts"))
    assert out.first()["ts"] is not None


def test_native_functions_exist():
    assert hasattr(F, "try_to_timestamp") and hasattr(F, "try_to_date")
