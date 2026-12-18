"""Ops metadata: run log and download manifest.

In Databricks, rows are appended to ``ops.run_log`` / ``ops.manifest``.
Outside Databricks (tests/dry runs) the same rows are appended to JSON files.
"""

from __future__ import annotations

import json
import os
from contextlib import contextmanager
from dataclasses import dataclass, asdict
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional

CATALOG = os.getenv("SEC_CATALOG", "sec")
OPS_SCHEMA = f"{CATALOG}.ops"
RUN_LOG_TABLE = f"{OPS_SCHEMA}.run_log"
MANIFEST_TABLE = f"{OPS_SCHEMA}.manifest"

RUN_LOG_COLUMNS = (
    "run_id", "job", "task", "started", "ended", "rows_in", "rows_out",
    "status", "manifest_id", "error",
)
MANIFEST_COLUMNS = (
    "manifest_id", "file_name", "source", "url", "last_modified",
    "content_length", "etag", "sha256", "downloaded_at", "status",
    "parse_status",
)


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _naive_utc(value: datetime) -> datetime:
    if value.tzinfo is not None:
        value = value.astimezone(timezone.utc).replace(tzinfo=None)
    return value


def _parse_ts(value: Any) -> Optional[datetime]:
    """Accept ISO strings, HTTP dates, or datetime values."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return _naive_utc(value)
    s = str(value).strip()
    if not s:
        return None
    try:
        return _naive_utc(datetime.fromisoformat(s.replace("Z", "+00:00")))
    except ValueError:
        pass
    try:
        return _naive_utc(parsedate_to_datetime(s))
    except (TypeError, ValueError):
        return None


def _run_log_schema():
    from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType
    return StructType([
        StructField("run_id", StringType(), True),
        StructField("job", StringType(), True),
        StructField("task", StringType(), True),
        StructField("started", TimestampType(), True),
        StructField("ended", TimestampType(), True),
        StructField("rows_in", LongType(), True),
        StructField("rows_out", LongType(), True),
        StructField("status", StringType(), True),
        StructField("manifest_id", StringType(), True),
        StructField("error", StringType(), True),
    ])


def _manifest_schema():
    from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType
    return StructType([
        StructField("manifest_id", StringType(), True),
        StructField("file_name", StringType(), True),
        StructField("source", StringType(), True),
        StructField("url", StringType(), True),
        StructField("last_modified", TimestampType(), True),
        StructField("content_length", LongType(), True),
        StructField("etag", StringType(), True),
        StructField("sha256", StringType(), True),
        StructField("downloaded_at", TimestampType(), True),
        StructField("status", StringType(), True),
        StructField("parse_status", StringType(), True),
    ])


def _create_df(spark, rows, schema_fn):
    """Use an explicit schema when pyspark is available; tests can omit it."""
    try:
        return spark.createDataFrame(rows, schema=schema_fn())
    except ImportError:
        return spark.createDataFrame(rows)


def _manifest_row(row: Dict[str, Any]) -> Dict[str, Any]:
    out = dict(row)
    out["manifest_id"] = None if row.get("manifest_id") is None else str(row["manifest_id"])
    out["file_name"] = None if row.get("file_name") is None else str(row["file_name"])
    out["source"] = None if row.get("source") is None else str(row["source"])
    out["url"] = None if row.get("url") is None else str(row["url"])
    out["last_modified"] = _parse_ts(row.get("last_modified"))
    out["content_length"] = (int(row["content_length"])
                             if row.get("content_length") is not None else None)
    out["etag"] = None if row.get("etag") is None else str(row["etag"])
    out["sha256"] = None if row.get("sha256") is None else str(row["sha256"])
    out["downloaded_at"] = _parse_ts(row.get("downloaded_at"))
    out["status"] = None if row.get("status") is None else str(row["status"])
    out["parse_status"] = (None if row.get("parse_status") is None
                           else str(row["parse_status"]))
    return out


def ensure_ops_tables(spark) -> None:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {OPS_SCHEMA}")
    spark.sql(
        f"""CREATE TABLE IF NOT EXISTS {RUN_LOG_TABLE} (
          run_id STRING, job STRING, task STRING, started TIMESTAMP,
          ended TIMESTAMP, rows_in BIGINT, rows_out BIGINT, status STRING,
          manifest_id STRING, error STRING
        ) USING DELTA"""
    )
    spark.sql(
        f"""CREATE TABLE IF NOT EXISTS {MANIFEST_TABLE} (
          manifest_id STRING, file_name STRING, source STRING, url STRING,
          last_modified TIMESTAMP, content_length BIGINT, etag STRING,
          sha256 STRING, downloaded_at TIMESTAMP, status STRING,
          parse_status STRING
        ) USING DELTA"""
    )


def _run_log_row(row: Dict[str, Any]) -> Dict[str, Any]:
    row = dict(row)
    row["started"] = _parse_ts(row.get("started"))
    row["ended"] = _parse_ts(row.get("ended"))
    row["rows_in"] = int(row.get("rows_in") or 0)
    row["rows_out"] = int(row.get("rows_out") or 0)
    return row


def _append(spark, table: str, row: Dict[str, Any], json_path: Optional[Path]) -> None:
    if spark is not None:
        _create_df(spark, [_run_log_row(row)], _run_log_schema).write.mode(
            "append").saveAsTable(table)
        return
    path = json_path or Path(os.getenv("OPS_JSON_PATH", "data/ops.json"))
    path.parent.mkdir(parents=True, exist_ok=True)
    existing: List[Dict[str, Any]] = []
    if path.exists():
        try:
            existing = json.loads(path.read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            existing = []
    existing.append({"table": table, **row})
    path.write_text(json.dumps(existing, indent=2, default=str), encoding="utf-8")


class RunLog:
    """Run-scoped run_log buffer (plan Phase 2 / M10).

    Stages add their row here; ``flush`` writes all rows in ONE Delta commit (or
    one JSON write outside Databricks) instead of one commit per stage. Same rows,
    fewer commits. Flush in a ``finally`` so a failed stage still logs.
    """

    def __init__(self) -> None:
        self.rows: List[Dict[str, Any]] = []

    def add(self, row: Dict[str, Any]) -> None:
        self.rows.append(row)

    def flush(self, spark=None, json_path: Optional[Path] = None) -> int:
        if not self.rows:
            return 0
        n = len(self.rows)
        if spark is not None:
            normalized = [_run_log_row(r) for r in self.rows]
            _create_df(spark, normalized, _run_log_schema).write.mode(
                "append").saveAsTable(RUN_LOG_TABLE)
        else:
            path = json_path or Path(os.getenv("OPS_JSON_PATH", "data/ops.json"))
            path.parent.mkdir(parents=True, exist_ok=True)
            existing: List[Dict[str, Any]] = []
            if path.exists():
                try:
                    existing = json.loads(path.read_text(encoding="utf-8"))
                except json.JSONDecodeError:
                    existing = []
            existing.extend({"table": RUN_LOG_TABLE, **r} for r in self.rows)
            path.write_text(json.dumps(existing, indent=2, default=str), encoding="utf-8")
        self.rows = []
        return n


@dataclass
class StageResult:
    rows_in: int = 0
    rows_out: int = 0
    status: str = "success"
    error: Optional[str] = None


def failure_counter(spark=None, name: str = "failures"):
    """Best-effort per-entity failure accumulator for Arrow UDFs.

    Spark Connect sessions may not expose ``sparkContext``; return ``None``
    then so the stage still runs (individual failures remain logged by the
    UDF). Accumulator counts are advisory under task retries.
    """
    if spark is None:
        return None
    try:
        # PySpark signature: accumulator(value, accum_param=None); there is
        # no name argument (the label below is informational).
        return spark.sparkContext.accumulator(0)
    except Exception:
        return None


def counter_add(accumulator, n: int = 1) -> None:
    """Best-effort accumulator update; never fails the calling UDF."""
    try:
        if accumulator is not None:
            accumulator.add(n)
    except Exception:
        pass


def counter_value(accumulator) -> int:
    """Read an accumulator, returning 0 if it is absent/unreadable."""
    try:
        return int(accumulator.value) if accumulator is not None else 0
    except Exception:
        return 0


def failure_threshold(failed, total, *, floor: int = 10,
                      ratio: float = 0.05) -> bool:
    """True when per-entity failures are high enough to fail the stage."""
    try:
        failed, total = int(failed), int(total)
    except (TypeError, ValueError):
        return False
    return failed > 0 and total > 0 and failed > max(floor, int(total * ratio))


@contextmanager
def stage(
    *,
    run_id: str,
    job: str,
    task: str,
    spark=None,
    manifest_id: Optional[str] = None,
    json_path: Optional[Path] = None,
    run_log=None,
):
    """Context manager that records one ops.run_log row.

    With ``run_log`` (a RunLog buffer) the row is buffered for a single
    end-of-run flush; without it, the row is appended immediately (unchanged).
    """
    started = _utcnow()
    result = StageResult()
    try:
        yield result
    except Exception as exc:
        result.status = "failed"
        result.error = str(exc)
        raise
    finally:
        row = {
            "run_id": run_id,
            "job": job,
            "task": task,
            "started": started,
            "ended": _utcnow(),
            "rows_in": int(result.rows_in),
            "rows_out": int(result.rows_out),
            "status": result.status,
            "manifest_id": manifest_id,
            "error": result.error,
        }
        if run_log is not None:
            run_log.add(row)
        else:
            _append(spark, RUN_LOG_TABLE, row, json_path)


def write_manifest(entries: Iterable[Dict[str, Any]], *, spark=None,
                   json_path: Optional[Path] = None) -> int:
    rows = list(entries)
    if spark is not None:
        if rows:
            normalized = [_manifest_row(r) for r in rows]
            _create_df(spark, normalized, _manifest_schema).write.mode(
                "append").saveAsTable(MANIFEST_TABLE)
        return len(rows)
    path = json_path or Path(os.getenv("OPS_MANIFEST_PATH", "data/manifest.json"))
    path.parent.mkdir(parents=True, exist_ok=True)
    existing: List[Dict[str, Any]] = []
    if path.exists():
        try:
            existing = json.loads(path.read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            existing = []
    existing.extend(rows)
    path.write_text(json.dumps(existing, indent=2, default=str), encoding="utf-8")
    return len(rows)


def new_run_id() -> str:
    return _utcnow().strftime("run-%Y%m%dT%H%M%SZ")