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


def _append(spark, table: str, row: Dict[str, Any], json_path: Optional[Path]) -> None:
    if spark is not None:
        spark.createDataFrame([row]).write.mode("append").saveAsTable(table)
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


@dataclass
class StageResult:
    rows_in: int = 0
    rows_out: int = 0
    status: str = "success"
    error: Optional[str] = None


@contextmanager
def stage(
    *,
    run_id: str,
    job: str,
    task: str,
    spark=None,
    manifest_id: Optional[str] = None,
    json_path: Optional[Path] = None,
):
    """Context manager that records one ops.run_log row."""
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
        _append(spark, RUN_LOG_TABLE, row, json_path)


def write_manifest(entries: Iterable[Dict[str, Any]], *, spark=None,
                   json_path: Optional[Path] = None) -> int:
    rows = list(entries)
    if spark is not None:
        if rows:
            spark.createDataFrame(rows).write.mode("append").saveAsTable(MANIFEST_TABLE)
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