"""Publish gold documents into MotherDuck/DuckDB with stage + swap.

The same code runs against a local DuckDB database in tests and against
MotherDuck in production (``connect_motherduck``).
"""

from __future__ import annotations

import glob
import os
from datetime import datetime, timezone
from typing import Optional, Sequence

DOC_COLUMNS = (
    "ticker", "schema_version", "cik", "as_of", "latest_filing_date",
    "built_at", "content_hash", "builder_version", "peer_set_version",
    "config_version", "envelope", "sec_financials", "ratios", "insider",
    "institutional", "alerts",
)
COMPANY_COLUMNS = (
    "ticker", "cik", "share_class", "name", "sic", "exchange",
    "fiscal_year_end", "is_active",
)
METRICS_COLUMNS = (
    "ticker", "cik", "fy_label", "period_end", "revenue", "gross_profit",
    "operating_income", "net_income", "free_cash_flow", "gross_margin",
    "roe", "net_debt", "altman_z_score",
)
PEER_BASELINE_COLUMNS = (
    "sic_group", "metric", "as_of", "n", "p10", "p25", "p50", "p75", "p90",
)

_SERVING_DDL = (
    """CREATE TABLE IF NOT EXISTS fundamentals_doc (
      ticker VARCHAR NOT NULL, schema_version VARCHAR NOT NULL, cik BIGINT,
      as_of DATE NOT NULL, latest_filing_date DATE, built_at TIMESTAMP NOT NULL,
      content_hash VARCHAR NOT NULL, builder_version VARCHAR NOT NULL,
      peer_set_version VARCHAR NOT NULL, config_version VARCHAR NOT NULL,
      envelope JSON, sec_financials JSON, ratios JSON, insider JSON,
      institutional JSON, alerts JSON, PRIMARY KEY (ticker, schema_version)
    )""",
    """CREATE TABLE IF NOT EXISTS company (
      ticker VARCHAR PRIMARY KEY, cik BIGINT NOT NULL, share_class VARCHAR,
      name VARCHAR, sic INTEGER, exchange VARCHAR, fiscal_year_end VARCHAR,
      is_active BOOLEAN
    )""",
    """CREATE TABLE IF NOT EXISTS metrics_annual (
      ticker VARCHAR NOT NULL, cik BIGINT NOT NULL, fy_label VARCHAR NOT NULL,
      period_end DATE NOT NULL, revenue DOUBLE, gross_profit DOUBLE,
      operating_income DOUBLE, net_income DOUBLE, free_cash_flow DOUBLE,
      gross_margin DOUBLE, roe DOUBLE, net_debt DOUBLE, altman_z_score DOUBLE,
      PRIMARY KEY (ticker, period_end)
    )""",
    """CREATE TABLE IF NOT EXISTS peer_baseline (
      sic_group VARCHAR NOT NULL, metric VARCHAR NOT NULL, as_of DATE NOT NULL,
      n INTEGER, p10 DOUBLE, p25 DOUBLE, p50 DOUBLE, p75 DOUBLE, p90 DOUBLE,
      PRIMARY KEY (sic_group, metric, as_of)
    )""",
    """CREATE TABLE IF NOT EXISTS publish_log (
      run_id VARCHAR, table_name VARCHAR, rows_upserted BIGINT,
      rows_deleted BIGINT, content_hash VARCHAR, published_at TIMESTAMP,
      manifest_id VARCHAR
    )""",
    """CREATE TABLE IF NOT EXISTS publish_state (
      ticker VARCHAR NOT NULL, schema_version VARCHAR NOT NULL,
      content_hash VARCHAR NOT NULL, published_at TIMESTAMP,
      manifest_id VARCHAR, PRIMARY KEY (ticker, schema_version)
    )""",
)


def _md_database_name(database: str) -> str:
    return database[3:].strip()


def _is_missing_motherduck_database(exc: Exception) -> bool:
    msg = str(exc).lower()
    return ("no database/share named" in msg
            or ("database" in msg and "not found" in msg))


def _create_motherduck_database(name: str, token: str) -> None:
    """Create an empty MotherDuck database using the account connection."""
    import duckdb

    quoted = '"' + name.replace('"', '""') + '"'
    admin = duckdb.connect("md:", config={"motherduck_token": token})
    try:
        admin.execute(f"CREATE DATABASE IF NOT EXISTS {quoted}")
    finally:
        admin.close()


def connect_motherduck(database: str = "sec_serving", token: Optional[str] = None):
    """Connect to MotherDuck (``md:sec_serving``) or a local DuckDB file.

    If the named MotherDuck database does not exist yet, create it with the
    same token and reconnect. Tables are created by ``ensure_serving_tables``.
    """
    import duckdb  # lazy: non-publish stages do not need duckdb

    token = token or os.getenv("motherduck_token")
    if database.startswith("md:"):
        if not token:
            raise RuntimeError("motherduck_token is required for md: connections")
        name = _md_database_name(database)
        if not name:
            return duckdb.connect(database, config={"motherduck_token": token})
        try:
            return duckdb.connect(database, config={"motherduck_token": token})
        except Exception as exc:
            if not _is_missing_motherduck_database(exc):
                raise
            try:
                _create_motherduck_database(name, token)
            except Exception as create_exc:
                raise RuntimeError(
                    f"MotherDuck database '{name}' is missing and could not be "
                    f"created with this token: {create_exc}") from exc
            return duckdb.connect(database, config={"motherduck_token": token})
    return duckdb.connect(database)


def ensure_serving_tables(con) -> None:
    for sql in _SERVING_DDL:
        con.execute(sql)


def _sql_string(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def _parquet_source(pattern: str) -> Optional[str]:
    """SQL source for a Parquet directory, or None when it has no files."""
    files = sorted(glob.glob(pattern, recursive=True))
    if not files:
        return None
    return "read_parquet([" + ",".join(_sql_string(f) for f in files) + "])"


def publish_docs_parquet(
    con,
    pattern: str,
    *,
    full_rebuild: bool = False,
    run_id: str = "manual",
    manifest_id: Optional[str] = None,
) -> int:
    """Bulk-publish fundamentals_doc from Spark-written Parquet files.

    One set-based statement stages the changed documents (or all rows on a
    full rebuild); the staging-table swap is identical to ``publish_docs``.
    """
    ensure_serving_tables(con)
    source = _parquet_source(pattern)
    if source is None:
        return 0

    staging = "fundamentals_doc_staging"
    cols = ",".join(DOC_COLUMNS)
    required = ("d.ticker IS NOT NULL AND trim(d.ticker) <> '' AND "
                + " AND ".join(
                    f"d.{c} IS NOT NULL"
                    for c in ("schema_version", "as_of", "built_at",
                              "content_hash", "builder_version",
                              "peer_set_version", "config_version")))
    if full_rebuild:
        con.execute(
            f"CREATE OR REPLACE TABLE {staging} AS "
            f"SELECT d.* FROM {source} d WHERE {required}")
    else:
        con.execute(
            f"CREATE OR REPLACE TABLE {staging} AS "
            f"SELECT d.* FROM {source} d "
            f"LEFT JOIN fundamentals_doc e "
            f"ON e.ticker IS NOT DISTINCT FROM d.ticker "
            f"AND e.schema_version IS NOT DISTINCT FROM d.schema_version "
            f"WHERE {required} AND (e.ticker IS NULL "
            f"OR e.content_hash IS DISTINCT FROM d.content_hash)")
    try:
        changed = con.execute(f"SELECT COUNT(*) FROM {staging}").fetchone()[0]
        if changed == 0:
            return 0

        deleted = (con.execute(
            "SELECT COUNT(*) FROM fundamentals_doc").fetchone()[0]
            if full_rebuild else changed)
        try:
            con.execute("BEGIN")
            if full_rebuild:
                con.execute("DELETE FROM fundamentals_doc")
            else:
                con.execute(
                    "DELETE FROM fundamentals_doc WHERE EXISTS ("
                    f"SELECT 1 FROM {staging} s "
                    "WHERE fundamentals_doc.ticker IS NOT DISTINCT FROM s.ticker "
                    "AND fundamentals_doc.schema_version "
                    "IS NOT DISTINCT FROM s.schema_version)")
            con.execute(
                f"INSERT INTO fundamentals_doc ({cols}) "
                f"SELECT {cols} FROM {staging}")
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise

        now = datetime.now(timezone.utc)
        con.execute(
            "INSERT OR REPLACE INTO publish_state "
            "(ticker, schema_version, content_hash, published_at, manifest_id) "
            f"SELECT ticker, schema_version, content_hash, ?, ? FROM {staging}",
            [now, manifest_id],
        )
        con.execute(
            "INSERT INTO publish_log "
            "(run_id, table_name, rows_upserted, rows_deleted, content_hash, "
            "published_at, manifest_id) VALUES (?, ?, ?, ?, ?, ?, ?)",
            [run_id, "fundamentals_doc", changed, deleted, None, now,
             manifest_id],
        )
        return changed
    finally:
        con.execute(f"DROP TABLE IF EXISTS {staging}")


def _publish_table_parquet(
    con,
    table: str,
    pattern: str,
    columns: Sequence[str],
    *,
    key_cols: Sequence[str],
    full_rebuild: bool = False,
    always_full: bool = False,
    run_id: str = "manual",
    manifest_id: Optional[str] = None,
) -> int:
    """Bulk-load one serving table from Spark-written Parquet files."""
    ensure_serving_tables(con)
    source = _parquet_source(pattern)
    if source is None:
        return 0

    staging = f"{table}_staging"
    cols = ",".join(columns)
    con.execute(
        f"CREATE OR REPLACE TABLE {staging} AS "
        f"SELECT {cols} FROM {source}")
    try:
        count = con.execute(f"SELECT COUNT(*) FROM {staging}").fetchone()[0]
        if count == 0:
            return 0

        match = " AND ".join(
            f"{table}.{k} IS NOT DISTINCT FROM s.{k}" for k in key_cols)
        deleted = 0
        try:
            con.execute("BEGIN")
            if full_rebuild or always_full:
                deleted = con.execute(
                    f"SELECT COUNT(*) FROM {table}").fetchone()[0]
                con.execute(f"DELETE FROM {table}")
            elif key_cols:
                deleted = con.execute(
                    f"SELECT COUNT(*) FROM {table} WHERE EXISTS "
                    f"(SELECT 1 FROM {staging} s WHERE {match})").fetchone()[0]
                con.execute(
                    f"DELETE FROM {table} WHERE EXISTS "
                    f"(SELECT 1 FROM {staging} s WHERE {match})")
            con.execute(
                f"INSERT INTO {table} ({cols}) SELECT {cols} FROM {staging}")
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise

        now = datetime.now(timezone.utc)
        con.execute(
            "INSERT INTO publish_log "
            "(run_id, table_name, rows_upserted, rows_deleted, content_hash, "
            "published_at, manifest_id) VALUES (?, ?, ?, ?, ?, ?, ?)",
            [run_id, table, count, deleted, None, now, manifest_id],
        )
        return count
    finally:
        con.execute(f"DROP TABLE IF EXISTS {staging}")


