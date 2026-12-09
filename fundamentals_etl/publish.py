"""Publish gold documents into MotherDuck/DuckDB with stage + swap.

The same code runs against a local DuckDB database in tests and against
MotherDuck in production (``connect_motherduck``).
"""

from __future__ import annotations

import os
from datetime import date, datetime, timezone
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

DOC_COLUMNS = (
    "ticker", "schema_version", "cik", "as_of", "latest_filing_date",
    "built_at", "content_hash", "builder_version", "peer_set_version",
    "config_version", "envelope", "sec_financials", "ratios", "insider",
    "institutional", "alerts",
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


def connect_motherduck(database: str = "sec_serving", token: Optional[str] = None):
    """Connect to MotherDuck (``md:sec_serving``) or a local DuckDB file."""
    import duckdb  # lazy: non-publish stages do not need duckdb

    token = token or os.getenv("motherduck_token")
    if database.startswith("md:"):
        if not token:
            raise RuntimeError("motherduck_token is required for md: connections")
        return duckdb.connect(database, config={"motherduck_token": token})
    return duckdb.connect(database)


def ensure_serving_tables(con) -> None:
    for sql in _SERVING_DDL:
        con.execute(sql)


def _as_date(value: Any) -> Optional[date]:
    if value is None or isinstance(value, date) and not isinstance(value, datetime):
        return value
    if isinstance(value, datetime):
        return value.date()
    try:
        return date.fromisoformat(str(value)[:10])
    except ValueError:
        return None


def _normalize_row(row: Dict[str, Any]) -> Tuple[Any, ...]:
    values = [row.get(c) for c in DOC_COLUMNS]
    values[3] = _as_date(row.get("as_of"))
    values[4] = _as_date(row.get("latest_filing_date"))
    return tuple(values)


def changed_docs(con, rows: Iterable[Dict[str, Any]]) -> List[Dict[str, Any]]:
    existing = {
        (r[0], r[1]): r[2]
        for r in con.execute(
            "SELECT ticker, schema_version, content_hash FROM fundamentals_doc"
        ).fetchall()
    }
    return [
        r for r in rows
        if existing.get((r.get("ticker"), r.get("schema_version"))) != r.get("content_hash")
    ]


def publish_docs(
    con,
    rows: Iterable[Dict[str, Any]],
    *,
    full_rebuild: bool = False,
    batch_size: int = 500,
    run_id: str = "manual",
    manifest_id: Optional[str] = None,
) -> int:
    """Stage changed documents and atomically swap them into serving.

    A failure before COMMIT leaves the existing fundamentals_doc intact.
    """
    ensure_serving_tables(con)
    rows = list(rows)
    changed = rows if full_rebuild else changed_docs(con, rows)
    if not changed:
        return 0

    con.execute(
        "CREATE OR REPLACE TABLE fundamentals_doc_staging AS "
        "SELECT * FROM fundamentals_doc WHERE 1 = 0"
    )
    placeholders = ",".join("?" for _ in DOC_COLUMNS)
    cols = ",".join(DOC_COLUMNS)
    for i in range(0, len(changed), batch_size):
        batch = changed[i:i + batch_size]
        con.executemany(
            f"INSERT INTO fundamentals_doc_staging ({cols}) VALUES ({placeholders})",
            [_normalize_row(r) for r in batch],
        )

    staged = con.execute("SELECT COUNT(*) FROM fundamentals_doc_staging").fetchone()[0]
    if staged != len(changed):
        raise RuntimeError(f"staging count {staged} != changed {len(changed)}")

    keys = [(r.get("ticker"), r.get("schema_version")) for r in changed]
    deleted = con.execute("SELECT COUNT(*) FROM fundamentals_doc").fetchone()[0] if full_rebuild else len(keys)
    try:
        con.execute("BEGIN")
        if full_rebuild:
            con.execute("DELETE FROM fundamentals_doc")
        else:
            con.executemany(
                "DELETE FROM fundamentals_doc WHERE ticker = ? AND schema_version = ?",
                keys,
            )
        con.execute(f"INSERT INTO fundamentals_doc ({cols}) SELECT {cols} FROM fundamentals_doc_staging")
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise

    now = datetime.now(timezone.utc)
    con.executemany(
        "INSERT OR REPLACE INTO publish_state "
        "(ticker, schema_version, content_hash, published_at, manifest_id) "
        "VALUES (?, ?, ?, ?, ?)",
        [(r.get("ticker"), r.get("schema_version"), r.get("content_hash"), now, manifest_id)
         for r in changed],
    )
    con.execute(
        "INSERT INTO publish_log "
        "(run_id, table_name, rows_upserted, rows_deleted, content_hash, published_at, manifest_id) "
        "VALUES (?, ?, ?, ?, ?, ?, ?)",
        [run_id, "fundamentals_doc", len(changed), deleted, None, now, manifest_id],
    )
    con.execute("DROP TABLE IF EXISTS fundamentals_doc_staging")
    return len(changed)


def full_rebuild(con, rows: Iterable[Dict[str, Any]], **kwargs) -> int:
    return publish_docs(con, rows, full_rebuild=True, **kwargs)