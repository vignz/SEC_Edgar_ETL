"""Serving publishers for company / metrics_annual / peer_baseline."""

import sys
from datetime import date, datetime
from types import SimpleNamespace

import duckdb
import pytest

from fundamentals_etl import publish
from fundamentals_etl.schemas import resolve_schema


def _con():
    con = duckdb.connect()
    publish.ensure_serving_tables(con)
    return con


def _company(**overrides):
    row = {"ticker": "TST", "cik": 1, "share_class": None, "name": "Test Inc.",
           "sic": 3674, "exchange": "Nasdaq", "fiscal_year_end": "1231",
           "is_active": True}
    row.update(overrides)
    return row


def _metric(period_end, revenue=100.0, **overrides):
    row = {"ticker": "TST", "cik": 1, "fy_label": f"FY{period_end.year}",
           "period_end": period_end, "revenue": revenue, "gross_profit": 50.0,
           "operating_income": 20.0, "net_income": 10.0,
           "free_cash_flow": 8.0, "gross_margin": 0.5, "roe": 0.1,
           "net_debt": 10.0, "altman_z_score": 2.0}
    row.update(overrides)
    return row


def _peer(**overrides):
    row = {"sic_group": "3674", "metric": "revenue", "as_of": date(2026, 3, 1),
           "n": 10, "p10": 1.0, "p25": 2.0, "p50": 3.0, "p75": 4.0,
           "p90": 5.0}
    row.update(overrides)
    return row


def _parquet(tmp_path, name, rows, columns):
    import pandas as pd

    path = tmp_path / name
    pd.DataFrame(rows, columns=columns).to_parquet(path, index=False)
    return str(path)


def _doc_row(ticker="TST", content_hash="h1"):
    return {
        "ticker": ticker, "schema_version": "fundamentals_v1", "cik": 1,
        "as_of": date(2026, 1, 1), "latest_filing_date": None,
        "built_at": datetime(2026, 1, 1, 12), "content_hash": content_hash,
        "builder_version": "p10", "peer_set_version": "v1",
        "config_version": "v1", "envelope": "{}", "sec_financials": "{}",
        "ratios": "{}", "insider": "{}", "institutional": "{}",
        "alerts": "[]",
    }


def test_publish_docs_parquet_is_changed_only(tmp_path):
    con = _con()
    path = _parquet(tmp_path, "docs.parquet",
                    [_doc_row("A", "h1"), _doc_row("B", "h1")],
                    publish.DOC_COLUMNS)
    assert publish.publish_docs_parquet(con, path) == 2
    assert con.execute(
        "SELECT count(*) FROM fundamentals_doc").fetchone()[0] == 2
    assert publish.publish_docs_parquet(con, path) == 0

    changed = _parquet(tmp_path, "docs2.parquet",
                       [_doc_row("A", "h2")], publish.DOC_COLUMNS)
    assert publish.publish_docs_parquet(con, changed) == 1
    assert con.execute(
        "SELECT content_hash FROM fundamentals_doc WHERE ticker='A'"
    ).fetchone()[0] == "h2"
    assert con.execute(
        "SELECT count(*) FROM fundamentals_doc").fetchone()[0] == 2


def test_publish_docs_parquet_skips_invalid_rows(tmp_path):
    con = _con()
    path = _parquet(tmp_path, "docs.parquet",
                    [_doc_row("A", "h1"), _doc_row(None, "h2")],
                    publish.DOC_COLUMNS)
    assert publish.publish_docs_parquet(con, path) == 1
    assert con.execute(
        "SELECT count(*) FROM fundamentals_doc").fetchone()[0] == 1


def test_publish_table_parquet_upsert_and_periods(tmp_path):
    con = _con()
    company = _parquet(tmp_path, "company.parquet",
                       [_company(ticker="A", cik=1),
                        _company(ticker="B", cik=2)],
                       publish.COMPANY_COLUMNS)
    assert publish._publish_table_parquet(
        con, "company", company, publish.COMPANY_COLUMNS,
        key_cols=("ticker",)) == 2
    assert con.execute("SELECT count(*) FROM company").fetchone()[0] == 2

    periods = _parquet(
        tmp_path, "metrics.parquet",
        [_metric(date(2025, 12, 31)), _metric(date(2024, 12, 31))],
        publish.METRICS_COLUMNS)
    assert publish._publish_table_parquet(
        con, "metrics_annual", periods, publish.METRICS_COLUMNS,
        key_cols=("ticker",)) == 2

    replaced = _parquet(tmp_path, "metrics2.parquet",
                        [_metric(date(2023, 12, 31))],
                        publish.METRICS_COLUMNS)
    assert publish._publish_table_parquet(
        con, "metrics_annual", replaced, publish.METRICS_COLUMNS,
        key_cols=("ticker",)) == 1
    assert con.execute("SELECT count(*) FROM metrics_annual").fetchone()[0] == 1
    assert con.execute(
        "SELECT period_end FROM metrics_annual").fetchone()[0] == date(2023, 12, 31)


def test_publish_parquet_missing_files_is_noop(tmp_path):
    con = _con()
    assert publish.publish_docs_parquet(
        con, str(tmp_path / "missing" / "*.parquet")) == 0


def test_metrics_annual_missing_serving_column_is_documented():
    # altman_z_score is a nullable serving column but not part of the frozen
    # 126-metric gold inventory; publish fills it with NULL.
    cols = {c.name for c in resolve_schema("gold.metrics_annual")}
    assert set(publish.METRICS_COLUMNS) - cols == {"altman_z_score"}


def test_missing_motherduck_database_detection():
    assert publish._md_database_name("md:sec_serving") == "sec_serving"
    missing = RuntimeError(
        'Failed to attach \'sec_serving\': no database/share named '
        '"sec_serving" found')
    assert publish._is_missing_motherduck_database(missing)
    assert not publish._is_missing_motherduck_database(
        RuntimeError("permission denied"))


def test_connect_motherduck_bootstraps_missing_database(monkeypatch):
    state = {"created": False, "sql": [], "connections": []}

    class Admin:
        def execute(self, sql):
            state["sql"].append(sql)
            state["created"] = True

        def close(self):
            pass

    class Connection:
        def close(self):
            pass

    def connect(database, config=None):
        state["connections"].append((database, config))
        if database == "md:":
            return Admin()
        if not state["created"]:
            raise RuntimeError(
                'Failed to attach \'sec_serving\': no database/share named '
                '"sec_serving" found')
        return Connection()

    monkeypatch.setitem(sys.modules, "duckdb",
                        SimpleNamespace(connect=connect))
    con = publish.connect_motherduck("md:sec_serving", token="tok")
    assert isinstance(con, Connection)
    assert state["sql"] == ['CREATE DATABASE IF NOT EXISTS "sec_serving"']
    assert [c[0] for c in state["connections"]] == [
        "md:sec_serving", "md:", "md:sec_serving"]


def test_connect_motherduck_create_failure_is_actionable(monkeypatch):
    class Admin:
        def execute(self, sql):
            raise RuntimeError("permission denied")

        def close(self):
            pass

    def connect(database, config=None):
        if database == "md:":
            return Admin()
        raise RuntimeError(
            'no database/share named "sec_serving" found')

    monkeypatch.setitem(sys.modules, "duckdb",
                        SimpleNamespace(connect=connect))
    with pytest.raises(RuntimeError, match="could not be created"):
        publish.connect_motherduck("md:sec_serving", token="tok")


def test_connect_motherduck_local_file_still_works(tmp_path):
    con = publish.connect_motherduck(str(tmp_path / "serving.duckdb"))
    publish.ensure_serving_tables(con)
    assert con.execute("SELECT count(*) FROM company").fetchone()[0] == 0
    con.close()