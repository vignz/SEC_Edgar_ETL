from pathlib import Path

from fundamentals_etl.ddl import split_statements, strip_sql_comments

ROOT = Path(__file__).resolve().parents[1]
DDL = ROOT / "ddl"


def test_semicolon_in_comment_does_not_split():
    sql = "-- header; with semicolon\nCREATE TABLE t (a INT);\n"
    assert split_statements(sql) == ["CREATE TABLE t (a INT)"]


def test_inline_comments_are_removed():
    sql = (
        "CREATE TABLE t (a INT); -- done; really\n"
        "CREATE TABLE u (b INT);\n"
    )
    assert split_statements(sql) == [
        "CREATE TABLE t (a INT)",
        "CREATE TABLE u (b INT)",
    ]


def test_semicolon_inside_string_is_preserved():
    sql = "INSERT INTO t VALUES ('a;b');\nSELECT 1;"
    assert split_statements(sql) == [
        "INSERT INTO t VALUES ('a;b')",
        "SELECT 1",
    ]


def test_block_comment_with_semicolon():
    sql = "/* a; b */\nCREATE TABLE t (a INT);"
    assert split_statements(sql) == ["CREATE TABLE t (a INT)"]


def test_real_ddl_first_statements_are_clean():
    cases = {
        "00_catalog.sql": "CREATE CATALOG IF NOT EXISTS sec",
        "02_ref.sql": "CREATE TABLE IF NOT EXISTS ref.tag_chain",
        "03_bronze.sql": "CREATE TABLE IF NOT EXISTS bronze.cf_fact",
        "05a_gold_metrics.sql": "CREATE TABLE IF NOT EXISTS gold.metrics_annual",
    }
    for name, expected in cases.items():
        stmts = split_statements((DDL / name).read_text(encoding="utf-8"))
        assert stmts, name
        assert stmts[0].startswith(expected), (name, stmts[0][:120])


def test_strip_comments_preserves_strings():
    sql = "SELECT 'a--b' AS x; -- trailing\n"
    assert strip_sql_comments(sql).strip() == "SELECT 'a--b' AS x;"