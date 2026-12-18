import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DDL = ROOT / "ddl"


def _sql() -> str:
    return "\n".join(p.read_text(encoding="utf-8") for p in sorted(DDL.glob("*.sql")))


def test_required_tables_exist():
    sql = _sql()
    required = [
        "ops.manifest",
        "ops.run_log",
        "ops.publish_state",
        "ref.tag_chain",
        "ref.statement_field",
        "ref.sector_profile",
        "ref.peer_map",
        "ref.cusip_map",
        "ref.company_ticker",
        "bronze.cf_fact",
        "bronze.submissions",
        "bronze.fsds_num",
        "bronze.fsnds_txt",
        "bronze.insider_submission",
        "bronze.f13_infotable",
        "silver.fact_history",
        "silver.fact_current",
        "silver.period_index",
        "silver.canonical_metric",
        "silver.insider_txn",
        "silver.holding_13f",
        "silver.filing_notes",
        "gold.metrics_annual",
        "gold.peer_comparison",
        "gold.builder_inputs",
        "gold.fundamentals_doc",
        "fundamentals_doc",
        "peer_baseline",
    ]
    for table in required:
        assert re.search(rf"CREATE TABLE IF NOT EXISTS\s+{re.escape(table)}\b", sql), table


def test_gold_metrics_has_126_columns():
    sql = (DDL / "05a_gold_metrics.sql").read_text(encoding="utf-8")
    doubles = [
        line for line in sql.splitlines()
        if line.strip().endswith("DOUBLE") or line.strip().endswith("DOUBLE,")
    ]
    assert len(doubles) == 126, len(doubles)


def test_serving_ddl_uses_primary_keys():
    sql = (DDL / "06_serving.sql").read_text(encoding="utf-8")
    assert "PRIMARY KEY (ticker, schema_version)" in sql
    assert "PRIMARY KEY (ticker, period_end)" in sql
    assert "PRIMARY KEY (sic_group, metric, as_of)" in sql