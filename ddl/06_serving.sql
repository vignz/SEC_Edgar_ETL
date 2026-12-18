-- MotherDuck serving layer. Run with the writer token.
-- Do not put bronze/silver here.

CREATE DATABASE IF NOT EXISTS sec_serving;
USE sec_serving;

CREATE TABLE IF NOT EXISTS company (
  ticker VARCHAR PRIMARY KEY,
  cik BIGINT NOT NULL,
  share_class VARCHAR,
  name VARCHAR,
  sic INTEGER,
  exchange VARCHAR,
  fiscal_year_end VARCHAR,
  is_active BOOLEAN
);

CREATE TABLE IF NOT EXISTS fundamentals_doc (
  ticker VARCHAR NOT NULL,
  schema_version VARCHAR NOT NULL,
  cik BIGINT NOT NULL,
  as_of DATE NOT NULL,
  latest_filing_date DATE,
  built_at TIMESTAMP NOT NULL,
  content_hash VARCHAR NOT NULL,
  builder_version VARCHAR NOT NULL,
  peer_set_version VARCHAR NOT NULL,
  envelope JSON,
  sec_financials JSON,
  ratios JSON,
  insider JSON,
  institutional JSON,
  alerts JSON,
  PRIMARY KEY (ticker, schema_version)
);

-- Screening subset; the full metric set remains in the JSON document.
CREATE TABLE IF NOT EXISTS metrics_annual (
  ticker VARCHAR NOT NULL,
  cik BIGINT NOT NULL,
  fy_label VARCHAR NOT NULL,
  period_end DATE NOT NULL,
  revenue DOUBLE,
  gross_profit DOUBLE,
  operating_income DOUBLE,
  net_income DOUBLE,
  free_cash_flow DOUBLE,
  gross_margin DOUBLE,
  roe DOUBLE,
  net_debt DOUBLE,
  altman_z_score DOUBLE,
  PRIMARY KEY (ticker, period_end)
);

CREATE TABLE IF NOT EXISTS peer_baseline (
  sic_group VARCHAR NOT NULL,
  metric VARCHAR NOT NULL,
  as_of DATE NOT NULL,
  n INTEGER,
  p10 DOUBLE,
  p25 DOUBLE,
  p50 DOUBLE,
  p75 DOUBLE,
  p90 DOUBLE,
  PRIMARY KEY (sic_group, metric, as_of)
);

CREATE TABLE IF NOT EXISTS publish_log (
  run_id VARCHAR,
  table_name VARCHAR,
  rows_upserted BIGINT,
  rows_deleted BIGINT,
  content_hash VARCHAR,
  published_at TIMESTAMP,
  manifest_id VARCHAR
);

CREATE TABLE IF NOT EXISTS publish_state (
  ticker VARCHAR NOT NULL,
  schema_version VARCHAR NOT NULL,
  content_hash VARCHAR NOT NULL,
  published_at TIMESTAMP,
  manifest_id VARCHAR,
  PRIMARY KEY (ticker, schema_version)
);