-- Gold: builder inputs, peers, checks/alerts, section JSON, final docs.
-- The wide gold.metrics_annual table is generated in 05a_gold_metrics.sql
-- from the golden metric inventory (see seeds/generate_metrics_ddl.py).

CREATE TABLE IF NOT EXISTS gold.metrics_latest_quarter (
  ticker STRING,
  cik BIGINT,
  period_end DATE,
  months_ytd INT,
  newer_than_annual BOOLEAN,
  values_json STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS gold.peer_comparison (
  ticker STRING,
  peer_set_version STRING,
  metric STRING,
  unit STRING,
  peer_ticker STRING,
  value DOUBLE,
  period_end DATE
) USING DELTA;

CREATE TABLE IF NOT EXISTS gold.peer_baseline (
  sic_group STRING,
  metric STRING,
  as_of DATE,
  n INT,
  p10 DOUBLE,
  p25 DOUBLE,
  p50 DOUBLE,
  p75 DOUBLE,
  p90 DOUBLE,
  version STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS gold.insider_summary (
  ticker STRING,
  as_of DATE,
  summary_json STRING,
  open_market_json STRING,
  window_json STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS gold.inst_13f_summary (
  ticker STRING,
  as_of DATE,
  signal_json STRING,
  holders_json STRING,
  flow_json STRING,
  flow_sampling_json STRING,
  fetch_stats_json STRING,
  managers_json STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS gold.checks (
  ticker STRING,
  as_of DATE,
  checks_json STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS gold.alerts (
  ticker STRING,
  as_of DATE,
  alerts_json STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS gold.valuation_basis (
  ticker STRING,
  as_of DATE,
  basis_json STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS gold.builder_inputs (
  ticker STRING,
  as_of DATE,
  schema_version STRING,
  ratios_json STRING,
  growth_json STRING,
  benchmarks_json STRING,
  quarterly_json STRING,
  insider_frame_json STRING,
  inst_holders_json STRING,
  inst_flow_json STRING,
  inst_flow_sampling_json STRING,
  peer_comp_json STRING,
  peer_pct_json STRING,
  checks_json STRING,
  alerts_json STRING,
  valuation_json STRING,
  notes_json STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS gold.fundamentals_doc (
  ticker STRING,
  schema_version STRING,
  cik BIGINT,
  as_of DATE,
  latest_filing_date DATE,
  built_at TIMESTAMP,
  content_hash STRING,
  builder_version STRING,
  peer_set_version STRING,
  config_version STRING,
  envelope STRING,
  sec_financials STRING,
  ratios STRING,
  insider STRING,
  institutional STRING,
  alerts STRING
) USING DELTA;