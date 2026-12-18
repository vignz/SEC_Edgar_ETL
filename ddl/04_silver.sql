-- Silver: normalized company, facts, periods, canonical metrics, notes,
-- insider/13F rows.
--
-- The fact/canonical tables are CLUSTER BY (cik): canonical and gold read and
-- group by company, and every silver run replaces the table wholesale. Delta's
-- autoOptimize table properties keep the clustered writes from producing small
-- files. Liquid clustering requires DBR 15.2+ (serverless ok), as cf_fact does.

CREATE TABLE IF NOT EXISTS silver.dim_company (
  cik BIGINT,
  ticker STRING,
  share_class STRING,
  name STRING,
  sic INT,
  exchange STRING,
  fiscal_year_end STRING,
  reporting_currency STRING,
  is_foreign_private_issuer BOOLEAN,
  cover_shares BIGINT,
  cover_shares_source STRING,
  adr_ratio STRING,
  is_active BOOLEAN,
  valid_from DATE,
  valid_to DATE,
  sic_description STRING,
  industry STRING,
  public_float DOUBLE,
  description STRING,
  website STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS silver.fact_history (
  cik BIGINT,
  taxonomy STRING,
  tag STRING,
  unit STRING,
  start_date DATE,
  end_date DATE,
  val DOUBLE,
  accn STRING,
  form STRING,
  filed DATE,
  fy INT,
  fp STRING,
  period_type STRING,
  duration_days INT,
  is_amendment BOOLEAN,
  superseded_by STRING,
  source STRING,
  manifest_id STRING
) USING DELTA
CLUSTER BY (cik)
TBLPROPERTIES (
  'delta.autoOptimize.optimizeWrite' = 'true',
  'delta.autoOptimize.autoCompact' = 'true'
);

CREATE TABLE IF NOT EXISTS silver.fact_current (
  cik BIGINT,
  taxonomy STRING,
  tag STRING,
  unit STRING,
  start_date DATE,
  end_date DATE,
  val DOUBLE,
  accn STRING,
  form STRING,
  filed DATE,
  period_type STRING,
  duration_days INT,
  ambiguity STRING
) USING DELTA
CLUSTER BY (cik)
TBLPROPERTIES (
  'delta.autoOptimize.optimizeWrite' = 'true',
  'delta.autoOptimize.autoCompact' = 'true'
);

CREATE TABLE IF NOT EXISTS silver.period_index (
  cik BIGINT,
  period_end DATE,
  period_type STRING,
  duration_days INT,
  fiscal_year INT,
  fiscal_period STRING,
  form STRING,
  accn STRING,
  filed DATE,
  is_amendment BOOLEAN,
  superseded_by STRING
) USING DELTA
CLUSTER BY (cik)
TBLPROPERTIES (
  'delta.autoOptimize.optimizeWrite' = 'true',
  'delta.autoOptimize.autoCompact' = 'true'
);

CREATE TABLE IF NOT EXISTS silver.canonical_metric (
  cik BIGINT,
  period_end DATE,
  metric STRING,
  value DOUBLE,
  unit STRING,
  metric_period_end DATE,
  fiscal_year INT,
  fiscal_period STRING,
  form STRING,
  filed_date DATE,
  accession_number STRING,
  source_tag STRING,
  is_derived BOOLEAN,
  null_reason STRING,
  attempted_tags ARRAY<STRING>,
  scale INT,
  meta STRING
) USING DELTA
CLUSTER BY (cik)
TBLPROPERTIES (
  'delta.autoOptimize.optimizeWrite' = 'true',
  'delta.autoOptimize.autoCompact' = 'true'
);

CREATE TABLE IF NOT EXISTS silver.insider_txn (
  accession STRING,
  issuer_cik BIGINT,
  issuer STRING,
  tx_code STRING,
  tx_category STRING,
  shares DOUBLE,
  price DOUBLE,
  value DOUBLE,
  implied_price DOUBLE,
  owner STRING,
  position STRING,
  transaction_date DATE,
  filing_date DATE,
  form_type STRING,
  is_10b5_1 BOOLEAN,
  calendar_quarter STRING,
  is_exercise_sell_pair BOOLEAN,
  is_grant_sell_pair BOOLEAN,
  price_outlier BOOLEAN,
  shares_remaining DOUBLE,
  description STRING,
  tx_label STRING,
  source STRING,
  data_as_of DATE,
  is_gap_fill BOOLEAN
) USING DELTA;

CREATE TABLE IF NOT EXISTS silver.holding_13f (
  manager_cik STRING,
  manager_name STRING,
  report_period DATE,
  filing_date DATE,
  cusip STRING,
  title_of_class STRING,
  shares DOUBLE,
  value_usd DOUBLE,
  value_scale STRING,
  put_call STRING,
  issuer_cik BIGINT,
  source STRING,
  data_as_of DATE,
  is_gap_fill BOOLEAN,
  is_provisional BOOLEAN
) USING DELTA;

CREATE TABLE IF NOT EXISTS silver.filing_notes (
  cik BIGINT,
  period_end DATE,
  accession STRING,
  segments STRING,
  debt_maturity STRING,
  potential_dilution STRING,
  narrative_flags STRING,
  source STRING,
  data_as_of DATE,
  built_at TIMESTAMP
) USING DELTA;