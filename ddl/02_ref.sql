-- Reference/config tables. Seeds are generated from tools/Stmt_Analysis by
-- seeds/seed_ref.py; do not hand-retype the reference constants.

CREATE TABLE IF NOT EXISTS ref.tag_chain (
  metric STRING,
  priority INT,
  taxonomy STRING,
  tag STRING,
  period_type STRING,
  sign_rule STRING,
  version STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS ref.statement_field (
  concept STRING,
  statement STRING,
  unit STRING,
  label_terms ARRAY<STRING>,
  label_excludes ARRAY<STRING>,
  absolute BOOLEAN,
  version STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS ref.sector_profile (
  sic_lo INT,
  sic_hi INT,
  profile_key STRING,
  label STRING,
  ratio_suppress ARRAY<STRING>,
  note STRING,
  pack STRING,
  version STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS ref.peer_map (
  ticker STRING,
  peer_ticker STRING,
  rank INT,
  method STRING,
  peer_set_version STRING,
  reviewed BOOLEAN,
  as_of DATE
) USING DELTA;

CREATE TABLE IF NOT EXISTS ref.cusip_map (
  cusip STRING,
  ticker STRING,
  cik BIGINT,
  name STRING,
  exchange STRING,
  share_class STRING,
  source STRING,
  fetched_at TIMESTAMP,
  confidence DOUBLE
) USING DELTA;

CREATE TABLE IF NOT EXISTS ref.company_ticker (
  cik BIGINT,
  ticker STRING,
  exchange STRING,
  name STRING,
  as_of DATE,
  source STRING,
  manifest_id STRING
) USING DELTA;
-- Ticker <-> CIK <-> exchange from the weekly company_tickers_exchange.json.
-- Authoritative for the OpenFIGI chain (SPEC 3.6) and dim_company.

CREATE TABLE IF NOT EXISTS ref.builder_config (
  key STRING,
  value STRING,
  version STRING
) USING DELTA;