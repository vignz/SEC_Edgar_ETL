-- Migration: weekly SEC ticker <-> CIK <-> exchange index.
--
-- Source: company_tickers_exchange.json (SPEC 3.1/3.6). It is the authoritative
-- leg of the OpenFIGI chain (CUSIP -> ticker -> CIK) and the ticker source for
-- silver.dim_company. Built by `--stage bronze --source tickers`.
--
-- Safe to re-run: CREATE TABLE IF NOT EXISTS.

CREATE TABLE IF NOT EXISTS sec.ref.company_ticker (
  cik BIGINT,
  ticker STRING,
  exchange STRING,
  name STRING,
  as_of DATE,
  source STRING,
  manifest_id STRING
) USING DELTA;