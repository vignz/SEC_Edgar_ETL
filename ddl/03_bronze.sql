-- Bronze: raw SEC facts, submissions, FSDS/FSNDS, insider, 13F.
-- Every table carries manifest_id; bronze is append-only.

CREATE TABLE IF NOT EXISTS bronze.cf_fact (
  cik BIGINT,
  taxonomy STRING,
  tag STRING,
  unit STRING,
  start_date DATE,
  end_date DATE,
  val DOUBLE,
  decimals INT,
  accn STRING,
  fy INT,
  fp STRING,
  form STRING,
  filed DATE,
  frame STRING,
  source_file STRING,
  manifest_id STRING
) USING DELTA CLUSTER BY (cik);
-- Liquid clustering by cik (12.6k distinct, balanced) instead of PARTITIONED BY
-- form (120 distinct, heavily skewed: 10-K/10-Q dominate). The form-keyed write
-- shuffle held 26GB (83% of query memory); cik clustering balances the write and
-- enables data skipping for cik-pruned reads. Requires DBR 15.2+ (serverless ok).

CREATE TABLE IF NOT EXISTS bronze.submissions (
  cik BIGINT,
  name STRING,
  sic INT,
  fye STRING,
  tickers ARRAY<STRING>,
  exchanges ARRAY<STRING>,
  filings_json STRING,
  sic_description STRING,
  manifest_id STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS bronze.filing (
  cik BIGINT,
  accession STRING,
  form STRING,
  filing_date DATE,
  report_date DATE,
  primary_document STRING,
  is_xbrl BOOLEAN,
  manifest_id STRING
) USING DELTA;

-- FSDS (quarterly face statements)
CREATE TABLE IF NOT EXISTS bronze.fsds_sub (
  adsh STRING, cik BIGINT, name STRING, sic INT, fye STRING,
  form STRING, period DATE, fy INT, fp STRING, filed DATE,
  accepted TIMESTAMP, prevrpt INT, detail INT, instance STRING,
  manifest_id STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS bronze.fsds_pre (
  adsh STRING, report INT, line INT, stmt STRING, inpth INT,
  rfile STRING, tag STRING, version STRING, plabel STRING,
  negating INT, manifest_id STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS bronze.fsds_num (
  adsh STRING, tag STRING, version STRING, ddate DATE, qtrs INT,
  uom STRING, segments STRING, coreg STRING, value DOUBLE,
  footnote STRING, manifest_id STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS bronze.fsds_tag (
  tag STRING, version STRING, custom INT, abstract INT,
  datatype STRING, iord STRING, crdr STRING, tlabel STRING,
  doc STRING, manifest_id STRING
) USING DELTA;

-- FSNDS (statements + notes)
CREATE TABLE IF NOT EXISTS bronze.fsnds_sub (
  adsh STRING, cik BIGINT, name STRING, sic INT, fye STRING,
  form STRING, period DATE, fy INT, fp STRING, filed DATE,
  accepted TIMESTAMP, instance STRING, pubfloatusd DOUBLE,
  floatdate DATE, floataxis STRING, floatmems STRING,
  manifest_id STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS bronze.fsnds_tag (
  tag STRING, version STRING, custom INT, datatype STRING,
  tlabel STRING, doc STRING, manifest_id STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS bronze.fsnds_dim (
  dimhash STRING, segments STRING, segt INT, manifest_id STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS bronze.fsnds_num (
  adsh STRING, tag STRING, version STRING, ddate DATE, qtrs INT,
  uom STRING, dimh STRING, iprx INT, value DOUBLE, footnote STRING,
  footlen INT, dimn INT, coreg STRING, durp DOUBLE, datp DOUBLE,
  dcml INT, manifest_id STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS bronze.fsnds_txt (
  adsh STRING, tag STRING, version STRING, ddate DATE, qtrs INT,
  iprx INT, lang STRING, dcml INT, durp DOUBLE, datp DOUBLE,
  dimh STRING, dimn INT, coreg STRING, escaped INT, srclen INT,
  txtlen INT, footnote STRING, footlen INT, context STRING,
  value STRING, manifest_id STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS bronze.fsnds_ren (
  adsh STRING, report INT, rfile STRING, menucat STRING,
  shortname STRING, longname STRING, roleuri STRING,
  parentroleuri STRING, parentreport INT, ultparentrpt INT,
  manifest_id STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS bronze.fsnds_pre (
  adsh STRING, report INT, line INT, stmt STRING, inpth INT,
  tag STRING, version STRING, prole STRING, plabel STRING,
  negating INT, manifest_id STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS bronze.fsnds_cal (
  adsh STRING, grp INT, arc INT, ptag STRING, pversion STRING,
  ctag STRING, cversion STRING, roleuri STRING, parentroleuri STRING,
  parentreport INT, ultparentrpt INT, manifest_id STRING
) USING DELTA;

-- Insider (Forms 3/4/5)
CREATE TABLE IF NOT EXISTS bronze.insider_submission (
  accession STRING, filing_date DATE, period_of_report DATE,
  document_type STRING, issuer_cik BIGINT, issuer_name STRING,
  issuer_trading_symbol STRING, aff10b5one INT,
  form4_trans_reported INT, manifest_id STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS bronze.insider_owner (
  accession STRING, owner_cik STRING, owner_name STRING,
  owner_relationship STRING, owner_title STRING, manifest_id STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS bronze.insider_nonderiv_trans (
  accession STRING, nonderiv_trans_sk BIGINT, security_title STRING,
  trans_date DATE, trans_code STRING, trans_shares DOUBLE,
  trans_priceper_share DOUBLE, trans_acquired_disp_cd STRING,
  shares_owned_following DOUBLE, direct_indirect STRING,
  nature_of_ownership STRING, manifest_id STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS bronze.insider_nonderiv_holding (
  accession STRING, nonderiv_holding_sk BIGINT, security_title STRING,
  shares_owned_following DOUBLE, direct_indirect STRING,
  nature_of_ownership STRING, manifest_id STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS bronze.insider_deriv_trans (
  accession STRING, deriv_trans_sk BIGINT, security_title STRING,
  conv_exercise_price DOUBLE, trans_date DATE, trans_code STRING,
  trans_shares DOUBLE, trans_total_value DOUBLE, trans_priceper_share DOUBLE,
  trans_acquired_disp_cd STRING, shares_owned_following DOUBLE,
  direct_indirect STRING, nature_of_ownership STRING, manifest_id STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS bronze.insider_deriv_holding (
  accession STRING, deriv_holding_sk BIGINT, security_title STRING,
  conv_exercise_price DOUBLE, shares_owned_following DOUBLE,
  direct_indirect STRING, nature_of_ownership STRING, manifest_id STRING
) USING DELTA;

-- 13F
CREATE TABLE IF NOT EXISTS bronze.f13_submission (
  accession STRING, filing_date DATE, submission_type STRING,
  manager_cik BIGINT, period_of_report DATE, manifest_id STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS bronze.f13_coverpage (
  accession STRING, report_calendar_or_quarter DATE, is_amendment STRING,
  amendment_no STRING, amendment_type STRING, filing_manager_name STRING,
  report_type STRING, form13f_file_number STRING, manifest_id STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS bronze.f13_infotable (
  accession STRING, infotable_sk BIGINT, name_of_issuer STRING,
  title_of_class STRING, cusip STRING, figi STRING, value DOUBLE,
  sshprnamt DOUBLE, sshprnamt_type STRING, put_call STRING,
  investment_discretion STRING, other_manager STRING,
  voting_auth_sole DOUBLE, voting_auth_shared DOUBLE,
  voting_auth_none DOUBLE, manifest_id STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS bronze.f13_othermanager (
  accession STRING, othermanager_sk BIGINT, manager_cik BIGINT,
  form13f_file_number STRING, crd_number STRING, sec_file_number STRING,
  name STRING, manifest_id STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS bronze.f13_summarypage (
  accession STRING, other_included_managers_count INT,
  table_entry_total INT, table_value_total DOUBLE,
  is_confidential_omitted STRING, manifest_id STRING
) USING DELTA;