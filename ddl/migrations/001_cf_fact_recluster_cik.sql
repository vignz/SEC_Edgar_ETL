-- Migration: re-cluster sec.bronze.cf_fact from form (skewed) to cik (balanced).
-- Fixes the form-keyed write shuffle (26GB / 83% of query memory, 120 distinct
-- form values over 131.6M rows). cik has 12,639 distinct values -> balanced.
--
-- Run in a Databricks notebook / SQL warehouse. CTAS re-clusters in ONE balanced
-- write; no re-ingest of the 19.7GB JSON needed. Verify counts before the swap.
-- This is a production data operation: review and run deliberately.

-- 1. Build the re-clustered copy (one balanced write by cik).
CREATE TABLE sec.bronze.cf_fact_new
USING DELTA
CLUSTER BY (cik)
TBLPROPERTIES ('delta.feature.appendOnly' = 'supported')
AS SELECT * FROM sec.bronze.cf_fact;

-- 2. Verify row counts match (must be equal before swapping).
SELECT
  (SELECT COUNT(*) FROM sec.bronze.cf_fact)     AS old_count,
  (SELECT COUNT(*) FROM sec.bronze.cf_fact_new) AS new_count;

-- 3. Swap (atomic-ish; brief window). Keep the old table until verified.
ALTER TABLE sec.bronze.cf_fact     RENAME TO cf_fact_old_form;
ALTER TABLE sec.bronze.cf_fact_new RENAME TO cf_fact;

-- 4. After confirming the pipeline reads/writes cf_fact correctly, drop the old:
-- DROP TABLE sec.bronze.cf_fact_old_form;

-- 5. Optional: compact + balance files now.
-- OPTIMIZE sec.bronze.cf_fact;

-- Going forward: enable optimizeWrite so append writes stay balanced:
--   spark.databricks.delta.optimizeWrite.enabled = true
--   spark.databricks.delta.autoOptimize.enabled  = true
-- The repo DDL (ddl/03_bronze.sql) now creates cf_fact CLUSTER BY (cik), so a
-- fresh ingest gets the balanced layout automatically.
