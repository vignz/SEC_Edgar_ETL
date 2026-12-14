-- Migration: liquid clustering + write optimization for the silver fact and
-- canonical tables.
--
-- ddl/04_silver.sql now creates fact_history / fact_current / period_index /
-- canonical_metric with CLUSTER BY (cik). CREATE TABLE IF NOT EXISTS cannot
-- retrofit an existing table, so run this once against the current catalog.
--
-- Why cik: canonical and gold read/group by company, and every silver run
-- replaces these tables wholesale (saveAsTable overwrite), so the next write
-- lands clustered; no separate OPTIMIZE of the old files is needed.
--
-- Requires DBR 15.2+ (serverless ok), the same floor as cf_fact's CLUSTER BY.

ALTER TABLE sec.silver.fact_history     CLUSTER BY (cik);
ALTER TABLE sec.silver.fact_current     CLUSTER BY (cik);
ALTER TABLE sec.silver.period_index     CLUSTER BY (cik);
ALTER TABLE sec.silver.canonical_metric CLUSTER BY (cik);

-- Keep clustered writes from producing many small files. `optimizeWrite`
-- coalesces during the write; `autoCompact` compacts afterwards.
ALTER TABLE sec.silver.fact_history SET TBLPROPERTIES (
  'delta.autoOptimize.optimizeWrite' = 'true',
  'delta.autoOptimize.autoCompact'   = 'true'
);
ALTER TABLE sec.silver.fact_current SET TBLPROPERTIES (
  'delta.autoOptimize.optimizeWrite' = 'true',
  'delta.autoOptimize.autoCompact'   = 'true'
);
ALTER TABLE sec.silver.period_index SET TBLPROPERTIES (
  'delta.autoOptimize.optimizeWrite' = 'true',
  'delta.autoOptimize.autoCompact'   = 'true'
);
ALTER TABLE sec.silver.canonical_metric SET TBLPROPERTIES (
  'delta.autoOptimize.optimizeWrite' = 'true',
  'delta.autoOptimize.autoCompact'   = 'true'
);