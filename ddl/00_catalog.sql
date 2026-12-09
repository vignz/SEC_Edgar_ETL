-- Databricks: catalog, schemas, raw volume.
-- If CREATE CATALOG is blocked, replace `sec` with the default catalog and
-- use sec_ref/sec_bronze/... schema names; record the substitute in SPEC.md.

CREATE CATALOG IF NOT EXISTS sec;
USE CATALOG sec;

CREATE SCHEMA IF NOT EXISTS ref;
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS ops;

CREATE VOLUME IF NOT EXISTS bronze.raw;