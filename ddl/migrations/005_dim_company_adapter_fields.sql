-- Migration: company-dimension fields required by the builder adapter.
--
-- SPEC 7 get_company_info() needs sic_description, industry, public_float,
-- description and website in addition to the original dim_company columns.
-- description/website have no bulk SEC source and stay NULL (N/A allowed).
-- Populated by `--stage dim_company` (fundamentals_etl/dim_company.py).

ALTER TABLE sec.silver.dim_company
  ADD COLUMNS (
    sic_description STRING,
    industry STRING,
    public_float DOUBLE,
    description STRING,
    website STRING
  );