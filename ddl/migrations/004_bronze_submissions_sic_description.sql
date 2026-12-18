-- Migration: carry the SEC submissions `sicDescription` into bronze.
--
-- silver.dim_company needs it for the builder's get_company_info()
-- (sic_description / industry). Existing rows stay NULL until the submissions
-- archive is parsed again (new archive version, or clear its .parse_marker).

ALTER TABLE sec.bronze.submissions
  ADD COLUMNS (sic_description STRING);