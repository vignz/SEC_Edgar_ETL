# SEC EDGAR ETL — fundamentals_v1

Batch ETL for Steps 4–6 of the agent: SEC bulk data → Databricks gold → MotherDuck serving.

- Spec: `docs/SPEC.md`
- Frozen reference: `tools/Stmt_Analysis/` (commit in `REFERENCE_VERSION`)
- New code: `fundamentals_etl/`
- Tests: `tests/`
- Databricks smoke test: `notebooks/NB_Test_DataBricks.py`

## Quick start

```powershell
uv sync --extra dev
uv run python -m pytest tests -q
uv run python -m pytest tools/Stmt_Analysis/test_golden_master.py -q
```

Expected: `5 passed` for each command.

## Current status

- **P0** — local baseline and environment probe: done.
- **P1** — package, DDL, ref seeds: done.
- **P2** — SEC/FSDS/FSNDS/insider/13F ingest with conditional GET, checksums, zip validation, manifest: done. Fixture-tested; live index resolution verified (FSDS 2026q3, FSNDS 2026_11, insider 2026q3, 13F Jun–Aug 2026) and live conditional GET verified (ticker file: `downloaded` → `not_modified`).
- **P3** — bronze parse: explicit schemas and streaming parsers for companyfacts, submissions, FSDS, FSNDS, insider, and 13F; fixture-tested (25 tests) and smoke-tested on real FSDS/FSNDS/insider/13F archives.
- **P4** — silver facts and periods: `fact_history`, `fact_current` with `AMBIGUOUS_TAG`, `period_index`, 52/53-week and 16-week-Q4 classification, FSDS/companyfacts reconciliation; smoke-tested on real FSDS data.
- **P5** — canonical metrics: reference `TAG_CHAINS`/`STATEMENT_FIELDS`, 24 derivers in order, annual + quarterly series, QTD/YTD filtering, `silver.canonical_metric` row mapping; smoke-tested on real AMD FSDS rows.
- **P6** — notes and filing extras: FSNDS report frames, segment data (dimensional + label-mapped), debt maturity, anti-dilutive dilution, going-concern text scan, `silver.filing_notes` row shape; smoke-tested on real FSNDS reports.
- **P7** — insider/13F silver: reference normalizers, 200-filing cap, OpenFIGI CUSIP→ticker→CIK, 13F dedupe/value scale/options, provisional-period marking, gap-fill merge, `silver.insider_txn`/`holding_13f` rows; 7 tests.
- **P8** — gold metrics and peers: 126-column `metrics_annual`, quarterly row, ratios/growth/benchmarks, peer frame + percentiles, checks, valuation basis, insider/13F summaries, basic alerts, `gold.builder_inputs` row; 6 tests.
- **P9** — document builder: `PrefetchedAnalyzer`, `build_fundamentals_v1`, frozen clock/content hash, section split, `gold.fundamentals_doc` row; T1 exact golden passes.
- **P10** — publish and read: DuckDB/MotherDuck stage+swap publisher, changed-content selection, `publish_log`/`publish_state`, TTL/LRU serving reader, price injection, freshness; 5 tests.
- **P11** — jobs and monitoring: `ops.run_log`/`ops.manifest` utilities, `databricks_pipeline.py` stage entrypoints (ingest → bronze → silver_facts → canonical → notes/governance → gold → publish), `databricks.yml` Asset Bundle with nightly schedule; 5 tests.
- **P12** — parity and cutover: structural/corpus diff, declared-change allowlist, shadow comparison, `FUNDAMENTALS_SOURCE` policy + live fallback, parity job, cutover runbook; 7 tests.
- Next: run the T2 corpus/shadow validation and close the P8/P11 builder-input gaps.

## Commands

Environment probe (local; add `--network` in Databricks with secrets set):

```powershell
uv run python -m fundamentals_etl.jobs.probe_env
uv run python -m fundamentals_etl.jobs.probe_env --network
```

Generate ref seed CSVs:

```powershell
uv run python seeds/seed_ref.py --out seeds/out --version v1
```

Regenerate the wide gold metrics DDL:

```powershell
uv run python seeds/generate_metrics_ddl.py
```

Apply DDL in Databricks, in order: `ddl/00_catalog.sql`, `01_ops.sql`, `02_ref.sql`, `03_bronze.sql`, `04_silver.sql`, `05_gold.sql`, `05a_gold_metrics.sql`, `06_serving.sql`.

## Guardrails

- Do not edit `tools/Stmt_Analysis/`; it is the frozen formula reference.
- Do not rewrite formulas in SQL; import the reference or copy pure methods with a source comment.
- No network in unit tests; live checks use the `integration` marker.
- Do not commit unless asked.