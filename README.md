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
- Next: **P3 — bronze parse**.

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