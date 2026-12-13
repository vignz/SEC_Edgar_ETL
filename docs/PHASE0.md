# Phase 0 — Baseline, Harness, Prerequisites (completion record)

**Date:** 2026-12-13
**Repo:** `SEC_Edgar_ETL` only. The agent repo (`langchain_nitrex_agent`) is untouched.
**Constraint honored:** no ETL transformation logic changed; `tools/Stmt_Analysis/`
frozen at `dae6e88`; pre-existing uncommitted bronze-engine work left intact;
nothing committed (per SPEC 0.3 "do not commit unless asked").

---

## 1. Test guard (plan 0.7)

| Suite | Before | After |
|---|---|---|
| `pytest tests -q` | 94 passed | **191 passed** |
| `pytest tools/Stmt_Analysis/test_golden_master.py -q` | 5 passed | **5 passed** |

94 = the HANDOVER's 79 plus 15 from the in-progress `spark_bronze` work already in
the working tree. +97 new Phase 0 tests. Golden masters never regenerated.

Run with the repo's CPython 3.13 venv (`.venv/Scripts/python.exe`); do not let uv
select a managed 3.14 (breaks edgartools import in the precompute extra).

---

## 2. Delivered locally (repo-side)

### 0.5 Parity toolkit — `tests/parity_utils.py` (+ `tests/test_parity_utils.py`, 11 tests)
Offline-safe (no module-level pyspark). `normalize_row`/`sort_rows` (null-safe,
deterministic tie-break), `assert_rows_equal`, `schema_diff`/`assert_schema_equal`
(Spark StructType or plain tuples), `canonical_hash`, `assert_hash_stable`,
`parse_date_columns`; Spark helpers `assert_frames_equal`, `assert_except_all_empty`,
`table_snapshot`. This is the "before/after" comparator for every later phase.

### 0.6 Silver oracle — `scripts/generate_silver_oracle.py` + `tests/test_silver_oracle.py` (79 tests)
Frozen fixture `tests/fixtures/oracle/silver_cases.json`: **56 cases** (31 hand-crafted
edge cases + 25 seeded-random property cases, seed 20261213) and **14 classify
boundaries**. Covers: 52/53-week (364/371), 16-week Q4 (112), ytd (181), the 131–149
"other" gap, instant/null-start, 20-F/40-F, amendments, superseded_by, AMBIGUOUS_TAG
strict `>` tolerance (exact 0.5% boundary, `max(1,|latest|)` floor), null filed/accn
ordering, **companyfacts-before-fsds stable-sort tie-break**, cf/fsds start disagreement,
empty `fp` defaults, FSDS taxonomy rules (`/` split, `version==adsh→custom`, empty→custom),
segments/coreg exclusion, `qtrs*91` start approximation, qtrs=0 instant, cutoff filter,
period_index keep-types. The test is both a kernel drift guard and the Phase 3 row-level
oracle. Regenerate with `.venv/Scripts/python.exe scripts/generate_silver_oracle.py`.

### 0.4 Baseline capture — `scripts/capture_baseline.py` (+ `tests/test_capture_baseline.py`, 2 tests)
- `--mode kernels` (local, no Spark): froze `tests/fixtures/baseline/kernels/silver_summary.json`
  (counts + hashes, 12 cases) and `canonical_baseline.json` (790 canonical rows, 12 cases).
- `--mode live` (workspace): snapshots Delta tables (count, schema, sorted rows, sha256)
  via `table_snapshot`; `TABLE_KEYS` maps silver/gold/bronze natural keys.

### 0.2 Job runtime / wheel / secrets
- `pyproject.toml` already packages `fundamentals_etl` + `tools` (hatchling). Built
  `dist/sec_edgar_etl-0.1.0-py3-none-any.whl` with `uv build --wheel`; verified it contains
  all kernels (fin_metrics/fin_json_report/fin_signals/fin_checks, canonical/silver_facts/
  notes/governance/gold).
- `databricks.yml`: added `etl_wheel` variable (Volume path) and the wheel to all four
  job environments' `dependencies`. Job-level `environment_variables` (SEC_CATALOG,
  PYTHONPATH) already present.
- `run_pipeline.py`: added guarded `_bootstrap_secrets()` — populates `SEC_USER_AGENT`
  (sec/user_agent) and `motherduck_token` (md/writer_token) from dbutils.secrets when in a
  workspace and not already set; no-op locally; never prints values. Mirrors the notebook
  pattern and `sources/http.py::_databricks_secret`. Tests: `tests/test_run_pipeline_bootstrap.py` (3).

### 0.1 Probe extension — `fundamentals_etl/jobs/probe_env.py` (+ `tests/test_probe_databricks.py`, 2 tests)
Added `check_databricks(spark)` + `--databricks` flag: catalog creation/USE, serverless
library imports (incl. wheel importability), Spark conf (AQE/skewJoin/shuffle.partitions/
timeZone/ansi), quota note. Existing local/sec/motherduck checks unchanged.

---

## 3. Pending workspace / owner actions (cannot run from this machine)

These complete the Phase 0 acceptance; run them in the actual Databricks workspace.

1. **0.3 Rotate the exposed MotherDuck token** (HANDOVER 4) in the MotherDuck console;
   update the `md/writer_token` secret. Owner action.
2. **0.3 Verify catalog/DDL:** `SHOW CATALOGS;` confirm `sec`; re-apply `ddl/00..05a`
   if needed; clean stray default-catalog objects (HANDOVER 4).
3. **0.2 Upload wheel + deploy:**
   ```
   databricks fs mkdirs /Volumes/sec/bronze/raw/wheels
   databricks fs cp dist/sec_edgar_etl-0.1.0-py3-none-any.whl /Volumes/sec/bronze/raw/wheels/sec_edgar_etl-0.1.0-py3-none-any.whl
   databricks bundle validate -t dev
   databricks bundle deploy -t dev
   ```
   Use the working CLI v1.24.0 executable (HANDOVER 4). Confirm executors import the wheel.
4. **0.1 Connectivity/quota gate (SPEC P0):** in a job/notebook with secrets set:
   ```
   python -m fundamentals_etl.jobs.probe_env --network --databricks
   ```
   **Gate:** if `sec.gov` or MotherDuck is unreachable, or catalog creation is blocked,
   stop and choose external ingest/publish or a paid workspace (SPEC 2.4) before Phase 1.
5. **0.4 Live baseline capture** (after ingest + stages on real samples):
   ```
   python -m fundamentals_etl.jobs.databricks_pipeline --stage bronze --source fsds --limit-files 20
   python -m fundamentals_etl.jobs.databricks_pipeline --stage silver_facts --limit 200
   python -m fundamentals_etl.jobs.databricks_pipeline --stage canonical --limit 200
   python -m fundamentals_etl.jobs.databricks_pipeline --stage notes --limit 200
   python -m fundamentals_etl.jobs.databricks_pipeline --stage governance --limit 200
   python -m fundamentals_etl.jobs.databricks_pipeline --stage gold --limit 200
   python scripts/capture_baseline.py --mode live --limit 200
   ```
   Repeat at `--limit 20`. Commit `tests/fixtures/baseline/live_*` as the Phase 1+ "before".

---

## 4. Acceptance checklist

| Criterion | Status |
|---|---|
| Toolkit + oracle tests green | Done (191 + 5) |
| Kernel baseline fixtures captured | Done (local kernels mode); live capture pending workspace |
| Wheel builds and contains kernels | Done; executor import pending deploy + probe |
| Probe covers P0 checks and is documented | Done (code + this doc); workspace run pending |
| Job runtime/secrets wired in repo | Done (YAML wheel + launcher bootstrap); deploy pending |
| Connectivity/quota gate passed | **Pending workspace (blocking for Phase 1)** |
| Token rotated / catalog verified | **Pending owner** |

---

## 5. Declared behavior fixes — NOT implemented in Phase 0

Carried forward for explicit sign-off (see optimization plan §2). Phase 0 changes no
observable ETL behavior.

- **B1** `_notes` filters `fsnds_dim` by nonexistent `adsh` (crash) → fix in Phase 5.
- **B2** bronze duplicate-on-rerun → idempotency gate in Phase 1.4.
- **B3** notes/governance `--limit 1000` non-deterministic truncation → deferred (post-plan).
- **B4** `_schema_from_rows` type drift → DDL-authoritative schema in Phase 2.

## 6. Files

Added: `tests/conftest.py`, `tests/parity_utils.py`, `tests/test_parity_utils.py`,
`tests/test_silver_oracle.py`, `tests/test_capture_baseline.py`,
`tests/test_probe_databricks.py`, `tests/test_run_pipeline_bootstrap.py`,
`scripts/generate_silver_oracle.py`, `scripts/capture_baseline.py`,
`tests/fixtures/oracle/silver_cases.json`, `tests/fixtures/baseline/kernels/*.json`,
`docs/PHASE0.md`, `dist/*.whl` (build artifact).
Modified (additive): `databricks.yml`, `run_pipeline.py`,
`fundamentals_etl/jobs/probe_env.py`.
Untouched pre-existing work: `fundamentals_etl/bronze.py`,
`fundamentals_etl/jobs/databricks_pipeline.py`, `fundamentals_etl/spark_bronze.py`,
`tests/test_bronze.py`, `tests/test_spark_bronze.py`.
