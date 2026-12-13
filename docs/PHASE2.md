# Phase 2 — Write Path (completion record)

**Date:** 2026-12-13
**Repo:** `SEC_Edgar_ETL` only. Agent repo untouched; `tools/Stmt_Analysis/` frozen.
Nothing committed (per SPEC 0.3).

---

## 1. Test guard

| Suite | Before Phase 2 | After |
|---|---|---|
| `pytest tests -q` | 213 | **227 passed** |
| `pytest tools/Stmt_Analysis/test_golden_master.py -q` | 5 | **5 passed** |

+14 new tests in `tests/test_write_path.py`. Changed modules byte-compile; wheel
rebuilt and verified to contain the registry, `_StageWriter`, `_write_df`, `RunLog`.

---

## 2. Changes

### B4 — DDL-authoritative schema, never infer (`schemas.py`, `databricks_pipeline.py`)
- Extended the explicit registry to **silver + gold** (`SILVER_SCHEMAS`, `GOLD_SCHEMAS`,
  `ALL_SCHEMAS`, `resolve_schema`). Column lists transcribed from `ddl/04_silver.sql`
  / `ddl/05_gold.sql`; `gold.metrics_annual`'s 126 metric columns are derived lazily
  from `gold.GOLD_METRIC_COLUMNS` (not retyped).
- Replaced `_schema_from_rows` / `_write_schema` / `_SCHEMA_CACHE` (which inferred
  Python `int → LongType` against DDL `INT`) with `_table_schema(spark, table)`:
  registered Delta schema first (unchanged for all P1-created tables), else the
  registry, else a clear `RuntimeError` ("apply ddl/ first"). **Types are never
  inferred from data.**
- For existing tables this is behavior-identical (the old `_write` already preferred
  the registered schema); the fix is the missing-table fallback.

### H3 — one commit per table instead of per CIK (`databricks_pipeline.py`)
- Added `_StageWriter`: buffers a stage's per-key row outputs and flushes in bounded
  batches (`flush_rows=200_000`), **append mode unchanged**. The five stages
  (`_silver_facts`, `_canonical`, `_notes`, `_governance`, `_gold`) now `w.add(...)`
  per key and `return w.close()`. Kernel calls and row content/order are untouched;
  only commit count drops (~3N → ~1 per table, bounded for large stages).
- Added `_write_df(spark, table, df, mode="overwrite")`: cast-by-name to the
  DDL/registered schema, **one atomic commit**. This is the helper the native/Arrow
  stages (Phases 3–6) use to eliminate driver materialization entirely.
- Added `_write_rows` (row-list, DDL schema) replacing `_write`; removed unused `_rows`.

### M10 — batch run_log (`ops.py`, `databricks_pipeline.py::main`)
- Added `ops.RunLog` (run-scoped buffer) + factored `_run_log_row`. `ops.stage` gains
  an optional `run_log=` param: with it, rows buffer; without it, immediate append
  (unchanged — existing tests pass). `main` wraps the stage loop in `try/finally` and
  flushes once per run (even on failure). One Delta commit / JSON write per run
  instead of one per stage. Same rows.

---

## 3. Deliberate scope decisions

- **Append, not overwrite, in Phase 2.** The plan mentions overwrite for full-rebuild
  idempotency. Switching the silver/gold stages to overwrite *now* would change rerun
  semantics (replace vs append) — a behavior change beyond the approved B2. Phase 2
  keeps **append** (identical output and rerun behavior to before); the buffered writer
  only reduces commits. Atomic single-commit **overwrite** arrives with `_write_df` in
  the native phases (3–6), where a stage is one DataFrame write. Silver/gold rerun
  duplication is addressed by Phase 9 (incremental + MERGE), not here.
- **`_StageWriter` is interim.** Phases 3–6 replace the per-key loops + buffer with
  native/Arrow `_write_df` (true single commit, no driver row materialization). The
  buffer delivers the Phase 2 commit reduction without touching stage logic.

---

## 4. Workspace verification pending (no local Spark)

Offline-proven: registry contents/types, `_table_schema` resolution (registered →
registry → error, no inference), `_write_rows` single commit, `_StageWriter`
buffering/threshold/close + one-commit-per-table + row/order/append preservation,
`RunLog` batching (Spark + JSON) and `stage` buffered/immediate paths.

To confirm in the workspace:
1. **Schema diff vs DDL empty** for every written table (`_table_schema` returns the
   registered Delta schema; `DESCRIBE` matches `ddl/`).
2. **Commit count** via `DESCRIBE HISTORY` on silver/gold tables: ~1 per table per run
   (was ~N per CIK); `ops.run_log` one commit per run.
3. **Row counts / `exceptAll`** vs the Phase 0/1 baseline unchanged (append semantics
   preserved).
4. `_write_df` cast-by-name + overwrite exercised when Phases 3–6 land.

---

## 5. Acceptance checklist

| Criterion | Status |
|---|---|
| Registry covers silver/gold; no data inference (B4) | Done (offline tests) |
| Schema diff vs DDL empty | Done by construction (registered schema); confirm in workspace |
| Row counts / content equal | Done (offline writer tests); confirm vs baseline in workspace |
| Commit count ~3N → ~1 per table (H3) | Done (offline); measure in workspace |
| run_log one commit per run (M10) | Done (offline) |
| Full suite + golden green | Done (227 + 5) |
| Wheel rebuilt with Phase 2 | Done |

---

## 6. Files

Modified: `fundamentals_etl/schemas.py`, `fundamentals_etl/ops.py`,
`fundamentals_etl/jobs/databricks_pipeline.py` (helpers + 5 stage write-plumbing + main).
Added: `tests/test_write_path.py`, `docs/PHASE2.md`. Rebuilt: `dist/*.whl`.
Untouched: bronze engine (Phase 1), silver/canonical/notes/governance/gold **kernels**,
publish/read_client, `tools/Stmt_Analysis/`, Phase 0 fixtures/oracle.

**Declared fixes:** B4 implemented here. B1 → Phase 5, B3 → deferred. B2 done in Phase 1.
