# Phase 1 — Bronze Hardening (completion record)

**Date:** 2026-12-13
**Repo:** `SEC_Edgar_ETL` only. Agent repo untouched; `tools/Stmt_Analysis/` frozen.
**Builds on:** the working-tree bronze engine (`spark_bronze.py`) already in progress.
Nothing committed (per SPEC 0.3).

---

## 1. Test guard

| Suite | Before Phase 1 | After |
|---|---|---|
| `pytest tests -q` | 191 | **213 passed** |
| `pytest tools/Stmt_Analysis/test_golden_master.py -q` | 5 | **5 passed** |

+22 new tests in `tests/test_bronze_phase1.py`. Golden masters never regenerated.
Changed modules byte-compile; wheel rebuilt (`dist/sec_edgar_etl-0.1.0-py3-none-any.whl`)
and verified to contain the grouped writer, gate helpers, and parallel repack.

---

## 2. Changes

### 1.1 Single-pass submissions (H5) — `bronze.py`, `jobs/databricks_pipeline.py::_bronze`
- Added `write_bronze_grouped(spark, (table,row) stream, batch_size=50_000)`: one pass
  over `submissions.zip` feeds both `bronze.submissions` and `bronze.filing` via
  per-table buffers. Replaces the two `iter_submissions` generators (the 1.58 GB zip
  was parsed twice).
- `_bronze` python branch now calls it once. Test proves `iter_submissions` is invoked
  exactly once and per-table rows equal the two-pass reference.
- `write_bronze` default `batch_size` lowered 250k → 50k (bounds driver RAM per
  `createDataFrame` batch). Output rows identical; only commit granularity changes.

### 1.2 Cast pruning (M2) — `spark_bronze.py`
- Added pure predicate `_can_prune_cast(src_type_name, target_type_name)`: prunes only
  `date/timestamp/long/integer` when the read schema already produced the target type.
  Strings keep trim + empty→null; doubles keep the `isnan` guard.
- `_convert_col(name, dtype, src_dtype=None)` early-returns `F.col(name)` when prunable;
  `_to_bronze` passes each input column's dtype from `df.schema`.
- Removes ~18 redundant date parses per companyfacts row (6-way `try_to_date` coalesce ×
  3 date columns) and the `long→double→long` cik round-trip; also removes the double
  conversion on TSV columns (`_tsv_source` converts, then `_to_bronze` re-converts).
- **Parity:** idempotent by construction — `try_to_date` on an already-DATE column returns
  the same date (null→null); CIK < 2^53 so the long round-trip is lossless. Predicate
  unit-tested offline; row-level proof is the workspace `exceptAll` gate below.

### 1.3 Parallel repack (M1) — `spark_bronze.py::repack_zip`
- Production path (`limit=None`) now decompresses members with a `ThreadPoolExecutor`
  (zlib releases the GIL); each worker owns one part file and its **own** `ZipFile`
  handle. `max_workers` defaults to `min(parts, cpu*2, 16)`.
- Smoke-test path (`limit` set) keeps the exact original sequential semantics (limit
  counts usable members in archive order) — deterministic, unchanged.
- Marker (size+mtime+parts+limit) preserved. Member bytes identical; only part-file
  distribution changes (bronze has no row-order contract).
- Tests: content equivalence vs `_one_line_json` ground truth (incl. multiline
  reserialization + unusable-member skipping), 200-member no-duplicate coverage,
  marker idempotency, limit-branch exactness.

### 1.4 Idempotency gate (H6, **declared fix B2**) — `bronze.py`, `spark_bronze.py`, `_bronze`
- Shared helpers: `archive_stamp`, `parse_fingerprint`, `parse_marker_path`,
  `already_parsed`, `mark_parsed`. A per-archive marker under `<raw>/.parse_markers/`
  keyed by archive size+mtime **and structural parse params** (source, engine,
  manifest_id, shard, limit_files, repack_parts, mode).
- Both engines skip an unchanged, already-parsed archive and mark only after a
  successful write. **Second run writes 0 rows** (tested for the python engine).
- Spark engine: `run(..., marker_dir, gate_params)`; `_companyfacts`/`_submissions`/
  `_tsv_source` check/mark per archive.
- **Refinement vs plan:** the rolling `--years`/cutoff is **excluded** from the
  fingerprint. Bronze is append-only; re-parsing an unchanged archive because the
  6-year window shifted a day would duplicate the overlap. The cutoff applies at first
  parse per archive version; to change the window, force a rebuild (remove
  `.parse_markers` or ingest a new archive version). `manifest_id` must be stable per
  archive version (default `"manual"` is). Test `test_bronze_gate_ignores_rolling_window`
  locks this in.

---

## 3. Workspace verification pending (cannot run locally — no Spark)

The pure logic and python-engine behavior are proven offline. The Spark-expression
paths must be confirmed in the workspace against the Phase 0 baseline:

1. **Bronze row parity (1.2/1.3):** after ingest + `--stage bronze --engine spark`,
   for each bronze table run `exceptAll` both directions vs the pre-Phase-1 baseline
   (or vs `--engine python` output on the same archives). Expect 0 rows each way.
   ```
   python scripts/capture_baseline.py --mode live --tables bronze.cf_fact bronze.submissions bronze.filing bronze.fsds_num bronze.fsnds_num
   ```
2. **Second-run idempotency (1.4, Spark engine):** run `--stage bronze --engine spark`
   twice with the same `--manifest-id` and unchanged archives; second run reports 0 rows
   and writes no new Delta commits.
3. **Repack speedup (1.3):** measure wall-clock of the companyfacts/submissions repack
   before/after (expect ~4–8× on the decode-bound pass); record in `ops.run_log`.
4. **Cast-pruning CPU (1.2):** confirm the bronze stage SQL metrics show fewer
   expressions / lower CPU per row; output unchanged per (1).

---

## 4. Acceptance checklist

| Criterion | Status |
|---|---|
| Single-pass submissions; rows identical | Done (offline test) |
| Cast pruning idempotent; predicate correct | Done (offline); row parity pending workspace |
| Parallel repack content-equivalent; marker/limit preserved | Done (offline) |
| Second run writes 0 rows (python engine) | Done (offline test) |
| Second run writes 0 rows (Spark engine) | **Pending workspace** |
| Bronze `exceptAll` == baseline (Spark engine) | **Pending workspace** |
| Repack wall-clock measured | **Pending workspace** |
| Full suite + golden green | Done (213 + 5) |
| Wheel rebuilt with Phase 1 | Done |

---

## 5. Declared fixes status

- **B2** (bronze duplicate-on-rerun): **implemented** via the 1.4 gate. This is the only
  intentional observable behavior change in Phase 1 (rerun now skips instead of
  duplicating); first-run output is identical.
- **B1** (notes `fsnds_dim.adsh` crash): Phase 5. **B3** (limit truncation): deferred.
  **B4** (schema inference drift): Phase 2.

## 6. Files

Modified: `fundamentals_etl/bronze.py`, `fundamentals_etl/spark_bronze.py`,
`fundamentals_etl/jobs/databricks_pipeline.py` (`_bronze` only).
Added: `tests/test_bronze_phase1.py`, `docs/PHASE1.md`. Rebuilt: `dist/*.whl`.
Untouched: silver/canonical/notes/governance/gold/publish kernels, `tools/Stmt_Analysis/`,
the Phase 0 fixtures/oracle (still valid — Phase 1 changes no downstream logic).
