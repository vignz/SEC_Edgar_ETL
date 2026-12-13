# Phase 3 — Native Silver (implementation complete; parity gate runs in Databricks)

**Date:** 2026-12-13
**Repo:** `SEC_Edgar_ETL` only. Agent repo untouched; `tools/Stmt_Analysis/` and
`silver_facts.py` (the oracle) frozen. Nothing committed.

---

## 1. Status

- **Implementation: complete.** Native Spark silver + pipeline flag + parity tests written.
- **Offline guard: green.** `pytest tests -q` → **227 passed, 1 skipped** (the Spark
  parity module skips without pyspark); golden masters **5 passed**; modules byte-compile;
  wheel rebuilt with `silver_spark.py` and the `--silver-engine` flag.
- **Local Spark execution: not viable on this Windows box.** The smoke test failed with
  `SocketTimeoutException: Timed out while waiting for the Python worker to connect back`
  (Spark cannot spawn/connect Python workers here). Per the owner's decision, the parity
  gate will be run **in Databricks**, where pyspark + Java + workers are provided by the runtime.

---

## 2. What was built

### `fundamentals_etl/silver_spark.py` (new)
Native port of the silver kernels — no per-CIK loop, no driver collect:
- `cf_facts` / `fsds_facts`: predicates (not-null, cutoff, segments/coreg trim) pushed into
  Spark; **broadcast join** `fsds_num ⋈ fsds_sub` replaces the per-CIK `isin()` full scans (H2).
- `_classify`: exact `classify_period` when-chain (instant / annual 350–380 incl. 364/371 /
  quarter 80–100 / quarter_extended 101–130 / ytd 150–290 / **other** for the 131–149 gap).
- `build_history`: window `superseded_by` (last accn per natural key).
- `build_current`: `AMBIGUOUS_TAG` via strict `> 0.005 * max(1, |latest|)`; null val on conflict.
- `build_index`: keep-types filter, latest filed, `nullif(fp,'')` → FY/Q default, `year(end)`.
- `silver_frames(...)` returns the three DataFrames; `run(...)` reads bronze, writes one
  commit per table via the injected `_write_df`. `limit` sources CIKs from
  `bronze.submissions` (M3 — no `distinct()` over the 100M+ row `cf_fact`).

**Parity-critical ordering:** Python's stable sort inserts companyfacts before fsds.
`_src_rank` (fsds=1) makes Spark deterministic the same way. Within a `(filed, accn)` tie
the history order decides "latest", so windows order by
**(filed, accn, start_date, src_rank)** — `build_current` uses `max(struct(...))` in that
field order, `build_index` uses descending + `row_number()==1`. Output columns are selected
in DDL order (`_write_df` casts by name).

### `jobs/databricks_pipeline.py`
- `--silver-engine spark|python` (default **python**). `_silver_facts` dispatches to
  `silver_spark.run(..., write_df=_write_df)` when spark; the Python per-CIK loop remains
  as the oracle/fallback. Default stays python until the workspace shadow gate passes.

### `tests/test_silver_spark.py` (new)
- Parametrized over all **56 frozen oracle cases**: builds bronze DataFrames from the
  fixture inputs, runs `silver_frames`, asserts row-for-row equality (null-safe,
  order-independent) vs the Python-generated `expected` for history/current/index.
- Column-order guard vs DDL.
- **Databricks-aware fixture:** if `DATABRICKS_RUNTIME_VERSION` is set, uses the cluster's
  active session (no forced `local[2]`, no Java/PYSPARK overrides, does not stop the shared
  session). Otherwise local setup with the portable JDK 17. `importorskip("pyspark")` keeps
  the offline suite green.

---

## 3. How to validate in Databricks (the Phase 3 parity gates)

1. **Oracle gate (plan gate 1):** run the parity module on the cluster:
   ```
   python -m pytest tests/test_silver_spark.py -q
   ```
   All 56 cases + column guard must pass (native == frozen Python oracle).
2. **Real-sample / shadow (gates 2–4):** with bronze loaded,
   ```
   python -m fundamentals_etl.jobs.databricks_pipeline --stage silver_facts --silver-engine python --limit 200
   python scripts/capture_baseline.py --mode live --tables silver.fact_history silver.fact_current silver.period_index
   python -m fundamentals_etl.jobs.databricks_pipeline --stage silver_facts --silver-engine spark --limit 200
   ```
   `exceptAll` both directions vs the python-engine baseline → 0 rows. Confirm MU
   FY2023–FY2026 dates, 52/53-week, 16-week-Q4, `AMBIGUOUS_TAG` fixtures (SPEC S2).
3. **Plan / commits:** confirm a broadcast join in the physical plan and ~3 Delta commits
   total (was ~3N per CIK); record stage timing in `ops.run_log`.
4. Only after gates 1–4 pass, flip `--silver-engine` default to `spark`.

---

## 4. Acceptance checklist

| Criterion | Status |
|---|---|
| Native silver implemented (no per-CIK loop, broadcast join) | Done |
| Pipeline flag + dispatch; python oracle retained | Done |
| Parity tests written (56 oracle cases + column guard), Databricks-ready | Done |
| Offline suite + golden green; compiles; wheel rebuilt | Done (227 + 5) |
| Oracle parity gate executed (native == Python) | **Pending Databricks** |
| Real-sample exceptAll / MU / 52-53wk / 16wkQ4 / AMBIGUOUS fixtures | **Pending Databricks** |
| Broadcast join in plan; ~3 commits; timing recorded | **Pending Databricks** |
| Default flipped to spark | **After gates pass** |

---

## 5. Files

Added: `fundamentals_etl/silver_spark.py`, `tests/test_silver_spark.py`, `docs/PHASE3.md`.
Modified: `fundamentals_etl/jobs/databricks_pipeline.py` (`--silver-engine` + dispatch).
Rebuilt: `dist/*.whl`. Untouched: `silver_facts.py` (oracle), bronze engine, downstream
kernels, `tools/Stmt_Analysis/`, Phase 0 fixtures.

**Environment note:** pyspark 4.3.0 + portable JDK 17 were provisioned for local testing,
but Windows Python-worker connection timeouts make local Spark execution unreliable here;
the gate is designed to run on the Databricks runtime instead. No pyspark dependency was
added to `pyproject.toml`/`uv.lock` (the runtime provides it; the test `importorskip`s).
