# Phase 4 — Canonical via Arrow (implementation complete; parity gate runs in Databricks)

**Date:** 2026-12-13
**Repo:** `SEC_Edgar_ETL` only. Agent repo untouched; `canonical.py` and
`tools/Stmt_Analysis/` (the resolver + 24 derivers) **frozen / unchanged**. Nothing committed.

---

## 1. Status

- **Implementation: complete.** Arrow-distributed canonical + pipeline flag + parity tests.
- **Offline guard: green.** `pytest tests -q` (Spark gates excluded) → **227 passed**;
  the two Spark parity modules **skip cleanly** without pyspark (`2 skipped`); modules
  byte-compile; golden masters and wheel rebuilt (see §4).
- **Local Spark execution: not viable on this Windows box** (Python-worker socket timeout,
  same as Phase 3). The Arrow parity gate runs **in Databricks**, where the runtime provides
  pyspark + pyarrow + Java + working workers, and the project wheel is on executors.

---

## 2. What was built

### `fundamentals_etl/canonical_spark.py` (new)
- `canonical_frame(facts_df, index_df, schema, cutoff)`: tags `fact_current` rows `_kind=fact`
  and `period_index` rows `_kind=index`, unions (`allowMissingColumns`), then
  **`groupBy("cik").applyInPandas(run, schema)`** — one Arrow group per CIK, parallel on
  executors. The group function calls **`canonical.canonicalize_cik` verbatim** (kernel
  unchanged → parity by construction).
- **JSON round-trip** of each group's input (`pdf.to_json(orient="records", date_format="iso")`
  → `json.loads`) guarantees native Python types, preventing the numpy.int64 → `"2026"`
  string trap in downstream `json.dumps(default=str)`. ISO date strings are safe: every
  kernel date consumer uses `_iso` / string comparison.
- Cutoff pushed into Spark before the union; `run(...)` reads silver tables, writes one
  commit via the injected `_write_df`. `limit` semi-joins CIKs from `fact_current`.

### `jobs/databricks_pipeline.py`
- `--canonical-engine spark|python` (default **python**). `_canonical` dispatches to
  `canonical_spark.run(..., write_df=_write_df)` when spark; the Python per-CIK loop remains
  as oracle/fallback. Default stays python until the workspace shadow gate passes.

### `tests/test_canonical_spark.py` (new)
- Parametrized over all **56 frozen silver-oracle cases**: inputs = each case's
  `fact_current` / `period_index`; expected = `canonicalize_cik` run directly on those rows;
  actual = `canonical_frame` (Arrow). Asserts row-for-row equality on
  `value / null_reason / attempted_tags / source_tag / meta / scale / fiscal_year`.
- **Native-type guard:** `fiscal_year` is `int` (not `"2026"`), `attempted_tags` is `list`,
  output columns match the `canonical_metric` DDL order.
- Databricks-aware session fixture (cluster session, no forced local mode);
  `importorskip("pyspark")` + `importorskip("pyarrow")` keep the offline suite green.

---

## 3. Prerequisite & how to validate in Databricks

**Prerequisite:** the project wheel (`fundamentals_etl` + `tools.Stmt_Analysis`) must be
importable **on executors** (Phase 0 deploy step: `etl_wheel` dependency in `databricks.yml`).
`applyInPandas` runs the kernel on executors, so `canonical` → `fin_metrics` must resolve there.

1. **Oracle gate:** `python -m pytest tests/test_canonical_spark.py -q` → all 56 cases +
   native-type guard pass (Arrow == kernel).
2. **Golden CIKs / shadow:** with silver loaded,
   ```
   python -m fundamentals_etl.jobs.databricks_pipeline --stage canonical --canonical-engine python --limit 200
   python scripts/capture_baseline.py --mode live --tables silver.canonical_metric
   python -m fundamentals_etl.jobs.databricks_pipeline --stage canonical --canonical-engine spark --limit 200
   ```
   `exceptAll` both directions → 0 rows; spot-check MU/AMD/AAPL `value/null_reason/
   attempted_tags/source_tag/meta/scale`.
3. **Plan:** one Spark job; executor parallelism visible; T1 golden green.
4. Flip `--canonical-engine` default to `spark` only after the gates pass.

---

## 4. Acceptance checklist

| Criterion | Status |
|---|---|
| Arrow groupBy.applyInPandas; kernel unchanged | Done |
| JSON round-trip native-type guard | Done (test) |
| Pipeline flag + dispatch; python oracle retained | Done |
| Parity tests written (56 cases + type guard), Databricks-ready | Done |
| Offline suite green; Spark gates skip; compiles | Done (227 + 2 skipped) |
| Golden masters green; wheel rebuilt with canonical_spark | Done (see run) |
| Arrow parity gate executed (Arrow == kernel) | **Pending Databricks** |
| Golden-CIK / shadow exceptAll empty | **Pending Databricks** |
| Wheel on executors confirmed | **Pending Databricks deploy** |
| Default flipped to spark | **After gates pass** |

---

## 5. Files

Added: `fundamentals_etl/canonical_spark.py`, `tests/test_canonical_spark.py`, `docs/PHASE4.md`.
Modified: `fundamentals_etl/jobs/databricks_pipeline.py` (`--canonical-engine` + dispatch).
Rebuilt: `dist/*.whl`. Untouched: `canonical.py`, `silver_facts.py`, `silver_spark.py`,
downstream kernels, `tools/Stmt_Analysis/`, Phase 0 fixtures.
