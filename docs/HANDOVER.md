# Session Handover — SEC EDGAR ETL / fundamentals_v1

**Date:** 2026-12-09  
**New repo:** `C:\Users\Vignesh\Documents\Submission\SEC_Edgar_ETL`  
**Old agent repo:** `C:\Users\Vignesh\Documents\Submission\langchain_nitrex_agent`  
**Reference code:** `tools/Stmt_Analysis/`, pinned at commit `dae6e88` (`REFERENCE_VERSION`).

This file is the continuation context for a new chat. Read it first, then inspect the repo.

---

## 1. Goal

Replace live Steps 4–6 of the agent (SEC financial statements, ratios/peers, insider/13F) with a batch ETL:

```text
SEC bulk files → Databricks bronze → silver → gold → MotherDuck → Agent read
```

The agent should read one prebuilt `fundamentals_v1` document at millisecond latency. Price remains a read-time field.

The architecture review is in the old repo:
- `docs/fundamentals_v1_etl_architecture.md` (review/verdict)
- `docs/fundamentals_v1_databricks_build.md` (build spec; copied to new repo as `docs/SPEC.md`)

---

## 2. Repositories and docs

### New ETL repo

```text
SEC_Edgar_ETL/
  pyproject.toml
  uv.lock
  README.md
  REFERENCE_VERSION              # dae6e88
  databricks.yml                 # 3 deployed jobs (dev target)
  docs/
    SPEC.md                      # Claude Code build spec
    CUTOVER.md                   # P12 runbook
    HANDOVER.md                  # this file
  ddl/                           # 00_catalog … 06_serving
  seeds/                         # seed_ref.py, generate_metrics_ddl.py, out/
  tools/Stmt_Analysis/           # frozen vendored reference
  fundamentals_etl/
    config.py, ddl.py, schemas.py, bronze.py,
    silver_facts.py, canonical.py, notes.py, governance.py,
    gold.py, builder_adapter.py, build_docs.py,
    publish.py, read_client.py, ops.py
    sources/
      http.py, manifest.py, index.py, ingest.py,
      sec_bulk.py, fsds.py, fsnds.py, insider.py, f13.py
    jobs/
      ingest_sources.py, databricks_pipeline.py
  tests/
    test_ddl, test_ddl_sql, test_seeds, test_ingest,
    test_bronze, test_silver_facts, test_canonical, test_notes,
    test_governance, test_gold, test_build_docs, test_publish_read,
    test_ops, test_pipeline
```

### Old agent repo

- Live Steps 4–6 entry point: `tools/stmt_analysis_tool.py`
- Engine: `tools/Stmt_Analysis/stock_financial_analyzer.py`
- Golden masters: `tools/Stmt_Analysis/testdata/golden_report.json`, `golden_series.json`
- The new repo vendors `tools/Stmt_Analysis` unchanged.

---

## 3. Current implementation status

| Phase | Status | Notes |
|---|---|---|
| P0 probe | Removed | Probe tooling was removed from the repository. Databricks Python is 3.12.3; reference imports work. |
| P1 DDL/seeds | Done | DDL applies after the comment-aware splitter fix; ref seed CSVs generated but **not loaded into Delta**. |
| P2 ingest | Done | Conditional GET, sha256, zip validation, manifest. Live index resolution verified; live ticker conditional GET verified (`downloaded` → `not_modified`). Full 3 GB bulk download not run. |
| P3 bronze parse | Done | Explicit schemas + Spark parsers for companyfacts, submissions, FSDS, FSNDS, insider, 13F. Smoke-tested on real FSDS/FSNDS/insider/13F. |
| P4 silver facts | Done | `fact_history`, `fact_current` (AMBIGUOUS_TAG), `period_index`, 52/53-week and 16-week-Q4 classification. Smoke-tested on real FSDS sample. |
| P5 canonical | Done | Reuses reference tag chains/derivers; annual + quarterly; QTD/YTD filtering. Smoke-tested on real AMD FSDS rows. |
| P6 notes | Done | FSNDS report frames, segment/debt/dilution/going-concern. Real smoke found many filings with text-only tables; full parity not run. |
| P7 governance | Done | Insider/13F normalization, 200-filing cap, OpenFIGI client, provisional periods, gap merge. Real samples for insider/13F. |
| P8 gold | **Partial** | 126-column `metrics_annual`, latest quarter, ratios/growth/benchmarks, peer frame/percentiles/baseline, checks, valuation basis, simplified insider/13F summaries, basic alerts, builder-input row shape. Exact quarterly/TTM, full alerts, and full summaries missing. |
| P9 builder | Done (T1) | `PrefetchedAnalyzer`, `build_fundamentals_v1`, content hash, section split, `gold_doc_row`. T1 golden exact passes. T2 corpus not run. |
| P10 publish/read | Done | DuckDB/MotherDuck stage+swap, changed content hashes, `publish_log`/`publish_state`, TTL/LRU reader, price injection, freshness. Live MotherDuck not tested. |
| P11 jobs | Partial | `ops.run_log`/`manifest`, pipeline stages `ingest`, `bronze`, `silver_facts`, `canonical`, `notes`, `governance`, `gold`, `publish`; dry-run tested. No `build` stage. |
| P12 parity | Done (code) | Structural/corpus diff, allowlist, shadow, `FUNDAMENTALS_SOURCE` policy, parity job, cutover runbook. No real T2/shadow run. |

**Last test result:** `79 passed` in `tests/`, `5 passed` in `tools/Stmt_Analysis/test_golden_master.py`. The Databricks deployment changed only YAML after that.

---

## 4. Databricks deployment state

`databricks.yml` has a `dev` target:

```yaml
targets:
  dev:
    workspace:
      host: https://dbc-76aba928-57e4.cloud.databricks.com
```

Three jobs are deployed under:

`/Workspace/Users/vigneshviky.rg@gmail.com/.bundle/sec-edgar-etl/dev`

| Job | URL |
|---|---|
| `sec-raw-bronze-dev` | `https://dbc-76aba928-57e4.cloud.databricks.com/jobs/989326840006797` |
| `sec-silver-dev` | `https://dbc-76aba928-57e4.cloud.databricks.com/jobs/970986358867659` |
| `sec-gold-serving-dev` | `https://dbc-76aba928-57e4.cloud.databricks.com/jobs/490064215928471` |

Validation passed:

```text
Validation OK!
```

Deploy created 3 jobs. **No job has been run.**

### Current Databricks caveats

- `environment_version: "6"` is defined at job level (list), not top level.
- Task-level `environment_variables` was removed because CLI v1.24.0 rejected it. The jobs currently have **no `PYTHONPATH`, `SEC_USER_AGENT`, or `motherduck_token`** from YAML.
- `spark_python_task` runs `fundamentals_etl/jobs/databricks_pipeline.py`; without `PYTHONPATH`/a wheel, `import fundamentals_etl` may fail.
- The CLI wrapper prefers v0.18.0 in `PATH`; the working v1.24.0 executable is:
  `C:\Users\Vignesh\AppData\Local\Microsoft\WinGet\Links\databricks.exe`
- `sec` catalog/DDL state must be re-verified. An earlier DDL run created tables in the default catalog because `USE CATALOG sec` failed; the code and DDL now use `sec`, but the workspace may still contain stray default-catalog objects.
- The earlier MotherDuck JWT appeared in an error/log and must be rotated.

---

## 5. Key technical decisions already made

- **New standalone repo.** The ETL does not import the old agent repo at runtime.
- **Reference code is frozen.** `tools/Stmt_Analysis/` is vendored at `dae6e88`; do not edit it.
- **Formulas are reused, not rewritten.** `build_json_report`, `PeriodMetrics`, `DERIVERS`, `checks_report_block`, and `normalize_*` are imported.
- **FSDS/FSNDS are primary bulk sources** for labels, custom tags, segments, notes, and text blocks. `companyfacts` alone is insufficient.
- **Price is read-time.** Gold stores a price-independent valuation basis; `read_client.inject_valuation` fills price/market cap/EV/multiples.
- **13F parity is unresolved.** The bulk census is not byte-identical to the live EFTS sample. Recommended: declare 13F as schema v2; otherwise keep live EFTS for module 6.
- **Peer sets are frozen/versioned**, not LLM-selected per request.
- **Insider/13F bulk lags.** Gap fill is required for freshness; current pipeline does not fully implement it.
- **Publish is stage + swap**, not truncate-first.
- **Agent runtime is read-only**; it must not fill ETL gaps by calling SEC files. The live extractor is fallback only.

---

## 6. Known gaps / blockers

Ranked by what blocks a real end-to-end run:

1. **Job runtime environment**: no `PYTHONPATH`, `SEC_USER_AGENT`, or `motherduck_token`; use a wheel task or cluster `spark_env_vars`.
2. **Bronze is Spark-only**: the per-archive Python streamers were removed; `_bronze` always calls `spark_bronze.run`.
3. **`dim_company` implemented (2026-12-14)**: `fundamentals_etl/dim_company.py` + `--stage dim_company`, fed by `ref.company_ticker` (weekly ticker index) and bronze submissions/dei facts. Requires migrations 003-005 and a `--source tickers` bronze run; gold falls back to `str(cik)` until the dimension is populated.
4. **No incremental change detection**: daily job would reprocess all CIKs.
5. **No `gold.builder_inputs`**: P9 cannot build real docs without ratios/growth/quarterly/peers/checks/alerts/valuation/notes.
6. **`build` stage implemented (2026-12-15, Phase 5)**: `fundamentals_etl/build_stage.py` + `--stage build` writes `gold.fundamentals_doc` per ticker from `gold.builder_inputs` + Phase 3 summaries + `dim_company` via the frozen `build_fundamentals_v1`; content hash is stable across build clocks.
   - Fixed (2026-12-17): `build_stage` read the dimension ticker as `d_ticker`, but the dim frame aliases it as `ticker`, so every document was built with a NULL ticker and could not publish. Readers now use `ticker`; `build_docs` and publish produce ticker-bearing documents.
7. **Gold completion**: `metrics_annual`/`metrics_latest_quarter`, `insider_summary`/`inst_13f_summary`, `builder_inputs`, `peer_baseline`, and `fundamentals_doc` are written. Peer comparison/percentiles use `ref.peer_map`; full peer check flags remain a build-stage parity item.
   - Phase A (2026-12-16): `--stage gold` uses `gold_metrics_spark` — one shuffle and one Arrow group per CIK calling the frozen `metrics_annual_rows`/`metrics_latest_quarter_row` kernels, with atomic overwrite instead of the per-CIK append loop (no hidden 100k cap).
   - Phase B (2026-12-16): `gold_summaries_spark` builds `gold.insider_summary` with `groupBy("cik").applyInPandas` over `silver.insider_txn` left-joined to the universe, instead of collecting the whole insider table and universe to the driver. Full `silver.insider_txn` rows are reconstructed in DDL order so `open_market_json` is byte-compatible.
   - Phase C (2026-12-16): `peer_baseline_spark` regroups the per-CIK snapshot frame by `sic_group` and runs the frozen `gold.peer_baseline_rows` kernel once per SIC under Arrow, replacing the driver collect; pandas quantile interpolation is unchanged.
   - Phase D (2026-12-16): `builder_inputs._peer_inputs` resolves only the `ref.peer_map` peer tickers through `dim_company` (broadcast join), computes their snapshots with one Arrow group per peer ticker, and collects only that small snapshot map. The all-`dim_company` collect and two Spark queries per peer are removed.
   - Phase E (2026-12-16): removed the silent sub-stage catches in `gold_summaries` (13F) and `builder_inputs` (13F summary join); missing tables/UDF failures now fail the task. Added empty-input guards so gold stages do not overwrite good tables when their universe/snapshot set is empty. `build` and `builder_inputs` count per-entity failures (best-effort Spark accumulator) and fail above 5% (min 10).
   - Phase F (2026-12-16): `publish_docs` and `_publish_table` consume streams (Spark `toLocalIterator` → DuckDB `executemany` batches) instead of whole-table driver collects. Staging and the final delete/insert swap are unchanged, so `metrics_annual` still replaces all periods for each staged ticker atomically.
   - Phase G (2026-12-16): `gold_summaries` and `peer_baseline` no longer depend on `gold_metrics`/`builder_inputs`; they run in parallel with the independent gold tasks. `publish` explicitly depends on `gold_metrics`, `build_docs`, and `peer_baseline`.
8. **13F silver implemented (2026-12-15)**: Phase 1 is `fundamentals_etl/holding_13f_spark.py` + `--stage holding_13f`, a per-manager Arrow port of the frozen `governance.holding_rows` (13F-NT/option exclusion, latest-amendment dedupe, CUSIP aggregation, value scale, provisional flag). Phase 2 is `--stage cusip_map` (`fundamentals_etl/cusip_map_spark.py`, `sources/sec_names.py`, `sources/openfigi.py`): 13F `NAMEOFISSUER` is matched to `bronze.submissions.name` with a distributed **broadcast join** on a canonical core-token key plus the exact reference token predicate (unambiguous matches cached as `source='sec_name'`); remaining new CUSIPs go to OpenFIGI -> `ref.company_ticker` -> `ref.cusip_map` (batched with backoff). No-op without the `openfigi/api_key` secret still writes SEC-name matches. Unmapped CUSIPs are cached with `cik` NULL and logged.
9. **Exact quarterly/TTM dict** missing; P8 latest-quarter JSON is not the builder's exact `get_quarterly_update` shape.
10. **Alerts/summaries are simplified**, not full reference parity.
11. **Publish complete (2026-12-15, Phase 6)**: docs are changed-only; `company`, `metrics_annual`, and `peer_baseline` are staged and swapped atomically in MotherDuck (`publish.py`), with `publish_log`/`publish_state`. `peer_baseline` publishes only when `gold.peer_baseline` has rows; the baseline producer remains (see item 5).
    - The publish path has Spark write each serving table to run-scoped Parquet under the raw Volume, then DuckDB/MotherDuck bulk-loads it with one set-based `INSERT … SELECT FROM read_parquet(...)` per table (Phase F). `connect_motherduck` creates the named `md:` database if it is missing, and the publish stage calls `ensure_serving_tables` so all serving tables exist before any swap. `altman_z_score` is not in the frozen 126-metric gold inventory and is published as NULL.
12. **T2 corpus diff/shadow not yet run.** The repository-level parity tooling was removed; run the corpus diff and two-week shadow externally.
13. **Agent integration not done**: old `tools/stmt_analysis_tool.py` does not yet call `ServingReader` / `FUNDAMENTALS_SOURCE`.

---

## 7. Recommended next sequence

1. **Security/ops**
   - Rotate the exposed MotherDuck token.
   - Verify `sec` catalog and DDL; clean stray default-catalog objects if present.
   - Fix job runtime: wheel task or `spark_env_vars`; verify `SEC_USER_AGENT` and `motherduck_token`.
2. **Bronze**
   - Run full companyfacts/submissions/FSDS/FSNDS/insider/13F.
3. **Company dimension**
   - Done (2026-12-14): `fundamentals_etl/dim_company.py`, `--stage dim_company`,
     and `ref.company_ticker` from `company_tickers_exchange.json`.
   - Deploy: apply migrations 003-005, run `--stage bronze --source tickers`,
     then `--stage dim_company` (gold now joins the dimension for tickers).
4. **Silver completion**
   - Done (2026-12-15): 13F Spark path → `silver.holding_13f`; then
     `--stage cusip_map` (OpenFIGI + `ref.company_ticker`) fills
     `ref.cusip_map` and a re-run of `holding_13f` fills `issuer_cik`.
     Without the `openfigi/api_key` secret the mapping stage no-ops.
   - Pass cover shares/net income/diluted to notes.
   - Sector context into canonical.
   - Incremental changed-CIK checkpoint.
5. **Gold completion**
   - Done (2026-12-15, Phase 3): `fundamentals_etl/gold_summaries_spark.py` +
     `--stage gold_summaries` writes `gold.insider_summary` and
     `gold.inst_13f_summary` for the canonical CIK universe (13F holders/flow/
     signal/gate_basis; empty issuers get no-activity/insufficient-coverage).
   - Phase 4a done (2026-12-15): `fundamentals_etl/builder_inputs.py` +
     `--stage builder_inputs` writes `gold.builder_inputs` (reconstructed
     PeriodMetrics series, ratios, growth, benchmarks, checks, alerts,
     valuation basis, insider frame, 13F holders/flow, notes, and seeded
     `ref.peer_map` peers).
   - Phase 4b done (2026-12-15): exact `get_quarterly_update` port
     (YTD/quarter differencing, EPS, balance, net_debt, TTM flows/ratios,
     PRIOR_BASE_DISTORTED) and peer scale-mismatch exclusion
     (revenue >10x / <0.1x). Peer check flags (`last_peer_checks*`) remain a
     build-stage concern.
   - Phase 7: `fundamentals_etl/peer_baseline_spark.py` + `--stage
     peer_baseline` writes `gold.peer_baseline` (p10..p90 by 2-digit SIC).
   - Write peer map/baseline.
6. **Build/publish**
   - Done (2026-12-15, Phases 5-7): `--stage build` + `build_docs` write
     `gold.fundamentals_doc`; `peer_baseline` writes the SIC percentile
     baselines; `publish` stages/swaps docs, company, metrics_annual, and
     peer_baseline.
   - Remaining: T2 corpus diff and two-week shadow validation (the parity
     tooling was removed from the repository; run these externally).
7. **Validation**
   - 20-CIK end-to-end.
   - T2 corpus diff (zero unexplained).
   - Two-week shadow.
   - Cutover with `FUNDAMENTALS_SOURCE`, rollback tested.

---

## 8. Useful commands

From `SEC_Edgar_ETL`:

```powershell
uv run python -m pytest tests -q
uv run python -m pytest tools\Stmt_Analysis\test_golden_master.py -q
```

Dry run:

```powershell
uv run python -m fundamentals_etl.jobs.databricks_pipeline --stage all --dry-run
```

Bundle:

```powershell
databricks bundle validate -t dev --profile dev
databricks bundle deploy -t dev --profile dev
databricks bundle summary -t dev --profile dev
```

Use the v1.24.0 executable directly:

```powershell
& "C:\Users\Vignesh\AppData\Local\Microsoft\WinGet\Links\databricks.exe" bundle validate -t dev --profile dev
```

DDL execution in a notebook:

```python
from fundamentals_etl.ddl import split_statements
for name in ["00_catalog.sql","01_ops.sql","02_ref.sql","03_bronze.sql",
             "04_silver.sql","05_gold.sql","05a_gold_metrics.sql"]:
    for stmt in split_statements(open(f"ddl/{name}").read()):
        spark.sql(stmt)
```

Seeds (optional; canonical currently imports code constants, not ref tables):

```powershell
uv run python seeds/seed_ref.py --out seeds/out --version v1
```

---

## 9. Important code contracts

- `fundamentals_etl.publish.publish_docs_parquet(con, pattern, full_rebuild=False)` — bulk stage + swap from Spark-written Parquet.
- `fundamentals_etl.read_client.ServingReader(con).get(ticker, price=...)` — one-row read; merges sections; injects price/freshness.
- `fundamentals_etl.build_docs.build_fundamentals_v1(GoldInputs, ...)` — reference builder with deterministic clock.
- `fundamentals_etl.builder_adapter.GoldInputs` — all precomputed accessor inputs. Add `valuation_basis` for read-time multiples.
- `fundamentals_etl.gold.GOLD_METRIC_COLUMNS` — 126 metrics.

---

## 10. Open owner decisions

- 13F v1 live EFTS sample vs v2 bulk census.
- Populate `filed_dates`/`accession_number` (v2) or keep null (v1).
- FPI/IFRS scope.
- Restatement policy (preserve `AMBIGUOUS_TAG` vs latest filed).
- Peer methodology and share-class handling.
- CHK08 quirk: replicate, relax, or suppress.

---

## 11. Working style / constraints from this session

- The user repeatedly asked **not to change or implement** during analysis; only the requested build phases and the Databricks bundle were edited.
- Do not edit `tools/Stmt_Analysis/`; it is the frozen formula reference.
- Do not fill ETL gaps in the Agent runtime; batch job/package only.
- Do not run a full history load before the bronze batching fix.
- Do not schedule a daily job before incremental change detection.
- Prefer package code over notebook-only production logic.
- Keep the repo standalone; agent integration is a separate PR.

---

## 12. First thing to do in the new chat

1. Read this file and `docs/SPEC.md`.
2. Inspect `fundamentals_etl/jobs/databricks_pipeline.py` and `databricks.yml`.
3. Confirm whether jobs are still deployed and whether `sec` exists.
4. Choose the next concrete task:
   - **Option A:** fix job runtime + full bronze batching.
   - **Option B:** implement `dim_company` + `gold.builder_inputs` + `build` stage.
   - **Option C:** implement full-scale 13F silver.

Recommended first: **Option A**, because nothing downstream is trustworthy until the raw/bronze job can run full data without OOM and with the correct environment.