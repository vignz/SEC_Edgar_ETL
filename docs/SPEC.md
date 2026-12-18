# Fundamentals v1 — Databricks Build Specification (Claude Code Edition)

**Status:** Build spec (implementation-ready)  
**Date:** 2026-12-08  
**Reference code:** commit `dae6e88`, `tools/Stmt_Analysis/`  
**Goal:** Replace live Steps 4–6 with a batch ETL that serves the same `fundamentals_v1` document from a gold table at millisecond read latency.

> **Claude Code edition, new repository.** The ETL is developed in a new standalone repository. This document is copied there as `docs/SPEC.md`. The current repo is only the source of the frozen reference code at commit `dae6e88`; the new repo does not import from it at runtime.

---

## 0. How to use this document with Claude Code

### 0.1 Create the new repository (one-time)

Recommended path:

```
C:\Users\Vignesh\Documents\Submission\fundamentals-etl
```

Bootstrap (PowerShell, from the current repo):

```powershell
$old = "C:\Users\Vignesh\Documents\Submission\langchain_nitrex_agent"
$new = "C:\Users\Vignesh\Documents\Submission\fundamentals-etl"

New-Item -ItemType Directory -Force $new | Out-Null
Set-Location $new
git init

New-Item -ItemType Directory -Force tools, fundamentals_etl, tests, ddl, seeds, jobs, docs | Out-Null
Copy-Item "$old\tools\Stmt_Analysis" "tools\Stmt_Analysis" -Recurse
New-Item -ItemType File -Force tools\__init__.py | Out-Null   # package marker; do not touch tools/Stmt_Analysis
Copy-Item "$old\docs\fundamentals_v1_databricks_build.md" "docs\SPEC.md"
Set-Content -Encoding ascii REFERENCE_VERSION "dae6e88"

uv init --python 3.13
uv add pandas numpy requests duckdb pyarrow
uv add --dev pytest
uv add --optional precompute edgartools
```

Rules:

- `tools/Stmt_Analysis/` is a **frozen vendored reference** copied from `dae6e88`. Do not edit it. Record the commit in `REFERENCE_VERSION`.
- The new repo must be standalone: at runtime it imports only its own `fundamentals_etl` and `tools.Stmt_Analysis`.
- The reference package keeps its `tools/Stmt_Analysis` path so relative imports and `test_golden_master.py` work unchanged.
- `edgartools` is optional (`precompute` extra): needed only for the precompute job that calls analyzer-bound methods (`get_ratios`, `get_alerts`, insider/13F summaries). The serverless builder does not need it.

### 0.2 Repository layout

```
fundamentals-etl/
  pyproject.toml
  REFERENCE_VERSION
  README.md
  docs/SPEC.md
  ddl/                       # ops/ref/bronze/silver/gold/serving DDL
  seeds/                     # seed ref.* from reference constants
  tools/Stmt_Analysis/       # frozen reference at dae6e88
  fundamentals_etl/
    __init__.py
    config.py
    sources/
      sec_bulk.py
      fsds.py
      fsnds.py
      insider.py
      f13.py
      openfigi.py
    bronze.py
    silver_facts.py
    canonical.py
    notes.py
    governance.py
    peers.py
    builder_adapter.py
    build_docs.py
    publish.py
    read_client.py
    jobs/
      databricks_ingest.py
      databricks_build.py
      databricks_publish.py
      databricks_parity.py
  tests/
    test_periods.py
    test_canonical.py
    test_notes.py
    test_governance.py
    test_peers.py
    test_builder_parity.py
    test_publish.py
    fixtures/
```

`pyproject.toml` must package **both** `fundamentals_etl` and `tools` so the Databricks wheel includes the reference code:

```toml
[build-system]
requires = ["hatchling"]
build-backend = "hatchling.build"

[tool.hatch.build.targets.wheel]
packages = ["fundamentals_etl", "tools"]
```

### 0.3 Execution protocol

- Open the **new repo** in Claude Code.
- Create a feature branch: `git switch -c feat/fundamentals-etl`.
- Confirm the baseline: `.venv\Scripts\python.exe -m pytest tools/Stmt_Analysis/test_golden_master.py -q` → **5 passed**.
- Implement **one task at a time** from §13. Do not start task N+1 until task N’s acceptance passes.
- Every task ships with tests. Run `.venv\Scripts\python.exe -m pytest tests -q` plus the reference golden test.
- **No network in unit tests.** Mock SEC/OpenFIGI/MotherDuck with fixtures; put live connectivity checks behind an `integration` marker.
- **Do not rewrite formulas.** Import `tools.Stmt_Analysis` modules (`fin_metrics`, `fin_report_common`, `fin_json_report`, `fin_signals`, `fin_checks`) or copy pure methods with a comment naming the source line.
- Use the new repo’s `.venv` (CPython 3.13) and `uv` for dependency changes; re-run `uv lock` after `pyproject.toml` edits.
- Ask before destructive operations, schema changes that break v1, or a full refresh.
- Do not commit unless the user asks. If asked, one commit per task with the acceptance result.

**Golden rule:** the Python reference code is the formula source of truth. The ETL produces its inputs and calls it. Do not rewrite `TAG_CHAINS`, `STATEMENT_FIELDS`, the 24 derivers, the 14 CHK checks, alerts, insider rules, or 13F gating in SQL.

### 0.4 Parity policy (decide before P1)

| Area | v1 exact | v2 declared change |
|---|---|---|
| Modules 4/5 statements & ratios | Yes | — |
| Peer comparison | Frozen peer map; exact for frozen tickers | New/unreviewed tickers use SIC+market-cap fallback |
| Insider | Same 200-filing cap, same rules | Bulk history beyond 200 filings |
| Institutional 13F | **Not byte-identical** if bulk census replaces the EFTS sample | Bulk census (full manager universe) is the v2 target |
| `filed_dates` / `accession_number` | Null as today | Populated (v2) |
| Notes | FSNDS + R-file bridge; exact | FSNDS-only reconstruction |

If the owner requires byte-identical module 6, keep the live EFTS 13F path for that module and accept its latency; the bulk census is a schema-v2 change. **Recommended:** v2 for 13F, v1 exact for modules 4/5 and insider.

---

## 1. Scope and non-negotiables

**Scope:** `fundamentals_v1` modules 4 (statements), 5 (ratios/peers), 6 (insider/13F), plus the envelope, periods, data quality, valuation inputs, alerts, validation flags, and limitations.

**Non-negotiables:**

1. **Output contract:** same top-level keys, module order `[4, 5, 6]`, key order, array order, float formatting, null semantics, and null reasons as `fin_json_report.build_json_report`.
2. **Formula source:** reuse the Python reference code. The ETL materializes inputs; it does not reimplement formulas.
3. **Gold is the source of truth.** MotherDuck is a rebuildable serving copy.
4. **Price is read-time.** Never store price, market cap, EV, or price-based alerts.
5. **SEC fair access:** one descriptive User-Agent, one global rate limiter, retry/backoff.
6. **Idempotent:** `MERGE` on natural keys; bronze append-only; stage+swap publishing.
7. **Every task writes `ops.run_log`.** Every downloaded file writes `ops.manifest`.
8. **No secrets in code.** Databricks secret scope; MotherDuck tokens in env; never print.

---

## 2. Architecture

### 2.1 Flow

```
SEC bulk/API ──► Bronze (Volume/Delta) ──► Silver (facts/periods) ──► Gold (metrics/peers/docs) ──► Serving ──► Agent
      │                    │                       │                          │
      ├─ manifest          ├─ fact_history         ├─ canonical_metric       ├─ fundamentals_doc
      ├─ run_log           ├─ fact_current         ├─ period_index           ├─ metrics_annual
      └─ sha256/etag       ├─ filing_notes         ├─ peer_map/baseline      ├─ company
                           └─ insider/13F          └─ checks/alerts          └─ publish_log
```

### 2.2 Components

| Component | Responsibility | Databricks object |
|---|---|---|
| Ingest | Download/verify SEC files; manifest; checksums | Python task, Volume `sec.bronze.raw` |
| Bronze | Raw facts, filings, FSDS/FSNDS, insider, 13F | Delta tables |
| Silver | Deduped facts, periods, canonical metrics, notes, normalized insider/13F | PySpark + Python |
| Gold | Wide metrics, peers, checks/alerts, section JSON | PySpark + Python builder |
| Publisher | Upsert changed docs into MotherDuck | Python + DuckDB/Arrow |
| Serving | One-row read, merge, price injection, freshness | Agent client |
| Agent | Steps 1–9; Step 9 consumes the JSON | Existing LangChain tool |

### 2.3 Runtime decision

- **Preferred:** a Databricks **job cluster** (not serverless) with the project package on the driver. The ETL **precomputes the accessor outputs** (`get_ratios`, `get_growth_metrics`, `get_ratio_benchmarks`, `get_quarterly_update`, `get_alerts`, insider/13F summaries, peer comparison, percentiles) using the reference code, stores them in gold, and the `PrefetchedAnalyzer` is a thin reader. This gives exact parity with minimal adapter logic.
- **Serverless-only fallback:** vendor the four pure modules (`fin_metrics`, `fin_report_common`, `fin_json_report`, `fin_signals`) and keep the same precomputed gold inputs. Do not import `stock_financial_analyzer.py`/mixins in the serverless builder; they import `edgartools` and are only needed for the live fallback and precompute job.
- **Dependency boundary:** `fin_json_report`, `fin_metrics`, `fin_report_common`, `fin_signals` import only `pandas`/`numpy`. `stock_financial_analyzer`, `fin_alerts`, `fin_insider`, `fin_institutional` import `edgartools` or the analyzer; run them in the **precompute** job (job cluster), not in the serverless builder.

### 2.4 Free Edition gate (P0)

Before P1, verify in the actual workspace:

| Check | How | If it fails |
|---|---|---|
| Outbound to `sec.gov` | `requests.get("https://www.sec.gov/files/company_tickers_exchange.json")` from a job | Run ingest on an external worker (GitHub Actions/VM/Railway) and write to the Volume/Delta; or use a paid workspace. |
| Outbound to MotherDuck | `duckdb.connect("md:...")` from a job | Run publish/read outside Databricks; or use a point-read store. |
| Catalog creation | `CREATE CATALOG IF NOT EXISTS sec` | Use the default catalog and schemas `sec_ref`, `sec_bronze`, `sec_silver`, `sec_gold`, `sec_ops`; record the substitute names in `SPEC.md`. |
| Serverless libraries | `%pip`/environment deps for pandas/numpy | Use a job cluster with the project wheel. |
| Quotas | One representative parse; `ops.run_log` duration/rows | Move ingest out or use a paid workspace. |

---

## 3. Source map

### 3.1 Sources and cadence

| Source | Provides | Cadence | Notes |
|---|---|---|---|
| `companyfacts.zip` | Standard `us-gaap`, `dei`, `ifrs-full` facts per CIK | Nightly (~1.43 GB) | Fresh facts; no issuer extensions. |
| `submissions.zip` | CIK metadata, SIC, FYE, tickers, filing list | Nightly (~1.58 GB) | Change detection, accessions. |
| `company_tickers_exchange.json` | Ticker ↔ CIK ↔ exchange | Weekly | 10,341 tickers / 7,952 CIKs. |
| **FSDS** `YYYYqN.zip` | `sub`, `pre`, `num`, `tag`: face statements, filer labels, custom tags, segment axes | Quarterly (~65 MB zipped) | `pre.plabel`, `pre.stmt`, `pre.rfile`; `tag.custom`; `num.segments`. |
| **FSNDS** `YYYY_MM_notes.zip` | `sub`, `tag`, `dim`, `num`, `txt`, `ren`, `pre`, `cal`: notes, dimensions, text blocks, report short names | Monthly/quarterly (40–320 MB) | Primary notes source. |
| Insider data set | Forms 3/4/5 flattened | Quarterly (~8–13 MB) | Latest quarter gap fill. |
| 13F data set | `SUBMISSION`, `COVERPAGE`, `INFOTABLE`, `OTHERMANAGER`, `SUMMARYPAGE` | Quarterly (~96 MB) | Latest quarter gap fill; CUSIP→CIK mapping. |
| OpenFIGI | CUSIP → FIGI/ticker/name | Monthly + incremental | Chain ticker→CIK via SEC file. |
| Tradier | Last price | Per request | Read-time only. |

### 3.2 FSDS field map

| Table | Columns used | Use |
|---|---|---|
| `sub.txt` | `adsh, cik, name, sic, fye, form, period, fy, fp, filed, accepted, prevrpt, detail, instance` | Submission metadata, period, filed date, form. |
| `pre.txt` | `adsh, report, line, stmt, inpth, rfile, tag, version, plabel, negating` | Filer labels, statement assignment, order. |
| `num.txt` | `adsh, tag, version, ddate, qtrs, uom, segments, coreg, value, footnote` | Face-statement facts; `qtrs=0` instant, `qtrs=4` annual, `qtrs=1` quarter. |
| `tag.txt` | `tag, version, custom, abstract, datatype, iord, crdr, tlabel, doc` | Standard vs custom tag; custom `version` = `adsh`. |

### 3.3 FSNDS field map

| Table | Columns used | Use |
|---|---|---|
| `sub.tsv` | `adsh, cik, name, sic, fye, form, period, fy, fp, filed, accepted, instance` | Submission metadata. |
| `tag.tsv` | `tag, version, custom, datatype, tlabel, doc` | Tag metadata. |
| `dim.tsv` | `dimhash, segments, segt` | `dimh` → segment string. |
| `num.tsv` | `adsh, tag, version, ddate, qtrs, uom, dimh, iprx, value, footnote, footlen, dimn, coreg, durp, datp, dcml` | Note numerics. |
| `txt.tsv` | `adsh, tag, version, ddate, qtrs, iprx, lang, dcml, durp, datp, dimh, dimn, coreg, escaped, srclen, txtlen, footnote, footlen, context, value` | Tagged text blocks (plain text). |
| `ren.tsv` | `adsh, report, rfile, menucat, shortname, longname, roleuri, parentroleuri, parentreport, ultparentrpt` | Report selection (`shortname`), note ordering. |
| `pre.tsv` | `adsh, report, line, stmt, inpth, tag, version, prole, plabel, negating` | Line order, preferred label/role. |
| `cal.tsv` | `adsh, grp, arc, ptag, pversion, ctag, cversion, ...` | Calculations (optional). |

### 3.4 Insider field map

| Target column | Source |
|---|---|
| `accession` | `SUBMISSION.ACCESSION_NUMBER` |
| `issuer_cik` | `SUBMISSION.ISSUERCIK` |
| `issuer` | `SUBMISSION.ISSUERNAME` |
| `form_type` | `SUBMISSION.DOCUMENT_TYPE` (3/4/5) |
| `filing_date` | `SUBMISSION.FILING_DATE` |
| `is_10b5_1` | `SUBMISSION.AFF10B5ONE` (submission-level; apply to all its transactions) |
| `tx_code` | `NONDERIV_TRANS.TRANS_CODE` (and `DERIV_TRANS.TRANS_CODE`) |
| `shares` | `NONDERIV_TRANS.TRANS_SHARES` |
| `price` | `NONDERIV_TRANS.TRANS_PRICEPERSHARE` |
| `value` | `shares * price` (or `DERIV_TRANS.TRANS_TOTAL_VALUE` for derivatives) |
| `transaction_date` | `NONDERIV_TRANS.TRANS_DATE` |
| `shares_remaining` | `NONDERIV_TRANS.SHRS_OWND_FOLWNG_TRANS` |
| `owner` | `REPORTINGOWNER.RPTOWNERNAME` |
| `position` | `REPORTINGOWNER.RPTOWNER_RELATIONSHIP` + `RPTOWNER_TITLE` |
| `description` | `NONDERIV_TRANS.SECURITY_TITLE` + footnote refs |
| `tx_label` | `TRANS_CODE` + `SECURITY_TITLE` |

Then run `fin_signals.normalize_insider_dataframe` to derive `tx_category`, `implied_price`, `calendar_quarter`, exercise/sell and grant/sell pairs, price outliers. Preserve the same 200-filing cap for v1 parity: keep the latest 200 Form 4 filings per issuer before normalization.

### 3.5 13F field map

| Target column | Source |
|---|---|
| `manager_cik` | `SUBMISSION.CIK` |
| `manager_name` | `COVERPAGE.FILINGMANAGER_NAME` |
| `report_period` | `SUBMISSION.PERIODOFREPORT` |
| `filing_date` | `SUBMISSION.FILING_DATE` |
| `form_type` | `SUBMISSION.SUBMISSIONTYPE` (13F-HR / 13F-HR/A) |
| `cusip` | `INFOTABLE.CUSIP` |
| `title_of_class` | `INFOTABLE.TITLEOFCLASS` |
| `shares` | `INFOTABLE.SSHPRNAMT` |
| `value` | `INFOTABLE.VALUE` |
| `put_call` | `INFOTABLE.PUTCALL` |
| `other_manager` | `INFOTABLE.OTHERMANAGER` + `OTHERMANAGER` |

Rules (port from `fin_signals.normalize_13f_dataframe`):
- Prefer the latest 13F-HR/A per `(manager_cik, report_period, cusip)`.
- Aggregate multi-class rows at CUSIP level.
- Value scale: filings on/after `2023-01-11` are dollars; earlier are thousands (`value_usd = value * 1000`).
- Enforce the 45-day lag; exclude provisional periods from the anchor.
- Exclude option rows (`PUTCALL` non-null); exclude 13F-NT.
- `manager_name` comes from `COVERPAGE`, not `SUBMISSION`.

**Silver frame vs. source map.** `form_type` and `other_manager` are
bronze/provenance/filter inputs, **not** `silver.holding_13f` columns. The
reference normalizer (`fin_signals.normalize_13f_dataframe`) emits
`manager_name, manager_cik, report_period, filing_date, shares, value_usd,
value_scale, cusip, title_of_class`; the module-6 views
(`get_institutional_holders`, `get_institutional_buyers_sellers`,
`institutional_signal`) consume only that frame. `form_type` is used to exclude
13F-NT and prefer 13F-HR/A; `other_manager` is not read by those views. 13F is
the declared **v2 (census)** area, so silver mirrors the reference frame plus
`issuer_cik/source/data_as_of/is_gap_fill/is_provisional`.

### 3.6 OpenFIGI mapping

- Endpoint: `POST https://api.openfigi.com/v3/mapping`, header `X-OPENFIGI-APIKEY`.
- Request batch: `[{"idType":"ID_CUSIP","idValue":"<cusip>","exchCode":"US"}, ...]`, up to 100 per call.
- Response gives `figi`, `name`, `ticker`, `exchCode`, `securityType`, `marketSector`, `shareClassFIGI`, `compositeFIGI` — **not SEC CIK**.
- Chain: `CUSIP → ticker` (OpenFIGI) → `CIK` (SEC `company_tickers_exchange.json`).
- Cache in `ref.cusip_map(cusip, ticker, cik, name, exchange, share_class, source, fetched_at, confidence)`.
- Only query new CUSIPs; batch; backoff; filter equity/common-stock/ADR; handle multiple share classes; log unmapped high-value holdings.
- Target-centric shortcut: extract the issuer’s CUSIP(s) from the 10-K/10-Q cover page and match 13F CUSIPs exactly; use OpenFIGI only for missing/ambiguous CUSIPs.

**Bulk implementation.** The 13F bulk product carries no issuer CIK, and the
bulk pipeline does not fetch 10-K/10-Q primary documents. Use the SEC-native
equivalent of the shortcut: match `INFOTABLE.NAMEOFISSUER` to
`bronze.submissions.name` with the reference issuer-token normalization
(`_issuer_tokens` / `_issuer_name_matches`), accept only **unambiguous** CIK
matches, and cache them as `ref.cusip_map.source='sec_name'`. OpenFIGI
(CUSIP → ticker → CIK via `ref.company_ticker`) remains the fallback for
CUSIPs that name matching cannot resolve.

### 3.7 Freshness overlay

Bulk products lag (FSDS quarterly, FSNDS monthly, insider/13F quarterly). For a new accession:

1. Detect from `submissions`/`companyfacts` (`form`, `filed`, `accn`).
2. Fetch only that filing’s `*_pre.xml` (labels/order/custom tags), `*_cal.xml`, selected R-files for notes, and the primary document only if the narrative scan needs it.
3. Parse into the same silver/gold shape with `source='overlay'`, keyed by `(cik, accession)`.
4. Merge/dedupe when bulk catches up; retire the overlay.

Store `facts_as_of`, `labels_as_of`, `notes_as_of` separately; set `freshness.labels_stale`/`notes_stale` instead of blocking the doc.

---

## 4. Databricks setup

### 4.1 Catalog, schemas, Volume

```sql
CREATE CATALOG IF NOT EXISTS sec;
USE CATALOG sec;
CREATE SCHEMA IF NOT EXISTS sec.ref;
CREATE SCHEMA IF NOT EXISTS sec.bronze;
CREATE SCHEMA IF NOT EXISTS sec.silver;
CREATE SCHEMA IF NOT EXISTS sec.gold;
CREATE SCHEMA IF NOT EXISTS sec.ops;
CREATE VOLUME IF NOT EXISTS sec.bronze.raw;
```

Fallback if catalog creation is blocked: replace `sec.` with `<default_catalog>.sec_` (e.g. `main.sec_bronze`) and record the names.

### 4.2 Secrets

| Secret | Scope/key | Use |
|---|---|---|
| SEC User-Agent | `sec/user_agent` | Descriptive UA with contact email. |
| MotherDuck writer token | `md/writer_token` | Publish; set `motherduck_token` env; never print. |
| MotherDuck reader token | `md/reader_token` | Agent runtime only. |
| OpenFIGI key | `openfigi/api_key` | CUSIP mapping. |
| Tradier token | existing agent secret | Read-time price (agent). |

### 4.3 Runtime dependencies

- Databricks Runtime includes `pandas`, `numpy`, `pyarrow`.
- Add the new repo package to the job cluster: build/install the repo wheel (including `fundamentals_etl` and `tools.Stmt_Analysis`), or deploy the workspace files and put the repo root on `sys.path`.
- The **precompute job** needs the `precompute` extra: `uv sync --extra precompute` (installs `edgartools` for analyzer-bound accessors). The **serverless builder** does not need it.
- MotherDuck publisher: `duckdb` + `pyarrow` on the driver; token from secret.

### 4.4 Rate limiting

- One global token bucket for SEC (`<10 req/s`; current code uses 9).
- Do not let 5 concurrent Databricks tasks each run their own bucket. Serialize SEC fetches or use a shared limiter table/queue.
- Retry with exponential backoff on 403/429/5xx; respect `Retry-After`.

---

## 5. Data model

### 5.1 Ops

```sql
CREATE TABLE IF NOT EXISTS ops.manifest (
  manifest_id STRING, file_name STRING, source STRING, url STRING,
  last_modified TIMESTAMP, content_length BIGINT, etag STRING, sha256 STRING,
  downloaded_at TIMESTAMP, status STRING, parse_status STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS ops.run_log (
  run_id STRING, job STRING, task STRING, started TIMESTAMP, ended TIMESTAMP,
  rows_in BIGINT, rows_out BIGINT, status STRING, manifest_id STRING,
  error STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS ops.publish_state (
  ticker STRING, schema_version STRING, content_hash STRING,
  published_at TIMESTAMP, manifest_id STRING
) USING DELTA;
```

### 5.2 Ref

```sql
CREATE TABLE IF NOT EXISTS ref.tag_chain (
  metric STRING, priority INT, taxonomy STRING, tag STRING,
  period_type STRING, sign_rule STRING, version STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS ref.statement_field (
  concept STRING, statement STRING, unit STRING,
  label_terms ARRAY<STRING>, label_excludes ARRAY<STRING>,
  absolute BOOLEAN, version STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS ref.sector_profile (
  sic_lo INT, sic_hi INT, profile_key STRING, label STRING,
  ratio_suppress ARRAY<STRING>, note STRING, pack STRING, version STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS ref.peer_map (
  ticker STRING, peer_ticker STRING, rank INT, method STRING,
  peer_set_version STRING, reviewed BOOLEAN, as_of DATE
) USING DELTA;

CREATE TABLE IF NOT EXISTS ref.cusip_map (
  cusip STRING, ticker STRING, cik BIGINT, name STRING, exchange STRING,
  share_class STRING, source STRING, fetched_at TIMESTAMP, confidence DOUBLE
) USING DELTA;

CREATE TABLE IF NOT EXISTS ref.company_ticker (
  cik BIGINT, ticker STRING, exchange STRING, name STRING,
  as_of DATE, source STRING, manifest_id STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS ref.builder_config (
  key STRING, value STRING, version STRING
) USING DELTA;
```

`ref.company_ticker` is the weekly `company_tickers_exchange.json` index
(SPEC §3.1/§3.6): the authoritative ticker → CIK leg for OpenFIGI and the
ticker source for `silver.dim_company`.

Seed `ref.tag_chain`/`ref.statement_field` from `fin_metrics.TAG_CHAINS` and `STATEMENT_FIELDS` with a small script; do not retype them. `ref.sector_profile` from `SECTOR_PROFILES`; `ref.peer_map` from the frozen LLM/curated sets.

### 5.3 Bronze

```sql
CREATE TABLE IF NOT EXISTS bronze.cf_fact (
  cik BIGINT, taxonomy STRING, tag STRING, unit STRING,
  start DATE, end_date DATE, val DOUBLE, decimals INT,
  accn STRING, fy INT, fp STRING, form STRING, filed DATE, frame STRING,
  source_file STRING, manifest_id STRING
) USING DELTA PARTITIONED BY (form);

CREATE TABLE IF NOT EXISTS bronze.submissions (
  cik BIGINT, name STRING, sic INT, fye STRING, tickers ARRAY<STRING>,
  exchanges ARRAY<STRING>, filings ARRAY<STRUCT<...>>,
  sic_description STRING, manifest_id STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS bronze.filing (
  cik BIGINT, accession STRING, form STRING, filing_date DATE,
  report_date DATE, primary_document STRING, is_xbrl BOOLEAN,
  manifest_id STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS bronze.fsds_sub (...);   -- sub.txt columns
CREATE TABLE IF NOT EXISTS bronze.fsds_pre (...);   -- pre.txt columns
CREATE TABLE IF NOT EXISTS bronze.fsds_num (...);   -- num.txt columns
CREATE TABLE IF NOT EXISTS bronze.fsds_tag (...);   -- tag.txt columns

CREATE TABLE IF NOT EXISTS bronze.fsnds_sub (...);
CREATE TABLE IF NOT EXISTS bronze.fsnds_tag (...);
CREATE TABLE IF NOT EXISTS bronze.fsnds_dim (...);
CREATE TABLE IF NOT EXISTS bronze.fsnds_num (...);
CREATE TABLE IF NOT EXISTS bronze.fsnds_txt (...);
CREATE TABLE IF NOT EXISTS bronze.fsnds_ren (...);
CREATE TABLE IF NOT EXISTS bronze.fsnds_pre (...);
CREATE TABLE IF NOT EXISTS bronze.fsnds_cal (...);

CREATE TABLE IF NOT EXISTS bronze.insider_submission (...);
CREATE TABLE IF NOT EXISTS bronze.insider_owner (...);
CREATE TABLE IF NOT EXISTS bronze.insider_nonderiv_trans (...);
CREATE TABLE IF NOT EXISTS bronze.insider_nonderiv_holding (...);
CREATE TABLE IF NOT EXISTS bronze.insider_deriv_trans (...);
CREATE TABLE IF NOT EXISTS bronze.insider_deriv_holding (...);

CREATE TABLE IF NOT EXISTS bronze.f13_submission (...);
CREATE TABLE IF NOT EXISTS bronze.f13_coverpage (...);
CREATE TABLE IF NOT EXISTS bronze.f13_infotable (...);
CREATE TABLE IF NOT EXISTS bronze.f13_othermanager (...);
```

Use explicit schemas for every table; never infer. Keep `manifest_id` on every row.

### 5.4 Silver

```sql
CREATE TABLE IF NOT EXISTS silver.dim_company (
  cik BIGINT, ticker STRING, share_class STRING, name STRING, sic INT,
  exchange STRING, fiscal_year_end STRING, reporting_currency STRING,
  is_foreign_private_issuer BOOLEAN, cover_shares BIGINT,
  cover_shares_source STRING, adr_ratio STRING, is_active BOOLEAN,
  valid_from DATE, valid_to DATE,
  -- builder get_company_info() fields (SPEC 7); source-limited ones may be NULL
  sic_description STRING, industry STRING, public_float DOUBLE,
  description STRING, website STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS silver.fact_history (
  cik BIGINT, taxonomy STRING, tag STRING, unit STRING, start DATE, end_date DATE,
  val DOUBLE, accn STRING, form STRING, filed DATE, fy INT, fp STRING,
  period_type STRING, duration_days INT, is_amendment BOOLEAN,
  superseded_by STRING, source STRING, manifest_id STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS silver.fact_current (
  cik BIGINT, taxonomy STRING, tag STRING, unit STRING, start DATE, end_date DATE,
  val DOUBLE, accn STRING, form STRING, filed DATE, period_type STRING,
  duration_days INT, ambiguity STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS silver.period_index (
  cik BIGINT, period_end DATE, period_type STRING, duration_days INT,
  fiscal_year INT, fiscal_period STRING, form STRING, accn STRING,
  filed DATE, is_amendment BOOLEAN, superseded_by STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS silver.canonical_metric (
  cik BIGINT, period_end DATE, metric STRING, value DOUBLE, unit STRING,
  period_end_metric DATE, fiscal_year INT, fiscal_period STRING, form STRING,
  filed_date DATE, accession_number STRING, source_tag STRING,
  is_derived BOOLEAN, null_reason STRING, attempted_tags ARRAY<STRING>,
  scale INT, meta STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS silver.insider_txn (...);   -- normalized fields
CREATE TABLE IF NOT EXISTS silver.holding_13f (...);   -- normalized fields
CREATE TABLE IF NOT EXISTS silver.filing_notes (
  cik BIGINT, period_end DATE, accession STRING,
  segments STRING, debt_maturity STRING, potential_dilution STRING,
  narrative_flags STRING, source STRING, built_at TIMESTAMP
) USING DELTA;
```

`silver.canonical_metric` must preserve every `MetricValue` field, including `scale` and `meta`; the builder reconstructs `MetricValue` objects from it.

### 5.5 Gold

```sql
CREATE TABLE IF NOT EXISTS gold.metrics_annual (
  ticker STRING, cik BIGINT, fy_label STRING, period_end DATE,
  form STRING, filed DATE, accession STRING,
  -- 86 statement + 40 ratio numeric columns (Appendix A)
) USING DELTA;

CREATE TABLE IF NOT EXISTS gold.metrics_latest_quarter (
  ticker STRING, cik BIGINT, period_end DATE, months_ytd INT,
  newer_than_annual BOOLEAN, values_json STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS gold.peer_comparison (
  ticker STRING, peer_set_version STRING, metric STRING, unit STRING,
  peer_ticker STRING, value DOUBLE, period_end DATE, _unit STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS gold.peer_baseline (
  sic_group STRING, metric STRING, as_of DATE, n INT,
  p10 DOUBLE, p25 DOUBLE, p50 DOUBLE, p75 DOUBLE, p90 DOUBLE,
  version STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS gold.insider_summary (
  ticker STRING, as_of DATE, summary_json STRING, open_market_json STRING,
  window_json STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS gold.inst_13f_summary (
  ticker STRING, as_of DATE, signal_json STRING, holders_json STRING,
  flow_json STRING, flow_sampling_json STRING, fetch_stats_json STRING,
  managers_json STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS gold.checks (
  ticker STRING, as_of DATE, checks_json STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS gold.alerts (
  ticker STRING, as_of DATE, alerts_json STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS gold.valuation_basis (
  ticker STRING, as_of DATE, basis_json STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS gold.builder_inputs (
  ticker STRING, as_of DATE, schema_version STRING,
  ratios_json STRING, growth_json STRING, benchmarks_json STRING,
  quarterly_json STRING, insider_frame_json STRING,
  inst_holders_json STRING, inst_flow_json STRING, inst_flow_sampling_json STRING,
  peer_comp_json STRING, peer_pct_json STRING,
  checks_json STRING, alerts_json STRING, valuation_json STRING,
  notes_json STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS gold.fundamentals_doc (
  ticker STRING, schema_version STRING, cik BIGINT, as_of DATE,
  latest_filing_date DATE, built_at TIMESTAMP, content_hash STRING,
  builder_version STRING, peer_set_version STRING, config_version STRING,
  envelope STRING, sec_financials STRING, ratios STRING, insider STRING,
  institutional STRING, alerts STRING
) USING DELTA;
```

### 5.6 Serving (MotherDuck)

```sql
CREATE DATABASE IF NOT EXISTS sec_serving;
USE sec_serving;

CREATE TABLE IF NOT EXISTS company (
  ticker VARCHAR PRIMARY KEY, cik BIGINT NOT NULL, share_class VARCHAR,
  name VARCHAR, sic INTEGER, exchange VARCHAR, fiscal_year_end VARCHAR,
  is_active BOOLEAN
);

CREATE TABLE IF NOT EXISTS fundamentals_doc (
  ticker VARCHAR NOT NULL, schema_version VARCHAR NOT NULL, cik BIGINT NOT NULL,
  as_of DATE NOT NULL, latest_filing_date DATE, built_at TIMESTAMP NOT NULL,
  content_hash VARCHAR NOT NULL, builder_version VARCHAR NOT NULL,
  peer_set_version VARCHAR NOT NULL,
  envelope JSON, sec_financials JSON, ratios JSON, insider JSON,
  institutional JSON, alerts JSON,
  PRIMARY KEY (ticker, schema_version)
);

CREATE TABLE IF NOT EXISTS metrics_annual (
  ticker VARCHAR NOT NULL, cik BIGINT NOT NULL, fy_label VARCHAR NOT NULL,
  period_end DATE NOT NULL,
  -- numeric screening subset; see Appendix A
  PRIMARY KEY (ticker, period_end)
);

CREATE TABLE IF NOT EXISTS peer_baseline (
  sic_group VARCHAR NOT NULL, metric VARCHAR NOT NULL, as_of DATE NOT NULL,
  n INTEGER, p10 DOUBLE, p25 DOUBLE, p50 DOUBLE, p75 DOUBLE, p90 DOUBLE,
  PRIMARY KEY (sic_group, metric, as_of)
);

CREATE TABLE IF NOT EXISTS publish_log (
  run_id VARCHAR, table_name VARCHAR, rows_upserted BIGINT,
  rows_deleted BIGINT, content_hash VARCHAR, published_at TIMESTAMP,
  manifest_id VARCHAR
);
```

---

## 6. ETL stages

### S0 — Manifest and ingest

**Inputs:** SEC index pages; `companyfacts.zip`, `submissions.zip`, `company_tickers_exchange.json`, FSDS quarterly, FSNDS monthly, insider/13F quarterly.

**Outputs:** files in `sec.bronze.raw`; `ops.manifest`; `ops.run_log`.

**Rules:**
- Resolve URLs at run time; do not hard-code file names.
- Record `url`, `last_modified`, `content_length`, `etag`, `sha256`, `downloaded_at`, `manifest_id`.
- Skip unchanged files with conditional GETs; verify zip integrity.
- One global SEC rate limiter; retry/backoff.
- FSDS/FSNDS: download only new months/quarters, not the full history every night.

**Acceptance:** second run downloads nothing; manifest complete; checksums match.

### S1 — Bronze parse

**Outputs:** `bronze.cf_fact`, `bronze.submissions`, `bronze.fsds_*`, `bronze.fsnds_*`, `bronze.insider_*`, `bronze.f13_*`.

**Rules:**
- Explicit schema for companyfacts. Nested `facts → taxonomy → tag → units → unit → [entries]`; use `MapType`/explode; never infer.
- Keep `start`/`end`, `decimals`, `frame`, `accn`, `filed`, `form`.
- FSDS/FSNDS: tab-delimited header; explicit schema; custom tag `version=adsh`; `segments`/`dimh`; `txt.value` plain text; `ren.shortname`.
- `submissions`: flatten `filings.recent` parallel arrays into `bronze.filing` (`accessionNumber`, `filingDate`, `reportDate`, `form`, `primaryDocument`, `isXBRL`); keep the raw JSON in `bronze.submissions`.
- Dedupe `(adsh, tag, version, ddate, qtrs, uom, segments/dimh)`.
- Keep `manifest_id` for lineage.

**Acceptance:** fact counts match 20 sample CIKs; no inferred schema; AMD custom tag present; FSNDS going-concern text block present; FSDS labels reconcile for the corpus.

### S2 — Silver facts and periods

**Outputs:** `silver.fact_history`, `silver.fact_current`, `silver.period_index`.

**Rules:**
- `fy`/`fp` describe the filing, not the period. Derive periods from `start`/`end` + `form`.
- Annual: duration 350–380 days, form 10-K/20-F/40-F; flag transition periods.
- Quarter: duration 80–100 days, form 10-Q; 13/14-week quarters; flag 16-week Q4.
- Q4 standalone = FY − 9-month YTD; latest quarter = consecutive-10-Q differencing.
- Keep every version. `fact_current` applies the chosen restatement policy. **Preserve `AMBIGUOUS_TAG`** when materially conflicting values exist (v1), unless v2 explicitly adopts latest-filed.
- `period_index` includes `period_end`, `period_type`, `duration_days`, `fiscal_year`, `fiscal_period`, `form`, `accn`, `filed`, `is_amendment`, `superseded_by`.
- Reconcile companyfacts and FSDS for the same `(cik, period, tag)`; companyfacts is the fresh fact source, FSDS is the label/custom-tag/segment source.

**Acceptance:** MU FY2023–FY2026 ends 2026-09-03/2025-08-28/2024-08-29/2023-08-31; latest quarter 2026-05-28; 52/53-week and 16-week-Q4 fixtures pass.

### S3 — Canonical metrics

**Outputs:** `silver.canonical_metric`.

**Rules:**
- **Build the statement frame from FSDS** (the equivalent of the current XBRLS statement DataFrames):
  1. Join `pre` to `num` on `(adsh, tag, version)`; keep `report, line, stmt, rfile, plabel, negating, ddate, qtrs, uom, segments, value`.
  2. Pivot to one row per `(report, line, tag, version)` and one column per `ddate`/`qtrs`; order by `pre.line`; apply `negating`/sign.
  3. For a 10-K/20-F/40-F, use the annual columns (`qtrs=4`); for a 10-Q, use the YTD columns (`qtrs=1..3`) as the current code does.
  4. For each `STATEMENT_FIELDS` concept, exact concept match (`us-gaap_<Tag>`) first, then label terms/excludes; then secondary-row backfill. This reproduces `facts_from_statements`.
- Resolve `ref.tag_chain` in priority order.
- Apply the label fallback when the exact concept is missing or stale for the latest period.
- Apply sign rules/absolute magnitudes; preserve raw values in `meta`.
- Apply concept guards: interest expense, tax sign, total liabilities, D&A, debt components.
- Resolve nulls with the current `NullReason` set.
- Run `DERIVERS` in the exact order (§8.1) per period, oldest-first, then reverse to newest-first.
- Store every `MetricValue` field, including `scale` and `meta`.

**Acceptance:** for the corpus, every non-null today stays non-null and equal; every null keeps the same reason; `source_tag` matches.

### S4 — Notes and filing extras

**Outputs:** `silver.filing_notes`, `gold.filing_notes`.

**Rules:**
- Primary source FSNDS: `ren.shortname` selects the report; `pre` gives line order/labels; `num` gives values (`dimh`); `dim` resolves segments; `txt` gives text blocks.
- Select notes by `shortname` exactly as `_fetch_filing_report` selects R-files: “Going Concern”, “maturit…”, segment reports.
- Port `get_segment_data`, `get_debt_maturity`, `get_potential_dilution`, `get_narrative_flags` to FSNDS inputs.
- **Bridge option:** for exact layout/scale, fetch only the selected R-file for the filing and parse with the existing method. Cache by `(cik, accession, report)`.
- Narrative: scan FSNDS `txt` blocks first; if no current-tense going-concern hit, fetch the latest primary document (0.5–1.1 MB) and run the existing `_scan`; cache by accession.
- Store `source`, `data_as_of`, `narrative_scope`.

**Acceptance:** for the corpus, note JSON matches the current output byte-for-byte (or is a declared v2 null); `narrative_scope` is recorded.

### S5 — Insider and 13F

**Insider:**
- Load quarterly bulk; map fields per §3.4; run `normalize_insider_dataframe`.
- Apply the same 200-filing cap for v1 parity (latest 200 Forms 4 per issuer).
- Gap fill: `submissions` for serving CIKs; fetch/parse Form 4s after the latest bulk cutoff; dedupe; preserve 10b5-1, exercise/sell pairs, 8-quarter headline.
- Store `data_as_of`, `is_gap_fill`.

**13F:**
- Load bulk `SUBMISSION`/`COVERPAGE`/`INFOTABLE`/`OTHERMANAGER`; normalize per §3.5.
- Dedupe amendments by `(manager_cik, report_period, cusip)`, preferring latest filing.
- Prefer the latest 13F-HR/A; exclude 13F-NT and option rows; value scale cutoff 2023-01-11.
- CUSIP mapping: target cover-page CUSIPs + OpenFIGI fallback; `ref.cusip_map`.
- Gap fill: latest 1–2 quarters via EFTS sample or full 13F-HR index census; mark provisional.
- Run `institutional_signal` with the current gate (§8.9); for v1 parity, keep the gate semantics; for v2, use the bulk census.

**Summary construction:**
- `gold.insider_summary`: call `InsiderMixin.get_insider_summary` (or the equivalent `fin_signals` functions) with the normalized frame and the stored cover shares; store the returned dict plus the 24-month open-market rows and window metadata.
- `gold.inst_13f_summary`: call `get_institutional_holders` (or the signal’s `top_holders`), `get_institutional_buyers_sellers`, `get_institutional_signal`, and `get_13f_fetch_stats`; store holders/flow/signal/fetch-stats JSON.
- Both summaries are computed in the **precompute job** (job cluster with the reference package), not in the serverless builder.

**Acceptance:** insider aggregates reconcile to the current output within the 200-filing rule; 13F coverage/action counts match the chosen policy (v1 sample or v2 census); unmapped CUSIPs are logged, not dropped.

### S6 — Gold metrics and peers

**Outputs:** `gold.metrics_annual`, `gold.metrics_latest_quarter`, `gold.peer_comparison`, `gold.peer_baseline`, `gold.insider_summary`, `gold.inst_13f_summary`, `gold.checks`, `gold.alerts`, `gold.valuation_basis`, `gold.builder_inputs`.

**Rules:**
- Wide `metrics_annual` from the canonical metrics; 86 statement + 40 ratio columns (Appendix A).
- Precompute and store in `gold.builder_inputs`:
  - `ratios_json` — `get_ratios()` output (Category, Ratio, Value, Unit, Benchmark, NullReason).
  - `growth_json` — `get_growth_metrics()` output.
  - `benchmarks_json` — `get_ratio_benchmarks()` output.
  - `quarterly_json` — `get_quarterly_update()` output (8 quarterly periods).
  - `insider_frame_json` — normalized insider frame (last 24 months rows included).
  - `inst_holders_json`, `inst_flow_json`, `inst_flow_sampling_json` — the two 13F frames plus `flow.attrs["sfa_13f_flow_sampling"]`.
  - `peer_comp_json`, `peer_pct_json` — peer comparison frame and percentile dict.
  - `checks_json`, `alerts_json`, `valuation_json`, `notes_json`.
- Peer map frozen/versioned; `reviewed=true` for the serving universe; SIC+market-cap fallback for new tickers.
- Peer comparison frame: `Metric`, `_unit`, one column per ticker; period-end row; ratio rows in the order in `compare_peers`; then sorted metric rows. Use the same headline metric list as `get_key_metrics` (`revenue, gross_profit, operating_income, net_income, pretax_income, income_tax_expense, effective_tax_rate, cash_paid_for_taxes, interest_expense, operating_cash_flow, capital_expenditures, free_cash_flow, ebitda, total_assets, total_liabilities, total_debt, stockholders_equity, current_assets, current_liabilities, cash_and_equivalents, marketable_securities_current, accounts_receivable_net, inventory_net, diluted_shares`).
- Peer percentiles: same direction/equity-depressed/scale-mismatch rules as `_compute_peer_percentiles`; suppress <5 populated peers.
- `gold.valuation_basis` stores the price-independent inputs: cover/diluted shares, net debt, TTM map, annual map, book value per share, equity-depressed flag.

**Acceptance:** peer rows/percentiles match the frozen corpus; checks/alerts match; valuation basis reproduces `_compute_valuation_multiples`; `gold.builder_inputs` reconstructs the exact builder inputs.

### S7 — Document builder

**Signature:**

```python
build_fundamentals_v1(
    ticker: str, cik: int, as_of: date,
    peer_set_version: str, builder_version: str,
    generated_utc: datetime | None = None,
) -> dict
```

**Steps:**
1. Load canonical metrics for 5 annual periods; build `PeriodMetrics` objects.
2. Load `gold.builder_inputs` (precomputed ratios, growth, benchmarks, quarterly, insider/13F frames, peers, checks, alerts, valuation, notes).
3. Build a `PrefetchedAnalyzer` implementing §7; it returns the precomputed objects.
4. Call `fin_json_report.build_json_report(adapter, peers=..., price=None)`.
5. Freeze `as_of`, `version`, `generated_utc`; compute `content_hash` over canonical content (exclude volatile fields/price).
6. Write `gold.fundamentals_doc`.

The builder still needs the `PeriodMetrics` series for `_series_metrics_json`, `checks_report_block`, `data_quality_block`, and `_one_time_json`.

**Do not:** recompute ratios in SQL; reorder keys/arrays; use `datetime.now()` inside the builder; leak Spark row order into arrays; mix manifest generations; fail the batch on one ticker.

**Acceptance:** T1 golden masters exact; T2 corpus exact/declared; `content_hash` stable across two identical runs.

### S8 — Publish

**Rules:**
- Select rows whose `content_hash` differs from `ops.publish_state`.
- Write to `fundamentals_doc_staging`; verify counts and 5 sample hashes.
- Atomic swap: `BEGIN; DELETE FROM fundamentals_doc; INSERT FROM staging; COMMIT;` or `CREATE OR REPLACE TABLE`.
- Same for `company`, `metrics_annual`, `peer_baseline`.
- Write `publish_log`/`publish_state`; never truncate before staging.
- Full rebuild: stage everything, verify, swap.

**Acceptance:** read-back hashes match; failed run leaves prior table intact; rerun idempotent.

### S9 — Agent read

```python
def get_fundamentals(ticker, price=None, price_as_of=None):
    row = con.execute(
        "SELECT envelope, sec_financials, ratios, insider, institutional, alerts, "
        "as_of, built_at, content_hash, schema_version "
        "FROM fundamentals_doc WHERE ticker = ? AND schema_version = ?",
        [ticker.upper(), ACTIVE_SCHEMA]).fetchone()
    if row is None:
        return {"status": "not_found", "ticker": ticker}
    doc = merge_sections(row)
    if price is not None:
        inject_valuation(doc, price, price_as_of)  # reuse _compute_valuation_multiples
    doc["freshness"] = compute_freshness(row.as_of, row.built_at)
    return doc
```

Rules: one query per call; reuse connection; LRU keyed by `(ticker, schema_version, content_hash)`; price never stored; stale docs flagged; fallback to live only if the caller accepts latency.

---

## 7. Builder adapter contract

`build_json_report` calls these members. The adapter must return the exact shapes.

| Adapter member | Return | Gold source | Notes |
|---|---|---|---|
| `_identifier` | ticker | `gold.fundamentals_doc` | Uppercase. |
| `get_company_info()` | dict | `silver.dim_company` + envelope | Keys: name, cik, ticker, sic, sic_description, industry, exchanges, shares_outstanding, public_float, fiscal_year_end, description, website. Some may be `N/A`/`[]` today; preserve. |
| `_get_metrics_series()` | `list[PeriodMetrics]` | `silver.canonical_metric` + `period_index` | 5 annual periods; newest first; `pm.record`, `pm.m`, `pm.sector`, `pm.sector_key`. |
| `get_ratios()` | DataFrame | `gold.builder_inputs.ratios_json` | Columns `Category, Ratio, Value, Unit, Benchmark, NullReason`; precompute with `stock_financial_analyzer.py:2285` in S6. |
| `get_growth_metrics()` | DataFrame | `gold.builder_inputs.growth_json` | Columns `Metric, Current, Previous, YoY Change (%), CAGR (%)`; precompute with `:2728`. |
| `get_ratio_benchmarks()` | DataFrame | `gold.builder_inputs.benchmarks_json` | Columns `Ratio, Value, Benchmark Metric, Benchmark, Status`; precompute with `:2434`. |
| `get_insider_summary()` | dict | `gold.insider_summary` | Same keys as `fin_insider.py`; 8-quarter headline + `trailing_4q` + `full_window`. |
| `get_insider_frame()` | DataFrame | `gold.builder_inputs.insider_frame_json` | Normalized columns per `fin_signals.normalize_insider_dataframe`. |
| `get_institutional_holders(limit=50)` | DataFrame | `gold.builder_inputs.inst_holders_json` | Columns manager_name, manager_cik, report_period, shares, value, title_of_class, filing_date. |
| `get_institutional_buyers_sellers(quarters=2, limit=100)` | DataFrame | `gold.builder_inputs.inst_flow_json` + `inst_flow_sampling_json` | Columns manager_name, manager_cik, action, current/previous shares/value/change, periods; restore `df.attrs["sfa_13f_flow_sampling"]` from the sampling JSON. |
| `reporting_currency` | str | `silver.dim_company` | USD default; issuer currency for FPIs. |
| `is_foreign_private_issuer` | bool | `silver.dim_company` | From 20-F/40-F detection. |
| `compare_peers(peers)` | DataFrame | `gold.builder_inputs.peer_comp_json` | `Metric`, `_unit`, one column per ticker; same row order as `compare_peers`. |
| `_compute_peer_percentiles(peer_comp)` | dict | `gold.builder_inputs.peer_pct_json` | Keys per metric: percentile, peer_median, peer_min, peer_max, peer_count, direction, status. |
| `get_quarterly_update()` | dict | `gold.builder_inputs.quarterly_json` | Exact keys in §8.6. |
| `get_alerts(...)` | list[dict] | `gold.builder_inputs.alerts_json` | Keys category, severity, message; precompute with `fin_alerts.get_alerts`. |
| `sector_profile()` | dict | `ref.sector_profile` + `classify_sector` | `key`, `label`, `ratio_suppress`, `note`, `pack`. |
| `get_segment_data()` | dict/None | `gold.filing_notes.segments` | Current output shape. |
| `get_debt_maturity()` | dict/None | `gold.filing_notes.debt_maturity` | Current shape (rows/asof). |
| `get_potential_dilution()` | dict/None | `gold.filing_notes.potential_dilution` | Current shape. |
| `get_narrative_flags()` | dict/None | `gold.filing_notes.narrative_flags` | `going_concern`, `scanned`. |
| `get_institutional_signal()` | dict | `gold.inst_13f_summary.signal_json` | Keys in §8.9. |
| `get_13f_fetch_stats()` | dict | `gold.inst_13f_summary.fetch_stats_json` | Bulk/gap-fill diagnostics. |
| `_get_cover_page_shares()` | int/None | `gold.valuation_basis` | Cover shares. |
| `cover_page_shares_source` | str/None | `gold.valuation_basis` | Source label. |
| `get_adr_ratio()` | dict/None | `gold.valuation_basis` | ADR ratio. |
| `last_peer_checks` | dict | `gold.checks` | Per-peer failures. |
| `last_peer_checks_summary` | dict | `gold.checks` | Per-peer summary. |
| `last_peer_equity_depressed` | dict | `gold.peer_comparison` | Per-peer flags. |
| `last_peer_scale_mismatched` | dict | `gold.peer_comparison` | Per-peer revenue-scale flags (used if percentiles are recomputed). |

**Precompute rule:** S6 runs the reference methods (`get_ratios`, `get_growth_metrics`, `get_ratio_benchmarks`, `get_quarterly_update`, `get_alerts`, `get_insider_summary`, `get_institutional_buyers_sellers`, `institutional_signal`, `compare_peers`, `_compute_peer_percentiles`) with the reconstructed inputs and stores the exact return objects in gold. The `PrefetchedAnalyzer` only returns them. This keeps the adapter thin and avoids importing edgartools in the serverless builder. The builder itself still computes `_series_metrics_json`, `checks_report_block`/`data_quality_block`, and `_one_time_json` from the series.

**Fetch-backed methods — split before use.** These methods fetch data internally and cannot be called as-is in the ETL:
- `compare_peers`: it constructs `StockFinancialAnalyzer(peer)`. Do **not** call it; extract its pure assembly block (period-end row, ratio rows, then metric rows; lines 3497–3545) into `build_peer_frame(target, peer_metrics, peer_ratios, peer_period_ends, peer_flags, peer_scale_flags)` and feed it from `gold.metrics_annual`/`gold.canonical_metric`.
- `get_institutional_holders` / `get_institutional_buyers_sellers`: they call `_fetch_13f_panel`. Use the normalized `silver.holding_13f` frame and port the **action-frame assembly** from `fin_institutional.py:get_institutional_buyers_sellers` (current/previous shares, INCREASED/DECREASED/NEW/CLOSED/UNCHANGED) into a pure `build_13f_flow(frame, quarters)`; use `institutional_signal.top_holders` or the same CUSIP aggregation for holders.
- `get_institutional_signal`: pure given a normalized frame; call `fin_signals.institutional_signal` directly.
- `get_insider_summary`: pure given the normalized frame and cover shares; inject both; do not call `get_insider_transactions`.
- `get_quarterly_update`: pure given a quarterly `PeriodMetrics` series; inject an adapter that returns it; do not construct a live analyzer.

**PeriodMetrics construction:**

**PeriodMetrics construction:**

```python
pm = PeriodMetrics(PeriodRecord(...), FactsCatalog([]))
pm.m = {
  metric: MetricValue(
    value=row.value, unit=Unit(row.unit), period_end=row.period_end_metric,
    fiscal_year=row.fiscal_year, fiscal_period=row.fiscal_period,
    form_type=row.form, filed_date=row.filed_date,
    accession_number=row.accession_number, source_tag=row.source_tag,
    is_derived=row.is_derived, null_reason=NullReason(row.null_reason) if row.null_reason else None,
    attempted_tags=tuple(row.attempted_tags or ()), scale=row.scale or 1,
    meta=json.loads(row.meta) if row.meta else None,
  ) for row in canonical_rows
}
pm.sector = classify_sector(sic, name)
pm.sector_key = pm.sector.get("key")
```

`PeriodMetrics.__init__` pre-fills null leaves from the empty catalog; overwrite every entry. Preserve `pm.inconsistencies` if your silver stores them.

---

## 8. Rules, formulas, and exact contracts

### 8.1 Deriver order (do not reorder)

`fin_metrics.DERIVERS`:

1. `derive_interest_expense`
2. `derive_total_liabilities`
3. `derive_income_tax_expense`
4. `derive_tax_metrics`
5. `derive_gross_profit`
6. `derive_ebit`
7. `derive_depreciation_amortization`
8. `derive_ebitda`
9. `derive_total_debt`
10. `derive_net_debt`
11. `derive_liquidity_ratios`
12. `derive_fcf`
13. `derive_leverage_ratios`
14. `derive_margins`
15. `derive_pretax_income`
16. `derive_returns`
17. `derive_one_time_adjustments`
18. `derive_preferred_items`
19. `derive_sbc_ratios`
20. `derive_efficiency`
21. `derive_eps_growth_decomposition`
22. `derive_equity_bridge`
23. `derive_total_shareholder_yield`
24. `derive_sector_metrics`

Process periods oldest→newest so each period has its prior; reverse to newest-first for output.

### 8.2 Critical formulas (authoritative code)

| Metric | Definition | Code |
|---|---|---|
| `total_debt` | Sum of short-term borrowings, current/noncurrent long-term debt, finance leases, notes payable, **operating lease liabilities**. Never total liabilities. | `fin_metrics.py:1654` |
| `net_debt` | `total_debt − (cash_and_equivalents + marketable_securities_current + marketable_securities_noncurrent)`. **Do not add operating leases again.** | `:1685` |
| `gross_profit` | `revenue − cost_of_revenue` if not filed; if gross profit filed and cost missing, derive cost. | `:1399` |
| `DSO` | `AR / revenue × 365`, ending AR; null if no AR line. | `:2137` |
| `DIO` | `inventory / COGS × 365`, ending inventory; null if no inventory line. | `:2137` |
| `DPO` | `AP / COGS × 365`; AP null → 0 with disclosure. | `:2137` |
| `CCC` | `DSO + DIO − DPO`. | `:2137` |
| `ROE` | `net_income / average(stockholders_equity, prior)`; `MISSING_PRIOR_PERIOD` if no prior. | `:1909` |
| `ROA` | `net_income / average(total_assets, prior)`. | `:1909` |
| `interest_coverage` | `operating_income / interest_expense`, only when OI ≥ 0 and interest > 0; null `NOT_APPLICABLE` in loss years. | `:1782` |
| `EBITDA` | `operating_income + D&A`; null `MISSING_DA` if D&A absent. | `:1641` |
| `EBIT` | Alias of `operating_income`. | `:1608` |
| `FCF` | `operating_cash_flow − capital_expenditures`; both positive magnitudes. | `:1763` |
| `net_debt_to_ebitda` | `net_debt / EBITDA`; null `DISTORTED_DENOMINATOR` if EBITDA < 0. | `:1782` |
| `ROIC gross` | `NOPAT / average(total_debt + stockholders_equity)`. | `:1909` |
| `ROIC net` | `NOPAT / avg(total_debt + equity − cash − securities)`; null if net IC <25% of gross. | `:1909` |
| `effective_tax_rate` | `tax / pretax`; median-ETR normalization; suppress when one-time items distort the base. | `:1586`, `:2805` |
| `Altman Z''` | `6.56*(WC/TA) + 3.26*(RE/TA) + 6.72*(EBIT/TA) + 1.05*(Equity/TL)`; zone in meta. | `:2533` |
| One-time items | Symmetric impairment/restructuring/contingent consideration/debt extinguishment; material if >5% revenue; adjusted metrics alongside raw. | `:2283` |
| `capital_returned` | `dividends_paid + share_repurchases`. | `_compute_valuation_multiples` |

### 8.3 Period rules

- Annual: duration 350–380 days; 52/53-week years included.
- Quarter: duration 80–100 days; 13/14-week quarters; flag 16-week Q4.
- Q4 standalone: FY − 9-month YTD.
- Latest quarter: consecutive-10-Q differencing.
- TTM: latest annual + current fiscal YTD − prior-year same-position YTD; only when the annual period directly follows the prior-year comparator (≤160 days).
- Annual arrays newest first; output width 4 periods (`build_json_report` default `years=4`), even though 5 are computed.

### 8.4 Null reasons

`MISSING_TAG`, `MISSING_PRIOR_PERIOD`, `NOT_APPLICABLE`, `AMBIGUOUS_TAG`, `DISTORTED_DENOMINATOR`, `MISSING_DA`, `NOT_DERIVABLE`, `NOT_REPORTED`, `MAPPED_TO_OTHER_INCOME`. Every null keeps its reason and attempted tags.

### 8.5 Checks

`fin_checks.run_invariant_checks` emits `failures`, `skipped`, `passed`, `total`. CHK01–CHK14 cover coverage, interest sanity, pretax−tax=NI, balance-sheet identity, debt definitions, gross-profit identity, operating-income identity, cash-flow identities, share-count/insider/peer checks. **Copy `fin_checks.py` verbatim; do not rewrite.** The spec’s “73 checks” is not a count; 73 is the number of `STATEMENT_FIELDS`.

### 8.6 Quarterly update (`get_quarterly_update`)

Exact dict keys:

```
available, reason, period_end, months_ytd, prior_year_end,
annual_period_end, newer_than_annual,
flow: [{label, ytd, ytd_prior, ytd_yoy, quarter, quarter_prior, quarter_yoy, prior_distorted?}],
eps: {ytd, ytd_prior, ytd_yoy, prior_distorted?} | None,
balance: [{label, value, kind}],
net_debt, ttm: [{label, key, ttm, annual, ytd, ytd_prior}],
ttm_basis: {annual_period_end, ytd_period_end, prior_ytd_period_end},
ttm_ratios: {roe, roa, net_margin, net_debt_to_ebitda},
prior_base_distorted
```

Flow keys: Revenue, Gross Profit, Operating Income, Net Income, Free Cash Flow, Share Repurchases, Dividends Paid. Balance keys: Cash & Equivalents, Marketable Securities (current), Marketable Securities (non-current), Operating Lease Liabilities, Total Debt, Stockholders' Equity, Total Assets, Total Liabilities, Current Ratio. Use 8 quarterly periods (`QUARTERLY_COMPANION_PERIODS=8`).

### 8.7 Alerts

Port `fin_alerts.AlertsMixin.get_alerts`; output `[{category, severity, message}]`. Do not substitute a new rule engine. Precompute per ticker and store `gold.alerts`.

### 8.8 Sector profiles

Six profiles: bank, insurance, REIT, utility, MLP, asset manager (plus none). SIC ranges and `ratio_suppress` sets are in `SECTOR_PROFILES` (`fin_metrics.py:485`). Apply before ratios/percentiles.

### 8.9 13F gate and flow

- Absolute floor: `managers_found >= 20` (`SFA_13F_MIN_MANAGERS`, default 20).
- Census rescue: `managers_found >= 0.8 × expected` and `>= 5`.
- Coverage quality: `managers_found / expected`; absolute-floor path requires `>= 0.6`.
- Anchor on the latest reliable period (45-day deadline + 14-day buffer); provisional periods do not anchor.
- `signal` values: INFLOW/OUTFLOW/NEUTRAL/INSUFFICIENT_COVERAGE/NO_DISCRETIONARY_ACTIVITY as applicable.
- For v1 parity, keep this gate. For a **v2 bulk census**, the sample-coverage question disappears: set `gate_basis='census'`, `expected_managers = managers_found`, `coverage_quality = 1.0`, and `eligible = managers_found >= MIN_13F_CENSUS_MANAGERS` (5). Keep the v1 gate only for gap-fill samples. Record which basis was used in `gold.inst_13f_summary.signal_json`.

### 8.10 Insider rules

- Only P/S feed the directional signal; A/M/F/G/C/D separate.
- 10b5-1 excluded from directional signal; `signal_basis="discretionary_only"`.
- Exercise-and-sell pairs excluded from bull signals; grant-sell pairs tracked.
- 8-quarter (24-month) headline; `trailing_4q` sub-metric; `full_window` context.
- `NO_DISCRETIONARY_ACTIVITY` is informative absence, not a data gap; `INSUFFICIENT_DATA` is a real gap.
- 200-filing cap for v1 parity.

---

## 9. JSON output map

| `fundamentals_v1` key | Source | Serving column |
|---|---|---|
| `schema, version, as_of, generated_utc, conventions, field_glossary` | builder constants | `envelope` |
| `ticker, company, cik, sic, sic_description, industry, reporting_currency, is_foreign_private_issuer, fiscal_year_end, company_detail` | `silver.dim_company` + notes | `envelope` |
| `periods, data_quality, valuation_inputs` | period index, checks, valuation basis | `envelope` |
| `modules[id=4]` | `gold.metrics_annual` + notes + quarterly | `sec_financials` |
| `modules[id=5]` | ratios, benchmarks, peers | `ratios` |
| `modules[id=6].insider` | `gold.insider_summary` | `insider` |
| `modules[id=6].institutional` | `gold.inst_13f_summary` | `institutional` |
| `alerts` | `gold.alerts` | `alerts` |
| `validation_flags, common_limitations` | builder/checks | `envelope`/`alerts` |

`build_json_report` is authoritative; do not hand-build this structure.

---

## 10. Workarounds (implementation)

### 10.1 Freshness overlay

Bulk lags; overlay the new accession: `*_pre.xml`/`*_cal.xml`, selected R-files, primary document if needed. Merge when bulk catches up. Store `facts_as_of`, `labels_as_of`, `notes_as_of`.

### 10.2 Full narrative

FSNDS `txt.tsv` tagged text blocks first; primary-document fallback if no current-tense going-concern hit. Cache by `(cik, accession)`; store `narrative_scope`.

### 10.3 R-file layout/scale

Phase 1 bridge: FSNDS `ren.shortname` selects the report; fetch only that R-file; parse with the existing method. Phase 2: reconstruct from `ren`/`pre`/`num`/`dim`/`txt`; use absolute `num` values (no `_rf_scale`); validate against the bridge.

### 10.4 13F/insider gap fill

- 13F: latest 1–2 quarters via EFTS sample or full 13F-HR index census; exact CUSIP filter; OpenFIGI fallback; dedupe amendments; value scale cutoff.
- Insider: `submissions` after bulk cutoff for serving CIKs; fetch/parse only those; dedupe; 10b5-1.
- Mark `is_gap_fill`, `provisional`, `data_as_of`.

### 10.5 OpenFIGI

CUSIP→ticker→CIK; batch 100; cache; filter US equity; backoff; log unmapped.
Bulk implementation: SEC-native issuer-name matching against `submissions`
first (unambiguous CIK matches, `source='sec_name'`), OpenFIGI fallback for the
rest. A live 10-K/10-Q cover-page CUSIP fetch remains the target-centric option
when primary documents are available.

### 10.6 Price

Read-time only. Store `valuation_basis`; call `_compute_valuation_multiples` at read with the Tradier price from Steps 1–3. No price columns in gold/serving.

---

## 11. Parity, acceptance, and performance

### 11.1 Tiers

| Tier | Scope | Requirement |
|---|---|---|
| T1 | `test_golden_master.py` | Exact string equality; no regeneration. |
| T2 | 200-ticker corpus | 100% of core fields exact; every difference classified. |
| T3 | Serving universe shadow | Precomputed vs live for 2 weeks; zero unexplained diffs. |

### 11.2 Corpus

MU, AAPL, UBER; a bank, insurer, REIT, utility, MLP, asset manager; GOOGL/GOOG; 52/53-week filer; 16-week-Q4 retailer; recent IPO; restatement; negative equity; small cap with custom tags; IFRS 20-F; material one-time gain; material impairment; no inventory/receivables/debt; 13F above/below gate; lease-heavy issuer.

### 11.3 Diff rules

- Keys/structure/strings/booleans/null: exact.
- Integers: exact.
- Floats: exact serialized string for v1; if cross-engine noise is unavoidable, apply one identical canonical rounding step and document it. No 0.5–1% tolerance.
- Arrays: exact order; newest first.
- Null reasons: exact.
- `source_tag`/`derived`: exact for v1.

### 11.4 Objectivity checks

- Two consecutive builds → identical `content_hash`.
- `content_hash` excludes `generated_utc`, `built_at`, `freshness`, `price*`.
- `version` may change; exclude it or use a separate `builder_version`.
- All lists sorted by stable keys before serialization.

### 11.5 Performance/size budgets

| Metric | Target |
|---|---|
| Warm read (LRU) | <1 ms |
| Cold read, same region | p50 <100 ms; p95 <300 ms |
| Build throughput | ≥10 docs/s/worker after inputs materialized |
| Doc size | Measure 100-ticker sample; expect 100–200 KB |
| Serving size | <3 GB at serving universe |
| RSS | Under the platform limit (Dockerfile targets 2 GB; confirm actual) |
| MotherDuck CU | <50% of 10 CU-hours/month |

---

## 12. Claude Code operating instructions

Use this as the session brief:

```
You are implementing the fundamentals_v1 batch ETL in this new repository.
Read docs/SPEC.md and inspect tools/Stmt_Analysis/ before writing code.
Work on exactly one task from §13 at a time.

- New code: fundamentals_etl/. Tests: tests/.
- tools/Stmt_Analysis/ is the frozen vendored reference (commit in
  REFERENCE_VERSION). Do not modify it.
- Do not rewrite TAG_CHAINS, STATEMENT_FIELDS, DERIVERS, fin_checks, fin_alerts,
  fin_signals, or fin_json_report. Import them or copy pure methods with a
  comment naming the source line.
- Use this repo's .venv (CPython 3.13). Run
  .venv\Scripts\python.exe -m pytest tests -q
  and tools/Stmt_Analysis/test_golden_master.py after every task.
- No network in unit tests; use fixtures/mocks. Live SEC/OpenFIGI/MotherDuck
  checks are integration tests with an `integration` marker.
- The new repo is standalone: no imports from the old agent repo at runtime.
  Agent integration (the read client call site) is a separate change in the
  agent repo at P10/P12.
- Idempotent and re-runnable. MERGE on natural keys. Never overwrite bronze.
- Money absolute; ratios/growth fractions; outflows positive; arrays newest first;
  nulls carry reasons.
- Every task writes ops.run_log; every download writes ops.manifest.
- SEC: User-Agent from secret; one global rate limiter; retry/backoff. Never print
  secrets.
- Ask before destructive operations, schema changes that break v1, or full refresh.
- Do not commit unless asked. Report: files changed, tests run, acceptance result,
  open issues.
```

**Task prompt template:**

```
Implement task P<N> from docs/SPEC.md only.
Read the referenced sections and the reference code first. Create the listed
files and tests. Run the tests. Stop and report acceptance; do not start P<N+1>.
```

---

## 13. Ordered Claude Code tasks

Run sequentially; do not start the next until acceptance passes.

### P0 — Local baseline and connectivity probe

**Files:** `fundamentals_etl/jobs/probe_env.py`, `tests/test_probe.py`.

- Confirm `.venv` Python 3.13; run the 5 golden tests.
- Write a probe script that checks (when run in Databricks) catalog creation, outbound to `sec.gov`, MotherDuck connection, serverless library support, and daily quota; record results in `ops.run_log` or a JSON report.
- **Accept:** 5 golden tests pass locally; probe output documents connectivity/quotas and the fallback names if `sec` catalog creation is blocked.

### P1 — Package and DDL

**Files:** `fundamentals_etl/__init__.py`, `config.py`, `ddl/*.sql`, `seeds/seed_ref.py`, `tests/test_ddl.py`.

- Create the package layout from §0.2.
- Write the DDL from §5 (`ops`, `ref`, `bronze`, `silver`, `gold`, serving).
- Seed `ref.tag_chain`/`ref.statement_field` from `tools.Stmt_Analysis.fin_metrics.TAG_CHAINS`/`STATEMENT_FIELDS`; `ref.sector_profile` from `SECTOR_PROFILES`; `ref.peer_map` from the frozen sets.
- **Accept:** DDL applies in a Databricks workspace; every Appendix A metric has a chain/field row; no hand-retyped constants; seed script is idempotent.

### P2 — Ingest

**Files:** `sources/sec_bulk.py`, `sources/fsds.py`, `sources/fsnds.py`, `sources/insider.py`, `sources/f13.py`, tests.

- Download `companyfacts.zip`, `submissions.zip`, `company_tickers_exchange.json`, FSDS quarterlies, FSNDS monthlies, insider/13F quarterlies into `sec.bronze.raw`.
- Resolve URLs at run time; conditional GET; sha256; zip integrity; manifest; one global rate limiter.
- **Accept:** fixture tests for manifest/idempotency; second live run downloads nothing.

### P3 — Bronze parse

**Files:** `bronze.py`, `schemas/*.py`, tests.

- Explicit schemas for companyfacts, submissions, FSDS (`sub/pre/num/tag`), FSNDS (`sub/tag/dim/num/txt/ren/pre/cal`), insider, 13F.
- Flatten submissions filings; keep `manifest_id`.
- **Accept:** fixture fact counts match; AMD custom tag present; FSNDS going-concern text block present; no inferred schemas.

### P4 — Silver facts and periods

**Files:** `silver_facts.py`, tests.

- Build `fact_history`, `fact_current`, `period_index` per §6/S2.
- **Accept:** MU dates; 52/53-week and 16-week-Q4 fixtures; `AMBIGUOUS_TAG` preserved.

### P5 — Canonical metrics

**Files:** `canonical.py`, tests.

- Build the FSDS statement frame; resolve `TAG_CHAINS` + `STATEMENT_FIELDS`; run `DERIVERS` in order; store every `MetricValue` field.
- **Accept:** for the corpus, values/null reasons/source tags match the current output; `test_fin_metrics` fixtures pass.

### P6 — Notes and overlay

**Files:** `notes.py`, `sources/rfiles.py`, tests.

- FSNDS note parsers; R-file bridge; per-accession overlay; narrative two-stage scan.
- **Accept:** note JSON matches current output; `narrative_scope` recorded; overlay merges cleanly.

### P7 — Insider/13F + OpenFIGI

**Files:** `governance.py`, `sources/openfigi.py`, tests.

- Bulk loaders; normalized frames; OpenFIGI CUSIP→ticker→CIK; gap fill; 200-filing cap.
- **Accept:** insider reconciles within the 200-filing rule; 13F matches the chosen v1/v2 policy; unmapped CUSIPs logged.

### P8 — Gold metrics and peers

**Files:** `peers.py`, `gold.py`, tests.

- `gold.metrics_annual` (126 columns), `gold.peer_comparison`, `gold.peer_baseline`, checks, alerts, valuation basis, `gold.builder_inputs`.
- **Accept:** corpus values/checks/alerts/peers match or are declared v2; `builder_inputs` reconstructs exact frames.

### P9 — Document builder

**Files:** `builder_adapter.py`, `build_docs.py`, tests.

- Implement `PrefetchedAnalyzer` per §7; call `build_json_report`; freeze timestamps; compute `content_hash`.
- Add `tests/test_builder_parity.py`: load `tools/Stmt_Analysis/testdata/golden_series.json` into `PeriodMetrics`, feed the adapter, compare `build_json_report` output to `tools/Stmt_Analysis/testdata/golden_report.json` exactly (freeze the clock as `test_golden_master.py` does).
- **Accept:** T1 exact; T2 corpus exact/declared; two builds identical hash.

### P10 — Publish and read

**Files:** `publish.py`, `read_client.py`, `tests/test_publish.py`.

- MotherDuck staging + swap; reader with LRU/freshness/price injection.
- Expose `read_client.get_fundamentals(ticker, price=...)`. Agent-repo integration (calling it from `tools/stmt_analysis_tool.py`) is a separate small PR in the agent repo; keep the new repo standalone.
- **Accept:** read-back hashes match; p50/p95 measured; DB size measured; failed publish leaves prior data intact; live fallback works.

### P11 — Jobs and monitoring

**Files:** `jobs/databricks_ingest.py`, `jobs/databricks_build.py`, `jobs/databricks_publish.py`, `databricks.yml`, tests.

- Nightly ingest/bronze/silver/gold/publish; quarterly insider/13F; monthly CUSIP; overlay on new accession; run_log/manifest; alerts.
- **Accept:** one end-to-end dry run; one incremental run touching only changed CIKs; monitoring dashboard.

### P12 — Parity and cutover

**Files:** `tests/parity/`, `docs/CUTOVER.md`.

- T3 shadow for the serving universe; diff report; define `FUNDAMENTALS_SOURCE=live|precomputed|shadow` for the agent-repo integration PR.
- **Accept:** zero unexplained diffs; rollback tested; cut over.

---

## Appendix A — Metric inventory

### A.1 Statement metrics (86; `modules[0].annual_series.metrics`)

```
accounts_payable, accounts_receivable_net, amortization, capital_expenditures,
capital_returned, cash_and_equivalents, cash_paid_for_interest, cash_paid_for_taxes,
cost_of_revenue, current_assets, current_liabilities, debt_due_within_one_year,
deferred_revenue_current, deferred_revenue_noncurrent, deposits, depreciation,
depreciation_and_amortization, diluted_shares, dividends_paid, ebit, ebitda,
equity_bridge_explained, equity_bridge_residual, equity_method_income,
finance_lease_liabilities_current, finance_lease_liabilities_noncurrent,
free_cash_flow, funds_from_operations, gain_loss_contingent_consideration,
gain_loss_debt_extinguishment, goodwill, gross_profit, impairment_charges,
income_tax_expense, insurance_reserves_current, insurance_reserves_noncurrent,
intangibles, interest_expense, interest_expense_net, interest_income, inventory_net,
invested_capital_gross, invested_capital_net, loans_and_leases_receivable,
long_term_debt_current, long_term_debt_noncurrent, market_cap,
marketable_securities_current, marketable_securities_noncurrent, mezzanine_equity,
nci_income, net_debt, net_income, net_interest_income, nonredeemable_nci, nopat,
notes_payable_current, notes_payable_noncurrent, operating_cash_flow,
operating_income, operating_lease_liabilities, other_comprehensive_income,
other_income_loss, payments_for_ppe, preferred_dividends, preferred_equity,
pretax_income, redeemable_nci, regulatory_assets, regulatory_liabilities,
research_and_development_expense, restructuring_charges, retained_earnings, revenue,
segment_operating_income, segment_revenue, selling_general_and_admin_expense,
share_based_compensation, share_repurchases, short_term_borrowings,
stockholders_equity, total_assets, total_comprehensive_income, total_debt,
total_interest_income, total_liabilities
```

### A.2 Ratio metrics (40; `modules[1].annual_series.metrics`)

```
accruals_ratio, asset_turnover, book_value_per_share, capex_to_revenue,
cash_conversion_cycle, cash_ratio, current_ratio, days_inventory_outstanding,
days_payables_outstanding, days_sales_outstanding, debt_to_assets, debt_to_equity,
dupont_3_step, dupont_5_step, ebitda_margin, effective_tax_rate,
eps_growth_decomposition, equity_base_depressed, equity_multiplier, fcf_conversion,
fcf_margin, gross_margin, interest_coverage, liabilities_to_assets,
net_debt_to_ebitda, net_income_growth, net_margin,
operating_cash_flow_to_net_income, operating_margin, quick_ratio, roa, roe, roic,
roic_gross, roic_net, sbc_to_opex, sbc_to_revenue, share_count_effect,
short_term_debt_share, total_shareholder_yield
```

The authoritative tag chains and label terms are in `tools/Stmt_Analysis/fin_metrics.py` (`TAG_CHAINS`, `STATEMENT_FIELDS`). Use the vendored reference; do not retype.

---

## Appendix B — Reference code map

| File | Key ranges | Use |
|---|---|---|
| `fin_metrics.py` | `TAG_CHAINS` 176–435; `STATEMENT_FIELDS` 676–919; derivers 1399–2650; `DERIVERS` 2652; `build_period_series` 2687 | Resolver, derivers, periods |
| `fin_checks.py` | `run_invariant_checks` 194; `checks_report_block` 556 | CHK01–CHK14 |
| `fin_alerts.py` | `get_alerts` 27–560 | Alerts |
| `fin_signals.py` | `normalize_insider_dataframe` 275; `normalize_13f_dataframe` 1203; `institutional_signal` 1245 | Insider/13F normalization/gate |
| `fin_insider.py` | `get_insider_summary` | Insider summary |
| `fin_institutional.py` | `_fetch_13f_quarter`, `get_institutional_*` | Live 13F fallback |
| `fin_json_report.py` | `build_json_report` 61; `render_json_text` 721 | JSON builder |
| `fin_report_common.py` | `_json_safe` 43; `_compute_valuation_multiples` 179; `_series_metrics_json` 262 | Serialization/valuation |
| `stock_financial_analyzer.py` | `_get_metrics_series` 2209; `get_ratios` 2285; `get_growth_metrics` 2728; `get_ratio_benchmarks` 2434; `_compute_peer_percentiles` 2508; `get_quarterly_update` 2870; `compare_peers` 3331 | Pure methods to copy |
| `test_golden_master.py` | all | T1 exact contract |

---

## Appendix C — Glossary

- **FSDS:** SEC Financial Statement Data Sets (face statements: `sub`, `pre`, `num`, `tag`).
- **FSNDS:** SEC Financial Statement and Notes Data Sets (statements + notes: `sub`, `tag`, `dim`, `num`, `txt`, `ren`, `pre`, `cal`).
- **XBRLS:** edgartools stitched multi-filing graph; the expensive live path the ETL replaces.
- **Overlay:** per-accession fetch of the newest filing when bulk lags.
- **`content_hash`:** hash of the price-independent, volatile-free document content.
- **Compute vs serving universe:** tickers with metrics computed vs tickers with full documents stored.
- **Gap fill:** fetching the delta after the latest bulk publication.

---

*End of build spec.*