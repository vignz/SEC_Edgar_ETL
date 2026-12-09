# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # NB_Test_DataBricks
# MAGIC
# MAGIC Smoke-test notebook for P0–P2 of the SEC EDGAR ETL.
# MAGIC
# MAGIC It runs, in order:
# MAGIC 1. dependency install
# MAGIC 2. unit tests + golden masters
# MAGIC 3. DDL creation and table checks (Databricks only; `06_serving.sql` is MotherDuck)
# MAGIC 4. secret/connectivity probe
# MAGIC 5. live FSDS/FSNDS/insider/13F index resolution
# MAGIC 6. a small live ingest (ticker JSON; optional insider ZIP)
# MAGIC
# MAGIC It does **not** download the 1.4 GB `companyfacts.zip` or 1.6 GB
# MAGIC `submissions.zip`. It does not write to `ops.manifest`/`ops.run_log`;
# MAGIC P2 writes a JSON manifest next to the downloaded files.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. Widgets and paths
# MAGIC
# MAGIC Leave `repo_path` empty to derive the repo root from this notebook's
# MAGIC location (`<repo>/notebooks/NB_Test_DataBricks`). Set it explicitly if
# MAGIC the notebook was imported somewhere else.

# COMMAND ----------

from pathlib import Path
import os
import sys

dbutils.widgets.text("repo_path", "", "Repo root (empty = derive)")
dbutils.widgets.text("catalog", "sec", "Unity Catalog catalog")
dbutils.widgets.dropdown("run_insider_zip", "false", ["false", "true"], "Download insider ZIP (8 MB)")
dbutils.widgets.dropdown("run_ddl", "true", ["true", "false"], "Run DDL")

_repo_override = dbutils.widgets.get("repo_path").strip()
if _repo_override:
    REPO_PATH = Path(_repo_override)
else:
    _nb = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
    _here = Path("/Workspace" + _nb)
    _candidates = [_here.parent.parent, _here.parent]
    REPO_PATH = next(
        (p for p in _candidates if (p / "fundamentals_etl").exists()),
        _candidates[0],
    )

CATALOG = dbutils.widgets.get("catalog").strip() or "sec"
RUN_INSIDER_ZIP = dbutils.widgets.get("run_insider_zip") == "true"
RUN_DDL = dbutils.widgets.get("run_ddl") == "true"

print("repo:", REPO_PATH)
print("exists:", REPO_PATH.exists())
print("catalog:", CATALOG)
print("python:", sys.version.split()[0])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Dependencies
# MAGIC
# MAGIC If `%pip` is restricted on this compute, install `pytest` and `duckdb`
# MAGIC through the cluster library UI instead and skip this cell.

# COMMAND ----------

# MAGIC %pip install pytest duckdb
# MAGIC %restart_python

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Import path and unit tests

# COMMAND ----------

import os
import sys
from pathlib import Path

_repo_override = dbutils.widgets.get("repo_path").strip()
if _repo_override:
    REPO_PATH = Path(_repo_override)
else:
    _nb = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
    _here = Path("/Workspace" + _nb)
    _candidates = [_here.parent.parent, _here.parent]
    REPO_PATH = next(
        (p for p in _candidates if (p / "fundamentals_etl").exists()),
        _candidates[0],
    )

os.chdir(REPO_PATH)
sys.path.insert(0, str(REPO_PATH))
print("cwd:", os.getcwd())

import pytest

# /Workspace repo dirs do not support __pycache__ creation, which pytest's
# assertion-rewrite cache needs; skip bytecode writes for this session.
sys.dont_write_bytecode = True

unit_code = pytest.main(["tests", "-q"])
golden_code = pytest.main(["tools/Stmt_Analysis/test_golden_master.py", "-q"])
print("unit exit:", unit_code)
print("golden exit:", golden_code)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. DDL
# MAGIC
# MAGIC Runs `00_catalog.sql` … `05a_gold_metrics.sql`. The DDL files use the
# MAGIC literal `sec` catalog, so the `catalog` widget is informational only.
# MAGIC `06_serving.sql` is for MotherDuck and is intentionally skipped.

# COMMAND ----------

ddl_results = []
catalog_ready = True
catalog_error = None

if RUN_DDL:
    import sys
    sys.path.insert(0, str(REPO_PATH))
    from fundamentals_etl.ddl import split_statements

    ddl_dir = REPO_PATH / "ddl"
    files = [
        "00_catalog.sql",
        "01_ops.sql",
        "02_ref.sql",
        "03_bronze.sql",
        "04_silver.sql",
        "05_gold.sql",
        "05a_gold_metrics.sql",
    ]
    for name in files:
        if not catalog_ready:
            break
        text = (ddl_dir / name).read_text(encoding="utf-8")
        # Strip comments BEFORE splitting. The DDL headers contain semicolons,
        # and splitting first turns comment tails into bogus statements.
        for stmt in split_statements(text):
            first = stmt.splitlines()[0][:80] if stmt.splitlines() else stmt[:80]
            is_catalog_stmt = first.upper().startswith(("CREATE CATALOG", "USE CATALOG"))
            try:
                spark.sql(stmt)
                ddl_results.append((name, "OK", first))
            except Exception as exc:
                ddl_results.append((name, "FAIL", f"{first[:60]} :: {exc}"))
                if is_catalog_stmt:
                    # Do not fall through and create tables in the default
                    # catalog; stop and report the catalog problem.
                    catalog_ready = False
                    catalog_error = str(exc)
                    break
        if not catalog_ready:
            break
    if not catalog_ready:
        print("DDL stopped: catalog is not ready. No tables were created in the default catalog.")
        print("catalog error:", catalog_error)
        print("Check SHOW CATALOGS / CREATE CATALOG privilege; see the SPEC.md fallback.")

for row in ddl_results:
    print(f"{row[1]:4} {row[0]:20} {row[2]}")
print("ddl statements:", len(ddl_results))
print("ddl failures:", sum(1 for r in ddl_results if r[1] == "FAIL"))
print("catalog ready:", catalog_ready)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Inspect created objects

# COMMAND ----------

if RUN_DDL and catalog_ready:
    try:
        display(spark.sql(f"SHOW TABLES IN {CATALOG}.ref"))
        display(spark.sql(f"SHOW TABLES IN {CATALOG}.bronze"))
        display(spark.sql(f"DESCRIBE EXTENDED {CATALOG}.gold.metrics_annual"))
    except Exception as exc:
        print("inspect failed:", exc)
elif RUN_DDL:
    print("skipping inspect: catalog is not ready")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Secrets and connectivity
# MAGIC
# MAGIC Requires secret scopes `sec`/`user_agent` and `md`/`writer_token`.
# MAGIC `check_motherduck()` connects to `md:sec_serving`; it will fail until
# MAGIC that MotherDuck database exists. That is a connectivity result, not a
# MAGIC code failure.

# COMMAND ----------

os.environ.pop("SEC_USER_AGENT", None)
os.environ.pop("motherduck_token", None)
try:
    os.environ["SEC_USER_AGENT"] = dbutils.secrets.get("sec", "user_agent")
except Exception as exc:
    print("SEC_USER_AGENT secret unavailable:", exc)
try:
    os.environ["motherduck_token"] = dbutils.secrets.get("md", "writer_token")
except Exception as exc:
    print("MotherDuck token secret unavailable:", exc)

from fundamentals_etl.jobs.probe_env import check_local, check_sec, check_motherduck

print("local:", check_local())
print("sec:", check_sec())
print("motherduck:", check_motherduck())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Live index resolution (no large downloads)
# MAGIC
# MAGIC Resolves the newest FSDS/FSNDS/insider/13F ZIP URLs from the live SEC
# MAGIC index pages.

# COMMAND ----------

from fundamentals_etl.sources.http import SecClient
from fundamentals_etl.sources import fsds, fsnds, insider, f13

client = SecClient(
    user_agent=os.environ.get("SEC_USER_AGENT") or "SEC_Edgar_ETL smoke test",
    rate_per_sec=5,
)

for module in (fsds, fsnds, insider, f13):
    try:
        src = module.resolve(client)
        print(f"{module.__name__:10} key={src.key:8} file={src.file_name}")
    except Exception as exc:
        print(f"{module.__name__:10} FAILED: {exc}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Small live ingest
# MAGIC
# MAGIC Downloads the ticker JSON (about 0.5 MB) twice. Expected:
# MAGIC `downloaded` then `not_modified`.

# COMMAND ----------

from pathlib import Path
from fundamentals_etl.sources.http import SecClient
from fundamentals_etl.sources.manifest import Manifest
from fundamentals_etl.sources.ingest import ingest
from fundamentals_etl.sources import sec_bulk

volume = Path(f"/Volumes/{CATALOG}/bronze/raw")
dest = volume if volume.exists() else Path("/tmp/etl-smoke")
dest.mkdir(parents=True, exist_ok=True)
print("dest:", dest)

manifest = Manifest.load(dest / "manifest.json")
client = SecClient(
    user_agent=os.environ.get("SEC_USER_AGENT") or "SEC_Edgar_ETL smoke test",
    rate_per_sec=5,
)

src = [s for s in sec_bulk.resolve() if s.key == "company_tickers_exchange"]
print("run1:", [e.status for e in ingest(src, dest, manifest, client)])
print("run2:", [e.status for e in ingest(src, dest, manifest, client)])

print((dest / "manifest.json").read_text(encoding="utf-8")[:1200])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Optional insider ZIP (8 MB)
# MAGIC
# MAGIC Enable the `run_insider_zip` widget to exercise zip validation and a
# MAGIC real quarterly archive. Leave it disabled to avoid the download.

# COMMAND ----------

if RUN_INSIDER_ZIP:
    try:
        src = insider.resolve(client)
        print("insider:", src)
        print("run1:", [e.status for e in ingest([src], dest, manifest, client)])
        print("run2:", [e.status for e in ingest([src], dest, manifest, client)])
    except Exception as exc:
        print("insider ingest failed:", exc)
else:
    print("skipped (set run_insider_zip=true to enable)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Summary

# COMMAND ----------

print("repo:", REPO_PATH)
print("unit exit:", unit_code, "(0 = pass)")
print("golden exit:", golden_code, "(0 = pass)")
print("ddl failures:", sum(1 for r in ddl_results if r[1] == "FAIL"))
print("catalog ready:", catalog_ready)
print("manifest:", dest / "manifest.json")
print("done")