"""Bundle entrypoint.

Databricks `spark_python_task` puts the script's own directory on sys.path.
This launcher sits at the bundle root, so `import fundamentals_etl` resolves
without relying on PYTHONPATH.
"""

import sys
from pathlib import Path

# Databricks runs spark_python_task files through exec(), where __file__ is
# not defined. The executing frame's code filename is the workspace path.
_this = globals().get("__file__") or sys._getframe().f_code.co_filename
if not _this or _this.startswith("<"):
    _this = sys.argv[0]
ROOT = Path(_this).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from fundamentals_etl.jobs.databricks_pipeline import main  # noqa: E402


def _bootstrap_secrets(dbutils=None):
    """Populate SEC_USER_AGENT / motherduck_token from Databricks secrets when
    running in a workspace and they are not already in the environment.

    No-op outside Databricks (no dbutils). Never prints secret values. Mirrors
    the notebook's dbutils.secrets pattern so spark_python_task jobs get the
    same wiring (optimization plan 0.2). Returns {env_var: "scope/key"} wired.
    """
    import os

    if dbutils is None:
        try:
            from pyspark.dbutils import DBUtils  # type: ignore

            dbutils = DBUtils()
        except Exception:
            try:
                import IPython  # type: ignore

                dbutils = IPython.get_ipython().user_ns.get("dbutils")
            except Exception:
                dbutils = None
    if dbutils is None:
        return {}

    wired = {}
    for env, scope, key in (
        ("SEC_USER_AGENT", "sec", "user_agent"),
        ("motherduck_token", "md", "writer_token"),
        ("OPENFIGI_API_KEY", "openfigi", "api_key"),
    ):
        if os.getenv(env):
            continue
        try:
            value = dbutils.secrets.get(scope, key)
        except Exception:
            continue
        if value:
            os.environ[env] = value
            wired[env] = f"{scope}/{key}"
    return wired


if __name__ == "__main__":
    # Databricks serverless runs this file inside an IPython kernel, where any
    # SystemExit (including SystemExit(0)) is reported as a task failure.
    # Only raise on a non-zero code so success exits cleanly.
    _bootstrap_secrets()
    _code = main()
    if _code:
        raise SystemExit(_code)