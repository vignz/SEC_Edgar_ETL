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

if __name__ == "__main__":
    # Databricks serverless runs this file inside an IPython kernel, where any
    # SystemExit (including SystemExit(0)) is reported as a task failure.
    # Only raise on a non-zero code so success exits cleanly.
    _code = main()
    if _code:
        raise SystemExit(_code)