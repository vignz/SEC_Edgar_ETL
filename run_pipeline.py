"""Bundle entrypoint.

Databricks `spark_python_task` puts the script's own directory on sys.path.
This launcher sits at the bundle root, so `import fundamentals_etl` resolves
without relying on PYTHONPATH.
"""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from fundamentals_etl.jobs.databricks_pipeline import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())