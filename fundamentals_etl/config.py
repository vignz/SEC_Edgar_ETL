"""Repository paths, schema names, and environment-driven settings."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
REFERENCE_ROOT = REPO_ROOT / "tools" / "Stmt_Analysis"
REFERENCE_VERSION_FILE = REPO_ROOT / "REFERENCE_VERSION"
GOLDEN_DIR = REFERENCE_ROOT / "testdata"

DEFAULT_REFERENCE_VERSION = "dae6e88"


def reference_version() -> str:
    """Pinned reference commit; used to detect drift."""
    try:
        return REFERENCE_VERSION_FILE.read_text(encoding="ascii").strip()
    except FileNotFoundError:
        return DEFAULT_REFERENCE_VERSION


@dataclass(frozen=True)
class Settings:
    """Runtime settings. Environment overrides are for Databricks jobs."""

    catalog: str = os.getenv("SEC_CATALOG", "sec")
    ref_schema: str = os.getenv("SEC_REF_SCHEMA", "ref")
    bronze_schema: str = os.getenv("SEC_BRONZE_SCHEMA", "bronze")
    silver_schema: str = os.getenv("SEC_SILVER_SCHEMA", "silver")
    gold_schema: str = os.getenv("SEC_GOLD_SCHEMA", "gold")
    ops_schema: str = os.getenv("SEC_OPS_SCHEMA", "ops")
    raw_volume: str = os.getenv("SEC_RAW_VOLUME", "raw")
    serving_database: str = os.getenv("MOTHERDUCK_DATABASE", "sec_serving")

    @property
    def ref(self) -> str:
        return f"{self.catalog}.{self.ref_schema}"

    @property
    def bronze(self) -> str:
        return f"{self.catalog}.{self.bronze_schema}"

    @property
    def silver(self) -> str:
        return f"{self.catalog}.{self.silver_schema}"

    @property
    def gold(self) -> str:
        return f"{self.catalog}.{self.gold_schema}"

    @property
    def ops(self) -> str:
        return f"{self.catalog}.{self.ops_schema}"

    @property
    def raw_path(self) -> str:
        return f"/Volumes/{self.catalog}/{self.bronze_schema}/{self.raw_volume}"


SETTINGS = Settings()