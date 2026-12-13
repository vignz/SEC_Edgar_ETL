"""Offline tests for the P0 Databricks probe extension (plan 0.1)."""

from fundamentals_etl.jobs.probe_env import check_databricks


class _FakeConf:
    def __init__(self, d):
        self.d = d

    def get(self, k):
        if k in self.d:
            return self.d[k]
        raise KeyError(k)


class _FakeSpark:
    version = "3.5.0"

    def __init__(self, fail_catalog=False):
        self.sql_calls = []
        self.fail = fail_catalog
        self.conf = _FakeConf({
            "spark.sql.adaptive.enabled": "true",
            "spark.sql.session.timeZone": "UTC",
        })

    def sql(self, s):
        self.sql_calls.append(s)
        if self.fail and s.startswith("CREATE CATALOG"):
            raise RuntimeError("catalog creation blocked")


def test_check_databricks_ok():
    sp = _FakeSpark()
    out = check_databricks(sp, import_check=lambda n: True)
    assert out["catalog"]["ok"] is True
    assert out["wheel_importable"] is True
    assert out["conf"]["spark.sql.adaptive.enabled"] == "true"
    assert out["conf"]["spark.sql.ansi.enabled"] is None  # absent -> None, not crash
    assert any("CREATE CATALOG" in s for s in sp.sql_calls)
    assert any("USE CATALOG" in s for s in sp.sql_calls)


def test_check_databricks_catalog_blocked_and_missing_wheel():
    sp = _FakeSpark(fail_catalog=True)
    out = check_databricks(sp, import_check=lambda n: n != "tools")
    assert out["catalog"]["ok"] is False
    assert out["wheel_importable"] is False
    assert out["libraries"]["tools"] is False
