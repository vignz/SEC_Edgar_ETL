"""Regression guards for reference-kernel edge cases hit on full SEC data.

``derive_returns`` builds the 5-step DuPont identity from five ratios produced
by ``_div``, which returns ``None`` for a zero denominator. Filers legitimately
report a zero pretax income / EBIT / revenue, which previously raised
``TypeError: unsupported operand type(s) for *: 'float' and 'NoneType'`` and
aborted the whole CIK in the canonical stage.
"""

from types import SimpleNamespace

from tools.Stmt_Analysis.fin_metrics import derive_returns, derive_sector_metrics


class _StubPM:
    """Minimal PeriodMetrics stand-in exposing only what derive_returns uses."""

    def __init__(self, values):
        self._values = values
        self.m = {}
        self.record = SimpleNamespace(
            period_end="2025-12-31", fiscal_year=2025,
            fiscal_period="FY", form_type="10-K",
        )

    def v(self, name):
        return self._values.get(name)

    def derived(self, name, value, unit, description):
        mv = SimpleNamespace(value=value, unit=unit, meta=None)
        self.m[name] = mv
        return mv

    def put(self, name, mv):
        self.m[name] = mv


def _values(**overrides):
    base = {
        "net_income": 10.0,
        "total_assets": 1000.0,
        "stockholders_equity": 500.0,
        "revenue": 200.0,
        "ebit": 20.0,
        "pretax_income": 0.0,  # zero denominator -> _div returns None
        "income_tax_expense": 2.0,
        "total_debt": 100.0,
        "cash_and_equivalents": 10.0,
        "marketable_securities_current": 5.0,
        "marketable_securities_noncurrent": 5.0,
    }
    base.update(overrides)
    return base


def test_dupont_5_step_skips_zero_denominator_instead_of_crashing():
    pm = _StubPM(_values())
    prior = _StubPM(_values())
    derive_returns(pm, prior)  # must not raise TypeError
    assert "dupont_5_step" not in pm.m


def test_dupont_5_step_still_emits_with_nonzero_denominators():
    pm = _StubPM(_values(pretax_income=40.0, ebit=20.0))
    prior = _StubPM(_values(pretax_income=40.0, ebit=20.0))
    derive_returns(pm, prior)
    assert "dupont_5_step" in pm.m


def _z_inputs(**overrides):
    base = {
        "total_assets": 1000.0, "current_assets": 200.0,
        "current_liabilities": 100.0, "retained_earnings": 50.0,
        "ebit": 20.0, "stockholders_equity": 300.0,
        "total_liabilities": 500.0,
    }
    base.update(overrides)
    return base


def test_altman_z_skips_zero_total_liabilities():
    pm = _StubPM(_z_inputs(total_liabilities=0.0))
    derive_sector_metrics(pm, None)  # must not raise ZeroDivisionError
    assert "altman_z_score" not in pm.m


def test_altman_z_emits_with_nonzero_total_liabilities():
    pm = _StubPM(_z_inputs())
    derive_sector_metrics(pm, None)
    assert "altman_z_score" in pm.m