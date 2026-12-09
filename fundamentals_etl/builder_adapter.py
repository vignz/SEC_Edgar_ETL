"""PrefetchedAnalyzer: the accessor surface build_json_report expects.

All values come from gold/table inputs; no network or reference analyzer is
constructed. The T1 golden test exercises this adapter.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Sequence

import pandas as pd

from tools.Stmt_Analysis.fin_metrics import PeriodMetrics


def _empty() -> pd.DataFrame:
    return pd.DataFrame()


@dataclass
class GoldInputs:
    ticker: str
    cik: int
    series: Sequence[PeriodMetrics]
    company_info: Dict[str, Any]
    ratios: Optional[pd.DataFrame] = None
    growth: Optional[pd.DataFrame] = None
    benchmarks: Optional[pd.DataFrame] = None
    insider_summary: Dict[str, Any] = field(default_factory=dict)
    insider_frame: Optional[pd.DataFrame] = None
    inst_holders: Optional[pd.DataFrame] = None
    inst_flow: Optional[pd.DataFrame] = None
    inst_flow_sampling: Dict[str, Any] = field(default_factory=dict)
    inst_signal: Dict[str, Any] = field(default_factory=dict)
    fetch_stats: Dict[str, Any] = field(default_factory=dict)
    peer_comp: Optional[pd.DataFrame] = None
    peer_pct: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    quarterly: Dict[str, Any] = field(default_factory=dict)
    alerts: List[Dict[str, Any]] = field(default_factory=list)
    segments: Optional[Dict[str, Any]] = None
    debt_maturity: Optional[Dict[str, Any]] = None
    potential_dilution: Optional[Dict[str, Any]] = None
    narrative_flags: Optional[Dict[str, Any]] = None
    cover_shares: Optional[int] = None
    cover_source: Optional[str] = None
    adr_ratio: Optional[Dict[str, Any]] = None
    sector: Dict[str, Any] = field(default_factory=dict)
    reporting_currency: str = "USD"
    is_fpi: bool = False
    last_peer_checks: Dict[str, Any] = field(default_factory=dict)
    last_peer_checks_summary: Dict[str, Any] = field(default_factory=dict)
    last_peer_equity_depressed: Dict[str, bool] = field(default_factory=dict)
    last_peer_scale_mismatched: Dict[str, bool] = field(default_factory=dict)
    valuation_basis: Optional[Dict[str, Any]] = None


class PrefetchedAnalyzer:
    def __init__(self, inputs: GoldInputs) -> None:
        self.inputs = inputs
        self._identifier = inputs.ticker
        self.last_peer_checks = inputs.last_peer_checks
        self.last_peer_checks_summary = inputs.last_peer_checks_summary
        self.last_peer_equity_depressed = inputs.last_peer_equity_depressed
        self.last_peer_scale_mismatched = inputs.last_peer_scale_mismatched
        self.cover_page_shares_source = inputs.cover_source

    # ── identity / envelope ─────────────────────────────────────────────
    def get_company_info(self) -> Dict[str, Any]:
        return dict(self.inputs.company_info)

    @property
    def reporting_currency(self) -> str:
        return self.inputs.reporting_currency

    @property
    def is_foreign_private_issuer(self) -> bool:
        return self.inputs.is_fpi

    def sector_profile(self) -> Dict[str, Any]:
        return dict(self.inputs.sector)

    def _get_cover_page_shares(self) -> Optional[int]:
        return self.inputs.cover_shares

    def get_adr_ratio(self) -> Optional[Dict[str, Any]]:
        return self.inputs.adr_ratio

    # ── metrics / ratios ────────────────────────────────────────────────
    def _get_metrics_series(self):
        return list(self.inputs.series)

    def get_ratios(self) -> pd.DataFrame:
        return self.inputs.ratios if self.inputs.ratios is not None else _empty()

    def get_growth_metrics(self) -> pd.DataFrame:
        return self.inputs.growth if self.inputs.growth is not None else _empty()

    def get_ratio_benchmarks(self) -> pd.DataFrame:
        return self.inputs.benchmarks if self.inputs.benchmarks is not None else _empty()

    # ── governance ──────────────────────────────────────────────────────
    def get_insider_summary(self) -> Dict[str, Any]:
        return dict(self.inputs.insider_summary)

    def get_insider_frame(self) -> pd.DataFrame:
        return self.inputs.insider_frame if self.inputs.insider_frame is not None else _empty()

    def get_institutional_holders(self, limit: int = 50) -> pd.DataFrame:
        return self.inputs.inst_holders if self.inputs.inst_holders is not None else _empty()

    def get_institutional_buyers_sellers(self, quarters: int = 2, limit: int = 100) -> pd.DataFrame:
        df = self.inputs.inst_flow if self.inputs.inst_flow is not None else _empty()
        df = df.copy()
        df.attrs["sfa_13f_flow_sampling"] = dict(self.inputs.inst_flow_sampling or {})
        return df

    def get_institutional_signal(self) -> Dict[str, Any]:
        return dict(self.inputs.inst_signal)

    def get_13f_fetch_stats(self) -> Dict[str, Any]:
        return dict(self.inputs.fetch_stats)

    # ── peers ───────────────────────────────────────────────────────────
    def compare_peers(self, peers: Sequence[str]) -> pd.DataFrame:
        return self.inputs.peer_comp if self.inputs.peer_comp is not None else _empty()

    def _compute_peer_percentiles(self, peer_comp: pd.DataFrame) -> Dict[str, Dict[str, Any]]:
        return dict(self.inputs.peer_pct)

    # ── quarterly ───────────────────────────────────────────────────────
    def get_quarterly_update(self) -> Dict[str, Any]:
        return dict(self.inputs.quarterly)

    # ── alerts / notes ──────────────────────────────────────────────────
    def get_alerts(self, **kwargs) -> List[Dict[str, Any]]:
        return list(self.inputs.alerts)

    def get_segment_data(self) -> Optional[Dict[str, Any]]:
        return self.inputs.segments

    def get_debt_maturity(self) -> Optional[Dict[str, Any]]:
        return self.inputs.debt_maturity

    def get_potential_dilution(self) -> Optional[Dict[str, Any]]:
        return self.inputs.potential_dilution

    def get_narrative_flags(self) -> Optional[Dict[str, Any]]:
        return self.inputs.narrative_flags