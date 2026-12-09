"""
fin_alerts.py
=============
Phase 2: the alert-generation method (get_alerts), extracted as a mixin.
Pure relocation — behavior/output unchanged. Methods run on the
analyzer instance; singletons referenced via the module so
monkeypatching binds. Imported by stock_financial_analyzer after
its module-level helpers are defined.
"""

from __future__ import annotations

import logging
from typing import Any, Dict, List, Optional

import pandas as pd

from .stock_financial_analyzer import _fmt_amt
from .fin_metrics import (
    _to_float, ALTMAN_Z2P_DISTRESS, IMPAIRMENT_MATERIALITY_REV_RATIO,
)

logger = logging.getLogger(__name__)


class AlertsMixin:
    def get_alerts(self,
                   ratios: Optional[pd.DataFrame] = None,
                   growth: Optional[pd.DataFrame] = None,
                   quarterly: Optional[Dict[str, Any]] = None,
                   insider_summary: Optional[Dict[str, Any]] = None,
                   inst_flow: Optional[pd.DataFrame] = None) -> List[Dict[str, str]]:
        """
        Generate key alerts based on financial and insider/institutional signals.

        All inputs are injectable (``ratios``, ``growth``, ``quarterly``,
        ``insider_summary``, ``inst_flow``) so a caller that already
        computed them — fin_report.render_report does — passes them in
        instead of triggering re-derivation; any ``None`` input is
        fetched exactly as before.

        Returns
        -------
        List of dicts with keys: category, severity, message
        """
        alerts: List[Dict[str, str]] = []

        # ─── Margin alerts ───
        ratios = ratios if ratios is not None else self.get_ratios()
        if not ratios.empty:
            for _, row in ratios.iterrows():
                ratio_name = row.get("Ratio", "")
                value = row.get("Value")

                if "Net Margin" in ratio_name and value is not None and value < 0:
                    _nm_msg = f"Negative net margin ({value:.1%}) - company is unprofitable"
                    # 2026-10-31 (review #6, item 4): when material one-time
                    # items make the REPORTED margin read far milder than
                    # reality (SOUN: -8.3% reported vs -104.9% ex-one-time),
                    # the FIRST alert an LLM sees must not understate the
                    # story — state both.
                    try:
                        _pm_nm = (self._get_metrics_series() or [None])[0]
                        _ot_nm = _pm_nm.v("one_time_items_pretax") if _pm_nm else None
                        _rev_nm = _pm_nm.v("revenue") if _pm_nm else None
                        _ani_nm = _pm_nm.v("adjusted_net_income") if _pm_nm else None
                        if (_pm_nm and _ot_nm is not None and _ot_nm != 0
                                and _rev_nm and _ani_nm is not None
                                and abs(_ot_nm) > 0.05 * _rev_nm):
                            _nm_msg = (f"Negative net margin ({value:.1%} reported; "
                                       f"{_ani_nm/_rev_nm:.1%} ex-one-time items) - "
                                       f"company is unprofitable")
                    except Exception:
                        pass
                    alerts.append({
                        "category": "Profitability",
                        "severity": "HIGH",
                        "message": _nm_msg,
                    })
                elif "Net Margin" in ratio_name and value is not None and 0 <= value < 0.05:
                    alerts.append({
                        "category": "Profitability",
                        "severity": "MEDIUM",
                        "message": f"Thin net margin ({value:.1%}) - watch for margin compression",
                    })

        # ─── Growth alerts ───
        growth = growth if growth is not None else self.get_growth_metrics()
        if not growth.empty:
            for _, row in growth.iterrows():
                metric = row.get("Metric", "")
                yoy = row.get("YoY Change (%)")

                if metric == "Revenue" and yoy is not None and yoy < 0:
                    # Issue 5.2: contextualize annual revenue decline with
                    # latest quarterly if it shows growth — prevents an LLM
                    # from concluding the company is shrinking when the most
                    # recent period shows acceleration.
                    _rev_msg = f"Revenue declining YoY ({yoy:.1f}%)"
                    try:
                        _qu = quarterly if quarterly is not None else self.get_quarterly_update()
                        if _qu.get("available") and _qu.get("newer_than_annual"):
                            for _r in _qu.get("flow", []):
                                if _r.get("label") == "Revenue" and _r.get("ytd_yoy") is not None:
                                    if _r["ytd_yoy"] > 0:
                                        _rev_msg += (f" — but latest 10-Q ({_qu.get('period_end', '')}) "
                                                     f"shows +{_r['ytd_yoy']:.1f}% YoY FYTD")
                                    break
                    except Exception:
                        pass
                    alerts.append({
                        "category": "Growth",
                        "severity": "HIGH",
                        "message": _rev_msg,
                    })

                if metric == "Net Income":
                    # 2026-10-30: YoY on a negative base is NM — describe the
                    # level change instead. '-469.3%' (RIG: loss widened
                    # -$512M -> -$2,915M) reads as a percentage drop but is a
                    # loss widening; a swing to profit is improvement, not an
                    # alert. Positive-base drops keep the original message.
                    # _to_float maps None/NaN -> None (numpy is not imported
                    # in this module).
                    _cur_ni = _to_float(row.get("Current"))
                    _prev_ni = _to_float(row.get("Previous"))
                    if (_cur_ni is not None and _prev_ni is not None
                            and _prev_ni < 0 and _cur_ni < _prev_ni):
                        alerts.append({
                            "category": "Growth",
                            "severity": "HIGH",
                            "message": (f"Net loss widened from {_fmt_amt(_prev_ni)} to "
                                        f"{_fmt_amt(_cur_ni)} YoY (percent change n/m "
                                        f"on a negative base)"),
                        })
                    elif (yoy is not None and yoy < -20
                          and (_prev_ni is None or _prev_ni > 0)):
                        alerts.append({
                            "category": "Growth",
                            "severity": "HIGH",
                            "message": f"Net income dropped {yoy:.1f}% YoY",
                        })

        # ─── Solvency alerts ───
        if not ratios.empty:
            for _, row in ratios.iterrows():
                ratio_name = row.get("Ratio", "")
                value = row.get("Value")

                if "Debt to Assets" in ratio_name and value is not None and value > 0.6:
                    alerts.append({
                        "category": "Solvency",
                        "severity": "HIGH",
                        "message": f"High debt-to-assets ratio ({value:.2f}) - rising leverage risk",
                    })

                if "Debt to Equity" in ratio_name and value is not None and value > 2.0:
                    alerts.append({
                        "category": "Solvency",
                        "severity": "MEDIUM",
                        "message": f"Elevated debt-to-equity ({value:.2f})",
                    })

                if "Interest Coverage" in ratio_name and value is not None and value < 0:
                    alerts.append({
                        "category": "Solvency",
                        "severity": "HIGH",
                        "message": (f"Negative interest coverage ({value:.1f}x) "
                                    f"— operating income does not cover interest expense"),
                    })

        # ─── Sector / archetype alerts (review #5, 2026-10-31) ────────
        # Bank/REIT/insurance/utility structural ratios are masked n/m
        # in get_ratios, so the fixed-threshold alerts above can no longer
        # mis-fire; these alerts replace them with what actually matters
        # for the archetype.
        sector = self.sector_profile()
        if sector.get("key"):
            alerts.append({
                "category": "Sector Profile",
                "severity": "INFO",
                "message": (f"{sector['label']} profile (SIC-based): "
                            f"{len(sector['ratio_suppress'])} structural ratios "
                            f"masked n/m — {sector['note']}"),
            })

        try:
            _srs_sec = self._get_metrics_series()
        except Exception:
            _srs_sec = []
        if _srs_sec:
            _pm_sec = _srs_sec[0]
            # Altman Z'' (distressed archetype; supplementary, never a
            # stand-alone verdict — book variant, no market cap).
            _z = _pm_sec.v("altman_z_score")
            _z_mv = _pm_sec.m.get("altman_z_score")
            _zone = ((_z_mv.meta or {}).get("zone")
                     if (_z_mv is not None and _z_mv.meta) else None)
            if _z is not None and _zone == "distress":
                # 2026-10-31 (review #6, item 8): Z'' was designed for
                # leveraged manufacturers; a cash-rich pre-profit issuer
                # (SOUN: $248M cash, $2.7M debt, 2.5y runway) scores in
                # the distress zone without real solvency risk. Downgrade
                # HIGH -> MEDIUM when net cash exceeds one year of
                # free-cash-flow burn — keep HIGH when leverage is real.
                _znd = _pm_sec.v("net_debt")
                _zfcf = _pm_sec.v("free_cash_flow")
                _z_cash_rich = (_znd is not None and _znd < 0
                                and _zfcf is not None and _zfcf < 0
                                and abs(_znd) > abs(_zfcf))
                alerts.append({
                    "category": "Solvency",
                    "severity": "MEDIUM" if _z_cash_rich else "HIGH",
                    "message": (f"Altman Z'' (book variant) {_z:.2f} is in the DISTRESS "
                                f"zone (< {ALTMAN_Z2P_DISTRESS}) — supplementary distress "
                                f"screen, not a stand-alone verdict; verify against peers "
                                f"and cash runway"
                                + (" — downgraded from HIGH: net cash exceeds one "
                                   "year of free-cash-flow burn (Z'' targets leveraged "
                                   "manufacturers; cash-rich pre-profit issuers score "
                                   "low without solvency risk)" if _z_cash_rich else "")),
                })
            elif _z is not None and _zone == "grey":
                alerts.append({
                    "category": "Solvency",
                    "severity": "MEDIUM",
                    "message": (f"Altman Z'' (book variant) {_z:.2f} is in the GREY zone "
                                f"({ALTMAN_Z2P_DISTRESS}-2.6) — supplementary screen; "
                                f"watch leverage and liquidity trends"),
                })
            # Maturity wall (face-data proxy; actual schedules live in the
            # debt footnote, which is NOT machine-extractable here).
            _sts = _pm_sec.v("short_term_debt_share")
            _due = _pm_sec.v("debt_due_within_one_year")
            _ndebt = _pm_sec.v("net_debt_to_ebitda")
            if _sts is not None and _sts > 0.30 and _due is not None:
                _wall_sev = "HIGH" if (_zone in ("distress", "grey")
                                        or (_ndebt is not None and _ndebt > 3)) else "MEDIUM"
                alerts.append({
                    "category": "Solvency",
                    "severity": _wall_sev,
                    "message": (f"Debt maturity wall: {_sts:.0%} of total debt "
                                f"({_fmt_amt(_due)}) is due within one year — check the "
                                f"debt footnote for the full maturity schedule, "
                                f"refinancing terms and covenant headroom (face data "
                                f"cannot see covenants)"),
                })
            # Covenant narrative flag — leverage high enough that covenant
            # compliance is the binding risk; covenants are not XBRL-tagged.
            if (_ndebt is not None and _ndebt > 3 and not sector.get("key")):
                alerts.append({
                    "category": "Solvency",
                    "severity": "INFO",
                    "message": (f"Net debt/EBITDA {_ndebt:.1f}x — verify debt covenant "
                                f"headroom and maintenance-test definitions in the debt "
                                f"note (credit-agreement covenants are not "
                                f"machine-extractable from face data)"),
                })
        # VIE narrative flag — foreign private issuers (20-F/40-F) may use
        # a VIE (variable interest entity) structure whose contractual
        # control rights and enforcement risk are disclosed in the 20-F
        # Item 3/operating-and-financial-review text, not the face data.
        try:
            if self.is_foreign_private_issuer():
                alerts.append({
                    "category": "Governance",
                    "severity": "INFO",
                    "message": ("Foreign private issuer (20-F/40-F): if operations run "
                                "through a VIE (variable interest entity) structure, "
                                "consolidation rests on CONTRACTUAL control rights, not "
                                "equity ownership — check the VIE section of the 20-F "
                                "and any PRC enforcement risk disclosure (not "
                                "machine-extractable from the face statements)"),
                })
        except Exception:
            pass

        # ─── Tax quality alerts ───
        series = self._get_metrics_series()
        if series:
            pm = series[0]
            # ── One-time items alert (fix #1, 2026-10-30: SYMMETRIC) ──
            # A material one-time impact in EITHER direction distorts
            # every headline profitability metric: charges (impairment,
            # restructuring) depress them; one-time GAINS (earnout /
            # contingent-consideration reversals, debt-extinguishment
            # gains) INFLATE them (SOUN FY2025: a $163M earnout-reversal
            # gain, 97% of revenue, inside operating expenses).
            _imp_a = pm.v("impairment_charges")
            _rev_a = pm.v("revenue")
            _net_a = pm.v("one_time_items_pretax")
            _material_a = (
                _rev_a is not None and _rev_a > 0 and (
                    (_imp_a is not None
                     and _imp_a > IMPAIRMENT_MATERIALITY_REV_RATIO * _rev_a)
                    or (_net_a is not None and _net_a != 0
                        and abs(_net_a) > IMPAIRMENT_MATERIALITY_REV_RATIO * _rev_a)))
            if _material_a:
                if (_net_a or 0) > 0:
                    alerts.append({
                        "category": "One-Time Items",
                        "severity": "HIGH",
                        "message": (f"Net one-time GAINS of {_fmt_amt(_net_a)} "
                                    f"({_net_a/_rev_a:.0%} of revenue — earnout/"
                                    f"contingent-consideration and/or debt-"
                                    f"extinguishment items) INFLATE reported "
                                    f"operating income, EBITDA, margins, ROIC and "
                                    f"interest coverage. See 'One-Time Items & "
                                    f"Adjusted View' for ex-one-time figures."),
                    })
                elif (_imp_a is not None
                        and _imp_a > IMPAIRMENT_MATERIALITY_REV_RATIO * _rev_a):
                    # Original 2026-10-30 impairment alert — unchanged so
                    # RIG-style charge-side issuers render identically.
                    alerts.append({
                        "category": "One-Time Items",
                        "severity": "HIGH",
                        "message": (f"Impairment charges of {_fmt_amt(_imp_a)} "
                                    f"({_imp_a/_rev_a:.0%} of revenue) — one-time, "
                                    f"non-cash; reported operating income, EBITDA, "
                                    f"margins, ROIC and interest coverage are depressed "
                                    f"by it. See 'One-Time Items & Adjusted View' for "
                                    f"ex-impairment figures."),
                    })
                else:
                    alerts.append({
                        "category": "One-Time Items",
                        "severity": "HIGH",
                        "message": (f"Net one-time charges of {_fmt_amt(-_net_a)} "
                                    f"({-_net_a/_rev_a:.0%} of revenue — restructuring/"
                                    f"earnout items) depress reported operating income, "
                                    f"EBITDA, margins, ROIC and interest coverage. "
                                    f"See 'One-Time Items & Adjusted View' for "
                                    f"ex-one-time figures."),
                    })
            # 2026-10-30: interest_coverage is suppressed (n/m) in loss years
            # — the 'op income does not cover interest' signal moves here so
            # it is not lost (RIG: -$2.34B op income vs $595M interest).
            _oi_a = pm.v("operating_income")
            _ie_a = pm.v("interest_expense")
            if (pm.v("interest_coverage") is None and _oi_a is not None
                    and _oi_a < 0 and _ie_a is not None and _ie_a > 0):
                alerts.append({
                    "category": "Solvency",
                    "severity": "HIGH",
                    "message": (f"Operating income ({_fmt_amt(_oi_a)}) does not cover "
                                f"interest expense ({_fmt_amt(_ie_a)}) — coverage n/m "
                                f"in a loss year; see 'One-Time Items & Adjusted View' "
                                f"when impairment-driven"),
                })
            # ETR anomaly (normalized_net_income exists when ETR deviates > 5pp)
            norm_ni = pm.v("normalized_net_income")
            if norm_ni is not None:
                meta = (pm.m.get("normalized_net_income") or {}).meta or {}
                actual_etr = meta.get("actual_etr", 0)
                median_etr = meta.get("median_etr", 0)
                alerts.append({
                    "category": "Tax Quality",
                    "severity": "MEDIUM",
                    "message": (f"ETR anomaly: {actual_etr*100:.1f}% vs median "
                                f"{median_etr*100:.1f}% — normalized NI "
                                f"${norm_ni/1e9:.1f}B, growth metrics may be distorted"),
                })
            # 2026-10-31 (review #7, point 4): the ETR anomaly used to vanish
            # entirely at issuers whose pretax base contains material one-time
            # items — the MEDIUM alert above is gated on normalized_net_income,
            # which the one-time suppression nulls. The ETR is still a real
            # (if distorted) data point: surface a LOW alert that discloses
            # the anomaly WITHOUT normalizing, and point the reader at the
            # ex-one-time rows that already carry the honest figures.
            _etr_sup = pm.m.get("etr_normalization_suppressed")
            if _etr_sup is not None and _etr_sup.value is not None:
                _m = _etr_sup.meta or {}
                _a, _med = _m.get("actual_etr"), _m.get("median_etr")
                if _a is not None and _med is not None:
                    alerts.append({
                        "category": "Tax Quality",
                        "severity": "LOW",
                        "message": (f"ETR anomaly: {_a*100:.1f}% vs median "
                                    f"{_med*100:.1f}% — not normalized: the "
                                    f"pretax base contains material one-time "
                                    f"items, so the tax-rate distortion is "
                                    f"already covered by 'One-Time Items & "
                                    f"Adjusted View'"),
                    })
            # Cash tax anomaly
            cash_conv = pm.v("cash_tax_conversion")
            if cash_conv is not None and (cash_conv > 1.5 or cash_conv < 0.5):
                tax = pm.v("income_tax_expense")
                cash = pm.v("cash_paid_for_taxes")
                excess = (cash - tax) if (cash and tax) else None
                msg = (f"Cash tax conversion {cash_conv*100:.0f}% — cash taxes "
                      f"${cash/1e9:.1f}B vs provision ${tax/1e9:.1f}B")
                if excess and excess > 0:
                    msg += f" (excess ${excess/1e9:.1f}B depresses OCF/FCF)"
                alerts.append({
                    "category": "Tax Quality",
                    "severity": "MEDIUM",
                    "message": msg,
                })
            # Prior-period ETR anomaly (affects current growth comparison)
            if len(series) > 1:
                prior_norm = series[1].v("normalized_net_income")
                if prior_norm is not None and norm_ni is None:
                    raw_ni = pm.v("net_income")
                    raw_prior_ni = series[1].v("net_income")
                    if raw_ni and raw_prior_ni:
                        raw_growth = (raw_ni / raw_prior_ni - 1) * 100
                        norm_growth = (raw_ni / prior_norm - 1) * 100
                        alerts.append({
                            "category": "Tax Quality",
                            "severity": "HIGH",
                            "message": (f"Prior-year ETR anomaly inflates growth: "
                                        f"reported NI growth {raw_growth:+.1f}% vs "
                                        f"normalized {norm_growth:+.1f}% "
                                        f"({raw_growth - norm_growth:+.1f}pp distortion)"),
                        })

        # ─── Insider selling alert (normalized by market cap) ───
        # Raw share counts are meaningless without scale: $460M of selling
        # against a $5T market cap is 0.01% — noise, not a signal. We
        # normalize by total shares outstanding when available and only
        # flag when the net selling exceeds 0.1% of shares outstanding.
        insider_summary = insider_summary if insider_summary is not None else self.get_insider_summary()
        if insider_summary["total_filings"] > 0:
            net_shares = insider_summary.get("net_shares_traded", 0)
            net_value = insider_summary.get("net_value_traded", 0) or 0
            primary_activity = insider_summary.get("primary_activity", "")

            # Issue 4 fix: prefer cover-page shares outstanding
            shares_out = self._get_cover_page_shares()
            if not shares_out:
                info = self.get_company_info()
                shares_out = info.get("shares_outstanding")
            if not shares_out:
                _alert_series = self._get_metrics_series()
                if _alert_series:
                    shares_out = _alert_series[0].v("diluted_shares")
            pct_of_shares = abs(net_shares) / shares_out if shares_out and shares_out > 0 else None

            # "Net Selling (immaterial)" is the symmetric-floor label
            # (net sale below the materiality floor) — still net selling,
            # so the (LOW, likely-noise) alert below still applies.
            if primary_activity.startswith("Net Selling") and net_shares < -100000:
                if pct_of_shares is not None and pct_of_shares >= 0.001:
                    sev = "HIGH" if pct_of_shares >= 0.005 else "MEDIUM"
                    alerts.append({
                        "category": "Insider Activity",
                        "severity": sev,
                        "message": (f"Insider selling: net {net_shares:,.0f} shares "
                                    f"({pct_of_shares:.2%} of shares outstanding) across "
                                    f"{insider_summary['total_filings']} filings"),
                    })
                elif pct_of_shares is not None and pct_of_shares < 0.001:
                    alerts.append({
                        "category": "Insider Activity",
                        "severity": "LOW",
                        "message": (f"Minor insider selling: net {net_shares:,.0f} shares "
                                    f"({pct_of_shares:.3%} of shares outstanding) — "
                                    f"below 0.1% threshold, likely noise"),
                    })
            elif primary_activity == "Net Buying" and net_shares > 50000:
                alerts.append({
                    "category": "Insider Activity",
                    "severity": "LOW",
                    "message": f"Insider buying detected: net {net_shares:,.0f} shares acquired",
                })

            if insider_summary.get("has_10b5_1_plans"):
                alerts.append({
                    "category": "Insider Activity",
                    "severity": "LOW",
                    "message": "10b5-1 trading plans detected - some sales may be pre-scheduled",
                })

        # ─── Institutional alerts (coverage-gated) ───
        # 13F filings are quarterly with a 45-day lag; on Oct 26, the Q3
        # deadline (Nov 14) hasn't passed, so only early filers are in.
        # A 'CLOSED' position likely means the manager hasn't filed yet,
        # not that they exited. We gate on the number of managers found.
        try:
            flow = inst_flow if inst_flow is not None else self.get_institutional_buyers_sellers(quarters=2, limit=100)
            if not flow.empty and "action" in flow.columns:
                # Phase 2 step 6: the SAME canonical signal every gate
                # reads — anchor-period CIK count, universe-relative gate
                # (was a private flow-frame count vs a hardcoded 20).
                _sig13 = self.get_institutional_signal()
                latest_mgrs = _sig13.get("managers_found", 0)

                closed_count = (flow["action"] == "CLOSED").sum()
                new_count = (flow["action"] == "NEW").sum()

                if not _sig13.get("eligible"):
                    alerts.append({
                        "category": "Institutional",
                        "severity": "LOW",
                        "message": (f"13F coverage incomplete: only {latest_mgrs} managers "
                                    f"anchored for the latest reliable period — 'CLOSED' positions "
                                    f"may reflect not-yet-filed managers or sample composition, "
                                    f"not actual exits"),
                    })
                else:
                    if closed_count > 5:
                        alerts.append({
                            "category": "Institutional",
                            "severity": "MEDIUM",
                            "message": f"Major institutional exits: {closed_count} positions closed",
                        })

                    if new_count > 10:
                        alerts.append({
                            "category": "Institutional",
                            "severity": "LOW",
                            "message": f"Strong institutional interest: {new_count} new positions opened",
                    })
        except Exception:
            pass

        # ─── Dilution alert (fix #7, 2026-10-30) ───
        # GAAP excludes ALL potentially issuable instruments from diluted
        # EPS for loss-makers; surface the aggregate so it cannot read as
        # clean. Threshold 10% of the share base.
        try:
            _dil = self.get_potential_dilution()
            _pct = _dil.get("pct") if _dil else None
            if _pct is not None and _pct >= 10.0:
                alerts.append({
                    "category": "Dilution",
                    "severity": "HIGH" if _pct >= 25.0 else "MEDIUM",
                    "message": (f"Potential dilution of {_pct:.1f}% of shares "
                                f"({_dil['total_shares']/1e6:.1f}M potentially "
                                f"issuable shares excluded from diluted EPS as "
                                f"anti-dilutive — see 'Potential Dilution')"),
                })
        except Exception as e:
            logger.debug("dilution alert failed: %s", e)

        # ─── Going-concern narrative alert (fix #10 phase-1) ───
        # Only CURRENT-level doubt alerts; conditional risk-factor
        # boilerplate never does. Alleviated doubt stays MEDIUM.
        try:
            _nf = self.get_narrative_flags()
            _gc = _nf.get("going_concern") if _nf else None
            if _gc and _gc.get("doubt_level") == "current":
                _sev = "MEDIUM" if _gc.get("alleviated") else "HIGH"
                _mit = (" — mitigated by management's plan"
                        if _gc.get("alleviated") else "")
                alerts.append({
                    "category": "Going Concern",
                    "severity": _sev,
                    "message": (f"Latest {_gc['form']} (filed {_gc['filed']}) "
                                f"discloses CURRENT going-concern doubt "
                                f"({_gc['substantial_doubt_hits']} 'substantial "
                                f"doubt' mentions{_mit})"),
                })
        except Exception as e:
            logger.debug("going-concern alert failed: %s", e)

        return alerts
