"""
fin_insider.py
==============
Phase 2: the Form 4 insider fetch/frame/summary methods, extracted as a mixin.
Pure relocation — behavior/output unchanged. Methods run on the
analyzer instance; shared helpers are imported from the analyzer module.
SEC pacing is left to edgartools' own throttled client. Imported by
stock_financial_analyzer after its module-level helpers are defined.
"""

from __future__ import annotations

import logging
from datetime import date, datetime
from typing import List, Optional

import pandas as pd

from .stock_financial_analyzer import (
    cached_method, _safe_get, _parallel_ordered, in_phase,
    _company_filings, INSIDER_LOOKBACK_DAYS, INSIDER_TX_LIMIT,
)
from .fin_signals import (
    insider_signal as _insider_signal_fn,
    summary_consistency_check as _summary_consistency_check,
    dedupe_cross_owner, deduplicate_insider, filter_wrong_issuer,
    normalize_insider_dataframe, parse_tx_code,
    tag_exercise_sell_pairs, tag_grant_sell_pairs,
)

logger = logging.getLogger(__name__)


class InsiderMixin:
    @cached_method(copy_on_hit=True)
    def get_insider_transactions(self, limit: Optional[int] = None) -> pd.DataFrame:
        """
        Fetch insider transaction filings (Form 4) and parse into a DataFrame.

        Parameters
        ----------
        limit : int
            Maximum number of filings to retrieve
            (default: INSIDER_TX_LIMIT).

        Returns
        -------
        DataFrame with columns from edgartools to_dataframe() plus:
            filing_date, filing_url, is_10b5_1, net_shares
        """
        limit = limit or INSIDER_TX_LIMIT

        all_dfs: List[pd.DataFrame] = []

        try:
            filings = _company_filings(self._company, "4", min_count=limit)
            filing_list = list(filings[:limit])

            # Date window (2026-11-10): skip old filings BEFORE spending a
            # download on them. The cap above still bounds high-volume
            # filers; this trims low-volume ones to what the report renders.
            _cutoff = (datetime.now()
                       - pd.Timedelta(days=INSIDER_LOOKBACK_DAYS)).date()
            _kept = []
            for _f in filing_list:
                try:
                    _fd = _safe_get(_f, "filing_date", None)
                    if isinstance(_fd, str):
                        _fd = date.fromisoformat(_fd[:10])
                    elif isinstance(_fd, datetime):
                        _fd = _fd.date()
                    if _fd is None or _fd >= _cutoff:
                        _kept.append(_f)
                except Exception:
                    _kept.append(_f)   # fail-open: never drop on a parse error
            filing_list = _kept

            # Fix (UBER false positive, 2026-10-29): Company.get_filings
            # returns every filing FILED UNDER this company's CIK - which
            # includes Form 4s the company itself files as a >10%
            # beneficial owner of OTHER issuers (UBER files Form 4s on
            # its Aurora Innovation / Lime stakes; those sales are NOT
            # UBER insiders selling UBER shares). Keep only filings whose
            # subject issuer IS the analyzed company. A 10% owner OF the
            # analyzed company remains a legitimate insider and is kept.
            try:
                _company_cik = int(str(getattr(self._company, "cik", "")).strip())
            except (TypeError, ValueError):
                _company_cik = None

            @in_phase("form4_filing")
            def _process_filing(filing):
                """Parse one Form 4 into a flat transaction frame.

                Runs inside the fetch pool, so it must never raise.
                Returns ``(frame_or_None, dropped_as_foreign_issuer)``.
                """
                try:
                    # Paced by edgartools' own throttled client (9 req/s);
                    # charging this bucket too capped the pool at ~4
                    # filings/s without reducing aggregate SEC traffic.
                    form4 = filing.obj()
                    if form4 is None:
                        return None, False

                    _issuer = getattr(form4, "issuer", None)
                    _issuer_name = getattr(_issuer, "name", None)
                    try:
                        _issuer_cik = int(str(getattr(_issuer, "cik", "")).strip())
                    except (TypeError, ValueError):
                        _issuer_cik = None
                    # Fail-open ONLY when the issuer block is genuinely
                    # absent (rare); a filing positively identifying a
                    # DIFFERENT issuer is always dropped.
                    if (_company_cik is not None and _issuer_cik is not None
                            and _issuer_cik != _company_cik):
                        return None, True

                    insider_name = _safe_get(form4, "insider_name", "N/A")
                    position = _safe_get(form4, "position", "N/A")
                    is_10b5_1 = _safe_get(form4, "aff10b5_one", False)
                    filing_date = _safe_get(filing, "filing_date", None)
                    filing_url = _safe_get(
                        filing, "filing_url",
                        _safe_get(filing, "primary_document_url", "N/A")
                    )

                    # Primary: use to_dataframe() for structured transaction data
                    try:
                        tx_df = form4.to_dataframe()
                        if tx_df is not None and not tx_df.empty:
                            tx_df = tx_df.copy()
                            tx_df["filing_date"] = filing_date
                            tx_df["filing_url"] = filing_url
                            tx_df["is_10b5_1"] = is_10b5_1
                            tx_df["issuer"] = _issuer_name
                            tx_df["issuer_cik"] = _issuer_cik

                            if "Shares" in tx_df.columns:
                                # Classify from the true EDGAR transaction-code
                                # column when present; the "Transaction Type"
                                # text (Derivative_Purchase, Derivative_Sale,
                                # Tax, Exercise, ...) is only a fallback and is
                                # parsed so compensation rows are NEVER read
                                # as open-market buys/sells.
                                code_src = ("Code" if "Code" in tx_df.columns
                                            else "Transaction Type"
                                            if "Transaction Type" in tx_df.columns
                                            else None)
                                if code_src:
                                    tx_df["tx_code"] = tx_df[code_src].map(parse_tx_code)
                                # Net shares is signed ONLY for open-market
                                # P/S rows; every other code (A/M/F/G/C/D)
                                # carries NaN so compensation rows can never
                                # mix into a buy/sell net.
                                if "tx_code" in tx_df.columns:
                                    tx_df["net_shares"] = tx_df.apply(
                                        lambda r: (-r["Shares"]
                                                   if r.get("tx_code") == "S"
                                                   else r["Shares"]
                                                   if r.get("tx_code") == "P"
                                                   else float("nan")), axis=1)

                            return tx_df, False
                    except Exception:
                        pass

                    # Fallback: use market_trades DataFrame
                    try:
                        mt_df = form4.market_trades
                        if mt_df is not None and not mt_df.empty:
                            mt_df = mt_df.copy()
                            mt_df["filing_date"] = filing_date
                            mt_df["filing_url"] = filing_url
                            mt_df["is_10b5_1"] = is_10b5_1
                            mt_df["issuer"] = _issuer_name
                            mt_df["issuer_cik"] = _issuer_cik
                            if "Insider" not in mt_df.columns:
                                mt_df["Insider"] = insider_name
                            if "Position" not in mt_df.columns:
                                mt_df["Position"] = position

                            if "AcquiredDisposed" in mt_df.columns and "Shares" in mt_df.columns:
                                mt_df["net_shares"] = mt_df.apply(
                                    lambda r: -r["Shares"]
                                    if r.get("AcquiredDisposed") == "D"
                                    else r["Shares"], axis=1
                                )

                            return mt_df, False
                    except Exception:
                        pass

                except Exception as e:
                    logger.debug("Error parsing filing: %s", e)
                return None, False

            # Form 4 downloads are independent, so the walk runs in a
            # bounded pool (SFA_FETCH_WORKERS, default 4) paced by
            # edgartools' own SEC client. Results are consumed in filing
            # order; the frame is date-sorted below either way.
            _excluded_foreign = 0
            for _tx, _dropped in _parallel_ordered(_process_filing, filing_list):
                if _dropped:
                    _excluded_foreign += 1
                if _tx is not None:
                    all_dfs.append(_tx)

            # Transparency counter consumed by get_insider_summary ->
            # the report's insider section footnote.
            self._form4_foreign_issuer_excluded = _excluded_foreign

        except Exception as e:
            logger.warning("Could not retrieve insider filings: %s", e)

        if all_dfs:
            df = pd.concat(all_dfs, ignore_index=True)
        else:
            df = pd.DataFrame()

        if not df.empty and "filing_date" in df.columns:
            df = df.sort_values("filing_date", ascending=False).reset_index(drop=True)

        return df

    @cached_method(copy_on_hit=True)
    def get_insider_frame(self, limit: Optional[int] = None) -> pd.DataFrame:
        """
        THE single normalized insider-transactions frame.

        Every insider view (summary, quarterly breakdown, top
        transactions, 90-day table, typed-report signal) derives from
        this one frame so the views can never disagree. Pipeline:
        get_insider_transactions (filings whose subject issuer is a
        DIFFERENT company are skipped at fetch time) ->
        normalize_insider_dataframe -> deduplicate_insider (distinct
        same-day sales kept, true Form 4/A duplicates collapsed) ->
        filter_wrong_issuer (belt-and-braces issuer re-check) ->
        tag_exercise_sell_pairs.
        """
        limit = limit or INSIDER_TX_LIMIT
        raw = self.get_insider_transactions(limit=limit)
        frame = normalize_insider_dataframe(raw)
        frame = deduplicate_insider(frame)
        # Belt-and-braces: the fetch layer already dropped foreign-issuer
        # Form 4s; this pure re-check keeps the frame clean even if a raw
        # frame is ever injected directly (it is also the unit-tested
        # path - see test_filter_wrong_issuer_* in test_fin_signals).
        frame, _ = filter_wrong_issuer(
            frame, getattr(self._company, "cik", None))
        frame = tag_exercise_sell_pairs(frame)
        # 2026-10-31 (review #6, item 10): same-day grant + open-market
        # sell pattern flag — rows are never excluded from the signal,
        # only labeled (see tag_grant_sell_pairs in fin_signals).
        frame = tag_grant_sell_pairs(frame)
        # Cross-owner duplicates (2026-10-30 review fix, P2): the same
        # purchase reported by a beneficial owner AND controlled entities
        # (RIG: Mohn vs Perestroika - identical shares/date/price rows)
        # collapses to ONE economic transaction so every view (summary,
        # quarterly, top-tx, 90-day) counts it once. Diagnostics are kept
        # for the report footnote.
        frame, _xdiag = dedupe_cross_owner(frame)
        self._last_cross_owner_duplicates = _xdiag
        out = frame.copy()
        # Marks the canonical frame so fin_signals.insider_signal does not
        # re-run normalize/dedup/tag (which also wiped the pair flags).
        out.attrs["sfa_insider_normalized"] = True
        return out

    def get_insider_summary(self) -> dict:
        """
        Return a summary of insider transaction activity.

        Consumed by the typed-report Form 4 signal
        (``fin_signals.insider_signal``). Kept for shape compatibility.

        Counts are based on parsed Form 4 transaction codes: only
        open-market P (purchase) and S (sale) rows feed net_shares /
        net_value / primary_activity. Grants (A), option exercises (M),
        tax withholding (F), gifts (G) and other non-open-market codes
        are reported separately under ``non_discretionary_events``.
        10b5-1 sales are excluded from the directional read and reported
        separately (``sales_10b5_1_count`` / ``shares_sold_10b5_1`` /
        ``value_sold_10b5_1``). ``sales_pct_of_holdings`` is the
        share-weighted mean of sold/(sold+remaining) where the
        post-transaction share count is reported. All values derive from
        ``get_insider_frame()`` — the same frame as every other view.
        """
        df = self.get_insider_transactions()
        frame = self.get_insider_frame()

        empty = {
            "total_filings": 0,
            "net_shares_traded": 0,
            "net_value_traded": 0,
            "total_purchases": 0,
            "total_sales": 0,
            "total_shares_purchased": 0,
            "total_shares_sold": 0,
            "unique_insiders": 0,
            "primary_activity": "No data",
            "avg_remaining_shares": None,
            "has_10b5_1_plans": False,
            "recent_activity": [],
            "signal": "INSUFFICIENT_DATA",
            "signal_basis": "discretionary_only",
            "compensation_events": {},
            "non_discretionary_events": {},
            "sales_10b5_1_count": 0,
            "shares_sold_10b5_1": 0,
            "value_sold_10b5_1": 0,
            "mechanical_exercise_sell": {"count": 0, "shares": 0.0, "value_usd": 0.0},
            "grant_sell_pairs": {"count": 0, "shares": 0.0, "value_usd": 0.0,
                                 "owners": 0},
            "sales_pct_of_holdings": None,
            "quarterly_open_market": [],
            "quarterly_consistent": True,
            "eligible": False,
            "reason": "no insider transactions",
            "materiality_note": None,
            "trailing_4q": None,
            "scope": "trailing_8q",
            "ttm_window": None,
            "full_window": {},
            "latest_discretionary_date": None,
            "suppression_reason": None,
            "foreign_issuer_filings_excluded": 0,
            "owner_buckets": {},
            "cross_owner_duplicates": [],
        }
        if df.empty:
            # Every fetched Form 4 may have been a foreign-issuer filing
            # (NVO: its only EDGAR Form 4s are 2010-era filings where Novo
            # was 10% owner of Aradigm/ZymoGenetics) - keep the exclusion
            # count so the report footnote stays truthful.
            empty["foreign_issuer_filings_excluded"] = getattr(
                self, "_form4_foreign_issuer_excluded", 0)
            return empty

        # Issue 7: pass shares outstanding for materiality floor check
        _shares_out_for_signal = self._get_cover_page_shares()
        if not _shares_out_for_signal:
            try:
                _ci = self.get_company_info()
                _shares_out_for_signal = _ci.get("shares_outstanding")
            except Exception:
                pass
        if not _shares_out_for_signal and hasattr(self, '_series') and self._series:
            try:
                _shares_out_for_signal = self._series[0].v("diluted_shares")
            except Exception:
                pass
        sig = _insider_signal_fn(frame, shares_outstanding=_shares_out_for_signal)

        # Item 2 (CHK11): the summary's totals are cross-checked against the
        # canonical (normalized, deduplicated) transaction list — a summary
        # that disagrees with its own detail is flagged, never shipped.
        # Phase 3: the headline is TTM-scoped, but CHK11 recomputes from the
        # FULL canonical frame, so reconcile the full_window context (full
        # vs full). The TTM headline reconciles with its own TTM quarterly
        # by construction (quarterly_consistent).
        try:
            _canon = frame
            summary_consistency = _summary_consistency_check(
                sig.get("full_window") or {}, _canon)
        except Exception as _sce:
            logger.debug("CHK11 summary consistency skipped: %s", _sce)
            summary_consistency = {"consistent": None, "mismatches": {},
                                   "expected": None}

        remaining_col = "Remaining Shares" if "Remaining Shares" in df.columns else "remaining_shares"
        insider_col = "Insider" if "Insider" in df.columns else "owner_name"
        activity_map = {"BULLISH": "Net Buying", "BULLISH (immaterial)": "Net Buying (immaterial)",
                        "BEARISH": "Net Selling",
                        "BEARISH (immaterial)": "Net Selling (immaterial)",
                        "NEUTRAL": "Neutral", "INSUFFICIENT_DATA": "Insufficient data",
                        "NO_DISCRETIONARY_ACTIVITY": "No discretionary activity"}

        return {
            "total_filings": len(df),
            "net_shares_traded": sig["net_open_market_shares"],
            "net_value_traded": sig["net_open_market_value_usd"],
            "total_purchases": sum(q["purchases"] for q in sig["quarterly_open_market"]),
            "total_sales": sum(q["sales"] for q in sig["quarterly_open_market"]),
            "total_shares_purchased": sig["shares_purchased"],
            "total_shares_sold": sig["shares_sold"],
            "unique_insiders": df[insider_col].nunique() if insider_col in df.columns else 0,
            "primary_activity": activity_map.get(sig["signal"], "Neutral"),
            "avg_remaining_shares": (frame["shares_remaining"].mean()
                                      if "shares_remaining" in frame.columns
                                      and not frame.empty else None),
            "has_10b5_1_plans": bool(df["is_10b5_1"].any()) if "is_10b5_1" in df.columns else False,
            "recent_activity": df.head(5).to_dict("records") if "filing_date" in df.columns else [],
            "signal": sig["signal"],
            "signal_basis": sig["signal_basis"],
            "sign_consistent": sig["sign_consistent"],
            "compensation_events": sig["compensation_events"],
            "non_discretionary_events": sig["non_discretionary_events"],
            "sales_10b5_1_count": sig["sales_10b5_1_count"],
            "shares_sold_10b5_1": sig["shares_sold_10b5_1"],
            "value_sold_10b5_1": sig["value_sold_10b5_1_usd"],
            "mechanical_exercise_sell": sig.get("mechanical_exercise_sell",
                                                {"count": 0, "shares": 0.0, "value_usd": 0.0}),
            "grant_sell_pairs": sig.get("grant_sell_pairs",
                                        {"count": 0, "shares": 0.0, "value_usd": 0.0,
                                         "owners": 0}),
            "sales_pct_of_holdings": sig["sales_pct_of_holdings"],
            "quarterly_open_market": sig["quarterly_open_market"],
            "quarterly_consistent": sig["quarterly_consistent"],
            "eligible": sig["eligible"],
            "reason": sig["reason"],
            "excluded_10b5_1_count": sig["excluded_10b5_1_count"],
            "materiality_note": sig.get("materiality_note"),
            "trailing_4q": sig.get("trailing_4q"),
            "scope": sig.get("scope", "trailing_8q"),
            "ttm_window": sig.get("ttm_window"),
            "full_window": sig.get("full_window", {}),
            "latest_discretionary_date": sig.get("latest_discretionary_date"),
            "suppression_reason": sig.get("suppression_reason"),
            "foreign_issuer_filings_excluded": getattr(
                self, "_form4_foreign_issuer_excluded", 0),
            "owner_buckets": sig.get("owner_buckets", {}),
            "cross_owner_duplicates": (
                sig.get("cross_owner_duplicates")
                or getattr(self, "_last_cross_owner_duplicates", [])),
            "summary_consistency": summary_consistency,
        }

    def get_recent_insider_activity(self, days: int = 90) -> pd.DataFrame:
        """
        Return insider transactions filed within the last N days.

        Derived from the SAME normalized frame as every other insider
        view (get_insider_frame); rows carry tx_code/tx_category so
        compensation rows (grants, exercises, tax withholding, gifts)
        are labeled, never mixed into the open-market signal.

        Parameters
        ----------
        days : int
            Number of days to look back (default 90).
        """
        frame = self.get_insider_frame()

        if frame.empty or "filing_date" not in frame.columns:
            return frame

        cutoff = pd.Timestamp.now() - pd.Timedelta(days=days)
        recent = frame[frame["filing_date"] >= cutoff]
        return recent.sort_values("filing_date", ascending=False).reset_index(drop=True)
