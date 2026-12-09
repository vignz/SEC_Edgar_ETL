"""
fin_institutional.py
====================
Phase 2 (2026-11-23): the stock-centric 13F reverse-lookup methods, extracted
from StockFinancialAnalyzer into a mixin (pure relocation — behavior and
output unchanged). The analyzer inherits InstitutionalMixin; the methods
still run on the same instance and share the analyzer's cache singleton
(referenced via the module so monkeypatching binds). SEC pacing is left to
edgartools' own throttled client; this module no longer charges the local
token bucket for edgartools-issued requests.

Imported by stock_financial_analyzer AFTER its module-level helpers are
defined (the mixin pulls those helpers from the partially-loaded analyzer
module — see the import site there).
"""

from __future__ import annotations

import logging
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Optional

import pandas as pd
import edgar

from . import stock_financial_analyzer as _sfa
from .stock_financial_analyzer import (
    cached_method, _safe_get, _as_date, _retry, _parallel_ordered,
    in_phase, _fetch_record, _issuer_tokens, _issuer_name_matches,
    _release_13f_parse_working_set, _13f_target_quarters,
    _MISS, _NEGATIVE_CACHE_TTL,
    _13F_QUARTERS, _13F_QUARTER_LIMIT, _13F_FILING_WINDOW_DAYS, _13F_MAX_QUARTERS,
)
from .fin_metrics import _to_float
from .fin_signals import (
    institutional_signal as _institutional_signal_fn,
    reliable_13f_periods,
)

logger = logging.getLogger(__name__)


def _direct_filing_from_result(result: Any) -> Optional[Any]:
    """Build the Filing from an EFTS search result's own metadata.

    An accession number carries no CIK, so ``EFTSResult.get_filing()`` resolves
    it through a second EFTS query and — when that query returns an HTTP 200
    error body (not-indexed/rejected accession) — falls back to the quarterly
    filing index: 4.1 MB gzipped / ~41 MB parsed per quarter probed
    (edgar/_filings.py:2716-2722). The search result already carries the same
    four fields ``_filing_from_efts`` uses on a successful lookup
    (cik/company/form/filing_date, edgar/_filings.py:2742-2750), so build the
    identical Filing directly and skip the lookup entirely.

    Returns None when the object is not an ``EFTSResult`` (e.g. a test double)
    or lacks a required field, so the caller keeps the old
    ``result.get_filing()`` behaviour unchanged.

    ``related_entities`` is deliberately omitted: it is only consumed by
    ``Filing.related_filings()``, which ``ThirteenF`` calls only when
    ``use_latest_period_of_report=True``. This analyzer uses the default
    (False) and reads holdings only, so the output is unchanged.
    """
    try:
        from edgar.search.efts import EFTSResult
    except Exception:                       # pragma: no cover - import path drift
        return None
    if not isinstance(result, EFTSResult):
        return None

    cik = getattr(result, "cik", None)
    accession = (getattr(result, "accession_number", None)
                 or getattr(result, "accession_no", None))
    form = getattr(result, "form", None)
    filed = getattr(result, "filed", None)
    if filed is None:
        filed = getattr(result, "filing_date", None)
    company = getattr(result, "company", None) or ""
    if not (cik and accession and form and filed):
        return None
    if hasattr(filed, "isoformat"):
        try:
            filed = filed.isoformat()
        except Exception:
            pass
    try:
        return edgar.Filing(
            cik=int(str(cik).strip()),
            company=str(company),
            form=str(form),
            filing_date=str(filed),
            accession_no=str(accession),
        )
    except (TypeError, ValueError):
        return None


class InstitutionalMixin:
    # ═══════════════════════════════════════════════════════════════════
    # Stock-Centric Institutional Holders (reverse 13F lookup)
    # ═══════════════════════════════════════════════════════════════════

    @cached_method(cache_when=lambda r: isinstance(r, pd.DataFrame) and not r.empty,
                   negative_ttl=_NEGATIVE_CACHE_TTL, copy_on_hit=True)
    def _fetch_13f_quarter(self, period_end: str, limit: int) -> pd.DataFrame:
        """One quarter of the 13F reverse lookup (Phase 1, 2026-11-22).

        A single EFTS search scoped to the quarter's filing window
        (``period_end`` → ``period_end + _13F_FILING_WINDOW_DAYS``), so
        every hit belongs to the quarter being censused — unlike the old
        3-year relevance grab whose 100 hits spread over ~12 quarters.
        EFTS serves 100 hits per page; when the quarter has more, paginate
        (``fetch_more``) up to ``limit`` UNIQUE manager-quarter filings.

        Selection before download (RAM/latency bound):
          - drop hits whose EFTS ``period`` is a different quarter (a late
            filing for an older period inside the window);
          - de-duplicate by accession, then by (manager CIK, period)
            preferring the latest filed — a 13F-HR/A restating its quarter
            supersedes the original BEFORE spending a download on it;
          - cap at ``limit``.

        Caching semantics (Phase 1 step 4): a successful search with zero
        results returns an empty frame (negative-cached 300 s — genuine
        no-data). A TRANSPORT failure raises after retries, so
        ``cached_method`` stores nothing and the next caller retries the
        search instead of inheriting a 5-minute outage.

        Attrition diagnostics ride in ``frame.attrs['sfa_13f_diag']``
        (survives copy + pickle) and per-failure counters go to
        ``fetch_stats()`` under the ``13f_filing`` phase.
        """
        diag: Dict[str, Any] = {
            "period": period_end, "efts_total": 0, "hits_fetched": 0,
            "hits_selected": 0, "downloads_ok": 0, "downloads_failed": 0,
            "unmatched": 0, "matched_rows": 0, "options_prn_excluded": 0,
            "search_failed": False,
        }
        company_name = _safe_get(self._company, "name", "")
        if not company_name:
            logger.warning("Cannot resolve company name for EFTS search")
            return pd.DataFrame()

        pe = _as_date(period_end)
        window_end = (pe + timedelta(days=_13F_FILING_WINDOW_DAYS)).isoformat()

        # Transport failures PROPAGATE (no negative cache — step 4).
        search = _retry(
            lambda: edgar.search_filings(
                query=f'"{company_name}"',
                forms="13F-HR",   # root form: EFTS matches 13F-HR/A too
                start_date=pe.isoformat(),
                end_date=window_end,
                limit=100,
            ),
            retries=2,
        )
        if search is None or not search.results:
            return pd.DataFrame()   # genuine no-results: negative-cached

        diag["efts_total"] = int(search.total)
        results = list(search.results)
        if search.total > len(results) and limit > len(results):
            try:
                search = search.fetch_more(min(limit, 500))
                results = list(search.results)
            except Exception as e:
                logger.debug("13F pagination failed for %s (keeping first "
                             "page): %s", period_end, e)
        diag["hits_fetched"] = len(results)

        # Pre-filter + de-duplicate BEFORE downloading (see docstring).
        selected: List[Any] = []
        seen_acc: set = set()
        seen_mgr: set = set()
        for r in sorted(results, key=lambda x: x.filed or "", reverse=True):
            acc = r.accession_number
            if acc in seen_acc:
                continue
            seen_acc.add(acc)
            rp = (r.period or "")[:10]
            # Drop only when the hit POSITIVELY identifies a different ISO
            # period (a late filing for an older quarter inside the
            # window); missing/unexpected formats fail open and are kept.
            if (len(rp) == 10 and rp[4] == "-" and rp[7] == "-"
                    and rp != pe.isoformat()):
                continue
            if rp:
                mk = (str(r.cik or ""), rp)
                if mk in seen_mgr:
                    continue    # older HR superseded by its HR/A
                seen_mgr.add(mk)
            selected.append(r)
            if len(selected) >= limit:
                break
        diag["hits_selected"] = len(selected)

        @in_phase("13f_filing")
        def _fetch_one(result):
            """Download + parse one manager-quarter 13F. Never raises.

            Paced by edgartools' own throttled client (9 req/s). The local
            bucket no longer charges 3 tokens here: that capped the pool at
            ~2.7 filings/s without reducing aggregate SEC traffic below the
            fair-access limit.
            """
            try:
                # The EFTS hit already carries cik/company/form/filing_date;
                # building the Filing from those fields is exactly what
                # _filing_from_efts does on a successful accession lookup,
                # without the second EFTS query or its quarterly-index
                # fallback. Test doubles / incomplete metadata fall back to
                # the old resolver unchanged.
                filing = _direct_filing_from_result(result)
                if filing is None:
                    filing = _retry(
                        lambda r=result: r.get_filing(),
                        retries=2,
                        delay=0.5,
                    )
                if filing is None:
                    _fetch_record("13f_download_failed", 0, 0.0, 0.0)
                    return None

                thirteen_f = _retry(
                    lambda f=filing: f.obj(),
                    retries=2,
                    delay=0.5,
                )
                if thirteen_f is None:
                    _fetch_record("13f_download_failed", 0, 0.0, 0.0)
                    return None

                holdings_df = _safe_get(thirteen_f, "holdings", None)
                if holdings_df is None or not isinstance(holdings_df, pd.DataFrame) or holdings_df.empty:
                    _fetch_record("13f_download_failed", 0, 0.0, 0.0)
                    return None
                # RAM guardrail (2026-11-22): project to the columns the
                # matcher/records need and extract filing metadata NOW,
                # inside the worker. _parallel_ordered's futures hold every
                # result of a 16-filing batch alive until the batch ends —
                # returning the full parsed objects kept 16 complete 13F
                # XML trees + holdings tables (whale filers: thousands of
                # rows) live at once, measured ~950 MB RSS. Slim results
                # let the parsed trees become garbage immediately.
                _keep = [c for c in ("Cusip", "cusip", "Ticker", "Issuer",
                                     "SharesPrnAmount", "ssh_prnamt",
                                     "Value", "value", "Class",
                                     "title_of_class", "Type", "PutCall")
                         if c in holdings_df.columns]
                slim = holdings_df[_keep].copy()
                meta = {
                    "manager_name": _safe_get(thirteen_f, "management_company_name", "") or result.company,
                    "report_period": _safe_get(thirteen_f, "report_period", result.period),
                    "filing_date": _safe_get(filing, "filing_date", None),
                    "filing_url": _safe_get(filing, "filing_url", ""),
                }
                return meta, slim
            except Exception as e:
                logger.debug("Error processing search result: %s", e)
                _fetch_record("13f_download_failed", 0, 0.0, 0.0)
                return None

        records: List[dict] = []
        company_tokens = _issuer_tokens(company_name)

        # A bounded pool downloads a batch concurrently (results are slim
        # projections — see _fetch_one); matching then runs sequentially
        # in result order so CUSIP discovery is deterministic.
        for idx, fetched in enumerate(
                _parallel_ordered(_fetch_one, selected, batch_size=16)):
            if fetched is None:
                diag["downloads_failed"] += 1
                continue
            meta, holdings_df = fetched
            diag["downloads_ok"] += 1

            # Match the target company (Phase 1 step 2): ALL paths OR'd —
            # CUSIP set (every share class), ticker, normalized token
            # match, and the legacy exact substring. The old cascade
            # short-circuited on the first CUSIP hit, so other share
            # classes in the same filing were silently skipped.
            mask = pd.Series(False, index=holdings_df.index)
            if self._cusips and "Cusip" in holdings_df.columns:
                mask = mask | holdings_df["Cusip"].astype(str).str.upper().isin(self._cusips)
            if "Ticker" in holdings_df.columns:
                mask = mask | (holdings_df["Ticker"].astype(str).str.upper() == self._identifier)
            if "Issuer" in holdings_df.columns:
                if company_tokens:
                    mask = mask | holdings_df["Issuer"].map(
                        lambda s: _issuer_name_matches(company_tokens, s))
                mask = mask | holdings_df["Issuer"].str.contains(
                    company_name, case=False, na=False, regex=False)

            matched = holdings_df[mask]
            if matched.empty:
                diag["unmatched"] += 1
                _fetch_record("13f_unmatched", 0, 0.0, 0.0,
                              phase="13f_filing")
                continue

            # Grow the CUSIP set with EVERY matched class (bootstrap).
            if "Cusip" in matched.columns:
                for _c in matched["Cusip"].dropna().astype(str):
                    _c = _c.strip().upper()
                    if _c:
                        self._cusips.add(_c)

            result = selected[idx]
            for _, row in matched.iterrows():
                # P1.2: exclude options (putCall) and principal-amount (PRN)
                # rows from the share-based panel. edgar's infotable sets
                # PutCall = "Put"/"Call" for options and Type = "Shares"/
                # "Principal" from sshPrnamtType — Type is the share/principal
                # indicator, NOT investment discretion. An option/PRN row's
                # "shares" is not a share count, so it poisons share
                # aggregates and top_holders (the BNP 49,834 "shares" /
                # $1.44B = ~$29k/share artifact). Fail-open: drop only rows
                # that POSITIVELY identify an option or a principal amount.
                _put_call = str(_safe_get(row, "PutCall", "") or "").strip().lower()
                if _put_call in ("put", "call"):
                    diag["options_prn_excluded"] += 1
                    continue
                _share_type = str(_safe_get(row, "Type", "") or "").strip().lower()
                if _share_type in ("principal", "prn"):
                    diag["options_prn_excluded"] += 1
                    continue
                records.append({
                    "manager_name": meta["manager_name"],
                    "manager_cik": str(result.cik).lstrip("0"),
                    "report_period": meta["report_period"],
                    "filing_date": meta["filing_date"],
                    "shares": _to_float(_safe_get(row, "SharesPrnAmount", None))
                              or _to_float(_safe_get(row, "ssh_prnamt", None)),
                    "value": _to_float(_safe_get(row, "Value", None))
                             or _to_float(_safe_get(row, "value", None)),
                    "cusip": _safe_get(row, "Cusip", _safe_get(row, "cusip", "")),
                    "title_of_class": _safe_get(row, "Class", _safe_get(row, "title_of_class", "")),
                    "share_type": _safe_get(row, "Type", ""),
                    "filing_url": meta["filing_url"],
                    "_result_idx": idx,
                })

        diag["matched_rows"] = len(records)
        out = pd.DataFrame(records) if records else pd.DataFrame()
        out.attrs["sfa_13f_diag"] = diag
        # Release this quarter's parse churn (parsed XML cycles + any
        # quarterly-index fallback edgartools memoized) before the next
        # quarter starts — keeps the panel's peak RSS bounded.
        _release_13f_parse_working_set()
        return out

    @cached_method(cache_when=lambda r: isinstance(r, pd.DataFrame) and not r.empty,
                   negative_ttl=_NEGATIVE_CACHE_TTL, copy_on_hit=True)
    def _fetch_13f_panel(self, n_quarters: int, per_quarter_limit: int) -> pd.DataFrame:
        """Canonical 13F panel: the latest ``n_quarters`` deadline-passed
        quarters, each fetched once by :meth:`_fetch_13f_quarter` and
        concatenated newest-quarter-first.

        This is the single shared superset behind every 13F view (holders
        slice it by ``_result_idx``; the buy/sell flow compares its two
        latest RELIABLE periods). ``_result_idx`` is the global filing
        position across the panel, so the legacy ``< limit`` slice keeps
        the first N manager-quarter filings exactly as before.

        Per-quarter attrition diagnostics aggregate into
        ``attrs['sfa_13f_diag']`` keyed by period. If EVERY quarter's
        search failed at the transport level the panel RAISES (nothing is
        cached — a full outage must not negative-cache for 300 s); a
        genuine all-empty panel is returned and negative-cached.
        """
        n_quarters = min(_13F_MAX_QUARTERS, max(2, int(n_quarters)))
        quarters = _13f_target_quarters(n_quarters)
        frames: List[pd.DataFrame] = []
        diag: Dict[str, Any] = {}
        searches_ok = 0
        offset = 0
        for qe in quarters:
            ps = qe.isoformat()
            try:
                qf = self._fetch_13f_quarter(ps, per_quarter_limit)
            except Exception as e:
                logger.warning("13F quarter %s fetch failed: %s", ps, e)
                diag[ps] = {"period": ps, "search_failed": True,
                            "error": str(e)[:200]}
                continue
            searches_ok += 1
            qd = dict(qf.attrs.get("sfa_13f_diag") or {})
            diag[ps] = qd or {"period": ps, "efts_total": 0, "hits_selected": 0}
            if not qf.empty:
                qf = qf.copy()    # never mutate the cached quarter frame
                qf["_result_idx"] = qf["_result_idx"] + offset
                frames.append(qf)
            offset += int(qd.get("hits_selected", 0) or 0)

        if not frames:
            if searches_ok == 0:
                raise RuntimeError(
                    "all 13F quarter searches failed (transport); not cached")
            out = pd.DataFrame()
        else:
            out = pd.concat(frames, ignore_index=True)
        out.attrs["sfa_13f_diag"] = diag
        return out

    def get_13f_fetch_stats(self) -> Dict[str, Any]:
        """Attrition diagnostics from the cached 13F panel(s), keyed by
        report period: efts_total vs hits_fetched vs hits_selected,
        downloads_ok/failed, unmatched filings, matched rows,
        search_failed. Warm-cache read only — never triggers a fetch.
        Consumed by the report JSON (``institutional.fetch_diagnostics``)
        so coverage counts can be read as lower bounds when attrition is
        non-zero (Phase 1 step 4)."""
        out: Dict[str, Any] = {}
        try:
            # Cache keys lead with the namespace ("derived|<identifier>|...").
            prefix = f"derived|{self._identifier}|"
            keys = [k for k in _sfa._cache.keys()
                    if k.startswith(prefix) and "|_fetch_13f_panel|" in k]
            for k in keys:
                v = _sfa._cache.get(k)
                if v is _MISS or not isinstance(v, pd.DataFrame):
                    continue
                for period, row in (v.attrs.get("sfa_13f_diag") or {}).items():
                    out[period] = row
        except Exception as e:
            logger.debug("13F fetch diagnostics unavailable: %s", e)
        return out

    def get_institutional_signal(self) -> Dict[str, Any]:
        """THE canonical 13F coverage/flow signal (Phase 2 step 6,
        2026-11-22) — the one computation every gate and view reads.

        Runs ``fin_signals.institutional_signal`` on the FULL quarter
        panel (not the 50-filing holders slice, whose newest quarter can
        be provisional and contain no reliable rows at all), with the
        per-quarter EFTS universe from the fetch diagnostics so the gate
        is universe-relative. JSON coverage_gates, the markdown
        data-quality gate, the holdings/flow sections and the alerts all
        consume this result, so they can never disagree about coverage.

        Cheap on a warm panel cache (the report fetches it already);
        never triggers a network call when the panel is cached. A transport
        outage yields the empty-frame INSUFFICIENT_COVERAGE shape.
        """
        try:
            panel = self._fetch_13f_panel(_13F_QUARTERS, _13F_QUARTER_LIMIT)
        except Exception as e:
            logger.warning("13F panel fetch failed (signal): %s", e)
            panel = pd.DataFrame()
        diag = panel.attrs.get("sfa_13f_diag") or {}
        universe = {p: d["efts_total"] for p, d in diag.items()
                  if isinstance(d, dict) and d.get("efts_total")}
        return _institutional_signal_fn(panel, universe_by_period=universe)

    @cached_method(copy_on_hit=True)
    def get_institutional_holders(
        self,
        start_date: Optional[str] = None,
        limit: int = 50,
    ) -> pd.DataFrame:
        """
        Find which institutional managers hold this stock by searching
        SEC EDGAR full-text (EFTS) across 13F-HR filings.

        Unlike manager-centric 13F fetches (a single *manager's* filing),
        this is a **stock-centric** reverse lookup:
        "who holds *us*?"

        The underlying fetch is the canonical QUARTER PANEL
        (``_fetch_13f_panel``: latest ``SFA_13F_QUARTERS`` deadline-passed
        quarters, one scoped EFTS search each), shared with
        :meth:`get_institutional_buyers_sellers` and sliced here.

        Parameters
        ----------
        start_date : str, optional
            Earliest filing date in ``YYYY-MM-DD`` format. If ``None``
            (default), the panel's own quarter coverage bounds the view —
            the old implicit 2-year default is gone because the panel is
            already window-bounded. An explicit date older than the
            default panel extends it (up to ``_13F_MAX_QUARTERS``).
        limit : int
            Maximum number of manager-quarter filings to keep (default
            50), sliced by global filing position (newest quarter first).
            Values above ``SFA_13F_QUARTER_LIMIT`` raise the per-quarter
            download cap accordingly.

        Returns
        -------
        DataFrame with columns: manager_name, manager_cik,
            report_period, filing_date, shares, value, cusip,
            title_of_class, share_type, filing_url
        """
        n_q = _13F_QUARTERS
        if start_date:
            try:
                sd = date.fromisoformat(str(start_date)[:10])
                days = (datetime.now().date() - sd).days
                n_q = min(_13F_MAX_QUARTERS, max(n_q, days // 91 + 2))
            except ValueError:
                logger.debug("Ignoring unparseable 13F start_date=%r", start_date)
        cap = max(int(limit or 0), _13F_QUARTER_LIMIT)

        try:
            df = self._fetch_13f_panel(n_q, cap)
        except Exception as e:
            logger.warning("13F panel fetch failed: %s", e)
            return pd.DataFrame()

        if df is None or df.empty:
            return pd.DataFrame()

        df = df.copy()
        if start_date and "filing_date" in df.columns:
            filed = pd.to_datetime(df["filing_date"], errors="coerce")
            # Undated rows stay: the serial path never date-filtered.
            df = df[filed.isna() | (filed >= pd.Timestamp(start_date))]
        if limit and "_result_idx" in df.columns:
            df = df[df["_result_idx"] < int(limit)]

        if df.empty:
            return pd.DataFrame()

        # Sort: most recent period first, then by value descending
        df["report_period"] = pd.to_datetime(df["report_period"], errors="coerce")
        df = df.sort_values(["report_period", "value"], ascending=[False, False])
        df = df.reset_index(drop=True)
        return df.drop(columns=["_result_idx"], errors="ignore")

    def get_institutional_buyers_sellers(
        self,
        quarters: int = 2,
        limit: int = 100,
    ) -> pd.DataFrame:
        """
        Identify institutional managers who **bought** or **sold** this
        stock by comparing their positions across consecutive 13F quarters.

        Uses the canonical quarter panel (``_fetch_13f_panel``, shared
        with :meth:`get_institutional_holders`) to find all managers
        holding the stock, then groups by manager and compares the two
        most recent RELIABLE report periods to classify each as:

        - **NEW**        — position appeared in the latest quarter
        - **INCREASED**  — shares grew vs. previous quarter
        - **DECREASED**  — shares shrank vs. previous quarter
        - **CLOSED**     — position exited vs. previous quarter

        Phase 1 step 3 (2026-11-22): provisional periods (45-day deadline
        passed, indexing buffer not elapsed) are EXCLUDED from the
        comparison. Comparing a partial early-filer census against a
        complete one manufactured phantom CLOSED positions every quarter
        boundary — the exact failure the old Nov-14 comment warned about.

        Parameters
        ----------
        quarters : int
            Number of quarterly 13F cycles to compare (default 2 = latest
            two reliable quarters).
        limit : int
            Per-quarter download cap floor (the panel is fetched with at
            least ``SFA_13F_QUARTER_LIMIT`` filings per quarter). Unlike
            the holders view this is NOT a global slice: the flow needs
            every quarter of the panel, not just the newest.

        Returns
        -------
        DataFrame with columns: manager_name, manager_cik, action,
            current_shares, previous_shares, shares_change,
            current_value, previous_value, value_change,
            current_period, previous_period
        """
        n_q = min(_13F_MAX_QUARTERS, max(_13F_QUARTERS, int(quarters) + 2))
        cap = max(int(limit or 0), _13F_QUARTER_LIMIT)
        try:
            holders = self._fetch_13f_panel(n_q, cap)
        except Exception as e:
            logger.warning("13F panel fetch failed: %s", e)
            return pd.DataFrame()

        if holders.empty or "report_period" not in holders.columns:
            return pd.DataFrame()

        # Capture the panel's per-quarter attrition BEFORE filtering —
        # the flow-sampling disclosure below needs efts_total vs
        # hits_selected for the two compared periods.
        _panel_diag = dict(holders.attrs.get("sfa_13f_diag") or {})

        holders = holders.copy()
        holders["report_period"] = pd.to_datetime(
            holders["report_period"], errors="coerce")
        # Keep only RELIABLE periods (deadline + indexing buffer elapsed).
        _reliable = reliable_13f_periods(
            list(holders["report_period"].dropna().unique()))
        if _reliable:
            holders = holders[holders["report_period"].isin(_reliable)]
        if holders.empty:
            logger.info("No reliable 13F periods yet (deadline + indexing "
                        "buffer); buy/sell flow deferred")
            return pd.DataFrame()

        try:
            holders["report_period"] = pd.to_datetime(holders["report_period"], errors="coerce")
            unique_periods = sorted(
                holders["report_period"].dropna().unique(), reverse=True
            )[:quarters]

            if len(unique_periods) < 2:
                logger.info("Only %d unique 13F periods found; need 2+ for buy/sell analysis", len(unique_periods))
                # Return what we have with action='HELD'
                holders = holders.copy()
                holders["action"] = "HELD"
                holders["current_shares"] = holders["shares"]
                holders["current_value"] = holders["value"]
                holders["previous_shares"] = None
                holders["previous_value"] = None
                holders["shares_change"] = None
                holders["value_change"] = None
                holders["current_period"] = holders["report_period"]
                holders["previous_period"] = None
                return holders[
                    ["manager_name", "manager_cik", "action", "current_shares",
                     "previous_shares", "shares_change", "current_value",
                     "previous_value", "value_change", "current_period",
                     "previous_period"]
                ]

            current_period = unique_periods[0]
            previous_period = unique_periods[1]

            current = holders[holders["report_period"] == current_period]
            previous = holders[holders["report_period"] == previous_period]

            current_by_mgr = current.set_index("manager_cik")
            previous_by_mgr = previous.set_index("manager_cik")

            flow: List[dict] = []
            all_mgrs = set(current_by_mgr.index) | set(previous_by_mgr.index)

            for mgr_cik in all_mgrs:
                curr = current_by_mgr.loc[mgr_cik] if mgr_cik in current_by_mgr.index else None
                prev = previous_by_mgr.loc[mgr_cik] if mgr_cik in previous_by_mgr.index else None

                curr_shares = _to_float(_safe_get(curr, "shares", None)) if curr is not None else None
                prev_shares = _to_float(_safe_get(prev, "shares", None)) if prev is not None else None
                curr_value = _to_float(_safe_get(curr, "value", None)) if curr is not None else None
                prev_value = _to_float(_safe_get(prev, "value", None)) if prev is not None else None

                # Determine action
                if curr is not None and prev is None:
                    action = "NEW"
                    shares_change = curr_shares
                    value_change = curr_value
                elif curr is None and prev is not None:
                    action = "CLOSED"
                    shares_change = -(prev_shares or 0)
                    value_change = -(prev_value or 0)
                elif curr is not None and prev is not None:
                    if isinstance(curr, pd.Series) and isinstance(prev, pd.Series):
                        if curr_shares is not None and prev_shares is not None:
                            shares_change = curr_shares - prev_shares
                            value_change = (curr_value or 0) - (prev_value or 0)
                            if shares_change > 0:
                                action = "INCREASED"
                            elif shares_change < 0:
                                action = "DECREASED"
                            else:
                                action = "UNCHANGED"
                        else:
                            shares_change = None
                            value_change = (curr_value or 0) - (prev_value or 0)
                            if value_change and value_change > 0:
                                action = "INCREASED"
                            elif value_change and value_change < 0:
                                action = "DECREASED"
                            else:
                                action = "UNCHANGED"
                    else:
                        # Multiple rows for same manager in same period (e.g. multiple classes)
                        # Sum across classes
                        curr_total_shares = current_by_mgr.loc[mgr_cik, "shares"].sum() if isinstance(current_by_mgr.loc[mgr_cik], pd.DataFrame) else curr_shares
                        prev_total_shares = previous_by_mgr.loc[mgr_cik, "shares"].sum() if isinstance(previous_by_mgr.loc[mgr_cik], pd.DataFrame) else prev_shares
                        curr_total_value = current_by_mgr.loc[mgr_cik, "value"].sum() if isinstance(current_by_mgr.loc[mgr_cik], pd.DataFrame) else curr_value
                        prev_total_value = previous_by_mgr.loc[mgr_cik, "value"].sum() if isinstance(previous_by_mgr.loc[mgr_cik], pd.DataFrame) else prev_value

                        if curr_total_shares is not None and prev_total_shares is not None:
                            shares_change = curr_total_shares - prev_total_shares
                            value_change = (curr_total_value or 0) - (prev_total_value or 0)
                            if shares_change > 0:
                                action = "INCREASED"
                            elif shares_change < 0:
                                action = "DECREASED"
                            else:
                                action = "UNCHANGED"
                            curr_shares = curr_total_shares
                            prev_shares = prev_total_shares
                            curr_value = curr_total_value
                            prev_value = prev_total_value
                        else:
                            action = "UNCHANGED"
                            shares_change = None
                            value_change = None
                else:
                    continue

                # Get manager name (handle both Series and DataFrame cases where
                # a manager has multiple rows in the same period, e.g. multiple share classes)
                mgr_name = None
                for src in [curr, prev]:
                    if src is None:
                        continue
                    val = _safe_get(src, "manager_name", None)
                    if isinstance(val, pd.Series):
                        val = val.iloc[0] if not val.empty else None
                    if val:
                        mgr_name = val
                        break
                if not mgr_name:
                    mgr_name = str(mgr_cik)

                flow.append({
                    "manager_name": mgr_name,
                    "manager_cik": mgr_cik,
                    "action": action,
                    "current_shares": curr_shares,
                    "previous_shares": prev_shares,
                    "shares_change": shares_change,
                    "current_value": curr_value,
                    "previous_value": prev_value,
                    "value_change": value_change,
                    "current_period": current_period,
                    "previous_period": previous_period,
                })

            result_df = pd.DataFrame(flow) if flow else pd.DataFrame()
            if not result_df.empty:
                # Sort: NEW/INCREASED first, then by absolute shares_change
                action_order = {"NEW": 0, "INCREASED": 1, "DECREASED": 2, "CLOSED": 3, "UNCHANGED": 4}
                result_df["_sort"] = result_df["action"].map(action_order).fillna(5)
                result_df = result_df.sort_values(["_sort", "shares_change"], ascending=[True, False])
                result_df = result_df.drop(columns=["_sort"]).reset_index(drop=True)

                # Sample-composition disclosure (2026-11-22): each quarter
                # is a relevance-ranked top-N sample of the EFTS universe,
                # not a census. A manager who falls out of the SAMPLE
                # between quarters reads as CLOSED without having sold —
                # disclose which sides of the comparison are sampled so
                # NEW/CLOSED are never read as confirmed entries/exits.
                _sampling: Dict[str, Any] = {}
                for _label, _p in (("current", current_period),
                                   ("previous", previous_period)):
                    _iso = pd.Timestamp(_p).strftime("%Y-%m-%d")
                    _d = _panel_diag.get(_iso) or {}
                    _tot = _d.get("efts_total")
                    _sel = _d.get("hits_selected")
                    _sampling[_label] = {
                        "period": _iso,
                        "efts_total": _tot,
                        "filings_sampled": _sel,
                        "sampled": bool(_tot and _sel is not None
                                        and _sel < _tot),
                    }
                result_df.attrs["sfa_13f_flow_sampling"] = _sampling

            return result_df

        except Exception as e:
            logger.warning("Could not analyze institutional buyers/sellers: %s", e)
            return pd.DataFrame()
