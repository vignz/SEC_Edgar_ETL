"""
fin_notes.py
============
Phase 2: the filing-note extractors (ADR/segments/debt/dilution/narrative), extracted as a mixin.
Pure relocation — behavior/output unchanged. Methods run on the
analyzer instance; singletons referenced via the module so
monkeypatching binds. Imported by stock_financial_analyzer after
its module-level helpers are defined.
"""

from __future__ import annotations

import logging
import re
from typing import Any, Dict, List, Optional

import pandas as pd

from .stock_financial_analyzer import (
    cached_method, _company_filings, _get_xbrl_for_filing,
)

logger = logging.getLogger(__name__)


class NotesMixin:
    @cached_method()
    def get_adr_ratio(self) -> Optional[Dict[str, Any]]:
        """ADR-to-ordinary-share ratio from the 20-F/40-F cover R-file's
        'Title of 12(b) Security' row (NVO: 'American Depositary Receipts,
        each representing one B Share' → 1). Returns {"ratio", "source"}
        or None for domestic (non-ADR) filers. Never silently guessed:
        an unparseable ADS ratio falls back to the curated _ADR_RATIOS
        table with an explicit 'verify' source string."""
        # Domestic issuers can never have an ADS ratio, and this method
        # returned None for them only after downloading and parsing the
        # annual Cover R-file. Skip that fetch; the returned value is the
        # same None. Quarterly analyzers keep the old path (their annual
        # cover may still carry an ADS row).
        if not self._quarterly and not self.is_foreign_private_issuer:
            return None
        cover = self._fetch_filing_report("Cover")
        if cover is None or cover.empty:
            return None
        _words = {"one": 1, "a": 1, "single": 1, "two": 2, "three": 3,
                  "four": 4, "five": 5, "six": 6, "ten": 10}
        lbl_col = cover.columns[0]
        for _, row in cover.iterrows():
            if str(row.get(lbl_col, "")).strip() != "Title of 12(b) Security":
                continue
            title = " ".join(str(row.get(c, "")).strip()
                             for c in cover.columns[1:]
                             if pd.notna(row.get(c, ""))).strip()
            if not re.search(r"depositary", title, re.I):
                continue          # ordinary-share listing row, keep looking
            m = re.search(r"each\s+representing\s+(\d+|one|two|three|four|five|six|ten)\b",
                          title, re.I)
            if m:
                w = m.group(1).lower()
                ratio = int(w) if w.isdigit() else _words.get(w, 1)
                return {"ratio": ratio, "source": f"cover: '{title}'"}
            return {"ratio": self._ADR_RATIOS.get(self._identifier, 1),
                    "source": f"cover lists ADS ('{title}') but ratio not "
                               f"machine-readable — assumed 1:1, verify"}
        return None

    @cached_method()
    def get_segment_data(self) -> Optional[Dict[str, Any]]:
        """Operating-segment key figures (net sales, operating profit,
        operating margin) from the segment-note R-file, plus
        product-level net sales from the 'Net sales' R-file when present.
        Values are raw amounts (R-file scale applied); margins are percent
        as displayed. Returns None when the filing has no machine-readable
        segment note (single-segment issuers).

        Fix (2026-10-29): the R-file shortname pattern is now tried as a
        list of candidates — 'Key figures' (NVO 20-F), 'Segment
        Information' / 'Operating Segment' / 'Segment Reporting' (US
        10-K) — so domestic multi-segment filers (e.g. UBER Mobility /
        Delivery / Freight) are no longer silently missed.  Label matching
        is also broadened: 'Revenue' / 'Total revenue' / 'Net revenue'
        are accepted alongside 'Net sales', and 'Income from operations'
        / 'Operating income' alongside 'Operating profit'.
        """
        # Try multiple R-file shortname patterns — the first that
        # returns a non-empty DataFrame wins.
        key = None
        for _pat in ("Key figures", "Segment Information",
                     "Operating Segment", "Segment Reporting",
                     "Revenue by Segment", "Segment"):
            key = self._fetch_filing_report(_pat)
            if key is not None and not key.empty:
                break
        if key is None or key.empty:
            # Phase 4: no R-file segment note — try XBRL dimensional facts
            # (single-segment filers like AAPL tag product/geographic revenue
            # on axes rather than a segment-note table).
            return self._dimensional_segments()

        def _flat(df: pd.DataFrame) -> pd.DataFrame:
            df = df.copy()
            if isinstance(df.columns, pd.MultiIndex):
                df.columns = [" | ".join(dict.fromkeys(
                    str(x) for x in c
                    if str(x) and not str(x).startswith("Unnamed")))
                    for c in df.columns]
            return df

        key = _flat(key)
        scale = self._rf_scale(" | ".join(str(c) for c in key.columns))
        _vcols: Dict[str, str] = {}
        for c in key.columns[1:]:
            m = re.search(r"\w{3}\.?\s+\d{1,2},\s*(\d{4})", str(c))
            if m and m.group(1) not in _vcols:
                _vcols[m.group(1)] = c
        if not _vcols:
            return None
        years = sorted(_vcols, reverse=True)
        lbl_col = key.columns[0]

        _WANT = {"Net sales": "net_sales",
                 "Operating profit": "operating_profit",
                 "Operating margin (as a percent)": "operating_margin"}
        # Broadened label aliases for US 10-K filers (2026-10-29):
        # UBER uses 'Revenue' / 'Income from operations' instead of
        # 'Net sales' / 'Operating profit'.
        _WANT_ALIASES = [
            (("net sales", "revenue", "total revenue", "net revenue",
              "total revenues"), "net_sales"),
            (("operating profit", "operating income",
              "income from operations", "income (loss) from operations",
              "segment income"), "operating_profit"),
            (("operating margin", "operating margin (as a percent)"),
             "operating_margin"),
        ]
        segs: Dict[str, Dict[str, Any]] = {}
        order: List[str] = []
        cur: Optional[str] = None
        for _, row in key.iterrows():
            lbl = str(row.get(lbl_col, "")).strip()
            if not lbl or lbl.endswith("[line items]"):
                continue
            has_val = any(self._rf_val(row.get(_vcols[y])) is not None
                          for y in years)
            if not has_val:
                # section / axis header row → switch current segment
                cur = lbl.split("|", 1)[0].strip() if "|" in lbl else lbl
                if cur and cur not in segs:
                    segs[cur] = {"name": cur}
                    order.append(cur)
                continue
            if lbl in _WANT and cur:
                _k = _WANT[lbl]
                if _k not in segs[cur]:
                    v = self._rf_val(row.get(_vcols[years[0]]))
                    if _k == "net_sales":
                        segs[cur]["net_sales"] = (v or 0) * scale
                        segs[cur]["net_sales_prior"] = (
                            (self._rf_val(row.get(_vcols[years[1]])) or 0) * scale
                            if len(years) > 1 else None)
                    else:
                        # operating_margin is a percent as displayed;
                        # operating_profit is an amount — apply the scale.
                        if _k == "operating_margin":
                            segs[cur][_k] = v
                        else:  # operating_profit
                            segs[cur][_k] = (v * scale if v is not None else None)
            elif cur:
                # Broadened alias matching for US 10-K filers (2026-10-29)
                _lbl_l = lbl.lower()
                for _terms, _k in _WANT_ALIASES:
                    if _k in segs.get(cur, {}):
                        continue
                    if any(_t in _lbl_l for _t in _terms):
                        v = self._rf_val(row.get(_vcols[years[0]]))
                        if _k == "net_sales":
                            segs[cur]["net_sales"] = (v or 0) * scale
                            segs[cur]["net_sales_prior"] = (
                                (self._rf_val(row.get(_vcols[years[1]])) or 0) * scale
                                if len(years) > 1 else None)
                        elif _k == "operating_margin":
                            segs[cur][_k] = v
                        else:
                            segs[cur][_k] = (v * scale if v is not None else None)
                        break
        segments = [segs[s] for s in order if segs[s].get("net_sales")]

        products: List[Dict[str, Any]] = []
        # 'Net sales -' targets the SEGMENT/product net-sales note (NVO
        # R26 '... - Net sales - Business segments and geographical
        # areas'); a plain 'Net sales' pattern matches the gross-to-net
        # rebate reconciliation FIRST (R21), which has no product rows.
        # For US 10-K filers, the segment revenue note may be titled
        # 'Revenue' or 'Revenue by Segment' instead.
        ns = None
        for _nspat in ("Net sales -", "Net sales", "Revenue by Segment",
                       "Revenue by segment", "Segment Revenue"):
            ns = self._fetch_filing_report(_nspat)
            if ns is not None and not ns.empty:
                break
        if ns is not None and not ns.empty:
            ns = _flat(ns)
            ns_scale = self._rf_scale(" | ".join(str(c) for c in ns.columns))
            _nvc: Dict[str, str] = {}
            for c in ns.columns[1:]:
                m = re.search(r"\w{3}\.?\s+\d{1,2},\s*(\d{4})", str(c))
                if m and m.group(1) not in _nvc:
                    _nvc[m.group(1)] = c
            nyears = sorted(_nvc, reverse=True)
            nlbl = ns.columns[0]
            cur_prod: Optional[str] = None
            seen: set = set()
            # Geographic-area groups in the same note (EMEA, 'North
            # America Operations', ...) are NOT products — exclude them.
            _REGION_RE = (r"(?i)\bemea\b|\beurope\b|north amer|south amer|"
                          r"latin amer|\basia\b|asia pacific|\bchina\b|"
                          r"\bjapan\b|united states|\busa\b|"
                          r"international|rest of world")
            for _, row in ns.iterrows():
                lbl = str(row.get(nlbl, "")).strip()
                if not lbl or lbl.endswith("[line items]"):
                    continue
                has_val = any(self._rf_val(row.get(_nvc[y])) is not None
                              for y in nyears)
                if not has_val:
                    if "|" in lbl:
                        cur_prod = lbl.split("|", 1)[0].strip()
                    else:
                        cur_prod = None      # segment-total header row
                    continue
                if (lbl in ("Net sales", "Revenue", "Total revenue",
                            "Net revenue", "Total revenues")
                        and cur_prod
                        and cur_prod not in seen
                        and not re.search(_REGION_RE, cur_prod)):
                    v = self._rf_val(row.get(_nvc[nyears[0]]))
                    if v is not None:
                        seen.add(cur_prod)
                        vp = (self._rf_val(row.get(_nvc[nyears[1]]))
                              if len(nyears) > 1 else None)
                        products.append({"name": cur_prod,
                                         "net_sales": v * ns_scale,
                                         "net_sales_prior": (vp * ns_scale
                                                             if vp is not None else None)})
        products.sort(key=lambda r: abs(r.get("net_sales") or 0), reverse=True)
        if not segments and not products:
            # Phase 4: R-file note present but not machine-readable as a
            # segment table — fall back to XBRL dimensional facts.
            return self._dimensional_segments()
        return {"asof": years[0], "segments": segments,
                "products": products[:12], "products_total": len(products)}

    def _dimensional_segments(self) -> Optional[Dict[str, Any]]:
        """Phase 4 (2026-11-23): product/geographic revenue from XBRL
        dimensional facts (ProductOrServiceAxis / StatementGeographicalAxis).

        Fills the segment gap for single-segment filers (e.g. AAPL) whose
        segment note is not an R-file table but whose revenue IS tagged on
        product/geographic axes. Additive and fail-open: returns None when
        no dimensional revenue is tagged, so the prior gap behavior is
        preserved for issuers without it. Geographic operating income is
        NOT extracted — AAPL (single segment) does not disclose it.
        """
        try:
            filings = _company_filings(self._company, "10-K", min_count=1)
            if not filings:
                for _alt in ("20-F", "40-F"):
                    filings = _company_filings(
                        self._company, _alt, min_count=1)
                    if filings:
                        break
            if not filings:
                return None
            # B5: reuse the parsed XBRL shared with the statement stitch and
            # the other note extractors instead of a fresh Filing.obj().
            xb = _get_xbrl_for_filing(filings[0])
            if xb is None:
                return None
            facts = xb.facts

            # Anchor on the latest annual period the report uses.
            ref_end = None
            try:
                _srs = self._get_metrics_series()
                if _srs:
                    ref_end = str(_srs[0].record.period_end)[:10]
            except Exception:
                ref_end = None

            _REV = ("RevenueFromContractWithCustomerExcludingAssessedTax",
                    "RevenueFromContractWithCustomerIncludingAssessedTax",
                    "Revenues", "SalesRevenueNet")

            def _axis_df(axis):
                for _c in _REV:
                    try:
                        df = (facts.query().by_concept(_c, exact=True)
                              .by_dimension(axis).to_dataframe())
                    except Exception:
                        continue
                    if df is None or df.empty:
                        continue
                    if ref_end and "period_end" in df.columns:
                        sel = df[df["period_end"].astype(str).str[:10] == ref_end]
                        if not sel.empty:
                            df = sel
                    return df
                return None

            prod = _axis_df("ProductOrServiceAxis")
            geo = _axis_df("StatementGeographicalAxis")
            if prod is None and geo is None:
                return None
            return self._build_dimensional_segments(prod, geo, ref_end)
        except Exception as e:
            logger.debug("dimensional segment extraction failed: %s", e)
            return None

    @staticmethod
    def _build_dimensional_segments(prod_df, geo_df, asof):
        """Pure transform: dimensional revenue frames -> segment dict with
        product/geographic net sales and concentration flags (services mix,
        iPhone share, China share). Offline-testable; no edgartools calls."""
        def _rows(df):
            if df is None or df.empty:
                return []
            label_col = ("dimension_member_label"
                         if "dimension_member_label" in df.columns else "member")
            val_col = ("numeric_value" if "numeric_value" in df.columns else "value")
            agg: Dict[str, float] = {}
            for _, r in df.iterrows():
                name = str(r.get(label_col) or r.get("member") or "").strip()
                if not name:
                    continue
                try:
                    v = float(r.get(val_col))
                except (TypeError, ValueError):
                    continue
                if v != v:                      # NaN
                    continue
                agg[name] = agg.get(name, 0.0) + v
            return [{"name": k, "net_sales": v} for k, v in
                    sorted(agg.items(), key=lambda kv: abs(kv[1]), reverse=True)]

        products = _rows(prod_df)
        geographic = _rows(geo_df)
        if not products and not geographic:
            return None
        total_p = sum(abs(p["net_sales"]) for p in products)
        total_g = sum(abs(g["net_sales"]) for g in geographic)

        def _share(rows, total, *keys):
            if not total:
                return None
            s = sum(abs(r["net_sales"]) for r in rows
                    if any(k.lower() in r["name"].lower() for k in keys))
            return (s / total) if s else None

        return {
            "asof": asof, "segments": [], "products": products[:12],
            "products_total": len(products), "geographic": geographic,
            "concentration": {
                "services_mix": _share(products, total_p, "service"),
                "iphone_share": _share(products, total_p, "iphone"),
                "china_share": _share(geographic, total_g, "china"),
            },
            "source": "xbrl_dimensions",
        }

    @cached_method()
    def get_debt_maturity(self) -> Optional[Dict[str, Any]]:
        """Contractual-undiscounted-cash-flow (maturity) schedule from the
        borrowings-note R-file (ShortName contains 'maturit'): buckets
        (as-of-balance-sheet / within 1 year / 1-3 / 3-5 / >5 years) per
        instruments (bonds, leases, loans), latest vs prior balance-sheet
        date. Values are raw amounts (R-file scale applied).

        Two presentations are parsed (2026-10-30 review fix, P5):
          Shape A - bucket-header rows ('... year') with instruments and
            balance-sheet-date columns (NVO).
          Shape B - calendar-year ROWS (2026, 2027, ..., Thereafter) under
            balance-sheet-date columns (RIG 'Debt (Maturities) (Details)').
        Validation: a result with fewer than 2 distinct buckets is the
        stub/aggregate shape and returns None - render_filing_notes then
        surfaces the not-machine-readable gap instead of shipping a
        misleading aggregate. Returns None when the filing has no
        machine-readable maturity analysis."""
        # 'undiscounted' matches NVO's 'Contractual undiscounted cash
        # flows (Details)'; US 10-K filers usually name the note
        # 'Maturities of long-term debt' or similar.
        t = None
        for _pat in ("undiscounted", "maturit", "contractual cash flow"):
            t = self._fetch_filing_report(_pat)
            if t is not None:
                break
        if t is None or t.empty:
            return None

        def _flat(df: pd.DataFrame) -> pd.DataFrame:
            df = df.copy()
            if isinstance(df.columns, pd.MultiIndex):
                df.columns = [" | ".join(dict.fromkeys(
                    str(x) for x in c
                    if str(x) and not str(x).startswith("Unnamed")))
                    for c in df.columns]
            return df

        t = _flat(t)
        scale = self._rf_scale(" | ".join(str(c) for c in t.columns))
        cols_by_year: Dict[str, str] = {}
        asof: Dict[str, str] = {}
        for c in t.columns[1:]:
            m = re.search(r"(\w{3}\.?\s+\d{1,2},\s*)(\d{4})", str(c))
            if m:
                y = m.group(2)
                if y not in cols_by_year:      # first column per year = primary unit
                    cols_by_year[y] = c
                    asof[y] = m.group(1) + y
        years = sorted(cols_by_year, reverse=True)
        if not years:
            return None
        lbl_col = t.columns[0]

        # Shape B (2026-10-30 review fix, P5): calendar-year ROWS.
        # RIG's 'Debt (Maturities) (Details)' lists the ladder as one row
        # per calendar year (2026, 2027, ..., Thereafter) under balance-
        # sheet-date COLUMNS - the mirror image of the bucket-header
        # presentation (Shape A, NVO). The old parser expected Shape A
        # only: the year rows failed the bond/lease/loan/total label
        # filter and everything collapsed into one 'As of balance sheet
        # date' aggregate bucket ($5.69B principal, no ladder).
        _year_rows: List[Dict[str, Any]] = []
        _shape_b_group = ""
        for _, row in t.iterrows():
            lbl = str(row.get(lbl_col, "")).strip()
            if not lbl or lbl.endswith("[line items]"):
                continue
            _is_year = re.fullmatch(r"(?:19|20)\d{2}", lbl) is not None
            _is_thereafter = "thereafter" in lbl.lower()
            if _is_year or _is_thereafter:
                v_new = self._rf_val(row.get(cols_by_year[years[0]]))
                v_old = (self._rf_val(row.get(cols_by_year[years[1]]))
                         if len(years) > 1 else None)
                if v_new is not None or v_old is not None:
                    _year_rows.append({
                        "bucket": lbl,
                        "item": "Scheduled maturities (principal)",
                        "v_latest": v_new * scale if v_new is not None else None,
                        "v_prior": v_old * scale if v_old is not None else None})
                continue
            if not _shape_b_group and not any(
                    self._rf_val(row.get(cols_by_year[y])) is not None
                    for y in years):
                _shape_b_group = lbl
        if len(_year_rows) >= 2:
            # Validation gate (P5): >= 2 year buckets, else it is the
            # aggregate-only stub shape, not a ladder.
            if _shape_b_group:
                for r in _year_rows:
                    r["item"] = _shape_b_group
            return {"asof": asof.get(years[0], years[0]),
                    "asof_prior": (asof.get(years[1], years[1])
                                   if len(years) > 1 else None),
                    "rows": _year_rows}

        bucket = "As of balance sheet date"
        group = ""
        rows: List[Dict[str, Any]] = []
        for _, row in t.iterrows():
            lbl = str(row.get(lbl_col, "")).strip()
            if not lbl or lbl.endswith("[line items]"):
                continue
            has_val = any(self._rf_val(row.get(cols_by_year[y])) is not None
                          for y in years)
            if not has_val:
                if "|" in lbl:
                    left, right = (s.strip() for s in lbl.split("|", 1))
                    if "year" in right.lower():
                        bucket = right
                    group = left
                elif "year" in lbl.lower():
                    bucket = lbl
                else:
                    group = lbl            # new instrument group (bucket unchanged:
                                        # buckets switch only on '... year' headers)
                continue
            if not re.search(r"(?i)bond|lease|borrow|loan|^total", lbl):
                continue
            v_new = self._rf_val(row.get(cols_by_year[years[0]]))
            v_old = (self._rf_val(row.get(cols_by_year[years[1]]))
                     if len(years) > 1 else None)
            if v_new is None and v_old is None:
                continue
            item = f"{group}: {lbl}" if group else lbl
            rows.append({"bucket": bucket, "item": item,
                         "v_latest": v_new * scale if v_new is not None else None,
                         "v_prior": v_old * scale if v_old is not None else None})
        # Validation gate (P5, 2026-10-30): fewer than 2 distinct buckets
        # means the table parsed into a single aggregate bucket - the stub
        # shape. Return None (render_filing_notes then surfaces the
        # not-machine-readable gap) instead of shipping a misleading
        # aggregate as if it were a ladder.
        if not rows or len({r["bucket"] for r in rows}) < 2:
            return None
        return {"asof": asof.get(years[0], years[0]),
                "asof_prior": asof.get(years[1], years[1]) if len(years) > 1 else None,
                "rows": rows}

    # ═══════════════════════════════════════════════════════════════════
    # Convertible Debt Context (Issue 2 fix, 2026-10-28)
    # ═══════════════════════════════════════════════════════════════════

    @cached_method()
    def _extract_convertible_note_details(self) -> Optional[Dict[str, Any]]:
        """Extract face value, conversion price, coupon, maturity and other
        context for convertible notes from the latest filing's XBRL data.

        Standard XBRL debt-instrument concepts are queried and filtered to
        rows labeled "Convertible" so non-convertible debt (e.g. Sweetwater
        bond loan) is excluded. Concepts that are convertible by definition
        (ConvertibleLongTermNotesPayable, ConvertibleDebtFairValueDisclosures,
        ProceedsFromConvertibleDebt) keep every row — the concept itself is
        the filter.

        Period consistency (fix #5, 2026-10-30): the latest filing's XBRL
        facts include COMPARATIVE periods, so a convert retired mid-window
        still carries facts at its old instants (SOUN's FY2025 10-K holds
        the $121.5M 'Amelia Debt' face at instant 2024-08-06; that note is
        not on the FY2025 balance sheet). Facts count as outstanding only
        when dated at the filing's current period end (the balance-sheet
        date the report renders). Convertible facts that exist ONLY at
        older dates return ``stale=True`` with their last-dated values, so
        the renderer shows them as retired/absent — never as outstanding
        debt. A face value wildly exceeding the extracted total_debt is
        flagged for verification instead of presented as clean.

        Returns ``None`` if no convertible-note facts are found.
        """

        def _rows_at(df: Optional[pd.DataFrame], end: Optional[str]) -> pd.DataFrame:
            """Rows whose period instant / end matches ``end`` (all rows
            when ``end`` is None — no reference date available)."""
            if df is None:
                return pd.DataFrame()
            if end is None or df.empty:
                return df
            m = None
            for c in ("period_instant", "period_end"):
                if c in df.columns:
                    mm = df[c].astype(str).str.startswith(end, na=False)
                    m = mm if m is None else (m | mm)
            if m is None:
                return df
            return df[m] if m.any() else df.iloc[0:0]

        def _last_dated(df: Optional[pd.DataFrame]) -> Optional[str]:
            """Newest period instant / end present in the frame."""
            if df is None or df.empty:
                return None
            cands = []
            for c in ("period_instant", "period_end"):
                if c in df.columns:
                    cands += [s for s in df[c].astype(str).tolist()
                              if s and s != "nan"]
            return max(cands) if cands else None

        for form in ("10-K", "10-Q"):
            try:
                filings = _company_filings(
                    self._company, form, min_count=1)
                if not filings:
                    continue
                f = filings[0]
                # B5: share the parsed XBRL with the statement stitch /
                # cover-shares / segment consumers instead of paying a new
                # Filing.obj() -> Financials -> XBRL.from_filing parse here.
                # Financials.extract(f) is exactly
                # Financials(XBRL.from_filing(f)), so the facts are identical.
                xb = _get_xbrl_for_filing(f)
                if xb is None:
                    continue
                facts = xb.facts

                # Reference date: the filing's current period end — the
                # balance-sheet date. Facts dated before it belong to
                # comparative periods (possibly retired instruments).
                # Neither Filing nor TenK/TenQ has 'period'/'report_date';
                # only period_of_report exists on both, so this loop is
                # unchanged by reading the Filing directly.
                ref_end = None
                for _attr in ("period", "report_date", "period_of_report"):
                    _v = getattr(f, _attr, None)
                    if _v is None:
                        continue
                    try:
                        ref_end = (_v.strftime("%Y-%m-%d")
                                   if hasattr(_v, "strftime") else str(_v)[:10])
                    except Exception:
                        ref_end = None
                    if ref_end:
                        break
                if ref_end is None:
                    try:
                        _srs = self._get_metrics_series()
                        ref_end = _srs[0].record.period_end if _srs else None
                    except Exception:
                        ref_end = None

                def _query_concept(concept_name: str) -> Optional[pd.DataFrame]:
                    try:
                        result = facts.get_facts_by_concept(concept_name)
                        if result is None:
                            return None
                        df = result.to_dataframe() if hasattr(result, 'to_dataframe') else result
                        if isinstance(df, pd.DataFrame) and not df.empty:
                            return df
                    except Exception:
                        pass
                    return None

                def _conv_rows(df: Optional[pd.DataFrame],
                               convertible_concept: bool = False) -> pd.DataFrame:
                    if df is None or df.empty:
                        return pd.DataFrame()
                    if convertible_concept:
                        return df
                    if 'label' not in df.columns:
                        return pd.DataFrame()
                    # Fix #5 (2026-10-30): NO whole-frame fallback — a row
                    # not labeled convertible/exchangeable is not a
                    # convertible (SOUN's 'Amelia Debt' $121.5M face and the
                    # 14% 'Secured Debt' rate leaked in through the old
                    # `else df` fallback and rendered as a live convert;
                    # the fallback also mispaired RIG's $500M 7.875%
                    # SENIOR note face with the exchangeable bond's $3.44
                    # conversion price). 'exchangeable' included: Transocean
                    # and other issuers label convertible bonds 'Exchangeable'.
                    lbl = df['label'].astype(str)
                    mask = (lbl.str.contains('convertible', case=False, na=False)
                            | lbl.str.contains('exchangeable', case=False, na=False))
                    return df[mask]

                conv_payable = _conv_rows(_query_concept("us-gaap:ConvertibleLongTermNotesPayable"), True)
                face_df = _conv_rows(_query_concept("us-gaap:DebtInstrumentFaceAmount"))
                carry_df = _conv_rows(_query_concept("us-gaap:DebtInstrumentCarryingAmount"))
                disc_df = _conv_rows(_query_concept("us-gaap:DebtInstrumentUnamortizedDiscountPremiumNet"))
                conv_price_df = _conv_rows(_query_concept("us-gaap:DebtInstrumentConvertibleConversionPrice1"))
                conv_ratio_df = _conv_rows(_query_concept("us-gaap:DebtInstrumentConvertibleConversionRatio1"))
                stated_rate_df = _conv_rows(_query_concept("us-gaap:DebtInstrumentInterestRateStatedPercentage"))
                eff_rate_df = _conv_rows(_query_concept("us-gaap:DebtInstrumentInterestRateEffectivePercentage"))
                term_df = _conv_rows(_query_concept("us-gaap:DebtInstrumentTerm"))
                fair_value_df = _conv_rows(_query_concept("us-gaap:ConvertibleDebtFairValueDisclosures"), True)
                proceeds_df = _conv_rows(_query_concept("us-gaap:ProceedsFromConvertibleDebt"), True)

                if (conv_payable.empty and face_df.empty
                        and carry_df.empty and stated_rate_df.empty
                        and fair_value_df.empty):
                    continue

                # ── Current-period frames (balance-sheet-dated only) ──
                cur = {"payable": _rows_at(conv_payable, ref_end),
                       "face": _rows_at(face_df, ref_end),
                       "carry": _rows_at(carry_df, ref_end),
                       "disc": _rows_at(disc_df, ref_end),
                       "price": _rows_at(conv_price_df, ref_end),
                       "ratio": _rows_at(conv_ratio_df, ref_end),
                       "rate": _rows_at(stated_rate_df, ref_end),
                       "eff": _rows_at(eff_rate_df, ref_end),
                       "term": _rows_at(term_df, ref_end),
                       "fv": _rows_at(fair_value_df, ref_end),
                       "proceeds": _rows_at(proceeds_df, ref_end)}

                # Stale detection: convertible facts exist in the filing
                # but NONE at the current balance-sheet date → comparative-
                # period artifact (retired / paid off), not outstanding.
                stale = (not any(not cur[k].empty for k in
                                ("payable", "face", "carry", "rate"))
                         and any(not _df.empty for _df in
                                 (conv_payable, face_df, carry_df)))

                if stale:
                    # Present the retired instrument's LAST-dated facts as
                    # historical context — flagged, never as live debt.
                    last_end = max([e for e in (
                        _last_dated(conv_payable), _last_dated(face_df),
                        _last_dated(carry_df), _last_dated(stated_rate_df)) if e],
                        default=None)
                    _src = {"payable": conv_payable, "face": face_df,
                            "carry": carry_df, "disc": disc_df,
                            "price": conv_price_df, "ratio": conv_ratio_df,
                            "rate": stated_rate_df, "eff": eff_rate_df,
                            "term": term_df, "fv": fair_value_df,
                            "proceeds": proceeds_df}
                    for k in cur:
                        cur[k] = _rows_at(_src[k], last_end)
                    details: Dict[str, Any] = {"stale": True,
                                              "stale_asof": last_end,
                                              "asof": ref_end}
                else:
                    details = {"stale": False, "asof": ref_end}

                def _amt(df: pd.DataFrame) -> Optional[float]:
                    """Per-instrument AMOUNT at one date: instruments sum;
                    duplicate (label, value) contexts of the same instrument
                    collapse. (Was iloc[0]: first row only, no aggregation,
                    no date check.)"""
                    if df is None or df.empty:
                        return None
                    col = 'numeric_value' if 'numeric_value' in df.columns else 'value'
                    if col not in df.columns:
                        return None
                    pairs = set()
                    for _, r in df.iterrows():
                        v = pd.to_numeric(r.get(col), errors='coerce')
                        if pd.notna(v):
                            pairs.add((str(r.get('label', '')), float(v)))
                    return sum(v for _, v in pairs) if pairs else None

                # Instrument pairing (fix #5 refinement): attributes
                # (rate / conversion price / ratio) must describe the SAME
                # instrument as the extracted amounts — rows whose label
                # matches the payable/carrying/face labels win. A
                # current-dated attribute frame can hold SEVERAL
                # instruments (a convert settled mid-year alongside the
                # one still outstanding) and iloc[0] can grab the wrong
                # instrument's rate or price.
                _pair_labels = set()
                for _k in ("payable", "carry", "face"):
                    if cur.get(_k) is not None and not cur[_k].empty \
                            and "label" in cur[_k].columns:
                        _pair_labels |= set(cur[_k]["label"].astype(str))

                def _attr(df: pd.DataFrame,
                          prefer: Optional[set] = None) -> Optional[float]:
                    """Per-instrument ATTRIBUTE (rate / price / ratio):
                    first value at the selected date; rows whose label
                    matches the amount-bearing instrument win first."""
                    if df is None or df.empty:
                        return None
                    if prefer and "label" in df.columns:
                        _hit = df[df["label"].astype(str).isin(prefer)]
                        for col in ('numeric_value', 'value'):
                            if col in _hit.columns:
                                vals = pd.to_numeric(_hit[col], errors='coerce').dropna()
                                if not vals.empty:
                                    return float(vals.iloc[0])
                    for col in ('numeric_value', 'value'):
                        if col in df.columns:
                            vals = pd.to_numeric(df[col], errors='coerce').dropna()
                            if not vals.empty:
                                return float(vals.iloc[0])
                    return None

                def _attr_str(df: pd.DataFrame) -> Optional[str]:
                    if df is None or df.empty:
                        return None
                    for col in ('value', 'string_value'):
                        if col in df.columns:
                            val = df[col].dropna()
                            if not val.empty:
                                s = str(val.iloc[0])
                                if s and s != 'nan':
                                    return s
                    return None

                details["carrying_value"] = _amt(cur["payable"]) or _amt(cur["carry"])
                details["face_value"] = _amt(cur["face"])
                details["unamortized_discount"] = _amt(cur["disc"])
                details["conversion_price"] = _attr(cur["price"], _pair_labels)
                details["conversion_ratio"] = _attr(cur["ratio"], _pair_labels)
                details["coupon_rate"] = _attr(cur["rate"], _pair_labels)
                details["effective_rate"] = _attr(cur["eff"], _pair_labels)
                details["term_raw"] = _attr_str(cur["term"])
                details["fair_value"] = _amt(cur["fv"])
                details["proceeds"] = _amt(cur["proceeds"])

                # Magnitude cross-check (fix #5): a current-dated face value
                # wildly above the extracted total_debt means the balance-
                # sheet extraction missed the row OR the fact is not real
                # outstanding debt — flag it, never present it as clean.
                if not stale:
                    try:
                        _srs = self._get_metrics_series()
                        _td = _srs[0].v("total_debt") if _srs else None
                    except Exception:
                        _td = None
                    _face = details.get("face_value")
                    if (_td is not None and _face is not None and _td >= 0
                            and _face > _td * 5 and _face - _td > 5e7):
                        details["face_vs_debt_note"] = (
                            f"Face value ${_face/1e6:.1f}M far exceeds extracted "
                            f"total debt ${_td/1e6:.1f}M — either the balance-"
                            f"sheet extraction missed this instrument or the "
                            f"fact is not current outstanding debt; verify in "
                            f"the debt note.")

                term_raw = details.get("term_raw")
                if term_raw:
                    m = re.match(r'P(\d+)Y', term_raw)
                    if m:
                        yrs = int(m.group(1))
                        details["term_years"] = yrs
                        details["term_display"] = f"{yrs} year{'s' if yrs != 1 else ''}"

                return details
            except Exception as e:
                logger.debug("Convertible note extraction failed: %s", e)
                continue
        return None

    @cached_method()
    def get_potential_dilution(self) -> Dict[str, Any]:
        """fix #7 (2026-10-30): AGGREGATED potential share dilution.

        The convertible-note extractor (above) covers convert shares only;
        warrants, options and RSUs live in the EPS note's anti-dilutive
        table, which for loss-making issuers lists EVERY potentially
        issuable instrument (GAAP excludes all of it as anti-dilutive —
        SOUN FY2025: 24.66M shares = 5.4% of the base; RIG FY2025:
        102M exchangeable-bond shares + 8M share-based awards).

        Sources, merged without double counting:
          1. anti-dilutive share-count table — parsed from the latest
             10-K's EPS/loss-per-share note R-file (text blob: the
             rendered table arrives as a single cell). The filer's own
             'Total' row is used when present; otherwise components are
             summed. Rows labeled convertible/exchangeable count once
             here OR via the face-math below — the filing's own share
             count wins when available.
          2. outstanding-convert face math (face / conversion price) as
             the fallback for converts when the note table carries none
             of them; stale/retired converts never count (fix #5).

        Everything is an UPPER BOUND (floor basis): no treasury-stock-
        method offset, no exercise-proceeds netting, no anti-dilution
        filtering. Returns {total_shares, pct, so, so_basis, components,
        eps_floor, eps_floor_basis, source} — total_shares is None when
        nothing resolves (clean issuers render no section).
        """
        out: Dict[str, Any] = {"total_shares": None, "pct": None, "so": None,
                              "so_basis": None, "components": [],
                              "eps_floor": None, "eps_floor_basis": None,
                              "source": None}

        # ── share base (same fallback chain as the convert section) ──
        so = self.get_company_info().get("shares_outstanding") or None
        so_basis = "shares outstanding"
        if not so or so <= 0:
            try:
                _cov = self._get_cover_page_shares()
                if _cov and _cov > 0:
                    so, so_basis = float(_cov), "cover-page shares outstanding"
            except Exception:
                pass
        if not so or so <= 0:
            try:
                _srd = self._get_metrics_series()
                _d = _srd[0].v("diluted_shares") if _srd else None
                if _d and _d > 0:
                    so, so_basis = float(_d), "diluted shares (weighted average)"
            except Exception:
                pass
        out["so"], out["so_basis"] = so, so_basis

        # ── 1. anti-dilutive table from the EPS note R-file ──────
        note_rows: List[Dict[str, Any]] = []
        scale = 1.0
        try:
            df = None
            for _pat in ("Net Loss Per Share", "Loss Per Share",
                          "Earnings Per Share", "Income Per Share",
                          "Net Income Per Share", "Per Share"):
                df = self._fetch_filing_report(_pat)
                if df is not None:
                    break
            if df is not None:
                # R-file text blobs carry invisible characters (RIG's note
                # has zero-width spaces between every label and number,
                # which broke every regex match). Strip joiners, normalize
                # NB/thin spaces to plain spaces.
                text = " ".join(str(x) for x in df.values.flatten()
                                if str(x) != "nan")
                text = re.sub(r"[\u200b\u200c\u200d\u2060\ufeff]", "", text)
                text = re.sub(r"[\u00a0\u202f\u2009]", " ", text)
                kw = re.search(r"anti-?dilutive", text, re.I)
                if kw:
                    if re.search(r"in millions", text, re.I):
                        scale = 1e6   # RIG: '(in millions, except per share)'
                    sec = text[kw.start():]
                    # Truncate at the narrative that follows the table
                    # (SOUN: 'The table above does not include: (i) ...'
                    # matched as an instrument row otherwise).
                    _end = re.search(
                        r"The table above|does not include|The shares issued|"
                        r"outstanding as of|\(a\)For the year|were "
                        r"anti-?dilutive since|The Company", sec, re.I)
                    if _end:
                        sec = sec[:_end.start()]
                    # Label + one-or-more share counts (adjacent or spaced).
                    # Grouped numbers (24,660,465) split correctly even when
                    # concatenated without separators; '—' is a zero cell.
                    pair_re = re.compile(
                        r"([A-Za-z][A-Za-z0-9 ()/&,'’\.-]{3,60}?)"
                        r"((?:(?:\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d+(?:\.\d+)?|\s?—\s?)[ ]?){1,6})")
                    skip_lbl = re.compile(
                        r"year ended|months ended|per share|weighted average|"
                        r"shares outstanding|net loss|net income|effect of|"
                        r"numerator|denominator|the following|as of the|"
                        r"attributable", re.I)
                    keep_lbl = re.compile(
                        r"total|warrant|option|award|rsu|restricted|"
                        r"share-based|stock-based|contingently|convertible|"
                        r"exchangeable|preferred|bond|note|debt", re.I)
                    num_re = re.compile(
                        r"\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d+(?:\.\d+)?|—")
                    for mt in pair_re.finditer(sec):
                        lbl = mt.group(1).strip(" .,;:—-")
                        nums = num_re.findall(mt.group(2))
                        if not nums or skip_lbl.search(lbl) \
                                or not keep_lbl.search(lbl):
                            continue
                        val = None
                        for n in nums:
                            if n == "—":
                                val = 0.0        # zero in the latest column
                                break
                            v = float(n.replace(",", ""))
                            if len(n) == 4 and "." not in n and 1990 < v < 2100:
                                continue          # stray year header
                            val = v
                            break
                        if val is None:
                            continue
                        note_rows.append({"label": lbl[:60], "shares": val * scale,
                                          "convert": bool(re.search(
                                              r"convertible|exchangeable", lbl, re.I))})
        except Exception as e:
            logger.debug("anti-dilutive note parse failed: %s", e)

        # ── 2. outstanding-convert face math (fix #5 stale rules) ──
        conv_shares = 0.0
        try:
            conv = self._extract_convertible_note_details()
            if conv and not conv.get("stale"):
                fv = conv.get("face_value")
                cp = conv.get("conversion_price")
                cr = conv.get("conversion_ratio")
                if fv is not None:
                    if cp is not None and cp > 0:
                        conv_shares = fv / cp
                    elif cr is not None:
                        conv_shares = fv * cr
                        if so and so > 0 and conv_shares > so:
                            conv_shares = fv * cr / 1000.0  # per $1,000 basis
        except Exception as e:
            logger.debug("convert share math failed: %s", e)

        # ── 3. merge: note table's own Total row wins for the non-convert
        # part; convert rows are counted exactly once (filing count
        # preferred, face math as fallback) ─────────────────────────
        note_convert = sum(r["shares"] for r in note_rows if r["convert"])
        note_total = next((r["shares"] for r in note_rows
                           if r["label"].lower().startswith("total")), None)
        if note_total is not None:
            note_other = max(0.0, note_total - note_convert)
        else:
            note_other = sum(r["shares"] for r in note_rows
                             if not r["convert"] and not r["label"].lower().startswith("total"))
        convert_component = note_convert if note_convert > 0 else conv_shares
        total = note_other + convert_component

        if total <= 0:
            return out
        if so and so > 0 and total > 5.0 * so:
            # implausible parse (mis-tokenized table) — do not surface
            logger.debug("potential dilution %s > 5x share base — dropped", total)
            return out

        out["total_shares"] = total
        out["source"] = ("anti-dilutive EPS note"
                         + (" + convert face math" if conv_shares and convert_component == conv_shares
                            else ""))
        for r in note_rows:
            if r["shares"] and not r["label"].lower().startswith("total"):
                out["components"].append({"label": r["label"], "shares": r["shares"]})
        if convert_component > 0 and convert_component == conv_shares \
                and conv_shares > 0:
            out["components"].append(
                {"label": "Convertible/exchangeable debt (face ÷ conversion price)",
                 "shares": conv_shares})
        if so and so > 0:
            out["pct"] = total / so * 100

        # fully-diluted EPS floor on the latest annual period
        try:
            _srs = self._get_metrics_series()
            _pm = _srs[0] if _srs else None
            if _pm is not None:
                _ni = _pm.v("net_income")
                _dil = _pm.v("diluted_shares")
                _pref = _pm.v("preferred_dividends") or 0.0
                if _ni is not None and _dil and _dil > 0:
                    out["eps_floor"] = (_ni - _pref) / (_dil + total)
                    out["eps_floor_basis"] = (
                        "net income" + (" less preferred dividends" if _pref else "")
                        + f" ÷ (diluted {_dil/1e6:.1f}M + potential "
                          f"{total/1e6:.1f}M shares)")
        except Exception as e:
            logger.debug("EPS floor computation failed: %s", e)
        return out

    @cached_method()
    def get_narrative_flags(self) -> Dict[str, Any]:
        """fix #10 phase-1 (2026-10-30): narrative going-concern scan.

        XBRL carries no usable going-concern tag for most filers, so the
        phase-1 signal is a bounded full-text scan of the LATEST 10-K and
        10-Q primary documents (edgartools streams the document text —
        typically 0.5-1.1MB).

        Detection (low false positives by design):
          - co-occurrence of 'substantial doubt' AND 'going concern'
            within one sentence of each other, PLUS a STRONG (current-tense)
            phrase — 'there is/was substantial doubt', 'raises/raised
            substantial doubt', 'substantial doubt exists'. Risk-factor
            boilerplate alone ('could raise substantial doubt...') is
            recorded as doubt_level='conditional_only' and never alerts
            (RGTI-style hypotheticals are not a going-concern opinion).
          - mitigation: alleviat*/mitigat* near 'substantial doubt' marks
            the doubt as addressed by management's plan — still reported
            (the filing discloses it), but severity drops from HIGH to
            MEDIUM and the report says the plan appears to alleviate it.

        Empirical anchors: FFAI 10-K (filed 2026-03-31) - 21 'substantial
        doubt' hits, current-level doubt; SOUN FY2025 10-K - a 'Going
        Concern' note but ZERO 'substantial doubt' hits (doubt resolved)
        - no flag; AAPL - none.

        Phase 2 (later): covenant-violation and subsequent-events scans;
        both need targeted note parsing, not whole-text grep.
        """
        out: Dict[str, Any] = {"going_concern": None, "scanned": []}

        def _scan(text: str) -> Optional[Dict[str, Any]]:
            """Phrase scan for one document's text (rules unchanged)."""
            low = text.lower()
            sd = low.count("substantial doubt")
            gc = low.count("going concern")
            if sd == 0 or gc == 0:
                return None
            # strong (current-tense) doubt phrases
            strong = len(re.findall(
                r"there (?:is|was|exists|existed) substantial doubt"
                r"|(?:raises|raised|has raised)[^.]{0,120}substantial doubt"
                r"|substantial doubt[^.]{0,120}(?:exists|existed)",
                low))
            if strong == 0:
                # conditional risk-factor boilerplate only — record,
                # never alert
                return {
                    "substantial_doubt_hits": sd,
                    "going_concern_hits": gc,
                    "doubt_level": "conditional_only",
                    "alleviated": None, "snippet": None,
                }
            alleviated = bool(re.search(
                r"(?:alleviat\w*|mitigat\w*|dispel\w*)[^.]{0,140}substantial doubt"
                r"|substantial doubt[^.]{0,140}(?:alleviat\w*|mitigat\w*)",
                low))
            i = low.find("substantial doubt")
            snippet = " ".join(text[max(0, i - 150):i + 260].split())[:320]
            return {
                "substantial_doubt_hits": sd,
                "going_concern_hits": gc,
                "doubt_level": "current", "alleviated": alleviated,
                "snippet": snippet,
            }

        for form in ("10-K", "10-Q"):
            try:
                filings = _company_filings(
                    self._company, form, min_count=1)
                if not filings:
                    continue
                f = filings[0]
                filed = str(getattr(f, "filing_date", "") or "")[:10]

                # Anchor-first (2026-11-10): the going-concern note is also
                # rendered as an R-file (tens of KB). When that table alone
                # carries a CURRENT-tense doubt, the 0.5-1.1 MB primary
                # document never has to be streamed. Anything less than a
                # current hit falls through to the full-text scan, so
                # detection is never weakened.
                if form == "10-K":
                    anchor = self._fetch_filing_report("Going Concern")
                    if anchor is not None and not anchor.empty:
                        anchor_text = " ".join(
                            str(v) for v in anchor.astype(str).values.ravel())
                        res = _scan(anchor_text)
                        if res is not None and res.get("doubt_level") == "current":
                            out["scanned"].append(f"{form} {filed}")
                            out["going_concern"] = {**res, "form": form,
                                                    "filed": filed}
                            break

                try:
                    text = f.text()          # EntityFiling.text() streams
                except TypeError:
                    text = getattr(f.obj(), "text", None) or ""
                if not text:
                    continue
                out["scanned"].append(f"{form} {filed}")
                res = _scan(text)
                if res is None:
                    continue
                out["going_concern"] = {**res, "form": form, "filed": filed}
                if res.get("doubt_level") == "current":
                    break           # 10-K preferred; stop at the first hit
            except Exception as e:
                logger.debug("narrative scan failed (%s): %s", form, e)
        return out
