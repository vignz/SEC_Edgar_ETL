"""
fin_checks.py
=============
Phase 6 (2026-11-23): the validation / invariant-checks layer split out of
fin_metrics — balance-sheet identity, cross-path consistency, the CHK*
invariant suite, data-quality null reporting, and failure summarization.
Pure relocation; behavior/output unchanged. Imports the types/constants it
checks against from fin_metrics (which re-exports these names at its foot,
after they are defined — same pattern as the analyzer mixins).
"""

from __future__ import annotations

from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

from .fin_metrics import (
    BS_IDENTITY_ABS_TOL_USD, BS_IDENTITY_REL_TOL, CHK07_ROUNDING_ABS_TOL_USD,
    REL_TOLERANCE, EXPLICIT_INTEREST_EXPENSE_TAGS,
    DataInconsistencyError, MetricValue, PeriodMetrics, Unit, _avg,
)


def cross_check_series(concept: str, path_a: str, series_a: Dict[str, float],
                      path_b: str, series_b: Dict[str, float]) -> None:
    """Raise DataInconsistencyError naming both source paths when the same
    concept/period diverges by more than REL_TOLERANCE."""
    for period in sorted(set(series_a) & set(series_b)):
        a, b = series_a[period], series_b[period]
        denom = max(abs(a), abs(b), 1.0)
        if abs(a - b) > REL_TOLERANCE * denom:
            raise DataInconsistencyError(
                f"{concept} for period {period}: '{path_a}' reports {a} but "
                f"'{path_b}' reports {b} (divergence > {REL_TOLERANCE:.1%})")


def check_balance_sheet_identity(pm: PeriodMetrics) -> Optional[Dict[str, str]]:
    """A = L + E (+ NCI when present) within max(1e6, 0.1% of A).

    Two-stage check (generic for all filers):
      1. |A - L - E|  — holds when equity already includes NCI (IFRS
         filers whose equity resolves via ifrs-full_Equity, or filers
         with no NCI at all).  This is the only stage for the majority
         of issuers.
      2. |A - L - E - NCI| — tried only when stage 1 fails and NCI is
         non-null.  US-GAAP StockholdersEquity excludes NCI, so the
         redeemable and non-redeemable NCI components sit outside both
         L and E.  Adding them bridges the identity for filers like
         UBER that present "Total liabilities, redeemable
         non-controlling interests and equity".

    fix #9 (2026-10-30) added two mezzanine stages:
      2b. |A - L - E - NCI - mezzanine| — filers with BOTH redeemable NCI
          and temporary equity.
      3.  |A - L - E - mezzanine| — SPAC common subject to possible
          redemption / redeemable preferred in temporary equity. This is
          a STRUCTURAL EXCEPTION, not an accounting inconsistency; the
          mezzanine_equity leaf lets the identity bridge and the report
          surfaces the exception explicitly (SOUN FY2021: $133.0M).

    Returns an inconsistency record or None.
    """
    a, l, e = pm.v("total_assets"), pm.v("total_liabilities"), pm.v("stockholders_equity")
    if None in (a, l, e):
        return None
    tol = max(BS_IDENTITY_ABS_TOL_USD, BS_IDENTITY_REL_TOL * a)  # type: ignore[operator]
    residual = abs(a - l - e)  # type: ignore[operator]
    if residual <= tol:
        return None  # stage 1 passes (no NCI, or equity already includes NCI)
    # Stage 2: try bridging with NCI (US-GAAP filers whose equity excludes NCI)
    nci_r = pm.v("redeemable_nci")
    nci_nr = pm.v("nonredeemable_nci")
    nci_total = (nci_r or 0.0) + (nci_nr or 0.0)
    mezz = pm.v("mezzanine_equity")
    if nci_total > 0:
        residual_nci = abs(a - l - e - nci_total)  # type: ignore[operator]
        if residual_nci <= tol:
            return None  # stage 2 passes — NCI bridges the gap
        # Stage 2b (fix #9): NCI AND mezzanine can both sit outside
        # permanent equity — try the combined bridge before failing.
        if mezz is not None and mezz > 0:
            if abs(a - l - e - nci_total - mezz) <= tol:  # type: ignore[operator]
                return None
        return {
            "check": "balance_sheet_identity",
            "period": pm.record.period_end,
            "message": (f"|A - L - E - NCI| = {residual_nci:,.0f} exceeds tolerance "
                        f"{tol:,.0f} (A={a:,.0f}, L={l:,.0f}, E={e:,.0f}, "
                        f"NCI={nci_total:,.0f})"),
            "severity": "ERROR",
        }
    # Stage 3 (fix #9): mezzanine / temporary equity — SPAC redemption
    # common and redeemable preferred outside permanent equity. A
    # STRUCTURAL EXCEPTION, not an inconsistency: bridge and let the
    # report label it (SOUN FY2021: residual $133.0M == mezzanine).
    if mezz is not None and mezz > 0:
        if abs(a - l - e - mezz) <= tol:  # type: ignore[operator]
            return None
    return {
        "check": "balance_sheet_identity",
        "period": pm.record.period_end,
        "message": (f"|A - L - E| = {residual:,.0f} exceeds tolerance "
                    f"{tol:,.0f} (A={a:,.0f}, L={l:,.0f}, E={e:,.0f})"),
        "severity": "ERROR",
    }


# ================================================================
# Derived metrics — THE single set of formula definitions
# ================================================================



NULL_REASON_DESCRIPTIONS: Dict[str, str] = {
    "MISSING_TAG": "tag not found in filing (XBRL tag chain has no match)",
    "NOT_REPORTED": "company does not disclose this concept (genuinely absent from all periods)",
    "MAPPED_TO_OTHER_INCOME": "candidate matched 'Other income/(expense), net' — rejected as not a true interest tag",
    "AMBIGUOUS_TAG": "multiple conflicting values for the same tag/period",
    "NOT_APPLICABLE": "concept does not apply to this issuer/period",
    "SECTOR": "ratio not meaningful for the issuer's sector (bank/REIT/insurance/utility/MLP profile); see the Sector Profile section",
    "INCONSISTENT_SOURCES": "two extraction paths disagree beyond tolerance",
    "PERIOD_NOT_FILED": "period exists but this concept was not reported in it",
    "NOT_DERIVABLE": "a required input to the derivation formula is null",
    "MISSING_DA": "depreciation & amortization not on the cash-flow statement",
    "MISSING_PRIOR_PERIOD": "average-balance metric needs a prior period that is unavailable",
    "EXTRACTION_FAILED": "tag exists in the filing but value could not be extracted (e.g. dimensional XBRL context, segment data)",
    "DISTORTED_DENOMINATOR": "net invested capital collapsed (excess cash exceeds debt+equity shell); roic_net suppressed, roic_gross unaffected",
}


def data_quality_block(series: Sequence[PeriodMetrics]) -> Dict[str, Any]:
    """Every null leaf with its reason and attempted tags."""
    nulls: List[Dict[str, Any]] = []
    for pm in series:
        for name, mv in pm.m.items():
            if mv.value is None and mv.null_reason is not None:
                nulls.append({
                    "field": name,
                    "period_end": mv.period_end,
                    "null_reason": mv.null_reason.value,
                    "null_description": NULL_REASON_DESCRIPTIONS.get(
                        mv.null_reason.value, mv.null_reason.value),
                    "attempted_tags": list(mv.attempted_tags) or [mv.source_tag or ""],
                })
    return {"null_count": len(nulls), "nulls": nulls}


def _isnull(v: Any) -> bool:
    """None or NaN — pandas to_dict() turns None into NaN for float cols."""
    return v is None or (isinstance(v, float) and v != v)


# ======================================================================
# Item 2 — P0 invariant suite (run, never hard-code the counts)
# ======================================================================

def _ratio_or_none(a: Optional[float], b: Optional[float]) -> Optional[float]:
    return None if (a is None or b is None or b == 0) else a / b


def _growth_frac(cur: Optional[float], prev: Optional[float]) -> Optional[float]:
    r = _ratio_or_none(cur, prev)
    return None if r is None else r - 1


# Percent-type metrics with a direct fractional recompute (pm, prior) ->
# fraction. CHK12 enforces ONE storage scale per period (all ~1x or all
# ~100x) — mixing them is the "margins print 46.9052 while OpCF/NI prints
# 0.9953" class of bug.
PERCENT_RECOMPUTES = (
    ("gross_margin", lambda pm, pr: _ratio_or_none(pm.v("gross_profit"), pm.v("revenue"))),
    ("operating_margin", lambda pm, pr: _ratio_or_none(pm.v("operating_income"), pm.v("revenue"))),
    ("net_margin", lambda pm, pr: _ratio_or_none(pm.v("net_income"), pm.v("revenue"))),
    ("ebitda_margin", lambda pm, pr: _ratio_or_none(pm.v("ebitda"), pm.v("revenue"))),
    ("fcf_margin", lambda pm, pr: _ratio_or_none(pm.v("free_cash_flow"), pm.v("revenue"))),
    ("roa", lambda pm, pr: None if pr is None else _ratio_or_none(
        pm.v("net_income"), _avg(pm.v("total_assets"), pr.v("total_assets")))),
    ("roe", lambda pm, pr: None if pr is None else _ratio_or_none(
        pm.v("net_income"), _avg(pm.v("stockholders_equity"), pr.v("stockholders_equity")))),
    ("net_income_growth", lambda pm, pr: None if pr is None else
        _growth_frac(pm.v("net_income"), pr.v("net_income"))),
    ("share_count_effect", lambda pm, pr: None if pr is None else
        _growth_frac(pr.v("diluted_shares"), pm.v("diluted_shares"))),
    ("effective_tax_rate", lambda pm, pr: _ratio_or_none(
        pm.v("income_tax_expense"), pm.v("pretax_income"))),
)

# Growth-table label -> typed series concept (CHK09/CHK10).
GROWTH_CONCEPTS = {
    "Revenue": "revenue", "Net Income": "net_income",
    "Operating Income": "operating_income", "Gross Profit": "gross_profit",
    "Total Assets": "total_assets", "Total Equity": "stockholders_equity",
}

def run_invariant_checks(series: Sequence[PeriodMetrics], entity: str = "",
                          growth_table=None) -> Dict[str, Any]:
    """Item 2 — the P0 invariant suite, per period (and per company when
    called per issuer). Tolerance: 0.5% relative or a small rounding floor.

    Returns {"failures": [...], "skipped": [...], "passed": n, "total": n}.
    Every entry: {check_id, severity, entity, period, expected, actual,
    message}. A check that cannot run because an input is null is recorded
    as SKIPPED(reason) — never as PASS.

    CHK11 (insider summary totals vs detail) lives in fin_signals beside
    the canonical transaction list; CHK14 (peer rows) is run per-peer by
    compare_peers via this same function.
    """
    # Memo (2026-11-10): one report calls the suite 2-3x per company
    # (header, data-quality section, JSON build) with the same series and
    # growth table. The memo hangs off the first PeriodMetrics object, so
    # it dies with the series and never keys on a recycled id(). Callers
    # only read the result (verified at all call sites).
    _sig = None
    if series:
        try:
            _sig = (
                entity,
                None if not growth_table else tuple(
                    (str(r.get("Metric")), r.get("Current"), r.get("Previous"),
                     r.get("YoY Change (%)"), r.get("CAGR (%)"))
                    for r in growth_table),
            )
        except Exception:
            _sig = None
    if _sig is not None:
        _memo = getattr(series[0], "_invariant_memo", None)
        if _memo is not None and _sig in _memo:
            return _memo[_sig]

    failures: List[Dict[str, Any]] = []
    skipped: List[Dict[str, Any]] = []
    passed = 0

    def fail(check_id, period, expected, actual, message, severity="P0",
             operands=None):
        record = {"check_id": check_id, "severity": severity,
                  "entity": entity, "period": period,
                  "expected": expected, "actual": actual,
                  "message": message}
        if operands is not None:
            # Additive diagnostics: the operand leaf values the check
            # compared. Emitted only by checks that name their operands.
            record["operands"] = operands
        failures.append(record)

    def skip(check_id, period, reason):
        skipped.append({"check_id": check_id, "severity": "SKIPPED",
                        "entity": entity, "period": period,
                        "expected": None, "actual": None,
                        "message": f"SKIPPED({reason})"})

    def close(a: float, b: float, rel: float = REL_TOLERANCE, floor: float = 1.0) -> bool:
        return abs(a - b) <= max(rel * max(abs(a), abs(b)), floor)

    for i, pm in enumerate(series):
        p = pm.record.period_end
        prior = series[i + 1] if i + 1 < len(series) else None  # latest-first

        # CHK01: interest_coverage should be positive when operating
        # income is positive.  A negative coverage is structurally
        # legitimate for loss-making companies (EBIT < 0) — skip, not fail.
        ic = pm.v("interest_coverage")
        oi_for_chk = pm.v("operating_income")
        if ic is None:
            skip("CHK01_COVERAGE_POSITIVE", p, "interest_coverage is null")
        elif oi_for_chk is not None and oi_for_chk < 0:
            skip("CHK01_COVERAGE_POSITIVE", p,
                 "operating_income < 0 — coverage structurally negative")
        elif ic <= 0:
            fail("CHK01_COVERAGE_POSITIVE", p, "> 0", f"{ic:.4f}",
                 f"interest_coverage {ic:.4f} must be positive when present")
        else:
            passed += 1

        # CHK02: interest_expense >= 0 and != (pretax - operating) unless
        # it came from an explicit interest tag
        ie = pm.v("interest_expense")
        if ie is None:
            skip("CHK02_INTEREST_EXPENSE_SANITY", p, "interest_expense is null")
        else:
            pt, oi = pm.v("pretax_income"), pm.v("operating_income")
            src = str((pm.m.get("interest_expense") or MetricValue(None, Unit.USD)).source_tag or "")
            explicit = (not src.startswith("statement:")) and any(
                t in src for t in EXPLICIT_INTEREST_EXPENSE_TAGS)
            residual = (pt - oi) if (pt is not None and oi is not None) else None
            suspicious = (residual is not None and not explicit
                          and close(ie, residual))
            if ie < 0:
                fail("CHK02_INTEREST_EXPENSE_SANITY", p, ">= 0", f"{ie:,.0f}",
                     "interest_expense must be stored as a positive magnitude")
            elif suspicious:
                fail("CHK02_INTEREST_EXPENSE_SANITY", p,
                     "!= pretax_income - operating_income", f"{ie:,.0f}",
                     "interest_expense equals the pretax-minus-operating "
                     "residual from a non-explicit tag (likely Other income)")
            else:
                passed += 1

        # CHK03: pretax - tax == net income. Issuers whose pretax tag
        # EXCLUDES equity-method income (AMZN-style face: pretax ->
        # equity-method activity, net of tax -> tax -> NI) bridge exactly
        # through the equity_method_income leaf; the bridged identity must
        # still hold to the same 0.5% tolerance or the check fails.
        pt, tx, ni = pm.v("pretax_income"), pm.v("income_tax_expense"), pm.v("net_income")
        if pt is None or ni is None:
            skip("CHK03_PRETAX_MINUS_TAX_EQUALS_NI", p, "null input(s) among pretax/NI")
        elif tx is None:
            # No-tax filer: income_tax_expense is null because the issuer
            # files no tax line (0% tax).  Treat tax = 0 and verify
            # pretax ~ NI.  This catches pretax-derivation errors where
            # non-operating items are dropped from the formula.
            if close(pt, ni):
                passed += 1
            else:
                fail("CHK03_PRETAX_MINUS_TAX_EQUALS_NI", p,
                     f"{ni:,.0f}", f"{pt:,.0f}",
                     "pretax_income != net_income (no tax filed -- pretax "
                     "should equal NI for a no-tax filer; derived pretax "
                     "may be dropping non-operating items)")
        else:
            em = pm.v("equity_method_income")
            nci_i = pm.v("nci_income")
            plain = close(pt - tx, ni)
            bridged = (not plain and em is not None
                       and close(pt - tx + em, ni))
            # NCI income bridge: when the pretax tag includes NCI (e.g.
            # UBER's ...BeforeIncomeTaxesMinorityInterestAndIncomeLoss-
            # FromEquityMethodInvestments), NI to parent = pretax - tax
            # + equity_method_income - nci_income.  Two tiers handle the
            # combinations of equity-method + NCI presence.
            if not plain and not bridged:
                bridged_em_nci = (em is not None and nci_i is not None
                                  and close(pt - tx + em - nci_i, ni))
                bridged_nci = (nci_i is not None
                               and close(pt - tx - nci_i, ni))
            else:
                bridged_em_nci = False
                bridged_nci = False
            if plain or bridged or bridged_em_nci or bridged_nci:
                passed += 1
            else:
                fail("CHK03_PRETAX_MINUS_TAX_EQUALS_NI", p,
                     f"{ni:,.0f}", f"{pt - tx:,.0f}",
                     "pretax_income - income_tax_expense != net_income beyond 0.5%")

        # CHK04: total_liabilities < total_assets (strict) unless equity <= 0
        a, l, e = pm.v("total_assets"), pm.v("total_liabilities"), pm.v("stockholders_equity")
        if None in (a, l, e):
            skip("CHK04_LIABILITIES_LT_ASSETS", p, "null input(s) among assets/liabilities/equity")
        elif l >= a and e > 0:
            fail("CHK04_LIABILITIES_LT_ASSETS", p, "total_liabilities < total_assets",
                 f"L={l:,.0f} >= A={a:,.0f}",
                 "total_liabilities must be strictly below total_assets when "
                 "equity > 0 (a combined Liabilities+Equity tag was likely mapped)")
        else:
            passed += 1

        # CHK05: balance-sheet identity A = L + E
        issue = check_balance_sheet_identity(pm)
        if issue is not None:
            fail("CHK05_BALANCE_SHEET_IDENTITY", p, "A == L + E (0.1% or $1M)",
                 issue.get("message", ""), issue.get("message", ""))
        elif None in (a, l, e):
            skip("CHK05_BALANCE_SHEET_IDENTITY", p, "null input(s) among assets/liabilities/equity")
        else:
            passed += 1

        # CHK06: free_cash_flow == operating_cash_flow - capex
        fcf, ocf, capex = (pm.v("free_cash_flow"), pm.v("operating_cash_flow"),
                           pm.v("capital_expenditures"))
        if None in (fcf, ocf, capex):
            skip("CHK06_FCF_IDENTITY", p, "null input(s) among FCF/OCF/capex")
        elif not close(fcf, ocf - capex):
            fail("CHK06_FCF_IDENTITY", p, f"{ocf - capex:,.0f}", f"{fcf:,.0f}",
                 "free_cash_flow != operating_cash_flow - capital_expenditures")
        else:
            passed += 1

        # CHK07: gross_profit == revenue - cost_of_revenue, compared with a
        # rounding tolerance — never exact equality, since reported figures
        # round to thousands/millions. cost_of_revenue is a positive
        # magnitude (sign-normalized at extraction), so a filer's deduction
        # presentation cannot flip the identity.
        rev, cogs, gp = pm.v("revenue"), pm.v("cost_of_revenue"), pm.v("gross_profit")
        if None in (rev, cogs, gp):
            skip("CHK07_GROSS_PROFIT_IDENTITY", p, "null input(s) among revenue/COGS/GP")
        elif not close(gp, rev - cogs, rel=1e-3, floor=CHK07_ROUNDING_ABS_TOL_USD):
            fail("CHK07_GROSS_PROFIT_IDENTITY", p, f"{rev - cogs:,.0f}", f"{gp:,.0f}",
                 f"gross_profit != revenue - cost_of_revenue beyond rounding "
                 f"tolerance (revenue={rev:,.0f}, cost_of_revenue={cogs:,.0f}, "
                 f"gross_profit={gp:,.0f})",
                 operands={"revenue": rev, "cost_of_revenue": cogs,
                           "gross_profit": gp,
                           "revenue_minus_cost_of_revenue": rev - cogs})
        else:
            passed += 1

        # CHK08: operating_income == gross_profit - (R&D + SG&A);
        # operating expenses (or others, e.g. restructuring) not disclosed
        # -> SKIPPED, not guessed
        oi_v, rd, sga = (pm.v("operating_income"),
                         pm.v("research_and_development_expense"),
                         pm.v("selling_general_and_admin_expense"))
        if None in (oi_v, gp, rd, sga):
            skip("CHK08_OPERATING_INCOME_IDENTITY", p,
                 "operating expenses (R&D and/or SG&A) not disclosed")
        elif not close(oi_v, gp - rd - sga):
            fail("CHK08_OPERATING_INCOME_IDENTITY", p, f"{gp - rd - sga:,.0f}", f"{oi_v:,.0f}",
                 "operating_income != gross_profit - (R&D + SG&A) beyond 0.5%")
        else:
            passed += 1

        # CHK12: unit consistency — every percent metric in ONE scale
        # (all fractions or all x100) within the period
        scale_obs: List[Tuple[str, float]] = []
        for _name, _fn in PERCENT_RECOMPUTES:
            _mv = pm.m.get(_name)
            if _mv is None or _mv.value is None:
                continue
            _frac = _fn(pm, prior)
            if _frac is None or _frac == 0:
                continue
            scale_obs.append((_name, _mv.value / _frac))
        if not scale_obs:
            skip("CHK12_UNIT_CONSISTENCY", p, "no recomputable percent metrics")
        else:
            ref = scale_obs[0][1]
            odd_scale = not (0.2 <= ref <= 500)  # sane ~1x or ~100x
            mixed = [(n, s) for n, s in scale_obs[1:]
                     if abs(s - ref) > max(0.05 * abs(ref), 0.05)]
            if odd_scale:
                fail("CHK12_UNIT_CONSISTENCY", p, "uniform percent scale (~1x or ~100x)",
                     f"first metric scale {ref:.2f}x",
                     "percent metrics are stored in an unexpected scale")
            elif mixed:
                detail = ", ".join(f"{n}={s:.2f}x" for n, s in mixed)
                fail("CHK12_UNIT_CONSISTENCY", p, f"uniform percent scale (~{ref:.0f}x)",
                     detail, "percent metrics mix fraction and x100 storage")
            else:
                passed += 1

        # CHK13: documented definitions — quick ratio, cash ratio, net debt
        cl = pm.v("current_liabilities")
        cash, ms = pm.v("cash_and_equivalents"), pm.v("marketable_securities_current")
        ar = pm.v("accounts_receivable_net")
        ca = pm.v("current_assets")
        inv_chk = pm.v("inventory_net")
        td = pm.v("total_debt")
        # Match derive_liquidity_ratios: when AR is null, the quick ratio
        # falls back to (CA - inventory) / CL (issue 2.5).  When AR is
        # present, the strict formula (cash + MS + AR) / CL is used.
        if ar is None and ca is not None and inv_chk is not None and cl is not None and cl != 0:
            _qr_expected = (ca - inv_chk) / cl
            _qr_doc = "(current_assets - inventory) / current_liabilities [AR-null fallback]"
        elif cash is not None and cl is not None and cl != 0:
            _qr_expected = (cash + (ms or 0.0) + (ar or 0.0)) / cl
            _qr_doc = "(cash + current marketable securities + net receivables) / current liabilities"
        else:
            _qr_expected = None
            _qr_doc = "(cash + current marketable securities + net receivables) / current liabilities"
        for cid, leaf, expected, doc in (
            ("CHK13_QUICK_RATIO_DEF", "quick_ratio",
             _qr_expected, _qr_doc),
            ("CHK13_CASH_RATIO_DEF", "cash_ratio",
             None if None in (cash, cl) or cl == 0 else cash / cl,
             "cash_and_equivalents / current liabilities"),
            ("CHK13_NET_DEBT_DEF", "net_debt",
             None if td is None else td
             - ((cash or 0) + (ms or 0) + (pm.v("marketable_securities_noncurrent") or 0)),
             "total_debt - (cash + current + non-current securities)"),
        ):
            stored = pm.v(leaf)
            if expected is None or stored is None:
                skip(cid, p, f"null input(s) for {leaf}")
                continue
            if not close(stored, expected, rel=REL_TOLERANCE, floor=1e-9):
                fail(cid, p, f"{expected:.6f} ({doc})", f"{stored:.6f}",
                     f"{leaf} deviates from its documented definition")
            else:
                passed += 1

    # CHK09/CHK10: growth-table recomputation (series-wide).
    # YoY is computed from the reported current/previous values in the
    # growth table itself; CAGR endpoints come from the series.
    anchor = series[0].record.period_end if series else ""
    if not growth_table:
        skip("CHK09_GROWTH_RECOMPUTE", anchor, "growth table not supplied")
        skip("CHK10_CAGR_EXPONENT", anchor, "growth table not supplied")
    else:
        for row in growth_table:
            label = str(row.get("Metric", ""))
            cur, prev, yoy = row.get("Current"), row.get("Previous"), row.get("YoY Change (%)")
            if _isnull(cur) or _isnull(prev) or _isnull(yoy) or prev == 0:
                continue  # nothing claimed -> nothing to verify
            # Must match _yoy_change: ((cur - prev) / abs(prev)) * 100.
            # Using cur/abs(prev)-1 diverges when prev < 0 (sign flip).
            expected = ((cur - prev) / abs(prev)) * 100
            if not close(expected, yoy, rel=REL_TOLERANCE, floor=0.05):
                fail("CHK09_GROWTH_RECOMPUTE", anchor, f"{expected:.2f}%", f"{yoy:.2f}%",
                     f"{label}: YoY change != (current/previous - 1) * 100")
            else:
                passed += 1
        for row in growth_table:
            label = str(row.get("Metric", ""))
            cagr = row.get("CAGR (%)")
            concept = GROWTH_CONCEPTS.get(label)
            if _isnull(cagr) or concept is None or len(series) < 2:
                continue
            cur_v, old_v = series[0].v(concept), series[-1].v(concept)
            if cur_v is None or old_v is None or old_v <= 0:
                skip("CHK10_CAGR_EXPONENT", anchor, f"series endpoints for {label} unavailable")
                continue
            years = len(series) - 1  # n periods -> n-1 years
            expected = ((cur_v / old_v) ** (1.0 / years) - 1) * 100
            cumulative = (cur_v / old_v - 1) * 100
            # With only 2 periods (years == 1) cumulative growth IS the
            # correct CAGR — only flag exponent misuse when years > 1.
            if years > 1 and close(cagr, cumulative, rel=0.01, floor=0.05):
                fail("CHK10_CAGR_EXPONENT", anchor, f"{expected:.2f}%/yr", f"{cagr:.2f}%",
                     f"{label}: CAGR equals cumulative growth ({cumulative:.2f}%); "
                     "exponent must be 1/(periods-1)")
            elif not close(cagr, expected, rel=0.02, floor=0.1):
                fail("CHK10_CAGR_EXPONENT", anchor, f"{expected:.2f}%/yr", f"{cagr:.2f}%",
                     f"{label}: CAGR != (end/start)^(1/(periods-1)) - 1")
            else:
                passed += 1

    result = {"failures": failures, "skipped": skipped, "passed": passed,
              "total": passed + len(failures) + len(skipped)}
    if _sig is not None and series:
        try:
            memo = getattr(series[0], "_invariant_memo", None)
            if memo is None:
                memo = {}
                series[0]._invariant_memo = memo
            memo[_sig] = result
        except Exception:
            pass
    return result


def _normalize_issue(issue: Dict[str, str], entity: str) -> Dict[str, Any]:
    """Inline-deriver issues share the failure schema of the suite."""
    norm: Dict[str, Any] = dict(issue)
    check = norm.pop("check", None)
    norm.setdefault("check_id", check or norm.get("check_id") or "INLINE")
    norm.setdefault("severity", "P0")
    norm.setdefault("entity", entity)
    norm.setdefault("period", "")
    norm.setdefault("expected", None)
    norm.setdefault("actual", None)
    norm.setdefault("message", "")
    return norm


def checks_report_block(series: Sequence[PeriodMetrics], entity: str = "",
                        growth_table=None) -> Dict[str, Any]:
    """Full transparency block: failures, skipped (with reasons), counts."""
    return run_invariant_checks(series, entity=entity, growth_table=growth_table)



def inconsistencies_block(series: Sequence[PeriodMetrics], entity: str = "",
                          growth_table=None) -> List[Dict[str, Any]]:
    """Item 2: the report's inconsistency list comes from RUNNING the P0
    invariant suite (plus any inline deriver findings), never a hard-coded
    count. Returns failures only; skipped checks live in checks_report_block."""
    out: List[Dict[str, Any]] = []
    for pm in series:
        out.extend(_normalize_issue(i, entity) for i in pm.inconsistencies)
    out.extend(run_invariant_checks(series, entity=entity,
                                    growth_table=growth_table)["failures"])
    return out


# ======================================================================
# CHK14 — failure deduplication + summarization
# ======================================================================
# NOTE: the former peer-table masking path ('n/a (failed CHKxx)') is
# removed by design: a failing check must flag, never overwrite the metric
# value it validated. The raw value always renders; the check outcome is
# reported in the report's data-quality section only (see compare_peers /
# to_llm_text in stock_financial_analyzer).


def dedupe_failures(failures: Iterable[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Drop exact duplicate failure records (entity, check, period,
    message). Re-running the suite or re-counting a company must not
    repeat entries; genuine per-period repetitions are distinct records
    and survive."""
    seen: set = set()
    out: List[Dict[str, Any]] = []
    for f in failures:
        key = (str(f.get("entity", "")), str(f.get("check_id", "")),
               str(f.get("period", "")), str(f.get("message", "")))
        if key in seen:
            continue
        seen.add(key)
        out.append(f)
    return out


def summarize_failures(failures: Iterable[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Collapse deduplicated failures to one record per (check_id,
    message) with the affected periods aggregated — repeated 'duplicate
    entries' become a single line listing every period."""
    out: Dict[Tuple[str, str], Dict[str, Any]] = {}
    for f in dedupe_failures(failures):
        key = (str(f.get("check_id", "")), str(f.get("message", "")))
        rec = out.get(key)
        if rec is None:
            rec = {"check_id": key[0], "message": key[1],
                   "entity": f.get("entity", ""), "periods": [], "count": 0}
            out[key] = rec
        period = str(f.get("period", ""))
        if period and period not in rec["periods"]:
            rec["periods"].append(period)
        rec["count"] += 1
    return sorted(out.values(), key=lambda r: r["check_id"])


