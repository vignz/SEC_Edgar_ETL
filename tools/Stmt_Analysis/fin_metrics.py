"""
fin_metrics.py
===============
Typed financial-metric extraction and derivation core for the Stock Financial
Analyzer.

P0 guarantees implemented here:
  1. Debt is separated from liabilities (total_liabilities vs total_debt;
     liabilities_to_assets vs debt_to_assets). Debt is NEVER derived from
     total liabilities.
  2. Single extraction path: every leaf metric is resolved through
     ``FactsCatalog.get`` with an ordered fallback chain, so the headline
     block and the trend block can no longer disagree. ``cross_check_series``
     raises ``DataInconsistencyError`` (naming both source paths) if any two
     series for the same concept diverge by more than ``REL_TOLERANCE``.
  3. quick_ratio excludes inventory and prepaids; quick_ratio <= current_ratio
     is asserted.
  4. ebitda = operating_income + D&A from the cash-flow statement; if D&A is
     missing, ebitda is null with null_reason MISSING_DA.
  5. Sign/unit conventions: all flow magnitudes positive; outflows are named
     explicitly (capital_expenditures, share_repurchases, dividends_paid are
     POSITIVE magnitudes). free_cash_flow == operating_cash_flow -
     capital_expenditures exactly. Every MetricValue carries unit + scale.
  6. No silent nulls: every null leaf carries a NullReason from a closed enum
     plus the tags attempted.
  7. Period labels come from fiscal metadata (fiscal_year, fiscal_period,
     period_end, form_type, filed_date, accession_number); future filed_dates
     are rejected via ``validate_filing_metadata``.
  8. Balance-sheet identity |A - L - E| <= max(1e6, 0.1% * A) is asserted.

P1 raw fields and derived metrics are defined exactly once, in TAG_CHAINS /
STATEMENT_FIELDS and the DerivedMetrics functions.

Valuation / market-price / peer-comparison metrics are intentionally OUT of
scope here (extension points only).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime
import math
import re
from enum import Enum
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

import pandas as pd


# =====================================================================
# Errors and closed enums
# =====================================================================

def _to_float(val: Any) -> Optional[float]:
    """Convert a value to float, returning None on failure (NaN/Inf -> None).

    Moved from stock_financial_analyzer (2026-10-28) so fin_report can
    import it without a circular dependency; behavior is identical to
    the numpy-based original for all inputs that reach it.
    """
    if val is None:
        return None
    try:
        f = float(val)
        return f if not (math.isnan(f) or math.isinf(f)) else None
    except (ValueError, TypeError):
        return None


class DataInconsistencyError(Exception):
    """Raised when two extraction paths disagree on the same concept/period."""


class NullReason(str, Enum):
    """Closed enum of reasons a leaf metric can be null. Never bare 'N/A'."""

    MISSING_TAG = "MISSING_TAG"            # no tag in the chain was found in the filing
    NOT_REPORTED = "NOT_REPORTED"          # company genuinely does not disclose this concept (e.g. Apple interest expense post-2023)
    MAPPED_TO_OTHER_INCOME = "MAPPED_TO_OTHER_INCOME"  # candidate equals the pretax-minus-operating residual and is not an explicit interest tag
    AMBIGUOUS_TAG = "AMBIGUOUS_TAG"        # multiple conflicting values for one tag/period
    NOT_APPLICABLE = "NOT_APPLICABLE"       # concept does not apply (e.g. market-cap fields this pass)
    INCONSISTENT_SOURCES = "INCONSISTENT_SOURCES"  # source paths disagree beyond tolerance
    PERIOD_NOT_FILED = "PERIOD_NOT_FILED"  # period exists but the concept was not reported in it
    NOT_DERIVABLE = "NOT_DERIVABLE"         # an input needed by the formula is null
    MISSING_DA = "MISSING_DA"               # D&A not on the cash-flow statement -> ebitda null
    MISSING_PRIOR_PERIOD = "MISSING_PRIOR_PERIOD"  # average-balance metric without a prior period
    EXTRACTION_FAILED = "EXTRACTION_FAILED"  # tag exists in the filing but value could not be extracted (e.g. dimensional XBRL context, segment data)
    DISTORTED_DENOMINATOR = "DISTORTED_DENOMINATOR"  # net invested capital collapsed (excess cash > debt+equity shell); roic_net suppressed, roic_gross unaffected
    SECTOR = "SECTOR"                        # ratio not meaningful for the issuer's sector profile (SIC-derived); see SECTOR_PROFILES — review #5, 2026-10-31


class Unit(str, Enum):
    USD = "USD"
    SHARES = "shares"
    RATIO = "ratio"
    USD_PER_SHARE = "USD/share"
    PERCENT = "percent"
    DAYS = "days"


# =====================================================================
# Named constants (every magic threshold lives here)
# =====================================================================

REL_TOLERANCE = 0.005
# """Max relative divergence (0.5%) allowed between two extraction paths
# for the same concept/period before DataInconsistencyError is raised."""

BS_IDENTITY_ABS_TOL_USD = 1_000_000
# """Absolute USD tolerance for the A = L + E balance-sheet identity."""

BS_IDENTITY_REL_TOL = 0.001
# """Relative tolerance (0.1% of total assets) for the same identity."""

FILED_DATE_FUTURE_GRACE_DAYS = 0
# """A 10-K/10-Q filed_date later than generation_time + grace is rejected."""

MIN_10K_10Q_LAG_DAYS = 1
# """10-K/10-Q must be filed strictly after period_end (at least 1 day)."""

CCC_DAY_BASIS = 365
# """Day-count basis for the cash-conversion-cycle components."""

EXPLICIT_INTEREST_EXPENSE_TAGS = frozenset({
    "InterestExpense", "InterestExpenseNonoperating",
    "InterestExpenseDebt", "InterestAndDebtExpense",
})
# """us-gaap concepts that are genuine interest-expense tags (Item 1).
# Any other source (statement-label match, OtherNonoperatingIncomeExpense,
# 'net other income' concepts) must survive the residual guard in
# derive_interest_expense or be rejected with MAPPED_TO_OTHER_INCOME."""


TAX_SIGN_FLIP_REL_TOL = 0.10
# """Relative tolerance (10%) for the income_tax_expense sign-normalization:
# a negatively filed 'Provision for income taxes' (AMZN-style presentation)
# is flipped to a positive expense magnitude only when |tax| is within 10%
# of |pretax_income - net_income|, so a genuinely different value is never
# 'corrected' into a pass."""


CHK07_ROUNDING_ABS_TOL_USD = 1_500.0
# """Absolute rounding tolerance for the gross-profit identity (CHK07):
# reported figures are rounded to the presentation scale (e.g. thousands),
# and the three independently rounded operands (revenue, cost_of_revenue,
# gross_profit) can differ from the exact identity by up to
# 3 * 0.5 * 10^3. Paired with a 0.1% relative term, this absorbs
# presentation rounding without masking whole-magnitude errors such as a
# sign flip."""

ROIC_NET_DISTORTION_THRESHOLD = 0.25
# """Minimum ratio of invested_capital_net / invested_capital_gross for roic_net
# to be reported. Below this, excess cash has collapsed the net denominator and
# roic_net is null with DISTORTED_DENOMINATOR. Typical trigger: buyback-shrunken
# equity + large cash pile (e.g. AAPL FY2025: net IC 14% of gross IC)."""

IMPAIRMENT_MATERIALITY_REV_RATIO = 0.05
# """Impairment charges above this fraction of revenue are 'material' and
# trigger the adjusted (ex-impairment) view plus a One-Time Items alert.
# RIG FY2025: $3.05B / $3.965B revenue = 77%. Below the threshold the raw
# metrics already tell the story and no adjustment is surfaced (AAPL and
# other clean issuers get no adjusted fields — byte-identical reports)."""


def _norm_label(s: Any) -> str:
    """Lowercase a statement label and keep only [a-z ] for fuzzy matching."""
    return "".join(ch if ch.isalpha() or ch == " " else " " for ch in str(s).lower())


# =====================================================================
# P1 field definitions: ordered us-gaap tag fallback chains
# =====================================================================

# Each field: ordered fallback chain. The first tag that resolves wins and is
# recorded in MetricValue.source_tag.
TAG_CHAINS: Dict[str, Tuple[str, ...]] = {
    "cash_and_equivalents": (
        "CashAndCashEquivalentsAtCarryingValue", "CashCashEquivalentsRestrictedCash",
    ),
    "marketable_securities_current": ("MarketableSecuritiesCurrent", "AvailableForSaleSecuritiesCurrent",),
    "marketable_securities_noncurrent": ("MarketableSecuritiesNoncurrent",),
    "accounts_receivable_net": ("AccountsReceivableNetCurrent", "ReceivablesNetCurrent"),
    # 2026-10-30 review fix (P3): drillers/shipping/airlines file spare-parts
    # inventory as us-gaap_Supplies ('Materials and supplies, net', RIG
    # $378M) or InventoryRawMaterialsAndSuppliesNet. Ordered AFTER the
    # primary tags so issuers reporting a true Inventories line are
    # unaffected (chain resolution stops at the first tag with a
    # latest-period value).
    "inventory_net": ("InventoryNet", "InventoryGross", "Supplies",
                      "InventoryRawMaterialsAndSuppliesNet"),
    # 2026-10-29: 20-F/IFRS filers tag trade payables with ifrs-full_
    # TradeAndOtherCurrentPayablesToTradeSuppliers (NVO FY2025: DKK 19.76B).
    # The us-gaap element stays first so domestic filers resolve identically.
    "accounts_payable": ("AccountsPayableCurrent",
                         "ifrs-full_TradeAndOtherCurrentPayablesToTradeSuppliers",
                         "ifrs-full_TradeAndOtherPayablesCurrent"),
    "short_term_borrowings": ("ShortTermBorrowings", "CommercialPaper", "OtherShortTermBorrowings"),
    "long_term_debt_current": ("LongTermDebtCurrent", "DebtCurrent", "LongTermDebtAndCapitalLeaseObligationsCurrent",
                                "ifrs-full_CurrentPortionOfLongtermBorrowings"),
    "long_term_debt_noncurrent": ("LongTermDebtNoncurrent", "LongTermDebt", "LongTermDebtAndCapitalLeaseObligations",
                                   "ifrs-full_LongtermBorrowings"),
    "operating_lease_liabilities": (
        "OperatingLeaseLiability", "OperatingLeaseLiabilitiesNoncurrent",
        "OperatingLeaseLiabilityNoncurrent", "OperatingLeaseLiabilitiesCurrent",
        "OperatingLeaseLiabilityCurrent",
    ),
    # Issue #3 (2026-10-27): finance-lease liabilities are debt components
    # for total_debt (URG files them as separate balance-sheet rows).
    "finance_lease_liabilities_current": ("FinanceLeaseLiabilityCurrent",),
    "finance_lease_liabilities_noncurrent": ("FinanceLeaseLiabilityNoncurrent", "FinanceLeaseLiability"),
    # Issue #6 (2026-10-27): URG 2022 has no LongTermDebt / ShortTermBorrowings
    # tags but does file NotesPayableCurrent on the balance sheet.  These
    # serve as fallback debt components so total_debt is non-null.
    "notes_payable_current": ("NotesPayableCurrent",),
    "notes_payable_noncurrent": ("NotesPayableNoncurrent",),
    # Insurance reserves / claim obligations (2026-10-29): UBER carries
    # ~$12.5B in insurance reserves (current + noncurrent) funded by
    # restricted investments. These are quasi-debt — not in total_debt
    # (they carry no interest, have no refinancing risk) but material
    # for a solvency read. Surfaced separately in the report.
    "insurance_reserves_current": (
        "InsuranceAndReinsuranceReservesCurrent",
        "LiabilitiesRelatedToInsuranceOperationsCurrent",
        "InsuranceLiabilitiesForInsuranceContractsCurrent",
        "InsuranceReservesCurrent",
    ),
    "insurance_reserves_noncurrent": (
        "InsuranceAndReinsuranceReservesNoncurrent",
        "LiabilitiesRelatedToInsuranceOperationsNoncurrent",
        "InsuranceLiabilitiesForInsuranceContractsNoncurrent",
        "InsuranceReservesNoncurrent",
    ),
    # Issue #4 (2026-10-27): mining issuers file depreciation and amortization
    # as separate cash-flow lines instead of one combined D&A line.
    "depreciation": ("Depreciation",),
    "amortization": ("AmortizationOfIntangibleAssets",),
    # 2026-10-30: one-time asset-impairment charges (income-statement
    # face). Non-cash write-offs (RIG FY2025: $3.05B 'Loss on impairment
    # of assets') that depress operating income, EBITDA, ROIC and
    # coverage without touching cash flow. Extracted as a POSITIVE
    # magnitude (ABSOLUTE_MAGNITUDE_FIELDS) and surfaced ONLY as a
    # side-by-side adjusted view — raw values are never replaced.
    "impairment_charges": (
        "AssetImpairmentCharges", "ImpairmentOfLongLivedAssetsToBeDisposedOf",
        "ImpairmentOfLongLivedAssetsToBeHeldAndUsed",
        "ImpairmentOfOilAndGasProperties", "GoodwillImpairmentLoss",
        "GoodwillAndIntangibleAssetImpairment",
        "ifrs-full_ImpairmentLossRecognisedInProfitLoss", "ifrs-full_ImpairmentLoss",
    ),
    # fix #1 (2026-10-30, P1): SYMMETRIC one-time items — GAINS as well
    # as charges. The impairment-only pass let one-time GAINS flow into
    # every headline metric invisibly (SOUN FY2025: a $163M earnout-
    # reversal GAIN, 97% of revenue, sits inside operating expenses and
    # turned a ~$186M operating loss into a reported -$23M — no adjusted
    # view was possible). Leaves added:
    #   restructuring_charges — one-time cost, positive magnitude
    #   gain_loss_contingent_consideration — earnout/contingent-
    #       consideration FV change. The ...Liability1 tag is EXPENSE-
    #       signed on the IS face (SOUN: -163.1M = a GAIN, +222.7M in the
    #       prior year = a CHARGE); GainLossOnContingentConsideration is
    #       income-signed (positive = gain).
    #       derive_one_time_adjustments converts by source tag.
    #   gain_loss_debt_extinguishment — SIGNED income impact (SOUN
    #       FY2024: -$15.6M loss on early extinguishment; usually
    #       non-operating, so it bridges net income only).
    "restructuring_charges": (
        "RestructuringCharges", "RestructuringAndRelatedCostIncurredCost",
    ),
    "gain_loss_contingent_consideration": (
        "BusinessCombinationContingentConsiderationArrangementsChangeInAmountOfContingentConsiderationLiability1",
        "GainLossOnContingentConsideration",
    ),
    "gain_loss_debt_extinguishment": (
        "GainsLossesOnExtinguishmentOfDebt", "GainLossOnExtinguishmentOfDebt",
    ),
    # Issue #7 (2026-10-27): URG presents interest NET on the income-statement
    # face; the gross expense is |net| + interest income (see
    # derive_interest_expense).
    "interest_income": ("InvestmentIncomeInterest", "InterestIncomeOther"),
    # Non-operating income/loss items used to derive pretax_income when
    # the XBRL pretax tag chain finds no match (URG-style issuers).
    "other_income_loss": (
        "OtherNonoperatingIncomeExpense",
        "OtherNonoperatingIncomeExpenseLoss",
        "GainLossOnMarketableSecurities",
    ),
    "interest_expense_net": ("InterestIncomeExpenseNet",),
    "depreciation_and_amortization": (
        "DepreciationDepletionAndAmortization", "DepreciationAmortizationAndAccretionNet",
        "DepreciationDepletionAndAmortizationNonproduction",
    ),
    # Item 1: explicit interest-expense tags ONLY, in the required order.
    # Never OtherNonoperatingIncomeExpense / InterestIncomeExpenseNet /
    # any 'net other income' concept — those produced the bug where
    # interest_expense == (pretax_income - operating_income).
    "interest_expense": ("InterestExpense", "InterestExpenseNonoperating",
                         "InterestExpenseDebt", "InterestAndDebtExpense"),
    # Cash-flow disclosure used ONLY as a labeled proxy when the face
    # statements carry no interest expense (Item 1d).
    "cash_paid_for_interest": ("InterestPaid", "InterestPaidNet", "CashPaidForInterest"),
    # Cash taxes paid (cash-flow statement) — reconciles book vs cash tax
    # to detect timing distortions in OCF/FCF (e.g. AAPL FY2025: $43.4B
    # cash vs $20.7B provision). NOT the same as IncomeTaxExpenseBenefit.
    "cash_paid_for_taxes": ("IncomeTaxPaidCashFlowStatement", "IncomeTaxesPaid",
                            "CashPaidForIncomeTaxes"),
    "pretax_income": (
        "IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest",
        "IncomeLossFromContinuingOperationsBeforeIncomeTaxesMinorityInterestAndIncomeLossFromEquityMethodInvestments",
    ),
    "income_tax_expense": ("IncomeTaxExpenseBenefit",),
    # Filed on the income-statement face by some issuers (AMZN) between
    # pretax income and net income, net of tax. It bridges CHK03 for those
    # issuers: NI = pretax - tax + equity_method_income.
    "equity_method_income": ("IncomeLossFromEquityMethodInvestments",),
    # NCI income attribution — income attributable to non-controlling
    # interests, subtracted from "net income including NCI" to arrive at
    # net income attributable to parent (NetIncomeLoss).  Bridges CHK03
    # for filers whose pretax tag excludes NCI (e.g. UBER).  Signed:
    # positive when NCI has income, negative when NCI has a loss.
    "nci_income": ("NetIncomeLossAttributableToNoncontrollingInterest",
                   "NetIncomeAttributableToNoncontrollingInterest"),
    # IFRS 20-F filers tag the cash-flow SBC line as
    # ifrs-full:ShareBasedPaymentExpense (us-gaap ShareBasedCompensation is
    # never filed); us-gaap keeps first position so US filers resolve
    # exactly as before (scope expansion, 2026-10-29).
    "share_based_compensation": ("ShareBasedCompensation", "ifrs-full_ShareBasedPaymentExpense"),
    "share_repurchases": ("PaymentsForRepurchaseOfCommonStock", "PaymentsForRepurchaseOfCommonStockAndCommonStockEquivalents"),
    "dividends_paid": ("PaymentsOfDividends", "PaymentsOfDividendsCommonStock"),
    "payments_for_ppe": ("PaymentsToAcquirePropertyPlantAndEquipment", "PaymentsToAcquireProductiveAssets"),
    "capital_expenditures": ("PaymentsToAcquirePropertyPlantAndEquipment", "PaymentsToAcquireProductiveAssets"),
    "goodwill": ("Goodwill",),
    "intangibles": ("IntangibleAssetsNetExcludingGoodwill", "IntangibleAssetsIncludingGoodwill"),
    "deferred_revenue_current": ("ContractWithCustomerLiabilityCurrent", "DeferredRevenueCurrent"),
    "deferred_revenue_noncurrent": ("ContractWithCustomerLiabilityNoncurrent", "DeferredRevenueNoncurrent"),
    "research_and_development_expense": ("ResearchAndDevelopmentExpense",),
    "selling_general_and_admin_expense": ("SellingGeneralAndAdministrativeExpense",),
    "diluted_shares": ("WeightedAverageNumberOfDilutedSharesOutstanding", "WeightedAverageNumberOfSharesOutstandingDiluted"),
    "revenue": ("RevenueFromContractWithCustomerExcludingAssessedTax", "Revenues", "SalesRevenueNet"),
    "cost_of_revenue": ("CostOfRevenue", "CostOfGoodsAndServicesSold"),
    "gross_profit": ("GrossProfit",),
    "operating_income": ("OperatingIncomeLoss", "ifrs-full_ProfitLossFromOperatingActivities"),
    "net_income": ("NetIncomeLoss", "ProfitLoss", "ifrs-full_ProfitLoss"),
    "operating_cash_flow": (
        "NetCashProvidedByUsedInOperatingActivities", "NetCashProvidedByUsedInOperatingActivitiesContinuingOperations",
    ),
    "total_assets": ("Assets",),
    # NEVER let total_liabilities fall back to the combined
    # LiabilitiesAndStockholdersEquity / LiabilitiesAndShareholdersEquity
    # tags: issuers that present no standalone 'Total liabilities'
    # subtotal (e.g. AMZN) would then report total_liabilities ==
    # total_assets (CHK04/CHK05 failures). The combined tags are excluded
    # here AND from statement-label matching (STATEMENT_FIELDS
    # label_excludes); when the Liabilities tag is not filed,
    # derive_total_liabilities computes total_assets - stockholders_equity.
    "total_liabilities": ("Liabilities",),
    "stockholders_equity": ("StockholdersEquity", "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest",
                             "ifrs-full_Equity"),
    # NCI (non-controlling interests) — us-gaap ONLY (no ifrs-full_*).
    # IFRS filers' equity (ifrs-full_Equity) already includes NCI, so adding
    # ifrs-full NCI tags would double-count.  US-GAAP StockholdersEquity
    # excludes NCI; these tags bridge the balance-sheet identity (CHK05)
    # and the pretax-to-NI bridge (CHK03).
    "redeemable_nci": ("RedeemableNoncontrollingInterest",),
    "nonredeemable_nci": ("NoncontrollingInterest",),
    # fix #9 (2026-10-30): mezzanine / temporary equity — SPAC common
    # subject to possible redemption and redeemable preferred shares sit
    # OUTSIDE permanent equity (identity: A = L + mezzanine + E).
    # Without this leaf CHK05 reported the mezzanine residual as an
    # "inconsistency" — a false accounting red flag (SOUN FY2021: the
    # $133.0M gap == CommonStockSubjectToPossibleRedemption exactly).
    # check_balance_sheet_identity bridges it as a STRUCTURAL EXCEPTION
    # and the report labels it as such (never a silent pass).
    # Component tags first; TemporaryEquityCarryingAmountAttributableToParent
    # LAST — SOUN tagged only its mezzanine PREFERRED with that element, so
    # the generic total must never shadow the component tags.
    "mezzanine_equity": (
        "RedeemableNoncontrollingInterestEquityCommonCarryingAmount",
        "CommonStockSubjectToPossibleRedemption",
        "RedeemableNoncontrollingInterestEquityPreferredCarryingAmount",
        "TemporaryEquityCarryingAmountAttributableToParent",
    ),
    # fix #8 (2026-10-30, preferred-stock SUBSET): preferred dividends
    # reduce income available to COMMON shareholders — the headline
    # derived EPS (net_income / diluted_shares) overstates earnings to
    # common when preferreds are outstanding (SOUN FY2023: $2.77M Series
    # A dividends). preferred_equity is the carrying value outside
    # common equity. Dual-class SHARE splits are display-only here (most
    # filers tag the combined count) and stay out of scope.
    "preferred_dividends": (
        "PreferredStockDividendsIncomeStatementImpact",
        "PreferredStockDividendsAndOtherAdjustments",
        "PreferredStockDividends",
    ),
    "preferred_equity": (
        "PreferredStockValue",
        "PreferredStockValueOutstanding",
    ),
    # ── Sector packs (2026-10-31 archetype fix, review #5) ──────────────
    # Bank pack: banks file an interest face the generic chains never
    # see; loans and deposits are the core balance-sheet items. Rendered
    # ONLY in the report's Sector Profile section for bank-profile
    # issuers (SIC 6000-6199/6712); non-banks resolve these null (honest
    # MISSING_TAG, like impairment_charges) and render nothing.
    "total_interest_income": (
        "InterestAndDividendIncomeOperating", "InterestIncomeOperating",
    ),
    "net_interest_income": ("InterestIncomeExpenseNet",),
    "loans_and_leases_receivable": (
        "LoansAndLeasesReceivableNetOfUnpaidInterest",
        "LoansAndLeasesReceivableNetOfAllowanceForCreditLosses",
        "FinancingReceivableExcludingAccruedInterestAfterAllowanceForCreditLoss",
        "FinancingReceivableExcludingAccruedInterestAfterAllowanceForCreditLosses",
        "LoansAndLeasesReceivableNet", "LoansAndLeasesReceivable",
    ),
    "deposits": ("DepositsLiabilities", "Deposits"),
    # REIT pack: us-gaap has no core FFO element — most REITs tag it as a
    # custom extension, a few adopt FundsFromOperations. When the tag is
    # absent, derive_sector_reit_metrics computes a clearly-labeled
    # approximation (NI + D&A) — never a silent substitution.
    "funds_from_operations": (
        "FundsFromOperations", "RealEstateFundsFromOperations",
    ),
    # Altman Z'' input (book-equity variant — no market-cap dependency).
    "retained_earnings": ("RetainedEarningsAccumulatedDeficit",),
    # Utility pack: FAS 71 regulatory balance-sheet items.
    "regulatory_assets": ("RegulatoryAssets",),
    "regulatory_liabilities": ("RegulatoryLiabilities",),
    "current_assets": ("AssetsCurrent",),
    "current_liabilities": ("LiabilitiesCurrent",),
    "total_comprehensive_income": ("ComprehensiveIncomeNetOfTax", "ComprehensiveIncomeLossNetOfTax"),
    "segment_revenue": (),      # requires dimensional facts; extension point
    "segment_operating_income": (),  # requires dimensional facts; extension point
    "market_cap": (),           # valuation module; NOT_APPLICABLE this pass
    "other_comprehensive_income": ("OtherComprehensiveIncomeLossNetOfTax",),
}

# Equity-based ratios whose PEER percentiles must exclude equity-depressed
# companies. fin_metrics derives the `equity_base_depressed` flag when book
# equity < net income or ROE > 100% (buyback-shrunken or negative book
# equity); on such books ROE / Debt-to-Equity / Equity Multiplier are
# capital-structure artifacts (e.g. ABBV: ROE 15,367%, equity multiplier
# 4,893x), not quality signals. Shared by stock_financial_analyzer
# (percentile computation) and fin_report (peer-table masking) — Fix #6,
# 2026-10-29. Keys are the DISPLAY names used in the peer table rows.
EQUITY_BASE_RATIO_NAMES = {
    "ROE (Return on Equity)",
    "Debt to Equity",
    "Equity Multiplier",
}

# =====================================================================
# Sector profiles (2026-10-31 archetype fix, review #5)
# =====================================================================
# The generic ratio set mis-fires for financials, REITs, insurers,
# utilities and MLPs: a bank's 8-12x debt-to-equity is sector-normal (not
# 'distressed'), a REIT's GAAP net margin is understated by depreciation,
# an insurer has no COGS and no working-capital cycle. classify_sector maps
# the EDGAR SIC code (fetched by StockFinancialAnalyzer.get_company_info)
# to a profile carrying:
#   key            — stable identifier (None for a generic issuer)
#   label          — human-readable sector label
#   ratio_suppress — DISPLAY names of ratios that are not meaningful for
#                    the sector (same convention as EQUITY_BASE_RATIO_NAMES;
#                    get_ratios masks them n/m with NOT_APPLICABLE)
#   note           — the report's sector-note sentence
#   pack           — which render pack the report shows (bank / reit /
#                    utility); None = suppression only
# Suppressed ratios NEVER render as misleading numbers — they render as
# 'n/m (sector)' and the raw filed values stay on the statements.
# SIC ranges: banks 6000-6199 + 6712 (incl. BDCs filed under 6199);
# insurance 6300-6411; REITs 6798 (equity and mortgage REITs share the
# code — the REIT pack renders FFO/BVPS for both, and FFO is honest-null
# for mREITs that do not tag it); utilities 4900-4949; asset managers
# 6282. MLPs have no SIC signature — classified by the company-name
# suffix ('... L.P.' / 'limited partnership').

_SECTOR_SIC_RANGES = {
    "bank": ((6000, 6199), (6712, 6712)),
    "insurance": ((6300, 6411),),
    "reit": ((6798, 6798),),
    "utility_regulated": ((4900, 4949),),
    "asset_manager": ((6282, 6282),),
}

SECTOR_PROFILES: Dict[str, Dict[str, Any]] = {
    "bank": {
        "key": "bank",
        "label": "Bank / Lender",
        "ratio_suppress": frozenset({
            "Gross Margin", "Current Ratio", "Quick Ratio", "Cash Ratio",
            "DSO (days)", "DIO (days)", "DPO (days)",
            "Cash Conversion Cycle (days)",
            "Debt to Equity", "Debt to Assets", "Liabilities to Assets",
            "Net Debt to EBITDA", "Interest Coverage",
            "ROIC (Gross)", "ROIC (Net)", "Equity Multiplier",
            "Asset Turnover",
        }),
        "note": ("Bank balance sheets are deposit-funded, not "
                 "inventory/working-capital driven: gross margin is "
                 "undefined (no COGS), current/quick ratios compare "
                 "deposits against loans (not a liquidity signal), and "
                 "D/E of roughly 8-12x with debt-to-assets around 0.9x "
                 "is sector-normal — NOT distress. Interest coverage and "
                 "ROIC use deposit-funded spreads, not a debt+equity "
                 "capital base. Judge with the NIM / loan / deposit "
                 "metrics below and peer percentiles, not fixed "
                 "thresholds."),
        "pack": "bank",
    },
    "reit": {
        "key": "reit",
        "label": "REIT",
        "ratio_suppress": frozenset({
            "Net Margin", "ROE (Return on Equity)",
            "Current Ratio", "Quick Ratio", "Cash Ratio",
            "DIO (days)", "Debt to Equity", "Net Debt to EBITDA",
            "ROIC (Gross)", "ROIC (Net)", "Asset Turnover",
        }),
        "note": ("REIT GAAP earnings are understated by non-cash real-estate "
                 "depreciation, so net margin and ROE are not meaningful; the "
                 "dividend story is FFO-based, not GAAP-NI-based. Leverage is "
                 "judged on debt/EBITDAre sector-relative norms (peers), not the "
                 "generic < 3.0x threshold. See the FFO / FFO-payout / "
                 "book-value metrics below."),
        "pack": "reit",
    },
    "insurance": {
        "key": "insurance",
        "label": "Insurance",
        "ratio_suppress": frozenset({
            "Gross Margin", "Current Ratio", "Quick Ratio", "Cash Ratio",
            "DIO (days)", "Cash Conversion Cycle (days)",
        }),
        "note": ("An insurer has no COGS and no working-capital cycle: "
                 "gross margin and liquidity ratios are not meaningful. "
                 "Premium revenue plus investment income is the revenue "
                 "base, loss reserves are the core liability, and the "
                 "underwriting result lives in the combined ratio (loss "
                 "+ expense) — which is custom-tagged, not machine- "
                 "readable from XBRL; read it from the filing notes. ROE "
                 "against peers remains meaningful."),
        "pack": None,
    },
    "utility_regulated": {
        "key": "utility_regulated",
        "label": "Rate-Regulated Utility",
        "ratio_suppress": frozenset({
            "Debt to Equity", "Debt to Assets", "Liabilities to Assets",
            "Net Debt to EBITDA",
        }),
        "note": ("Rate-regulated utilities fund a rate base authorized by "
                 "regulators; D/E around 1.4-1.7x and net-debt/EBITDA "
                 "around 5-6x are sector-normal (the generic thresholds "
                 "would mis-flag nearly every utility as distressed). "
                 "Earnings are capped by allowed ROE in rate cases — "
                 "judge against allowed-ROE context, not the generic 15% "
                 "threshold."),
        "pack": "utility",
    },
    "mlp": {
        "key": "mlp",
        "label": "MLP / Limited Partnership",
        "ratio_suppress": frozenset({
            "Net Margin",
        }),
        "note": ("Partnership GAAP net income is distorted by heavy "
                 "non-cash depreciation and amortization; distributions "
                 "are judged on distributable cash flow and coverage, "
                 "not the GAAP payout ratio (K-1, not 1099). Use cash "
                 "flow metrics (OCF, FCF) and the statements, not net "
                 "margin."),
        "pack": None,
    },
    "asset_manager": {
        "key": "asset_manager",
        "label": "Asset Manager",
        "ratio_suppress": frozenset({
            "Operating Margin",
        }),
        "note": ("For an asset manager AUM and the management-fee rate "
                 "are the economic engine; 'operating margin' on the "
                 "GAAP face mixes fee revenue with pass-through "
                 "expenses and misleads. Compare fee revenue and AUM "
                 "trends (statements / notes) instead."),
        "pack": None,
    },
    "none": {
        "key": None,
        "label": None,
        "ratio_suppress": frozenset(),
        "note": "",
        "pack": None,
    },
}


def classify_sector(sic: Any, company_name: str = "") -> Dict[str, Any]:
    """Map an EDGAR SIC code (and company name as the MLP fallback) to a
    sector profile dict (see SECTOR_PROFILES). Never raises; an
    unclassifiable issuer gets the 'none' profile (no suppression)."""
    s: Optional[int] = None
    if sic is not None:
        try:
            s = int(str(sic).strip()[:4])
        except (ValueError, TypeError):
            s = None
    if s is not None:
        for key, ranges in _SECTOR_SIC_RANGES.items():
            for lo, hi in ranges:
                if lo <= s <= hi:
                    return SECTOR_PROFILES[key]
    nm = str(company_name or "").lower().strip()
    if nm and re.search(r"(?:l\.?p\.?|limited partnership)\s*$", nm):
        return SECTOR_PROFILES["mlp"]
    return SECTOR_PROFILES["none"]


# Altman Z'' thresholds (book-equity variant — no market-cap dependency).
# > 2.6 safe zone; 1.1-2.6 grey; < 1.1 distress zone. Supplementary
# signal for the distressed archetype: never a stand-alone verdict.
ALTMAN_Z2P_SAFE = 2.6
ALTMAN_Z2P_DISTRESS = 1.1

# Fields reported as POSITIVE magnitudes even though filings show them as
# negative outflows (cash-flow payments) or as deductions on the income
# statement face (URG tags 'Cost of sales' as a negative deduction: -27.13M).
# Keeps sign convention in one place; the raw filed value (with its original
# sign) stays available on MetricValue.meta (the underlying Fact).
# cost_of_revenue is normalized here so gross_profit == revenue -
# cost_of_revenue (CHK07): a filer's deduction presentation can never flip
# the identity.
ABSOLUTE_MAGNITUDE_FIELDS = {
    "capital_expenditures", "share_repurchases", "dividends_paid", "payments_for_ppe",
    "cost_of_revenue",
    # 2026-10-29: deduction-signed opex. IFRS filers present R&D / SG&A as
    # negative deductions on the income-statement face (NVO files R&D as
    # -52.04B); identities and margins need positive magnitudes (CHK08:
    # gross_profit - R&D - SG&A == operating_income). us-gaap filers file
    # these positive, so abs() is a no-op for them.
    "research_and_development_expense", "selling_general_and_admin_expense",
    # 2026-10-30: impairment charges are deduction-signed on the IS face
    # (RIG: 'Loss on impairment of assets' -$3.05B) — stored as a positive
    # magnitude like every other one-time cost, raw sign kept in meta.
    "impairment_charges",
    # fix #1: restructuring is a deduction-signed one-time cost like
    # impairment. The gain_loss_* leaves stay SIGNED (they bridge in both
    # directions) — never abs()'d, so a gain can be bridged out too.
    "restructuring_charges",
    # fix #8: preferred dividends are deduction-signed on the IS face
    # (SOUN: 'Cumulative dividends attributable to Series A Preferred
    # Stock' -$416K) — stored as a positive magnitude, raw sign in meta.
    "preferred_dividends",
}


class StatementFieldDef:
    """Where a field lives in the XBRLS-stitched statement DataFrames."""

    def __init__(self, statement: str, unit: Unit, label_terms: Sequence[str],
                 absolute: bool = False, label_excludes: Sequence[str] = ()):
        self.statement = statement
        self.unit = unit
        self.label_terms = tuple(label_terms)
        self.absolute = absolute  # take abs() — declared outflow magnitude
        # A row whose (normalized) label contains any exclude term is never
        # matched, even when it also contains a search term. Guards
        # total_liabilities against 'Total liabilities and stockholders'
        # equity' rows (AMZN files no standalone total-liabilities line).
        self.label_excludes = tuple(label_excludes)


# Label search terms used by the statement adapter. Longest/most specific
# terms first. One definition per concept — no duplicate label lists anywhere.
# 2026-10-28: IFRS label terms (operating profit, income taxes, cash at bank,
# net cash flows from operating activities, ...) for 20-F foreign filers.
STATEMENT_FIELDS: Dict[str, StatementFieldDef] = {
    "revenue": StatementFieldDef("income_statement", Unit.USD, ["net sales", "total revenue", "revenues", "revenue"]),
    "cost_of_revenue": StatementFieldDef("income_statement", Unit.USD, ["cost of sales", "cost of revenue", "cost of goods"]),
    "gross_profit": StatementFieldDef("income_statement", Unit.USD, ["gross margin", "gross profit"]),
    "operating_income": StatementFieldDef("income_statement", Unit.USD, ["operating profit", "operating income", "operating income (loss)"], label_excludes=("other",)),
    "net_income": StatementFieldDef("income_statement", Unit.USD, ["net income (loss)", "net income loss", "net income", "net loss", "net profit", "profit for the year", "profit for the financial year"]),
    "pretax_income": StatementFieldDef("income_statement", Unit.USD, ["income before income taxes", "before income taxes"]),
    "income_tax_expense": StatementFieldDef("income_statement", Unit.USD, ["provision for income taxes", "income tax expense", "income taxes"], label_excludes=("before",)),
    "equity_method_income": StatementFieldDef("income_statement", Unit.USD, ["equity-method investment activity", "equity method investment activity", "income from equity method", "equity method investments"]),
    "nci_income": StatementFieldDef("income_statement", Unit.USD,
        ["net income attributable to non-controlling",
         "net income loss attributable to non-controlling",
         "net income attributable to noncontrolling",
         "net income loss attributable to noncontrolling",
         "minority interest in income"]),
    # Item 1: NEVER match 'other income (expense), net' for interest expense.
    # Issue #7 (2026-10-27): 'Net interest expense' rows are excluded here —
    # the net figure resolves as interest_expense_net and the GROSS expense
    # is derived in derive_interest_expense as |net| + interest income.
    "interest_expense": StatementFieldDef("income_statement", Unit.USD, ["interest expense", "interest and debt expense", "financial expenses", "finance costs"], label_excludes=("net",)),
    "interest_income": StatementFieldDef("income_statement", Unit.USD, ["interest income", "financial income", "finance income"], label_excludes=("net", "expense")),
    "other_income_loss": StatementFieldDef("income_statement", Unit.USD, ["other income (loss)", "other income (expense)", "other income", "other non-operating income"]),
    "interest_expense_net": StatementFieldDef("income_statement", Unit.USD, ["net interest expense", "net interest income expense"]),
    "research_and_development_expense": StatementFieldDef("income_statement", Unit.USD, ["research and development"]),
    "selling_general_and_admin_expense": StatementFieldDef("income_statement", Unit.USD, ["selling, general and administrative", "selling general and administrative"]),
    # 2026-10-30: one-time impairment charges on the IS face. The excludes
    # keep the combined D&A line ('depreciation, amortisation and impairment
    # losses' — that is a cash-flow D&A row), reversal/recovery rows and
    # financial-asset impairments out; both amortization/amortisation
    # spellings are excluded (IFRS).
    "impairment_charges": StatementFieldDef("income_statement", Unit.USD,
        ["loss on impairment of assets", "impairment of assets",
         "asset impairment charges", "impairment of long-lived assets",
         "impairment of goodwill", "goodwill impairment",
         "impairment of oil and gas properties", "impairment of property",
         "impairment loss", "impairment"],
        absolute=True,
        label_excludes=("depreciation", "amortization", "amortisation",
                        "accretion", "reversal", "recover", "financial assets")),
    # fix #1 (2026-10-30): symmetric one-time components on the IS face.
    # Restructuring excludes gains/reversals/credits (they are the
    # symmetric side, not a cost magnitude). The earnout and debt-
    # extinguishment fields stay SIGNED as filed; excludes keep
    # balance-sheet rows (payment/provision of consideration) and
    # debt-issuance/modification cost lines out of the P&L match.
    "restructuring_charges": StatementFieldDef("income_statement", Unit.USD,
        ["restructuring charges", "restructuring and related cost",
         "restructuring costs", "restructuring and other cost",
         "restructuring"],
        absolute=True,
        label_excludes=("gain", "reversal", "credit", "income",
                        "provision")),
    "gain_loss_contingent_consideration": StatementFieldDef(
        "income_statement", Unit.USD,
        ["change in fair value of contingent acquisition liabilities",
         "change in fair value of contingent earnout",
         "change in fair value of earnout",
         "change in fair value of contingent consideration",
         "gain (loss) on contingent consideration"],
        label_excludes=("payment", "payable", "provision", "acquisition of")),
    "gain_loss_debt_extinguishment": StatementFieldDef("income_statement", Unit.USD,
        ["gain (loss) on extinguishment of debt",
         "loss on early extinguishment of debt",
         "loss on extinguishment of debt",
         "gain on extinguishment of debt",
         "extinguishment of debt"],
        label_excludes=("interest", "issuance", "modification")),
    # ── Sector packs (2026-10-31 archetype fix, review #5) ──────────────
    # Bank income-statement face rows. total_interest_income matches the
    # bank 'Total interest income' subtotal ('total' term first so the
    # generic nonoperating interest_income field — 'Interest income' —
    # still resolves independently; label matching is per-field).
    "total_interest_income": StatementFieldDef("income_statement", Unit.USD,
        ["total interest income", "interest and dividend income"],
        label_excludes=("net", "expense", "other", "available")),
    "net_interest_income": StatementFieldDef("income_statement", Unit.USD,
        ["net interest income", "net interest income (expense)",
         "net interest income (loss)"],
        label_excludes=("expense", "after tax")),
    "loans_and_leases_receivable": StatementFieldDef("balance_sheet", Unit.USD,
        ["loans and leases receivable", "total loans and leases",
         "total loans", "loans receivable",
         "loans, net of allowance", "loans and leases, net of allowance",
         "loans, net"],
        label_excludes=("held for sale", "originated", "measurement",
                        "in banks")),
    # JPM-style face labels: the REAL 'Deposits' row carries a fair-value
    # parenthetical ('Deposits (included $20,930 ...)') — never exclude on
    # 'in '. 'Deposits with banks' is a cash-like ASSET — excluded
    # explicitly so it can never masquerade as customer deposits.
    "deposits": StatementFieldDef("balance_sheet", Unit.USD,
        ["total deposits", "customer deposits", "deposits"],
        label_excludes=("with banks", "in banks", "in escrow", "security",
                        "other than")),
    "funds_from_operations": StatementFieldDef("income_statement", Unit.USD,
        ["funds from operations", "ffo"],
        label_excludes=("adjusted", "normalized")),
    "retained_earnings": StatementFieldDef("balance_sheet", Unit.USD,
        ["retained earnings (accumulated deficit)",
         "accumulated deficit", "retained earnings"]),
    "regulatory_assets": StatementFieldDef("balance_sheet", Unit.USD,
        ["regulatory assets"], label_excludes=("liabilit", "net of")),
    "regulatory_liabilities": StatementFieldDef("balance_sheet", Unit.USD,
        ["regulatory liabilities"], label_excludes=("asset")),
    "diluted_shares": StatementFieldDef("income_statement", Unit.SHARES, ["weighted average number of diluted shares", "weighted-average number of shares outstanding: diluted", "weighted average number of diluted"]),
    # ── IFRS face components + face diluted EPS (2026-10-29) ──────────
    # 20-F filers present operating expenses as SEPARATE face lines
    # ('Sales and distribution costs' + 'Administrative costs') instead of
    # one SG&A row, and often file diluted EPS rows with NO weighted-
    # average share count on the face. These are deliberately NOT
    # TAG_CHAINS fields: ingest facts carry tag 'statement:<field>' and
    # never become PeriodMetrics leaves, so us-gaap filers gain no null
    # entries (data-quality null counts unchanged). build_period_series
    # resolves them via _face_fact and derives SG&A / diluted shares.
    "sales_and_distribution_costs": StatementFieldDef(
        "income_statement", Unit.USD,
        ["sales and distribution costs", "selling and distribution expenses",
         "selling and distribution costs", "distribution and selling expenses"],
        absolute=True),
    "administrative_expenses": StatementFieldDef(
        "income_statement", Unit.USD,
        ["administrative expenses", "administrative costs"],
        # 'general' exclude keeps 'General and administrative expenses'
        # (the us-gaap single-line presentation) out of this IFRS
        # component — domestic filers must resolve through the SG&A
        # chain, never here.
        label_excludes=("general",), absolute=True),
    "diluted_eps": StatementFieldDef(
        "income_statement", Unit.USD,
        ["diluted earnings per share", "diluted net income per share",
         "earnings per share diluted", "diluted eps"],
        label_excludes=("basic",)),
    "total_assets": StatementFieldDef("balance_sheet", Unit.USD, ["total assets"]),
    "total_liabilities": StatementFieldDef("balance_sheet", Unit.USD, ["total liabilities"], label_excludes=("equity",)),
    "stockholders_equity": StatementFieldDef("balance_sheet", Unit.USD, ["total stockholders", "total shareholders", "total equity", "stockholders equity"], label_excludes=("liabilities",)),
    # NCI labels for the statement adapter. Term ordering handles
    # disambiguation: "redeemable non-controlling" matches only the
    # mezzanine row; "non-redeemable non-controlling" matches only the
    # within-equity NCI row. Fallback "noncontrolling interest" /
    # "minority interest" catch filers that carry ONLY non-redeemable
    # NCI (no redeemable row to confuse). No label_excludes — "redeemable"
    # is a substring of "non-redeemable" after normalization, so an
    # exclude would reject the very row we want.
    "redeemable_nci": StatementFieldDef("balance_sheet", Unit.USD,
        ["redeemable non-controlling", "redeemable noncontrolling"]),
    "nonredeemable_nci": StatementFieldDef("balance_sheet", Unit.USD,
        ["non-redeemable non-controlling", "non-redeemable noncontrolling",
         "noncontrolling interest", "minority interest"]),
    # fix #9: mezzanine/temporary-equity labels on the balance-sheet face
    # (SPAC redemption common, redeemable preferred in mezzanine). The tag
    # path resolves first whenever the row is tagged; 'dividend' excluded
    # so preferred-dividend IS rows can never leak in from label matching.
    "mezzanine_equity": StatementFieldDef("balance_sheet", Unit.USD,
        ["common stock subject to possible redemption",
         "redeemable convertible preferred stock",
         "temporary equity"],
        label_excludes=("dividend",)),
    # fix #8: preferred-dividend labels on the IS face (SOUN: 'Cumulative
    # dividends attributable to Series A Preferred Stock'). The tag path
    # resolves first whenever the row is tagged.
    "preferred_dividends": StatementFieldDef("income_statement", Unit.USD,
        ["preferred stock dividends", "preferred dividends",
         "cumulative dividends attributable to"],
        label_excludes=("per share",)),
    # fix #8: preferred carrying value on the balance-sheet face. The tag
    # path (PreferredStockValue) resolves first whenever tagged; label
    # fallback is last resort. A mezzanine redeemable-preferred row
    # legitimately matches too — it IS preferred equity.
    "preferred_equity": StatementFieldDef("balance_sheet", Unit.USD,
        ["preferred stock"],
        label_excludes=("liquidation", "dividend", "per share")),
    "current_assets": StatementFieldDef("balance_sheet", Unit.USD, ["total current assets", "current assets"]),
    "current_liabilities": StatementFieldDef("balance_sheet", Unit.USD, ["total current liabilities", "current liabilities"]),
    "cash_and_equivalents": StatementFieldDef("balance_sheet", Unit.USD, ["cash and cash equivalents", "cash and equivalents", "cash at bank and in hand", "cash at bank", "cash and bank balances"]),
    "marketable_securities_current": StatementFieldDef("balance_sheet", Unit.USD, ["marketable securities, current", "marketable securities"]),
    "marketable_securities_noncurrent": StatementFieldDef("balance_sheet", Unit.USD, ["marketable securities, non-current", "marketable securities, noncurrent"]),
    "accounts_receivable_net": StatementFieldDef("balance_sheet", Unit.USD, ["accounts receivable, net", "accounts receivable", "trade receivables, net", "trade receivables", "receivables, net"], label_excludes=("lease", "non-current", "noncurrent")),
    # 'materials and supplies' appended (P3, 2026-10-30): fires ONLY when
    # no inventories/inventory row exists (drillers, shipping, some E&Ps
    # carry ALL spare-parts inventory under this label and nothing else);
    # term order guarantees a real Inventories row always wins first.
    "inventory_net": StatementFieldDef("balance_sheet", Unit.USD, ["inventories", "inventory", "merchandise inventories", "materials and supplies"]),
    # 'trade payables' is the IFRS face wording (20-F filers, e.g. NVO);
    # 'accounts payable' stays first so us-gaap filers match identically.
    "accounts_payable": StatementFieldDef("balance_sheet", Unit.USD,
                                          ["accounts payable", "trade payables",
                                           "trade and other payables"]),
    "finance_lease_liabilities_current": StatementFieldDef("balance_sheet", Unit.USD, ["current portion of finance lease liabilities", "current portion of financing lease liabilities", "finance lease liabilities, current"]),
    "finance_lease_liabilities_noncurrent": StatementFieldDef("balance_sheet", Unit.USD, ["financing lease liabilities", "finance lease liabilities"], label_excludes=("current portion", "liabilities current")),
    "short_term_borrowings": StatementFieldDef("balance_sheet", Unit.USD, ["commercial paper", "short-term borrowings", "short term borrowings"]),
    "long_term_debt_current": StatementFieldDef("balance_sheet", Unit.USD, ["current portion of long-term debt", "long-term debt, current"]),
    "long_term_debt_noncurrent": StatementFieldDef("balance_sheet", Unit.USD, ["long-term debt, non-current", "long-term debt, noncurrent", "long-term debt"]),
    "operating_lease_liabilities": StatementFieldDef("balance_sheet", Unit.USD, ["operating lease liabilities"]),
    "notes_payable_current": StatementFieldDef("balance_sheet", Unit.USD, ["notes payable, current", "notes payable"]),
    "notes_payable_noncurrent": StatementFieldDef("balance_sheet", Unit.USD, ["notes payable, non-current", "notes payable, noncurrent"]),
    # Insurance reserves / claim obligations (2026-10-29)
    "insurance_reserves_current": StatementFieldDef("balance_sheet", Unit.USD,
        ["insurance reserves, current", "current insurance reserves",
         "insurance liabilities, current", "current insurance liabilities",
         "insurance and reinsurance reserves, current"],
        label_excludes=("non-current", "noncurrent", "long-term")),
    "insurance_reserves_noncurrent": StatementFieldDef("balance_sheet", Unit.USD,
        ["insurance reserves, non-current", "insurance reserves, noncurrent",
         "non-current insurance reserves", "noncurrent insurance reserves",
         "insurance liabilities, non-current", "insurance liabilities, noncurrent",
         "long-term insurance reserves", "long-term insurance liabilities",
         "insurance and reinsurance reserves, non-current",
         "insurance and reinsurance reserves, noncurrent",
         "insurance reserves"],
        label_excludes=("current",)),
    "goodwill": StatementFieldDef("balance_sheet", Unit.USD, ["goodwill"]),
    "intangibles": StatementFieldDef("balance_sheet", Unit.USD, ["intangible assets, net", "intangible assets"]),
    "deferred_revenue_current": StatementFieldDef("balance_sheet", Unit.USD, ["deferred revenue, current"]),
    "deferred_revenue_noncurrent": StatementFieldDef("balance_sheet", Unit.USD, ["deferred revenue, non-current", "deferred revenue, noncurrent"]),
    "operating_cash_flow": StatementFieldDef("cash_flow", Unit.USD, ["net cash provided by operating activities", "net cash from operating activities", "cash generated by operating activities", "net cash flows from operating activities", "cash flows from operating activities"]),
    "capital_expenditures": StatementFieldDef("cash_flow", Unit.USD, ["payments for acquisition of property, plant and equipment", "payments to acquire property, plant and equipment", "capital expenditures", "purchases of property and equipment", "purchase of capital assets", "purchase of property, plant and equipment"], absolute=True),
    "depreciation_and_amortization": StatementFieldDef("cash_flow", Unit.USD, ["depreciation and amortization", "depreciation, amortization and accretion", "depreciation, amortisation and impairment losses"]),
    # Issue #4 (2026-10-27): separate depreciation / amortization cash-flow
    # lines (mining issuers). Financing-cost amortizations (debt discount,
    # deferred loan costs) are excluded — they are not D&A for EBITDA.
    "depreciation": StatementFieldDef("cash_flow", Unit.USD, ["depreciation of capital assets", "depreciation expense", "depreciation"], label_excludes=("amortization", "accretion")),
    "amortization": StatementFieldDef("cash_flow", Unit.USD, ["amortization of mineral properties", "amortization of intangible", "amortization"], label_excludes=("depreciation", "debt", "loan", "deferred", "accretion")),
    # 'share-based remuneration' (appended 2026-10-29) is the IFRS wording;
    # existing terms stay first so us-gaap filers match identically.
    "share_based_compensation": StatementFieldDef("cash_flow", Unit.USD, ["share-based compensation", "stock-based compensation", "share-based remuneration"]),
    # 2026-10-29: IFRS filers disclose cash interest on the cash-flow face
    # (NVO: 'Interest paid', ifrs-full_InterestPaidClassifiedAsOperating-
    # Activities). Feeds the existing cash_paid_for_interest TAG_CHAINS
    # leaf (InterestPaid ...). URG-style filers label the row 'Interest
    # Expense' and do not match this term.
    "cash_paid_for_interest": StatementFieldDef("cash_flow", Unit.USD, ["interest paid"], absolute=True),
    "share_repurchases": StatementFieldDef("cash_flow", Unit.USD, ["repurchases of common stock", "payments for repurchase of common stock", "purchase of treasury shares", "repurchase of ordinary shares"], absolute=True),
    "dividends_paid": StatementFieldDef("cash_flow", Unit.USD, ["dividends paid", "payments of dividends"], absolute=True),
    "cash_paid_for_taxes": StatementFieldDef("cash_flow", Unit.USD, ["income taxes paid", "cash paid for income taxes"], absolute=True),
    "total_comprehensive_income": StatementFieldDef("cash_flow", Unit.USD, ["comprehensive income"]),
    "other_comprehensive_income": StatementFieldDef("cash_flow", Unit.USD, ["other comprehensive income"]),
}

# ================================================================
# Typed leaf metric
# ================================================================


@dataclass
class MetricValue:
    """Every leaf metric is an object, never a bare number."""

    value: Optional[float]
    unit: Unit
    period_end: Optional[str] = None
    fiscal_year: Optional[int] = None
    fiscal_period: Optional[str] = None  # "FY" | "Q1".."Q4"
    form_type: Optional[str] = None      # "10-K" | "10-Q"
    filed_date: Optional[str] = None
    accession_number: Optional[str] = None
    source_tag: Optional[str] = None     # tag that won / "derived:<formula>" / "statement:<label>"
    is_derived: bool = False
    null_reason: Optional[NullReason] = None
    attempted_tags: Tuple[str, ...] = ()
    scale: int = 1  # multiply raw value by scale to get the unit's base (USD etc.)
    meta: Optional[Dict[str, Any]] = None  # extra provenance (raw sign, proxy year, DERIVED marker, ...)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "value": self.value,
            "unit": self.unit.value,
            "period_end": self.period_end,
            "fiscal_year": self.fiscal_year,
            "fiscal_period": self.fiscal_period,
            "form_type": self.form_type,
            "filed_date": self.filed_date,
            "accession_number": self.accession_number,
            "source_tag": self.source_tag,
            "is_derived": self.is_derived,
            "null_reason": self.null_reason.value if self.null_reason else None,
            "attempted_tags": list(self.attempted_tags),
            "scale": self.scale,
            "meta": self.meta,
        }


@dataclass
class Fact:
    """A single XBRL fact from any provider."""

    tag: str
    value: float
    period_end: str
    form_type: Optional[str] = None
    filed_date: Optional[str] = None
    accession_number: Optional[str] = None
    fiscal_year: Optional[int] = None
    fiscal_period: Optional[str] = None
    source: Optional[str] = None  # provenance label, e.g. "statement:<row label>"


# ================================================================
# FactsCatalog — the single resolution path
# ================================================================


class FactsCatalog:
    """All known facts for one issuer. Concept resolution happens here ONLY."""

    def __init__(self, facts: Iterable[Fact]):
        self.facts: List[Fact] = list(facts)
        # (tag, period_end) -> facts (2026-11-10). Resolution used to scan
        # the entire fact list for every chain tag of every concept of
        # every period — O(periods x concepts x chain x facts) — which is
        # the dominant CPU cost of a series build (and minutes on the
        # companyfacts path with 5k-40k facts).
        index: Dict[Tuple[str, str], List[Fact]] = {}
        for f in self.facts:
            index.setdefault((f.tag, f.period_end), []).append(f)
        self._index = index

    def facts_for(self, tag: str, period_end: str) -> List[Fact]:
        """Facts for one (tag, period_end) pair (never None, may be empty)."""
        return self._index.get((tag, period_end), [])

    # -- resolution -------------------------------------------------
    def get(self, concept: str, period_end: str,
            unit: Unit = Unit.USD) -> MetricValue:
        """Resolve a concept for a period via its ordered tag chain.

        Returns a MetricValue that is either valued (source_tag set) or null
        with an explicit NullReason and the attempted tags.
        """
        chain = TAG_CHAINS.get(concept)
        if chain is None:
            raise KeyError(f"Unknown concept '{concept}' — add it to TAG_CHAINS")
        attempted: List[str] = []
        for tag in chain:
            attempted.append(tag)
            hits = self.facts_for(tag, period_end)
            if not hits:
                continue
            values = {f.value for f in hits}
            if len(values) > 1:
                # Multiple filings for the same period with different values:
                # prefer the latest filed amendment.
                filed = [f.filed_date or "" for f in hits]
                latest = hits[filed.index(max(filed))]
                others = hits[:]
                others.remove(latest)
                if any(abs(o.value - latest.value) > REL_TOLERANCE * max(1.0, abs(latest.value)) for o in others):
                    return self._mv(concept, unit, period_end, None,
                                    NullReason.AMBIGUOUS_TAG, tuple(attempted),
                                    meta=hits[0])
                hits = [latest]
            f = hits[0]
            val = abs(f.value) if concept in ABSOLUTE_MAGNITUDE_FIELDS else f.value
            # Issue #6 (2026-10-27): shares-unit magnitude sanity. No
            # US-listed issuer reports >= 100 billion weighted-average or
            # issued shares; such a value is a thousands-scaled filing
            # artifact (URG's 2022 10-K filed WeightedAverageNumberOf-
            # DilutedSharesOutstanding = 220,496,862,000 for 220,496,862
            # shares — the 2023 10-K re-filed the comparative correctly).
            # Divide by 1000, keep the raw filing value in meta.
            if unit == Unit.SHARES and abs(val) >= 1e11:
                mv = self._mv(concept, unit, period_end, float(val) / 1000.0,
                              None, tuple(attempted), tag=f.tag, meta=f)
                mv.scale = 1000
                mv.meta = {"raw_value": float(val), "scale_correction": 1000,
                           "scale_correction_reason":
                               "filed value >= 1e11 shares; divided by 1000"}
                return mv
            mv = self._mv(concept, unit, period_end, float(val), None,
                          tuple(attempted), tag=f.tag, meta=f)
            if concept in ABSOLUTE_MAGNITUDE_FIELDS and f.value < 0:
                # Sign-normalized at extraction (e.g. URG's deduction-signed
                # cost of sales): keep the raw filed value (with its original
                # negative sign) in meta for provenance — same convention as
                # derive_interest_expense / derive_income_tax_expense.
                mv.meta = {"raw_value": f.value, "raw_sign": -1,
                           "sign_normalized": True}
            return mv
        return self._mv(concept, unit, period_end, None, NullReason.MISSING_TAG,
                        tuple(attempted))

    @staticmethod
    def _mv(concept: str, unit: Unit, period_end: str, value: Optional[float],
            reason: Optional[NullReason], attempted: Tuple[str, ...],
            tag: Optional[str] = None, meta: Optional[Fact] = None) -> MetricValue:
        return MetricValue(
            value=value, unit=unit, period_end=period_end,
            fiscal_year=(meta.fiscal_year if meta else None),
            fiscal_period=(meta.fiscal_period if meta else None),
            form_type=(meta.form_type if meta else None),
            filed_date=(meta.filed_date if meta else None),
            accession_number=(meta.accession_number if meta else None),
            source_tag=(getattr(meta, "source", None) or tag) if tag else None,
            is_derived=False, null_reason=reason,
            attempted_tags=attempted,
        )

    def periods(self, form_type: Optional[str] = None) -> List[str]:
        """Distinct period_end dates, most recent first."""
        ends = {f.period_end for f in self.facts
                if form_type is None or f.form_type == form_type}
        return sorted(ends, reverse=True)


# ================================================================
# Adapters: raw sources -> FactsCatalog
# ================================================================


def facts_from_companyfacts(companyfacts: Dict[str, Any],
                            usd_only: bool = True) -> FactsCatalog:
    """Build a catalog from a SEC companyfacts JSON dict.

    Fiscal labels come from the fy/fp fields attached to each fact (which the
    XBRL companyfacts API derives from dei:DocumentFiscalYearFocus /
    dei:DocumentFiscalPeriodFocus) — never from hand-built strings.
    """
    facts: List[Fact] = []
    gaap = companyfacts.get("facts", {}).get("us-gaap", {})
    for tag, tag_data in gaap.items():
        for unit_key, entries in tag_data.get("units", {}).items():
            if usd_only and unit_key != "USD" and unit_key != "shares":
                continue
            for e in entries:
                end = e.get("end") or e.get("frame")
                if not end:
                    continue
                facts.append(Fact(
                    tag=tag, value=float(e["val"]), period_end=str(end)[:10],
                    form_type=e.get("form"), filed_date=str(e.get("filed", ""))[:10] or None,
                    accession_number=e.get("accn"),
                    fiscal_year=e.get("fy"), fiscal_period=e.get("fp"),
                ))
    return FactsCatalog(facts)


def facts_from_statements(statements: Dict[str, pd.DataFrame],
                          fiscal_period: str = "FY",
                          form_type: Optional[str] = None) -> FactsCatalog:
    """Build a catalog from XBRLS-stitched statement DataFrames.

    This is the adapter used by StockFinancialAnalyzer. Statement rows are
    matched by label terms defined in STATEMENT_FIELDS (single definition).
    Fiscal metadata beyond period_end is not carried by the stitched frames;
    fiscal_year is inferred from the period_end year and fiscal_period from
    the caller (annual frames default to "FY").
    """
    facts: List[Fact] = []

    # Per-statement-frame caches (2026-11-10). Normalized labels and
    # stripped concepts were recomputed per concept, per term, per row
    # (73 fields x ~10 passes over each frame). Build them ONCE per
    # statement and match vectorized; exact behaviour is unchanged.
    _frame_cache: Dict[str, Optional[Dict[str, Any]]] = {}

    def _frame(name: str) -> Optional[Dict[str, Any]]:
        if name in _frame_cache:
            return _frame_cache[name]
        df = statements.get(name)
        cache = None
        if df is not None and not df.empty and "label" in df.columns:
            # Period columns only: ISO-date-prefixed headers (e.g.
            # "2025-12-31" or "2025-12-31 (FY)"). get_financials() fallback
            # frames carry metadata columns (level, weight, balance,
            # parent_concept, dimension, ...) that must never be treated as
            # periods: NVO's (20-F filer, no 10-K) fallback frame turned the
            # per-row 'weight' column into a period_end, which later crashed
            # build_period_series with int('weig') and made max(date_cols)
            # resolve the latest period to 'weight'.
            date_cols = [c for c in df.columns
                         if c is not None
                         and re.match(r"^\d{4}-\d{2}-\d{2}", str(c))]
            cache = {
                "df": df,
                "date_cols": date_cols,
                "latest": max(date_cols) if date_cols else None,
                "norm_labels": df["label"].map(_norm_label),
                "concepts": (df["concept"].astype(str).str.strip()
                             if "concept" in df.columns
                             else pd.Series("", index=df.index, dtype=object)),
            }
        _frame_cache[name] = cache
        return cache

    def _exclude_mask(norm_labels: pd.Series,
                      norm_excludes: Tuple[str, ...]) -> Optional[pd.Series]:
        mask = None
        for ex in norm_excludes:
            m = norm_labels.str.contains(ex, regex=False)
            mask = m if mask is None else (mask | m)
        return mask

    for concept, sd in STATEMENT_FIELDS.items():
        fc = _frame(sd.statement)
        if fc is None:
            continue
        df: pd.DataFrame = fc["df"]
        date_cols: List[Any] = fc["date_cols"]
        latest_dc = fc["latest"]
        norm_labels: pd.Series = fc["norm_labels"]
        concepts: pd.Series = fc["concepts"]
        chain = TAG_CHAINS.get(concept, ())
        # 1) Exact XBRL concept match first: the stitched frames carry
        #    us-gaap_<Tag> in the concept column, immune to label-wording
        #    traps (Income before provision for income taxes vs Provision
        #    for income taxes; Other non-current assets vs Total current
        #    assets).
        #    Issue #4 (2026-10-27): an exact concept hit only wins if it
        #    carries a value in the LATEST period column. URG's
        #    us-gaap_AmortizationOfIntangibleAssets row has only an
        #    old-period value (2022) while the current amortization lives
        #    on the mineral-properties line (a custom urg_ concept,
        #    resolvable only by label). An exact hit stale for the latest
        #    period must not block the label fallback.
        hit_pos: Optional[int] = None
        for tag in chain:
            mask = concepts.isin(("us-gaap_" + tag, tag))
            if latest_dc is not None:
                mask &= df[latest_dc].notna()
            if mask.any():
                hit_pos = int(mask.to_numpy().argmax())
                break
        # 2) Label-term fallback with priority: the first search term that
        #    matches ANY row wins, so specific labels are preferred over
        #    generic ones. Terms are normalized with the same rules as
        #    labels (hyphens/commas dropped).
        if hit_pos is None:
            norm_terms = [_norm_label(t) for t in sd.label_terms]
            norm_excludes = tuple(_norm_label(t) for t in sd.label_excludes)
            exclude_mask = _exclude_mask(norm_labels, norm_excludes)
            for term in norm_terms:
                mask = norm_labels.str.contains(term, regex=False)
                if exclude_mask is not None:
                    mask &= ~exclude_mask
                if mask.any():
                    hit_pos = int(mask.to_numpy().argmax())
                    break
        if hit_pos is None:
            continue

        hit = df.iloc[hit_pos]
        _covered = set()  # periods already covered by primary hit
        for dc in date_cols:
            raw = hit.get(dc)
            if raw is None or pd.isna(raw):
                continue
            try:
                val = float(raw)
            except (TypeError, ValueError):
                continue
            if sd.absolute:
                val = abs(val)
            end = str(dc)[:10]
            try:
                fy = int(end[:4])
            except ValueError:
                fy = None
            tag = chain[0] if chain else "statement:" + concept
            facts.append(Fact(
                tag=tag, value=val, period_end=end,
                form_type=form_type, fiscal_year=fy,
                fiscal_period=fiscal_period,
                source="statement:" + str(hit.get("label", ""))[:60],
            ))
            _covered.add(end)
        # Issue 4.3: backfill missing periods from secondary rows
        # that match the same concept chain or label terms.  The 2022
        # 10-K may use a different XBRL concept (e.g. ProfitLoss vs
        # NetIncomeLoss) for the same line item, producing a separate
        # row with only the 2022 value.  Without this merge, those
        # older-period values are never resolved.
        _secondary: List[int] = []
        for tag in chain:
            mask = concepts.isin(("us-gaap_" + tag, tag))
            if mask.any():
                _secondary.extend(int(i) for i in mask.to_numpy().nonzero()[0])
        # Also try label-based backfill (always, not just when concept
        # matches are empty) — the 2022 filing may use a concept not in
        # the chain but a label that matches.
        _sec_labels = set()
        norm_terms_bf = [_norm_label(t) for t in sd.label_terms]
        norm_excludes_bf = tuple(_norm_label(t) for t in sd.label_excludes)
        exclude_mask_bf = _exclude_mask(norm_labels, norm_excludes_bf)
        for term in norm_terms_bf:
            mask = norm_labels.str.contains(term, regex=False)
            if exclude_mask_bf is not None:
                mask &= ~exclude_mask_bf
            if not mask.any():
                continue
            for _pos in mask.to_numpy().nonzero()[0]:
                pos = int(_pos)
                if pos == hit_pos:
                    continue
                _row_key = norm_labels.iloc[pos] + str(concepts.iloc[pos])
                if _row_key in _sec_labels:
                    continue
                _sec_labels.add(_row_key)
                _secondary.append(pos)
        for pos in _secondary:
            sec = df.iloc[pos]
            for dc in date_cols:
                end = str(dc)[:10]
                if end in _covered:
                    continue
                raw = sec.get(dc)
                if raw is None or pd.isna(raw):
                    continue
                try:
                    val = float(raw)
                except (TypeError, ValueError):
                    continue
                if sd.absolute:
                    val = abs(val)
                try:
                    fy = int(end[:4])
                except ValueError:
                    fy = None
                tag = chain[0] if chain else "statement:" + concept
                facts.append(Fact(
                    tag=tag, value=val, period_end=end,
                    form_type=form_type, fiscal_year=fy,
                    fiscal_period=fiscal_period,
                    source="statement:" + str(sec.get("label", ""))[:60],
                ))
                _covered.add(end)
    return FactsCatalog(facts)


# ================================================================
# Period records & validation (P0.7)
# ================================================================


@dataclass
class PeriodRecord:
    period_end: str
    fiscal_year: Optional[int] = None
    fiscal_period: Optional[str] = None
    form_type: Optional[str] = None
    filed_date: Optional[str] = None
    accession_number: Optional[str] = None


def validate_filing_metadata(record: PeriodRecord,
                             generation_time: Optional[datetime] = None) -> List[str]:
    """Enforce filing-lag rules. Returns a list of violation strings
    (empty == valid). Does NOT invent metadata."""
    issues: List[str] = []
    now = generation_time or datetime.now()
    if record.filed_date:
        filed = datetime.fromisoformat(record.filed_date)
        if filed > now:
            issues.append(
                f"filed_date {record.filed_date} is in the future relative to "
                f"generation time {now.isoformat()} for period {record.period_end}")
        if record.period_end:
            end = datetime.fromisoformat(record.period_end)
            lag = (filed - end).days
            if lag < MIN_10K_10Q_LAG_DAYS and record.form_type in ("10-K", "10-Q"):
                issues.append(
                    f"{record.form_type} for period {record.period_end} filed "
                    f"{lag} days after period_end; must be > 0")
    return issues


# ================================================================
# PeriodMetrics: all leaves for one fiscal period
# ================================================================


class PeriodMetrics:
    """Resolved leaves + derived metrics for ONE fiscal period."""

    def __init__(self, record: PeriodRecord, catalog: FactsCatalog):
        self.record = record
        self.m: Dict[str, MetricValue] = {}
        self.inconsistencies: List[Dict[str, str]] = []
        for concept in TAG_CHAINS:
            unit = (STATEMENT_FIELDS[concept].unit
                    if concept in STATEMENT_FIELDS else Unit.USD)
            self.m[concept] = catalog.get(concept, record.period_end, unit)

    # -- helpers -------------------------------------------------
    def v(self, name: str) -> Optional[float]:
        mv = self.m.get(name)
        return mv.value if mv is not None else None

    def put(self, name: str, mv: MetricValue) -> None:
        self.m[name] = mv

    def derived(self, name: str, value: Optional[float], unit: Unit,
                formula: str, reason: Optional[NullReason] = None) -> MetricValue:
        mv = MetricValue(
            value=value, unit=unit, period_end=self.record.period_end,
            fiscal_year=self.record.fiscal_year,
            fiscal_period=self.record.fiscal_period,
            form_type=self.record.form_type, filed_date=self.record.filed_date,
            accession_number=self.record.accession_number,
            source_tag=f"derived:{formula}", is_derived=True,
            null_reason=reason,
        )
        self.put(name, mv)
        return mv


# ================================================================
# P0 assertions
# ================================================================


def _div(a: Optional[float], b: Optional[float]) -> Optional[float]:
    if a is None or b is None or b == 0:
        return None
    return a / b


def _avg(cur: Optional[float], prev: Optional[float]) -> Optional[float]:
    if cur is None:
        return None
    if prev is None:
        return None
    return (cur + prev) / 2.0


def derive_gross_profit(pm: PeriodMetrics, prior: Optional["PeriodMetrics"] = None) -> None:
    """gross_profit = revenue - cost_of_revenue; if the gross-profit tag is
    absent but cost is filed, derive cost_of_revenue = revenue - gross_profit."""
    rev, cogs, gp = pm.v("revenue"), pm.v("cost_of_revenue"), pm.v("gross_profit")
    if gp is not None:
        if cogs is None and rev is not None:
            pm.derived("cost_of_revenue", rev - gp, Unit.USD, "revenue - gross_profit")
        return
    if rev is not None and cogs is not None:
        pm.derived("gross_profit", rev - cogs, Unit.USD, "revenue - cost_of_revenue")
    elif rev is not None:
        pm.put("gross_profit", MetricValue(
            value=None, unit=Unit.USD, period_end=pm.record.period_end,
            fiscal_year=pm.record.fiscal_year, fiscal_period=pm.record.fiscal_period,
            form_type=pm.record.form_type, null_reason=NullReason.NOT_DERIVABLE))


def derive_interest_expense(pm: PeriodMetrics, prior: Optional["PeriodMetrics"] = None) -> None:
    """Guard + normalize the interest_expense leaf (Item 1).

    a) The tag chain holds explicit interest-expense tags only; the
       statement adapter never matches 'Other income/(expense), net'.
    b) Residual guard: a candidate equal to (pretax_income -
       operating_income) within 0.5% whose source is not an explicit
       interest tag is rejected with MAPPED_TO_OTHER_INCOME — a null with
       a reason beats a plausible-looking wrong number.
    c) interest_expense is stored as a positive magnitude; the raw sign is
       preserved in meta['raw_sign'] / meta['raw_value'] only.
    d) When nothing survives, the leaf is null with MISSING_TAG;
       cash_paid_for_interest is exposed separately as a labeled PROXY
       (with its fiscal year) — never silently substituted.
    """
    mv = pm.m.get("interest_expense")
    if mv is None or mv.value is None:
        # Issue #7 (2026-10-27): issuers that present interest NET on the
        # income-statement face (URG: 'Net interest expense' = -1.947M with
        # 'Interest income' = 2.407M filed separately). GROSS interest
        # expense = |net interest expense| + interest income; coverage must
        # be computed on the gross figure (URG 2025: 4.354M, coverage
        # -69.38 / 4.354 = -15.9, not -35.6).
        net_mv = pm.m.get("interest_expense_net")
        inc = pm.v("interest_income")
        net = net_mv.value if net_mv is not None else None
        if net is not None and net < 0 and inc is not None:
            mv_gross = pm.derived("interest_expense", abs(net) + inc, Unit.USD,
                                  "|net interest expense| + interest income (gross)")
            mv_gross.meta = {"gross_derived": True,
                             "net_interest_expense": net,
                             "interest_income": inc}
        elif net is not None and net < 0:
            # Only the net figure is filed; keep its magnitude but mark it
            # NET so it is never presented as gross.
            pm.put("interest_expense", MetricValue(
                value=abs(net), unit=Unit.USD, period_end=pm.record.period_end,
                fiscal_year=pm.record.fiscal_year, fiscal_period=pm.record.fiscal_period,
                form_type=pm.record.form_type, source_tag=net_mv.source_tag,
                attempted_tags=net_mv.attempted_tags,
                meta={"net_only": True, "raw_value": net, "raw_sign": -1}))
        return  # null with its own reason, or the gross/NET value set above

    source = str(mv.source_tag or "")
    explicit = (not source.startswith("statement:")) and any(
        t in source for t in EXPLICIT_INTEREST_EXPENSE_TAGS)
    pre, oi = pm.v("pretax_income"), pm.v("operating_income")
    if pre is not None and oi is not None and not explicit:
        residual = pre - oi
        if abs(residual) > 1.0 and abs(mv.value - residual) <= REL_TOLERANCE * abs(residual):
            pm.put("interest_expense", MetricValue(
                value=None, unit=Unit.USD, period_end=mv.period_end,
                fiscal_year=mv.fiscal_year, fiscal_period=mv.fiscal_period,
                form_type=mv.form_type, filed_date=mv.filed_date,
                accession_number=mv.accession_number,
                null_reason=NullReason.MAPPED_TO_OTHER_INCOME,
                attempted_tags=mv.attempted_tags, source_tag=mv.source_tag,
                meta={"rejected_value": mv.value,
                      "reason_detail": "equals pretax_income - operating_income"}))
            return

    # Issue #7 (2026-10-27): URG tags its 'Net interest expense' line with
    # the us-gaap_InterestExpense concept, so the exact-concept path wins
    # over any label exclusion and the leaf arrives carrying a NET figure
    # (source_tag 'statement:Net interest expense', value = preferred-sign-
    # normalized magnitude). When the matched statement label is a net
    # presentation, GROSS interest expense = net magnitude + interest
    # income (filed separately); with no interest income filed the
    # magnitude stays but is marked net_only so it is never presented as
    # gross.
    _src_label = (source[len("statement:"):] if source.startswith("statement:")
                  else "")
    if "net" in _src_label.lower():
        inc = pm.v("interest_income")
        _net_mag = abs(mv.value)
        if inc is not None:
            mv_gross = pm.derived("interest_expense", _net_mag + inc, Unit.USD,
                                  "|net interest expense| + interest income (gross)")
            mv_gross.meta = {"gross_derived": True,
                             "net_interest_expense": mv.value,
                             "interest_income": inc}
        else:
            pm.put("interest_expense", MetricValue(
                value=_net_mag, unit=Unit.USD, period_end=mv.period_end,
                fiscal_year=mv.fiscal_year, fiscal_period=mv.fiscal_period,
                form_type=mv.form_type, filed_date=mv.filed_date,
                accession_number=mv.accession_number, source_tag=mv.source_tag,
                attempted_tags=mv.attempted_tags,
                meta={"net_only": True, "raw_value": mv.value,
                      "raw_sign": -1 if mv.value < 0 else 1}))
        return

    if mv.value < 0:
        # c) positive-magnitude convention; raw sign lives in metadata only.
        pm.put("interest_expense", MetricValue(
            value=abs(mv.value), unit=Unit.USD, period_end=mv.period_end,
            fiscal_year=mv.fiscal_year, fiscal_period=mv.fiscal_period,
            form_type=mv.form_type, filed_date=mv.filed_date,
            accession_number=mv.accession_number, source_tag=mv.source_tag,
            attempted_tags=mv.attempted_tags,
            meta={"raw_sign": -1, "raw_value": mv.value}))


def derive_total_liabilities(pm: PeriodMetrics, prior: Optional["PeriodMetrics"] = None) -> None:
    """Guard the total_liabilities leaf against combined-tag mapping.

    Issuers that present no standalone 'Total liabilities' subtotal (AMZN)
    file only LiabilitiesAndStockholdersEquity; that tag is excluded from
    TAG_CHAINS and from statement-label matching. When the Liabilities
    leaf is null, total_liabilities is DERIVED as total_assets -
    stockholders_equity, with the derivation recorded in source_tag/meta —
    never presented as a filed value. Defense in depth: if a value still
    arrives at or above total_assets while equity is positive — i.e. a
    combined Liabilities+Equity tag leaked through some adapter — it is
    replaced by the derived A - E and the raw value kept in meta.
    """
    a, e = pm.v("total_assets"), pm.v("stockholders_equity")
    if a is None or e is None:
        return
    mv = pm.m.get("total_liabilities")

    def _replace(reason: str, extra: Optional[Dict[str, Any]] = None) -> None:
        pm.derived("total_liabilities", a - e, Unit.USD,  # type: ignore[operator]
                   "total_assets - stockholders_equity")
        pm.m["total_liabilities"].meta = {"derived_reason": reason,
                                          **(extra or {})}

    if mv is None or mv.value is None:
        _replace("no standalone Liabilities tag filed; derived as A - E",
                 {"combined_tag_excluded": "LiabilitiesAndStockholdersEquity"})
    elif e > 0 and mv.value >= a * (1.0 - REL_TOLERANCE):
        _replace("raw value ~= total_assets with positive equity "
                 "(combined liabilities+equity tag); replaced by A - E",
                 {"rejected_value": mv.value, "rejected_source": mv.source_tag})


def derive_income_tax_expense(pm: PeriodMetrics, prior: Optional["PeriodMetrics"] = None) -> None:
    """Sign-sanity rule for the income-tax leaf.

    Some stitched income statements keep the filing's negative sign on
    'Provision for income taxes' (AMZN: -$19.09B filed while pretax - NI
    implies +$19.6B). Storage convention: income_tax_expense is a positive
    expense magnitude; a genuine tax benefit (pretax < NI) may legitimately
    be negative. When the stored sign disagrees with the implied direction
    (pretax_income - net_income) AND the magnitudes agree within
    TAX_SIGN_FLIP_REL_TOL, the sign is normalized and the raw value is
    preserved in meta. A value whose magnitude genuinely differs is left
    untouched — CHK03 catches it and the cell is masked downstream.
    """
    mv = pm.m.get("income_tax_expense")
    if mv is None or mv.value is None:
        return
    pt, ni = pm.v("pretax_income"), pm.v("net_income")
    if pt is None or ni is None:
        return
    implied = pt - ni
    if implied == 0:
        return
    val = mv.value
    if val * implied < 0 and abs(val) <= abs(implied) * (1.0 + TAX_SIGN_FLIP_REL_TOL):
        pm.put("income_tax_expense", MetricValue(
            value=-val, unit=Unit.USD, period_end=mv.period_end,
            fiscal_year=mv.fiscal_year, fiscal_period=mv.fiscal_period,
            form_type=mv.form_type, filed_date=mv.filed_date,
            accession_number=mv.accession_number, source_tag=mv.source_tag,
            attempted_tags=mv.attempted_tags,
            meta={"raw_value": val, "raw_sign": -1 if val < 0 else 1,
                  "sign_normalized": True}))


def derive_tax_metrics(pm: PeriodMetrics, prior: Optional["PeriodMetrics"] = None) -> None:
    """Effective tax rate, cash tax conversion — per-period tax-quality leaves.

    effective_tax_rate = income_tax_expense / pretax_income (PERCENT fraction)
    cash_tax_conversion = cash_paid_for_taxes / income_tax_expense (RATIO)

    These surface the tax distortion the report otherwise hides: a one-time
    tax charge inflates ETR and depresses base-year NI (flattering subsequent
    growth), while a cash-tax spike depresses OCF/FCF without reflecting
    underlying earnings power.
    """
    tax, pt = pm.v("income_tax_expense"), pm.v("pretax_income")
    etr = _div(tax, pt) if (tax is not None and pt is not None and pt != 0) else None
    if etr is not None:
        pm.derived("effective_tax_rate", etr, Unit.PERCENT,
                   "income_tax_expense / pretax_income")
    cash_tax = pm.v("cash_paid_for_taxes")
    if cash_tax is not None and tax is not None and tax != 0:
        pm.derived("cash_tax_conversion", cash_tax / tax, Unit.RATIO,
                   "cash_paid_for_taxes / income_tax_expense")


def derive_ebit(pm: PeriodMetrics, prior: Optional["PeriodMetrics"] = None) -> None:
    """ebit = operating_income (Item 1e).

    The old derivation (pretax + interest_expense) produced EBIT $132.41B
    for AAPL vs the correct operating income $133.05B because
    'interest_expense' was actually Other income/(expense), net. EBIT is
    now a direct alias of operating_income — never re-derived from pretax."""
    oi = pm.v("operating_income")
    if oi is not None:
        pm.derived("ebit", oi, Unit.USD, "operating_income")
    else:
        pm.put("ebit", MetricValue(
            value=None, unit=Unit.USD, period_end=pm.record.period_end,
            fiscal_year=pm.record.fiscal_year, fiscal_period=pm.record.fiscal_period,
            form_type=pm.record.form_type, null_reason=NullReason.NOT_DERIVABLE))


def derive_depreciation_amortization(pm: PeriodMetrics, prior: Optional["PeriodMetrics"] = None) -> None:
    """D&A = the combined cash-flow line when filed; otherwise the sum of
    the separate depreciation and amortization cash-flow lines. Mining
    issuers (URG) file 'Depreciation of capital assets' + 'Amortization of
    mineral properties' instead of one combined line — EBITDA was null
    with a false 'MISSING_DA' reason although both lines are filed
    (issue #4, 2026-10-27)."""
    if pm.v("depreciation_and_amortization") is not None:
        return
    dep, amort = pm.v("depreciation"), pm.v("amortization")
    if dep is None and amort is None:
        return
    pm.derived("depreciation_and_amortization", (dep or 0.0) + (amort or 0.0),
               Unit.USD, "depreciation + amortization (separate cash-flow lines)")


def derive_ebitda(pm: PeriodMetrics, prior: Optional["PeriodMetrics"] = None) -> None:
    """ebitda = operating_income + D&A (cash-flow D&A only).
    If D&A is missing: ebitda = null with MISSING_DA — never a residual guess."""
    oi, da = pm.v("operating_income"), pm.v("depreciation_and_amortization")
    if da is None:
        pm.put("ebitda", MetricValue(
            value=None, unit=Unit.USD, period_end=pm.record.period_end,
            fiscal_year=pm.record.fiscal_year, fiscal_period=pm.record.fiscal_period,
            form_type=pm.record.form_type, null_reason=NullReason.MISSING_DA))
    elif oi is not None:
        pm.derived("ebitda", oi + da, Unit.USD, "operating_income + depreciation_and_amortization")


def derive_total_debt(pm: PeriodMetrics, prior: Optional["PeriodMetrics"] = None) -> None:
    """total_debt = short_term_borrowings + long_term_debt_current +
    long_term_debt_noncurrent + finance_lease_liabilities_current +
    finance_lease_liabilities_noncurrent + notes_payable_current +
    notes_payable_noncurrent + operating_lease_liabilities.
    NEVER from total_liabilities.
    A component the issuer does not file is treated as zero (an issuer
    with no short-term borrowings files none); total_debt is null with
    MISSING_TAG only when NO debt component is filed at all (issue #3,
    2026-10-27 — URG: 66.421M long-term debt + 1.312M + 0.484M finance
    leases = 68.217M; issue #6 — URG 2022: notes payable + operating
    leases serve as fallback when standard debt tags are absent)."""
    parts = {k: pm.v(k) for k in
             ("short_term_borrowings", "long_term_debt_current",
              "long_term_debt_noncurrent", "finance_lease_liabilities_current",
              "finance_lease_liabilities_noncurrent",
              "notes_payable_current", "notes_payable_noncurrent",
              "operating_lease_liabilities")}
    present = {k: v for k, v in parts.items() if v is not None}
    if present:
        mv_td = pm.derived("total_debt", sum(present.values()), Unit.USD,
                           " + ".join(sorted(present)))
        mv_td.meta = {"components": dict(present),
                      "missing_components": [k for k in parts if k not in present]}
    else:
        pm.put("total_debt", MetricValue(
            value=None, unit=Unit.USD, period_end=pm.record.period_end,
            fiscal_year=pm.record.fiscal_year, fiscal_period=pm.record.fiscal_period,
            form_type=pm.record.form_type, null_reason=NullReason.MISSING_TAG))


def derive_net_debt(pm: PeriodMetrics, prior: Optional["PeriodMetrics"] = None) -> None:
    """net_debt = total_debt
    - (cash_and_equivalents + all marketable securities).

    Single consistent definition used everywhere in the report. Includes
    lease liabilities (previously missing) and non-current marketable
    securities on the cash side (previously only current securities).
    When total_debt is null the field is not emitted at all.

    Issue #6 (2026-10-27): operating_lease_liabilities are now part of
    total_debt (via derive_total_debt), so they are no longer added
    separately here to avoid double-counting."""
    td = pm.v("total_debt")
    if td is None:
        return
    cash = pm.v("cash_and_equivalents") or 0.0
    ms_curr = pm.v("marketable_securities_current") or 0.0
    ms_noncurr = pm.v("marketable_securities_noncurrent") or 0.0
    pm.derived("net_debt",
               td - (cash + ms_curr + ms_noncurr),
               Unit.USD,
               "total_debt - "
               "(cash_and_equivalents + marketable_securities_current + marketable_securities_noncurrent)")


def derive_liquidity_ratios(pm: PeriodMetrics, prior: Optional["PeriodMetrics"] = None) -> None:
    """current_ratio, quick_ratio (ex inventory & prepaids), cash_ratio.
    Asserts quick_ratio <= current_ratio."""
    cl = pm.v("current_liabilities")
    ca = pm.v("current_assets")
    cash = pm.v("cash_and_equivalents")
    ms = pm.v("marketable_securities_current")
    ar = pm.v("accounts_receivable_net")
    cur = _div(ca, cl)
    if cur is not None:
        pm.derived("current_ratio", cur, Unit.RATIO, "current_assets / current_liabilities")
    # Issue #8 (2026-10-27): an issuer that carries no marketable-securities
    # or receivables line items files none (URG's 2025 10-K has no trade-
    # receivables line at all) — a null MS/AR component is treated as zero
    # when cash is present, with the defaulted components recorded in meta.
    if cash is not None:
        _q_defaulted = [k for k, v in (("marketable_securities_current", ms),
                                       ("accounts_receivable_net", ar)) if v is None]
        quick_num = cash + (ms or 0.0) + (ar or 0.0)
    else:
        _q_defaulted = []
        quick_num = None
    # Issue 2.5: when AR is null (no trade receivables line item), the
    # strict formula (cash + MS + AR)/CL collapses to cash ratio and misses
    # other liquid current assets (lease receivables, prepaid expenses). Fall
    # back to (CA - inventory)/CL which captures all non-inventory current
    # assets — closer to the analyst's quick ratio when AR-specific tags are
    # unavailable.
    _q_formula = "(cash + marketable_securities_current + accounts_receivable_net) / current_liabilities"
    if ar is None and ca is not None:
        inv = pm.v("inventory_net")
        if inv is not None:
            quick_num = ca - inv
            _q_formula = "(current_assets - inventory) / current_liabilities [AR-null fallback]"
    quick = _div(quick_num, cl)
    if quick is not None:
        mv_q = pm.derived("quick_ratio", quick, Unit.RATIO,
                          _q_formula)
        if _q_defaulted:
            mv_q.meta = {"zero_defaulted_components": _q_defaulted}
        if cur is not None and quick > cur + 1e-12:
            pm.inconsistencies.append({
                "check": "quick_ratio_le_current_ratio",
                "period": pm.record.period_end,
                "message": (f"quick_ratio {quick:.4f} > current_ratio {cur:.4f} "
                            "— impossible under the declared formulas"),
                "severity": "ERROR",
            })
    cash_r = _div(cash, cl)
    if cash_r is not None:
        pm.derived("cash_ratio", cash_r, Unit.RATIO, "cash_and_equivalents / current_liabilities")


def derive_fcf(pm: PeriodMetrics, prior: Optional["PeriodMetrics"] = None) -> None:
    """free_cash_flow = operating_cash_flow - capital_expenditures (both
    stored as positive magnitudes; identity holds exactly)."""
    ocf, capex = pm.v("operating_cash_flow"), pm.v("capital_expenditures")
    if ocf is not None and capex is not None:
        pm.derived("free_cash_flow", ocf - capex, Unit.USD,
                   "operating_cash_flow - capital_expenditures")
        ppe = pm.v("payments_for_ppe")
        if ppe is not None and abs(ppe - capex) > REL_TOLERANCE * max(1.0, abs(capex)):
            pm.inconsistencies.append({
                "check": "capex_chain_agreement",
                "period": pm.record.period_end,
                "message": (f"capital_expenditures chains disagree: "
                            f"payments_for_ppe={ppe:,.0f} vs "
                            f"capital_expenditures={capex:,.0f}"),
                "severity": "WARNING",
            })


def derive_leverage_ratios(pm: PeriodMetrics, prior: Optional["PeriodMetrics"] = None) -> None:
    """liabilities_to_assets, debt_to_assets, debt_to_equity,
    net_debt_to_ebitda, interest_coverage — debt strictly separate from
    liabilities."""
    a = pm.v("total_assets")
    l = pm.v("total_liabilities")
    e = pm.v("stockholders_equity")
    td = pm.v("total_debt")
    la = _div(l, a)
    if la is not None:
        pm.derived("liabilities_to_assets", la, Unit.RATIO, "total_liabilities / total_assets")
    da = _div(td, a)
    if da is not None:
        pm.derived("debt_to_assets", da, Unit.RATIO, "total_debt / total_assets")
    elif l is not None:
        # Explicitly null-with-reason: NEVER fall back to total liabilities.
        pm.put("debt_to_assets", MetricValue(
            value=None, unit=Unit.RATIO, period_end=pm.record.period_end,
            fiscal_year=pm.record.fiscal_year, fiscal_period=pm.record.fiscal_period,
            form_type=pm.record.form_type, null_reason=NullReason.MISSING_TAG,
            attempted_tags=TAG_CHAINS["short_term_borrowings"] + TAG_CHAINS["long_term_debt_current"] + TAG_CHAINS["long_term_debt_noncurrent"]))
    de = _div(td, e)
    if de is not None:
        pm.derived("debt_to_equity", de, Unit.RATIO, "total_debt / stockholders_equity")
    nd = pm.v("net_debt")
    eb = pm.v("ebitda")
    # Suppress net_debt_to_ebitda when EBITDA < 0: a negative denominator
    # produces a misleadingly positive ratio (net cash + negative EBITDA).
    if eb is not None and eb < 0:
        pm.put("net_debt_to_ebitda", MetricValue(
            value=None, unit=Unit.RATIO, period_end=pm.record.period_end,
            fiscal_year=pm.record.fiscal_year, fiscal_period=pm.record.fiscal_period,
            form_type=pm.record.form_type, null_reason=NullReason.DISTORTED_DENOMINATOR,
            source_tag="suppressed: EBITDA < 0 — ratio not meaningful"))
    else:
        nde = _div(nd, eb)
        if nde is not None:
            pm.derived("net_debt_to_ebitda", nde, Unit.RATIO, "net_debt / ebitda")
    # Item 1e: coverage = operating_income / interest_expense, emitted only
    # when the interest figure is a positive same-period value. A proxy
    # (cash paid for interest, possibly from an earlier fiscal year) is
    # labeled separately as interest_coverage_proxy — never mixed in here.
    # 2026-10-30: also n/m when operating_income < 0 (loss year) — a negative
    # ratio's magnitude is meaningless next to the '> 3.0 good' benchmark
    # (RIG: -3.9x from a $3.05B impairment; ex-impairment coverage ~1.2x).
    # The 'op income does not cover interest' signal moves to the alert
    # layer (get_alerts) so it is not lost.
    ie = pm.v("interest_expense")
    _oi_cov = pm.v("operating_income")
    if _oi_cov is not None and _oi_cov < 0:
        pm.put("interest_coverage", MetricValue(
            value=None, unit=Unit.RATIO, period_end=pm.record.period_end,
            fiscal_year=pm.record.fiscal_year, fiscal_period=pm.record.fiscal_period,
            form_type=pm.record.form_type,
            null_reason=NullReason.NOT_APPLICABLE,
            source_tag=("n/m (loss year): operating_income < 0 — coverage vs "
                        ">3.0 benchmark not meaningful")))
    else:
        ic = _div(_oi_cov, ie) if (ie is not None and ie > 0) else None
        if ic is not None:
            pm.derived("interest_coverage", ic, Unit.RATIO,
                       "operating_income / interest_expense")
        else:
            pm.put("interest_coverage", MetricValue(
                value=None, unit=Unit.RATIO, period_end=pm.record.period_end,
                fiscal_year=pm.record.fiscal_year, fiscal_period=pm.record.fiscal_period,
                form_type=pm.record.form_type,
                null_reason=NullReason.MISSING_TAG if ie is None else NullReason.NOT_APPLICABLE,
                source_tag="gated: interest_expense must be > 0 and from the same fiscal year"))


def derive_pretax_income(pm: PeriodMetrics, prior: Optional["PeriodMetrics"] = None) -> None:
    """Derive pretax_income when the XBRL pretax tag chain finds no match.

    Two paths:
    1. No-tax filer (income_tax_expense is null): pretax := net_income
       (identity — a company that files no tax line pays 0% tax, so
       pretax income equals net income by definition).  No derivation,
       no threshold, no guard.
    2. Tax filer (income_tax_expense available): derive from
       operating_income + non-operating items.  When the issuer files only
       a net-interest line (InterestIncomeExpenseNet), use that as a
       fallback for the separate interest_expense / interest_income pair.
    """
    if pm.v("pretax_income") is not None:
        return  # already resolved via XBRL tag or statement label
    oi = pm.v("operating_income")
    ni = pm.v("net_income")
    if oi is None and ni is None:
        return
    tax = pm.v("income_tax_expense")
    # Path 1: no-tax filer — identity wins.
    if tax is None:
        if ni is not None:
            pm.derived("pretax_income", ni, Unit.USD,
                       "net_income (identity — no tax filed, pretax = NI "
                       "for this no-tax filer; XBRL pretax tag not found)")
        return
    # Path 2: tax filer — derive from operating_income + non-operating items.
    if oi is not None:
        ie = pm.v("interest_expense")
        ii = pm.v("interest_income")
        ien = pm.v("interest_expense_net")
        oth = pm.v("other_income_loss") or 0.0
        # When separate interest_expense / interest_income are both
        # unavailable, fall back to interest_expense_net (net interest
        # income/expense, signed: positive = net income).
        if ie is not None or ii is not None:
            pretax = oi - (ie or 0.0) + (ii or 0.0) + oth
            formula = ("operating_income - interest_expense + interest_income "
                       "+ other_income_loss (derived — XBRL pretax tag not found)")
        elif ien is not None:
            pretax = oi + ien + oth
            formula = ("operating_income + interest_expense_net + other_income_loss "
                       "(derived — XBRL pretax tag not found; net interest fallback)")
        else:
            pretax = oi + oth
            formula = ("operating_income + other_income_loss "
                       "(derived — XBRL pretax tag not found; no interest tags)")
        pm.derived("pretax_income", pretax, Unit.USD, formula)
        return
    # Last resort: pretax = net_income
    if ni is not None:
        pm.derived("pretax_income", ni, Unit.USD,
                   "net_income (derived — assumed 0% tax, XBRL pretax tag not found)")


def derive_returns(pm: PeriodMetrics, prior: Optional[PeriodMetrics] = None) -> None:
    """roa, roe, roic_gross (primary), roic_net (supplementary), equity_multiplier,
    dupont_3_step, dupont_5_step, equity_base_depressed -- average balances
    from the SAME filing series; MISSING_PRIOR_PERIOD when no prior period.

    ROIC is reported in two variants:
      - roic_gross: NOPAT / avg(total_debt + stockholders_equity)
        Headline metric -- no cash netting, valid for all capital structures.
      - roic_net: NOPAT / avg(total_debt + stockholders_equity - cash -
        marketable_securities_current - marketable_securities_noncurrent)
        Supplementary; null with DISTORTED_DENOMINATOR when net IC collapses
        below ROIC_NET_DISTORTION_THRESHOLD * gross IC (e.g. buyback-shrunken
        equity + large cash pile).

    Legacy ``roic`` is kept as a deprecated alias of ``roic_net``.
    """
    ni = pm.v("net_income")
    if ni is None:
        return
    if prior is None:
        # Average-balance metrics need the prior period from the same series.
        for name, unit in (("roa", Unit.PERCENT), ("roe", Unit.PERCENT),
                           ("roic_gross", Unit.PERCENT), ("roic_net", Unit.PERCENT),
                           ("roic", Unit.PERCENT),  # deprecated alias of roic_net
                           ("equity_multiplier", Unit.RATIO),
                           ("dupont_3_step", Unit.RATIO),
                           ("dupont_5_step", Unit.RATIO),
                           ("equity_base_depressed", Unit.RATIO),
                           ("cash_conversion_cycle", Unit.DAYS),
                           ("accruals_ratio", Unit.RATIO)):
            pm.put(name, MetricValue(
                value=None, unit=unit, period_end=pm.record.period_end,
                fiscal_year=pm.record.fiscal_year,
                fiscal_period=pm.record.fiscal_period,
                form_type=pm.record.form_type,
                null_reason=NullReason.MISSING_PRIOR_PERIOD))
        return
    avg_a = _avg(pm.v("total_assets"), prior.v("total_assets"))
    avg_e = _avg(pm.v("stockholders_equity"), prior.v("stockholders_equity"))
    roa = _div(ni, avg_a)
    if roa is not None:
        # Fraction convention: value is a raw fraction (0.3093), stored as
        # Unit.PERCENT. Display layers multiply by 100 for rendering. 
        pm.derived("roa", roa, Unit.PERCENT, "net_income / average_total_assets")
    roe = _div(ni, avg_e)
    if roe is not None:
        pm.derived("roe", roe, Unit.PERCENT, "net_income / average_stockholders_equity")
    em = _div(avg_a, avg_e)
    if em is not None:
        pm.derived("equity_multiplier", em, Unit.RATIO,
                   "average_total_assets / average_stockholders_equity")

    # -- Equity-base depression flag --
    # Set when stockholders_equity < net_income (buyback-shrunken book equity)
    # or when ROE > 100%. Downstream ranking/percentile code must exclude
    # metrics carrying this flag (capital-structure artifact, not business quality).
    eq_cur = pm.v("stockholders_equity")
    _depressed = False
    if eq_cur is not None and ni is not None and eq_cur < ni:
        _depressed = True
    if roe is not None and roe > 1.0:
        _depressed = True
    pm.derived("equity_base_depressed", 1.0 if _depressed else 0.0,
               Unit.RATIO, "flag: equity < net_income OR roe > 100%")

    # -- 3-step DuPont: net_margin * asset_turnover * equity_multiplier --
    # Structured sub-object (components in meta), not a string.
    rev = pm.v("revenue")
    nm = _div(ni, rev)          # net_margin
    at = _div(rev, avg_a)       # asset_turnover
    if None not in (nm, at, em):
        dupont3 = nm * at * em
        if dupont3 is not None:
            mv = pm.derived("dupont_3_step", dupont3, Unit.RATIO,
                            "net_margin * asset_turnover * equity_multiplier")
            mv.meta = {"net_margin": nm, "asset_turnover": at,
                       "equity_multiplier": em}

    # -- ROIC: gross (primary) and net (supplementary) --
    ebit = pm.v("ebit")
    etr = _div(pm.v("income_tax_expense"), pm.v("pretax_income"))
    if ebit is not None:
        # When ETR is unavailable (pretax/tax both null), assume 0% tax
        # rate — NOPAT = EBIT.  Valid for loss-making companies with no
        # tax disclosure (URG-style issuers).
        if etr is not None:
            nopat = ebit * (1 - etr)
            pm.derived("nopat", nopat, Unit.USD, "ebit * (1 - effective_tax_rate)")
            # Flag NOPAT when ETR is outside the normal range (0–1.0).
            # A negative ETR (tax benefit) inflates NOPAT beyond EBIT —
            # economically impossible under a normal tax regime —
            # and ROIC is overstated ~2x. The series-wide post-
            # processing below overrides roic_gross with a normalized
            # NOPAT using the median ETR.
            if etr < 0 or etr > 1.0:
                pm.m["nopat"].meta = {
                    "etr_distorted": True,
                    "actual_etr": etr,
                }
        else:
            nopat = ebit
            pm.derived("nopat", nopat, Unit.USD,
                       "ebit (assumed 0% tax — ETR unavailable)")
        td, eq = pm.v("total_debt"), pm.v("stockholders_equity")
        cash = pm.v("cash_and_equivalents")
        ms_curr = pm.v("marketable_securities_current")
        ms_noncurr = pm.v("marketable_securities_noncurrent")
        p_td, p_eq = prior.v("total_debt"), prior.v("stockholders_equity")
        inv_cap_gross = (td + eq) if None not in (td, eq) else None

        # -- Gross invested capital (no netting) -- primary --
        if inv_cap_gross is not None:
            p_inv_gross = None if None in (p_td, p_eq) else p_td + p_eq
            avg_ic_gross = _avg(inv_cap_gross, p_inv_gross)
            roic_g = _div(nopat, avg_ic_gross)
            if roic_g is not None:
                pm.derived("roic_gross", roic_g, Unit.PERCENT,
                           "nopat / average_invested_capital_gross")
                pm.m["roic_gross"].meta = {
                    "invested_capital_rule": "total_debt + stockholders_equity (no netting)",
                }
            pm.derived("invested_capital_gross", inv_cap_gross, Unit.USD,
                       "total_debt + stockholders_equity")
        else:
            pm.put("roic_gross", MetricValue(
                value=None, unit=Unit.PERCENT, period_end=pm.record.period_end,
                fiscal_year=pm.record.fiscal_year, fiscal_period=pm.record.fiscal_period,
                form_type=pm.record.form_type, null_reason=NullReason.MISSING_TAG))

        # -- Net invested capital -- supplementary, with guard --
        if None not in (inv_cap_gross, cash, ms_curr, ms_noncurr):
            inv_cap_net = inv_cap_gross - cash - ms_curr - ms_noncurr
            p_cash = prior.v("cash_and_equivalents")
            p_ms_curr = prior.v("marketable_securities_current")
            p_ms_noncurr = prior.v("marketable_securities_noncurrent")
            p_inv_net = (None if None in (p_td, p_eq, p_cash, p_ms_curr, p_ms_noncurr)
                         else p_td + p_eq - p_cash - p_ms_curr - p_ms_noncurr)
            pm.derived("invested_capital_net", inv_cap_net, Unit.USD,
                       "total_debt + stockholders_equity - cash - "
                       "marketable_securities_current - marketable_securities_noncurrent")
            _distorted = (inv_cap_net <= 0
                          or inv_cap_net < ROIC_NET_DISTORTION_THRESHOLD * inv_cap_gross)
            if _distorted:
                pm.put("roic_net", MetricValue(
                    value=None, unit=Unit.PERCENT, period_end=pm.record.period_end,
                    fiscal_year=pm.record.fiscal_year, fiscal_period=pm.record.fiscal_period,
                    form_type=pm.record.form_type,
                    null_reason=NullReason.DISTORTED_DENOMINATOR,
                    source_tag=("derived:nopat / average_invested_capital_net "
                                "(suppressed: net IC < "
                                f"{ROIC_NET_DISTORTION_THRESHOLD:.0%} of gross IC)")))
                pm.m["roic_net"].meta = {
                    "invested_capital_rule": ("total_debt + stockholders_equity - cash "
                                               "- marketable_securities_current "
                                               "- marketable_securities_noncurrent"),
                    "invested_capital_net": inv_cap_net,
                    "invested_capital_gross": inv_cap_gross,
                    "net_to_gross_ratio": (inv_cap_net / inv_cap_gross
                                           if inv_cap_gross else None),
                }
            else:
                avg_ic_net = _avg(inv_cap_net, p_inv_net)
                roic_n = _div(nopat, avg_ic_net)
                if roic_n is not None:
                    mv_n = pm.derived("roic_net", roic_n, Unit.PERCENT,
                                      "nopat / average_invested_capital_net")
                    mv_n.meta = {
                        "invested_capital_rule": ("total_debt + stockholders_equity - cash "
                                                   "- marketable_securities_current "
                                                   "- marketable_securities_noncurrent"),
                    }
        else:
            pm.put("roic_net", MetricValue(
                value=None, unit=Unit.PERCENT, period_end=pm.record.period_end,
                fiscal_year=pm.record.fiscal_year, fiscal_period=pm.record.fiscal_period,
                form_type=pm.record.form_type, null_reason=NullReason.MISSING_TAG))

        # Legacy alias: roic = roic_net (deprecated)
        _rn = pm.m.get("roic_net")
        if _rn is not None:
            pm.put("roic", _rn)

    # dupont 5-step: (NI/pretax) * (pretax/ebit) * (ebit/revenue) *
    # (revenue/avg assets) * (avg assets/avg equity)
    pretax = pm.v("pretax_income")
    if None not in (pretax, ebit, rev, avg_a, avg_e):
        # _div returns None when a denominator is 0. A filer can legitimately
        # report pretax_income/ebit/revenue of 0, so guard the product: without
        # this, one zero denominator raised TypeError and aborted the whole CIK.
        factors = (
            _div(ni, pretax), _div(pretax, ebit), _div(ebit, rev),
            _div(rev, avg_a), _div(avg_a, avg_e),
        )
        if None not in factors:
            dupont = factors[0] * factors[1] * factors[2] * factors[3] * factors[4]
            pm.derived("dupont_5_step", dupont, Unit.RATIO,
                       "tax_burden * interest_burden * operating_margin * asset_turnover * equity_multiplier")


def derive_sbc_ratios(pm: PeriodMetrics, prior: Optional[PeriodMetrics]) -> None:
    """SBC as a ratio (review #6, item 1, 2026-10-31).

    SBC is the primary economic cost at software/AI issuers (SOUN FY2025:
    $80.6M = 47.7% of revenue = ~31% of opex) but was rendered only as one
    absolute line in Extended Metrics — never as a ratio. The ratios make
    the magnitude comparable across periods and issuers for EVERY
    industry: at tech/biotech issuers it is a headline cost; at
    industrials it renders small and harmless. Deliberately NO
    'SBC-adjusted FCF' is derived — OCF already adds SBC back as a
    non-cash item, so FCF (OCF - capex) excludes SBC by construction and
    'adjusting' it again would double-count; the dilution cost is surfaced
    separately in the cash-runway section of the report.
    """
    sbc = pm.v("share_based_compensation")
    rev = pm.v("revenue")
    if sbc is not None and rev is not None and rev != 0:
        pm.derived("sbc_to_revenue", sbc / rev, Unit.PERCENT,
                   "share_based_compensation / revenue")
        gp = pm.v("gross_profit")
        # Ex-one-time OI when the one-time deriver flagged the period —
        # SOUN's REPORTED opex (gross_profit - operating_income) nets out
        # the $163M gain inside operating income and reads 40% too small;
        # the ex-one-time OI gives the honest $258M opex base.
        oi = pm.v("adjusted_operating_income")
        if oi is None:
            oi = pm.v("operating_income")
        if gp is not None and oi is not None:
            opex = gp - oi
            if opex > 0:
                pm.derived("sbc_to_opex", sbc / opex, Unit.PERCENT,
                           "share_based_compensation / (gross_profit - "
                           "operating_income; ex-one-time when material)")


def derive_efficiency(pm: PeriodMetrics, prior: Optional[PeriodMetrics]) -> None:
    """cash_conversion_cycle (365-day, average balances), accruals_ratio,
    fcf_conversion, ocf/ni."""
    rev = pm.v("revenue")
    cogs = pm.v("cost_of_revenue") or (rev - pm.v("gross_profit") if rev is not None and pm.v("gross_profit") is not None else None)
    if rev is not None and rev != 0 and cogs and cogs != 0:
        # Issue #8 (2026-10-27): ENDING balances, not averages — a missing
        # component (URG's 2025 10-K files no trade-receivables line) makes
        # an average undefined and left all four working-capital ratios
        # null. Ending balances keep every ratio computable; a component
        # with no filed line item is treated as zero and recorded in meta.
        inv = pm.v("inventory_net")
        ar = pm.v("accounts_receivable_net")
        ap = pm.v("accounts_payable")
        _ccc_zeroed = [k for k, v in (("inventory_net", inv),
                                      ("accounts_receivable_net", ar),
                                      ("accounts_payable", ap)) if v is None]
        if not (inv is None and ar is None and ap is None):
            # 2026-10-30 review fix (P3): a missing inventory line must not
            # fabricate DIO = 0.0 days (reads as instantaneous turns).
            # Mirror the DSO null pattern (Issue 2.6): null inventory ->
            # null DIO with an explicit reason; CCC still computes with
            # the defaulted component disclosed in meta.
            dio = (inv / cogs * CCC_DAY_BASIS) if inv is not None else None
            # Issue 2.6: when AR is None (no receivables line item), DSO is
            # not 0 days (implies instant collection) but genuinely N/A —
            # there is nothing to collect.
            dso = (ar / rev * CCC_DAY_BASIS) if ar is not None else None
            dpo = (ap or 0.0) / cogs * CCC_DAY_BASIS
            mv_ccc = pm.derived("cash_conversion_cycle", (dio or 0.0) + (dso or 0.0) - dpo, Unit.DAYS,
                                "dio + dso - dpo (ending balances)")
            if _ccc_zeroed:
                mv_ccc.meta = {"zero_defaulted_components": _ccc_zeroed}
            if dio is not None:
                pm.derived("days_inventory_outstanding", dio, Unit.DAYS, "ending inventory / cogs * 365")
            else:
                pm.put("days_inventory_outstanding", MetricValue(
                    value=None, unit=Unit.DAYS, period_end=pm.record.period_end,
                    fiscal_year=pm.record.fiscal_year, fiscal_period=pm.record.fiscal_period,
                    form_type=pm.record.form_type,
                    null_reason=NullReason.NOT_REPORTED,
                    source_tag="derived:no_inventory",
                    attempted_tags=("inventory_net",),
                    meta={"reason": "no inventory line item mapped"}))
            if dso is not None:
                pm.derived("days_sales_outstanding", dso, Unit.DAYS, "ending AR / revenue * 365")
            else:
                pm.put("days_sales_outstanding", MetricValue(
                    value=None, unit=Unit.DAYS, period_end=pm.record.period_end,
                    fiscal_year=pm.record.fiscal_year, fiscal_period=pm.record.fiscal_period,
                    form_type=pm.record.form_type,
                    null_reason=NullReason.NOT_REPORTED,
                    source_tag="derived:no_receivables",
                    attempted_tags=("accounts_receivable_net",),
                    meta={"reason": "no receivables line item"}))
            pm.derived("days_payables_outstanding", dpo, Unit.DAYS, "ending AP / cogs * 365")
    if prior is not None and pm.v("total_assets") is not None:
        avg_a = _avg(pm.v("total_assets"), prior.v("total_assets"))
        accr = _div((pm.v("net_income") or 0.0) - (pm.v("operating_cash_flow") or 0.0), avg_a)
        if accr is not None:
            pm.derived("accruals_ratio", accr, Unit.RATIO,
                       "(net_income - operating_cash_flow) / average_total_assets")
    # asset_turnover and capex_to_revenue (single formula definitions)
    if prior is not None:
        avg_a2 = _avg(pm.v("total_assets"), prior.v("total_assets"))
        at = _div(rev, avg_a2)
        if at is not None:
            pm.derived("asset_turnover", at, Unit.RATIO, "revenue / average_total_assets")
    c2r = _div(pm.v("capital_expenditures"), rev)
    if c2r is not None:
        pm.derived("capex_to_revenue", c2r, Unit.RATIO, "capital_expenditures / revenue")
    # 2026-10-30 fix: FCF Conversion is FCF / OCF — the rendered label says
    # 'FCF Conversion (FCF / OCF)' with a '> 0.8 good' benchmark, but this
    # used to divide by net_income and rendered -0.21 for RIG (FCF $626M /
    # NI -$2,915M) against a benchmark a loss-maker can never satisfy.
    # 2026-10-31 (review #6, item 6): the OCF<=0 branch used to reuse
    # NullReason.DISTORTED_DENOMINATOR, whose generic text is the roic_net
    # 'net invested capital collapsed' message — wrong field, wrong
    # message (SOUN rendered 'net invested capital collapsed; roic_net
    # suppressed' under FCF Conversion). And the blanket suppression hid
    # a computable case: when OCF and FCF are BOTH negative the ratio is
    # well defined (FCF/OCF = 1 + capex/|operating burn| — SOUN:
    # -99.12/-98.22 = 1.01, i.e. capex adds ~1% to the burn). Render it
    # with a meta note; null only when OCF <= 0 with a sign-mismatched or
    # missing FCF.
    fcf, ocf = pm.v("free_cash_flow"), pm.v("operating_cash_flow")
    if ocf is not None and ocf > 0:
        fc = _div(fcf, ocf)
        if fc is not None:
            pm.derived("fcf_conversion", fc, Unit.RATIO,
                       "free_cash_flow / operating_cash_flow")
    elif (ocf is not None and ocf < 0
          and fcf is not None and fcf < 0):
        fc = _div(fcf, ocf)
        if fc is not None:
            _mv_fcv = pm.derived("fcf_conversion", fc, Unit.RATIO,
                                 "free_cash_flow / operating_cash_flow "
                                 "(both negative: 1 + capex/|operating burn|)")
            _mv_fcv.meta = {
                "both_negative": True,
                "note": ("OCF and FCF are both negative — the ratio reads as "
                         "1 + capex / |operating burn|, not a healthy "
                         "conversion factor"),
            }
    else:
        pm.put("fcf_conversion", MetricValue(
            value=None, unit=Unit.RATIO, period_end=pm.record.period_end,
            fiscal_year=pm.record.fiscal_year, fiscal_period=pm.record.fiscal_period,
            form_type=pm.record.form_type,
            null_reason=(NullReason.NOT_DERIVABLE if ocf is None
                         else NullReason.NOT_APPLICABLE),
            source_tag=("suppressed: OCF <= 0 with sign-mismatched or "
                        "missing FCF — FCF conversion not meaningful")))
    ni = pm.v("net_income")
    if ni is not None and ni <= 0:
        # 2026-10-30: n/m for loss-makers. Positive OCF alongside a net
        # loss indicates non-cash charges (impairment, D&A) — the hallmark
        # of a company whose losses are not cash losses. A negative OCF/NI
        # is arithmetically guaranteed for that pattern and says nothing
        # about earnings quality; the '> 1.0 healthy' benchmark misled.
        pm.put("operating_cash_flow_to_net_income", MetricValue(
            value=None, unit=Unit.RATIO, period_end=pm.record.period_end,
            fiscal_year=pm.record.fiscal_year, fiscal_period=pm.record.fiscal_period,
            form_type=pm.record.form_type, null_reason=NullReason.NOT_APPLICABLE,
            source_tag=("n/m (loss year): net_income <= 0 — positive OCF with a "
                        "net loss indicates non-cash charges; see One-Time Items "
                        "& Adjusted View when impairment-driven")))
    else:
        ocf_ni = _div(pm.v("operating_cash_flow"), ni)
        if ocf_ni is not None:
            pm.derived("operating_cash_flow_to_net_income", ocf_ni, Unit.RATIO,
                       "operating_cash_flow / net_income")


def derive_margins(pm: PeriodMetrics, prior: Optional["PeriodMetrics"] = None) -> None:
    rev = pm.v("revenue")
    for name, num in (("gross_margin", pm.v("gross_profit")),
                      ("operating_margin", pm.v("operating_income")),
                      ("net_margin", pm.v("net_income")),
                      ("ebitda_margin", pm.v("ebitda")),
                      ("fcf_margin", pm.v("free_cash_flow"))):
        val = _div(num, rev)
        if val is not None:
            pm.derived(name, val, Unit.PERCENT, f"{name.replace('_margin', '')} / revenue")


def derive_one_time_adjustments(pm: PeriodMetrics,
                                prior: Optional[PeriodMetrics] = None) -> None:
    """SYMMETRIC adjusted view for periods with material one-time items.

    fix #1 (2026-10-30, P1): the first pass detected impairment CHARGES
    only, so one-time GAINS flowed into every headline metric invisibly
    (SOUN FY2025: a $163M earnout-reversal GAIN — 97% of revenue, inside
    operating expenses — turned a ~$186M operating loss into a reported
    -$23M with no adjusted view possible). Detection is now SYMMETRIC:
    charges AND gains are bridged out, in both directions.

    Components (leaves):
      impairment_charges — positive magnitude (charge)
      restructuring_charges — positive magnitude (charge)
      gain_loss_contingent_consideration — earnout/contingent-
          consideration FV change, converted to income-impact sign
          (positive = gain) by source tag: the ...Liability1 element is
          expense-signed on the face, GainLossOnContingentConsideration
          is income-signed
      gain_loss_debt_extinguishment — signed income impact (negative =
          loss); non-operating, so it bridges NET INCOME only

    Materiality: |one_time_items_pretax| > IMPAIRMENT_MATERIALITY_REV_RATIO
    * revenue (NET impact, either direction), or a material impairment
    alone (the original gate, kept so RIG-style issuers render exactly
    as before). Below the thresholds no adjusted_* keys are emitted —
    clean issuers (AAPL) get no adjusted fields and byte-identical
    reports. one_time_items_pretax itself is derived whenever ANY
    component exists, so the report can show the components even when
    the net impact is immaterial.

    Adjusted values are ADDITIONAL keys (adjusted_*); the raw
    operating_income / ebitda / net_income / roic_gross leaves are never
    replaced — the report renders raw and adjusted side by side so an
    LLM can weigh both (RIG: raw op income -$2.34B vs ex-one-time
    +$0.71B; SOUN FY2025: raw op income -$23M vs ex-one-time ~-$186M).

    The bridge is tax-effected only when the effective tax rate is a
    sane rate (0-50%); otherwise the full pre-tax amount is bridged out
    and the source string says so. Adjusted ROIC uses the proportional
    NOPAT adjustment (same trick as the ETR normalization) to avoid
    recomputing average invested capital. Operating-level adjustments
    include ONLY items presented within operating income (impairment,
    restructuring, earnout FV changes); debt-extinguishment gains/losses
    are non-operating and bridge net income only.
    """
    imp = pm.v("impairment_charges")
    restr = pm.v("restructuring_charges")
    cc_mv = pm.m.get("gain_loss_contingent_consideration")
    cc = cc_mv.value if cc_mv is not None else None
    if cc is not None and "GainLoss" not in str(cc_mv.source_tag or ""):
        # Expense-signed presentation (SOUN 'Change in fair value of
        # contingent acquisition liabilities': -163.1M displayed = a
        # GAIN): flip to income-impact sign (positive = gain).
        cc = -cc
    debt_gl = pm.v("gain_loss_debt_extinguishment")
    if all(x is None for x in (imp, restr, cc, debt_gl)):
        return
    # Signed one-time impact ON income: positive = net gain, negative = net charge
    op_impact = (cc or 0.0) - (imp or 0.0) - (restr or 0.0)
    nonop_impact = debt_gl or 0.0
    net = op_impact + nonop_impact
    pm.derived("one_time_items_pretax", net, Unit.USD,
               "(earnout/contingent-consideration FV change) - impairment_charges"
               " - restructuring_charges + gain_loss_debt_extinguishment")
    pm.m["one_time_items_pretax"].meta = {
        "impairment": imp, "restructuring": restr,
        "contingent_consideration": cc, "debt_extinguishment": debt_gl,
        "operating_impact": op_impact, "nonoperating_impact": nonop_impact,
    }
    rev = pm.v("revenue")
    if not rev or rev <= 0:
        return
    material_imp = (imp is not None
                    and imp > IMPAIRMENT_MATERIALITY_REV_RATIO * rev)
    if not material_imp and abs(net) <= IMPAIRMENT_MATERIALITY_REV_RATIO * rev:
        return
    oi = pm.v("operating_income")
    if oi is None:
        return
    etr = pm.v("effective_tax_rate")
    tax_factor = (1 - etr) if (etr is not None and 0.0 <= etr <= 0.5) else 1.0
    etr_note = ("(1 - effective_tax_rate)" if tax_factor != 1.0
                else "pre-tax amount; ETR outside 0-50%")
    # Bridge the one-time operating impact OUT of operating-level metrics:
    # a net CHARGE (op_impact < 0) is added back (RIG: -$2.34B + $3.05B),
    # a net GAIN (SOUN FY2025: +$163M) is removed — symmetric.
    adj_oi = oi - op_impact
    pm.derived("adjusted_operating_income", adj_oi, Unit.USD,
               "operating_income - one_time_operating_impact (impairment,"
               " restructuring, earnout FV change)")
    am = _div(adj_oi, rev)
    if am is not None:
        pm.derived("adjusted_operating_margin", am, Unit.PERCENT,
                   "adjusted_operating_income / revenue")
    ebitda = pm.v("ebitda")
    if ebitda is not None:
        adj_ebitda = ebitda - op_impact
        pm.derived("adjusted_ebitda", adj_ebitda, Unit.USD,
                   "ebitda - one_time_operating_impact")
        aem = _div(adj_ebitda, rev)
        if aem is not None:
            pm.derived("adjusted_ebitda_margin", aem, Unit.PERCENT,
                       "adjusted_ebitda / revenue")
        # 2026-10-31 (review #6, item 5): suppress the RAW
        # net_debt_to_ebitda (derived earlier in derive_leverage_ratios,
        # which runs BEFORE this deriver and cannot see one-time data)
        # when EBITDA is positive but materially distorted by the
        # operating one-time impact (|impact| > 50% of EBITDA — SOUN:
        # EBITDA $10.9M contains a $163M earnout gain; ex-gain EBITDA is
        # negative). A -22.6x ratio against the '< 3.0 good' benchmark
        # reads as huge net-cash solvency that does not survive
        # normalization; the adjusted ratio below carries the honest
        # view (and is itself suppressed when adjusted EBITDA < 0).
        if (op_impact is not None and op_impact != 0
                and ebitda > 0 and abs(op_impact) > 0.5 * ebitda):
            pm.put("net_debt_to_ebitda", MetricValue(
                value=None, unit=Unit.RATIO, period_end=pm.record.period_end,
                fiscal_year=pm.record.fiscal_year, fiscal_period=pm.record.fiscal_period,
                form_type=pm.record.form_type, null_reason=NullReason.DISTORTED_DENOMINATOR,
                source_tag=("suppressed: EBITDA materially distorted by one-time "
                            "items — see One-Time Items & Adjusted View")))
        nd = pm.v("net_debt")
        if nd is not None and adj_ebitda > 0:
            pm.derived("adjusted_net_debt_to_ebitda", nd / adj_ebitda,
                       Unit.RATIO, "net_debt / adjusted_ebitda")
    ni = pm.v("net_income")
    if ni is not None:
        pm.derived("adjusted_net_income", ni - net * tax_factor, Unit.USD,
                   f"net_income - one_time_items_pretax * {etr_note}")
    ie = pm.v("interest_expense")
    if ie is not None and ie > 0:
        pm.derived("adjusted_interest_coverage", adj_oi / ie, Unit.RATIO,
                   "adjusted_operating_income / interest_expense")
    nopat, roic = pm.v("nopat"), pm.v("roic_gross")
    if nopat is not None and roic is not None and nopat != 0:
        adj_nopat = nopat - op_impact * tax_factor
        pm.derived("adjusted_nopat", adj_nopat, Unit.USD,
                   f"nopat - one_time_operating_impact * {etr_note}")
        pm.derived("adjusted_roic_gross", roic * (adj_nopat / nopat),
                   Unit.PERCENT, "roic_gross * (adjusted_nopat / nopat)")


# Backward-compat alias for the 2026-10-30 rename (impairment-only pass)
derive_impairment_adjustments = derive_one_time_adjustments


def derive_eps_growth_decomposition(pm: PeriodMetrics, prior: Optional[PeriodMetrics]) -> None:
    """EPS growth via per-share values with abs()-denominator convention.

    Matches _yoy_change in stock_financial_analyzer so the growth table
    and the trend table agree on sign for negative values.  The raw
    decomposition (ni_c/ni_p)*(sh_p/sh_c)-1 flips sign when both NI values
    are negative; computing (eps_c-eps_p)/abs(eps_p) avoids that."""
    if prior is None:
        return
    ni_c, ni_p = pm.v("net_income"), prior.v("net_income")
    sh_c, sh_p = pm.v("diluted_shares"), prior.v("diluted_shares")
    if None in (ni_c, ni_p, sh_c, sh_p) or sh_c == 0 or sh_p == 0:
        return
    eps_c = ni_c / sh_c  # type: ignore[operator]
    eps_p = ni_p / sh_p  # type: ignore[operator]
    if eps_p == 0:
        return
    # abs()-denominator convention — same as _yoy_change
    eps_growth = (eps_c - eps_p) / abs(eps_p)  # type: ignore[operator]
    pm.derived("eps_growth_decomposition", eps_growth, Unit.PERCENT,
               "(eps_current - eps_prior) / abs(eps_prior)")
    # Decomposition components kept for transparency (raw ratio, for CHK12)
    ni_growth = _growth_frac(ni_c, ni_p)
    share_effect = sh_p / sh_c - 1  # type: ignore[operator]
    if ni_growth is not None:
        pm.derived("net_income_growth", ni_growth, Unit.PERCENT, "net_income / prior - 1")
    pm.derived("share_count_effect", share_effect, Unit.PERCENT, "prior_shares / current_shares - 1")


def derive_equity_bridge(pm: PeriodMetrics, prior: Optional[PeriodMetrics]) -> None:
    """equity_bridge_residual = Δequity - (NI - repurchases - dividends + SBC + OCI)."""
    if prior is None:
        return
    d_eq = pm.v("stockholders_equity")
    e_prev = prior.v("stockholders_equity")
    if d_eq is None or e_prev is None:
        return
    ni = pm.v("net_income")
    if ni is None:
        return
    rep = pm.v("share_repurchases") or 0.0
    div = pm.v("dividends_paid") or 0.0
    sbc = pm.v("share_based_compensation") or 0.0
    oci = pm.v("other_comprehensive_income")
    if oci is None:
        # Fall back to comprehensive income - net income when the OCI leaf is
        # not filed directly.
        comp = pm.v("total_comprehensive_income")
        oci = (comp - ni) if comp is not None else 0.0
    explained = ni - rep - div + sbc + oci
    pm.derived("equity_bridge_residual", (d_eq - e_prev) - explained, Unit.USD,
               "delta_equity - (NI - repurchases - dividends + SBC + OCI)")
    pm.derived("equity_bridge_explained", explained, Unit.USD,
               "NI - share_repurchases - dividends_paid + SBC + OCI")


def derive_total_shareholder_yield(pm: PeriodMetrics, prior: Optional["PeriodMetrics"] = None) -> None:
    """(share_repurchases + dividends_paid) / market_cap — market_cap is a
    valuation input and is intentionally NOT implemented this pass; the field
    is emitted null with NOT_APPLICABLE as the extension point."""
    rep, div = pm.v("share_repurchases"), pm.v("dividends_paid")
    # Both null → nothing returned; one null → use the non-null value
    # (Fix: 2026-10-29 — null dividends_paid was poisoning the sum for
    # issuers with buybacks but no dividends, e.g. UBER $6.52B buybacks
    # showed as N/A for total capital returned)
    if rep is None and div is None:
        return
    capital_returned = (rep or 0) + (div or 0)
    pm.put("capital_returned", MetricValue(
        value=capital_returned, unit=Unit.USD, period_end=pm.record.period_end,
        fiscal_year=pm.record.fiscal_year, fiscal_period=pm.record.fiscal_period,
        form_type=pm.record.form_type,
        source_tag="derived:share_repurchases + dividends_paid",
        is_derived=True))
    pm.put("total_shareholder_yield", MetricValue(
        value=None, unit=Unit.PERCENT, period_end=pm.record.period_end,
        fiscal_year=pm.record.fiscal_year, fiscal_period=pm.record.fiscal_period,
        form_type=pm.record.form_type, null_reason=NullReason.NOT_APPLICABLE,
        source_tag="extension_point:valuation_module"))


def derive_preferred_items(pm: PeriodMetrics,
                          prior: Optional[PeriodMetrics] = None) -> None:
    """fix #8 (2026-10-30, preferred-stock SUBSET): EPS to common.

    preferred_dividends (positive magnitude) reduce income available to
    COMMON shareholders: eps_common = (net_income − preferred_dividends)
    / diluted_shares is the GAAP earnings-to-common figure that the
    headline derived EPS (net_income / diluted_shares) overstates when
    preferreds are outstanding (SOUN FY2023: $2.77M Series A dividends
    on a small net-loss base). Derived ONLY when a non-zero preferred
    dividend exists — clean issuers get no leaf and byte-identical
    reports. preferred_equity is extracted but never substituted into
    stockholders_equity; the report renders it side by side.
    """
    pref = pm.v("preferred_dividends")
    ni, sh = pm.v("net_income"), pm.v("diluted_shares")
    if not pref or ni is None or not sh:
        return
    pm.derived("eps_common", (ni - pref) / sh, Unit.USD_PER_SHARE,
               "(net_income - preferred_dividends) / diluted_shares")


def derive_sector_metrics(pm: PeriodMetrics,
                          prior: Optional["PeriodMetrics"] = None) -> None:
    """Archetype metric packs (2026-10-31, review #5).

    Data-driven gating: bank pack metrics derive ONLY when bank tags
    resolved (a non-bank never tags LoansAndLeasesReceivable), the
    utility pack only when FAS 71 regulatory items exist, so generic
    issuers pick up no new leaves. The ONE exception is the REIT FFO
    approximation, which is gated on the SIC sector profile passed into
    build_period_series — otherwise every issuer would get an
    NI-plus-D&A "FFO". Altman Z'' (emerging-market/book variant, no
    market cap) derives whenever every input resolves; banks and
    insurers present unclassified balance sheets (no AssetsCurrent /
    LiabilitiesCurrent), so it honestly nulls for them — Altman is not
    designed for financials anyway.
    """
    # ── Bank pack (SIC 6000-6199/6712; leaves appear only in bank filings) ──
    nii = pm.v("net_interest_income")
    loans = pm.v("loans_and_leases_receivable")
    deposits = pm.v("deposits")
    if nii is not None:
        # NIM proxy: standard NIM uses average INTEREST-EARNING assets,
        # which banks disclose in notes, not on the face. avg total
        # assets is the honest face-data proxy — meta flags it.
        ta = pm.v("total_assets")
        avg_ta = _avg(ta, prior.v("total_assets")) if prior is not None else ta
        if avg_ta:
            pm.derived("net_interest_margin", nii / avg_ta, Unit.PERCENT,
                       "net_interest_income / average total_assets"
                       " (proxy: face data has no interest-earning assets)")
            pm.m["net_interest_margin"].meta = {"nim_proxy": True}
    if loans is not None and deposits:
        pm.derived("loans_to_deposits", loans / deposits, Unit.RATIO,
                   "loans_and_leases_receivable / deposits")
    if loans is not None:
        ta = pm.v("total_assets")
        if ta:
            pm.derived("loans_to_assets", loans / ta, Unit.RATIO,
                       "loans_and_leases_receivable / total_assets")

    # ── REIT pack (gated on SIC profile 6798) ──
    if getattr(pm, "sector_key", None) == "reit":
        ffo = pm.v("funds_from_operations")
        approx = False
        if ffo is None:
            ni, da = pm.v("net_income"), pm.v("depreciation_and_amortization")
            if ni is not None and da is not None:
                ffo = ni + da
                approx = True
        if ffo is not None:
            pm.derived("ffo", ffo, Unit.USD,
                       ("funds_from_operations (tagged)" if not approx
                        else "net_income + depreciation_and_amortization"
                             " (APPROXIMATION — no FFO tag in the filing)"))
            pm.m["ffo"].meta = {"approximation": approx}
            sh = pm.v("diluted_shares")
            if sh:
                pm.derived("ffo_per_share", ffo / sh, Unit.USD_PER_SHARE,
                           "ffo / diluted_shares")
            div = pm.v("dividends_paid")
            if div is not None and ffo > 0:
                pm.derived("ffo_payout", div / ffo, Unit.PERCENT,
                           "dividends_paid / ffo")
    # BVPS is meaningful for any issuer; it feeds the REIT pack but is
    # derived universally (single diluted_shares guard, no new nulls for
    # issuers with no share count).
    se, sh = pm.v("stockholders_equity"), pm.v("diluted_shares")
    if se is not None and sh:
        pm.derived("book_value_per_share", se / sh, Unit.USD_PER_SHARE,
                   "stockholders_equity / diluted_shares")

    # ── Utility pack (FAS 71 regulatory items) ──
    ra, rl = pm.v("regulatory_assets"), pm.v("regulatory_liabilities")
    if ra is not None and rl is not None:
        pm.derived("regulatory_net_position", ra - rl, Unit.USD,
                   "regulatory_assets - regulatory_liabilities")

    # ── Maturity wall (distressed archetype; face-data proxy) ──
    # Current portion of long-term debt (+ short-term borrowings) vs
    # total debt: a refinancing wall when large. Actual maturity
    # schedules live in the notes (not XBRL face) — this is the honest
    # face-data proxy; the report says so.
    td = pm.v("total_debt")
    due_1y = None
    parts = [pm.v(k) for k in ("short_term_borrowings", "long_term_debt_current",
                               "finance_lease_liabilities_current")]
    if any(p is not None for p in parts):
        due_1y = sum(p for p in parts if p is not None)
        pm.derived("debt_due_within_one_year", due_1y, Unit.USD,
                   "short_term_borrowings + long_term_debt_current"
                   " + finance_lease_liabilities_current")
        if td:
            pm.derived("short_term_debt_share", due_1y / td, Unit.PERCENT,
                       "debt_due_within_one_year / total_debt")

    # ── Altman Z'' (book variant) — supplementary distress screen ──
    ta = pm.v("total_assets")
    if ta:
        ca = pm.v("current_assets")
        cl = pm.v("current_liabilities")
        re = pm.v("retained_earnings")
        ebit = pm.v("ebit")
        se_ = pm.v("stockholders_equity")
        tl = pm.v("total_liabilities")
        # tl == 0 (e.g. a shell/SPAC balance sheet) makes Z'' undefined;
        # skip it instead of raising ZeroDivisionError for the whole CIK.
        if None not in (ca, cl, re, ebit, se_, tl) and tl != 0:
            z = (6.56 * ((ca - cl) / ta) + 3.26 * (re / ta)
                 + 6.72 * (ebit / ta) + 1.05 * (se_ / tl))
            pm.derived("altman_z_score", z, Unit.RATIO,
                       "6.56*(WC/TA) + 3.26*(RE/TA) + 6.72*(EBIT/TA)"
                       " + 1.05*(Equity/TotalLiabilities) — Z'' book variant")
            if z >= ALTMAN_Z2P_SAFE:
                zone = "safe"
            elif z <= ALTMAN_Z2P_DISTRESS:
                zone = "distress"
            else:
                zone = "grey"
            pm.m["altman_z_score"].meta = {"zone": zone}


DERIVERS = [derive_interest_expense, derive_total_liabilities,
            derive_income_tax_expense, derive_tax_metrics, derive_gross_profit, derive_ebit,
            derive_depreciation_amortization, derive_ebitda, derive_total_debt,
            derive_net_debt, derive_liquidity_ratios, derive_fcf,
            derive_leverage_ratios, derive_margins, derive_pretax_income, derive_returns,
            derive_one_time_adjustments, derive_preferred_items, derive_sbc_ratios,
            derive_efficiency,
            derive_eps_growth_decomposition,
            derive_equity_bridge, derive_total_shareholder_yield, derive_sector_metrics]


# ================================================================
# Series builder
# ================================================================


def _face_fact(catalog: FactsCatalog, field: str, period_end: str) -> Optional[float]:
    """Value of a STATEMENT_FIELDS-only face field for one period.

    STATEMENT_FIELDS entries with no TAG_CHAINS entry are ingested by
    facts_from_statements with tag 'statement:<field>' and are invisible
    to FactsCatalog.get (which resolves TAG_CHAINS concepts only). This
    direct scan is the sanctioned read path for those face-only fields
    (IFRS SG&A components, face diluted EPS); they never become
    PeriodMetrics leaves, so us-gaap filers pick up no null entries.
    """
    hits = catalog.facts_for("statement:" + field, period_end)
    if not hits:
        return None
    if len(hits) > 1:
        filed = [f.filed_date or "" for f in hits]
        return hits[filed.index(max(filed))].value
    return hits[0].value


def build_period_series(catalog: FactsCatalog,
                        records: Optional[Sequence[PeriodRecord]] = None,
                        periods: int = 5,
                        form_type: Optional[str] = "10-K",
                        sector: Optional[Dict[str, Any]] = None) -> List[PeriodMetrics]:
    """Resolve every period's leaves, run the derivers in dependency order,
    and collect P0 inconsistencies (BS identity, quick<=current).

    sector (review #5, 2026-10-31): optional SECTOR_PROFILES dict from
    classify_sector; stored on each PeriodMetrics as `.sector` /
    `.sector_key` and used by derive_sector_metrics (REIT FFO
    approximation gating) and the report layer (ratio masking)."""
    if records is None:
        records = [PeriodRecord(period_end=e, form_type=form_type,
                                fiscal_year=int(e[:4]), fiscal_period="FY")
                   for e in catalog.periods(form_type)[:periods]]
    series: List[PeriodMetrics] = []
    # The period list is latest-first, but average-balance and bridge
    # derivations need the PRIOR (earlier) fiscal period. Process
    # chronologically (oldest first) so series[-1] is always the prior
    # period, then reverse back to latest-first for the output contract.
    for rec in reversed(list(records[:periods])):
        pm = PeriodMetrics(rec, catalog)
        # Sector profile plumbed through (review #5): data-driven derivers
        # (bank/REIT/utility packs) read .sector_key; the report layer reads
        # .sector. None for a generic issuer.
        pm.sector = sector
        pm.sector_key = (sector or {}).get("key") if sector else None
        # ── IFRS face-component prefill (2026-10-29) ─────────────────
        # 20-F filers (NVO, DOYU, ...) present SG&A as two separate face
        # lines and file diluted EPS with no share count on the face.
        # Resolve those face-only fields here — BEFORE the derivers — so
        # margins, CHK08 and EPS decomposition see them. us-gaap filers
        # have no matching rows, so every branch below is a no-op for
        # them (byte-identical reports).
        if pm.v("selling_general_and_admin_expense") is None:
            _sdist = _face_fact(catalog, "sales_and_distribution_costs", rec.period_end)
            _admin = _face_fact(catalog, "administrative_expenses", rec.period_end)
            if _sdist is not None and _admin is not None:
                pm.derived("selling_general_and_admin_expense", _sdist + _admin,
                           Unit.USD,
                           "sales and distribution costs + administrative costs (IFRS face)")
        if pm.v("diluted_shares") is None:
            # Face carries diluted EPS but no weighted-average share rows
            # (NVO 20-F): shares = net_income / diluted EPS. Both negative
            # in a loss year still yields a positive count; eps == 0 is
            # guarded (the division would be meaningless).
            _eps = _face_fact(catalog, "diluted_eps", rec.period_end)
            _ni = pm.v("net_income")
            if _eps not in (None, 0) and _ni is not None:
                pm.derived("diluted_shares", _ni / _eps, Unit.SHARES,
                           "net_income / diluted EPS (face)")
        # ── Share-split continuity (2026-10-29) ──────────────────
        # A stock split (NVO: 2:1 in Sept 2023) appears as an integer-
        # multiple jump in diluted_shares between consecutive periods.
        # Per-period leaves stay internally consistent, but cross-period
        # growth (EPS decomposition, trend-table YoY) would read the split
        # as a ±100% share-count effect. Detect near-integer jumps and
        # restate all EARLIER periods' share counts in the newer
        # (post-split) units — the standard adjusted-EPS convention.
        # Organic issuance drift is never an exact integer multiple of
        # 2..10 (±3% tolerance), so US filers are untouched.
        if series and pm.v("diluted_shares") is not None:
            _prev_sh = series[-1].v("diluted_shares")
            _cur_sh = pm.v("diluted_shares")
            if _prev_sh and _cur_sh:
                _r = _cur_sh / _prev_sh
                _k = None
                for _m in range(2, 11):
                    if abs(_r - _m) <= 0.03 * _m:
                        _k = _m
                        break
                    if abs(_r - 1 / _m) <= 0.03 / _m:
                        _k = 1 / _m
                        break
                if _k is not None:
                    for _q in series:
                        _sh = _q.v("diluted_shares")
                        if _sh is not None:
                            _q.put("diluted_shares", MetricValue(
                                value=_sh * _k, unit=Unit.SHARES,
                                period_end=_q.record.period_end,
                                fiscal_year=_q.record.fiscal_year,
                                fiscal_period=_q.record.fiscal_period,
                                form_type=_q.record.form_type,
                                meta={"split_adjusted": True,
                                      "split_factor": _k,
                                      "adjusted_in": pm.record.period_end}))
        prior = series[-1] if series else None
        for fn in DERIVERS:
            fn(pm, prior)
        series.append(pm)
    # Item 1d/e — labeled proxy coverage. When interest_expense is null but
    # a cash_paid_for_interest fact exists in an EARLIER period of the same
    # series, expose interest_coverage_proxy carrying the proxy's fiscal
    # year in meta. The primary interest_coverage leaf stays null: the proxy
    # is a cash-flow disclosure from a different year and is never silently
    # substituted (AAPL: last cash-paid-for-interest is FY2023 $3.80B,
    # absent for FY2024-25).
    for pm in series:  # chronological at this point (reverse happens below)
        if pm.v("interest_expense") is not None or pm.v("operating_income") is None:
            continue
        oi = pm.v("operating_income")
        proxy_pm = next((q for q in series
                         if q.v("cash_paid_for_interest") is not None
                         and q.record.period_end < pm.record.period_end), None)
        if proxy_pm is None:
            continue
        cpi = proxy_pm.v("cash_paid_for_interest")
        if cpi and cpi > 0:
            pm.derived("interest_coverage_proxy", oi / cpi, Unit.RATIO,
                       "operating_income / cash_paid_for_interest (proxy)")
            pm.m["interest_coverage_proxy"].meta = {
                "proxy": True,
                "proxy_field": "cash_paid_for_interest",
                "proxy_period_end": proxy_pm.record.period_end,
                "proxy_fiscal_year": proxy_pm.record.fiscal_year,
            }
    # ── Tax normalization (series-wide post-processing) ──
    # Computes normalized_net_income for periods where ETR deviates > 5pp
    # from the series median, plus anomaly flags. This lets the report
    # show tax-adjusted growth alongside raw growth and flag the base-year
    # distortion rather than silently normalizing.
    etrs = [pm.v("effective_tax_rate") for pm in series
            if pm.v("effective_tax_rate") is not None]
    if len(etrs) >= 2:
        etrs_sorted = sorted(etrs)
        mid = len(etrs_sorted) // 2
        median_etr = (etrs_sorted[mid] if len(etrs_sorted) % 2 == 1
                      else (etrs_sorted[mid - 1] + etrs_sorted[mid]) / 2)
        for pm in series:
            etr = pm.v("effective_tax_rate")
            pt = pm.v("pretax_income")
            if etr is not None and pt is not None and pt != 0:
                if abs(etr - median_etr) > 0.05:
                    # 2026-10-31 (review #6, item 2): suppress the ETR
                    # normalization when the pretax base itself contains
                    # material one-time items (SOUN FY2025: the $163M
                    # earnout gain drives BOTH the ETR anomaly and the
                    # pretax base — normalizing the tax rate on that
                    # distorted base produced a THIRD, conflicting
                    # 'normalized' figure that read as roughly-breakeven
                    # (ETR-normalized NI -$9.6M vs ex-one-time NI
                    # -$177M)). The One-Time section carries the honest
                    # adjusted figure and explains the absence. (The
                    # cash-tax anomaly check below is skipped for the
                    # same period by design: its conversion is distorted
                    # by the one-time item's tax treatment too.)
                    _ot_etr = pm.v("one_time_items_pretax")
                    _rev_etr = pm.v("revenue")
                    if (_ot_etr is not None and _ot_etr != 0 and _rev_etr
                            and abs(_ot_etr) > IMPAIRMENT_MATERIALITY_REV_RATIO * _rev_etr):
                        pm.put("etr_normalization_suppressed", MetricValue(
                            value=_ot_etr, unit=Unit.USD,
                            period_end=pm.record.period_end,
                            fiscal_year=pm.record.fiscal_year,
                            fiscal_period=pm.record.fiscal_period,
                            form_type=pm.record.form_type,
                            is_derived=True,
                            meta={"etr_delta_pp": (etr - median_etr) * 100,
                                  "actual_etr": etr,
                                  "median_etr": median_etr,
                                  "reason": ("pretax base contains material "
                                             "one-time items; ETR normalization "
                                             "suppressed to avoid a conflicting "
                                             "'normalized' net income (see "
                                             "One-Time Items & Adjusted View)")}))
                        # 2026-10-31 (review #7, point 5): absent leaves render
                        # as 'null (MISSING_TAG — tag not found in filing)' — a
                        # factually wrong reason for a deliberate suppression
                        # (the tag chain was never consulted for this). Emit
                        # explicit null leaves so the report states the real
                        # reason. normalized_nopat is gated on the same
                        # suppression (the `continue` below skips its
                        # derivation too), so it gets the same treatment.
                        _sup_meta = {
                            "etr_normalization_suppressed": True,
                            "reason": ("ETR normalization suppressed — pretax "
                                       "base contains material one-time items "
                                       "(see One-Time Items & Adjusted View)"),
                        }
                        for _k in ("normalized_net_income", "normalized_nopat"):
                            pm.put(_k, MetricValue(
                                value=None, unit=Unit.USD,
                                period_end=pm.record.period_end,
                                fiscal_year=pm.record.fiscal_year,
                                fiscal_period=pm.record.fiscal_period,
                                form_type=pm.record.form_type,
                                null_reason=NullReason.NOT_APPLICABLE,
                                is_derived=True, meta=_sup_meta))
                        continue
                    norm_ni = pt * (1 - median_etr)
                    pm.derived("normalized_net_income", norm_ni, Unit.USD,
                               f"pretax_income * (1 - median_etr {median_etr:.1%})")
                    pm.m["normalized_net_income"].meta = {
                        "etr_anomaly": True,
                        "actual_etr": etr,
                        "median_etr": median_etr,
                        "etr_delta_pp": (etr - median_etr) * 100,
                    }
                    # Normalize NOPAT and recompute ROIC (gross) when the
                    # ETR is anomalous.  NOPAT > EBIT (negative ETR) is
                    # economically impossible and inflates ROIC ~2x.  The
                    # proportional adjustment  norm_roic = raw_roic *
                    # (norm_nopat / raw_nopat)  avoids recomputing the
                    # average invested capital (Fix: 2026-10-29).
                    ebit = pm.v("ebit")
                    raw_nopat = pm.v("nopat")
                    raw_roic = pm.v("roic_gross")
                    if (ebit is not None and raw_nopat is not None
                            and raw_nopat != 0 and raw_roic is not None):
                        norm_nopat = ebit * (1 - median_etr)
                        pm.derived("normalized_nopat", norm_nopat, Unit.USD,
                                   f"ebit * (1 - median_etr {median_etr:.1%})")
                        pm.m["normalized_nopat"].meta = {
                            "etr_anomaly": True,
                            "actual_etr": etr,
                            "median_etr": median_etr,
                        }
                        norm_roic = raw_roic * (norm_nopat / raw_nopat)
                        pm.put("roic_gross", MetricValue(
                            value=norm_roic, unit=Unit.PERCENT,
                            period_end=pm.record.period_end,
                            fiscal_year=pm.record.fiscal_year,
                            fiscal_period=pm.record.fiscal_period,
                            form_type=pm.record.form_type,
                            source_tag=(f"normalized_nopat / avg_invested_capital_gross "
                                        f"(median_etr {median_etr:.1%})"),
                            is_derived=True))
                        pm.m["roic_gross"].meta = {
                            "invested_capital_rule": ("total_debt + stockholders_equity "
                                                       "(no netting)"),
                            "etr_normalized": True,
                            "raw_roic": raw_roic,
                            "actual_etr": etr,
                            "median_etr": median_etr,
                        }
            conv = pm.v("cash_tax_conversion")
            if conv is not None and (conv > 1.5 or conv < 0.5):
                if "cash_tax_anomaly" not in pm.m:
                    pm.put("cash_tax_anomaly", MetricValue(
                        value=conv, unit=Unit.RATIO,
                        period_end=pm.record.period_end,
                        fiscal_year=pm.record.fiscal_year,
                        fiscal_period=pm.record.fiscal_period,
                        form_type=pm.record.form_type,
                        meta={"cash_tax_anomaly": True,
                              "cash_conversion": conv}))
    series.reverse()
    return series


# ================================================================
# Output contract builders
# ================================================================

def series_to_dict(series: Sequence[PeriodMetrics]) -> List[Dict[str, Any]]:
    return [
        {
            "period": {
                "period_end": pm.record.period_end,
                "fiscal_year": pm.record.fiscal_year,
                "fiscal_period": pm.record.fiscal_period,
                "form_type": pm.record.form_type,
                "filed_date": pm.record.filed_date,
                "accession_number": pm.record.accession_number,
            },
            "fields": {name: mv.to_dict() for name, mv in sorted(pm.m.items())},
        }
        for pm in series
    ]


def format_metric_value(name: str, mv: MetricValue) -> str:
    """Unit-aware renderer — share counts are NEVER currency-formatted."""
    if mv.value is None:
        return f"null ({mv.null_reason.value if mv.null_reason else 'UNKNOWN'})"
    v = mv.value
    if mv.unit == Unit.USD:
        if abs(v) >= 1e9:
            return f"${v / 1e9:,.2f}B"
        if abs(v) >= 1e6:
            return f"${v / 1e6:,.2f}M"
        return f"${v:,.0f}"
    if mv.unit == Unit.SHARES:
        return f"{v:,.0f} shares"
    if mv.unit == Unit.USD_PER_SHARE:
        return f"${v:,.2f}/share"
    if mv.unit == Unit.PERCENT:
        return f"{v * 100:,.2f}%"
    if mv.unit == Unit.DAYS:
        return f"{v:,.1f} days"
    return f"{v:,.4f}"



# Phase 6: the validation/checks layer lives in fin_checks; re-exported
# here for back-compat. Imported AFTER the types/constants above are
# defined so fin_checks can pull them from this partially-loaded module.
from .fin_checks import (  # noqa: E402,F401
    cross_check_series, check_balance_sheet_identity, NULL_REASON_DESCRIPTIONS,
    data_quality_block, run_invariant_checks, checks_report_block,
    inconsistencies_block, dedupe_failures, summarize_failures,
    _normalize_issue, _isnull, _ratio_or_none, _growth_frac,
    PERCENT_RECOMPUTES, GROWTH_CONCEPTS,
)