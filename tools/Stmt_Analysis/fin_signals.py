"""
fin_signals.py
==============
Flow/governance signal modules for the Stock Financial Analyzer.

Form 4 (insider):
  - Transaction codes are parsed explicitly and NEVER collapsed:
      P open-market purchase   S open-market sale
      A grant/award            M option exercise / derivative conversion
      F tax withholding        G gift
      C conversion             D disposition to issuer
  - Only P and S feed the open-market directional signal. A/M are reported
    in a separate compensation block (fixes the artifact where grants were
    counted as purchases).
  - net_open_market_shares = sum(P.shares) - sum(S.shares)
    net_open_market_value = sum(P.value) - sum(S.value); the two must share
    a sign or the directional label is refused.
  - Form 4/A amendments supersede the original accession; a row is a
    duplicate only when owner, transaction_date, code, shares, price
    AND description all match - distinct same-day transactions (one
    insider, several sales) are ALL kept.
  - Same-day exercise-and-sell pairs are tagged so the M leg is not read
    as bullish.
  - 10b5-1 sales are excluded from the directional signal by default
    (signal_basis: "discretionary_only").
  - Rolling 24-month headline (2026-11-24): the headline label/net use the
    8 calendar quarters ending in the CURRENT quarter (fixed 24-month span);
    ``trailing_4q`` remains a 4-quarter sub-metric and the full fetched
    window (>=3 years) is preserved as ``full_window`` context.
    ``NO_DISCRETIONARY_ACTIVITY`` — every open-market row is
    10b5-1/mechanical, only compensation events exist, or no discretionary
    trade falls in the 24-month window — is informative context, distinct
    from ``INSUFFICIENT_DATA`` (empty fetch or a thin window containing
    purchases). A sale-only thin window is a low-confidence ``NEUTRAL``.
  - Rows are kept only when the Form 4's SUBJECT ISSUER is the analyzed
    company (filter_wrong_issuer): filings the company itself files as
    a >10% owner of another issuer (e.g. Uber's Aurora/Lime stakes)
    are not insider activity in the analyzed company.
  - A net open-market SALE exceeding a plausibility ceiling of shares
    outstanding is implausible for genuine insider activity; the
    directional label is suppressed with a reason - never shipped
    next to a flag.
  - Calendar quarters are derived from transaction_date - fiscal labels
    are never reused.

13F (institutional):
  - Values are normalized to dollars (historically reported in thousands);
    the scale used is recorded per row.
  - Holdings are aggregated at CUSIP level, de-duplicated by manager CIK,
    preferring the latest 13F-HR/A per period.
  - A period is only considered available once the ~45-day filing lag has
    passed; it is RELIABLE only after a further indexing buffer
    (THIRTEEN_F_INDEX_BUFFER_DAYS). Coverage and flow direction anchor on
    the latest reliable period — a just-passed deadline holds only early
    filers, so newer (provisional) periods are reported but never anchored.
  - The coverage gate is universe-relative (Phase 2): an absolute floor
    of DEFAULT_MIN_13F_MANAGERS (20, env-tunable) OR a near-complete
    census (>= THIRTEEN_F_CENSUS_FRACTION of the anchor quarter's known
    EFTS universe, >= MIN_13F_CENSUS_MANAGERS). Below both, the label is
    INSUFFICIENT_COVERAGE and INFLOW/OUTFLOW is suppressed;
    coverage_quality and gate_basis disclose which rule applied.
  - P1.1 (2026-11-23): when the universe is KNOWN, the absolute floor
    additionally requires >= THIRTEEN_F_MIN_COVERAGE_FRACTION (0.6)
    coverage — a 94/6,406 (~1.5%) mega-cap sample is context-only, not a
    directional signal. The floor alone applies only when the universe is
    unknown. NEW/CLOSED counts are dropped from the report aggregate when
    coverage is insufficient (they are sample-composition artifacts).
"""

from __future__ import annotations

import os
import re
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd


def _env_int(name: str, default: int) -> int:
    """Read an integer tunable without letting a typo break a signal."""
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        return default


# =====================================================================
# Named constants
# =====================================================================

OPEN_MARKET_CODES = frozenset({"P", "S"})
# Form 4 codes eligible for the open-market directional signal.

COMPENSATION_CODES = frozenset({"A", "M"})
# Grant/award (A) and option exercise (M) - reported separately, never in
# the open-market signal.

OTHER_TX_CODES = {"F": "tax_withholding", "G": "gift",
                  "C": "conversion", "D": "disposition_to_issuer"}

MIN_INSIDER_TX_FOR_SIGNAL = 10
# Minimum open-market transactions before an insider directional label is
# allowed; otherwise the signal is INSUFFICIENT_DATA.

THIRTEEN_F_THOUSANDS_CUTOFF = date(2023, 1, 11)
# 13F filings for periods ending on/after this date report values in
# DOLLARS; earlier filings reported in thousands of dollars.

THIRTEEN_F_MIN_LAG_DAYS = 45
# A 13F period is only available this many days after period_end.

THIRTEEN_F_INDEX_BUFFER_DAYS = 14
# Extra days beyond the 45-day filing deadline before a period is RELIABLE
# (Phase 1 step 3, 2026-11-22). The deadline is also the day most managers
# file, and EDGAR full-text indexing lags the filing by days — a period
# whose deadline just passed holds only early filers. Coverage gates and
# flow direction anchor on the latest RELIABLE period (45 + 14 days);
# newer periods are provisional: shown, never anchored.

DEFAULT_MIN_13F_MANAGERS = max(1, _env_int("SFA_13F_MIN_MANAGERS", 20))
# ABSOLUTE FLOOR for a directional 13F signal (Phase 2 step 5,
# 2026-11-22; was a fixed 100 "mega-cap baseline"). The old 100 was
# unreachable for small/mid-caps even with a COMPLETE holder census, and
# the pre-Phase-1 fetch could not reach it for ANY ticker. 20 managers
# keep one whale from dominating a sample; a near-complete census of a
# smaller universe passes via THIRTEEN_F_CENSUS_FRACTION below. Env-tunable
# (SFA_13F_MIN_MANAGERS).

THIRTEEN_F_CENSUS_FRACTION = 0.8
# Census rescue: when the anchor quarter's known universe (EFTS hit
# total, a phrase-match proxy) is small, seeing >= this fraction of it is
# a near-complete census — representative by construction, so the
# absolute floor does not apply. A 12-holder small cap fully fetched
# passes; a 7-manager sample of a 6,400-filer mega-cap does not.

MIN_13F_CENSUS_MANAGERS = 5
# Minimum managers even for a census rescue — a 1-2 holder "census" is
# one fund's position, not institutional flow.

THIRTEEN_F_MIN_COVERAGE_FRACTION = 0.6
# P1.1 (2026-11-23): when the anchor universe is KNOWN, a directional 13F
# signal requires at least this fraction of it covered. The absolute
# 20-manager floor alone let a 94/6,406 (~1.5%) mega-cap sample ship
# INFLOW/OUTFLOW and a "positions closed" alert built from sample-
# composition noise. Below this fraction the panel is context-only
# (INSUFFICIENT_COVERAGE). The floor alone still applies when the universe
# is unknown (no coverage can be computed). Manager-count coverage is a
# proxy for the shares-held coverage the review asked for; a full census
# remains the only way to know shares-held coverage exactly.

MIN_TOP_HOLDERS_ROWS = 5
# A Top holders list shorter than this is omitted entirely rather than
# published with a single row.

IMPLIED_PRICE_OUTLIER_FACTOR = 10.0
# implied_price = value/shares outside [price/factor, price*factor] is
# flagged as an outlier and excluded from aggregates.

MAX_NET_SELL_PCT_OF_OUTSTANDING = 0.05
# A net open-market insider SALE larger than this fraction of shares
# outstanding is implausible for genuine insider activity (no insider
# group disposes of 5%+ of a mega-cap through open-market Form 4s in
# one window). It almost always means misattributed filings (Form 4s
# the company filed as 10% owner of a DIFFERENT issuer) or corrupted
# values - the directional label is refused, never flagged-and-shipped.


# =====================================================================
# Form 4: transaction-code handling
# =====================================================================

# Ordered: the FIRST matching key wins, so compound labels must come
# before their generic substrings - "derivative purchase" (an RSU/award
# acquisition in the derivative table) must never match "purchase".
_TX_TEXT_MAP = {
    "derivative purchase": "A", "derivative acquisition": "A",
    "derivative sale": "M", "derivative disposition": "M",
    "purchase": "P", "buy": "P",
    "sale": "S", "sell": "S",
    "grant": "A", "award": "A", "acquisition": "A",
    "exercise": "M", "conversion": "C",
    "withholding": "F", "tax": "F",
    "gift": "G",
    "disposition": "D",
}

ALL_TX_CODES = OPEN_MARKET_CODES | COMPENSATION_CODES | set(OTHER_TX_CODES)


def parse_tx_code(raw: Any) -> Optional[str]:
    """Extract the single-letter Form 4 transaction code from a code column
    or free text. Returns None when the code cannot be determined - never
    guesses."""
    if raw is None or (isinstance(raw, float) and pd.isna(raw)):
        return None
    s = str(raw).strip().upper()
    if not s:
        return None
    # Leading-letter shortcut ONLY for standalone codes ("P",
    # "S - Purchase"); never read the first letter of a longer word
    # ("Derivative_Purchase" must not become "D").
    m = re.match(r"^([PSAMFGCD])(?![A-Z])", s)
    if m:
        return m.group(1)
    low = s.lower().replace("_", " ")
    for key, code in _TX_TEXT_MAP.items():
        if key in low:
            return code
    return None


def classify_tx_code(code: Optional[str]) -> str:
    """Map a Form 4 code to its category. Codes are never collapsed."""
    if code is None:
        return "unknown"
    if code in OPEN_MARKET_CODES:
        return "open_market"
    if code in COMPENSATION_CODES:
        return "compensation"
    if code in OTHER_TX_CODES:
        return OTHER_TX_CODES[code]
    return "unknown"


# =====================================================================
# Form 4: issuer attribution
# =====================================================================


def _cik_to_int(value: Any) -> Optional[int]:
    """Normalize a CIK ('0001543151', 1543151, None, nan) to int."""
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None
    try:
        return int(str(value).strip())
    except (TypeError, ValueError):
        return None


def filter_wrong_issuer(df: pd.DataFrame,
                        company_cik: Any) -> Tuple[pd.DataFrame, int]:
    """Drop rows whose Form 4 SUBJECT ISSUER is a different company.

    Company.get_filings returns every filing FILED UNDER a company's
    CIK, which includes Form 4s the company itself files as a >10%
    beneficial owner of OTHER issuers (e.g. Uber files Form 4s on its
    Aurora Innovation / Lime stakes; those sales are Aurora/Lime
    activity, not UBER insiders selling UBER). A row whose issuer CIK
    is unknown is KEPT (fail-open) - the check only removes rows that
    positively identify a different issuer. A 10% owner OF the
    analyzed company remains a legitimate insider and is kept.

    Returns (filtered_frame, n_excluded).
    """
    if (df is None or df.empty or "issuer_cik" not in df.columns
            or company_cik is None):
        return df, 0
    comp = _cik_to_int(company_cik)
    if comp is None:
        return df, 0
    issuer = df["issuer_cik"].map(_cik_to_int)
    wrong = issuer.notna() & (issuer != comp)
    return df[~wrong].reset_index(drop=True), int(wrong.sum())


# =====================================================================
# Form 4: normalization
# =====================================================================


def normalize_insider_dataframe(df: pd.DataFrame) -> pd.DataFrame:
    """Canonicalize an insider-transactions DataFrame.

    Accepts the columns produced by edgartools Form 4 parsing (any subset).
    Output columns: tx_code, tx_category, shares, price, value,
    implied_price, owner, position, transaction_date, filing_date,
    form_type, accession, is_10b5_1, calendar_quarter,
    is_exercise_sell_pair, is_grant_sell_pair, price_outlier,
    shares_remaining, description, tx_label, issuer, issuer_cik.

    Accepts already-normalized frames (the transform is idempotent) so
    every view can be derived from one canonical frame.
    """
    out_cols = ["tx_code", "tx_category", "shares", "price", "value",
                "implied_price", "owner", "position", "transaction_date",
                "filing_date", "form_type", "accession", "is_10b5_1",
                "calendar_quarter", "is_exercise_sell_pair", "is_grant_sell_pair",
                "price_outlier", "shares_remaining", "description", "tx_label"]
    if df is None or df.empty:
        # Typed empty frame so boolean masks and column lookups work
        # downstream even before any row exists.
        return pd.DataFrame({
            "tx_code": pd.Series(dtype="object"),
            "tx_category": pd.Series(dtype="object"),
            "shares": pd.Series(dtype="float64"),
            "price": pd.Series(dtype="float64"),
            "value": pd.Series(dtype="float64"),
            "implied_price": pd.Series(dtype="float64"),
            "owner": pd.Series(dtype="object"),
            "position": pd.Series(dtype="object"),
            "transaction_date": pd.Series(dtype="datetime64[ns]"),
            "filing_date": pd.Series(dtype="datetime64[ns]"),
            "form_type": pd.Series(dtype="object"),
            "accession": pd.Series(dtype="object"),
            "is_10b5_1": pd.Series(dtype="bool"),
            "calendar_quarter": pd.Series(dtype="object"),
            "is_exercise_sell_pair": pd.Series(dtype="bool"),
            "is_grant_sell_pair": pd.Series(dtype="bool"),
            "price_outlier": pd.Series(dtype="bool"),
            "shares_remaining": pd.Series(dtype="float64"),
            "description": pd.Series(dtype="object"),
            "tx_label": pd.Series(dtype="object"),
            "issuer": pd.Series(dtype="object"),
            "issuer_cik": pd.Series(dtype="object"),
        })

    def col(*names):
        for n in names:
            if n in df.columns:
                return df[n]
        return pd.Series(None, index=df.index, dtype=object)

    out = pd.DataFrame(index=df.index)
    # The true EDGAR code column wins; free-text transaction types
    # ("Derivative_Purchase", "Tax Withholding", ...) are a fallback only.
    tx_raw = col("Code", "Transaction Code", "transaction_code", "tx_code",
                 "Transaction Type", "transaction_type", "Type")
    out["tx_code"] = tx_raw.map(parse_tx_code)
    out["tx_category"] = out["tx_code"].map(classify_tx_code)
    out["shares"] = pd.to_numeric(col("Shares", "shares", "ssh_prnamt"),
                                  errors="coerce")
    out["price"] = pd.to_numeric(col("Price", "price"), errors="coerce")
    out["value"] = pd.to_numeric(col("Value", "value", "total_value"),
                                 errors="coerce")
    denom = out["shares"].where(out["shares"].fillna(0) != 0)
    out["implied_price"] = (out["value"] / denom).abs()
    out["owner"] = col("Insider", "owner_name", "Owner", "owner")
    out["position"] = col("Position", "position")
    out["transaction_date"] = pd.to_datetime(
        col("transaction_date", "Transaction Date", "Date", "filing_date"),
        errors="coerce")
    out["filing_date"] = pd.to_datetime(col("filing_date", "Filing Date"),
                                        errors="coerce")
    out["form_type"] = col("form", "form_type", "Form")
    out["accession"] = col("accession", "accession_number", "Accession")
    out["is_10b5_1"] = col("is_10b5_1", "aff10b5_one").fillna(False).astype(bool)
    out["shares_remaining"] = pd.to_numeric(
        col("Remaining Shares", "remaining_shares", "shares_remaining",
            "Shares Owned Following Transaction"), errors="coerce")
    out["description"] = col("Description", "description")
    out["tx_label"] = col("Transaction Type", "Transaction", "tx_label",
                          "Description")
    out["issuer"] = col("issuer", "Issuer")
    out["issuer_cik"] = col("issuer_cik", "Issuer CIK")

    # Calendar quarter derived from transaction_date - never fiscal labels.
    q = out["transaction_date"].dt.to_period("Q").astype(str)
    out["calendar_quarter"] = q.where(out["transaction_date"].notna(), None)

    out["is_exercise_sell_pair"] = False
    out["is_grant_sell_pair"] = False
    out["price_outlier"] = False
    return out


def deduplicate_insider(df: pd.DataFrame) -> pd.DataFrame:
    """Remove duplicate rows for the SAME transaction — never distinct
    same-day transactions.

    Two phases:
    1. Exact duplicates collapse: rows matching on owner,
       transaction_date, tx_code, shares, implied_price AND description
       (a re-listed transaction), preferring the latest filing and Form
       4/A over the original.
    2. Form 4/A supersession: a 4/A re-reports its filing, so for any
       (owner, transaction_date, tx_code) that has amendment rows, the
       amendment rows REPLACE the original rows — even when the restated
       shares/price differ. Without an amendment, an insider making
       SEVERAL distinct same-day sales differs in size or price, and
       every one of them survives.

    This fixes summaries that silently dropped same-day sales while
    still honoring restated amendments.
    """
    if df.empty:
        return df
    df = df.copy()
    is_amend = df["form_type"].astype(str).str.upper().str.contains("/A")
    df = pd.concat([df, is_amend.rename("_is_amendment")], axis=1)
    df = df.sort_values(["_is_amendment", "filing_date"],
                        ascending=[False, False], kind="stable")
    df = df.drop_duplicates(
        subset=["owner", "transaction_date", "tx_code", "shares",
                "implied_price", "description"],
        keep="first")
    # Phase 2: amendment rows replace original rows for the same
    # (owner, transaction_date, tx_code). Rows with no transaction date
    # can never be linked to an amendment, so they are always kept.
    has_amend = df.groupby(["owner", "transaction_date", "tx_code"],
                           dropna=False)["_is_amendment"].transform("any")
    keep = df["transaction_date"].isna() | (has_amend == df["_is_amendment"])
    df = df[keep]
    return df.drop(columns="_is_amendment").reset_index(drop=True)


def tag_exercise_sell_pairs(df: pd.DataFrame) -> pd.DataFrame:
    """Mark same-day M+S pairs per owner so the exercise leg is not read as
    bullish (the M leg is compensation; the S leg is the true sale).

    10b5-1 rows are NEVER pair-flagged (2026-10-30): a 10b5-1 sale is
    pre-scheduled and is already reported in its own bucket — flagging it
    mechanical ALSO removes it from the 10b5-1 quarterly view, leaving a
    quarter whose only sales are 10b5-1 silently empty (Cook fixture:
    4 same-day 10b5-1 option sales vanished from 2026Q4). Pair exclusion
    exists for forced DISCRETIONARY conversions; 10b5-1 legs are excluded
    from the discretionary signal by is_10b5_1, not by pairing.
    """
    if df.empty:
        return df
    df = df.copy()
    # Vectorized (2026-11-10): one grouped max per code instead of a
    # DataFrame per (owner, day) group with a scalar .loc write. NaN
    # owner/date rows are excluded from grouping exactly as before.
    group_keys = [df["owner"], df["transaction_date"]]
    has_m = df["tx_code"].eq("M").groupby(group_keys).transform("max")
    has_s = df["tx_code"].eq("S").groupby(group_keys).transform("max")
    mask = has_m.eq(True) & has_s.eq(True)
    if "is_10b5_1" in df.columns:
        mask &= ~df["is_10b5_1"].eq(True)
    if mask.any():
        df.loc[mask, "is_exercise_sell_pair"] = True
    return df


def tag_grant_sell_pairs(df: pd.DataFrame) -> pd.DataFrame:
    """Mark same-day grant(A) + open-market-sell(S) pairs (review #6,
    item 10, 2026-10-31).

    Unlike exercise-and-sell pairs these are NOT mechanical: the insider
    CHOSE to sell shares on the same day they received new equity grants
    — 'sell-into-grant' / dilution-funded selling, far more diagnostic
    than generic open-market selling (SOUN 2026-09-17: CEO, COO and CSO
    all sold at $6.33 on the day they received large grants). The S rows
    STAY in the discretionary signal; only the pattern is labeled. F
    (tax-withholding) legs are never S rows and thus never pair-flagged.
    Idempotent; safe on frames missing the column (it is added).
    """
    if df.empty:
        return df
    df = df.copy()
    if "is_grant_sell_pair" not in df.columns:
        df["is_grant_sell_pair"] = False
    # Vectorized (2026-11-10): grouped presence flags instead of a nested
    # per-(owner, day) Python loop.
    group_keys = [df["owner"], df["transaction_date"]]
    has_a = df["tx_code"].eq("A").groupby(group_keys).transform("max")
    has_s = df["tx_code"].eq("S").groupby(group_keys).transform("max")
    mask = (df["tx_code"].eq("S")
            & has_a.eq(True)
            & has_s.eq(True))
    if mask.any():
        df.loc[mask, "is_grant_sell_pair"] = True
    return df


def flag_price_outliers(df: pd.DataFrame, price_low: float,
                        price_high: float) -> pd.DataFrame:
    """Flag rows whose implied_price sits outside the period price range
    (widened by IMPLIED_PRICE_OUTLIER_FACTOR) instead of aggregating them."""
    if df.empty:
        return df
    df = df.copy()
    lo = price_low / IMPLIED_PRICE_OUTLIER_FACTOR
    hi = price_high * IMPLIED_PRICE_OUTLIER_FACTOR
    ip = df["implied_price"]
    df["price_outlier"] = ip.notna() & ((ip < lo) | (ip > hi))
    return df


# =====================================================================
# Form 4: the signal
# =====================================================================


# =====================================================================
# Owner roles & cross-owner duplicates (2026-10-30 review, P2)
# =====================================================================

_MANAGEMENT_ROLE_RE = re.compile(
    r"(?i)\b(director|officer|ceo|cfo|coo|cio|cao|cto|cso|president|"
    r"chairman|chair|chief|counsel|controller|treasurer|trustee|"
    r"general partner|manager|[es]?vp)\b")


def classify_owner_role(position: Optional[str]) -> str:
    """Classify a Form 4 reporting relationship.

    Returns one of:
      'strategic_10pct' — the position declares a 10% owner (with or
        without a director/officer title): purchases by a >10% holder
        are strategic stake-building, NOT management conviction (RIG:
        Mohn/Perestroika 'Director, 10% Owner' dominates the headline).
      'management'      — officer/director/executive title, no 10% flag.
      'other'           — no recognizable title (missing position, plain
        beneficial owner without a 10% declaration, ...).
    """
    # position may be NaN/None (missing title in the Form 4 frame):
    # NaN is truthy, so `position or ""` returns the float and .strip()
    # crashes. Coerce non-null values through str() instead.
    p = str(position).strip() if pd.notna(position) else ""
    if "10%" in p:
        return "strategic_10pct"
    if _MANAGEMENT_ROLE_RE.search(p):
        return "management"
    return "other"


def dedupe_cross_owner(
        df: pd.DataFrame,
        codes: Tuple[str, ...] = ("P", "S")) -> Tuple[pd.DataFrame, List[Dict[str, Any]]]:
    """Collapse identical OPEN-MARKET transactions reported by MULTIPLE owners.

    A beneficial owner and every controlled entity file their own Form 4
    for the SAME trade (SEC reporting-person chain), so one economic
    transaction appears once per reporting name. Rows matching on
    (transaction_date, tx_code, shares, implied_price, description)
    across different owners are kept ONCE; every collapsed copy is
    reported in the diagnostics list — never silently dropped.
    Same-owner rows are never touched here (that is deduplicate_insider's
    job).

    Only ``codes`` rows (open-market P/S by default) participate. Identical
    compensation rows across executives — same-day RSU grants/vests with the
    same share count and price — are normal, not duplicate economic
    transactions, and must not be collapsed or reported as cross-owner
    duplicates.

    Idempotent: on an already-collapsed frame every key group has a single
    owner, so a second call is a no-op.

    False-positive risk (two UNRELATED insiders trading identical lots
    the same day at the same price) is accepted and disclosed via the
    diagnostics — the owners list lets a reader re-check any collapse.
    """
    if df is None or df.empty:
        return df, []
    keys = ("transaction_date", "tx_code", "shares", "implied_price",
            "description")
    if ("owner" not in df.columns or "tx_code" not in df.columns
            or any(k not in df.columns for k in keys)):
        return df, []
    key_cols = list(keys)
    eligible = df["tx_code"].isin(codes)
    work = df[eligible]
    if work.empty:
        return df, []
    # Vectorized (2026-11-10): one groupby instead of materializing a
    # DataFrame per transaction group. dropna=False matches the original
    # grouping; duplicated() treats NaN keys as equal, consistently.
    owners = work["owner"].astype(str)
    owner_counts = owners.groupby(
        [work[k] for k in key_cols], dropna=False, sort=False).transform("nunique")
    multi = (owner_counts > 1).fillna(False).astype(bool)
    if not multi.any():
        return df, []
    diag: List[Dict[str, Any]] = []
    for _, grp in work[multi].groupby(key_cols, dropna=False, sort=False):
        # Same economic transaction under several reporting names: keep
        # the first row, record the collapsed copies.
        _first = grp.iloc[0]
        diag.append({
            "transaction_date": str(_first.get("transaction_date")),
            "tx_code": _first.get("tx_code"),
            "shares": (float(_first["shares"])
                       if pd.notna(_first.get("shares")) else None),
            "owners": sorted(set(grp["owner"].astype(str).tolist())),
        })
    # Keep every non-eligible row untouched, and the first row of each
    # multi-owner eligible group. sort_index restores the caller's order.
    keep_work = (~work.duplicated(subset=key_cols, keep="first") | ~multi)
    out = pd.concat([df[~eligible], work[keep_work]], axis=0)
    out = out.sort_index().reset_index(drop=True)
    return out, diag


def insider_signal(df: pd.DataFrame,
                   exclude_10b5_1: bool = True,
                   min_transactions: int = MIN_INSIDER_TX_FOR_SIGNAL,
                   price_low: Optional[float] = None,
                   price_high: Optional[float] = None,
                   shares_outstanding: Optional[float] = None,
                   min_net_flow_pct: float = 0.001,
                   min_net_flow_value: float = 50_000.0,
                   max_net_sell_pct: float = MAX_NET_SELL_PCT_OF_OUTSTANDING
                   ) -> Dict[str, Any]:
    """Compute the open-market insider signal (see module docstring).

    Issue 7 (2026-10-28), sell side added 2026-10-29: a directional
    label is downgraded to ``BULLISH/BEARISH (immaterial)`` when the net
    open-market flow is below a materiality floor — either <
    ``min_net_flow_pct`` of shares outstanding (default 0.1 %) or <
    ``min_net_flow_value`` dollars (default $50 k). The floor is
    SYMMETRIC: tiny purchases AND tiny sales are both noise, and neither
    may ship a naked directional headline (the UBER case: net -0.008% of
    outstanding was labeled plain BEARISH while the quarterly detail
    showed trailing-year net buying).

    Rolling 24-month headline (2026-11-24): the headline net/label use the
    eight CALENDAR quarters ending in the CURRENT quarter (fixed 24-month
    span, so stale activity cannot fill the window). ``trailing_4q`` remains
    a 4-quarter sub-metric; ``full_window`` preserves the longer fetched
    context (>=3 years) and is not the headline.

    UBER false positive (2026-10-29): a net open-market SALE above
    ``max_net_sell_pct`` of shares outstanding is suppressed - an
    implausible magnitude is the signature of misattributed filings
    (Form 4s the company itself filed as 10% owner of another issuer),
    and the label is refused rather than shipped next to a flag.
    """
    _xowner_diag: List[Dict[str, Any]] = []
    if df is not None and df.attrs.get("sfa_insider_normalized"):
        # Canonical frame from StockFinancialAnalyzer.get_insider_frame:
        # normalize/dedup/tag/cross-owner collapse already ran. Re-running
        # the pipeline both wasted the work and WIPED the pair flags
        # (normalize_insider_dataframe resets them at line ~296), so the
        # whole chain ran twice per report (2026-11-10).
        norm = df
    else:
        norm = normalize_insider_dataframe(df)
        norm = deduplicate_insider(norm)
        norm = tag_exercise_sell_pairs(norm)
        # 2026-10-31 (review #6, item 10): same-day grant + open-market sell
        # — dilution-funded selling pattern; rows stay in the discretionary
        # signal, only labeled.
        norm = tag_grant_sell_pairs(norm)
        # Cross-owner duplicates (2026-10-30 review fix, P2): the same economic
        # transaction filed by a beneficial owner AND controlled entities
        # (RIG: Mohn vs Perestroika rows identical to the share AND dollar)
        # collapses to ONE row so the headline net is not inflated ~2.4x.
        # Idempotent when the caller (get_insider_frame) already collapsed.
        norm, _xowner_diag = dedupe_cross_owner(norm)
    if price_low is not None and price_high is not None:
        norm = flag_price_outliers(norm, price_low, price_high)

    usable = norm[~norm["price_outlier"].fillna(False).astype(bool)]
    open_mkt = usable[usable["tx_category"] == "open_market"].copy()

    # Issue #9 (2026-10-27): same-day exercise-and-sell pairs (M→S) are
    # mechanical, not discretionary selling — the S leg only converts
    # shares acquired the same day via option exercise (code M), at no
    # choice of the insider. Excluded from the directional signal and
    # reported in their own bucket, exactly like 10b5-1 sales.
    _mech_mask = ((open_mkt["tx_code"] == "S")
                  & open_mkt["is_exercise_sell_pair"].fillna(False).astype(bool))
    mechanical_sells = open_mkt[_mech_mask].copy()
    disc_base = open_mkt[~_mech_mask].copy()
    # 2026-10-31 (review #6, item 10): same-day grant + open-market sell
    # rows — NOT excluded from disc_base (they are discretionary sales);
    # collected separately for the pattern report.
    _gsp_mask = ((open_mkt["tx_code"] == "S")
                 & open_mkt["is_grant_sell_pair"].fillna(False).astype(bool))
    grant_sell_sells = open_mkt[_gsp_mask].copy()
    discretionary = disc_base[~disc_base["is_10b5_1"]].copy() \
        if exclude_10b5_1 else disc_base.copy()

    # Rolling 24-month headline (2026-11-24), not the old trailing-4-quarter
    # window. Four calendar quarters ending at the latest quarter with data
    # could be ~10-11 months when quarters are missing, and it treated a
    # 12-month-old sale as outside the signal while a 23-month-old sale was
    # inside. The headline is now the 8 calendar quarters ending in the
    # CURRENT quarter (24 months, fixed length, clock-anchored so stale data
    # cannot fill the window). The full fetched frame (up to 4 years, i.e.
    # >= the requested 3-year baseline) stays in full_window as context.
    #
    # Every exclusion above (10b5-1, mechanical pairs, price outliers, wrong
    # issuer) is unchanged; only the headline's time scope moves.
    discretionary_full = discretionary
    _now_q = pd.Period(pd.Timestamp.now(), freq="Q")
    _window_qs = [_now_q - i for i in range(8)]
    _ttm_window = {str(q) for q in _window_qs}
    _ttm_label = f"{_window_qs[-1]}..{_window_qs[0]}"
    discretionary = discretionary[
        discretionary["calendar_quarter"].isin(_ttm_window)].copy()

    buys = discretionary[discretionary["tx_code"] == "P"]
    sells = discretionary[discretionary["tx_code"] == "S"]

    # Owner-role buckets (2026-10-30 review fix, P2): the aggregate headline
    # mixes management conviction with strategic >10% stake-building;
    # surface the split so each can be weighed separately. Classification
    # is per-row (the reporting relationship declared on that Form 4).
    owner_buckets: Dict[str, Dict[str, Any]] = {}
    if "position" in discretionary.columns:
        _role_mask = discretionary["position"].map(classify_owner_role)
        for _role in ("management", "strategic_10pct", "other"):
            _sub = discretionary[_role_mask == _role]
            owner_buckets[_role] = {
                "transactions": int(len(_sub)),
                "net_shares": float(
                    _sub.loc[_sub["tx_code"] == "P", "shares"].fillna(0).sum()
                    - _sub.loc[_sub["tx_code"] == "S", "shares"].fillna(0).sum()),
                "net_value_usd": float(
                    _sub.loc[_sub["tx_code"] == "P", "value"].fillna(0).sum()
                    - _sub.loc[_sub["tx_code"] == "S", "value"].fillna(0).sum()),
                "owners": sorted(_sub["owner"].dropna().astype(str).unique().tolist()),
            }

    if discretionary.empty:
        net_shares, net_value = 0.0, 0.0
    else:
        net_shares = float(buys["shares"].sum() - sells["shares"].sum())
        net_value = float(buys["value"].fillna(0).sum()
                         - sells["value"].fillna(0).sum())

    n_open = int(len(discretionary))
    eligible = n_open >= min_transactions

    # Participation breadth (buy/sell weighting): a direction backed by one
    # owner against several opposite-side owners is weaker than its raw net
    # suggests. Counts are per distinct owner, not per filing.
    _buy_owners = (int(buys["owner"].dropna().astype(str).nunique())
                   if not buys.empty and "owner" in buys.columns else 0)
    _sell_owners = (int(sells["owner"].dropna().astype(str).nunique())
                    if not sells.empty and "owner" in sells.columns else 0)

    # Role weighting: management conviction and strategic >10% stake-building
    # are different signals. When both are materially present and point in
    # opposite directions, the aggregate net is not a reliable headline.
    _mgmt_net = float((owner_buckets.get("management") or {}).get(
        "net_value_usd", 0.0) or 0.0)
    _strat_net = float((owner_buckets.get("strategic_10pct") or {}).get(
        "net_value_usd", 0.0) or 0.0)
    _role_conflict = bool(
        _mgmt_net * _strat_net < 0
        and abs(_mgmt_net) >= min_net_flow_value
        and abs(_strat_net) >= min_net_flow_value)

    # Cluster-buy detection: >=3 distinct MANAGEMENT owners buying in the
    # window. Reported as context; it never overrides the net direction.
    _mgmt_buy_owners = 0
    if not buys.empty and "owner" in buys.columns and "position" in buys.columns:
        _mgmt_buys = buys[
            buys["position"].map(classify_owner_role) == "management"]
        _mgmt_buy_owners = int(
            _mgmt_buys["owner"].dropna().astype(str).nunique())
    _cluster_buy = _mgmt_buy_owners >= 3

    # Shares-based and value-based directions must agree.
    sign_shares = (net_shares > 0) - (net_shares < 0)
    sign_value = (net_value > 0) - (net_value < 0)
    sign_consistent = bool(sign_shares == sign_value)

    # Materiality floor (Issue 7; sell side added 2026-10-29): net flows
    # below this size are noise, not a directional signal — downgraded to
    # "(immaterial)" in EITHER direction so a 0.008%-of-outstanding net
    # sale can never ship a naked BEARISH headline (the UBER case).
    _immaterial = False
    _mat_reasons: List[str] = []
    _dir_word = "buy" if net_shares > 0 else "sell"
    if shares_outstanding and shares_outstanding > 0:
        _pct = abs(net_shares) / shares_outstanding
        if _pct < min_net_flow_pct:
            _immaterial = True
            _mat_reasons.append(
                f"net {_dir_word} {abs(net_shares):,.0f} shares = "
                f"{_pct:.4%} of {shares_outstanding:,.0f} outstanding "
                f"(< {min_net_flow_pct:.1%} threshold)")
    if abs(net_value) < min_net_flow_value:
        _immaterial = True
        _mat_reasons.append(
            f"net {_dir_word} value ${abs(net_value):,.0f} "
            f"(< ${min_net_flow_value:,.0f} threshold)")

    # Breadth weighting (buy/sell): a direction driven by one owner against
    # several opposite-side owners is mixed flow, not a conviction signal.
    if net_shares > 0 and _buy_owners <= 1 and _sell_owners >= 3:
        _immaterial = True
        _mat_reasons.append(
            f"single-owner buying against {_sell_owners} distinct sellers")
    elif net_shares < 0 and _sell_owners <= 1 and _buy_owners >= 3:
        _immaterial = True
        _mat_reasons.append(
            f"single-owner selling against {_buy_owners} distinct buyers")

    _suppression_reason: Optional[str] = None
    _reason: Optional[str] = None
    # Recency guard (2026-11-24): the 24-month window is anchored to the
    # CURRENT quarter, so a long-inactive insider's old trades cannot fill
    # it. If the latest discretionary trade is more than 24 months before
    # NOW, the activity is stale — refuse the headline and report
    # NO_DISCRETIONARY_ACTIVITY (informative, not a gap).
    _latest_disc = discretionary_full["transaction_date"].max()
    _stale = bool(pd.notna(_latest_disc)
                  and _latest_disc < pd.Timestamp.now() - pd.DateOffset(months=24))
    if _stale:
        signal = "NO_DISCRETIONARY_ACTIVITY"
        eligible = False
        _reason = (
            f"no recent discretionary open-market activity (last trade "
            f"{_latest_disc.strftime('%Y-%m-%d')}, more than 24 months ago); "
            f"{int(len(discretionary_full))} older discretionary trade(s) in "
            f"the full window")
    elif not eligible:
        # Phase 3 step 8 (2026-11-23): distinguish a truthful ABSENCE of
        # discretionary activity (informative context, NOT a data gap) from
        # a genuinely thin/missing window (a real gap).
        if n_open == 0:
            _n_full = int(len(discretionary_full))
            if _n_full > 0:
                # Discretionary trades exist, but none in the trailing 4
                # quarters — the headline must not label stale activity.
                signal = "NO_DISCRETIONARY_ACTIVITY"
                _last = discretionary_full["transaction_date"].max()
                _last_s = (_last.strftime("%Y-%m-%d")
                           if pd.notna(_last) else "unknown")
                _reason = (
                    f"no discretionary open-market activity in the trailing "
                    f"24 months ({_ttm_label}); {_n_full} older discretionary "
                    f"trade(s) in the full window, last {_last_s}")
            elif len(open_mkt) > 0:
                signal = "NO_DISCRETIONARY_ACTIVITY"
                _reason = (
                    f"all {int(len(open_mkt))} open-market transactions are "
                    f"10b5-1 plan sales or mechanical exercise-and-sell; "
                    f"no discretionary trades")
            elif not norm.empty:
                signal = "NO_DISCRETIONARY_ACTIVITY"
                _reason = (
                    "only compensation / non-discretionary events (grants, "
                    "exercises, tax withholding, gifts); no open-market trades")
            else:
                signal = "INSUFFICIENT_DATA"
                _reason = "no insider transactions"
        elif buys.empty:
            # No purchases at all and a thin sale-only window: this is a
            # low-confidence NEUTRAL read, not a data gap. INSUFFICIENT_DATA
            # stays reserved for thin windows that contain purchases too.
            signal = "NEUTRAL"
            _reason = (
                f"no open-market purchases in the trailing 24 months; only "
                f"{n_open} discretionary sale(s) "
                f"(< {min_transactions} required) — low-confidence neutral")
        else:
            signal = "INSUFFICIENT_DATA"
            _reason = (
                f"only {n_open} discretionary open-market transactions in the "
                f"trailing 24 months (< {min_transactions} required)")
    elif not sign_consistent:
        signal = "NEUTRAL"  # refuse a directional label on contradictory flows
    elif _role_conflict:
        signal = "NEUTRAL"
        _reason = (
            "role conflict: management and strategic-10% owners are "
            f"materially opposite (management ${_mgmt_net:,.0f} vs "
            f"strategic ${_strat_net:,.0f}); headline direction refused")
    elif net_shares > 0:
        signal = "BULLISH"
        # Issue 7: materiality floor — a handful of small purchases
        # should not produce a headline BULLISH label.
        if _immaterial:
            signal = "BULLISH (immaterial)"
    elif net_shares < 0:
        # UBER false positive (2026-10-29): plausibility ceiling on net
        # selling. A net open-market sale above max_net_sell_pct of
        # shares outstanding cannot be genuine insider activity - it is
        # the signature of misattributed filings (Form 4s the company
        # itself filed as 10% owner of another issuer) or corrupted
        # values. The directional label is REFUSED, never shipped next
        # to a warning.
        _sell_pct = (abs(net_shares) / shares_outstanding
                     if shares_outstanding and shares_outstanding > 0
                     else None)
        if _sell_pct is not None and _sell_pct > max_net_sell_pct:
            signal = "NEUTRAL"
            _suppression_reason = (
                f"net open-market sale of {abs(net_shares):,.0f} shares = "
                f"{_sell_pct:.2%} of {shares_outstanding:,.0f} shares "
                f"outstanding exceeds the {max_net_sell_pct:.0%} "
                f"plausibility ceiling - implausible for genuine insider "
                f"activity (likely misattributed or misparsed filings); "
                f"directional label suppressed")
        elif _immaterial:
            # Symmetric materiality floor (2026-10-29): a net sale below
            # the floor is noise, not selling pressure — the label keeps
            # the direction but never ships a naked BEARISH headline.
            signal = "BEARISH (immaterial)"
        else:
            signal = "BEARISH"
    else:
        signal = "NEUTRAL"

    # Role/cluster/participation context rides on the existing reason string
    # (no new JSON keys). These notes inform the reader; they never override
    # the net direction — the role-conflict guard above does that explicitly.
    _context_notes: List[str] = []
    if _cluster_buy:
        _context_notes.append(
            f"cluster buy: {_mgmt_buy_owners} distinct management buyers")
    if _buy_owners >= 3 or _sell_owners >= 3:
        _context_notes.append(
            f"participation: {_buy_owners} distinct buyer(s) vs "
            f"{_sell_owners} distinct seller(s)")
    if _context_notes:
        _ctx = "; ".join(_context_notes)
        _reason = f"{_reason}; {_ctx}" if _reason else _ctx

    # Quarterly breakdown — every NON-mechanical open-market row
    # (discretionary sales AND 10b5-1 sales) grouped by calendar quarter,
    # so a quarter whose only sales are 10b5-1 is shown as such instead of
    # silently empty. Same-day exercise-and-sell S legs are excluded here
    # (mechanical bucket) so the quarterly sums reconcile with the
    # headline net (issue #9, 2026-10-27).
    quarterly_full: List[Dict[str, Any]] = []
    if not disc_base.empty:
        for q, grp in disc_base.groupby("calendar_quarter"):
            g = grp[~grp["is_10b5_1"].fillna(False)] if exclude_10b5_1 else grp
            b = g[g["tx_code"] == "P"]
            s_disc = g[g["tx_code"] == "S"]
            s_10b5 = grp[(grp["tx_code"] == "S")
                         & grp["is_10b5_1"].fillna(False)]
            quarterly_full.append({
                "calendar_quarter": q,
                "purchases": int(len(b)),
                "sales": int(len(s_disc)),
                "sales_10b5_1": int(len(s_10b5)),
                "shares_sold_10b5_1": float(s_10b5["shares"].sum()),
                "net_shares": float(b["shares"].sum() - s_disc["shares"].sum()),
                "net_value_usd": float(b["value"].fillna(0).sum()
                                       - s_disc["value"].fillna(0).sum()),
            })
        quarterly_full.sort(key=lambda r: r["calendar_quarter"], reverse=True)
    # Headline detail is 24-month-scoped so the quarterly rows sum to the
    # headline totals above; the full history stays in full_window.quarterly.
    quarterly: List[Dict[str, Any]] = [
        q for q in quarterly_full if q["calendar_quarter"] in _ttm_window]

    # Invariant: the quarterly rows must sum exactly to the summary
    # totals — if they do not, two views of the same data contradict
    # each other (the classic summary-vs-detail bug).
    quarterly_consistent = bool(
        sum(q["purchases"] for q in quarterly) == int(len(buys))
        and sum(q["sales"] for q in quarterly) == int(len(sells))
        and abs(sum(q["net_shares"] for q in quarterly) - net_shares) < 1e-6
        and abs(sum(q["net_value_usd"] for q in quarterly) - net_value) < 1e-6)

    # trailing_4q: a 4-quarter SUB-METRIC inside the 24-month headline, over
    # the four calendar quarters ending at the latest quarter with data
    # (missing quarters count as zero). It no longer drives the headline;
    # the full-window context stays in full_window.
    trailing_4q: Optional[Dict[str, Any]] = None
    if quarterly:
        try:
            _periods = [pd.Period(str(q["calendar_quarter"]))
                        for q in quarterly]
            _latest = max(_periods)
            _window = {_latest - i for i in range(4)}
            _rows = [q for q, p in zip(quarterly, _periods) if p in _window]
            trailing_4q = {
                "quarters": f"{_latest - 3}..{_latest}",
                "net_shares": float(sum(q["net_shares"] for q in _rows)),
                "net_value_usd": float(sum(q["net_value_usd"] for q in _rows)),
            }
        except Exception:
            trailing_4q = None

    # 10b5-1 open-market totals (reported separately, never in the signal)
    all_p = open_mkt[open_mkt["tx_code"] == "P"]
    all_s = open_mkt[open_mkt["tx_code"] == "S"]
    s10 = all_s[all_s["is_10b5_1"].fillna(False)]

    # Non-discretionary / compensation-related bucket (codes A, M, F,
    # G, C, D - matched on tx_code, NOT on the category label).
    nd = usable[usable["tx_code"].isin(
        set(COMPENSATION_CODES) | set(OTHER_TX_CODES))]

    # Sales as % of holdings where the post-transaction share count is
    # reported (share-weighted mean of shares / (shares + remaining)).
    sales_pct = None
    if not sells.empty and "shares_remaining" in sells.columns:
        rem = pd.to_numeric(sells["shares_remaining"], errors="coerce")
        ok = sells[rem.notna() & (rem > 0)]
        if not ok.empty:
            r_ok = pd.to_numeric(ok["shares_remaining"], errors="coerce")
            pct = ok["shares"] / (ok["shares"] + r_ok)
            sales_pct = float((pct * ok["shares"]).sum() / ok["shares"].sum())

    compensation = usable[usable["tx_category"] == "compensation"]

    # Full-window context (Phase 3 step 7): the headline above is TTM; the
    # complete 4-year discretionary picture is preserved here, unlabeled,
    # so a reader can see older activity without it driving the signal.
    _fw_b = discretionary_full[discretionary_full["tx_code"] == "P"]
    _fw_s = discretionary_full[discretionary_full["tx_code"] == "S"]
    _fw_dates = discretionary_full["transaction_date"].dropna()
    full_window: Dict[str, Any] = {
        "transactions": int(len(discretionary_full)),
        "purchases": int(len(_fw_b)),
        "sales": int(len(_fw_s)),
        "shares_purchased": float(_fw_b["shares"].sum()),
        "shares_sold": float(_fw_s["shares"].sum()),
        "net_shares": float(_fw_b["shares"].sum() - _fw_s["shares"].sum()),
        "net_value_usd": float(_fw_b["value"].fillna(0).sum()
                               - _fw_s["value"].fillna(0).sum()),
        "quarterly": quarterly_full,
        "first_transaction_date": (_fw_dates.min().strftime("%Y-%m-%d")
                                   if not _fw_dates.empty else None),
        "last_transaction_date": (_fw_dates.max().strftime("%Y-%m-%d")
                                  if not _fw_dates.empty else None),
    }

    return {
        "signal_module": "form4_open_market",
        "signal_basis": ("discretionary_only" if exclude_10b5_1
                         else "all_open_market")
                        + "; same-day exercise-and-sell pairs excluded"
                        + "; trailing_24m_primary",
        "scope": "trailing_8q",
        "ttm_window": _ttm_label,
        "eligible": bool(eligible),
        "min_transactions_required": min_transactions,
        "open_market_transactions": n_open,
        "signal": signal,
        "reason": _reason,
        "materiality_note": ("; ".join(_mat_reasons)
                             if "(immaterial)" in signal else None),
        "suppression_reason": _suppression_reason,
        "net_open_market_shares": net_shares,
        "net_open_market_value_usd": net_value,
        "shares_purchased": float(buys["shares"].sum()) if not discretionary.empty else 0.0,
        "shares_sold": float(sells["shares"].sum()) if not discretionary.empty else 0.0,
        "sign_consistent": sign_consistent,
        "quarterly_open_market": quarterly,
        "quarterly_consistent": quarterly_consistent,
        "trailing_4q": trailing_4q,
        "full_window": full_window,
        "latest_discretionary_date": full_window["last_transaction_date"],
        "all_open_market": {"purchases": int(len(all_p)), "sales": int(len(all_s))},
        "mechanical_exercise_sell": {
            "count": int(len(mechanical_sells)),
            "shares": float(mechanical_sells["shares"].sum()) if not mechanical_sells.empty else 0.0,
            "value_usd": float(mechanical_sells["value"].fillna(0).sum()) if not mechanical_sells.empty else 0.0,
        },
        "grant_sell_pairs": {
            "count": int(len(grant_sell_sells)),
            "shares": float(grant_sell_sells["shares"].sum()) if not grant_sell_sells.empty else 0.0,
            "value_usd": float(grant_sell_sells["value"].fillna(0).sum()) if not grant_sell_sells.empty else 0.0,
            "owners": int(grant_sell_sells["owner"].nunique()) if not grant_sell_sells.empty else 0,
        },
        "sales_10b5_1_count": int(len(s10)),
        "shares_sold_10b5_1": float(s10["shares"].sum()),
        "value_sold_10b5_1_usd": float(s10["value"].fillna(0).sum()),
        "sales_pct_of_holdings": sales_pct,
        "compensation_events": {
            "count": int(len(compensation)),
            "grants_A": int((compensation["tx_code"] == "A").sum()) if not compensation.empty else 0,
            "exercises_M": int((compensation["tx_code"] == "M").sum()) if not compensation.empty else 0,
            "exercise_sell_pairs": int(norm["is_exercise_sell_pair"].sum()) if not norm.empty else 0,
        },
        "non_discretionary_events": {
            "count": int(len(nd)),
            "grants_A": int((nd["tx_code"] == "A").sum()),
            "exercises_M": int((nd["tx_code"] == "M").sum()),
            "tax_withholding_F": int((nd["tx_code"] == "F").sum()),
            "gifts_G": int((nd["tx_code"] == "G").sum()),
            "conversions_C": int((nd["tx_code"] == "C").sum()),
            "dispositions_D": int((nd["tx_code"] == "D").sum()),
        },
        "excluded_10b5_1_count": int(open_mkt["is_10b5_1"].sum()) if not open_mkt.empty else 0,
        "excluded_price_outliers": int(norm["price_outlier"].fillna(False).sum()) if not norm.empty else 0,
        "total_rows_after_dedup": int(len(norm)),
        "owner_buckets": owner_buckets,
        "cross_owner_duplicates": _xowner_diag,
    }


def summary_consistency_check(summary: Dict[str, Any],
                             canonical: pd.DataFrame,
                             exclude_10b5_1: bool = True) -> Dict[str, Any]:
    """CHK11 — an insider SUMMARY's totals must match the canonical list.

    ``canonical`` is the normalized (deduplicated) insider frame;
    ``summary`` is any dict claiming totals. Keys compared (aliases in
    parentheses): shares_purchased (total_shares_purchased), shares_sold
    (total_shares_sold), net_shares (net_open_market_shares /
    net_shares_traded / net_shares), purchases (total_purchases), sales
    (total_sales). The bare ``net_shares`` alias is the key used by
    ``insider_signal``'s ``full_window`` context, which get_insider_summary
    reconciles full-vs-full (P0.1).

    Returns {"consistent", "expected", "mismatches"}. A summary key that
    is absent is reported as "SKIPPED(summary key absent)" — never a
    silent pass.
    """
    if canonical is not None and not canonical.empty and "tx_code" in canonical.columns:
        base = canonical
        # Mirror insider_signal's basis (issue #9, 2026-10-27): the check
        # must recompute from the SAME normalized/deduplicated/pair-tagged
        # frame with the SAME exclusions (10b5-1 AND same-day
        # exercise-and-sell S legs) — otherwise it flags exactly the rows
        # the signal intentionally excluded as mechanical.
        if "is_exercise_sell_pair" not in base.columns:
            base = tag_exercise_sell_pairs(
                deduplicate_insider(normalize_insider_dataframe(base)))
        # Mirror insider_signal's cross-owner collapse (2026-10-30) so the
        # recomputed totals count each economic transaction once too.
        base, _ = dedupe_cross_owner(base)
        if exclude_10b5_1 and "is_10b5_1" in base.columns:
            base = base[~base["is_10b5_1"].fillna(False)]
        base = base[~((base["tx_code"] == "S")
                      & base["is_exercise_sell_pair"].fillna(False).astype(bool))]
        p = base[base["tx_code"] == "P"]
        s = base[base["tx_code"] == "S"]
        expected = {
            "shares_purchased": float(p["shares"].sum()),
            "shares_sold": float(s["shares"].sum()),
            "net_shares": float(p["shares"].sum() - s["shares"].sum()),
            "purchases": int(len(p)),
            "sales": int(len(s)),
        }
    else:
        expected = {"shares_purchased": 0.0, "shares_sold": 0.0,
                    "net_shares": 0.0, "purchases": 0, "sales": 0}

    alias_map = {
        "shares_purchased": ("shares_purchased", "total_shares_purchased"),
        "shares_sold": ("shares_sold", "total_shares_sold"),
        # "net_shares" is the full_window context key (P0.1): without it the
        # full-vs-full reconciliation always reported SKIPPED -> consistent
        # False even when every total agreed.
        "net_shares": ("net_open_market_shares", "net_shares_traded",
                       "net_shares"),
        "purchases": ("purchases", "total_purchases"),
        "sales": ("sales", "total_sales"),
    }
    mismatches: Dict[str, Any] = {}
    for exp_key, aliases in alias_map.items():
        actual = next((summary[a] for a in aliases if a in summary), None)
        if actual is None or (isinstance(actual, float) and pd.isna(actual)):
            mismatches[exp_key] = "SKIPPED(summary key absent)"
            continue
        actual = float(actual)
        exp = float(expected[exp_key])
        tol = max(1e-6 * max(abs(actual), abs(exp)), 1e-6)
        if abs(actual - exp) > tol:
            mismatches[exp_key] = {"expected": exp, "actual": actual}
    return {"consistent": not mismatches, "expected": expected,
            "mismatches": mismatches}


# =====================================================================
# 13F: value scale, aggregation, lag, coverage
# =====================================================================


def normalize_13f_value(value: float, report_period: Any) -> Tuple[float, str]:
    """Normalize a 13F reported value to dollars and report the scale used.

    Filings for periods ending on/after 2023-01-11 report dollars; earlier
    filings report thousands. Returns (value_in_dollars, value_scale)."""
    ts = pd.to_datetime(report_period)
    if pd.isna(ts):
        return float(value), "unknown"
    if ts.date() >= THIRTEEN_F_THOUSANDS_CUTOFF:
        return float(value), "dollars"
    return float(value) * 1000.0, "thousands"


def available_13f_periods(periods: List[Any],
                          now: Optional[datetime] = None,
                          lag_days: int = THIRTEEN_F_MIN_LAG_DAYS) -> List[Any]:
    """Only periods whose filing lag (default 45 days) has elapsed are
    available. ``lag_days`` is parameterized so reliable_13f_periods can
    reuse the same walk with the indexing buffer added."""
    now = now or datetime.now()
    out = []
    for p in periods:
        ts = pd.to_datetime(p)
        if not pd.isna(ts) and (now - ts.to_pydatetime()) >= timedelta(days=lag_days):
            out.append(p)
    return sorted(out, reverse=True)


def reliable_13f_periods(periods: List[Any],
                         now: Optional[datetime] = None,
                         buffer_days: int = THIRTEEN_F_INDEX_BUFFER_DAYS
                         ) -> List[Any]:
    """Periods past the 45-day filing deadline PLUS the indexing buffer.

    A period whose deadline just passed contains only early filers (most
    managers file on the deadline itself, and EFTS indexing lags by days).
    Such a period is provisional: fine to display, never a coverage anchor
    or a flow-direction basis. Newest first, like available_13f_periods.
    """
    return available_13f_periods(
        periods, now=now,
        lag_days=THIRTEEN_F_MIN_LAG_DAYS + max(0, int(buffer_days)))


def normalize_13f_dataframe(df: pd.DataFrame,
                          now: Optional[datetime] = None) -> pd.DataFrame:
    """Canonical 13F holders frame: prefer the latest 13F-HR/A per
    (manager, period, CUSIP), aggregate multi-class rows at CUSIP level,
    normalize value scale, enforce the 45-day lag."""
    cols = ["manager_name", "manager_cik", "report_period", "filing_date",
            "shares", "value_usd", "value_scale", "cusip", "title_of_class"]
    if df is None or df.empty:
        return pd.DataFrame(columns=cols)
    out = df.copy()
    out["manager_cik"] = out["manager_cik"].astype(str)
    out["report_period"] = pd.to_datetime(out["report_period"], errors="coerce")
    out["filing_date"] = pd.to_datetime(out["filing_date"], errors="coerce")

    # Vectorized (2026-11-10): the row-wise apply re-parsed report_period
    # per row (pd.to_datetime on a scalar) even though the column was
    # converted above. Same 2023-01-11 dollars/thousands cutoff.
    period_ts = out["report_period"]
    values = pd.to_numeric(out["value"], errors="coerce")
    known = period_ts.notna()
    dollars = known & (period_ts >= pd.Timestamp(THIRTEEN_F_THOUSANDS_CUTOFF))
    out["value_usd"] = values.where(dollars, values * 1000.0)
    out.loc[~known, "value_usd"] = values[~known]   # undated: no scaling
    out["value_scale"] = "unknown"
    out.loc[dollars, "value_scale"] = "dollars"
    out.loc[known & ~dollars, "value_scale"] = "thousands"

    out = out.sort_values("filing_date", ascending=False) \
        .drop_duplicates(subset=["manager_cik", "report_period", "cusip"], keep="first")

    out = out.groupby(["manager_name", "manager_cik", "report_period", "cusip"],
                      as_index=False).agg(
        shares=("shares", "sum"),
        value_usd=("value_usd", "sum"),
        value_scale=("value_scale", "first"),
        title_of_class=("title_of_class", "first"))

    keep = available_13f_periods(list(out["report_period"].dropna().unique()), now=now)
    out = out[out["report_period"].isin(keep)]
    return out.reset_index(drop=True)


def institutional_signal(df: pd.DataFrame,
                          min_managers: int = DEFAULT_MIN_13F_MANAGERS,
                          expected_managers: Optional[int] = None,
                          now: Optional[datetime] = None,
                          index_buffer_days: int = THIRTEEN_F_INDEX_BUFFER_DAYS,
                          universe_by_period: Optional[Dict[str, Any]] = None
                          ) -> Dict[str, Any]:
    """13F coverage assessment and (gated) flow signal.

    Phase 2 step 5 (2026-11-22) — the gate is universe-relative, not a
    fixed mega-cap count. Eligible when EITHER:
      * ``managers_found >= min_managers`` (absolute floor, default 20,
        env SFA_13F_MIN_MANAGERS) — enough managers that one whale cannot
        dominate; OR
      * census rescue: the anchor quarter's known universe is small and
        ``managers_found >= THIRTEEN_F_CENSUS_FRACTION * universe`` with at
        least MIN_13F_CENSUS_MANAGERS — a near-complete census is
        representative by construction (a 12-holder small cap passes).
    The universe comes from ``universe_by_period`` (ISO period -> EFTS hit
    total for that quarter's filing window, a phrase-match proxy supplied
    by the fetch diagnostics) or the explicit ``expected_managers``
    override. ``coverage_quality = managers_found / universe`` is reported
    whenever the universe is known, and ``gate_basis`` says which rule
    passed. A 7-manager sample of a 6,400-filer mega-cap still fails.

    Phase 1 step 3 (2026-11-22): coverage anchors on the latest RELIABLE
    period — past the 45-day filing deadline plus the indexing buffer.
    A deadline that just passed holds only early filers; counting it
    understated coverage and its QoQ diff produced phantom CLOSED
    positions. Provisional periods still appear in ``quarters`` (flagged)
    and in ``provisional_periods``, but never anchor the gate or the
    directional label. With no reliable period at all the signal is
    INSUFFICIENT_COVERAGE with a timing reason, not a manager count.
    """
    _base = {
        "signal_module": "13f_holdings",
        "index_buffer_days": int(index_buffer_days),
        "anchor_period": None,
        "provisional_periods": [],
        "expected_managers": None,
        "gate_basis": None,
        "census_fraction": THIRTEEN_F_CENSUS_FRACTION,
    }
    holders = normalize_13f_dataframe(df, now=now)
    if holders.empty:
        return {
            **_base,
            "eligible": False,
            "signal": "INSUFFICIENT_COVERAGE",
            "managers_found": 0,
            "min_managers_required": min_managers,
            "coverage_quality": None,
            "quarters": [],
            "top_holders": [],
            "suppressed_reason": "no 13F holder rows available",
        }

    periods = sorted(holders["report_period"].unique(), reverse=True)
    reliable = reliable_13f_periods(list(periods), now=now,
                                    buffer_days=index_buffer_days)
    reliable_set = set(reliable)
    provisional = [p for p in periods if p not in reliable_set]

    if reliable:
        anchor = reliable[0]
        latest_rows = holders[holders["report_period"] == anchor]
        n_managers = int(latest_rows["manager_cik"].nunique())
    else:
        # Every available period is provisional (deadline passed, indexing
        # buffer not elapsed). Nothing to anchor on — refuse the gate with
        # a timing reason rather than count early filers as coverage.
        anchor = None
        latest_rows = holders.iloc[0:0]
        n_managers = 0

    # Universe resolution (Phase 2 step 5): the anchor quarter's EFTS hit
    # total from the fetch diagnostics, else the explicit override.
    expected: Optional[int] = None
    if anchor is not None and universe_by_period:
        _u = universe_by_period.get(pd.Timestamp(anchor).strftime("%Y-%m-%d"))
        try:
            if _u is not None and int(_u) > 0:
                expected = int(_u)
        except (TypeError, ValueError):
            pass
    if expected is None and expected_managers:
        expected = int(expected_managers)

    coverage_quality = (n_managers / expected) if expected else None
    _floor_ok = n_managers >= min_managers
    _census_ok = bool(
        expected
        and n_managers >= MIN_13F_CENSUS_MANAGERS
        and n_managers >= THIRTEEN_F_CENSUS_FRACTION * expected)
    # P1.1: a KNOWN universe must be sufficiently covered for the absolute
    # floor to qualify. The floor alone let a 94/6,406 (~1.5%) mega-cap
    # sample ship a directional signal and a "positions closed" alert built
    # from sample-composition noise. When the universe is unknown the floor
    # still applies (no coverage fraction can be computed).
    _coverage_ok = (expected is None
                    or (coverage_quality is not None
                        and coverage_quality >= THIRTEEN_F_MIN_COVERAGE_FRACTION))
    eligible = (_floor_ok and _coverage_ok) or _census_ok
    gate_basis = ("absolute_floor" if (_floor_ok and _coverage_ok)
                  else "census" if _census_ok else None)

    quarters: List[Dict[str, Any]] = []
    for i, p in enumerate(periods):
        cur = holders[holders["report_period"] == p].groupby("manager_cik")["shares"].sum()
        if i + 1 >= len(periods):
            continue
        prev = holders[holders["report_period"] == periods[i + 1]] \
            .groupby("manager_cik")["shares"].sum()
        joined = pd.concat([cur.rename("cur"), prev.rename("prev")], axis=1)
        # P1.3: INCREASED/DECREASED count only managers present in BOTH
        # quarters. A NEW manager (prev absent) is not an "increase" and a
        # CLOSED manager (cur absent) is not a "decrease" — the old
        # fillna(0) join double-counted the one-sided flows into both.
        both_present = joined["cur"].notna() & joined["prev"].notna()
        joined = joined.fillna(0)
        quarters.append({
            "calendar_period": str(pd.Period(p, freq="Q")),
            # A QoQ diff whose CURRENT period is provisional compares a
            # partial early-filer census against a complete one — flagged
            # so no consumer reads it as flow. (The older side of a
            # reliable current period is always reliable too.)
            "provisional": p not in reliable_set,
            "managers_reporting": int(len(cur)),
            "new_positions": int((joined["prev"] == 0).sum()),
            "closed_positions": int((joined["cur"] == 0).sum()),
            "increased": int((both_present & (joined["cur"] > joined["prev"])).sum()),
            "decreased": int((both_present & (joined["cur"] < joined["prev"])).sum()),
            "net_shares_change": float((joined["cur"] - joined["prev"]).sum()),
        })

    top_holders = []
    if n_managers >= MIN_TOP_HOLDERS_ROWS:
        top = latest_rows.nlargest(10, "value_usd")
        top_holders = top[["manager_name", "shares", "value_usd"]].to_dict("records")

    _reliable_quarters = [q for q in quarters if not q["provisional"]]
    if not eligible:
        signal = "INSUFFICIENT_COVERAGE"
    elif not _reliable_quarters:
        signal = "NEUTRAL"
    else:
        net = _reliable_quarters[0]["net_shares_change"]
        signal = "INFLOW" if net > 0 else ("OUTFLOW" if net < 0 else "NEUTRAL")

    if anchor is None:
        _suppressed = (
            "no 13F period has passed the "
            f"{THIRTEEN_F_MIN_LAG_DAYS}-day filing lag + "
            f"{int(index_buffer_days)}-day indexing buffer; latest available "
            f"period {pd.Period(periods[0], freq='Q')} is provisional "
            "(early filers only) — directional INFLOW/OUTFLOW suppressed")
    elif not eligible:
        if (expected and coverage_quality is not None
                and n_managers >= min_managers
                and coverage_quality < THIRTEEN_F_MIN_COVERAGE_FRACTION):
            # P1.1: enough managers for the floor, but too thin a fraction
            # of a known universe to be representative — context only.
            _suppressed = (
                f"{n_managers} managers found = {coverage_quality:.1%} of the "
                f"~{expected:,}-filer universe (< "
                f"{THIRTEEN_F_MIN_COVERAGE_FRACTION:.0%} coverage required) — "
                f"a non-representative sample; directional INFLOW/OUTFLOW "
                f"suppressed, 13F reported as context only")
        else:
            _universe_note = (
                f"; universe ~{expected:,} filers, coverage "
                f"{coverage_quality:.1%} — below the "
                f"{THIRTEEN_F_CENSUS_FRACTION:.0%} census fraction"
                if expected else "")
            _suppressed = (
                f"only {n_managers} managers found (< {min_managers} floor"
                f"{_universe_note}); directional INFLOW/OUTFLOW suppressed")
    else:
        _suppressed = None

    return {
        **_base,
        "eligible": bool(eligible),
        "signal": signal,
        "managers_found": n_managers,
        "min_managers_required": min_managers,
        "expected_managers": expected,
        "gate_basis": gate_basis,
        "coverage_quality": coverage_quality,
        "latest_calendar_period": (str(pd.Period(anchor, freq="Q"))
                                   if anchor is not None else None),
        "anchor_period": (str(pd.Period(anchor, freq="Q"))
                          if anchor is not None else None),
        "provisional_periods": [str(pd.Period(p, freq="Q")) for p in provisional],
        "quarters": quarters,
        "top_holders": top_holders,
        "suppressed_reason": _suppressed,
    }
