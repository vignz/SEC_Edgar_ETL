"""Tests for fin_signals Form 4 (insider) logic, using the Levinson/Cook
sample rows that exposed the summary-vs-detail contradictions on live
AAPL 2026 Form 4 data:

  - Summary said 2 sales / -199,527 sh / -$58.1M while the Q2 table
    showed 3 sales / -300,000 sh / -$86.7M: deduplicate_insider keyed on
    (owner, transaction_date, tx_code) and silently dropped Levinson's
    second same-day sale (100,473 sh).
  - 2026Q3/Q4 showed 0 sales although the 90-day table had dozens of
    sales: those sales were all 10b5-1 (Cook) and the discretionary-only
    quarterly view silently excluded them.
  - Tax withholding / option exercises / gifts / RSU grants
    (Derivative_Purchase) were mixed in with open-market trades.
"""

import pandas as pd
import pytest

from tools.Stmt_Analysis.fin_signals import (
    classify_tx_code,
    deduplicate_insider,
    filter_wrong_issuer,
    insider_signal,
    normalize_insider_dataframe,
    parse_tx_code,
    summary_consistency_check,
)


def _row(ttype, code, shares, price, value, date, insider, filed,
         remaining=None, b51=False, form="Form 4", description=None):
    return {
        "Transaction Type": ttype,
        "Code": code,
        "Shares": shares,
        "Price": price,
        "Value": value,
        "Date": pd.Timestamp(date),
        "Form": form,
        "Insider": insider,
        "Position": "Director",
        "Remaining Shares": remaining,
        "Description": description,
        "filing_date": pd.Timestamp(filed),
        "is_10b5_1": b51,
    }


def levinson_cook_frame():
    """Sample rows mirroring the live AAPL 2026 Form 4 data."""
    return pd.DataFrame([
        # Q2 2026 - Levinson open-market sales (NOT 10b5-1). Two DISTINCT
        # same-day sales on 2026-05-06: the old dedup dropped the 100,473
        # share one, producing the contradictory summary.
        _row("Sale", "S", 149527, 284.57, 42550898.39, "2026-05-06",
             "Arthur D Levinson", "2026-05-08", remaining=500000),
        _row("Sale", "S", 100473, 285.04, 28638823.92, "2026-05-06",
             "Arthur D Levinson", "2026-05-08", remaining=250000),
        _row("Sale", "S", 50000, 311.02, 15551000.00, "2026-05-27",
             "Arthur D Levinson", "2026-05-29", remaining=200000),
        # Same sale re-filed as Form 4/A - a TRUE duplicate that must collapse.
        _row("Sale", "S", 50000, 311.02, 15551000.00, "2026-05-27",
             "Arthur D Levinson", "2026-05-29", remaining=200000,
             form="Form 4/A"),
        # Q4 2026 - Cook 10b5-1 sales (4 distinct same-day sales).
        _row("Sale", "S", 23143, 331.44, 7670515.92, "2026-10-05",
             "Timothy D Cook", "2026-10-05", b51=True, remaining=3000000),
        _row("Sale", "S", 39492, 332.16, 13117662.72, "2026-10-05",
             "Timothy D Cook", "2026-10-05", b51=True, remaining=2970000),
        _row("Sale", "S", 88239, 333.26, 29406529.14, "2026-10-05",
             "Timothy D Cook", "2026-10-05", b51=True, remaining=2900000),
        _row("Sale", "S", 40879, 333.94, 13651133.26, "2026-10-05",
             "Timothy D Cook", "2026-10-05", b51=True, remaining=2800000),
        # Non-discretionary rows that must NEVER reach the open-market signal.
        _row("Derivative_Purchase", "A", 1011, None, None, "2026-02-24",
             "Arthur D Levinson", "2026-02-26"),                      # RSU grant
        _row("Exercise", "M", 1113, None, None, "2026-02-01",
             "Arthur D Levinson", "2026-02-03",
             description="Option Exercise ($150.00 strike)"),            # option exercise
        _row("Exercise", "M", 1113, None, None, "2026-02-01",
             "Arthur D Levinson", "2026-02-03",
             description="Option Exercise ($200.00 strike)"),            # 2nd same-day exercise
        _row("Derivative_Sale", "M", 374541, None, None, "2026-10-05",
             "Timothy D Cook", "2026-10-05", b51=True),                 # exercise-and-sell
        _row("Tax", "F", 5361, 342.0, 1833462.0, "2026-10-20",
             "Kevan Parekh", "2026-10-20", b51=True),                   # tax withholding
        _row("Gift", "G", 65000, None, None, "2026-05-27",
             "Arthur D Levinson", "2026-05-29"),                        # gift
    ])


Q2_NET_VALUE = 42550898.39 + 28638823.92 + 15551000.00  # 86,740,722.31
COOK_10B5_SHARES = 23143 + 39492 + 88239 + 40879        # 191,753
COOK_10B5_VALUE = 7670515.92 + 13117662.72 + 29406529.14 + 13651133.26


# ── Task 1: classification by Form 4 transaction code ────────────────

@pytest.mark.parametrize("raw,expected", [
    ("P", "P"), ("S", "S"), ("P - Purchase", "P"), ("S - Sale", "S"),
    ("Purchase", "P"), ("Sale", "S"),
    ("Derivative_Purchase", "A"),   # RSU grant - NOT D, NOT P
    ("Derivative Purchase", "A"),
    ("Derivative_Sale", "M"),       # exercise/derivative conversion - NOT D
    ("Option Exercise", "M"),
    ("Tax Withholding", "F"), ("Tax", "F"),
    ("Gift", "G"),
    ("Disposition", "D"),
    ("Stock Swap", None),
    (None, None), ("", None),
])
def test_parse_tx_code(raw, expected):
    assert parse_tx_code(raw) == expected


def test_classify_buckets():
    assert classify_tx_code("P") == "open_market"
    assert classify_tx_code("S") == "open_market"
    assert classify_tx_code("M") == "compensation"
    assert classify_tx_code("A") == "compensation"
    assert classify_tx_code("F") == "tax_withholding"
    assert classify_tx_code("G") == "gift"
    assert classify_tx_code(None) == "unknown"


def test_normalize_prefers_true_code_column_over_text():
    """A Derivative_Sale row carrying the true EDGAR code M must be M."""
    norm = normalize_insider_dataframe(levinson_cook_frame())
    ds = norm[norm["tx_label"] == "Derivative_Sale"]
    assert len(ds) == 1
    assert ds["tx_code"].iloc[0] == "M"
    dp = norm[norm["tx_label"] == "Derivative_Purchase"]
    assert dp["tx_code"].iloc[0] == "A"


# ── Task 2: dedup no longer drops distinct same-day sales ────────────

def test_dedup_keeps_distinct_same_day_sales():
    norm = normalize_insider_dataframe(levinson_cook_frame())
    deduped = deduplicate_insider(norm)
    same_day = deduped[(deduped["owner"] == "Arthur D Levinson")
                       & (deduped["transaction_date"] == pd.Timestamp("2026-05-06"))
                       & (deduped["tx_code"] == "S")]
    assert len(same_day) == 2
    assert sorted(same_day["shares"].tolist()) == [100473, 149527]


def test_dedup_collapses_form4a_duplicate():
    norm = normalize_insider_dataframe(levinson_cook_frame())
    deduped = deduplicate_insider(norm)
    refiled = deduped[(deduped["owner"] == "Arthur D Levinson")
                     & (deduped["transaction_date"] == pd.Timestamp("2026-05-27"))
                     & (deduped["tx_code"] == "S")]
    assert len(refiled) == 1  # original + Form 4/A collapse to one row


def test_dedup_keeps_same_day_same_size_exercises_with_different_terms():
    norm = normalize_insider_dataframe(levinson_cook_frame())
    deduped = deduplicate_insider(norm)
    ex = deduped[(deduped["owner"] == "Arthur D Levinson")
                 & (deduped["transaction_date"] == pd.Timestamp("2026-02-01"))
                 & (deduped["tx_code"] == "M")]
    assert len(ex) == 2  # two option grants at different strikes


# ── Tasks 2+3+5: summary, quarterly table, invariant — one frame ─────

def test_summary_matches_quarterly_detail():
    """The user-reported bug: summary 2 sales/-199,527/-$58.1M vs the
    Q2 table 3 sales/-300,000/-$86.7M. After the fix the summary equals
    the detail and the quarterly rows sum to the totals."""
    sig = insider_signal(levinson_cook_frame())

    q2 = next(q for q in sig["quarterly_open_market"]
              if q["calendar_quarter"] == "2026Q2")
    assert q2["sales"] == 3
    assert q2["purchases"] == 0
    assert q2["net_shares"] == pytest.approx(-300000)
    assert q2["net_value_usd"] == pytest.approx(-Q2_NET_VALUE)

    # Summary totals equal the detail (this was 2 / -199,527 / -$58.1M)
    assert sig["shares_sold"] == pytest.approx(300000)
    assert sig["net_open_market_shares"] == pytest.approx(-300000)
    assert sig["net_open_market_value_usd"] == pytest.approx(-Q2_NET_VALUE)
    assert sum(q["sales"] for q in sig["quarterly_open_market"]) == 3


def test_quarterly_invariant():
    sig = insider_signal(levinson_cook_frame())
    assert sig["quarterly_consistent"] is True
    q_sum = sum(q["net_shares"] for q in sig["quarterly_open_market"])
    assert q_sum == pytest.approx(sig["net_open_market_shares"])


def test_quarterly_10b5_1_quarters_not_silently_empty():
    """2026Q4's only sales are Cook's 10b5-1 sales; the quarterly row
    must show them instead of 0/empty."""
    sig = insider_signal(levinson_cook_frame())
    q4 = next(q for q in sig["quarterly_open_market"]
              if q["calendar_quarter"] == "2026Q4")
    assert q4["sales"] == 0            # discretionary
    assert q4["sales_10b5_1"] == 4     # 10b5-1 bucket, visible
    assert q4["shares_sold_10b5_1"] == pytest.approx(COOK_10B5_SHARES)


# ── Task 4: 10b5-1 separation and % of holdings ───────────────────────

def test_10b5_1_sales_separate_bucket():
    sig = insider_signal(levinson_cook_frame())
    assert sig["sales_10b5_1_count"] == 4
    assert sig["shares_sold_10b5_1"] == pytest.approx(COOK_10B5_SHARES)
    assert sig["value_sold_10b5_1_usd"] == pytest.approx(COOK_10B5_VALUE)
    # Cook's 10b5-1 sales never leak into the discretionary signal
    assert sig["net_open_market_shares"] == pytest.approx(-300000)
    assert sig["shares_sold"] == pytest.approx(300000)
    assert sig["all_open_market"]["sales"] == 7  # 3 discretionary + 4 10b5-1


def test_sales_pct_of_holdings():
    sig = insider_signal(levinson_cook_frame())
    # Share-weighted mean of sold/(sold+remaining) over the 3 Levinson sales
    expected = (149527 * 149527 / (149527 + 500000)
                + 100473 * 100473 / (100473 + 250000)
                + 50000 * 50000 / (50000 + 200000)) / 300000
    assert sig["sales_pct_of_holdings"] == pytest.approx(expected)
    assert 0.20 < sig["sales_pct_of_holdings"] < 0.30


# ── Task 1 (bucket): compensation rows never in the signal ──────────

def test_non_discretionary_bucket():
    sig = insider_signal(levinson_cook_frame())
    nd = sig["non_discretionary_events"]
    assert nd["grants_A"] == 1                # Derivative_Purchase (RSU grant)
    assert nd["exercises_M"] == 3             # Exercise x2 + Derivative_Sale
    assert nd["tax_withholding_F"] == 1
    assert nd["gifts_G"] == 1
    assert nd["count"] == 6
    # None of them pollute the open-market signal
    assert sig["open_market_transactions"] == 3


def test_summary_consistency_check_passes_on_canonical_frame():
    """CHK11: a summary built from the signal must reconcile with the
    canonical frame (this failed pre-fix: expected 3 sales, summary 2)."""
    df = levinson_cook_frame()
    canon = deduplicate_insider(normalize_insider_dataframe(df))
    sig = insider_signal(df)
    summary = {
        "total_shares_purchased": sig["shares_purchased"],
        "total_shares_sold": sig["shares_sold"],
        "net_shares_traded": sig["net_open_market_shares"],
        "total_purchases": sum(q["purchases"] for q in sig["quarterly_open_market"]),
        "total_sales": sum(q["sales"] for q in sig["quarterly_open_market"]),
    }
    result = summary_consistency_check(summary, canon)
    assert result["consistent"], result["mismatches"]


def test_summary_consistency_full_window_reconciles():
    """P0.1: get_insider_summary reconciles full_window (full) against the
    canonical frame (full). full_window uses the bare key 'net_shares'; the
    alias map must accept it, or CHK11 reports SKIPPED -> consistent False
    even when every total agrees (the live AAPL '5 sales vs 27' report)."""
    now = pd.Timestamp.now()
    recent = (now - pd.Timedelta(days=30)).strftime("%Y-%m-%d")
    old = (now - pd.Timedelta(days=900)).strftime("%Y-%m-%d")
    df = pd.DataFrame([
        _row("Sale", "S", 1000, 100.0, 100000.0, recent, "A", recent,
             remaining=50000),
        _row("Sale", "S", 2000, 100.0, 200000.0, recent, "A", recent,
             remaining=48000),
        _row("Sale", "S", 4000, 100.0, 400000.0, old, "A", old,
             remaining=44000),
    ])
    canon = deduplicate_insider(normalize_insider_dataframe(df))
    canon.attrs["sfa_insider_normalized"] = True   # mirror get_insider_frame
    sig = insider_signal(canon)
    # The 24-month headline is a strict subset of the full 4-year window.
    assert sig["full_window"]["sales"] == 3
    assert sig["shares_sold"] < sig["full_window"]["shares_sold"]
    res = summary_consistency_check(sig["full_window"], canon)
    assert res["consistent"] is True, res["mismatches"]
    assert res["mismatches"] == {}


# ── Robustness ────────────────────────────────────────────────────────

def test_empty_frame_insufficient():
    sig = insider_signal(pd.DataFrame())
    assert sig["signal"] == "INSUFFICIENT_DATA"
    assert sig["eligible"] is False
    assert sig["reason"]
    assert sig["quarterly_open_market"] == []
    assert sig["quarterly_consistent"] is True


def test_normalize_is_idempotent():
    """insider_signal must accept an already-normalized frame (the
    analyzer now re-feeds get_insider_frame output into it)."""
    once = normalize_insider_dataframe(levinson_cook_frame())
    twice = normalize_insider_dataframe(once)
    key_cols = ["tx_code", "shares", "value", "owner", "transaction_date",
                "is_10b5_1", "shares_remaining"]
    pd.testing.assert_frame_equal(once[key_cols], twice[key_cols])
    # And the signal computed on raw vs normalized input is identical
    assert insider_signal(levinson_cook_frame())["net_open_market_shares"] == \
        insider_signal(once)["net_open_market_shares"]


# ── Issuer attribution & plausibility ceiling (UBER false positive) ──

def test_filter_wrong_issuer_drops_foreign_issuer_rows():
    """Form 4s the company itself files as 10% owner of a DIFFERENT
    issuer (UBER -> Aurora Innovation) are not insider activity in the
    analyzed company and must be dropped; issuer-unknown rows are kept."""
    df = pd.DataFrame([
        _row("Sale", "S", 149527, 284.57, 42550898.39, "2026-05-06",
             "Arthur D Levinson", "2026-05-08"),
        _row("Sale", "S", 72000000, 6.55, 471600000.0, "2026-02-10",
             "Uber Technologies, Inc", "2026-02-12"),
        _row("Sale", "S", 29369611, 6.205, 182238400.0, "2026-03-05",
             "Uber Technologies, Inc", "2026-03-07"),
        _row("Purchase", "P", 141000, 71.0, 10011000.0, "2026-05-01",
             "Dara Khosrowshahi", "2026-05-03"),
    ])
    # Rows 1-2 are Uber-as-10%-owner filings on Aurora (CIK 1828108);
    # rows 0/3 are genuine UBER filings (CIK 1543151) - including the
    # zero-padded string form, which must compare equal to the int.
    df["issuer_cik"] = [1543151, "0001828108", 1828108, "1543151"]
    kept, n_excluded = filter_wrong_issuer(df, 1543151)
    assert n_excluded == 2
    assert len(kept) == 2
    assert set(kept["Insider"]) == {"Arthur D Levinson",
                                    "Dara Khosrowshahi"}


def test_filter_wrong_issuer_keeps_rows_without_issuer_info():
    """Fail-open: a frame with no issuer_cik column (issuer block
    unavailable) loses nothing."""
    df = normalize_insider_dataframe(levinson_cook_frame())
    kept, n_excluded = filter_wrong_issuer(df, 1543151)
    assert n_excluded == 0
    assert len(kept) == len(df)


def test_filter_wrong_issuer_no_op_without_company_cik():
    df = normalize_insider_dataframe(levinson_cook_frame())
    kept, n_excluded = filter_wrong_issuer(df, None)
    assert n_excluded == 0
    assert len(kept) == len(df)


def _sale_rows(n, shares, price):
    return pd.DataFrame([
        _row("Sale", "S", shares, price, shares * price,
             f"2026-06-{i + 1:02d}", f"Officer {i}",
             f"2026-06-{i + 2:02d}")
        for i in range(n)])


def test_bearish_signal_suppressed_when_implausible():
    """A net open-market sale above the plausibility ceiling of shares
    outstanding cannot be genuine insider activity - the directional
    label is refused, never shipped next to a flag (the UBER
    -325M shares / 15.93% case)."""
    sig = insider_signal(_sale_rows(10, 10_000_000, 50.0),
                         shares_outstanding=1_000_000_000)
    assert sig["signal"] == "NEUTRAL"
    assert sig["suppression_reason"]
    assert "plausibility ceiling" in sig["suppression_reason"]
    assert sig["net_open_market_shares"] == pytest.approx(-100_000_000)


def test_bearish_signal_kept_below_ceiling():
    """A plausible net sale (1% of shares outstanding) still carries the
    BEARISH label and no suppression reason."""
    sig = insider_signal(_sale_rows(10, 1_000_000, 50.0),
                         shares_outstanding=1_000_000_000)
    assert sig["signal"] == "BEARISH"
    assert sig["suppression_reason"] is None


def test_bearish_signal_ceiling_not_applied_without_shares_outstanding():
    """Without a shares-outstanding denominator the ceiling cannot run;
    the plain BEARISH label is preserved (pre-existing behavior)."""
    sig = insider_signal(_sale_rows(10, 10_000_000, 50.0))
    assert sig["signal"] == "BEARISH"
    assert sig["suppression_reason"] is None


# ── Symmetric materiality floor + trailing-4-quarter TTM (2026-10-29) ──


def test_immaterial_sell_downgraded_by_pct_floor():
    """Symmetric materiality floor: a net sale of 0.008% of shares
    outstanding is noise, not selling pressure — the label keeps the
    direction but never ships a naked BEARISH headline (the UBER
    -166,346 sh on 2.04B outstanding case)."""
    sig = insider_signal(_sale_rows(10, 16, 50.0),
                         shares_outstanding=2_000_000_000)
    assert sig["signal"] == "BEARISH (immaterial)"
    assert sig["materiality_note"]
    assert "threshold" in sig["materiality_note"]
    assert sig["suppression_reason"] is None


def test_immaterial_sell_downgraded_by_value_floor():
    """Value floor works without a shares-outstanding denominator:
    a net sale worth under $50k is immaterial too."""
    sig = insider_signal(_sale_rows(10, 16, 50.0))
    assert sig["signal"] == "BEARISH (immaterial)"
    assert sig["materiality_note"]
    assert "$50,000" in sig["materiality_note"]


def test_material_sell_keeps_plain_bearish_label():
    """A net sale at 1% of shares outstanding with $200M value is
    material — plain BEARISH, no immaterial downgrade, no note."""
    sig = insider_signal(_sale_rows(10, 400_000, 50.0),
                         shares_outstanding=400_000_000)
    assert sig["signal"] == "BEARISH"
    assert sig["materiality_note"] is None
    assert sig["suppression_reason"] is None


def test_trailing_4q_is_calendar_based_skipping_missing_quarters():
    """The headline is the 8 calendar quarters ending in the CURRENT quarter
    (fixed 24-month span). With now in 2026Q4 the window is
    2025Q1..2026Q4, so the 2025Q2/Q3 selling is INCLUDED (net -166,346 sh).
    ``trailing_4q`` remains a 4-quarter sub-metric and still isolates the
    recent +199,788 sh net buying."""
    rows = [
        # 2026Q3 buy
        _row("Purchase", "P", 182830, 70.0, 12798100.0, "2026-09-10",
             "Dara K", "2026-09-12"),
        # 2026Q1 buy
        _row("Purchase", "P", 22453, 70.0, 1571710.0, "2026-02-24",
             "CFO", "2026-02-26"),
        # 2025Q4 small sell
        _row("Sale", "S", 5495, 70.0, 384650.0, "2025-12-15",
             "Officer", "2025-12-17"),
        # 2025Q3 heavy sell (outside the TTM window)
        _row("Sale", "S", 331250, 70.0, 23187500.0, "2025-09-12",
             "Dara K", "2025-09-14"),
        # 2025Q2 sell (outside the TTM window)
        _row("Sale", "S", 34884, 70.0, 2441880.0, "2025-05-06",
             "Officer", "2025-05-08"),
    ]
    sig = insider_signal(pd.DataFrame(rows))
    ttm = sig["trailing_4q"]
    assert ttm is not None
    # The 4-quarter sub-metric still ends at the latest quarter with data.
    assert ttm["quarters"] == "2025Q4..2026Q3"
    assert ttm["net_shares"] == pytest.approx(182830 + 22453 - 5495)
    # The HEADLINE is the fixed 8-quarter window anchored at 2026Q4, so the
    # 2025Q2/Q3 selling is included.
    assert sig["net_open_market_shares"] == pytest.approx(-166346)
    assert sig["scope"] == "trailing_8q"
    assert sig["ttm_window"] == "2025Q1..2026Q4"
    # The full fetched window stays net-negative — preserved as context.
    assert sig["full_window"]["net_shares"] == pytest.approx(-166346)
    assert sig["full_window"]["transactions"] == 5
    # Every quarter inside the 24-month headline appears; the full history
    # is in full_window.quarterly.
    assert {q["calendar_quarter"] for q in sig["quarterly_open_market"]} == {
        "2026Q3", "2026Q1", "2025Q4", "2025Q3", "2025Q2"}
    assert len(sig["full_window"]["quarterly"]) == 5


# ── Phase 3 (2026-11-23): TTM headline + absence-label split ──────────


def test_no_discretionary_activity_all_10b5_1():
    # Every open-market row is a 10b5-1 plan sale → informative absence,
    # NOT INSUFFICIENT_DATA and NOT a data gap.
    df = pd.DataFrame([
        _row("Sale", "S", 10000, 200.0, 2_000_000.0, "2026-06-01",
             "Tim Cook", "2026-06-02", b51=True),
        _row("Sale", "S", 10000, 200.0, 2_000_000.0, "2026-07-01",
             "Tim Cook", "2026-07-02", b51=True),
    ])
    sig = insider_signal(df)
    assert sig["signal"] == "NO_DISCRETIONARY_ACTIVITY"
    assert sig["eligible"] is False
    assert "10b5-1" in sig["reason"]
    assert sig["net_open_market_shares"] == 0
    assert sig["full_window"]["transactions"] == 0
    assert sig["sales_10b5_1_count"] == 2


def test_no_discretionary_activity_compensation_only():
    # Only grants/exercises/withholding — no open-market trades at all.
    df = pd.DataFrame([
        _row("Derivative_Purchase", "A", 5000, None, None, "2026-06-01",
             "Alice", "2026-06-02"),
        _row("Exercise", "M", 2000, 150.0, 300_000.0, "2026-07-01",
             "Alice", "2026-07-02"),
        _row("Tax", "F", 500, 200.0, 100_000.0, "2026-07-01",
             "Alice", "2026-07-02"),
    ])
    sig = insider_signal(df)
    assert sig["signal"] == "NO_DISCRETIONARY_ACTIVITY"
    assert "compensation" in sig["reason"]
    assert sig["non_discretionary_events"]["count"] == 3


def test_no_discretionary_activity_stale():
    # Discretionary trades exist but the last is > 4 quarters before now
    # (2026-11): the recency guard refuses a stale directional label.
    df = pd.DataFrame([
        _row("Sale", "S", 50000, 100.0, 5_000_000.0, "2024-03-01",
             "Old Officer", "2024-03-02"),
        _row("Sale", "S", 50000, 100.0, 5_000_000.0, "2024-04-01",
             "Old Officer", "2024-04-02"),
    ])
    sig = insider_signal(df, min_transactions=2)
    assert sig["signal"] == "NO_DISCRETIONARY_ACTIVITY"
    assert "no recent discretionary" in sig["reason"]
    assert sig["full_window"]["transactions"] == 2
    assert sig["full_window"]["net_shares"] == pytest.approx(-100000)


def test_insufficient_data_thin_ttm_window():
    # A few recent discretionary trades (< 10) is a genuinely thin window
    # → INSUFFICIENT_DATA (a real gap), distinct from absence.
    df = pd.DataFrame([
        _row("Purchase", "P", 5000, 200.0, 1_000_000.0, "2026-06-01",
             "Alice", "2026-06-02"),
        _row("Purchase", "P", 5000, 200.0, 1_000_000.0, "2026-07-01",
             "Bob", "2026-07-02"),
    ])
    sig = insider_signal(df, min_transactions=10)
    assert sig["signal"] == "INSUFFICIENT_DATA"
    assert "trailing 24 months" in sig["reason"]
    assert sig["open_market_transactions"] == 2


def test_sale_only_thin_window_is_neutral_not_insufficient():
    # A thin sale-only window has no purchases to establish conviction:
    # low-confidence NEUTRAL, not INSUFFICIENT_DATA (reserved for thin
    # windows that contain purchases too).
    df = pd.DataFrame([
        _row("Sale", "S", 1000, 100.0, 100000.0, "2026-06-01",
             "Alice", "2026-06-02"),
        _row("Sale", "S", 2000, 100.0, 200000.0, "2026-07-01",
             "Bob", "2026-07-02"),
    ])
    sig = insider_signal(df, min_transactions=10)
    assert sig["signal"] == "NEUTRAL"
    assert "no open-market purchases" in sig["reason"]


def test_role_conflict_refuses_direction():
    # Management buying against material strategic-10% selling is mixed
    # flow, not a directional headline.
    rows = [
        _row("Purchase", "P", 100000, 100.0, 10_000_000.0, "2026-06-01",
             "CEO", "2026-06-02"),
    ]
    for i in range(10):
        row = _row("Sale", "S", 100000, 100.0, 10_000_000.0,
                   f"2026-06-{i + 1:02d}", "Strategic Fund",
                   f"2026-06-{i + 2:02d}")
        row["Position"] = "10% Owner"
        rows.append(row)
    sig = insider_signal(pd.DataFrame(rows))
    assert sig["signal"] == "NEUTRAL"
    assert "role conflict" in sig["reason"]


def test_empty_frame_is_insufficient_not_absence():
    # An empty fetch is a real data gap (INSUFFICIENT_DATA), never the
    # informative NO_DISCRETIONARY_ACTIVITY label.
    sig = insider_signal(pd.DataFrame())
    assert sig["signal"] == "INSUFFICIENT_DATA"
    assert sig["reason"] == "no insider transactions"
    assert sig["full_window"]["transactions"] == 0