"""SEC-native issuer-name matching tests (reference normalization parity)."""

from fundamentals_etl.sources.sec_names import (
    canonical_name_key,
    issuer_name_matches,
    issuer_tokens,
    match_cusip_names,
)


def test_issuer_tokens_reference_examples():
    assert issuer_tokens("Apple Inc.") == ["apple"]
    assert issuer_tokens("ALIBABA GROUP HLDG LTD") == [
        "alibaba", "group", "holding"]


def test_issuer_name_matches_reference_examples():
    apple = issuer_tokens("Apple Inc.")
    assert issuer_name_matches(apple, "APPLE INC")
    assert issuer_name_matches(apple, "Apple Inc. - Common Stock")
    assert not issuer_name_matches(apple, "Apple Hospitality REIT")

    first = issuer_tokens("First Bank")
    assert not issuer_name_matches(first, "First Bank of Springfield")


def test_canonical_key_agrees_with_reference_matches():
    pairs = [
        ("Apple Inc.", "APPLE INC"),
        ("Alibaba Group Holding Limited", "ALIBABA GROUP HLDG LTD"),
        ("Bank of America Corp", "BANK OF AMERICA CORP"),
    ]
    for company, issuer in pairs:
        assert issuer_name_matches(issuer_tokens(company), issuer)
        assert canonical_name_key(company) == canonical_name_key(issuer)


def test_canonical_key_rejects_different_issuers():
    assert canonical_name_key("Apple Inc.") != canonical_name_key(
        "Apple Hospitality REIT")
    assert canonical_name_key("First Bank") != canonical_name_key(
        "First Bank of Springfield")


def test_match_cusip_names_unambiguous():
    subs = [
        {"cik": 320193, "name": "Apple Inc.", "tickers": ["AAPL"],
         "exchanges": ["Nasdaq"]},
        {"cik": 1, "name": "Alibaba Group Holding Limited",
         "tickers": ["BABA"], "exchanges": ["NYSE"]},
    ]
    names = [
        {"cusip": "037833100", "names": ["APPLE INC"], "title_of_class": "COM"},
        {"cusip": "01609W102", "names": ["ALIBABA GROUP HLDG LTD"],
         "title_of_class": "ADR"},
        {"cusip": "999999999", "names": ["UNKNOWN CO"], "title_of_class": "COM"},
    ]
    out = match_cusip_names(names, subs)
    assert out["037833100"]["cik"] == 320193
    assert out["037833100"]["tickers"] == ["AAPL"]
    assert out["01609W102"]["cik"] == 1
    assert "999999999" not in out


def test_match_cusip_names_ambiguous_is_skipped():
    subs = [{"cik": 1, "name": "Acme Corp"},
            {"cik": 2, "name": "Acme Corporation"}]
    names = [{"cusip": "111111111", "names": ["ACME INC"],
              "title_of_class": "COM"}]
    assert match_cusip_names(names, subs) == {}


def test_match_cusip_names_unions_variants_per_cusip():
    subs = [{"cik": 5, "name": "International Business Machines Corp."}]
    names = [{"cusip": "459200101",
              "names": ["IBM", "INTERNATIONAL BUSINESS MACHINES CORP"],
              "title_of_class": "COM"}]
    out = match_cusip_names(names, subs)
    assert out["459200101"]["cik"] == 5