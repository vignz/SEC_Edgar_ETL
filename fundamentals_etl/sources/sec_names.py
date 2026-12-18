"""SEC-native issuer-name matching for 13F CUSIP -> CIK.

The 13F bulk data has no issuer CIK: ``INFOTABLE`` identifies the held security
by CUSIP/name and ``SUBMISSION.CIK`` is the *manager*. The reference
target-centric matcher resolves the target by issuer name (and ticker) and
bootstraps its CUSIP set; this module ports that normalization so the bulk
pipeline can map ``NAMEOFISSUER`` to ``bronze.submissions`` CIKs before
falling back to OpenFIGI.

Normalization/constants are ported verbatim from
``tools/Stmt_Analysis/stock_financial_analyzer.py`` (``_issuer_tokens`` /
``_issuer_name_matches``); no formulas are changed.
"""

from __future__ import annotations

import re
from typing import Any, Dict, Iterable, List, Optional

_ISSUER_ABBREV = {
    "hldg": "holding", "hldgs": "holdings", "holdng": "holding",
    "intl": "international", "mfg": "manufacturing", "tech": "technology",
    "sys": "systems", "grp": "group", "comms": "communications",
    "pharm": "pharmaceuticals", "finl": "financial", "svcs": "services",
    "assoc": "associates", "natl": "national", "amer": "american",
    "ctr": "center", "ins": "insurance", "telecom": "telecommunications",
}
_ISSUER_LEGAL_SUFFIXES = frozenset({
    "inc", "incorporated", "corp", "corporation", "co", "company",
    "ltd", "limited", "plc", "llc", "lp", "llp", "nv", "sa", "ag", "se",
    "kk", "spa", "pty", "ab", "asa", "oyj", "sas", "gmbh",
})
_ISSUER_NOISE_TOKENS = frozenset({
    "com", "common", "stock", "shares", "share", "cl", "class",
    "a", "b", "c", "new", "the", "and", "of", "adr", "ads", "sponsored",
    "unsponsored", "ordinary", "ord", "shs",
})

# Extras a manager may append/EDGAR may carry without changing the issuer.
NOISE_AND_LEGAL = tuple(sorted(_ISSUER_NOISE_TOKENS | _ISSUER_LEGAL_SUFFIXES))


def issuer_tokens(name: Any) -> List[str]:
    s = str(name or "").lower().replace("&", " and ")
    s = re.sub(r"[^a-z0-9 ]+", " ", s)
    toks = [_ISSUER_ABBREV.get(t, t) for t in s.split() if t]
    while toks and toks[-1] in _ISSUER_LEGAL_SUFFIXES:
        toks.pop()
    return toks


def _tokens_match(company_tokens: Iterable[str], issuer_tokens_: Iterable[str]) -> bool:
    cs, iset = set(company_tokens), set(issuer_tokens_)
    if not cs or not iset or not cs <= iset:
        return False
    return (iset - cs) <= (_ISSUER_NOISE_TOKENS | _ISSUER_LEGAL_SUFFIXES)


def issuer_name_matches(company_tokens: List[str], issuer_raw: Any) -> bool:
    """Every core company token must appear; extras must be noise/legal."""
    return _tokens_match(company_tokens, issuer_tokens(issuer_raw))


def core_tokens(tokens: Iterable[str]) -> List[str]:
    """Sorted tokens minus legal/noise words (the Spark join key)."""
    return sorted({t for t in tokens
                   if t not in _ISSUER_LEGAL_SUFFIXES
                   and t not in _ISSUER_NOISE_TOKENS})


def canonical_name_key(name: Any) -> str:
    """Deterministic join key that is a necessary condition for a match."""
    return "\u0001".join(core_tokens(issuer_tokens(name)))


def match_cusip_names(name_rows: Iterable[Dict[str, Any]],
                      submissions: Iterable[Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
    """Match 13F issuer names to submissions CIKs.

    ``name_rows``: dicts with ``cusip``, ``names`` (list of NAMEOFISSUER
    variants), optional ``title_of_class``.
    ``submissions``: dicts with ``cik``, ``name``, ``tickers``, ``exchanges``.

    Only **unambiguous** matches (exactly one candidate CIK per CUSIP) are
    returned; ambiguous names are left to the OpenFIGI fallback.
    """
    sub_by_cik: Dict[int, Dict[str, Any]] = {}
    tokens_by_cik: Dict[int, List[str]] = {}
    index: Dict[str, set] = {}
    for s in submissions:
        cik_raw = s.get("cik")
        if cik_raw is None:
            continue
        cik = int(cik_raw)
        toks = issuer_tokens(s.get("name"))
        if not toks:
            continue
        sub_by_cik[cik] = s
        tokens_by_cik[cik] = toks
        for token in set(toks):
            index.setdefault(token, set()).add(cik)

    out: Dict[str, Dict[str, Any]] = {}
    for row in name_rows:
        cusip = str(row.get("cusip") or "").strip().upper()
        if not cusip:
            continue
        names = row.get("names") or []
        if isinstance(names, str):
            names = [names]
        candidates: set = set()
        for raw_name in names:
            itoks = issuer_tokens(raw_name)
            if not itoks:
                continue
            for token in set(itoks):
                for cik in index.get(token, ()):
                    if cik not in candidates and _tokens_match(
                            tokens_by_cik[cik], itoks):
                        candidates.add(cik)
        if len(candidates) != 1:
            continue
        cik = next(iter(candidates))
        sub = sub_by_cik[cik]
        out[cusip] = {
            "cik": cik,
            "name": sub.get("name"),
            "tickers": list(sub.get("tickers") or []),
            "exchanges": list(sub.get("exchanges") or []),
            "title_of_class": row.get("title_of_class"),
        }
    return out