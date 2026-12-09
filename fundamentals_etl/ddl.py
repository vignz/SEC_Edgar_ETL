"""SQL comment stripping and statement splitting.

The DDL files contain semicolons in header comments. Splitting on ``;`` before
removing comments turns the comment tail into a bogus SQL statement. Strip
comments first, then split on semicolons outside quoted strings.
"""

from __future__ import annotations

from typing import List


def strip_sql_comments(text: str) -> str:
    """Remove ``--`` line comments and ``/* ... */`` block comments.

    Semicolons and comment markers inside single-quoted strings,
    double-quoted identifiers, and backtick identifiers are preserved.
    Newlines are preserved so token boundaries do not collapse.
    """
    out: List[str] = []
    i = 0
    n = len(text)
    quote: str | None = None

    while i < n:
        ch = text[i]
        nxt = text[i + 1] if i + 1 < n else ""

        if quote is not None:
            out.append(ch)
            if ch == quote:
                if nxt == quote:  # doubled quote escape
                    out.append(nxt)
                    i += 2
                    continue
                quote = None
            i += 1
            continue

        if ch in ("'", '"', "`"):
            quote = ch
            out.append(ch)
            i += 1
            continue

        if ch == "-" and nxt == "-":
            j = text.find("\n", i)
            if j == -1:
                break
            out.append("\n")
            i = j + 1
            continue

        if ch == "/" and nxt == "*":
            j = text.find("*/", i + 2)
            if j == -1:
                break
            out.append(" ")
            i = j + 2
            continue

        out.append(ch)
        i += 1

    return "".join(out)


def split_statements(text: str) -> List[str]:
    """Split SQL text into non-empty statements, ignoring comments/quotes."""
    clean = strip_sql_comments(text)
    out: List[str] = []
    cur: List[str] = []
    quote: str | None = None
    i = 0
    n = len(clean)

    while i < n:
        ch = clean[i]
        nxt = clean[i + 1] if i + 1 < n else ""

        if quote is not None:
            cur.append(ch)
            if ch == quote:
                if nxt == quote:
                    cur.append(nxt)
                    i += 2
                    continue
                quote = None
            i += 1
            continue

        if ch in ("'", '"', "`"):
            quote = ch
            cur.append(ch)
            i += 1
            continue

        if ch == ";":
            stmt = "".join(cur).strip()
            if stmt:
                out.append(stmt)
            cur = []
            i += 1
            continue

        cur.append(ch)
        i += 1

    stmt = "".join(cur).strip()
    if stmt:
        out.append(stmt)
    return out