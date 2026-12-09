"""
stock_financial_analyzer.py
============================
Financial analysis module for US publicly traded stocks using the
edgartools library (imported as ``edgar``).

The primary entry point is :meth:`StockFinancialAnalyzer.to_llm_text`,
which renders the complete analysis (company overview, statements,
metrics, ratios, growth, insiders, institutions, data quality) as a
markdown report designed to be pasted into an LLM to judge how
financially healthy the company is.

Features
--------
- Company metadata extraction (name, CIK, SIC, industry)
- Annual & quarterly financials (income statement, balance sheet, cash flow)
- Multi-period XBRLS stitching across filings
- Typed metric extraction & derivation with provenance (fin_metrics)
- Comprehensive ratio analysis with standard benchmark comparison
- Growth rates (YoY, CAGR) and peer comparison
- Insider transaction history (Form 3/4/5) with open-market signal (fin_signals)
- Institutional holders & buy/sell flow via reverse 13F lookup (EFTS)
- Key alerts (margin compression, rising leverage, insider selling, etc.)
- LLM-friendly text report

Usage
-----
    from tools.Stmt_Analysis import StockFinancialAnalyzer

    analyzer = StockFinancialAnalyzer("AAPL", periods=5)
    print(analyzer.to_llm_text(peers=["MSFT", "NVDA"]))

Requirements
------------
    pip install edgartools pandas
"""

from __future__ import annotations

import os
import re
import sys
import time
import gc
import contextlib
import functools
import hashlib
import itertools
import logging
import pickle
import tempfile
import threading
from collections import OrderedDict
from typing import Optional, Dict, List, Any, Tuple, Callable, Iterable
from datetime import date, datetime, timedelta
from concurrent.futures import ThreadPoolExecutor
import warnings

import pandas as pd
import numpy as np

# ─── edgartools import ─────────────────────────────────────────────────

try:
    import edgar
    from edgar import Company, set_identity
    from edgar.xbrl import XBRL, XBRLS
except ImportError:
    raise ImportError(
        "edgartools is required. Install with:\n"
        "    pip install edgartools"
    )

logger = logging.getLogger(__name__)
warnings.filterwarnings("ignore", category=FutureWarning)

# ─── Typed metrics & signal modules (single computation paths) ─────────
# All financial-metric extraction and derivation now lives in fin_metrics
# (one path per concept, typed MetricValue leaves) and all flow/governance
# signal logic lives in fin_signals (Form 4 codes, 13F coverage gating).
from .fin_metrics import (  # noqa: E402
    DataInconsistencyError,
    EQUITY_BASE_RATIO_NAMES,
    IMPAIRMENT_MATERIALITY_REV_RATIO,
    ALTMAN_Z2P_DISTRESS,
    SECTOR_PROFILES,
    build_period_series,
    checks_report_block,
    classify_sector,
    cross_check_series,
    dedupe_failures,
    facts_from_statements,
    _to_float,
)
from .fin_signals import (  # noqa: E402
    DEFAULT_MIN_13F_MANAGERS,
    THIRTEEN_F_MIN_LAG_DAYS,
    deduplicate_insider,
    dedupe_cross_owner,
    filter_wrong_issuer,
    insider_signal as _insider_signal_fn,
    institutional_signal as _institutional_signal_fn,
    normalize_insider_dataframe,
    parse_tx_code,
    reliable_13f_periods,
    summary_consistency_check as _summary_consistency_check,
    tag_exercise_sell_pairs,
    tag_grant_sell_pairs,
)
from .fin_report import (  # noqa: E402
    build_json_report,
    format_ratio_value,
    render_json_text,
    render_report,
)

# Single fetch size for EVERY insider view (summary, quarterly table,
# top transactions, 90-day table, typed-report signal) - all views must
# see the same set of Form 4 filings or they can contradict each other.
INSIDER_TX_LIMIT = 200

# Date window applied to the Form 4 filing list BEFORE any Filing.obj()
# download (2026-11-10). Every insider view reads the same frame, so the
# trim happens at fetch time and the views stay consistent (see the
# invariant note above). Four years covers the rendered quarterly
# breakdown; high-volume filers are still capped by INSIDER_TX_LIMIT.
INSIDER_LOOKBACK_DAYS = int(os.environ.get("SFA_INSIDER_LOOKBACK_DAYS", "1460"))

# Quarterly companion lookback (2026-11-10): get_quarterly_update needs the
# latest period, the previous quarter and the prior-year pair (~456 days
# back). Eight 10-Qs cover that with margin; the previous value of 12
# downloaded and parsed four extra filings on every report.
QUARTERLY_COMPANION_PERIODS = int(os.environ.get("SFA_QUARTERLY_PERIODS", "8"))

# 13F reverse lookup (Phase 1, 2026-11-22): QUARTER-SCOPED panel, not a
# single multi-year grab. The old canonical fetch was one relevance-ranked
# EFTS search capped at 100 hits spread over ~12 quarters (~8 unique
# managers) — it could never satisfy the 100-manager coverage gate for ANY
# ticker. Now: one search per report quarter (filing window period_end ->
# period_end + SFA_13F_FILING_WINDOW_DAYS), so every hit belongs to the
# quarter being censused. The panel (latest SFA_13F_QUARTERS deadline-
# passed quarters) is fetched and cached ONCE; the holders and buy/sell
# views slice it, exactly like the old canonical superset. Tunables are
# defined below, next to _env_int (SFA_13F_QUARTERS, SFA_13F_QUARTER_LIMIT,
# SFA_13F_FILING_WINDOW_DAYS, SFA_13F_CUSIP).

# ═══════════════════════════════════════════════════════════════════════
# Identity & Setup
# ═══════════════════════════════════════════════════════════════════════

_identity_set = False


def _ensure_identity() -> None:
    """Set EDGAR identity from env or default."""
    global _identity_set
    if _identity_set:
        return
    identity = os.environ.get("EDGAR_IDENTITY", "Your Name your.email@example.com")
    try:
        set_identity(identity)
        _identity_set = True
        logger.info("EDGAR identity set: %s", identity)
    except Exception as e:
        logger.warning("Could not set EDGAR identity: %s", e)


# ═══════════════════════════════════════════════════════════════════════
# Caching (2026-11-10): thread-safe TTL cache + optional disk persistence
# ═══════════════════════════════════════════════════════════════════════
#
# SEC filing data changes at most once per filing cycle, so fetch results
# are mirrored to disk and reused across processes: a cold start no longer
# re-downloads statement XBRL, Form 4s or 13Fs that were already fetched
# today. The disk namespace includes the mtimes/sizes of the four module
# files, so a deploy or checkout invalidates every entry automatically.
# Tunables (environment):
#   SFA_CACHE_TTL          memory TTL seconds        (default 3600)
#   SFA_DISK_CACHE_TTL     disk TTL seconds          (default 86400)
#   SFA_NEGATIVE_CACHE_TTL negative-result TTL       (default 300)
#   SFA_CACHE_DIR          disk cache directory      (default ~/.cache/stmt_analysis)
#   SFA_CACHE_MAX_ENTRIES  in-RAM LRU entry cap + disk file cap (default 256)
#
# Phase 1 (2026-11-23, 2 GB target): the byte budgets SFA_CACHE_MAX_BYTES /
# SFA_CACHE_MAX_PINNED_BYTES are gone. The cache is a single entry-count-
# bounded LRU with a pin set for in-progress graphs (released at the request
# boundary). The ~200 MB import floor + a few hundred MB of live graphs fits
# comfortably under 2 GB; precise byte accounting is no longer needed.

_MISS = object()        # sentinel: None is a legitimate cached value

_CACHE_TTL = float(os.environ.get("SFA_CACHE_TTL", "3600"))
_DISK_CACHE_TTL = float(os.environ.get("SFA_DISK_CACHE_TTL", "86400"))
_NEGATIVE_CACHE_TTL = float(os.environ.get("SFA_NEGATIVE_CACHE_TTL", "300"))
_FETCH_WORKERS = max(1, int(os.environ.get("SFA_FETCH_WORKERS", "4")))
# XBRL stitch fan-out (D5). Small on purpose: each parse is memory-heavy,
# and a peer batch can already have two analyzers in flight.
_XBRL_WORKERS = max(1, int(os.environ.get("SFA_XBRL_WORKERS", "2")))
# Peer fan-out is a RAM knob first, a latency knob second. Each concurrent
# peer holds its own stitched XBRLS graph — measured 2026-11-16: six at once
# = 788.9 MB RSS — and the pin set does not bound those live references.
# Two by default: the 2 GB target leaves headroom for two live peer graphs,
# and `_parallel_ordered` yields in input order, so results are unchanged.
# Raise to 3 only after re-measuring peak RSS (SFA_PEER_WORKERS).
_PEER_WORKERS = max(1, int(os.environ.get("SFA_PEER_WORKERS", "2")))
# Aligned with edgartools' own EDGAR_RATE_LIMIT_PER_SEC default (9 req/s).
# Note this bucket now paces only requests this module issues itself (the
# R-file GETs); edgartools paces get_filings()/Filing.obj()/search_filings().
_SEC_MAX_RPS = max(0.5, float(os.environ.get("SEC_MAX_RPS", "9")))


# ── Cache schema versions (E1, 2026-11-24) ─────────────────────────────
# Explicit, deploy-stable namespaces. The old identity hashed module MTIMES,
# so every deploy (even a comment-only one) threw away the whole persistent
# cache; it also omitted the newer mixin modules, so a change there could
# serve stale values. Bump the relevant version in the same commit as any
# semantic change to cached values; a raw-frame change that feeds derived
# values requires bumping BOTH. Ops can force a refresh via the env.
#   SFA_CACHE_SCHEMA_VERSION      derived values (metrics, ratios, insiders,
#                                 13F, notes)
#   SFA_CACHE_RAW_SCHEMA_VERSION  filing-derived statement frames
_CACHE_MODULES = (
    "stock_financial_analyzer.py", "fin_metrics.py", "fin_signals.py",
    "fin_report.py", "fin_report_common.py", "fin_json_report.py",
    "fin_notes.py", "fin_insider.py", "fin_institutional.py",
    "fin_alerts.py", "fin_checks.py",
)
_CACHE_SCHEMA_VERSION = os.environ.get(
    "SFA_CACHE_SCHEMA_VERSION", "2026-11-24.derived.1")
_CACHE_RAW_SCHEMA_VERSION = os.environ.get(
    "SFA_CACHE_RAW_SCHEMA_VERSION", "2026-11-24.raw.1")


def _edgar_cache_version() -> str:
    """edgartools version; a library upgrade can change parsed values."""
    return str(getattr(edgar, "__version__", "?"))


def _cache_identity(version: Optional[str] = None) -> str:
    """Stable derived-cache namespace (no file mtimes)."""
    ver = _CACHE_SCHEMA_VERSION if version is None else version
    parts = [str(ver), f"edgar:{_edgar_cache_version()}", *_CACHE_MODULES]
    return hashlib.sha1("|".join(parts).encode()).hexdigest()[:12]


def _cache_raw_identity() -> str:
    """Stable namespace for filing-derived statement frames."""
    parts = [str(_CACHE_RAW_SCHEMA_VERSION),
             f"edgar:{_edgar_cache_version()}", *_CACHE_MODULES]
    return hashlib.sha1("|".join(parts).encode()).hexdigest()[:12]


_CACHE_NS = _cache_identity()
_CACHE_NS_RAW = _cache_raw_identity()


def _resolve_cache_dir() -> Optional[str]:
    """Pick a writable cache directory (env override -> ~/.cache -> tempdir)."""
    candidates: List[str] = []
    raw = os.environ.get("SFA_CACHE_DIR", "").strip()
    if raw:
        candidates.append(raw)
    else:
        try:
            candidates.append(os.path.join(
                os.path.expanduser("~"), ".cache", "stmt_analysis"))
        except Exception:
            pass
        candidates.append(os.path.join(tempfile.gettempdir(), "stmt_analysis"))
    for cand in candidates:
        try:
            os.makedirs(cand, exist_ok=True)
            probe = os.path.join(
                cand, f".probe.{os.getpid()}.{threading.get_ident()}")
            with open(probe, "wb") as fh:
                fh.write(b"1")
            os.remove(probe)
            return cand
        except Exception:
            continue
    return None


# Phase 1 (2026-11-23): the byte-estimation machinery (_approx_size and its
# _SIZE_* constants) was removed with the 500 MB byte budget. The cache is
# now entry-count bounded with a pin set; see _SimpleCache.


def _env_int(name: str, default: int) -> int:
    """Read an integer tunable without letting a typo break a report."""
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        logger.warning("Ignoring non-integer %s=%r; using %d", name, raw, default)
        return default


# ── 13F quarter-panel tunables (Phase 1, 2026-11-22) ────────────────────
# SFA_13F_QUARTERS        deadline-passed quarters in the canonical panel
#                         (default 4: anchor + prior + 2 for trend context)
# SFA_13F_QUARTER_LIMIT   max unique manager-quarter filings downloaded per
#                         quarter (default 100 = one EFTS page; paginates
#                         beyond it when the quarter has more hits)
# SFA_13F_FILING_WINDOW_DAYS  filing-date window per quarter, from
#                         period_end (default 60: the 45-day deadline plus
#                         two weeks of late/straggler filings)
# SFA_13F_CUSIP           optional comma-separated CUSIP seed(s) for the
#                         target issuer, so matching never depends on the
#                         name-match bootstrap (share classes included)
_13F_QUARTERS = min(12, max(2, _env_int("SFA_13F_QUARTERS", 4)))
_13F_QUARTER_LIMIT = min(1000, max(1, _env_int("SFA_13F_QUARTER_LIMIT", 100)))
_13F_FILING_WINDOW_DAYS = max(45, _env_int("SFA_13F_FILING_WINDOW_DAYS", 60))
_13F_MAX_QUARTERS = 12


class _SimpleCache:
    """Thread-safe TTL memo cache with optional disk persistence.

    Phase 1 (2026-11-23, 2 GB target): a SINGLE LRU region bounded by entry
    count, plus a lightweight pin SET marking in-progress intermediates (the
    stitched XBRLS graph / Financials object) that must not be LRU-evicted
    while a report's consumers still read them.

    The old byte-budgeted two-region split (``_approx_size``, a 32 MiB store
    and a 256 MiB pin region) was built for a 500 MB peak-RSS limit. With
    2 GB headroom the precise byte accounting is unnecessary complexity, so
    it is gone. What matters is preserved:

    * **Fetch-sharing** — the graph is pinned, so the three statement views
      and the currency probe share ONE stitch (the old LRU store evicted it
      and re-stitched 3x per company; the pin set prevents that without any
      byte math).
    * **Request-boundary release** — ``evict_pinned()`` drops the dead graphs
      once the report is built; the small derived frames stay warm.
    * **Cold-start avoidance** — the disk mirror still saves re-paying the
      SEC download after a restart. ``persist=False`` entries (negative
      results, the graphs) never reach disk.
    """

    _MAX_ENTRIES = max(16, _env_int("SFA_CACHE_MAX_ENTRIES", 256))

    def __init__(self):
        # OrderedDict is the LRU chain: iteration order == touch order.
        self._store: "OrderedDict[str, Tuple[Any, Optional[float]]]" = OrderedDict()
        self._pinned: set = set()      # keys exempt from LRU eviction
        self._lock = threading.RLock()
        self._dir = _resolve_cache_dir()
        self._last_prune = 0.0

    # ── disk helpers ──────────────────────────────────────────────────
    def _path(self, key: str) -> Optional[str]:
        if not self._dir:
            return None
        namespace = _CACHE_NS_RAW if key.startswith("raw|") else _CACHE_NS
        digest = hashlib.sha1(key.encode("utf-8")).hexdigest()
        return os.path.join(self._dir, f"{namespace}_{digest}.pkl")

    def _disk_get(self, key: str) -> Tuple[bool, Any, Optional[float]]:
        path = self._path(key)
        if not path or not os.path.exists(path):
            return False, None, None
        try:
            with open(path, "rb") as fh:
                envelope = pickle.load(fh)
            expires_at = envelope.get("expires_at")
            if expires_at is not None and time.time() >= expires_at:
                raise TimeoutError("expired")
            return True, envelope.get("value"), expires_at
        except Exception:
            try:
                os.remove(path)
            except OSError:
                pass
            return False, None, None

    def _disk_set(self, key: str, value: Any, ttl: Optional[float]) -> None:
        path = self._path(key)
        if not path:
            return
        try:
            blob = pickle.dumps(
                {"value": value,
                 "expires_at": (time.time() + ttl) if ttl else None},
                protocol=pickle.HIGHEST_PROTOCOL)
        except Exception:
            return          # value not picklable - memory only
        try:
            tmp = f"{path}.{os.getpid()}.{threading.get_ident()}.tmp"
            with open(tmp, "wb") as fh:
                fh.write(blob)
            os.replace(tmp, path)
        except Exception:
            return
        self._maybe_prune()

    def _maybe_prune(self) -> None:
        now = time.time()
        if now - self._last_prune < 60 or not self._dir:
            return
        self._last_prune = now
        try:
            files = [os.path.join(self._dir, f)
                     for f in os.listdir(self._dir) if f.endswith(".pkl")]
        except OSError:
            return
        horizon = now - max(_DISK_CACHE_TTL, _CACHE_TTL) - 3600
        live = []
        for path in files:
            try:
                mtime = os.path.getmtime(path)
            except OSError:
                continue
            if mtime < horizon:
                try:
                    os.remove(path)
                except OSError:
                    pass
            else:
                live.append((mtime, path))
        if len(live) > self._MAX_ENTRIES:
            live.sort()
            for _, path in live[: len(live) - self._MAX_ENTRIES]:
                try:
                    os.remove(path)
                except OSError:
                    pass

    # ── eviction (callers must hold self._lock) ───────────────────────
    def _evict_lru(self) -> None:
        """Drop oldest NON-PINNED entries beyond the entry cap.

        Pinned keys (in-progress graphs) are exempt: evicting one mid-report
        would force the next consumer to re-stitch the same filings. With a
        2 GB budget and a generous entry cap the small derived frames never
        pressure the cap in normal use; this is a safety bound, not a tight
        byte budget.
        """
        while len(self._store) > self._MAX_ENTRIES:
            victim = next((k for k in self._store if k not in self._pinned), None)
            if victim is None:
                break                    # everything left is pinned
            del self._store[victim]

    # ── public API ────────────────────────────────────────────────────
    def get(self, key: str) -> Any:
        """Return the cached value, or ``_MISS`` (None is a valid value)."""
        now = time.time()
        with self._lock:
            entry = self._store.get(key)
            if entry is not None:
                value, expires_at = entry
                if expires_at is None or now < expires_at:
                    self._store.move_to_end(key)      # LRU touch
                    return value
                del self._store[key]                  # expired in place
                self._pinned.discard(key)
        found, value, expires_at = self._disk_get(key)
        if not found:
            return _MISS
        with self._lock:
            # Re-promote a disk hit into memory. Disk entries are derived
            # frames (persist=True); the graphs are persist=False and never
            # reach disk, so a promoted value is never a pinned intermediate.
            self._store[key] = (value, expires_at)
            self._store.move_to_end(key)
            self._evict_lru()
        return value

    def set(self, key: str, value: Any, ttl: Optional[float] = None,
            persist: bool = True, pin: bool = False) -> None:
        ttl = _CACHE_TTL if ttl is None else ttl
        expires_at = time.time() + ttl if ttl else None
        with self._lock:
            self._store[key] = (value, expires_at)
            self._store.move_to_end(key)
            if pin:
                self._pinned.add(key)
            else:
                self._pinned.discard(key)
            self._evict_lru()
        if persist:
            # Disk outlives the memory entry so warm processes stay warm;
            # never shorter than the caller's TTL.
            disk_ttl = max(ttl, _DISK_CACHE_TTL) if ttl else None
            self._disk_set(key, value, disk_ttl)

    def evict_pinned(self) -> int:
        """Release the pinned intermediates only; keep the derived frames.

        This is what a finished report owes the process: the stitched graphs
        it consumed are dead now, and nothing else is. The small derived
        frames stay warm (evicting them too meant every later call paid a
        fresh unpickle of data still sitting in the disk mirror one read away).
        """
        with self._lock:
            n = len(self._pinned)
            for key in self._pinned:
                self._store.pop(key, None)
            self._pinned.clear()
        return n

    def evict_memory(self) -> int:
        """Drop every in-memory value, disk untouched.

        Returns the number of entries released. ``clear()`` would also delete
        the ``.pkl`` files, costing the next cold start a full re-fetch for no
        output benefit whatsoever.
        """
        with self._lock:
            n = len(self._store)
            self._store.clear()
            self._pinned.clear()
        return n

    def keys(self) -> List[str]:
        """Snapshot of the in-memory keys (pinned keys are a subset)."""
        with self._lock:
            return list(self._store.keys())

    def stats(self) -> Dict[str, Any]:
        """Cache accounting for memory diagnostics."""
        with self._lock:
            return {
                "entries": len(self._store),
                "pinned_entries": len(self._pinned),
                "max_entries": self._MAX_ENTRIES,
                "dir": self._dir,
            }

    def clear(self) -> None:
        with self._lock:
            self._store.clear()
            self._pinned.clear()
        if not self._dir:
            return
        try:
            for name in os.listdir(self._dir):
                if (name.startswith((f"{_CACHE_NS}_", f"{_CACHE_NS_RAW}_"))
                        and name.endswith(".pkl")):
                    try:
                        os.remove(os.path.join(self._dir, name))
                    except OSError:
                        pass
        except OSError:
            pass

    def __len__(self) -> int:
        with self._lock:
            return len(self._store) + len(self._pinned)


_cache = _SimpleCache()


# ─── Memory release at a request boundary ──────────────────────────────
# Phase 1 (2026-11-23): the glibc malloc_trim ctypes probe was removed with
# the 500 MB peak-RSS target. With 2 GB headroom, releasing the pinned
# graphs + gc.collect() at the request boundary is sufficient hygiene.


def release_memory() -> Dict[str, Any]:
    """Release a finished report's oversized scratch and hand the heap back.

    Called by the tool wrapper once the report string has been built. Only
    the pin region is dropped: those stitched graphs are dead once the
    statement frames exist, and the frames themselves are byte-budgeted,
    small (a whole report measured ~10 MB of them) and worth keeping warm in
    a long-lived process. Clearing the store as well made every later call
    pay a fresh unpickle of data the disk mirror had one read away.

    Also emits the fetch accounting for the request — calls, retries, wall
    seconds and local token-bucket waits per phase — which is what replaces
    guesswork about where a 6-10 minute run actually spent its time.

    Never raises: a report that has been produced is not worth failing over
    housekeeping.
    """
    try:
        pinned = _cache.evict_pinned()
        stats = _cache.stats()
        fetches = fetch_stats(reset=True)
        gc.collect()

        if fetches:
            ranked = sorted(fetches.items(),
                            key=lambda kv: kv[1].get("seconds", 0.0),
                            reverse=True)
            logger.info("Stmt_Analysis fetch accounting (top phases):")
            for phase, row in ranked[:8]:
                logger.info(
                    "  %-28s calls=%-5d attempts=%-5d retries=%-4d "
                    "seconds=%6.1f bucket_wait=%5.1f",
                    phase[:28], int(row.get("calls", 0)),
                    int(row.get("attempts", 0)), int(row.get("retries", 0)),
                    row.get("seconds", 0.0), row.get("waited", 0.0))
        logger.info(
            "Stmt_Analysis released %d pinned graph(s); cache now %d entries "
            "(cap %d)",
            pinned, stats["entries"], stats["max_entries"])

        return {"pinned_released": pinned, "cache": stats, "fetches": fetches}
    except Exception as exc:                       # pragma: no cover
        logger.debug("release_memory failed (ignored): %s", exc)
        return {"pinned_released": -1}


def _release_peer_graph() -> None:
    """Drop completed peers' stitched graphs between fetch batches.

    This is a *mid-request* boundary, unlike :func:`release_memory`: the
    derived frames (statement frames, metrics series — what the report
    reads) stay warm, while the pinned graphs are evicted. Safe only when no
    worker is still stitching a graph: the caller invokes it after each
    serialized peer, and with N workers only after the last item of an
    N-peer batch has been consumed (``compare_peers`` aligns batch_size with
    ``_PEER_WORKERS``).

    Deliberately best-effort: memory housekeeping must never fail an
    analysis whose data is already in hand.
    """
    try:
        _cache.evict_pinned()
        gc.collect()
    except Exception as exc:                       # pragma: no cover
        logger.debug("peer working-set release failed (ignored): %s", exc)


def _cache_key(instance: "StockFinancialAnalyzer", method: str, *args,
               namespace: str = "derived", **kwargs) -> str:
    """Build a cache key from namespace, analyzer identity, window and args.

    Includes _quarterly and _periods so two analyzers configured
    differently for the same ticker never share a cache entry (the
    previous hand-rolled keys included these for fetch-bound methods;
    this key is a superset of every previous key). The leading namespace
    selects the raw/derived disk prefix in ``_SimpleCache._path``.
    """
    parts = [namespace, instance._identifier, str(instance._quarterly),
             str(instance._periods), method]
    parts.extend(str(a) for a in args)
    for k in sorted(kwargs):
        parts.append(f"{k}={kwargs[k]}")
    return "|".join(parts)


def cached_method(ttl: Optional[float] = None, copy_on_hit: bool = False,
                  cache_when=None, negative_ttl: Optional[float] = None,
                  persist: bool = True, pin: bool = False,
                  namespace: str = "derived"):
    """Cache an instance method in the module-level TTL cache.

    ``ttl`` defaults to ``SFA_CACHE_TTL`` (3600 s); successful results are
    also mirrored to disk for ``SFA_DISK_CACHE_TTL`` (24 h) so a restart
    does not re-fetch data that changes at most once per filing cycle.

    ``copy_on_hit`` returns a defensive copy of cached DataFrames
    (statement/insider/13F callers mutate returned frames). ``cache_when``
    gates what counts as a success (``bool`` for the metrics series).

    ``negative_ttl`` (2026-11-10) caches *falsy* results — a failed XBRLS
    stitch, an empty metric series, a missing report table — for a short
    window. Previously only truthy results were stored, so one failure was
    re-attempted by every consumer (verified: a failed 10-Q stitch retried
    once per income statement / balance sheet / cash flow).

    ``persist=False`` keeps a *successful* result in memory only. Used for
    values that are an intermediate of some other cached computation rather
    than a result (the stitched XBRLS graph, the edgartools Financials
    object): every consumer of those already caches its own derived output,
    so retaining the source as well buys no latency and costs hundreds of MB.

    ``pin=True`` (Phase 1) exempts the entry from LRU eviction until the
    request boundary releases it (``evict_pinned``). Set on the heavy
    intermediates so a report's several consumers share ONE stitch instead
    of re-stitching after an LRU eviction. Negative results are never pinned.

    ``namespace`` (E1, 2026-11-24): ``"raw"`` for filing-derived statement
    frames, ``"derived"`` (default) for everything computed from them. The
    two namespaces have independent schema versions and separate disk file
    prefixes, so a derivation change can invalidate the derived cache
    without forcing the statement frames to re-fetch/re-normalize.
    """
    _when = cache_when if cache_when is not None else (lambda r: r is not None)

    def decorator(fn):
        @functools.wraps(fn)
        def wrapper(self, *args, **kwargs):
            key = _cache_key(self, fn.__name__, *args,
                             namespace=namespace, **kwargs)
            cached = _cache.get(key)
            if cached is not _MISS:
                return cached.copy() if copy_on_hit and hasattr(cached, "copy") else cached
            result = fn(self, *args, **kwargs)
            if _when(result):
                _cache.set(key, result, ttl=ttl, persist=persist, pin=pin)
            elif negative_ttl is not None:
                _cache.set(key, result, ttl=negative_ttl, persist=False)
            return result
        return wrapper
    return decorator


# ═══════════════════════════════════════════════════════════════════════
# Helper Functions
# ═══════════════════════════════════════════════════════════════════════

def _safe_get(obj: Any, attr: str, default: Any = None) -> Any:
    """Safely get an attribute from an object, returning default on failure."""
    try:
        val = getattr(obj, attr, default)
        return val if val is not None else default
    except Exception:
        return default


def _safe_call(obj: Any, method: str, *args, default: Any = None, **kwargs) -> Any:
    """Safely call a method on an object, returning default on failure."""
    try:
        fn = getattr(obj, method, None)
        if fn is None:
            return default
        result = fn(*args, **kwargs) if callable(fn) else fn
        return result if result is not None else default
    except Exception:
        return default


def _statement_to_df(statement: Any, include_dimensions: bool = True) -> pd.DataFrame:
    """Convert an edgartools statement object to a DataFrame."""
    if statement is None:
        return pd.DataFrame()

    # Try to_dataframe() method
    try:
        df = statement.to_dataframe(include_dimensions=include_dimensions)
        if df is not None and not df.empty:
            return df
    except Exception:
        pass

    # Try to_dataframe() without include_dimensions
    try:
        df = statement.to_dataframe()
        if df is not None and not df.empty:
            return df
    except Exception:
        pass

    # Try get_dataframe()
    try:
        df = statement.get_dataframe()
        if df is not None and not df.empty:
            return df
    except Exception:
        pass

    return pd.DataFrame()


def _yoy_change(current: Optional[float], previous: Optional[float]) -> Optional[float]:
    """Calculate year-over-year percentage change.
    abs()-denominator convention: sign-correct for negative prior values."""
    if current is None or previous is None or previous == 0:
        return None
    return ((current - previous) / abs(previous)) * 100


def _fmt_amt(v: Optional[float]) -> str:
    """Compact currency for alert messages (B/M/K tiers, negatives signed).

    2026-10-30: alerts that describe level changes (e.g. 'net loss widened
    from -$512M to -$2,915M') need amounts, not percentages on negative
    bases."""
    if v is None:
        return "N/A"
    sign = "-" if v < 0 else ""
    av = abs(v)
    if av >= 1e9:
        return f"{sign}${av/1e9:.2f}B"
    if av >= 1e6:
        return f"{sign}${av/1e6:.1f}M"
    if av >= 1e3:
        return f"{sign}${av/1e3:.0f}K"
    return f"{sign}${av:,.0f}"


def _cagr(start: Optional[float], end: Optional[float], periods: int) -> Optional[float]:
    """Calculate compound annual growth rate."""
    if start is None or end is None or start <= 0 or periods <= 0:
        return None
    ratio = end / start
    if ratio < 0:
        # CAGR is undefined when the series flips sign (negative end
        # value); a negative base with a fractional exponent also yields
        # a complex number, which crashed round() in get_growth_metrics.
        return None
    return ((ratio ** (1 / periods)) - 1) * 100


def _as_date(x: Any) -> date:
    """Coerce a period_end (date or ISO string) to datetime.date."""
    if isinstance(x, datetime):
        return x.date()
    if isinstance(x, date):
        return x
    return date.fromisoformat(str(x)[:10])


# ─── 13F quarter-panel helpers (Phase 1, 2026-11-22) ───────────────────

def _quarter_end_on_or_before(d: date) -> date:
    """Last calendar quarter-end on or before ``d``."""
    q_start_month = 3 * ((d.month - 1) // 3) + 1
    return date(d.year, q_start_month, 1) - timedelta(days=1)


def _13f_target_quarters(n: int, now: Optional[datetime] = None) -> List[date]:
    """Latest ``n`` calendar quarter-ends whose 45-day filing deadline has
    passed, newest first.

    A quarter whose deadline has NOT passed is skipped entirely: only a
    handful of early filers exist, and searching it would spend the hit
    budget on a census that cannot be complete. A quarter whose deadline
    passed but whose indexing buffer has not (see fin_signals.
    reliable_13f_periods) IS searched — it is provisional, and the signal
    layer refuses to anchor on it.
    """
    today = (now or datetime.now()).date()
    end = _quarter_end_on_or_before(today)
    out: List[date] = []
    # +2 slack: the just-completed quarter may be pre-deadline and skipped.
    for _ in range(max(1, n) + 2):
        if len(out) >= n:
            break
        if end + timedelta(days=THIRTEEN_F_MIN_LAG_DAYS) <= today:
            out.append(end)
        end = _quarter_end_on_or_before(end - timedelta(days=1))
    return out


# Issuer-name normalization for 13F matching (Phase 1 step 2). Managers
# write the same issuer many ways: "APPLE INC" vs EDGAR's "Apple Inc.",
# "ALIBABA GROUP HLDG LTD" vs "Alibaba Group Holding Limited". The old
# exact-substring fallback dropped every punctuation/abbreviation variant.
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
# Tokens a manager may append to the issuer name without it being a
# DIFFERENT security/issuer: share-class labels and ADR markers. Anything
# else extra (e.g. "HOSPITALITY", "REIT") fails the match — "Apple" must
# not match "Apple Hospitality REIT".
_ISSUER_NOISE_TOKENS = frozenset({
    "com", "common", "stock", "shares", "share", "cl", "class",
    "a", "b", "c", "new", "the", "and", "of", "adr", "ads", "sponsored",
    "unsponsored", "ordinary", "ord", "shs",
})


def _issuer_tokens(name: Any) -> List[str]:
    """Casefold, drop punctuation, expand common abbreviations, strip
    trailing legal-form suffixes. 'Apple Inc.' -> ['apple'];
    'ALIBABA GROUP HLDG LTD' -> ['alibaba', 'group', 'holding']."""
    s = str(name or "").lower().replace("&", " and ")
    s = re.sub(r"[^a-z0-9 ]+", " ", s)
    toks = [_ISSUER_ABBREV.get(t, t) for t in s.split() if t]
    while toks and toks[-1] in _ISSUER_LEGAL_SUFFIXES:
        toks.pop()
    return toks


def _release_13f_parse_working_set() -> None:
    """Return the 13F parse churn to the OS between quarters (RAM
    guardrail, 2026-11-22).

    edgartools resolves accessions through EFTS (~2 KB), but a transient
    EFTS outage falls back to the FULL quarterly filing index, memoized
    in ``edgar._filings._get_cached_filings`` (lru_cache, up to 8 quarters
    of ~40 MB+ parsed index each). One such fallback was measured live
    adding ~180 MB to the 13F path's RSS. Clear that memo after the fetch
    that triggered it (pure memoization — a later fallback reloads) and
    collect parsed-XML reference cycles.
    """
    try:
        from edgar._filings import _get_cached_filings
        _get_cached_filings.cache_clear()
    except Exception:
        pass
    gc.collect()


def _issuer_name_matches(company_tokens: List[str], issuer_raw: Any) -> bool:
    """Token-set match: every core company token must appear in the
    issuer name, and any EXTRA issuer token must be a known noise word
    (share class / ADR marker). Conservative both ways: abbreviation- and
    punctuation-tolerant, but 'Apple' never matches 'Apple Hospitality
    REIT' and 'First Bank' never matches 'First Bank of Springfield'."""
    if not company_tokens:
        return False
    it = _issuer_tokens(issuer_raw)
    if not it:
        return False
    cs, iset = set(company_tokens), set(it)
    if not cs <= iset:
        return False
    # Legal-form words are allowed extras too: "Apple Inc. - Common Stock"
    # keeps "inc" mid-string (only TRAILING suffixes are stripped), and it
    # is still the same issuer.
    return (iset - cs) <= (_ISSUER_NOISE_TOKENS | _ISSUER_LEGAL_SUFFIXES)


# ─── Fetch accounting (log-only; nothing here can change a value) ─────
# The 6-10 minute question cannot be answered from code reading alone: the
# loops below are paced by TWO independent limiters — this module's token
# bucket (only for the requests it issues itself, i.e. the R-file fetches) and
# edgartools' own throttled client (for get_filings(), Filing.obj() and
# XBRL.from_filing(), which is most of the traffic) — and edgartools may
# also answer from its hishel file cache, in which case a call costs no
# network at all. So: measure calls, attempts, wall time, retry sleeps and
# local bucket waits per phase, and let the numbers say where the minutes are.
_fetch_phase = threading.local()
_fetch_totals: Dict[str, Dict[str, float]] = {}
_fetch_lock = threading.Lock()


@contextlib.contextmanager
def fetch_phase(name: str):
    """Label every fetch (and every local token wait) made inside this block.

    Nesting restores the outer label, so a peer snapshot reports as
    ``peer:xbrls_stitch`` rather than losing its identity to whichever
    innermost phase happened to be open.
    """
    prev = getattr(_fetch_phase, "name", None)
    _fetch_phase.name = name if prev is None else f"{prev}/{name}"
    try:
        yield
    finally:
        _fetch_phase.name = prev


def in_phase(name: str) -> Callable[[Callable], Callable]:
    """Decorator form of ``fetch_phase`` for work that runs in a pool thread.

    The per-filing loops (`_process_filing`, `_fetch_one`) and `_peer_snapshot`
    execute inside ``_parallel_ordered``'s pool, where the submitting thread's
    phase label does not follow them. Wrapping the body keeps every fetch they
    make attributable without re-indenting a hundred-line function.
    """
    def deco(fn: Callable) -> Callable:
        @functools.wraps(fn)
        def wrapper(*a, **kw):
            with fetch_phase(name):
                return fn(*a, **kw)
        return wrapper
    return deco


def _fetch_record(bucket: str, attempts: int, seconds: float, waited: float,
                  phase: Optional[str] = None) -> None:
    # ``phase`` overrides the thread-local label for counters recorded
    # OUTSIDE the decorated per-filing work (e.g. the 13F matching loop,
    # which runs in the consuming thread, not in _fetch_one's phase).
    key = phase or getattr(_fetch_phase, "name", None) or "unlabelled"
    with _fetch_lock:
        row = _fetch_totals.setdefault(
            key, {"calls": 0, "attempts": 0, "seconds": 0.0,
                  "retries": 0, "waited": 0.0})
        row[bucket] = row.get(bucket, 0) + 1
        row["attempts"] += attempts
        row["seconds"] += seconds
        row["waited"] += waited
        if bucket == "calls":
            row["retries"] += max(0, attempts - 1)


def fetch_stats(reset: bool = True) -> Dict[str, Dict[str, float]]:
    """Snapshot the per-phase fetch counters since the last report."""
    with _fetch_lock:
        snap = {k: dict(v) for k, v in _fetch_totals.items()}
        if reset:
            _fetch_totals.clear()
    return snap


def _retry(fn, retries: int = 3, delay: float = 1.0, backoff: float = 2.0):
    """Retry a function with exponential backoff for rate limiting.

    Timing here is observation only: same attempts, same sleeps, same
    exceptions in the same order. One accounting row is written per CALL (not
    per attempt), so ``retries`` means "attempts beyond the first" — summing
    per attempt counted the same call three times.
    """
    secs = 0.0
    waited = 0.0
    for attempt in range(retries):
        _t0 = time.monotonic()
        try:
            result = fn()
        except Exception as e:
            secs += time.monotonic() - _t0
            if attempt == retries - 1:
                _fetch_record("failures", attempt + 1, secs, waited)
                raise
            wait = delay * (backoff ** attempt)
            waited += wait
            logger.debug("Retry %d/%d after %.1fs: %s", attempt + 1, retries, wait, e)
            time.sleep(wait)
        else:
            secs += time.monotonic() - _t0
            _fetch_record("calls", attempt + 1, secs, waited)
            return result
    return None


def _company_filings(company: Any, form: str, *, min_count: int = 1,
                     amendments: bool = True) -> Any:
    """Filings for *form*, avoiding a full historical submission load.

    edgartools' ``get_filings`` defaults to ``trigger_full_load=True``: on the
    first call it fetches every older submissions page. The submissions JSON
    loaded by ``Company(...)`` already carries the most-recent filings, which
    is all this module ever reads (latest N annual/quarterly reports, the
    newest <=200 Form 4s, the latest filing for a single fact).

    The recent block is a newest-first PREFIX of the fully loaded list, so a
    count of at least *min_count* guarantees that ``latest(min_count)`` /
    ``[:min_count]`` / ``[0]`` select exactly the same filings as before.
    When the recent block is shorter, fall back to the full load — that is
    the only case where the old behaviour could have had more to offer.
    Output is therefore unchanged; only the unnecessary pagination disappears.
    """
    try:
        recent = company.get_filings(
            form=form, amendments=amendments, trigger_full_load=False)
    except TypeError:
        # Defensive: an edgartools build (or a test double) whose
        # get_filings does not accept trigger_full_load. Preserve the old
        # full-load behaviour for that call.
        try:
            return company.get_filings(form=form, amendments=amendments)
        except TypeError:
            return company.get_filings(form=form)
    if recent is not None and len(recent) >= max(1, int(min_count)):
        return recent
    return company.get_filings(
        form=form, amendments=amendments, trigger_full_load=True)


def _get_xbrl_for_filing(filing: Any) -> Any:
    """Return the parsed XBRL for *filing*, shared across consumers.

    ``Filing.obj().financials.xb`` and ``Financials.extract(filing).xb`` are
    both ``XBRL.from_filing(filing)`` (edgar/financials.py:149), but every
    ``Filing.obj()`` call constructs a fresh TenK/TenQ and re-parses the same
    instance document. This memoizes the parsed object by accession for the
    request, so the statement stitch, cover-page shares, convertible notes
    and dimensional segments share ONE parse.

    Pinned and memory-only: the object is released by ``evict_pinned()`` at
    the request boundary (or, for peers, at the peer-batch boundary). A
    filing with no XBRL is negative-cached briefly so the four consumers do
    not each retry the parse.
    """
    acc = str(getattr(filing, "accession_no", "") or "").strip()
    if not acc:
        # No stable identity: parse without caching rather than collide.
        return XBRL.from_filing(filing)
    key = f"xbrl_obj|{acc}"
    cached = _cache.get(key)
    if cached is not _MISS:
        return cached
    xbrl = XBRL.from_filing(filing)
    if xbrl is None:
        _cache.set(key, None, ttl=_NEGATIVE_CACHE_TTL, persist=False)
    else:
        _cache.set(key, xbrl, persist=False, pin=True)
    return xbrl


# ═══════════════════════════════════════════════════════════════════════
# SEC fetch infrastructure (2026-11-10): pacing, warm connections,
# bounded parallelism
# ═══════════════════════════════════════════════════════════════════════
#
# The Form 4 and 13F loops are latency-bound: each filing is an independent
# download, so a serial loop spends almost all of its time waiting on the
# wire. They now run through a bounded thread pool, keeping aggregate traffic
# under the SEC fair-access limit (10 req/s per User-Agent).
#
# Pacing is SINGLE-LIMITER (2026-11-24): ``get_filings()``, ``Filing.obj()``,
# ``search_filings()`` and ``XBRL.from_filing()`` are issued by edgartools
# through its own throttled, caching client (EDGAR_RATE_LIMIT_PER_SEC,
# default 9). This module's token bucket therefore paces only the requests it
# issues itself — the R-file GETs through ``_sec_session()`` below. The old
# ``acquire(2)``/``acquire(3)`` calls in front of edgartools work were local
# sleeps charged against requests this bucket does not send, and they capped
# Form 4 at ~4 filings/s and 13F at ~2.7 filings/s. They are removed; the
# bucket rate is aligned with edgartools' default for the R-file path.
#
#   SFA_FETCH_WORKERS=1  restores strictly serial fetching
#   SEC_MAX_RPS=5        slows the token bucket down

class _RateLimiter:
    """Process-wide token bucket shared by every SEC request we initiate."""

    def __init__(self, rate_per_sec: float):
        self._rate = max(rate_per_sec, 0.1)
        self._tokens = 1.0
        self._last = time.monotonic()
        self._lock = threading.Lock()

    def acquire(self, tokens: float = 1.0) -> None:
        # Identical pacing to before; the only addition is the accounting at
        # the end, so a report can be told apart from a bucket wait.
        _t0 = time.monotonic()
        _slept = 0.0
        while True:
            with self._lock:
                now = time.monotonic()
                self._tokens = min(
                    self._rate, self._tokens + (now - self._last) * self._rate)
                self._last = now
                if self._tokens >= tokens:
                    self._tokens -= tokens
                    break
                wait = (tokens - self._tokens) / self._rate
            nap = min(max(wait, 0.01), 1.0)
            time.sleep(nap)
            _slept += nap
        _fetch_record("bucket_waits", 0, time.monotonic() - _t0, _slept)


_rate_limiter = _RateLimiter(_SEC_MAX_RPS)

_http_local = threading.local()


def _sec_session():
    """Per-thread ``requests.Session`` (keep-alive; one TLS setup per thread)."""
    import requests as _requests
    sess = getattr(_http_local, "session", None)
    if sess is None:
        sess = _requests.Session()
        _http_local.session = sess
    return sess


def _parallel_ordered(fn: Callable[[Any], Any], items: Iterable[Any],
                      workers: Optional[int] = None,
                      batch_size: int = 32) -> Iterable[Any]:
    """Map ``fn`` over ``items`` in a bounded pool, yielding in input order.

    ``fn`` must swallow its own per-item errors (returning None) so one
    bad filing cannot abort the batch. Batching bounds how many parsed
    objects are held in memory at once. Serial when workers <= 1.
    """
    items = list(items)
    workers = _FETCH_WORKERS if workers is None else max(1, workers)
    if workers <= 1 or len(items) <= 1:
        for item in items:
            yield fn(item)
        return
    for start in range(0, len(items), batch_size):
        chunk = items[start:start + batch_size]
        with ThreadPoolExecutor(max_workers=min(workers, len(chunk))) as pool:
            futures = [pool.submit(fn, item) for item in chunk]
            for fut in futures:
                yield fut.result()


# ═════════════════════════════════════════════════════════════════════
# Ratio Benchmarks (industry rules of thumb)
# ═════════════════════════════════════════════════════════════════════

# direction: "higher" = higher is better, "lower" = lower is better.
# Margin / return benchmarks are in percent (e.g. 15 = 15%).
RATIO_BENCHMARKS = {
    "current ratio":         (2.0,  "higher"),
    "quick ratio":           (1.0,  "higher"),
    "cash ratio":            (0.5,  "higher"),
    "debt to equity":        (1.0,  "lower"),
    "debt to assets":        (0.5,  "lower"),
    "return on equity":      (15.0, "higher"),
    "return on assets":       (5.0,  "higher"),
    "gross margin":          (40.0, "higher"),
    "operating margin":      (15.0, "higher"),
    "net profit margin":     (10.0, "higher"),
    "asset turnover":        (1.0,  "higher"),
    "inventory turnover":    (6.0,  "higher"),
    "receivables turnover":  (10.0, "higher"),
    "interest coverage":     (3.0,  "higher"),
    "price to earnings":     (25.0, "lower"),
    "price to book":         (3.0,  "lower"),
    "price to sales":        (3.0,  "lower"),
    "dividend payout ratio": (50.0, "lower"),
    "free cash flow margin": (10.0, "higher"),
}

# Shorthand aliases so names like "ROE", "P/E" or "Payout Ratio" still match.
_RATIO_ALIASES = {
    "roe": "return on equity",
    "roa": "return on assets",
    "pe": "price to earnings",
    "peratio": "price to earnings",
    "pb": "price to book",
    "pbratio": "price to book",
    "ps": "price to sales",
    "psratio": "price to sales",
    "de": "debt to equity",
    "deratio": "debt to equity",
    "payoutratio": "dividend payout ratio",
    "fcfmargin": "free cash flow margin",
    "cashmargin": "free cash flow margin",
}

# Direction map for peer-relative percentile benchmarks.
# "higher" = higher is better, "lower" = lower is better,
# "neutral" = context-dependent (e.g. current ratio for negative-working-capital
# models, DPO, CCC) — percentile is reported without a traffic-light judgment.
_RATIO_DIRECTIONS = {
    # Profitability — higher is better
    "grossmargin": "higher",
    "operatingmargin": "higher",
    "netmargin": "higher",
    "ebitdamargin": "higher",
    "roareturnonassets": "higher",
    "roereturnonequity": "higher",
    "roicgross": "higher",
    "roicnet": "higher",
    # Liquidity — context-dependent (neutral)
    # A low current ratio with a negative CCC (Apple, Amazon) is a structural
    # feature, not a warning.  Peer percentile is shown without a green/red label.
    "currentratio": "neutral",
    "quickratio": "neutral",
    "cashratio": "neutral",
    # Solvency — lower is better (except interest coverage: higher)
    "liabilitiestoassets": "lower",
    "debttoassets": "lower",
    "debttoequity": "lower",
    "netdebttoebitda": "lower",
    "interestcoverage": "higher",
    # Efficiency — neutral (varies by business model)
    "assetturnover": "neutral",
    "equitymultiplier": "lower",
    # Cash flow — higher is better
    "fcfmargin": "higher",
    "operatingcftonetincome": "higher",
    "capextorevenue": "neutral",
    # Working-capital efficiency (days)
    "dsodays": "lower",        # lower = faster collection
    "diodays": "lower",         # lower = faster inventory turn
    "dpodays": "neutral",       # higher = longer supplier terms, but model-dependent
    "cashconversioncycledays": "neutral",  # negative CCC is a feature for some models
}


def _norm_ratio_name(s: Any) -> str:
    """Lowercase and keep letters only (drops digits, %, punctuation).
    Dropping digits matters: 'Gross Margin 2023' / 'ROE %' still match."""
    return re.sub(r"[^a-z]", "", str(s).lower())


def _find_ratio_benchmark(name: Any) -> Tuple[Optional[str], Optional[float], Optional[str]]:
    """Match a ratio name to a benchmark (fuzzy: ignores case/punct/digits,
    resolves aliases). Returns (benchmark_name, limit, direction)."""
    key = _norm_ratio_name(name)
    key = _RATIO_ALIASES.get(key, key)
    for bname, (limit, direction) in RATIO_BENCHMARKS.items():
        nb = _norm_ratio_name(bname)
        if nb == key or nb in key or key in nb:
            return bname, limit, direction
    return None, None, None

def _benchmark_status(value: Any, limit: float, direction: str) -> str:
    """Compare an already-scaled value against its benchmark; readable status."""
    if value is None or (isinstance(value, float) and np.isnan(value)):
        return "No data"
    if direction == "higher":
        if value >= limit * 1.25:
            return "🟢 Strong (well above benchmark)"
        if value >= limit:
            return "🟢 Meets benchmark"
        if value >= limit * 0.5:
            return "🟡 Slightly below benchmark"
        return "🔴 Well below benchmark"
    else:  # lower is better
        if value <= limit * 0.75:
            return "🟢 Strong (well below limit)"
        if value <= limit:
            return "🟢 Within benchmark"
        if value <= limit * 1.5:
            return "🟡 Slightly above benchmark"
        return "🔴 Well above benchmark"


# ═════════════════════════════════════════════════════════════════════
# Main Class
# ═════════════════════════════════════════════════════════════════════

# Phase 2: extracted method groups (mixins). Imported here, AFTER the
# module-level helpers above are defined, so the mixin modules can pull
# those helpers from this partially-loaded module without a cycle.
from .fin_institutional import InstitutionalMixin  # noqa: E402
from .fin_notes import NotesMixin  # noqa: E402
from .fin_insider import InsiderMixin  # noqa: E402
from .fin_alerts import AlertsMixin  # noqa: E402

class StockFinancialAnalyzer(InstitutionalMixin, AlertsMixin, InsiderMixin, NotesMixin):
    """
    Comprehensive financial analyzer for US publicly traded stocks.

    Parameters
    ----------
    ticker_or_cik : str
        Stock ticker symbol (e.g., "AAPL") or CIK number (e.g., "320193").
    periods : int
        Number of reporting periods to retrieve (default 5).
    quarterly : bool
        If True, use quarterly financials instead of annual (default False).

    Examples
    --------
    >>> analyzer = StockFinancialAnalyzer("AAPL", periods=5)
    >>> info = analyzer.get_company_info()
    >>> report = analyzer.to_llm_text(peers=["MSFT", "NVDA"])
    """

    def __init__(self, ticker_or_cik: str, periods: int = 5, quarterly: bool = False,
                 *, _company: Optional[Company] = None):
        """Create an analyzer.

        ``_company`` is a private reuse hook: callers that already hold the
        ``Company`` object for this identifier (the quarterly companion built
        from an annual analyzer) can pass it so the constructor does not pay
        a second submissions fetch. Omit it for normal construction.
        """
        self._identifier = str(ticker_or_cik).upper().strip()
        self._periods = periods
        self._quarterly = quarterly
        self._company: Optional[Company] = _company
        self._financials = None
        # Cached quarterly (10-Q) companion series (annual analyzers only)
        self._q_series: Optional[List[Any]] = None
        # 13F target CUSIPs (Phase 1 step 2, 2026-11-22). Seeded from
        # SFA_13F_CUSIP when provided (comma-separated, share classes
        # included); otherwise bootstrapped from the first successful
        # holdings match and grown with every matched class. A SET, not a
        # single value: one cached CUSIP used to match only one share
        # class and short-circuit the name fallback for the rest.
        self._cusips: set = {
            c.strip().upper()
            for c in os.environ.get("SFA_13F_CUSIP", "").split(",")
            if c.strip()
        }

        _ensure_identity()
        if self._company is None:
            self._load_company()

    # ─── Company Loading ──────────────────────────────────────────────

    def _load_company(self) -> None:
        """Load the Company object from edgartools."""
        def _do_load():
            if self._identifier.isdigit():
                return Company(cik=int(self._identifier))
            return Company(self._identifier)

        try:
            self._company = _retry(_do_load, retries=3)
            if self._company is None:
                raise ValueError(f"Could not load company: {self._identifier}")
        except Exception as e:
            raise ValueError(f"Failed to load company '{self._identifier}': {e}")

    @cached_method(negative_ttl=_NEGATIVE_CACHE_TTL, persist=False, pin=True)
    def _get_financials(self):
        """Get annual or quarterly financials, cached in memory only.

        The edgartools ``Financials`` object is an intermediate: its sole
        consumer is ``_get_statement``'s fallback branch, which caches the
        frame it produces. Retaining the source as well would pin a whole
        filing tree for a value nobody asks for twice.
        """
        with fetch_phase("financials"):
            try:
                if self._quarterly:
                    fin = _retry(lambda: self._company.get_quarterly_financials())
                else:
                    fin = _retry(lambda: self._company.get_financials())
                return fin
            except Exception as e:
                logger.warning("Could not retrieve financials: %s", e)
                return None

    @cached_method(negative_ttl=_NEGATIVE_CACHE_TTL, persist=False, pin=True)
    def _get_xbrls(self):
        """Get stitched XBRLS from multiple filings, cached in memory only.

        The stitched graph is the single largest object this engine ever
        holds: measured 2026-11-16, the biggest on-disk cache entries were
        XBRLS at 90.4 MB pickled and +240.7 MB live, and twelve entries
        exceeded 3 MB — every one of them XBRLS: 99.4% of this cache's bytes
        for 7% of its entries. It has exactly two consumers,
        ``reporting_currency`` (which caches the currency string it derives)
        and ``_get_statement`` (which caches the statement frames it derives),
        so a repeat report for the same symbol never reaches this method at
        all — every key that would need it is already served from its own
        persisted entry. Within one report the copy IS reused: an oversized
        value goes to the pin region rather than the LRU store, so the three
        statement views and the currency probe share a single stitch. While
        it lived in the store, inserting the first derived frame evicted it
        and every later consumer re-stitched the same filings — measured 3
        stitches per company where 1 was always enough. What is dropped is
        the 24 h disk mirror, which was the only thing that could accumulate
        nine of these across symbols in one warm process, and any retention
        past the end of the request.
        """
        with fetch_phase("xbrls_stitch"):
            try:
                form = "10-Q" if self._quarterly else "10-K"
                filings = _company_filings(
                    self._company, form, min_count=self._periods)
                if not self._quarterly and (filings is None or len(filings) == 0):
                    # Foreign private issuer (e.g. NVO): the annual report is a
                    # 20-F (IFRS) or 40-F (MJDS), not a 10-K. Stitching those
                    # filings restores multi-period coverage; previously an
                    # empty 10-K filing set reached filings.latest() and raised
                    # "'NoneType' object is not iterable".
                    for alt_form in ("20-F", "40-F"):
                        alt = _company_filings(
                            self._company, alt_form, min_count=self._periods)
                        if alt is not None and len(alt) > 0:
                            filings, form = alt, alt_form
                            break
                if filings is None or len(filings) == 0:
                    raise ValueError(
                        f"no {'10-Q' if self._quarterly else '10-K/20-F/40-F'} "
                        "filings available for stitching")
                latest = filings.latest(self._periods)
                # D5: build the per-filing XBRL objects in a small pool
                # instead of XBRLS.from_filings' serial loop. The amendment
                # filter, newest-first ordering and None-skip reproduce
                # xbrl/stitching/xbrls.py:66-99 exactly, so from_xbrl_objects
                # receives the same list in the same order.
                if hasattr(latest, "filter"):
                    filtered = latest.filter(amendments=False)
                else:
                    filtered = [
                        f for f in latest
                        if not (getattr(f, "form", "") or "").endswith("/A")
                    ]
                sorted_filings = sorted(
                    filtered, key=lambda f: f.filing_date, reverse=True)

                @in_phase("xbrls_stitch")
                def _build_one(filing):
                    try:
                        return _get_xbrl_for_filing(filing)
                    except Exception as exc:
                        logger.warning(
                            "XBRLS build failed for %s: %s",
                            getattr(filing, "accession_no", filing), exc)
                        return None

                xbrl_list = [
                    x for x in _parallel_ordered(
                        _build_one, sorted_filings,
                        workers=_XBRL_WORKERS,
                        batch_size=max(1, len(sorted_filings)))
                    if x is not None]
                xbrls = XBRLS.from_xbrl_objects(xbrl_list)
                return xbrls
            except Exception as e:
                logger.warning("Could not stitch XBRLS: %s", e)
                return None

    @property
    @cached_method()
    def reporting_currency(self) -> str:
        """Dominant iso4217 currency of the stitched XBRLS.

        Foreign private issuers file 20-F in their home currency (NVO
        reports in DKK; all statement values are DKK, not USD). Detected
        from the XBRL unit registry: the currency of the per-share unit
        (the EPS denominator) is the reporting currency; USD filers return
        "USD" and nothing downstream changes for them.
        """
        ccy = "USD"
        try:
            xbrls = self._get_xbrls()
            if xbrls is not None:
                per_share, monetary = set(), set()
                for xb in (getattr(xbrls, "xbrl_list", None) or []):
                    for u in (getattr(xb, "units", None) or {}).values():
                        if not isinstance(u, dict):
                            continue
                        if u.get("type") == "simple":
                            m = u.get("measure")
                            if isinstance(m, str) and m.startswith("iso4217:"):
                                monetary.add(m.split(":", 1)[1])
                        elif u.get("type") == "divide":
                            den = u.get("denominator") or []
                            if den and any(str(d).endswith("shares") for d in den):
                                for n in (u.get("numerator") or []):
                                    if isinstance(n, str) and n.startswith("iso4217:"):
                                        per_share.add(n.split(":", 1)[1])
                if len(per_share) == 1:
                    ccy = per_share.pop()
                else:
                    both = per_share & monetary
                    if len(both) == 1:
                        ccy = both.pop()
        except Exception as e:
            logger.debug("reporting-currency detection failed: %s", e)
        return ccy

    @property
    @cached_method()
    def is_foreign_private_issuer(self) -> bool:
        """True when the annual report is a 20-F/40-F, not a 10-K.

        Foreign private issuers (NVO, DOYU, ...) report under IFRS/MJDS;
        their SEC Form 4 and 13F coverage captures only US-listed (often
        ADR) holders, so governance-flow sections render a structural-
        coverage caveat instead of being read as representative signals.
        Mirrors the form-fallback logic in _get_xbrls (annual only —
        quarterly 10-Qs are filed by everyone).
        """
        if self._quarterly or getattr(self, "_company", None) is None:
            return False
        try:
            filings = _company_filings(self._company, "10-K", min_count=1)
            if filings is not None and len(filings) > 0:
                return False
        except Exception as e:
            logger.debug("10-K filing lookup failed: %s", e)
        for alt_form in ("20-F", "40-F"):
            try:
                alt = _company_filings(self._company, alt_form, min_count=1)
            except Exception as e:
                logger.debug("%s filing lookup failed: %s", alt_form, e)
                continue
            if alt is not None and len(alt) > 0:
                return True
        return False

    # ═══════════════════════════════════════════════════════════════════
    # Company Info
    # ═══════════════════════════════════════════════════════════════════

    @cached_method()
    def get_company_info(self) -> dict:
        """
        Return comprehensive company metadata.

        Returns
        -------
        dict with keys: name, cik, ticker, sic, sic_description, industry,
            exchanges, shares_outstanding, public_float, fiscal_year_end,
            description, website
        """

        info: Dict[str, Any] = {}
        c = self._company

        info["name"] = _safe_get(c, "name", "N/A")
        info["cik"] = _safe_get(c, "cik", "N/A")
        info["ticker"] = self._identifier

        # Try get_company_info() for detailed metadata
        try:
            company_info = c.get_company_info()
            if company_info:
                info["sic"] = _safe_get(company_info, "sic", "N/A")
                info["sic_description"] = _safe_get(company_info, "sic_description", "N/A")
                info["industry"] = _safe_get(company_info, "industry", "N/A")
                info["exchanges"] = _safe_get(company_info, "exchanges", [])
                info["shares_outstanding"] = _safe_get(company_info, "shares_outstanding", None)
                info["public_float"] = _safe_get(company_info, "public_float", None)
                info["fiscal_year_end"] = _safe_get(company_info, "fiscal_year_end", "N/A")
                info["description"] = _safe_get(company_info, "description", "N/A")
                info["website"] = _safe_get(company_info, "website", "N/A")
        except Exception:
            info["sic"] = _safe_get(c, "sic", "N/A")
            info["sic_description"] = "N/A"
            info["industry"] = "N/A"
            info["exchanges"] = _safe_get(c, "exchanges", [])
            info["shares_outstanding"] = None
            info["public_float"] = None
            info["fiscal_year_end"] = "N/A"
            info["description"] = "N/A"
            info["website"] = "N/A"

        # Try to get tickers from the company object
        try:
            tickers = _safe_get(c, "tickers", [])
            if tickers:
                info["ticker"] = tickers[0] if isinstance(tickers, list) else tickers
        except Exception:
            pass

        return info

    @cached_method()
    def sector_profile(self) -> Dict[str, Any]:
        """Sector profile from the EDGAR SIC code (review #5, 2026-10-31).

        Drives ratio masking (bank D/E, REIT net margin, utility leverage
        thresholds are sector-structural, not distress signals), the
        report's Sector Profile section, and the bank/REIT metric packs.
        Falls back to the 'none' profile (no suppression) when the SIC is
        unavailable or unclassifiable — never raises, never blocks a
        report. MLP detection uses the company-name suffix as fallback
        (partnerships have no SIC signature).
        """
        try:
            info = self.get_company_info()
            sic = info.get("sic")
            if isinstance(sic, str) and (not sic.strip() or sic == "N/A"):
                sic = None
            name = info.get("name")
            if not isinstance(name, str) or name in ("", "N/A"):
                name = ""
            return classify_sector(sic, name)
        except Exception:
            return SECTOR_PROFILES["none"]

    @property
    def sector_key(self) -> Optional[str]:
        """Stable identifier of the sector profile (None for generic issuers)."""
        return self.sector_profile().get("key")

    # ═══════════════════════════════════════════════════════════════════
    # Cover-Page Share Count (Issue 4 fix)
    # ═══════════════════════════════════════════════════════════════════

    @cached_method(cache_when=lambda r: r[0] is not None,
                   negative_ttl=_NEGATIVE_CACHE_TTL)
    def _cover_page_shares_cached(self) -> Tuple[Optional[int], str]:
        """(share count, provenance label) - cached (2026-11-10).

        The heavy part is the latest 10-Q/10-K XBRL parse. It now goes
        through ``_get_xbrl_for_filing``, which shares the parsed object
        with the statement stitch / convertible / segment consumers, so a
        report parses the same accession once. The public
        ``_get_cover_page_shares`` was previously called independently by
        the insider summary, the dilution section and the alerts builder, so
        a single report materialized the same filing three times.
        """
        source = "cover page (dei:EntityCommonStockSharesOutstanding)"
        for form in ("10-Q", "10-K"):
            try:
                filings = _company_filings(self._company, form, min_count=1)
                if not filings:
                    continue
                f = filings[0]
                xb = _get_xbrl_for_filing(f)
                if xb is None:
                    continue
                q = xb.query("EntityCommonStockSharesOutstanding")
                df = q.to_dataframe('concept', 'numeric_value')
                # Filter for the dei: concept (cover page), not us-gaap:
                dei_rows = df[df['concept'].astype(str).str.startswith('dei:')]
                if not dei_rows.empty:
                    vals = dei_rows['numeric_value'].dropna()
                    if not vals.empty:
                        return int(vals.iloc[0]), source
            except Exception:
                continue
        # Fix #2 (2026-10-29): foreign private issuers (20-F/40-F) never
        # reach the loop above, and most do NOT tag
        # dei:EntityCommonStockSharesOutstanding at all (NVO tags only
        # dei:EntityNumberOfEmployees — the dei companyconcept API 404s).
        # Their cover share count renders on the filing's cover R-file as
        # 'Entity Common Stock, Shares Outstanding' rows, one PER SHARE
        # CLASS (NVO: B shares 3,390,128,000 + A shares 1,074,872,000) —
        # sum the classes for the total. The R-file (tens of KB) is
        # fetched directly: filing.obj() on a 20-F-sized document OOMs
        # serverless compute.
        for form in ("20-F", "40-F"):
            try:
                filings = _company_filings(self._company, form, min_count=1)
                if not filings:
                    continue
                cover = self._fetch_filing_report("Cover")
                if cover is None or cover.empty:
                    continue
                lbl_col = cover.columns[0]
                total = 0
                found = False
                for _, row in cover.iterrows():
                    if str(row.get(lbl_col, "")).strip() == "Entity Common Stock, Shares Outstanding":
                        for c in cover.columns[1:]:
                            v = _to_float(row.get(c))
                            if v is not None and v > 0:
                                total += int(v)
                                found = True
                if found:
                    return total, (
                        f"{form} cover (Entity Common Stock, Shares "
                        f"Outstanding — all share classes, as of filing date)")
            except Exception:
                continue
        return None, source

    def _get_cover_page_shares(self) -> Optional[int]:
        """Extract the cover-page shares outstanding from the latest filing's
        XBRL data. Uses ``dei:EntityCommonStockSharesOutstanding``, which is
        the share count as of the filing date (typically more recent than
        the period-end balance-sheet date).

        Falls back to the 10-Q if a quarterly companion is available,
        otherwise uses the latest 10-K.

        Returns ``None`` if the concept is not found."""
        # Provenance for the renderer (fin_report reads this attribute;
        # default matches the 10-K/10-Q dei path so US filers render
        # byte-identically). Re-stamped on every call so the attribute is
        # present on whichever analyzer instance the caller holds.
        shares, source = self._cover_page_shares_cached()
        self.cover_page_shares_source = source
        return shares

    # ═══════════════════════════════════════════════════════════════════
    # Filing R-file extraction — ADR ratio, segments, debt maturity
    # (scope expansion, 2026-10-29)
    #
    # The stitched-statement pipeline reads face statements only; segment
    # and debt-maturity detail live in NOTE tables whose XBRL facts are
    # dimensional (NullReason.EXTRACTION_FAILED territory). The SEC's
    # rendered R-files (FilingSummary.xml → Rn.htm) are the practical
    # route: each note is a small HTML table (tens of KB) with dimensions
    # already resolved into rows, fetched straight from the filing
    # archive — no full-filing parse (which OOMs on 20-Fs).
    # ═══════════════════════════════════════════════════════════════════

    # Curated ADR fallback for covers whose ADS wording is not
    # machine-readable (extraction from the cover is the primary path).
    _ADR_RATIOS: Dict[str, int] = {
        "NVO": 1,
    }

    @staticmethod
    def _sec_headers() -> Dict[str, str]:
        who = os.environ.get("EDGAR_IDENTITY") or "stock-financial-analyzer"
        return {"User-Agent": who}

    @cached_method(negative_ttl=_NEGATIVE_CACHE_TTL)
    def _annual_filing_info(self) -> Optional[Dict[str, Any]]:
        """Lightweight handle on the latest ANNUAL filing (no .obj() —
        materializing a 20-F-sized filing OOMs serverless compute).
        Tries 10-K first (domestic filers), then 20-F/40-F (foreign
        private issuers)."""
        for form in ("10-K", "20-F", "40-F"):
            try:
                filings = _company_filings(self._company, form, min_count=1)
                if filings:
                    return {"form": form,
                            "accession": str(filings[0].accession_no).replace("-", ""),
                            "cik": int(self._company.cik)}
            except Exception:
                continue
        return None

    @cached_method(negative_ttl=_NEGATIVE_CACHE_TTL)
    def _filing_report_index(self) -> Optional[List[Tuple[str, str]]]:
        """(lower-cased ShortName, HtmlFileName) pairs for the latest annual
        filing, parsed ONCE per filing (2026-11-10).

        The note extractors (ADR, segments, debt maturities, dilution) try
        ~20 shortname patterns; previously every pattern re-downloaded and
        re-scanned the same FilingSummary.xml, then fetched its R-file.
        """
        info = self._annual_filing_info()
        if not info:
            return None
        try:
            base = (f"https://www.sec.gov/Archives/edgar/data/"
                    f"{info['cik']}/{info['accession']}")
            _rate_limiter.acquire(1)
            fs = _sec_session().get(f"{base}/FilingSummary.xml",
                                    headers=self._sec_headers(), timeout=60)
            fs.raise_for_status()
            index: List[Tuple[str, str]] = []
            for rep in re.findall(r"<Report\b.*?</Report>", fs.text, re.S):
                sn = re.search(r"<ShortName>(.*?)</ShortName>", rep, re.S)
                fn = re.search(r"<HtmlFileName>(.*?)</HtmlFileName>", rep, re.S)
                if sn and fn:
                    index.append((sn.group(1).lower(), fn.group(1).strip()))
            return index
        except Exception as e:
            logger.debug("FilingSummary index fetch failed: %s", e)
            return None

    @cached_method(negative_ttl=_NEGATIVE_CACHE_TTL)
    @in_phase("r_file")
    def _fetch_filing_report(self, shortname_pattern: str) -> Optional[pd.DataFrame]:
        """Fetch the FIRST rendered table of the R-file whose FilingSummary
        ShortName contains ``shortname_pattern`` (case-insensitive), from
        the latest annual filing's archive. Returns None when the filing
        has no matching report (e.g. single-segment issuers)."""
        index = self._filing_report_index()
        info = self._annual_filing_info()
        if not index or not info:
            return None
        try:
            import io as _io
            base = (f"https://www.sec.gov/Archives/edgar/data/"
                    f"{info['cik']}/{info['accession']}")
            pattern = shortname_pattern.lower()
            filename = next((fn for sn, fn in index if pattern in sn), None)
            if not filename:
                return None
            _rate_limiter.acquire(1)
            r = _sec_session().get(f"{base}/{filename}",
                                   headers=self._sec_headers(), timeout=60)
            r.raise_for_status()
            # Only tables[0] is ever used. Hand pandas just the first <table>
            # instead of making it parse every table in the R-file; document
            # order is preserved, so tables[0] is byte-for-byte the same
            # frame. If lxml cannot isolate it, fall back to the full text.
            text = r.text
            try:
                from lxml import html as _lxml_html
                table_nodes = _lxml_html.fromstring(text).xpath("//table")
                if not table_nodes:
                    return None
                text = _lxml_html.tostring(table_nodes[0], encoding="unicode")
            except Exception:
                pass
            tables = pd.read_html(_io.StringIO(text))
            return tables[0] if tables else None
        except Exception as e:
            logger.debug("R-file fetch failed (%s): %s", shortname_pattern, e)
        return None

    @staticmethod
    def _rf_val(x) -> Optional[float]:
        """Parse an R-file cell: 'kr 309,064' → 309064.0,
        'kr (14,666)' / '(58,788)' → negative, '41.30%' → 41.3 (percent
        as displayed), NaN/empty/— → None."""
        if x is None:
            return None
        try:
            if pd.isna(x):
                return None
        except (TypeError, ValueError):
            pass
        s = str(x).strip()
        s = re.sub(r"(?i)\b(kr|dkk|usd|eur|gbp|jpy|cny|inr)\b", "", s)
        s = re.sub(r"[€$£¥]", "", s).replace(",", "").strip()
        if not s or s.lower() in ("nan", "none", "—", "-", ""):
            return None
        neg = s.startswith("(") and s.endswith(")")
        s = s.strip("()").strip()
        pct = s.endswith("%")
        s = s.rstrip("%").strip()
        try:
            v = float(s)
        except ValueError:
            return None
        if pct:
            return v
        return -v if neg else v

    @staticmethod
    def _rf_scale(header_text: str) -> float:
        """R-file headers state the unit scale ('... kr in Millions ...')."""
        m = re.search(r"\bin\s+(billions|millions|thousands)\b", header_text, re.I)
        return {"billions": 1e9, "millions": 1e6, "thousands": 1e3}.get(
            (m.group(1).lower() if m else ""), 1.0)


    # ═══════════════════════════════════════════════════════════════════
    # Financial Statements
    # ═══════════════════════════════════════════════════════════════════

    def get_income_statement(self, view: str = "standard") -> pd.DataFrame:
        """
        Return the income statement as a DataFrame.

        Parameters
        ----------
        view : str
            Statement view: "summary", "standard", or "detailed".
        """
        return self._get_statement("income_statement", view)

    def get_balance_sheet(self, view: str = "standard") -> pd.DataFrame:
        """Return the balance sheet as a DataFrame."""
        return self._get_statement("balance_sheet", view)

    def get_cash_flow(self, view: str = "standard") -> pd.DataFrame:
        """Return the cash flow statement as a DataFrame."""
        return self._get_statement("cash_flow_statement", view)

    @cached_method(copy_on_hit=True, namespace="raw")
    def _get_statement(self, statement_type: str, view: str = "standard") -> pd.DataFrame:
        """
        Get a financial statement as a DataFrame.

        Tries XBRLS stitching first (multi-filing), falls back to get_financials().
        """

        df = pd.DataFrame()

        # Strategy 1: XBRLS stitching for multi-period
        xbrls = self._get_xbrls()
        if xbrls is not None:
            try:
                statements = xbrls.statements
                stmt = None
                if statement_type == "income_statement":
                    stmt = _safe_call(statements, "income_statement")
                elif statement_type == "balance_sheet":
                    stmt = _safe_call(statements, "balance_sheet")
                elif statement_type == "cash_flow_statement":
                    stmt = _safe_call(statements, "cash_flow_statement")

                if stmt is not None:
                    try:
                        stmt_viewed = stmt(view=view) if callable(stmt) else stmt
                        df = _statement_to_df(stmt_viewed, include_dimensions=(view == "detailed"))
                    except Exception:
                        try:
                            stmt_obj = stmt() if callable(stmt) else stmt
                            df = _statement_to_df(stmt_obj, include_dimensions=(view == "detailed"))
                        except Exception:
                            df = _statement_to_df(stmt, include_dimensions=(view == "detailed"))
            except Exception as e:
                logger.debug("XBRLS approach failed for %s: %s", statement_type, e)

        # Strategy 2: Fall back to get_financials()
        if df.empty:
            fin = self._get_financials()
            if fin is not None:
                try:
                    if statement_type == "income_statement":
                        stmt = _safe_get(fin, "income_statement")
                        if stmt is None:
                            stmt = _safe_call(fin, "get_income_statement")
                    elif statement_type == "balance_sheet":
                        stmt = _safe_get(fin, "balance_sheet")
                        if stmt is None:
                            stmt = _safe_call(fin, "get_balance_sheet")
                    elif statement_type == "cash_flow_statement":
                        stmt = _safe_get(fin, "cashflow_statement")
                        if stmt is None:
                            stmt = _safe_get(fin, "cash_flow_statement")
                        if stmt is None:
                            stmt = _safe_call(fin, "get_cashflow_statement")
                        if stmt is None:
                            stmt = _safe_call(fin, "get_cash_flow_statement")
                    else:
                        stmt = None

                    if stmt is not None:
                        try:
                            stmt_obj = stmt(view=view) if callable(stmt) else stmt
                        except Exception:
                            stmt_obj = stmt() if callable(stmt) else stmt
                        df = _statement_to_df(stmt_obj, include_dimensions=(view == "detailed"))
                except Exception as e:
                    logger.debug("get_financials() fallback failed for %s: %s", statement_type, e)

        if not df.empty:
            # Issue #5/#6 (2026-10-27): statement normalization pass — share
            # count scale artifacts and cash-flow net-income sign alignment
            # are corrected BEFORE the frame is cached, so every downstream
            # consumer (renderer, facts adapter, peer fetches) sees the
            # corrected data.
            df = self._normalize_statement_df(statement_type, df)
        return df

    def _normalize_statement_df(self, statement_type: str, df: pd.DataFrame) -> pd.DataFrame:
        """Issue #5/#6 (2026-10-27): normalize a stitched statement before caching.

        a) SHARE-COUNT SCALE (issue #6): no US-listed issuer reports >= 100
           billion weighted-average or issued shares. URG's 2022 10-K filed
           WeightedAverageNumberOfDilutedSharesOutstanding = 220,496,862,000
           (a thousands-scaled artifact; the 2023 10-K re-filed the same
           comparative correctly as 220,496,862). Share rows (XBRL concept
           containing 'Shares') with |value| >= 1e11 are divided by 1000.
        b) CASH-FLOW NET-INCOME SIGN (issue #5): the CF statement must open
           with the SAME net income the income statement reports. URG's
           stitched CF carries FY2023 'Net income (loss)' (us-gaap_
           ProfitLoss) as +30,656,000 while the income statement reports
           -30,656,000 (us-gaap_NetIncomeLoss) — same magnitude, opposite
           sign. CF net-income rows whose magnitude matches the IS value
           but whose sign differs are aligned to the IS value.
        """
        if df is None or df.empty:
            return df
        df = df.copy()
        if "concept" not in df.columns:
            return df
        date_cols = [c for c in df.columns
                     if c not in ("label", "concept", "standard_concept",
                                  "preferred_sign")
                     and str(c)[:2] == "20"]
        if not date_cols:
            return df

        # (a) Share-count scale correction
        _share_row = df["concept"].astype(str).str.contains("Shares", na=False)
        for idx in df.index[_share_row]:
            for c in date_cols:
                f = _to_float(df.at[idx, c])
                if f is not None and abs(f) >= 1e11:
                    df.at[idx, c] = f / 1000.0

        # (b) Cash-flow net-income sign alignment to the income statement
        if statement_type == "cash_flow_statement":
            try:
                inc = self.get_income_statement()
            except Exception:
                inc = pd.DataFrame()
            if (inc is not None and not inc.empty
                    and "concept" in inc.columns and "label" in inc.columns):
                is_ni = inc[(inc["concept"].astype(str) == "us-gaap_NetIncomeLoss")
                            & inc["label"].astype(str).str.contains(
                                "net income", case=False, na=False)]
                if not is_ni.empty:
                    is_row = is_ni.iloc[0]
                    cf_mask = (df["label"].astype(str).str.contains(
                                   "net income", case=False, na=False)
                               & df["concept"].astype(str).str.contains(
                                   "NetIncomeLoss|ProfitLoss", na=False, regex=True))
                    for idx in df.index[cf_mask]:
                        for c in date_cols:
                            cf_v = _to_float(df.at[idx, c])
                            is_v = _to_float(is_row.get(c))
                            if (cf_v is not None and is_v is not None and cf_v != 0
                                    and abs(abs(cf_v) - abs(is_v)) <= max(1.0, 1e-6 * abs(is_v))
                                    and (cf_v > 0) != (is_v > 0)):
                                df.at[idx, c] = is_v
        return df

    @staticmethod
    def _sort_balance_sheet(df: pd.DataFrame) -> pd.DataFrame:
        """Issue 5.3 + Issue 3 fix: sort balance sheet into standard
        accounting order (current assets → non-current assets → total
        assets → current liabilities → non-current liabilities → equity
        → total L&E).

        Classification uses the XBRL ``standard_concept`` and ``concept``
        columns (which carry the balance-type metadata) as the PRIMARY
        signal, falling back to label text only when XBRL metadata is
        absent.  This prevents label-based misclassification such as a
        'conversion option derivative' (XBRL: DerivativeLiabilities) being
        placed among assets merely because it contains 'derivative'.
        Rows not matching any category keep their original order at the end."""
        if df is None or df.empty or "label" not in df.columns:
            return df

        labels = df["label"].astype(str).str.lower().tolist()
        concepts = df["concept"].astype(str).fillna("").tolist() if "concept" in df.columns else [""] * len(labels)
        std_concepts = df["standard_concept"].astype(str).fillna("").tolist() if "standard_concept" in df.columns else [""] * len(labels)

        def _category(idx: int) -> int:
            lbl = labels[idx]
            concept = concepts[idx].lower()
            sc = std_concepts[idx].lower()

            # ── Primary: XBRL standard_concept ──
            # Anchor rows (totals)
            if "total liabilities and shareholders" in lbl or "total liabilities and equity" in lbl:
                return 7
            if lbl.strip() == "total assets" or lbl.strip().startswith("total assets"):
                return 3
            if "total shareholders" in lbl or "total equity" in lbl or "total stockholders" in lbl:
                return 6
            # Standard concept-based classification
            if sc:
                if "currentassetstotal" in sc or sc == "currentassets":
                    return 1
                if "noncurrentassetstotal" in sc or "noncurrentassets" in sc:
                    return 2
                if "assets" == sc or sc.endswith(".assets"):
                    return 3
                if "currentliabilitiestotal" in sc or sc == "currentliabilities":
                    return 4
                if "noncurrentliabilitiestotal" in sc or "noncurrentliabilities" in sc:
                    return 5
                if "liabilities" in sc and "stockholders" not in sc:
                    return 5
                # Equity from standard concept
                if "stockholdersequity" in sc or "equity" in sc and "liabilit" not in sc:
                    return 6
                # Individual line items by standard concept
                # Assets (current)
                if any(k in sc for k in ("cashandmarketablesecurities", "tradereceivables",
                                        "inventories", "prepaidexpenses", "otheroperatingcurrentassets",
                                        "othernonoperatingcurrentassets")):
                    return 1
                # Assets (non-current)
                if any(k in sc for k in ("plantpropertyequipmentnet", "otheroperatingnoncurrentassets",
                                        "othernonoperatingnoncurrentassets", "intangible",
                                        "goodwill", "mineral")):
                    return 2
                # Liabilities (current)
                if any(k in sc for k in ("tradepayables", "shorttermdebt", "othercurrentliabilities",
                                        "otheroperatingcurrentliabilities")):
                    return 4
                # Liabilities (non-current)
                if any(k in sc for k in ("longtermdebt", "assetretirementobligations",
                                        "othernonoperatingnoncurrentliabilities",
                                        "deferred", "othernoncurrentliabilities")):
                    return 5
                # Equity items
                if any(k in sc for k in ("commonstock", "retainedearnings", "accumulated",
                                        "treasurystock", "additionalpaidin", "stockholdersequity")):
                    return 6

            # ── Secondary: XBRL concept name ──
            # Derivative liabilities → non-current liability (Issue 3 fix)
            if "derivativeliabilit" in concept:
                return 5
            # Derivative assets → non-current asset
            if "derivativeasset" in concept:
                return 2
            # Notes payable / debt
            if "notespayable" in concept or "longtermdebt" in concept or "convertible" in concept and "debt" in concept:
                if "current" in concept:
                    return 4
                return 5
            # Lease liabilities
            if "leaseliabilit" in concept:
                if "current" in concept or "currentportion" in concept:
                    return 4
                return 5
            # Asset retirement
            if "assetretirement" in concept:
                return 5
            # Warrant liability
            if "warrant" in concept and "liabilit" in concept:
                return 5

            # ── Tertiary: label text (fallback only) ──
            # Equity items
            eq_kw = ("share capital", "common stock", "retained earning", "accumulated deficit",
                     "accumulated other comprehensive", "contributed surplus", "treasury stock",
                     "non-controlling", "noncontrolling")
            if any(k in lbl for k in eq_kw):
                return 6
            # Total current/non-current subtotals
            if "total current assets" in lbl or lbl.strip() == "current assets":
                return 1
            if "total current liabilities" in lbl or lbl.strip() == "current liabilities":
                return 4
            if "total non-current" in lbl and "liabilit" in lbl:
                return 5
            if "total non-current" in lbl and "asset" in lbl:
                return 2
            if "total non-current assets" in lbl:
                return 2
            # Current assets (cash, receivables, inventory, prepaid, etc.)
            # NOTE: 'derivative' removed from ca_kw (Issue 3 fix — derivatives
            # are classified via XBRL metadata above, not by label text).
            ca_kw = ("cash", "receivable", "inventory", "prepaid", "marketable securities",
                     "restricted cash", "lease receivable")
            if any(k in lbl for k in ca_kw) and "non-current" not in lbl and "noncurrent" not in lbl:
                return 1
            # Non-current assets (PP&E, intangibles, mineral, goodwill, etc.)
            nca_kw = ("property", "equipment", "capital asset", "mineral", "intangible",
                      "goodwill", "investment", "other asset", "operating lease", "capped call")
            if any(k in lbl for k in nca_kw) and "liabilit" not in lbl:
                return 2
            # Current liabilities
            cl_kw = ("payable", "accrued", "current portion", "short-term", "short term",
                     "warrant liabilit", "lease liabilit", "stock option liabilit",
                     "environmental remediation")
            if any(k in lbl for k in cl_kw) and "non-current" not in lbl and "noncurrent" not in lbl:
                return 4
            # Non-current liabilities
            ncl_kw = ("long-term debt", "long term debt", "asset retirement", "warrant",
                      "conversion option", "operating lease", "commitments", "lease liabilit",
                      "deferred", "other liabilit")
            if any(k in lbl for k in ncl_kw):
                return 5
            return 8  # uncategorized — keep original order at end

        cats = [_category(i) for i in range(len(labels))]
        df_sorted = df.copy()
        df_sorted["_bs_cat"] = cats
        df_sorted["_bs_orig"] = range(len(df_sorted))
        df_sorted = df_sorted.sort_values(["_bs_cat", "_bs_orig"])
        df_sorted = df_sorted.drop(columns=["_bs_cat", "_bs_orig"])
        return df_sorted

    # ═══════════════════════════════════════════════════════════════════
    # Key Metrics
    # ═══════════════════════════════════════════════════════════════════

    @cached_method(cache_when=bool, negative_ttl=_NEGATIVE_CACHE_TTL)
    def _get_metrics_series(self):
        """Single extraction path for all period metrics (P0.2).

        Both get_key_metrics() (headline block) and
        get_key_metrics_multi_year() (trend block) consume this series, so
        the two blocks can no longer disagree. Values are resolved through
        fin_metrics.FactsCatalog with ordered tag/label fallback chains,
        producing typed MetricValue leaves with units, provenance and null
        reasons.
        """

        statements = {
            "income_statement": self.get_income_statement(view="standard"),
            "balance_sheet": self.get_balance_sheet(view="standard"),
            "cash_flow": self.get_cash_flow(view="standard"),
        }
        fiscal_period = "Q" if self._quarterly else "FY"
        form_type = "10-Q" if self._quarterly else "10-K"
        catalog = facts_from_statements(
            statements, fiscal_period=fiscal_period, form_type=form_type)
        series = build_period_series(catalog, periods=max(self._periods, 4),
                                     form_type=form_type,
                                     sector=self.sector_profile())
        return series

    def get_key_metrics(self) -> pd.DataFrame:
        """
        Return key financial metrics for the latest period as a DataFrame.

        Superseded for LLM consumption by :meth:`to_llm_text`; typed
        leaves come from the same extraction path
        (``_get_metrics_series``). Kept for shape compatibility: columns
        Metric, Value (plus Unit and NullReason).

        P0.2 fix: values come from the SAME single extraction path as the
        multi-year trend block. The previous implementation mixed
        convenience-method values (e.g. current_assets 147.96B) with the
        XBRLS statement path (83.73B) for the same FY2025 period; that
        duplicate code path is deleted.
        """
        series = self._get_metrics_series()
        if not series:
            return pd.DataFrame(columns=["Metric", "Value", "Unit", "NullReason"])

        pm = series[0]
        headline = ["revenue", "gross_profit", "operating_income", "net_income",
                    "pretax_income", "income_tax_expense", "effective_tax_rate",
                    "cash_paid_for_taxes", "interest_expense",
                    "operating_cash_flow", "capital_expenditures", "free_cash_flow",
                    "ebitda", "total_assets", "total_liabilities", "total_debt",
                    "stockholders_equity", "current_assets", "current_liabilities",
                    "cash_and_equivalents", "marketable_securities_current",
                    "accounts_receivable_net", "inventory_net", "diluted_shares"]
        rows = []
        for name in headline:
            mv = pm.m.get(name)
            if mv is None:
                continue
            rows.append({
                "Metric": name,
                "Value": mv.value,
                "Unit": mv.unit.value,
                "NullReason": mv.null_reason.value if mv.null_reason else None,
            })
        return pd.DataFrame(rows)

    # ═══════════════════════════════════════════════════════════════════
    # Insider Transactions (Form 3/4/5)
    # ═══════════════════════════════════════════════════════════════════


    # ═══════════════════════════════════════════════════════════════════
    # Analysis Layer: Ratios
    # ═══════════════════════════════════════════════════════════════════

    def get_ratios(self) -> pd.DataFrame:
        """
        Calculate financial ratios from the typed metrics series.

        Ratios derive from the typed metrics series; the LLM report
        renders them via fin_report. Kept for shape compatibility
        (Category, Ratio, Value, Benchmark, plus NullReason).

        P0 fixes vs the previous implementation:
          - quick_ratio excludes inventory and prepaids (it was previously
            byte-identical to current_ratio);
          - debt_to_assets uses total_debt ONLY — null with MISSING_TAG when
            the debt tags are absent, never a fallback to total liabilities;
          - liabilities_to_assets is reported as its own, distinct metric;
          - every ratio is computed from one period of one extraction path.
        Margins/returns are stored as fractions (0.4693, not 46.93);
        the ``Unit`` column marks percent-type metrics so display layers
        can multiply by 100 for rendering.
        """
        series = self._get_metrics_series()
        if not series:
            return pd.DataFrame()
        pm = series[0]

        ratios: List[dict] = []

        def _add(category: str, name: str, value: Optional[float],
                 benchmark: str = "", null_reason: Optional[str] = None,
                 unit: str = "ratio") -> None:
            ratios.append({
                "Category": category,
                "Ratio": name,
                "Value": round(value, 6) if value is not None else None,
                "Unit": unit,
                "Benchmark": benchmark,
                "NullReason": null_reason,
            })

        # ─── Profitability (fraction, display as percent) ───
        _add("Profitability", "Gross Margin", pm.v("gross_margin"), "> 30% good", unit="percent")
        _add("Profitability", "Operating Margin", pm.v("operating_margin"), "> 15% good", unit="percent")
        _add("Profitability", "Net Margin", pm.v("net_margin"), "> 10% good", unit="percent")
        _add("Profitability", "EBITDA Margin", pm.v("ebitda_margin"), "> 20% good", unit="percent")
        _add("Profitability", "ROA (Return on Assets)", pm.v("roa"), "> 5% good", unit="percent")
        _add("Profitability", "ROE (Return on Equity)", pm.v("roe"), "> 15% good", unit="percent")
        _add("Profitability", "ROIC (Gross)", pm.v("roic_gross"), "> 10% good", unit="percent")
        _add("Profitability", "ROIC (Net)", pm.v("roic_net"), "supplementary; null when distorted", unit="percent",
             null_reason=(pm.m["roic_net"].null_reason.value
                          if pm.m.get("roic_net") and pm.m["roic_net"].null_reason else None))

        # ─── Liquidity ───
        _add("Liquidity", "Current Ratio", pm.v("current_ratio"), "1.5-3.0 healthy")
        _add("Liquidity", "Quick Ratio", pm.v("quick_ratio"), "> 1.0 good")
        _add("Liquidity", "Cash Ratio", pm.v("cash_ratio"), "> 0.5 good")

        # ─── Solvency (debt strictly separate from liabilities) ───
        _add("Solvency", "Liabilities to Assets", pm.v("liabilities_to_assets"), "< 0.6 good")
        _add("Solvency", "Debt to Assets", pm.v("debt_to_assets"), "< 0.5 good",
             null_reason=(pm.m["debt_to_assets"].null_reason.value
                          if pm.m["debt_to_assets"].null_reason else None))
        _add("Solvency", "Debt to Equity", pm.v("debt_to_equity"), "< 1.0 good")
        # 2026-10-31 (review #7, point 3): pass the leaf's null_reason into
        # the row so render_ratios can print WHY a ratio is N/A — the
        # _RATIO_NULL_DESC_OVERRIDES text for Net Debt to EBITDA existed
        # since review #6 but never fired because this row carried no
        # reason (report rendered a bare 'N/A' with no pointer to the
        # One-Time section). Same wiring as ROIC (Net)/DSO/DIO.
        _add("Solvency", "Net Debt to EBITDA", pm.v("net_debt_to_ebitda"), "< 3.0 good",
             null_reason=(pm.m["net_debt_to_ebitda"].null_reason.value
                          if pm.m.get("net_debt_to_ebitda") and pm.m["net_debt_to_ebitda"].null_reason else None))
        _add("Solvency", "Interest Coverage", pm.v("interest_coverage"), "> 3.0 good",
             null_reason=(pm.m["interest_coverage"].null_reason.value
                          if pm.m.get("interest_coverage") and pm.m["interest_coverage"].null_reason else None))

        # ─── Efficiency ───
        _add("Efficiency", "Asset Turnover", pm.v("asset_turnover"), "Varies by industry")
        _add("Efficiency", "Equity Multiplier", pm.v("equity_multiplier"), "Lower is safer")

        # ─── Cash Flow Quality ───
        _add("Cash Flow", "FCF Margin", pm.v("fcf_margin"), "> 10% good", unit="percent")
        _add("Cash Flow", "Operating CF / Net Income",
             pm.v("operating_cash_flow_to_net_income"), "> 1.0 healthy",
             null_reason=(pm.m["operating_cash_flow_to_net_income"].null_reason.value
                          if pm.m.get("operating_cash_flow_to_net_income")
                          and pm.m["operating_cash_flow_to_net_income"].null_reason else None))
        _add("Cash Flow", "CapEx / Revenue", pm.v("capex_to_revenue"), "Lower is better")

        # ─── Working Capital Efficiency (days) ───
        # These metrics are peer-comparison-only: fixed thresholds don't work
        # because the optimal CCC/DPO depends on the business model (e.g.
        # Apple's negative CCC is a structural feature, not a warning).
        _add("Working Capital", "DSO (days)", pm.v("days_sales_outstanding"),
             "Lower = faster collection", unit="days",
             null_reason=(pm.m["days_sales_outstanding"].null_reason.value
                          if pm.m.get("days_sales_outstanding") and pm.m["days_sales_outstanding"].null_reason else None))
        _add("Working Capital", "DIO (days)", pm.v("days_inventory_outstanding"),
             "Lower = faster inventory turn", unit="days",
             null_reason=(pm.m["days_inventory_outstanding"].null_reason.value
                          if pm.m.get("days_inventory_outstanding") and pm.m["days_inventory_outstanding"].null_reason else None))
        _add("Working Capital", "DPO (days)", pm.v("days_payables_outstanding"),
             "Higher = longer supplier terms", unit="days")
        _add("Working Capital", "Cash Conversion Cycle (days)",
             pm.v("cash_conversion_cycle"),
             "Negative = supplier-financed; model-dependent", unit="days")

        # ── Sector gating (review #5, 2026-10-31) ──────────────────
        # Ratios that are structural artifacts of the sector's business
        # model (bank D/E ~10x is deposit funding, not distress) render
        # n/m with a SECTOR null reason instead of a misleading number.
        # The raw filed values stay on the statements; the Sector Profile
        # section of the report explains what to use instead.
        sector = self.sector_profile()
        suppress = sector.get("ratio_suppress") or frozenset()
        for r in ratios:
            if r["Ratio"] in suppress:
                r["Value"] = None
                r["NullReason"] = "SECTOR"
                r["Benchmark"] = "n/m — sector-structural"

        # ── Sector metric packs (banks / REITs / distressed) ───────
        # Data-driven: rows appear only when the underlying leaves
        # resolved (bank tags for banks, FFO for REITs, Z'' inputs for
        # issuers with a classified balance sheet).
        nim = pm.v("net_interest_margin")
        if nim is not None:
            _add("Sector", "Net Interest Margin (proxy, NII/avg total assets)",
                 nim, "vs. peer banks (percentiles)", unit="percent")
            l2d = pm.v("loans_to_deposits")
            if l2d is not None:
                _add("Sector", "Loans to Deposits", l2d, "≈ 0.7-1.0 typical")
            l2a = pm.v("loans_to_assets")
            if l2a is not None:
                _add("Sector", "Loans to Assets", l2a, "vs. peer banks")
        if pm.v("ffo") is not None:
            _add("Sector", "FFO per Share", pm.v("ffo_per_share"),
                 "compare to dividend/share")
            fpo = pm.v("ffo_payout")
            if fpo is not None:
                _add("Sector", "FFO Payout Ratio", fpo, "< 0.9 sustainable",
                     unit="percent")
        z = pm.v("altman_z_score")
        if z is not None:
            zone = (pm.m.get("altman_z_score") or None)
            zone = (zone.meta or {}).get("zone") if zone is not None else None
            _add("Sector", "Altman Z'' (book variant)", z,
                 f"safe > 2.6; grey 1.1-2.6; distress < 1.1 (zone: {zone})")

        return pd.DataFrame(ratios)

    def get_ratio_benchmarks(self) -> pd.DataFrame:
        """
        Compare the latest ratios against standard benchmark rules of thumb,
        with a traffic-light status per ratio.

        Returns
        -------
        DataFrame with columns: Ratio, Value, Benchmark Metric, Benchmark,
        Status. ``Value`` is the raw reported number; decimal fractions
        (e.g. 0.15) are scaled x100 to percent before comparing whenever the
        matched benchmark is in percent units.
        """
        ratios = self.get_ratios()
        if ratios.empty:
            return pd.DataFrame()

        lower_cols = {str(c).lower().strip(): c for c in ratios.columns}

        # Metric-name column (fall back to index if all numeric)
        name_col = next((lower_cols[k] for k in
                         ["ratio", "metric", "name", "label", "item", "measure"]
                         if k in lower_cols), None)
        if name_col is None:
            obj_cols = [c for c in ratios.columns if ratios[c].dtype == object]
            name_col = obj_cols[0] if obj_cols else None

        # Value column ("value"/"latest" if present, else latest numeric column)
        num_cols = list(ratios.select_dtypes("number").columns)
        value_col = next((lower_cols[k] for k in ["value", "latest", "current"]
                          if k in lower_cols),
                         num_cols[-1] if num_cols else None)

        rows: List[Dict[str, Any]] = []
        for idx, row in ratios.iterrows():
            name = row[name_col] if name_col is not None else idx
            val = row[value_col] if value_col is not None else None
            bname, limit, direction = _find_ratio_benchmark(name)

            if limit is None:
                rows.append({
                    "Ratio": name,
                    "Value": val,
                    "Benchmark Metric": "— (no match)",
                    "Benchmark": "—",
                    "Status": "No benchmark defined",
                })
                continue

            # Scale fix: percent-type metrics are stored as fractions
            # (0.469 = 46.9%). Multiply by 100 for comparison against
            # percent-scale benchmarks. Use the Unit column when available;
            # fall back to the <1 heuristic for backward compat.
            unit_col = lower_cols.get("unit")
            is_percent = (str(row.get(unit_col, "")).strip().lower() == "percent"
                          if unit_col else False)
            compared = val
            if (isinstance(val, (int, float)) and not pd.isna(val)
                    and (is_percent or (0 < abs(val) < 1)) and limit > 1):
                compared = val * 100

            rows.append({
                "Ratio": name,
                "Value": val,
                "Benchmark Metric": bname,
                "Benchmark": limit,
                "Status": _benchmark_status(compared, limit, direction),
            })

        return pd.DataFrame(rows)

    # ═══════════════════════════════════════════════════════════════════
    # Peer-Relative Benchmarks (percentile-based)
    # ═══════════════════════════════════════════════════════════════════

    def _compute_peer_percentiles(self, peer_comp: pd.DataFrame) -> Dict[str, Dict[str, Any]]:
        """
        Compute the target's percentile rank within the peer set for each
        metric row in the peer comparison DataFrame.

        Returns a dict keyed by metric name, each value containing:
            percentile : 0-100 (what fraction of peers the target beats,
                        adjusted for direction)
            peer_median : float
            peer_min : float
            peer_max : float
            peer_count : int (non-null peers)
            direction : "higher" | "lower" | "neutral"
            status : peer-relative traffic-light string
        """
        target = self._identifier
        metric_col = "Metric" if "Metric" in peer_comp.columns else None
        if metric_col is None:
            return {}

        val_cols = [c for c in peer_comp.columns
                    if c not in (metric_col, "_unit")]
        if target not in val_cols:
            return {}

        result: Dict[str, Dict[str, Any]] = {}
        for _, row in peer_comp.iterrows():
            metric_name = str(row.get(metric_col, ""))
            if not metric_name or metric_name == "Period End (latest 10-K)":
                continue

            target_val = _to_float(row.get(target))
            if target_val is None:
                continue

            # Sector gating (review #5, 2026-10-31): sector-structural
            # ratios (bank D/E, REIT net margin, ...) are meaningless for
            # THIS issuer regardless of how the peer set ranks them — a
            # bank's 10x D/E is deposit funding, not distress, even at
            # the 10th percentile vs industrials. Exact name first, then
            # substring (peer table uses short names like 'ROE' where the
            # ratio table says 'ROE (Return on Equity)').
            _sec_sup = self.sector_profile().get("ratio_suppress") or frozenset()
            if _sec_sup and (metric_name in _sec_sup
                            or any(metric_name in s for s in _sec_sup)):
                continue

            # Fix #6 (2026-10-29): equity-based ratios (ROE, Debt to
            # Equity, Equity Multiplier) exclude equity-depressed peers —
            # negative or shrunken book equity turns the value into a
            # capital-structure artifact (ABBV: 15,367% ROE, 4,893x equity
            # multiplier), not a quality signal. When the TARGET itself is
            # flagged the row is suppressed entirely: ranking a
            # meaningless value against peers would mislead.
            _equity_row = metric_name in EQUITY_BASE_RATIO_NAMES
            _dep = getattr(self, "last_peer_equity_depressed", None) or {}
            if _equity_row and _dep.get(target, False):
                continue
            # 2026-10-31 (review #6, item 7): scale-mismatched peers
            # (revenue > 10x or < 1/10x the target) are excluded from ALL
            # percentile rows — 'SOUN trails PLTR on every margin' is a
            # business-model contrast, not underperformance vs a
            # comparable. Same precedent as the equity-depressed gate.
            _scl = getattr(self, "last_peer_scale_mismatched", None) or {}
            # Collect peer values (excluding target)
            peer_vals: List[float] = []
            for c in val_cols:
                if c == target:
                    continue
                if _equity_row and _dep.get(c, False):
                    continue
                if _scl.get(c, False):
                    continue
                v = _to_float(row.get(c))
                if v is not None:
                    peer_vals.append(v)

            if not peer_vals:
                continue

            direction = _RATIO_DIRECTIONS.get(
                _norm_ratio_name(metric_name), "neutral")

            # Percentile: what fraction of peers the target beats
            if direction == "higher":
                beaten = sum(1 for v in peer_vals if target_val > v)
            elif direction == "lower":
                beaten = sum(1 for v in peer_vals if target_val < v)
            else:  # neutral — report raw position
                beaten = sum(1 for v in peer_vals if target_val > v)

            pct = (beaten / len(peer_vals)) * 100 if peer_vals else None
            peer_median = float(np.median(peer_vals))
            peer_min = min(peer_vals)
            peer_max = max(peer_vals)

            if direction == "neutral":
                status = f"\U0001f4ca {pct:.0f}th percentile vs peers (neutral)"
            elif pct >= 75:
                status = f"\U0001f7e2 Above peers ({pct:.0f}th percentile)"
            elif pct >= 25:
                status = f"\U0001f7e1 In line with peers ({pct:.0f}th percentile)"
            else:
                status = f"\U0001f534 Below peers ({pct:.0f}th percentile)"

            result[metric_name] = {
                "percentile": pct,
                "peer_median": peer_median,
                "peer_min": peer_min,
                "peer_max": peer_max,
                "peer_count": len(peer_vals),
                "direction": direction,
                "status": status,
            }

        return result

    def get_peer_relative_benchmarks(
        self,
        peers: List[str],
        peer_comp: Optional[pd.DataFrame] = None,
    ) -> pd.DataFrame:
        """
        Compare the latest ratios against **peer percentiles** instead of
        fixed-threshold benchmarks.

        For each ratio in :meth:`get_ratios`, shows the target's percentile
        rank within the peer set, the peer median, and a peer-relative
        traffic-light status.

        Metrics with ``neutral`` direction (current ratio, DPO, CCC) report
        their percentile without a green/red judgment — the LLM or analyst
        interprets it in the context of the business model.  This avoids
        mis-flagging structural features like Apple's negative working
        capital as "below benchmark".

        Parameters
        ----------
        peers : list[str]
            Peer ticker symbols.
        peer_comp : DataFrame, optional
            Pre-computed peer comparison table (from :meth:`compare_peers`).
            If ``None``, :meth:`compare_peers` is called internally.

        Returns
        -------
        DataFrame with columns: Ratio, Value, Peer Median, Percentile,
        Peer Count, Status.
        """
        if peer_comp is None:
            try:
                peer_comp = self.compare_peers(peers)
            except Exception as e:
                logger.warning("Peer comparison failed: %s", e)
                return pd.DataFrame()

        if peer_comp is None or peer_comp.empty:
            return pd.DataFrame()

        percentiles = self._compute_peer_percentiles(peer_comp)
        if not percentiles:
            return pd.DataFrame()

        # Issue 5 fix: suppress degenerate percentiles when too few peers
        _max_peers = max((v.get("peer_count", 0) for v in percentiles.values()), default=0)
        if _max_peers < 5:
            return pd.DataFrame([{
                "Ratio": "(suppressed)",
                "Value": "",
                "Peer Median": "",
                "Percentile": "",
                "Peer Count": _max_peers,
                "Status": f"Peer percentiles suppressed - only {_max_peers} peer(s) with data (minimum 5 required)",
            }])

        ratios = self.get_ratios()
        if ratios.empty:
            return pd.DataFrame()

        rows: List[Dict[str, Any]] = []
        for _, rrow in ratios.iterrows():
            ratio_name = rrow.get("Ratio", "")
            val = rrow.get("Value")
            unit_type = rrow.get("Unit", "ratio")

            pinfo = percentiles.get(ratio_name)
            if pinfo is None:
                # No peer data for this metric
                val_str = format_ratio_value(val, unit_type) or "N/A"
                rows.append({
                    "Ratio": ratio_name,
                    "Value": val_str,
                    "Peer Median": "\u2014",
                    "Percentile": "\u2014",
                    "Peer Count": 0,
                    "Status": "No peer data",
                })
                continue

            # Format value (shared triple — fin_report.format_ratio_value)
            val_str = format_ratio_value(val, unit_type) or "N/A"

            # Format peer median (shared triple — fin_report.format_ratio_value)
            med_str = format_ratio_value(pinfo["peer_median"], unit_type)

            rows.append({
                "Ratio": ratio_name,
                "Value": val_str,
                "Peer Median": med_str,
                "Percentile": f"{pinfo['percentile']:.0f}th",
                "Peer Count": pinfo["peer_count"],
                "Status": pinfo["status"],
            })

        return pd.DataFrame(rows)

    # ═══════════════════════════════════════════════════════════════════
    # Growth Metrics
    # ═══════════════════════════════════════════════════════════════════

    def get_growth_metrics(self) -> pd.DataFrame:
        """
        Growth rates (YoY change and CAGR where possible) for core metrics.

        Superseded for LLM consumption by :meth:`to_llm_text`; typed
        leaves come from the same extraction path. Kept for shape
        compatibility: columns Metric, Current, Previous, YoY Change (%),
        CAGR (%).

        P0.6 fix: values come from the SAME single extraction path as the
        headline and trend blocks (``_get_metrics_series``). The previous
        implementation re-matched statement labels with its own search
        terms and could disagree with the report; that duplicate code path
        is deleted. EPS is not an XBRL-resolved leaf in the core, so it is
        reported via the core's derived EPS growth decomposition instead
        of an ad-hoc net_income/shares division.
        """
        growth_data: List[dict] = []

        # Core concept keys -- the single definition lives in fin_metrics
        metric_defs = [
            ("Revenue", "revenue"),
            ("Net Income", "net_income"),
            ("Operating Income", "operating_income"),
            ("Gross Profit", "gross_profit"),
            ("Total Assets", "total_assets"),
            ("Total Equity", "stockholders_equity"),
        ]

        series = self._get_metrics_series()
        current_pm = series[0] if series else None
        prior_pm = series[1] if len(series) > 1 else None
        oldest_pm = series[-1] if series else None
        n_periods = len(series) - 1 if series else 0

        for label, concept in metric_defs:
            current_val = current_pm.v(concept) if current_pm else None
            prev_val = prior_pm.v(concept) if prior_pm else None
            oldest_val = oldest_pm.v(concept) if oldest_pm else None
            try:
                yoy = _yoy_change(current_val, prev_val)
                cagr_val = _cagr(oldest_val, current_val, n_periods) if n_periods > 0 else None
            except Exception as e:
                logger.debug("Error computing growth for %s: %s", label, e)
                yoy = None
                cagr_val = None
            growth_data.append({
                "Metric": label,
                "Current": current_val,
                "Previous": prev_val,
                "YoY Change (%)": round(yoy, 2) if yoy is not None else None,
                "CAGR (%)": round(cagr_val, 2) if cagr_val is not None else None,
            })

        # EPS via the core deriver: (1+NI growth)*(shares_prior/shares_current)-1
        eps_growth = current_pm.v("eps_growth_decomposition") if current_pm else None
        # 2026-10-30: fill Current/Previous EPS so the NM-on-negative-base
        # rule in fin_report.render_growth can fire for loss-makers (RIG:
        # EPS -$0.55 -> -$3.04 must render 'NM ⚠️', not '-448.6%').
        _eps_cur = _eps_prev = None
        if current_pm and prior_pm:
            _sh_c, _sh_p = current_pm.v("diluted_shares"), prior_pm.v("diluted_shares")
            _ni_c, _ni_p = current_pm.v("net_income"), prior_pm.v("net_income")
            if (_sh_c not in (None, 0) and _sh_p not in (None, 0)
                    and _ni_c is not None and _ni_p is not None):
                _eps_cur = _ni_c / _sh_c
                _eps_prev = _ni_p / _sh_p
        growth_data.append({
            "Metric": "EPS (derived growth)",
            "Current": _eps_cur,
            "Previous": _eps_prev,
            "YoY Change (%)": round(eps_growth * 100, 2) if eps_growth is not None else None,  # fraction → percent for display
            "CAGR (%)": None,
        })

        return pd.DataFrame(growth_data)

    # ═══════════════════════════════════════════════════════════════════
    # Latest Quarterly Update (10-Q)
    # ═══════════════════════════════════════════════════════════════════

    _QUARTERLY_FLOW_KEYS: List[Tuple[str, str]] = [
        ("Revenue", "revenue"),
        ("Gross Profit", "gross_profit"),
        ("Operating Income", "operating_income"),
        ("Net Income", "net_income"),
        ("Free Cash Flow", "free_cash_flow"),
        ("Share Repurchases", "share_repurchases"),
        ("Dividends Paid", "dividends_paid"),
    ]
    _QUARTERLY_BALANCE_KEYS: List[Tuple[str, str, str]] = [
        ("Cash & Equivalents", "cash_and_equivalents", "usd"),
        ("Marketable Securities (current)", "marketable_securities_current", "usd"),
        ("Marketable Securities (non-current)", "marketable_securities_noncurrent", "usd"),
        ("Operating Lease Liabilities", "operating_lease_liabilities", "usd"),
        ("Total Debt", "total_debt", "usd"),
        ("Stockholders' Equity", "stockholders_equity", "usd"),
        ("Total Assets", "total_assets", "usd"),
        ("Total Liabilities", "total_liabilities", "usd"),
        ("Current Ratio", "current_ratio", "ratio"),
    ]

    def _get_quarterly_series(self) -> List[Any]:
        """
        Typed 10-Q metric series (latest quarters first). An annual
        analyzer lazily builds a quarterly companion; a quarterly analyzer
        returns its own series. 10-Q statement columns are fiscal-YTD
        cumulative, so standalone quarters are derived by differencing
        consecutive periods in :meth:`get_quarterly_update`.
        """
        if self._quarterly:
            return self._get_metrics_series()
        if self._q_series is None:
            try:
                companion = StockFinancialAnalyzer(
                    self._identifier, periods=QUARTERLY_COMPANION_PERIODS,
                    quarterly=True, _company=self._company)
                self._q_series = companion._get_metrics_series() or []
            except Exception as e:
                logger.warning("Quarterly (10-Q) series unavailable: %s", e)
                self._q_series = []
        return self._q_series

    @staticmethod
    def _one_time_scan(pm):
        """One-time base scan for the quarterly PRIOR_BASE_DISTORTED
        check (review #8 item 3, 2026-11-01). Pulls the fix-#1 one-time
        registry off a quarterly-companion period metric.
        one_time_items_pretax is income-signed (positive = net gain
        INFLATING the base). The op-level impact excludes
        debt-extinguishment (it bridges net income only, non-operating);
        the NI-level impact is the full net. Returns None when the
        period carries no one-time leaf at all."""
        if pm is None:
            return None
        _ot = pm.v("one_time_items_pretax")
        if _ot is None:
            return None
        _ext = pm.v("gain_loss_debt_extinguishment") or 0.0
        return {"ot": _ot, "ext": _ext,
                "op_impact": _ot - _ext, "ni_impact": _ot}

    def get_quarterly_update(self) -> Dict[str, Any]:
        """
        Latest 10-Q data, for periods more recent than the annual series.

        Returns a dict with:
          - ``available`` / ``reason``: whether 10-Q data exists
          - ``period_end``, ``months_ytd``: latest 10-Q period end and the
            fiscal-YTD length (inferred from the consecutive-filing chain)
          - ``prior_year_end``: prior-year same-YTD-position period, if present
          - ``annual_period_end`` / ``newer_than_annual``: staleness guard
            versus the annual (10-K) series
          - ``flow``: per-metric fiscal-YTD and standalone-quarter values
            with YoY changes (standalone quarter = latest YTD minus the
            prior quarter's YTD, i.e. consecutive 10-Q differencing)
          - ``eps``: derived diluted EPS (Net Income / diluted shares) for
            the YTD span, with prior-year comparison
          - ``balance``: point-in-time balance-sheet leaves at period end
          - ``net_debt``: (total_debt + operating_lease_liabilities) -
            (cash + all marketable securities) [derived]
          - ``ttm``: trailing-twelve-month flows - latest annual value +
            current fiscal YTD - prior-year same-position YTD (annual
            analyzers only, when the annual period end directly follows
            the prior-year comparator)
          - ``ttm_ratios``: ratios on the TTM flows + the latest 10-Q
            balance sheet (roe, roa, net_margin, net_debt_to_ebitda)
        """
        out: Dict[str, Any] = {
            "available": False, "reason": None, "period_end": None,
            "months_ytd": None, "prior_year_end": None,
            "annual_period_end": None, "newer_than_annual": False,
            "flow": [], "eps": None, "balance": [],
            "net_debt": None, "ttm": [], "ttm_basis": None,
            "ttm_ratios": {}, "prior_base_distorted": None,
        }
        q_series = self._get_quarterly_series()
        if not q_series:
            out["reason"] = "no 10-Q data available"
            return out
        periods = sorted(q_series, key=lambda pm: _as_date(pm.record.period_end))
        latest = periods[-1]
        latest_d = _as_date(latest.record.period_end)

        def _by_gap(from_d, lo, hi):
            """Latest period whose end is lo..hi days before from_d."""
            cands = [pm for pm in periods
                     if lo <= (from_d - _as_date(pm.record.period_end)).days <= hi]
            return cands[-1] if cands else None

        prev_q = _by_gap(latest_d, 60, 130)        # previous quarter, same fiscal year
        prior_year = _by_gap(latest_d, 300, 430)   # prior-year same YTD position
        prior_year_prev = None
        if prior_year is not None:
            prior_year_prev = _by_gap(_as_date(prior_year.record.period_end), 60, 130)

        # Fiscal YTD chain: consecutive quarterly filings (a gap > ~5 months
        # marks the fiscal-year boundary; e.g. no Q4 10-Q is filed).
        chain = 1
        i = len(periods) - 1
        while i > 0:
            gap = (_as_date(periods[i].record.period_end)
                   - _as_date(periods[i - 1].record.period_end)).days
            if gap > 160:
                break
            chain += 1
            i -= 1

        out.update({
            "available": True,
            "period_end": str(latest.record.period_end),
            "months_ytd": chain * 3,
            "prior_year_end": (str(prior_year.record.period_end)
                               if prior_year is not None else None),
        })

        # Staleness guard: only meaningful when the annual series is the
        # primary view (i.e. this is an annual analyzer).
        if not self._quarterly:
            a_series = self._get_metrics_series()
            if a_series:
                annual_end = max(_as_date(pm.record.period_end) for pm in a_series)
                out["annual_period_end"] = str(annual_end)
                out["newer_than_annual"] = latest_d > annual_end

        def _diff(a, b):
            if a is None or b is None:
                return None
            return a - b

        for label, key in self._QUARTERLY_FLOW_KEYS:
            ytd = latest.v(key)
            ytd_prior = prior_year.v(key) if prior_year is not None else None
            if prev_q is not None:
                quarter = _diff(ytd, prev_q.v(key))
            elif chain == 1:
                # Q1 10-Q: the YTD column IS the standalone quarter
                quarter = ytd
            else:
                quarter = None
            quarter_prior = None
            if prior_year is not None and prior_year_prev is not None:
                quarter_prior = _diff(prior_year.v(key), prior_year_prev.v(key))
            out["flow"].append({
                "label": label,
                "ytd": ytd, "ytd_prior": ytd_prior,
                "ytd_yoy": _yoy_change(ytd, ytd_prior),
                "quarter": quarter, "quarter_prior": quarter_prior,
                "quarter_yoy": _yoy_change(quarter, quarter_prior),
            })

        # EPS is not an XBRL leaf upstream: derive YTD diluted EPS.
        if prior_year is not None:
            ni, sh = latest.v("net_income"), latest.v("diluted_shares")
            ni_p, sh_p = prior_year.v("net_income"), prior_year.v("diluted_shares")
            if None not in (ni, sh, ni_p, sh_p) and sh and sh_p:
                eps, eps_p = ni / sh, ni_p / sh_p
                out["eps"] = {"ytd": eps, "ytd_prior": eps_p,
                              "ytd_yoy": _yoy_change(eps, eps_p)}

        # ── PRIOR_BASE_DISTORTED (fix #6, 2026-10-30; extended 2026-11-01,
        # review #8 item 3: the flag now carries the ex-one-time figures
        # it used to merely point at, and the CURRENT FYTD side is
        # scanned symmetrically) ──────────────────────────────────────
        # The NM-on-negative-base rules handle negative comparators, but a
        # POSITIVE prior base inflated by one-time GAINS was invisible
        # (SOUN H1-2025: prior FYTD operating income +$50M included a
        # +$144.7M earnout-reversal gain → current FYTD YoY -231.8% read
        # as a collapse when the base was the distortion). Cross-reference
        # the fix-#1 one-time registry on the PRIOR-year FYTD period
        # metric (the quarterly companion runs the full deriver pipeline,
        # so one_time_items_pretax is already income-signed there: positive
        # = net gain INFLATING the base):
        #   op-level impact = one_time_items_pretax - debt-extinguishment
        #                     (extinguishment bridges net income only)
        #   NI-level impact = one_time_items_pretax
        # Flag when either exceeds 5% of prior FYTD revenue, in EITHER
        # direction (depressed bases flatter the current YoY just as
        # inflated bases depress it).
        #
        # Review #8 extension: the flag used to prescribe "compare
        # ex-item figures" but the annual 'One-Time Items & Adjusted
        # View' section cannot answer the FYTD question (annual periods
        # only) — so the ex-one-time prior base is computed here
        # (ex = reported − impact; the income-signed registry means
        # gains subtract, charges add back). The CURRENT FYTD is
        # scanned symmetrically: stripping only the prior base still
        # misleads when the current FYTD contains its own material
        # one-time items (SOUN's contingent-consideration FV changes
        # recur).
        if prior_year is not None:
            _scan = self._one_time_scan(prior_year)
            _rev_p = prior_year.v("revenue")
            if _scan is not None and _rev_p:
                _op_impact = _scan["op_impact"]
                _ni_impact = _scan["ni_impact"]
                _thresh = 0.05 * abs(_rev_p)
                _op_bad = abs(_op_impact) > _thresh
                _ni_bad = abs(_ni_impact) > _thresh
                if _op_bad or _ni_bad:
                    out["prior_base_distorted"] = {
                        "op_income_impact": _op_impact,
                        "ni_income_impact": _ni_impact,
                        "threshold": _thresh,
                        "prior_revenue": _rev_p,
                    }
                    # Ex-one-time prior base — the figures the flag
                    # prescribes (SOUN: +$50.05M − $144.74M gain =
                    # −$94.69M, so the current −$65.97M FYTD is a
                    # $28.72M IMPROVEMENT, not the −231.8% collapse
                    # the raw YoY shows).
                    _p_oi = prior_year.v("operating_income")
                    if _p_oi is not None and _op_bad:
                        out["prior_base_distorted"].update(
                            {"prior_oi": _p_oi,
                             "prior_oi_ex": _p_oi - _op_impact})
                    _p_ni = prior_year.v("net_income")
                    _p_sh = prior_year.v("diluted_shares")
                    if _p_ni is not None and _ni_bad:
                        out["prior_base_distorted"].update(
                            {"prior_ni": _p_ni,
                             "prior_ni_ex": _p_ni - _ni_impact})
                        if _p_sh:
                            out["prior_base_distorted"].update(
                                {"prior_eps": _p_ni / _p_sh,
                                 "prior_eps_ex": (_p_ni - _ni_impact) / _p_sh})
                    # Symmetric current-FYTD scan: ex-item values only
                    # for the levels that are material on the current
                    # side too.
                    _c_scan = self._one_time_scan(latest)
                    _rev_c = latest.v("revenue")
                    if _c_scan is not None and _rev_c:
                        _c_thresh = 0.05 * abs(_rev_c)
                        _c_op_bad = abs(_c_scan["op_impact"]) > _c_thresh
                        _c_ni_bad = abs(_c_scan["ni_impact"]) > _c_thresh
                        if _c_op_bad or _c_ni_bad:
                            _cur = {"op_income_impact": _c_scan["op_impact"],
                                    "ni_income_impact": _c_scan["ni_impact"]}
                            _c_oi = latest.v("operating_income")
                            if _c_oi is not None and _c_op_bad:
                                _cur.update(
                                    {"current_oi": _c_oi,
                                     "current_oi_ex":
                                         _c_oi - _c_scan["op_impact"]})
                            _c_ni = latest.v("net_income")
                            _c_sh = latest.v("diluted_shares")
                            if _c_ni is not None and _c_ni_bad:
                                _cur.update(
                                    {"current_ni": _c_ni,
                                     "current_ni_ex":
                                         _c_ni - _c_scan["ni_impact"]})
                                if _c_sh:
                                    _cur.update(
                                        {"current_eps": _c_ni / _c_sh,
                                         "current_eps_ex":
                                             (_c_ni - _c_scan["ni_impact"])
                                             / _c_sh})
                            out["prior_base_distorted"]["current_distorted"] = _cur
                    _label_key = {lbl: key for lbl, key in self._QUARTERLY_FLOW_KEYS}
                    for r in out["flow"]:
                        _key = _label_key.get(r["label"])
                        if _key == "operating_income" and _op_bad:
                            r["prior_distorted"] = True
                        elif _key == "net_income" and _ni_bad:
                            r["prior_distorted"] = True
                    if out.get("eps") is not None and _ni_bad:
                        out["eps"]["prior_distorted"] = True

        for label, key, kind in self._QUARTERLY_BALANCE_KEYS:
            val = latest.v(key)
            if val is not None:
                out["balance"].append({"label": label, "value": val, "kind": kind})

        # Single net_debt definition — same as derive_net_debt in fin_metrics:
        # (total_debt + operating_lease_liabilities) - (cash + all securities).
        # The quarterly series already has net_debt computed by the derivers.
        _nd = latest.v("net_debt")
        if _nd is not None:
            out["net_debt"] = _nd

        # ── TTM flows: latest annual + current YTD - prior-year YTD ──
        # Period-mixing fix (2026-10-26): headline ratios are anchored to
        # the latest ANNUAL period; this TTM block gives the report a
        # current-dated view (annual analyzers only). Valid only when the
        # annual series' latest period is the fiscal year that the latest
        # 10-Q extends - the annual period end must fall within ~5 months
        # after the prior-year comparator's period end, otherwise the
        # arithmetic would stitch unrelated fiscal years.
        if not self._quarterly:
            a_series = self._get_metrics_series()
            annual_pm = a_series[0] if a_series else None
            if annual_pm is not None and prior_year is not None:
                _ann_end = _as_date(annual_pm.record.period_end)
                _py_end = _as_date(prior_year.record.period_end)
                if 0 < (_ann_end - _py_end).days <= 160:
                    ttm_vals: Dict[str, float] = {}
                    for _label, _key in list(self._QUARTERLY_FLOW_KEYS) + [
                            ("EBITDA", "ebitda"),
                            ("Operating Cash Flow", "operating_cash_flow")]:
                        _ann_v = annual_pm.v(_key)
                        _ytd = latest.v(_key)
                        _ytd_p = prior_year.v(_key)
                        if None in (_ann_v, _ytd, _ytd_p):
                            continue
                        ttm_vals[_key] = _ann_v + _ytd - _ytd_p
                        out["ttm"].append({
                            "label": _label, "key": _key,
                            "ttm": ttm_vals[_key],
                            "annual": _ann_v, "ytd": _ytd, "ytd_prior": _ytd_p,
                        })
                    out["ttm_basis"] = {
                        "annual_period_end": str(_ann_end),
                        "ytd_period_end": str(latest_d),
                        "prior_ytd_period_end": str(_py_end),
                    }
                    _eq = latest.v("stockholders_equity")
                    _ta = latest.v("total_assets")
                    _rev = ttm_vals.get("revenue")
                    _ni = ttm_vals.get("net_income")
                    _ebitda = ttm_vals.get("ebitda")
                    if _ni is not None and _eq:
                        out["ttm_ratios"]["roe"] = _ni / _eq
                    if _ni is not None and _ta:
                        out["ttm_ratios"]["roa"] = _ni / _ta
                    if _ni is not None and _rev:
                        out["ttm_ratios"]["net_margin"] = _ni / _rev
                    if _nd is not None and _ebitda:
                        out["ttm_ratios"]["net_debt_to_ebitda"] = _nd / _ebitda

        return out

    # ═══════════════════════════════════════════════════════════════════
    # Multi-Year Key Metrics (4-year trend table)
    # ═══════════════════════════════════════════════════════════════════

    @cached_method(copy_on_hit=True)
    def get_key_metrics_multi_year(self, years: int = 4) -> pd.DataFrame:
        """
        Extract key financial metrics across multiple fiscal years from
        XBRLS-stitched statements.

        Returns a pivoted DataFrame with one row per metric and one column
        per fiscal-year end date (most-recent first), plus a ``YoY Change``*
        column for each consecutive pair of years.

        Parameters
        ----------
        years : int
            Number of fiscal years to include (default 4).

        Returns
        -------
        DataFrame — Metric × [Year1, Year2, …, YoY1, YoY2, …]
        """

        # ── P0.2 (2026-10-27, issue #2): the trend block consumes the SAME
        # typed metric series as the headline block (_get_metrics_series →
        # FactsCatalog). The previous independent label-substring search
        # missed issuer-specific label wordings — URG's 'Sales',
        # 'Operating profit (loss)', 'Net cash provided by (used in)
        # operating activities' and 'Purchase of capital assets' — leaving
        # 9 of 15 trend rows N/A while the typed path resolved every one of
        # them. One extraction path, one answer: the headline and trend
        # blocks can no longer disagree.
        series = self._get_metrics_series()
        if not series:
            return pd.DataFrame()

        # (display_name, typed concept) — None means derived in this block
        # from typed leaves (EPS = net_income / diluted_shares).
        trend_concepts: List[Tuple[str, Optional[str]]] = [
            ("Revenue", "revenue"),
            ("Operating Income", "operating_income"),
            ("Net Income", "net_income"),
            ("Gross Profit", "gross_profit"),
            ("EPS (Diluted)", None),
            ("Total Assets", "total_assets"),
            ("Total Liabilities", "total_liabilities"),
            ("Stockholders Equity", "stockholders_equity"),
            ("Current Assets", "current_assets"),
            ("Current Liabilities", "current_liabilities"),
            ("Operating Cash Flow", "operating_cash_flow"),
            ("Capital Expenditures", "capital_expenditures"),
            ("Pretax Income", "pretax_income"),
            ("Cash Taxes Paid", "cash_paid_for_taxes"),
        ]

        all_date_cols: List[str] = [pm.record.period_end for pm in series[:years]]
        if not all_date_cols:
            return pd.DataFrame()

        # ── Extract each metric for each period from the typed series ──
        rows: List[dict] = []

        for metric_name, concept in trend_concepts:
            row_data: Dict[str, Any] = {"Metric": metric_name}
            for pm in series[:years]:
                if concept is not None:
                    row_data[pm.record.period_end] = pm.v(concept)
                else:  # EPS (Diluted): net_income / diluted_shares
                    ni, sh = pm.v("net_income"), pm.v("diluted_shares")
                    row_data[pm.record.period_end] = (
                        ni / sh if (ni is not None and sh) else None)
            rows.append(row_data)

        result = pd.DataFrame(rows)

        # ── Compute Free Cash Flow = OCF − |CapEx| ──
        metric_col = "Metric"
        if metric_col in result.columns:
            ocf_mask = result[metric_col] == "Operating Cash Flow"
            capex_mask = result[metric_col] == "Capital Expenditures"
            if ocf_mask.any() and capex_mask.any():
                ocf_vals = result.loc[ocf_mask, all_date_cols].iloc[0]
                capex_vals = result.loc[capex_mask, all_date_cols].iloc[0]
                fcf_row: Dict[str, Any] = {"Metric": "Free Cash Flow"}
                for dc in all_date_cols:
                    ocf = _to_float(ocf_vals.get(dc))
                    capex = _to_float(capex_vals.get(dc))
                    if ocf is not None and capex is not None:
                        fcf_row[dc] = ocf - abs(capex)
                    else:
                        fcf_row[dc] = None
                result = pd.concat([result, pd.DataFrame([fcf_row])], ignore_index=True)

        # ── Add YoY change (%) columns ──
        for i in range(len(all_date_cols) - 1):
            curr_col = all_date_cols[i]
            prev_col = all_date_cols[i + 1]
            yoy_col = f"YoY {curr_col[:4]}"
            result[yoy_col] = result.apply(
                lambda row: (
                    round(_yoy_change(row.get(curr_col), row.get(prev_col)), 1)
                    if row.get(curr_col) is not None and row.get(prev_col) is not None
                    else None
                ),
                axis=1,
            )

        # ── Shorten column headers to fiscal-year labels ──
        rename_map = {}
        for dc in all_date_cols:
            short = str(dc)[:10]  # YYYY-MM-DD
            rename_map[dc] = short
        result = result.rename(columns=rename_map)

        # ── P0.2: cross-check the trend block against the typed metrics ──
        # series (the headline path). Any concept that resolves on both
        # paths must agree within REL_TOLERANCE or DataInconsistencyError
        # is raised, naming both source paths.
        try:
            series = self._get_metrics_series()
            if series:
                checks = [
                    ("current_assets", "Current Assets"),
                    ("current_liabilities", "Current Liabilities"),
                    ("total_assets", "Total Assets"),
                    ("total_liabilities", "Total Liabilities"),
                    ("stockholders_equity", "Stockholders Equity"),
                    ("operating_cash_flow", "Operating Cash Flow"),
                    ("capital_expenditures", "Capital Expenditures"),
                    ("revenue", "Revenue"),
                    ("net_income", "Net Income"),
                ]
                # Cross-check EVERY period present in the typed series, not
                # just the latest, so multi-year disagreements surface too.
                for pm in series:
                    for concept, metric_name in checks:
                        mv = pm.m.get(concept)
                        if mv is None or mv.value is None:
                            continue
                        col = next((c for c in result.columns
                                    if str(c)[:10] == mv.period_end), None)
                        if col is None:
                            continue
                        rows_ = result[result["Metric"] == metric_name]
                        if rows_.empty:
                            continue
                        row_val = _to_float(rows_.iloc[0].get(col))
                        if row_val is None:
                            continue
                        cross_check_series(
                            concept,
                            "get_key_metrics_multi_year (trend block)",
                            {mv.period_end: row_val},
                            "_get_metrics_series (typed headline block)",
                            {mv.period_end: mv.value})
        except DataInconsistencyError:
            raise
        except Exception as e:  # cross-check itself failed to run; skip
            logger.debug("Multi-year cross-check skipped: %s", e)

        return result.copy()

    # ═══════════════════════════════════════════════════════════════════
    # Alerts
    # ═══════════════════════════════════════════════════════════════════


    # ═══════════════════════════════════════════════════════════════════
    # Peer Comparison
    # ═══════════════════════════════════════════════════════════════════

    def compare_peers(self, peer_tickers: List[str]) -> pd.DataFrame:
        """
        Compare this company against peer companies on key metrics.

        Parameters
        ----------
        peer_tickers : list[str]
            List of peer ticker symbols.

        Returns
        -------
        DataFrame with rows = metrics, columns = companies.
        """
        companies = [self._identifier] + list(peer_tickers)
        all_metrics: Dict[str, dict] = {}
        peer_p0: Dict[str, list] = {}

        peer_summaries: Dict[str, Dict[str, Any]] = {}
        # Cheap per-company values extracted while each analyzer is alive;
        # the analyzer itself is never retained (it carries a stitched graph).
        peer_period_end: Dict[str, str] = {}
        peer_ratios: Dict[str, List[Tuple[str, Any, str]]] = {}
        # Fix #6 (2026-10-29): per-company equity-base depression flag
        # (fin_metrics derives equity_base_depressed when book equity <
        # net income or ROE > 100% — e.g. ABBV's negative equity yields a
        # meaningless 15,367% ROE / 4,893x equity multiplier). Equity-based
        # percentile rows exclude flagged companies downstream.
        peer_equity_depressed: Dict[str, bool] = {}
        # 2026-10-31 (review #6, item 7): per-company latest revenue
        # for the scale-mismatch flag (target vs peer > 10x either
        # way — PLTR $4.5B vs SOUN $168M).
        peer_revenues: Dict[str, Optional[float]] = {}

        @in_phase("peer")
        def _peer_snapshot(ticker):
            """Full peer pipeline for one company (constructed in a pool
            worker for peers; the target itself stays on this thread).

            Must mirror the previous serial per-ticker block exactly; the
            only difference is that results are returned instead of being
            written to the surrounding dicts (2026-11-10).
            """
            analyzer = (self if ticker == self._identifier
                        else StockFinancialAnalyzer(ticker, periods=min(self._periods, 3)))
            try:
                metrics = analyzer.get_key_metrics()
                m = dict(zip(metrics["Metric"], metrics["Value"])) if not metrics.empty else {}
            except Exception as e:
                logger.debug("Could not get metrics for %s: %s", ticker, e)
                m = {}

            # Item 2 (CHK14): every company in the peer table — target AND
            # peers — runs its own FULL P0 invariant suite (growth table
            # included). Failures are deduplicated, kept on
            # last_peer_checks / last_peer_checks_summary and rendered in
            # the report's Data Quality & Governance section ONLY — never
            # printed, logged, or used to overwrite a metric cell: the raw
            # value always renders in the table below.
            try:
                growth_df = analyzer.get_growth_metrics()
                checks = checks_report_block(
                    analyzer._get_metrics_series(), entity=ticker,
                    growth_table=growth_df.to_dict("records") if not growth_df.empty else None)
                failures = dedupe_failures(checks["failures"])
            except Exception as _pe:
                logger.debug("P0 checks unavailable for %s: %s", ticker, _pe)
                checks = {"failures": [], "skipped": [], "passed": 0, "total": 0}
                failures = []

            _pser = []
            try:
                _pser = analyzer._get_metrics_series()
                _pflag = _pser[0].v("equity_base_depressed") if _pser else None
                depressed = bool(_pflag)
                revenue = _pser[0].v("revenue") if _pser else None
            except Exception:
                depressed = False
                revenue = None

            # Values the comparison table needs from this analyzer, extracted
            # here so the analyzer (and its stitched graph) can be dropped as
            # soon as this pipeline returns. ``get_ratios`` reads only the
            # memoized metrics series — none of the ``last_peer_*`` state set
            # later — so computing it now is byte-identical to the old
            # post-loop call.
            try:
                period_end = str(_pser[0].record.period_end) if _pser else "N/A"
            except Exception:
                period_end = "N/A"

            try:
                ratios_df = analyzer.get_ratios()
            except Exception as e:
                logger.debug("Could not get ratios for %s: %s", ticker, e)
                ratios_df = pd.DataFrame()

            ratios = [
                (rrow.get("Ratio", ""), rrow.get("Value"), rrow.get("Unit", "ratio"))
                for _, rrow in ratios_df.iterrows()
            ] if not ratios_df.empty else []

            return (ticker, m, checks, failures, depressed, revenue,
                    period_end, ratios)

        # Peer pipelines are independent (Company load + XBRLS stitch +
        # metric derivation), but each one's live graph is ~130 MB. The
        # default fan-out is two workers (SFA_PEER_WORKERS), so at most two
        # graphs are live at once; results are consumed in input order, so
        # the table is byte-identical to the serial loop. The target runs
        # first on this thread. Construction failures still propagate exactly
        # as they did in the serial loop.
        _peer_snapshots = itertools.chain(
            [_peer_snapshot(self._identifier)],
            _parallel_ordered(
                _peer_snapshot,
                [t for t in companies if t != self._identifier],
                workers=_PEER_WORKERS,
                # Align batches with the worker count so "batch consumed"
                # below really means "no worker is still using a graph".
                batch_size=_PEER_WORKERS))

        _peers_consumed = 0
        for (ticker, m, checks, failures, depressed, revenue,
             period_end, ratios) in _peer_snapshots:
            peer_p0[ticker] = failures
            peer_summaries[ticker] = checks
            all_metrics[ticker] = m
            peer_equity_depressed[ticker] = depressed
            peer_revenues[ticker] = revenue
            peer_period_end[ticker] = period_end
            peer_ratios[ticker] = ratios
            # The analyzer that produced this snapshot is already gone; what
            # remains pinned is its stitched graph. Release it before the
            # next batch allocates more. With N workers the pool is idle only
            # once the last item of an N-peer batch has been consumed; a
            # serialized run keeps the old per-peer release.
            if ticker != self._identifier:
                _peers_consumed += 1
                if (_PEER_WORKERS == 1
                        or _peers_consumed % _PEER_WORKERS == 0):
                    _release_peer_graph()
        if _PEER_WORKERS > 1 and _peers_consumed % _PEER_WORKERS:
            # Tail batch smaller than the worker count: its pool is idle now.
            _release_peer_graph()

        # Expose the per-company P0 outcome for callers (the table shape is
        # unchanged; the checks travel with the snapshot, not the analyzer).
        self.last_peer_checks = peer_p0
        self.last_peer_checks_summary = peer_summaries

        # Expose the per-company equity-depression flags for the percentile
        # computation and the peer-table renderer (Fix #6, 2026-10-29).
        self.last_peer_equity_depressed = peer_equity_depressed

        # 2026-10-31 (review #6, item 7): scale-mismatch flags — peers whose
        # revenue is >10x (or <1/10x) the target are excluded from the
        # peer-relative percentiles and footnoted in the peer table.
        _tgt_rev = peer_revenues.get(self._identifier)
        peer_scale_mismatched: Dict[str, bool] = {}
        if _tgt_rev:
            for _tk, _rv in peer_revenues.items():
                peer_scale_mismatched[_tk] = bool(
                    _tk != self._identifier and _rv
                    and (_rv > 10 * _tgt_rev or _rv < _tgt_rev / 10))
        self.last_peer_scale_mismatched = peer_scale_mismatched

        # Build comparison DataFrame
        all_metric_names: set = set()
        for m in all_metrics.values():
            all_metric_names.update(m.keys())

        rows: List[dict] = []

        # ── Period end row: shows each company's latest fiscal year end ──
        period_end_row = {"Metric": "Period End (latest 10-K)"}
        for ticker in companies:
            period_end_row[ticker] = peer_period_end.get(ticker, "N/A")
        rows.append(period_end_row)

        # ── Ratio rows: margins, ROE, etc. (scale-free comparison) ──
        ratio_data: Dict[str, Dict[str, Any]] = {}
        for ticker in companies:
            for rname, rval, runit in peer_ratios.get(ticker, []):
                if rname not in ratio_data:
                    ratio_data[rname] = {"Metric": rname, "_unit": runit}
                ratio_data[rname][ticker] = rval

        # Sort ratio rows by category order: profitability, liquidity, solvency, efficiency, cash flow
        _ratio_order = [
            "Gross Margin", "Operating Margin", "Net Margin", "EBITDA Margin",
            "ROA (Return on Assets)", "ROE (Return on Equity)",
            "ROIC (Gross)", "ROIC (Net)",
            "Current Ratio", "Quick Ratio", "Cash Ratio",
            "Liabilities to Assets", "Debt to Assets", "Debt to Equity",
            "Net Debt to EBITDA", "Interest Coverage",
            "Asset Turnover", "Equity Multiplier",
            "FCF Margin", "Operating CF / Net Income", "CapEx / Revenue",
            "DSO (days)", "DIO (days)", "DPO (days)",
            "Cash Conversion Cycle (days)",
        ]
        for rname in _ratio_order:
            if rname in ratio_data:
                rows.append(ratio_data[rname])
        # Any remaining ratios not in the order list
        for rname, rdata in sorted(ratio_data.items()):
            if rname not in _ratio_order:
                rows.append(rdata)

        for metric in sorted(all_metric_names):
            row = {"Metric": metric}
            for ticker in companies:
                row[ticker] = all_metrics.get(ticker, {}).get(metric)
            rows.append(row)

        return pd.DataFrame(rows)

    def to_llm_text(self, peers: Optional[List[str]] = None,
                    include_quarterly: bool = True,
                    years: Optional[int] = None) -> str:
        """
        Generate the complete LLM-friendly financial-health report.

        Rendering lives in :mod:`fin_report` (:func:`render_report`):
        one render_* function per report section, shared formatting
        helpers, and a thin orchestrator that gathers every input once.
        This method is the stable entry point —
        ``analyzer.to_llm_text(peers=...)`` behaves exactly as before.

        Parameters
        ----------
        peers : list[str], optional
            Peer tickers for the comparison section (e.g. ["MSFT", "NVDA"]).
            When None/empty, a business-matched set from
            ``fin_report.DEFAULT_PEER_SETS`` is used if one is defined for
            the ticker.
        include_quarterly : bool, optional
            When True (default), add a "Latest Quarterly Update" section
            from the most recent 10-Q whenever that data is more recent
            than the annual series.
        years : int, optional
            Number of fiscal years in the Key Financial Metrics trend
            table. Defaults to 4 (the historical value).
        """
        return render_report(self, peers=peers, include_quarterly=include_quarterly,
                             years=years)

    def to_llm_json(self, peers: Optional[List[str]] = None,
                    include_quarterly: bool = True,
                    years: Optional[int] = None,
                    price: Optional[float] = None,
                    price_as_of: Optional[str] = None,
                    price_source: Optional[str] = None) -> Dict[str, Any]:
        """
        Structured fundamentals JSON (schema fundamentals_v1).

        The machine-generated counterpart of :meth:`to_llm_text`: the
        same cached accessors, gathered once, emitted as a typed dict —
        statement and ratio series with units and null reasons, the
        latest 10-Q / TTM update, ratio benchmarks, peer comparison,
        insider (Form 4) and institutional (13F) activity, alerts, the
        P0 consistency-check outcome and mechanically derivable
        validation flags. Monetary amounts stay in the issuer's
        reporting currency, full precision; ratios/margins/growth are
        fractions. Rendering lives in :func:`fin_report.build_json_report`.

        Parameters
        ----------
        peers : list[str], optional
            Peer tickers (same defaulting as :meth:`to_llm_text`).
        include_quarterly : bool, optional
            Include the latest 10-Q / TTM block when newer than annual.
        years : int, optional
            Width of the annual series (default 4).
        price, price_as_of, price_source : optional
            When supplied (USD filers), valuation_inputs carries the
            derived market cap / enterprise value next to the
            cover-page share count.

        Returns
        -------
        dict — json.dumps it, or call :meth:`to_llm_json_text`.
        """
        return build_json_report(self, peers=peers,
                                 include_quarterly=include_quarterly,
                                 years=years, price=price,
                                 price_as_of=price_as_of,
                                 price_source=price_source)

    def to_llm_json_text(self, **kwargs) -> str:
        """``to_llm_json(...)`` rendered as an indented JSON string."""
        return render_json_text(self, **kwargs)

    # ═══════════════════════════════════════════════════════════════════
    # Utility
    # ═══════════════════════════════════════════════════════════════════

    @staticmethod
    def clear_all_cache() -> None:
        """Clear the entire cache."""
        _cache.clear()

    def __repr__(self) -> str:
        name = _safe_get(self._company, "name", self._identifier)
        return f"StockFinancialAnalyzer(ticker={self._identifier}, name='{name}', periods={self._periods}, quarterly={self._quarterly})"

    def __str__(self) -> str:
        return self.__repr__()
