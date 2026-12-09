"""
Stmt_Analysis — SEC EDGAR financial-statement analysis engine (Steps 4-6).

Phase 5 (2026-11-23): a proper package with relative imports, replacing the
flat-module + dynamic-importlib loader. Public API is exposed lazily so
importing a leaf submodule (e.g. fin_metrics) does not drag in the heavy
edgartools chain.

    from tools.Stmt_Analysis import StockFinancialAnalyzer
"""

__all__ = ["StockFinancialAnalyzer", "release_memory"]


def __getattr__(name):
    if name == "StockFinancialAnalyzer":
        from .stock_financial_analyzer import StockFinancialAnalyzer
        return StockFinancialAnalyzer
    if name == "release_memory":
        from .stock_financial_analyzer import release_memory
        return release_memory
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
