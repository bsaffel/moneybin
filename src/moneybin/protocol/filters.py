"""The filters that lists share, each named and described once.

The terminal options in ``cli/filters.py`` and the AI tool parameters in
``mcp/filters.py`` are both built from these, so a list cannot name or describe
a shared filter its own way. ``tests/moneybin/test_mcp/test_shared_filters.py``
fails when one does.

Plain constants with no framework import: every CLI start loads this module.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class SharedFilter:
    """One filter's AI tool parameter, terminal option and meaning."""

    parameter: str
    option: str
    help: str


ACCOUNT = SharedFilter("account", "--account", "Account name, handle or id")
SECURITY = SharedFilter(
    "security", "--security", "Security ticker, CUSIP, ISIN, name or id"
)
START = SharedFilter("start", "--from", "Start date YYYY-MM-DD, inclusive")
END = SharedFilter("end", "--to", "End date YYYY-MM-DD, inclusive")
MIN_AMOUNT = SharedFilter(
    "min_amount", "--min-amount", "Lowest signed amount, inclusive; expenses < 0"
)
MAX_AMOUNT = SharedFilter(
    "max_amount", "--max-amount", "Highest signed amount, inclusive; expenses < 0"
)
LIMIT = SharedFilter("limit", "--limit", "Maximum rows to return")
INCLUDE_ARCHIVED = SharedFilter(
    "include_archived", "--include-archived", "Include archived items"
)
