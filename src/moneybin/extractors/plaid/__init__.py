"""Plaid provider — ingests PlaidSyncDataResponse payloads into raw.plaid_* tables.

``PlaidExtractor`` is lazy-loaded so that importing the package does not
pull in polars.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from moneybin.extractors.plaid.extractor import PlaidExtractor

__all__ = ["PlaidExtractor"]


def __getattr__(name: str) -> Any:
    if name == "PlaidExtractor":
        from moneybin.extractors.plaid.extractor import PlaidExtractor

        return PlaidExtractor
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
