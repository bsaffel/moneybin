"""OFX provider — ingests OFX/QFX/QBO files into raw.ofx_* tables.

``OFXExtractor`` is lazy-loaded so that importing a neighbor module does
not pull in polars and ofxparse, which would slow every CLI start
(``tests/moneybin/test_cli/test_cold_start.py``).
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from moneybin.extractors.ofx.extractor import OFXExtractor

__all__ = ["OFXExtractor"]


def __getattr__(name: str) -> Any:
    if name == "OFXExtractor":
        from moneybin.extractors.ofx.extractor import OFXExtractor

        return OFXExtractor
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
