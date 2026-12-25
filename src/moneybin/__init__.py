"""MoneyBin: Personal financial data aggregation and analysis tool.

This package provides secure, local-first financial data management with support for:
- Plaid API integration for bank account data
- DuckDB-based analytics and storage
- SQLMesh transformations for data modeling
- Modern CLI interface for all operations

All financial data is stored locally with user-controlled encryption and backup.
"""

import os
from typing import Any

# MoneyBin promises no telemetry and no update checks. SQLMesh reports usage and
# FastMCP asks PyPI for its latest version unless told not to, and each reads its
# switch once, when first imported. Setting both here comes before either, on
# every entry point. Assigned, not defaulted: the environment can't undo it.
os.environ["SQLMESH__DISABLE_ANONYMIZED_ANALYTICS"] = "true"
os.environ["FASTMCP_CHECK_FOR_UPDATES"] = "off"

# The PyPI distribution name; the import package and CLI stay `moneybin`.
DISTRIBUTION_NAME = "moneybin-finance"


def __getattr__(name: str) -> Any:
    # Single-source the version from installed distribution metadata (same as
    # cli.main.get_version), rather than a literal that drifts from pyproject on
    # a release bump. Lazy via PEP 562 so `import moneybin` pays nothing unless
    # `moneybin.__version__` is actually read — keeps the cold-start path light.
    if name == "__version__":
        import importlib.metadata

        return importlib.metadata.version(DISTRIBUTION_NAME)
    raise AttributeError(f"module {__name__!r} has no attribute {name}")
