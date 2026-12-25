"""Rename the source's own account key in imported raw tables to ``source_account_key``.

It was called ``account_id``, the name of MoneyBin's canonical id everywhere
else. No-op where ``init_schemas`` made the table with the new column. The
``raw.manual_*`` tables hold the canonical id and keep ``account_id``.
"""

from typing import Any

_TABLES = (
    "ofx_accounts",
    "ofx_balances",
    "ofx_transactions",
    "plaid_accounts",
    "plaid_balances",
    "plaid_investment_holding_lots",
    "plaid_investment_holdings",
    "plaid_investment_transactions",
    "plaid_transactions",
    "simplefin_accounts",
    "simplefin_balances",
    "simplefin_transactions",
    "tabular_accounts",
    "tabular_transactions",
)


def migrate(conn: Any) -> None:
    """Rename each column that still has its old name."""
    for table in _TABLES:
        has_old = conn.execute(
            """
            SELECT 1 FROM duckdb_columns()
            WHERE schema_name = 'raw' AND table_name = ?
              AND column_name = 'account_id'
            """,
            [table],
        ).fetchone()
        if has_old:
            conn.execute(
                f"ALTER TABLE raw.{table} RENAME COLUMN account_id TO source_account_key"
            )
