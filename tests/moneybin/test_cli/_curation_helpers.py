"""Shared helpers for transaction-curation CLI tests.

Provides ``make_curation_db`` to build a Database with core + app tables and
one seeded transaction (T1), and ``patch_db`` to redirect ``get_database``
in all CLI command modules to return that database.
"""

from __future__ import annotations

from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from moneybin.database import Database
from tests.moneybin.db_helpers import (
    add_user_categories,
    create_core_tables_raw,
    link_dim_accounts,
)


def make_curation_db(tmp_path: Path) -> Database:
    """Build a curation Database with core tables, A1 account, T1 txn, and Food."""
    mock_store = MagicMock()
    mock_store.get_key.return_value = "test-encryption-key-256bit-placeholder"
    database = Database(
        tmp_path / "curation.duckdb",
        secret_store=mock_store,
        no_auto_upgrade=True,
        read_only=False,
    )
    create_core_tables_raw(database.conn)
    database.conn.execute(
        "INSERT INTO core.dim_accounts (account_id) VALUES (?)", ["A1"]
    )
    link_dim_accounts(database)
    add_user_categories(database, "Food")
    database.conn.execute(
        """
        INSERT INTO core.fct_transactions (
            transaction_id, account_id, transaction_date, amount,
            amount_absolute, transaction_direction, description,
            transaction_type, is_pending, currency_code, source_type,
            source_extracted_at, loaded_at,
            transaction_year, transaction_month, transaction_day,
            transaction_day_of_week, transaction_year_month,
            transaction_year_quarter
        ) VALUES (
            'T1', 'A1', '2026-04-10', -100.00, 100.00, 'expense',
            'Test Txn', 'DEBIT', false, 'USD', 'ofx',
            '2026-04-10', CURRENT_TIMESTAMP,
            2026, 4, 10, 3, '2026-04', '2026-Q2'
        )
        """  # test input, not executing SQL
    )
    return database


def patch_db(monkeypatch: pytest.MonkeyPatch, database: Database) -> None:
    """Patch ``get_database`` in all CLI command modules to return ``database``.

    Each command module imports ``get_database`` at module level, so we must
    patch the reference in each module's namespace rather than the source.
    """
    command_modules = [
        "moneybin.cli.commands.transactions.notes",
        "moneybin.cli.commands.transactions.audit",
        "moneybin.cli.commands.transactions.create",
        "moneybin.cli.commands.transactions.tags",
        "moneybin.cli.commands.transactions.splits",
        "moneybin.cli.commands.import_labels",
        "moneybin.cli.commands.system.audit",
        "moneybin.cli.commands.accounts",
        "moneybin.cli.commands.accounts.balance",
        "moneybin.cli.commands.reports",
        "moneybin.cli.commands.migrate",
        "moneybin.cli.commands.transactions.matches",
        "moneybin.cli.commands.review",
        "moneybin.cli.commands.transactions.categorize.auto",
        "moneybin.cli.commands.transactions.categorize.rules",
        "moneybin.cli.commands.system",
        "moneybin.cli.commands.privacy.grant",
        "moneybin.cli.commands.privacy.revoke",
        "moneybin.cli.commands.privacy.revoke_all",
        "moneybin.cli.commands.privacy.status",
    ]

    @contextmanager
    def _noop_cm(*_args: object, **_kwargs: object) -> Generator[Database, None, None]:
        """Context manager that yields the shared database without closing it."""
        yield database

    for module in command_modules:
        try:
            monkeypatch.setattr(f"{module}.get_database", _noop_cm)
        except AttributeError:
            pass  # module not yet imported or doesn't use get_database at module level
