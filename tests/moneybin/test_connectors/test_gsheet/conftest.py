"""Shared fixtures for gsheet adapter and service tests."""

from __future__ import annotations

from collections.abc import Generator
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from moneybin.connectors.gsheet.adapters.base import GSheetConnection
from moneybin.database import Database
from tests.moneybin.db_helpers import create_core_tables, link_dim_accounts


@pytest.fixture()
def in_memory_db(
    tmp_path: Path, mock_secret_store: MagicMock
) -> Generator[Database, None, None]:
    """Test Database with the full base schema (raw + app + core scaffolding)."""
    db_path = tmp_path / "gsheet_test.duckdb"
    database = Database(
        db_path, secret_store=mock_secret_store, no_auto_upgrade=True, read_only=False
    )
    # A connection can only be bound to an account that exists, which takes an
    # accepted link. Its origin is one no test's sheet uses.
    create_core_tables(database)
    database.execute(
        "INSERT INTO core.dim_accounts (account_id, account_name) "
        "VALUES ('acct_chase', 'Chase Checking'), ('acct_card', 'Card'), "
        "('acct_a', 'Account A'), ('acct_b', 'Account B'), ('acct_test', 'Test')"
    )
    link_dim_accounts(database)
    yield database
    database.close()


@pytest.fixture()
def sample_connection() -> GSheetConnection:
    """A transactions-adapter connection with a pinned Tiller-style mapping."""
    return GSheetConnection(
        connection_id="conn_abc123",
        spreadsheet_id="ss1",
        sheet_gid=12345,
        sheet_name="Transactions",
        workbook_name="Tiller Foundation",
        adapter="transactions",
        alias=None,
        account_id="acct_chase",
        account_name="Chase Checking",
        # column_mapping is source_header → dest_field (per base.py).
        column_mapping={
            "Date": "transaction_date",
            "Amount": "amount",
            "Description": "description",
            "Category": "category",
            "Account": "account_name",
        },
        header_signature=[
            "Date",
            "Description",
            "Category",
            "Amount",
            "Account",
            "Tags",
        ],
        date_format="%Y-%m-%d",
        sign_convention="negative_is_expense",
        number_format="us",
        skip_rows=0,
        skip_trailing_patterns=[],
        status="healthy",
        last_pull_at=None,
        last_pull_import_id=None,
        last_success_at=None,
        last_status_reason=None,
        consecutive_failure_count=0,
    )
