"""V089 renames the source's account key in every imported raw table."""

from __future__ import annotations

import importlib
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import duckdb
import pytest

import moneybin.database as db_module
from moneybin.database import Database
from moneybin.services.import_request import ImportRequest
from moneybin.services.import_service import ImportService
from tests.moneybin.migration_helpers import column_exists, run_migration
from tests.moneybin.test_alpha_baseline import (
    KEY,
    _as_ladder,  # pyright: ignore[reportPrivateUsage]  # shared ladder helper
    _open,  # pyright: ignore[reportPrivateUsage]  # shared ladder helper
)

_V089: Any = importlib.import_module(
    "moneybin.sql.migrations.V089__rename_raw_source_account_key"
)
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
_KEYS = ("000011112222", "everyday-checking", "tok_9fK2")
_MANUAL = ("manual_transactions", "manual_investment_transactions")
_FILLERS = {
    "UUID": "uuid()",
    "JSON": "'{}'",
    "DATE": "DATE '2026-01-01'",
    "TIMESTAMP WITH TIME ZONE": "TIMESTAMPTZ '2026-01-01 00:00:00+00'",
}


@pytest.fixture()
def store() -> MagicMock:
    mock = MagicMock()
    mock.get_key.return_value = KEY
    return mock


def _restore_old_names(db: Database) -> None:
    for table in _TABLES:
        db.execute(
            f"ALTER TABLE raw.{table} RENAME COLUMN source_account_key TO account_id"
        )


def _seed_row(db: Database, table: str, key: str) -> None:
    """One row with ``key`` in each required text column, so primary keys differ."""
    columns = db.execute(
        "SELECT column_name, data_type FROM duckdb_columns() "
        "WHERE schema_name = 'raw' AND table_name = ? "
        "AND (NOT is_nullable OR column_name = 'account_id') ORDER BY column_index",
        [table],
    ).fetchall()
    values = [
        f"'{key}'" if kind == "VARCHAR" else _FILLERS.get(kind, "1")
        for _, kind in columns
    ]
    db.execute(
        f"INSERT INTO raw.{table} ({', '.join(str(c[0]) for c in columns)}) "  # noqa: S608  # catalog names and fixed test literals
        f"VALUES ({', '.join(values)})"
    )


def _old_profile(path: Path, store: MagicMock) -> None:
    """A profile as an earlier version left it: old names, no V089 stamp."""
    _open(path, store, upgrade=True).close()  # records the installed version
    db = _open(path, store)
    _as_ladder(db)
    _restore_old_names(db)
    for table in _TABLES:
        for key in _KEYS:
            _seed_row(db, table, key)
    db.close()


def test_upgrade_renames_all_tables_and_keeps_rows_and_keys(
    tmp_path: Path, store: MagicMock
) -> None:
    path = tmp_path / "old.duckdb"
    _old_profile(path, store)

    db = _open(path, store, upgrade=True)
    try:
        for table in _TABLES:
            assert not column_exists(db, "raw", table, "account_id"), table
            assert db.execute(
                f"SELECT source_account_key FROM raw.{table} ORDER BY 1"  # noqa: S608  # fixed table list
            ).fetchall() == [(key,) for key in _KEYS]
            with pytest.raises(duckdb.ConstraintException):
                db.execute(f"INSERT INTO raw.{table} SELECT * FROM raw.{table}")  # noqa: S608  # fixed table list
        for table in _MANUAL:
            assert column_exists(db, "raw", table, "account_id"), table
    finally:
        db.close()


def test_read_only_open_upgrades_first(
    tmp_path: Path, store: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "old.duckdb"
    _old_profile(path, store)

    settings = MagicMock()
    settings.database.path = path
    settings.database.no_auto_upgrade = False
    monkeypatch.setattr(db_module, "get_settings", lambda: settings)
    monkeypatch.setattr(db_module, "SecretStore", lambda: store)
    with db_module.get_database(read_only=True) as db:
        assert column_exists(db, "raw", "ofx_accounts", "source_account_key")


def test_fresh_profile_and_second_run_change_nothing(db: Database) -> None:
    before = db.execute("SELECT * FROM duckdb_columns() ORDER BY ALL").fetchall()
    run_migration(db, _V089.migrate)
    run_migration(db, _V089.migrate)
    assert (
        db.execute("SELECT * FROM duckdb_columns() ORDER BY ALL").fetchall() == before
    )


def test_reimport_after_upgrade_adds_no_transactions(
    db: Database, tmp_path: Path
) -> None:
    """The key's value and the ids built from it do not depend on its column name."""
    path = tmp_path / "statement.csv"
    path.write_text(
        "Date,Description,Amount\n"
        "2026-01-02,Corner Coffee,-4.50\n"
        "2026-01-03,Grocer,-31.20\n"
        "2026-01-04,Payroll,1200.00\n"
    )

    def ids() -> list[tuple[object, ...]]:
        return db.execute(
            "SELECT transaction_id, source_account_key "
            "FROM raw.tabular_transactions ORDER BY ALL"
        ).fetchall()

    ImportService(db).import_file(
        path, ImportRequest(new_account="checking", confirm=True), refresh=False
    )
    before = ids()
    assert len(before) == 3

    _restore_old_names(db)
    run_migration(db, _V089.migrate)
    ((account_id,),) = db.execute("SELECT account_id FROM app.account_links").fetchall()
    ImportService(db).import_file(
        path,
        ImportRequest(account=account_id, confirm=True, force=True),
        refresh=False,
    )
    assert ids() == before
