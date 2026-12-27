"""Imported raw tables call the source's own account key ``source_account_key``."""

from __future__ import annotations

import re

import pytest

from moneybin.database import Database
from moneybin.privacy.sql_query import allow_pdf_rows, execute_sql_query
from moneybin.privacy.taxonomy import INTERNAL_CRITICAL

_MASKED = (
    "ofx_accounts",
    "ofx_balances",
    "ofx_transactions",
    "pdf_balances",
    "simplefin_accounts",
    "simplefin_balances",
    "simplefin_transactions",
    "tabular_accounts",
    "tabular_transactions",
)
# Plaid's key is its own random token, never an account number, so raw shows it.
_READABLE = frozenset({
    "plaid_accounts",
    "plaid_balances",
    "plaid_transactions",
    "plaid_investment_transactions",
    "plaid_investment_holdings",
    "plaid_investment_holding_lots",
})
_KEY = "111122225678"


def _raw_tables_with(db: Database, column: str) -> set[str]:
    return {
        str(row[0])
        for row in db.execute(
            "SELECT table_name FROM duckdb_columns() "
            "WHERE schema_name = 'raw' AND column_name = ?",
            [column],
        ).fetchall()
    }


def _insert_key(db: Database, table: str) -> None:
    """One row holding the key, with a filler for every other required column."""
    columns = db.execute(
        "SELECT column_name, data_type FROM duckdb_columns() "
        "WHERE schema_name = 'raw' AND table_name = ? "
        "AND (NOT is_nullable OR column_name = 'source_account_key') "
        "ORDER BY column_index",
        [table],
    ).fetchall()
    fillers = {
        "VARCHAR": "'x'",
        "UUID": "uuid()",
        "JSON": "'{}'",
        "DATE": "DATE '2026-01-01'",
        "TIMESTAMP WITH TIME ZONE": "now()",
    }
    values = [
        f"'{_KEY}'" if name == "source_account_key" else fillers.get(kind, "1")
        for name, kind in columns
    ]
    db.execute(
        f"INSERT INTO raw.{table} ({', '.join(str(c[0]) for c in columns)}) "  # noqa: S608  # catalog names and fixed test literals
        f"VALUES ({', '.join(values)})"
    )


def test_only_manual_raw_tables_have_account_id(populated_db: Database) -> None:
    """Manual entry stores MoneyBin's own id; every import stores the source's."""
    assert _raw_tables_with(populated_db, "account_id") == {
        "manual_transactions",
        "manual_investment_transactions",
    }


def test_every_raw_source_account_key_is_masked_or_listed_as_readable(
    populated_db: Database,
) -> None:
    """An undeclared raw column is shown as stored, so each one needs a decision."""
    declared = {
        table
        for (schema, table), columns in INTERNAL_CRITICAL.items()
        if schema == "raw" and "source_account_key" in columns
    }
    assert declared == set(_MASKED)
    assert _raw_tables_with(populated_db, "source_account_key") == declared | _READABLE


@pytest.mark.parametrize("table", _MASKED)
@pytest.mark.parametrize("columns", ["source_account_key", "*"])
def test_sql_query_hides_the_raw_key(
    populated_db: Database, table: str, columns: str
) -> None:
    populated_db.execute(f"DELETE FROM raw.{table}")  # noqa: S608  # fixed table list
    _insert_key(populated_db, table)
    result = execute_sql_query(
        populated_db,
        f"SELECT {columns} FROM raw.{table}",  # noqa: S608  # fixed table list
        max_rows=10,
        # PDF consent is its own test; this one is about the mask.
        pdf_row_gate=allow_pdf_rows,
    )
    (row,) = result.records
    assert re.fullmatch(r"\*\*\*\*5678~[0-9a-f]{8}", row["source_account_key"])
    assert _KEY not in str(row)
