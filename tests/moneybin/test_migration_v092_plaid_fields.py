"""Existing Plaid rows gain nullable provider fields without reconstructed values."""

from pathlib import Path
from unittest.mock import MagicMock

from tests.moneybin.test_alpha_baseline import (
    KEY,
    _as_ladder,  # pyright: ignore[reportPrivateUsage]  # shared ladder helper
    _open,  # pyright: ignore[reportPrivateUsage]  # shared ladder helper
)


def test_upgrade_preserves_existing_plaid_rows(tmp_path: Path) -> None:
    store = MagicMock()
    store.get_key.return_value = KEY
    path = tmp_path / "old.duckdb"
    columns = {
        "plaid_accounts": ("apy", "holder_category"),
        "plaid_transactions": (
            "transaction_datetime",
            "authorized_datetime",
            "merchant_category_code",
            "location_store_number",
            "unofficial_currency_code",
        ),
        "plaid_securities": (
            "figi",
            "proxy_security_id",
            "security_subtype",
            "update_datetime",
        ),
        "plaid_investment_holdings": ("institution_price_datetime",),
    }
    with _open(path, store, upgrade=True) as db:
        _as_ladder(db)
        for table, fields in columns.items():
            for field in fields:
                db.execute(
                    f"""ALTER TABLE raw.{table} DROP COLUMN IF EXISTS {field}"""
                )  # static test schema
        db.execute("""INSERT INTO raw.plaid_accounts (source_account_key, name, source_file, source_origin)
            SELECT 'acc-' || i, 'Checking ' || i, 'sync_1', 'item' FROM range(3) t(i)""")
        db.execute("""INSERT INTO raw.plaid_transactions (transaction_id, source_account_key, transaction_date, amount, source_file, source_origin)
            SELECT 'tx-' || i, 'acc-' || i, DATE '2026-01-02', 10.25 + i, 'sync_1', 'item' FROM range(3) t(i)""")
        db.execute("""INSERT INTO raw.plaid_securities (security_id, security_name, source_file, source_origin)
            SELECT 'sec-' || i, 'Fund ' || i, 'sync_1', 'item' FROM range(3) t(i)""")
        db.execute("""INSERT INTO raw.plaid_investment_holdings (security_id, source_account_key, quantity, transactions_window_start, source_file, source_origin)
            SELECT 'sec-' || i, 'acc-' || i, 0.125 + i, DATE '2025-01-01', 'sync_1', 'item' FROM range(3) t(i)""")
    with _open(path, store, upgrade=True) as db:
        for table, fields in columns.items():
            projection = ", ".join(fields)
            assert (
                db.execute(
                    f"""SELECT {projection} FROM raw.{table}"""  # noqa: S608  # static test schema
                ).fetchall()
                == [(None,) * len(fields)] * 3
            )
