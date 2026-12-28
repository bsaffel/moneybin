"""V091 adds the import-time default currency without guessing for old rows."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import MagicMock

from tests.moneybin.test_alpha_baseline import (
    KEY,
    _as_ladder,  # pyright: ignore[reportPrivateUsage]  # shared ladder helper
    _open,  # pyright: ignore[reportPrivateUsage]  # shared ladder helper
)


def test_upgrade_leaves_existing_accounts_without_a_default(tmp_path: Path) -> None:
    store = MagicMock()
    store.get_key.return_value = KEY
    path = tmp_path / "old.duckdb"
    _open(path, store, upgrade=True).close()
    db = _open(path, store)
    _as_ladder(db)
    db.execute("ALTER TABLE raw.tabular_accounts DROP COLUMN default_currency")
    db.execute(
        "INSERT INTO raw.tabular_accounts (source_account_key, account_name, "
        "source_file, source_type, source_origin, import_id) "
        "VALUES ('checking', 'Checking', 'bank.csv', 'csv', 'bank', 'imp1')"
    )
    db.close()

    db = _open(path, store, upgrade=True)
    try:
        assert db.execute(
            "SELECT account_name, default_currency FROM raw.tabular_accounts"
        ).fetchall() == [("Checking", None)]
    finally:
        db.close()
