"""V090 frees ``raw.pdf_balances`` from a seed view of the same name."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import MagicMock

import pytest

from moneybin.database import Database
from tests.moneybin.migration_helpers import column_exists
from tests.moneybin.test_alpha_baseline import (
    KEY,
    _as_ladder,  # pyright: ignore[reportPrivateUsage]  # shared ladder helper
    _open,  # pyright: ignore[reportPrivateUsage]  # shared ladder helper
)


@pytest.fixture()
def store() -> MagicMock:
    mock = MagicMock()
    mock.get_key.return_value = KEY
    return mock


def _relations(db: Database) -> list[tuple[str, str]]:
    return db.execute(
        "SELECT table_name, table_type FROM information_schema.tables "
        "WHERE table_schema = 'raw' AND table_name LIKE 'pdf%balances' ORDER BY 1"
    ).fetchall()


def test_upgrade_moves_the_seed_view_and_creates_the_table(
    tmp_path: Path, store: MagicMock
) -> None:
    path = tmp_path / "old.duckdb"
    _open(path, store, upgrade=True).close()
    db = _open(path, store)
    _as_ladder(db)
    db.execute("DROP TABLE raw.pdf_balances")
    db.execute(
        "INSERT INTO raw.pdf_seeds (alias, row_hash, data, source_file, import_id) "
        "VALUES ('balances', 'pdf_1', '{\"units\": \"12\"}', 'balances.pdf', 'imp1')"
    )
    db.execute(
        "CREATE VIEW raw.pdf_balances AS SELECT data ->> 'units' AS units "
        "FROM raw.pdf_seeds WHERE alias = 'balances'"
    )
    db.close()

    db = _open(path, store, upgrade=True)
    try:
        assert _relations(db) == [
            ("pdf__balances", "VIEW"),
            ("pdf_balances", "BASE TABLE"),
        ]
        assert db.execute("SELECT units FROM raw.pdf__balances").fetchall() == [("12",)]
        assert column_exists(db, "raw", "pdf_balances", "balance_kind")
    finally:
        db.close()


def test_fresh_profile_already_has_the_table(db: Database) -> None:
    assert _relations(db) == [("pdf_balances", "BASE TABLE")]
