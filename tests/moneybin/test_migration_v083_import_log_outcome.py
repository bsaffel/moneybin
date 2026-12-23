"""V083 adds ``app.import_log.outcome`` and backfills what status can prove."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import MagicMock

import pytest

from moneybin.database import Database
from moneybin.repositories.import_log_repo import ImportLogRepo
from tests.moneybin.migration_helpers import column_exists
from tests.moneybin.test_alpha_baseline import (
    KEY,
    _as_ladder,  # pyright: ignore[reportPrivateUsage]  # shared ladder helper
    _open,  # pyright: ignore[reportPrivateUsage]  # shared ladder helper
)

# (source_type, status, rows_imported, expected outcome after V083)
_ROWS = [
    ("ofx", "complete", 7, "imported"),
    ("csv", "partial", 3, "imported"),
    ("csv", "reverted", 4, "imported"),
    ("ofx", "failed", 0, "needs_help"),
    ("pdf", "complete", 5, None),
    ("pdf", "failed", 0, "needs_help"),
    ("csv", "importing", 0, None),
]


@pytest.fixture()
def store() -> MagicMock:
    mock = MagicMock()
    mock.get_key.return_value = KEY
    return mock


def _log_rows(db: Database) -> None:
    """Insert one import_log row per case, named ``batch_<index>.dat``."""
    repo = ImportLogRepo(db)
    for index, (source_type, status, rows_imported, _) in enumerate(_ROWS):
        import_id = repo.begin_import(
            source_file=f"batch_{index}.dat",
            source_type=source_type,  # type: ignore[arg-type]  # fixture literal
            source_origin="bank",
            account_names=["checking"],
        )
        db.execute(
            "UPDATE app.import_log SET status = ?, rows_imported = ? "
            "WHERE import_id = ?",
            [status, rows_imported, import_id],
        )


def _by_file(db: Database, column: str) -> list[object]:
    rows = db.execute(
        f"SELECT {column} FROM app.import_log ORDER BY source_file"  # noqa: S608  # column is a test literal
    ).fetchall()
    return [row[0] for row in rows]


def test_upgrade_adds_the_column_and_backfills_only_what_status_proves(
    tmp_path: Path, store: MagicMock
) -> None:
    path = tmp_path / "ladder.duckdb"
    db = _open(path, store)
    _as_ladder(db)
    db.execute("ALTER TABLE app.import_log DROP COLUMN outcome")
    _log_rows(db)
    assert not column_exists(db, "app", "import_log", "outcome")
    db.close()

    db = _open(path, store, upgrade=True)
    try:
        assert column_exists(db, "app", "import_log", "outcome")
        assert _by_file(db, "outcome") == [row[3] for row in _ROWS]
        # Old counts stay as logged; the backfill never rewrites them.
        assert _by_file(db, "rows_imported") == [row[2] for row in _ROWS]
    finally:
        db.close()


def test_fresh_database_keeps_outcomes_the_importer_already_wrote(
    tmp_path: Path, store: MagicMock
) -> None:
    path = tmp_path / "fresh.duckdb"
    db = _open(path, store)
    _log_rows(db)
    written = ["imported", "kept_as_tables", "needs_decision", "needs_help"]
    db.execute("UPDATE app.import_log SET outcome = 'unsupported'")
    for index, outcome in enumerate(written):
        db.execute(
            "UPDATE app.import_log SET outcome = ? WHERE source_file = ?",
            [outcome, f"batch_{index}.dat"],
        )
    before = _by_file(db, "outcome")
    db.close()

    db = _open(path, store, upgrade=True)
    try:
        assert _by_file(db, "outcome") == before
        assert db.execute(
            "SELECT count(*) FROM app.schema_migrations WHERE version = 83"
        ).fetchone() == (1,)
    finally:
        db.close()
