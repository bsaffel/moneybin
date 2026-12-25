"""V087 adds ``app.import_log.source_sheet``, leaving old batches unknown."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import MagicMock

from moneybin.repositories.import_log_repo import ImportLogRepo
from tests.moneybin.migration_helpers import column_exists
from tests.moneybin.test_alpha_baseline import (
    KEY,
    _as_ladder,  # pyright: ignore[reportPrivateUsage]  # shared ladder helper
    _open,  # pyright: ignore[reportPrivateUsage]  # shared ladder helper
)


def test_an_upgraded_workbook_import_claims_no_sheet(tmp_path: Path) -> None:
    store = MagicMock()
    store.get_key.return_value = KEY
    path = tmp_path / "ladder.duckdb"
    digest = "a" * 64
    db = _open(path, store)
    _as_ladder(db)
    import_id = ImportLogRepo(db).begin_import(
        source_file="book.xlsx",
        source_type="excel",
        source_origin="bank",
        account_names=[],
        file_sha256=digest,
    )
    db.execute("ALTER TABLE app.import_log DROP COLUMN source_sheet")
    db.close()

    db = _open(path, store, upgrade=True)
    try:
        assert column_exists(db, "app", "import_log", "source_sheet")
        found = ImportLogRepo(db).find_existing_import
        assert found("", file_sha256=digest) == (import_id, "importing")
        assert found("", file_sha256=digest, source_sheet="Checking") is None
    finally:
        db.close()
