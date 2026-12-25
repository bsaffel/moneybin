"""An account number in a CSV's Account column never leaves ``sql_query`` whole.

The tabular importer packs that value into each row's transaction id, and the
prep models and match decisions copy the id onward. These run the real import
and transforms, then read every queryable relation, so a new column carrying a
copy fails here without anyone naming it.
"""

from __future__ import annotations

import json
from collections.abc import Generator
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from moneybin.adapters.matching_adapters import match_pending_row
from moneybin.config import MatchingSettings
from moneybin.database import Database
from moneybin.errors import UserError
from moneybin.orchestration.refresh import refresh
from moneybin.privacy.redaction import redact_typed
from moneybin.privacy.sql_query import execute_sql_query
from moneybin.services.import_request import ImportRequest
from moneybin.services.import_service import ImportService
from moneybin.services.matching_service import MatchingService

pytestmark = pytest.mark.integration

_NUMBER = "123456789012"  # made up
_DAYS = range(1, 8)


@pytest.fixture()
def pipeline_db(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Generator[Database, None, None]:
    secret_store = MagicMock()
    secret_store.get_key.return_value = "integration-test-key-0123456789abcdef"
    path = tmp_path / "ids.duckdb"
    settings = MagicMock()
    settings.database.path = path
    monkeypatch.setattr("moneybin.database.get_settings", lambda: settings)
    db = Database(path, secret_store=secret_store, read_only=False)
    yield db
    db.close()


def _write_numbered_export(tmp_path: Path) -> Path:
    path = tmp_path / "numbered.csv"
    path.write_text(
        "Transaction ID,Date,Description,Amount,Account\n"
        + "".join(
            f"T{day:04d},2026-01-{day:02d},COFFEE SHOP {day},-{day}.25,{_NUMBER}\n"
            for day in _DAYS
        )
    )
    return path


def _write_second_export(tmp_path: Path) -> Path:
    """The same purchases from another export, so the matcher pairs them."""
    path = tmp_path / "second.csv"
    path.write_text(
        "Transaction ID,Date,Description,Amount\n"
        + "".join(
            f"U{day:04d},2026-01-{day:02d},COFFEE SHOP {day},-{day}.25\n"
            for day in _DAYS
        )
    )
    return path


def _import(
    db: Database, path: Path, *, account: str | None = None, force: bool = False
) -> None:
    ImportService(db).import_file(
        path,
        ImportRequest(confirm=True, account=account, force=force),
        refresh=False,
        actor_kind="human",
    )


def _import_and_match(db: Database, tmp_path: Path) -> None:
    """Import both exports into one account and pair their transactions."""
    _import(db, _write_numbered_export(tmp_path))
    row = db.execute("SELECT account_id FROM app.account_links").fetchone()
    assert row is not None
    _import(db, _write_second_export(tmp_path), account=str(row[0]))
    refresh(db, steps=["transform"])
    MatchingService(db, MatchingSettings()).run()
    refresh(db, steps=["transform"])


def _leaks(db: Database) -> set[str]:
    """Columns through which ``SELECT *`` shows the number."""
    relations = db.execute(
        "SELECT table_schema, table_name FROM information_schema.tables "
        "WHERE table_schema IN ('raw', 'prep', 'core', 'app', 'reports')"
    ).fetchall()
    assert relations
    leaks: set[str] = set()
    for schema, table in relations:
        try:
            result = execute_sql_query(
                db,
                f'SELECT * FROM "{schema}"."{table}"',  # noqa: S608  # catalog names
                max_rows=1000,
            )
        except UserError:
            assert table.startswith("pdf_"), f"{schema}.{table} could not be read"
            continue
        leaks |= {
            f"{schema}.{table}.{column}"
            for row in result.records
            for column, value in row.items()
            if _NUMBER in str(value)
        }
    return leaks


def test_sql_query_never_returns_the_number(
    pipeline_db: Database, tmp_path: Path
) -> None:
    db = pipeline_db
    _import_and_match(db, tmp_path)

    # The number is stored, and in a match pair too, so the sweep has something to find.
    stored = db.execute(
        "SELECT COUNT(*) FROM app.match_decisions WHERE "
        "contains(source_transaction_id_a, ?) OR contains(source_transaction_id_b, ?)",
        [_NUMBER, _NUMBER],
    ).fetchone()
    assert stored is not None and stored[0] > 0

    assert _leaks(db) == set()


def test_the_pending_review_payload_never_carries_the_number(
    pipeline_db: Database, tmp_path: Path
) -> None:
    db = pipeline_db
    _import_and_match(db, tmp_path)
    db.execute("UPDATE app.match_decisions SET match_status = 'pending'")

    pending = MatchingService(db).get_pending(match_type="dedup")

    assert pending
    assert _NUMBER in json.dumps(pending, default=str)
    for pending_row in pending:
        shown = redact_typed(match_pending_row(pending_row), None)
        assert _NUMBER not in str(shown)
        assert shown.source_transaction_id_a.startswith("****")


def test_reimporting_the_file_adds_no_transaction(
    pipeline_db: Database, tmp_path: Path
) -> None:
    db = pipeline_db
    path = _write_numbered_export(tmp_path)
    _import(db, path)
    refresh(db, steps=["transform"])
    _import(db, path, force=True)
    refresh(db, steps=["transform"])

    count = db.execute("SELECT COUNT(*) FROM core.fct_transactions").fetchone()
    assert count == (len(_DAYS),)
