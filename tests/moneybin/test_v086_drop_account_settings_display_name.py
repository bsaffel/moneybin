"""V086 drops ``app.account_settings.display_name``; names and undo survive it."""

from __future__ import annotations

from collections.abc import Generator
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from moneybin import error_codes
from moneybin.database import Database
from moneybin.errors import UserError
from moneybin.repositories.account_names_repo import AccountNamesRepo
from moneybin.services.undo_service import UndoService
from tests.moneybin.migration_helpers import column_exists
from tests.moneybin.test_alpha_baseline import (
    KEY,
    _as_ladder,  # pyright: ignore[reportPrivateUsage]  # shared ladder helper
    _open,  # pyright: ignore[reportPrivateUsage]  # shared ladder helper
)


def _audit(
    db: Database, operation_id: str, before: tuple[str, str], after: tuple[str, str]
) -> None:
    """Record a settings change with the (name, official name) images V084 predates."""
    image = """
        SELECT to_json(s)::JSON FROM (
            SELECT ? AS display_name, * REPLACE (? AS official_name)
            FROM app.account_settings WHERE account_id = 'a1'
        ) AS s
    """
    db.execute(
        f"""
        INSERT INTO app.audit_log
            (audit_id, actor, action, target_schema, target_table, target_id,
             before_value, after_value, operation_id)
        VALUES (?, 'cli', 'account_settings.set', 'app', 'account_settings', 'a1',
                ({image}), ({image}), ?)
        """,  # noqa: S608  # literal subquery, values parameterized
        [f"audit_{operation_id}", *before, *after, operation_id],
    )


@pytest.fixture()
def upgraded(tmp_path: Path) -> Generator[Database, None, None]:
    """A profile from before V084, opened by code that has every migration."""
    store = MagicMock()
    store.get_key.return_value = KEY
    path = tmp_path / "ladder.duckdb"
    db = _open(path, store)
    _as_ladder(db)
    db.execute(
        "INSERT INTO app.account_settings (account_id, official_name) "
        "VALUES ('a1', 'New Official')"
    )
    db.execute("ALTER TABLE app.account_settings ADD COLUMN display_name VARCHAR")
    db.execute("UPDATE app.account_settings SET display_name = 'Joint'")
    db.close()

    db = _open(path, store, upgrade=True)
    yield db
    db.close()


def test_upgrade_drops_the_column_and_keeps_the_name(upgraded: Database) -> None:
    assert not column_exists(upgraded, "app", "account_settings", "display_name")
    assert AccountNamesRepo(upgraded).current_names() == {"a1": "Joint"}
    assert upgraded.execute(
        "SELECT account_id, official_name FROM app.account_settings"
    ).fetchall() == [("a1", "New Official")]


def test_an_old_change_to_another_field_can_be_undone(upgraded: Database) -> None:
    _audit(upgraded, "op1", ("Joint", "Old Official"), ("Joint", "New Official"))
    UndoService(upgraded).undo("op1", actor="cli")

    assert upgraded.execute(
        "SELECT official_name FROM app.account_settings"
    ).fetchall() == [("Old Official",)]
    assert AccountNamesRepo(upgraded).current_names() == {"a1": "Joint"}


def test_an_old_change_to_the_name_is_refused_with_the_command(
    upgraded: Database,
) -> None:
    _audit(upgraded, "op1", ("Old", "New Official"), ("Joint", "New Official"))
    with pytest.raises(UserError) as refused:
        UndoService(upgraded).undo("op1", actor="cli")

    assert refused.value.code == error_codes.RECOVERY_NO_PATH
    assert "moneybin accounts set a1 --account-name" in (refused.value.hint or "")
    assert AccountNamesRepo(upgraded).current_names() == {"a1": "Joint"}
