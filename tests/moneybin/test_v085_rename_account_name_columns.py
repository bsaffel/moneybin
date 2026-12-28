"""V085: stored account names are called ``account_name``, and undo still works."""

from __future__ import annotations

import importlib
from typing import Any

import pytest

from moneybin.database import Database
from moneybin.extractors.account_identity import FirstName
from moneybin.repositories.account_names_repo import AccountNamesRepo
from moneybin.services.mutation_context import operation
from moneybin.services.undo_service import UndoService

_V084: Any = importlib.import_module("moneybin.sql.migrations.V084__copy_account_names")
_V085: Any = importlib.import_module(
    "moneybin.sql.migrations.V085__rename_account_name_columns"
)


@pytest.fixture()
def before_v085(db: Database) -> Database:
    db.execute("ALTER TABLE app.account_names RENAME account_name TO display_name")
    for side in ("provisional", "candidate"):
        db.execute(
            f"ALTER TABLE app.account_link_decisions "
            f"RENAME {side}_account_name TO {side}_display_name"
        )
    return db


def _columns(db: Database) -> set[tuple[str, str]]:
    return set(
        db.execute(
            "SELECT table_name, column_name FROM duckdb_columns() "
            "WHERE schema_name = 'app' "
            "AND table_name IN ('account_names', 'account_link_decisions')"
        ).fetchall()
    )


def test_the_columns_are_renamed_once_and_keep_their_rows(
    before_v085: Database,
) -> None:
    db = before_v085
    db.execute(
        "INSERT INTO app.account_names (handle, account_id, display_name, is_current, "
        "created_at, updated_at) VALUES ('joint-checking', 'a1', 'Joint Checking', "
        "TRUE, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)"
    )
    _V085.migrate(db.conn)
    _V085.migrate(db.conn)

    assert AccountNamesRepo(db).current_names() == {"a1": "Joint Checking"}
    columns = _columns(db)
    assert ("account_names", "account_name") in columns
    assert ("account_link_decisions", "provisional_account_name") in columns
    assert ("account_link_decisions", "candidate_account_name") in columns
    assert not [name for _, name in columns if name.endswith("display_name")]


def test_v084_fills_a_table_that_still_has_the_old_column(
    before_v085: Database,
) -> None:
    db = before_v085
    db.execute("ALTER TABLE app.account_settings ADD COLUMN display_name VARCHAR")
    db.execute(
        "INSERT INTO app.account_settings (account_id, display_name) "
        "VALUES ('a1', 'Joint Checking')"
    )
    _V084.migrate(db.conn)
    _V085.migrate(db.conn)
    assert AccountNamesRepo(db).current_names() == {"a1": "Joint Checking"}


def test_a_rename_recorded_before_v085_can_be_undone(db: Database) -> None:
    names = AccountNamesRepo(db)
    first = FirstName("Everyday", "source_label", ask=False)
    names.assign_first("a1", first, actor="t")
    with operation() as operation_id:
        names.rename("a1", "Joint Checking", actor="t")
    db.execute(
        "UPDATE app.audit_log SET "
        "before_value = REPLACE(before_value::VARCHAR, 'account_name', 'display_name'), "
        "after_value = REPLACE(after_value::VARCHAR, 'account_name', 'display_name') "
        "WHERE target_table = 'account_names'"
    )

    UndoService(db).undo(operation_id, actor="t")

    assert names.current_names() == {"a1": "Everyday"}
