"""V084: names people gave their accounts move to ``app.account_names``."""

from __future__ import annotations

import importlib
from typing import Any

from moneybin.database import Database
from moneybin.repositories.account_names_repo import AccountNamesRepo
from moneybin.services.doctor_service import DoctorService

_MIGRATION: Any = importlib.import_module(
    "moneybin.sql.migrations.V084__copy_account_names"
)


def _rows(db: Database, sql: str) -> list[tuple[Any, ...]]:
    return db.execute(sql).fetchall()


def test_overrides_are_copied_numbered_and_audited(db: Database) -> None:
    db.execute("ALTER TABLE app.account_settings ADD COLUMN display_name VARCHAR")
    db.execute(
        "INSERT INTO app.account_settings (account_id, display_name) VALUES "
        "('a1', 'Joint Checking'), ('a2', 'joint checking'), ('a3', NULL), "
        "('a4', '1234'), ('a5', ' Vacation Fund ')"
    )
    _MIGRATION.migrate(db.conn)

    # a3 had no name and a4's could not be typed back, so the next refresh
    # suggests one for each.
    assert AccountNamesRepo(db).current_names() == {
        "a1": "Joint Checking",
        "a2": "joint checking 2",
        "a5": "Vacation Fund",
    }
    assert _rows(db, "SELECT account_id, status FROM app.account_name_reviews") == [
        ("a2", "pending")
    ]
    doctor = DoctorService(db)
    coverage = {
        result.name: result.status
        for result in doctor._run_app_integrity(full=True)  # pyright: ignore[reportPrivateUsage]
        if result.name.startswith("app_audit_coverage_account_name")
    }
    assert coverage == {
        "app_audit_coverage_account_names": "pass",
        "app_audit_coverage_account_name_reviews": "pass",
    }

    before = _rows(db, "SELECT COUNT(*) FROM app.audit_log")
    _MIGRATION.migrate(db.conn)
    assert _rows(db, "SELECT COUNT(*) FROM app.audit_log") == before
    assert len(AccountNamesRepo(db).current_names()) == 3


def test_a_profile_without_the_old_column_is_left_alone(db: Database) -> None:
    _MIGRATION.migrate(db.conn)
    assert _rows(db, "SELECT * FROM app.account_names") == []
