"""``AccountNamesRepo`` and ``AccountNameReviewsRepo``: one current name, none reused."""

from __future__ import annotations

from typing import Any, Literal

import pytest

from moneybin import error_codes
from moneybin.database import Database
from moneybin.errors import UserError
from moneybin.extractors.account_identity import FirstName
from moneybin.repositories.account_name_reviews_repo import AccountNameReviewsRepo
from moneybin.repositories.account_names_repo import AccountNamesRepo
from moneybin.services.audit_service import AuditService
from moneybin.services.mutation_context import operation
from moneybin.services.undo_service import UndoService


@pytest.fixture()
def names(db: Database) -> AccountNamesRepo:
    return AccountNamesRepo(db)


def _first(name: str) -> FirstName:
    return FirstName(name, "source_label", ask=False)


def _all(db: Database) -> set[tuple[Any, ...]]:
    return set(
        db.execute(
            "SELECT handle, account_id, is_current FROM app.account_names"
        ).fetchall()
    )


def test_a_name_moneybin_writes_takes_the_next_free_number(
    db: Database, names: AccountNamesRepo
) -> None:
    assert names.assign_first("a1", _first("Joint Checking"), actor="t") == (
        "Joint Checking",
        False,
    )
    # A number is a sign the name says too little, so the user is asked.
    assert names.assign_first("a2", _first("joint-checking"), actor="t") == (
        "joint-checking 2",
        True,
    )
    audit = db.execute(
        "SELECT target_id, before_value, after_value FROM app.audit_log "
        "WHERE target_table = 'account_names' ORDER BY target_id"
    ).fetchall()
    assert [(row[0], row[1]) for row in audit] == [
        ("joint-checking", None),
        ("joint-checking-2", None),
    ]


def test_a_name_a_person_gave_is_refused_when_taken(names: AccountNamesRepo) -> None:
    names.assign_first("a1", _first("Joint Checking"), actor="t")
    with pytest.raises(UserError) as refused:
        names.assign_first(
            "a2", FirstName("Joint Checking", "confirmed", ask=False), actor="t"
        )
    assert "Joint Checking 2" in (refused.value.hint or "")
    assert names.current_name("a2") is None


@pytest.mark.parametrize(
    "name", ["", "   ", "x" * 81, "1234", "new", "Unnamed account", "0123456789ab"]
)
def test_a_name_that_could_not_be_referred_to_is_refused(
    names: AccountNamesRepo, name: str
) -> None:
    with pytest.raises(UserError) as refused:
        names.rename("a1", name, actor="t")
    assert refused.value.code == error_codes.MUTATION_INVALID_INPUT


def test_a_name_cannot_be_an_existing_account_id(names: AccountNamesRepo) -> None:
    names.assign_first("legacy-id", _first("Joint Checking"), actor="t")
    with pytest.raises(UserError):
        names.rename("a2", "Legacy ID", actor="t")


def test_a_former_name_stays_with_its_account(
    db: Database, names: AccountNamesRepo
) -> None:
    names.assign_first("a1", _first("Everyday"), actor="t")
    names.rename("a1", "Joint Checking", actor="t")
    assert names.current_name("a1") == "Joint Checking"
    assert _all(db) == {("everyday", "a1", False), ("joint-checking", "a1", True)}
    with pytest.raises(UserError, match="used to have"):
        names.rename("a2", "everyday", actor="t")
    assert names.assign_first("a3", _first("Everyday"), actor="t")[0] == "Everyday 2"

    names.rename("a1", "EVERYDAY", actor="t")
    assert names.current_name("a1") == "EVERYDAY"
    assert ("joint-checking", "a1", False) in _all(db)


def test_respelling_a_name_keeps_one_row_and_repeating_it_writes_nothing(
    db: Database, names: AccountNamesRepo
) -> None:
    names.assign_first("a1", _first("joint checking"), actor="t")
    names.rename("a1", "Joint Checking", actor="t")
    assert names.current_name("a1") == "Joint Checking"
    assert _all(db) == {("joint-checking", "a1", True)}
    before = db.execute("SELECT COUNT(*) FROM app.audit_log").fetchone()
    names.rename("a1", " Joint Checking ", actor="t")
    assert db.execute("SELECT COUNT(*) FROM app.audit_log").fetchone() == before


@pytest.mark.parametrize(
    ("keep", "current"), [("survivor", "Joint Checking"), ("absorbed", "Everyday")]
)
def test_a_merge_keeps_every_name_and_the_chosen_one_current(
    db: Database,
    names: AccountNamesRepo,
    keep: Literal["survivor", "absorbed"],
    current: str,
) -> None:
    names.assign_first("gone", _first("Old Everyday"), actor="t")
    names.rename("gone", "Everyday", actor="t")
    names.assign_first("kept", _first("Joint Checking"), actor="t")
    names.merge(
        absorbed_account_id="gone", survivor_account_id="kept", keep=keep, actor="t"
    )
    assert names.current_names() == {"kept": current}
    assert {(row[0], row[1]) for row in _all(db)} == {
        ("old-everyday", "kept"),
        ("everyday", "kept"),
        ("joint-checking", "kept"),
    }


def test_a_survivor_without_a_name_takes_the_absorbed_one(
    names: AccountNamesRepo,
) -> None:
    names.assign_first("gone", _first("Everyday"), actor="t")
    names.merge(absorbed_account_id="gone", survivor_account_id="kept", actor="t")
    assert names.current_names() == {"kept": "Everyday"}


@pytest.mark.parametrize("keep", ["survivor", "absorbed"])
def test_undoing_a_merge_gives_each_account_its_names_back(
    db: Database, names: AccountNamesRepo, keep: Literal["survivor", "absorbed"]
) -> None:
    names.assign_first("gone", _first("Everyday"), actor="t")
    names.assign_first("kept", _first("Joint Checking"), actor="t")
    before = _all(db)
    with operation() as operation_id:
        names.merge(
            absorbed_account_id="gone", survivor_account_id="kept", keep=keep, actor="t"
        )
    UndoService(db).undo(operation_id, actor="t")
    assert _all(db) == before


def test_undoing_a_rename_restores_the_name_before_it(
    db: Database, names: AccountNamesRepo
) -> None:
    names.assign_first("a1", _first("Everyday"), actor="t")
    with operation() as operation_id:
        names.rename("a1", "Joint Checking", actor="t")
    UndoService(db).undo(operation_id, actor="t")
    assert _all(db) == {("everyday", "a1", True)}
    # Undone, so the name was never this account's and is free again.
    assert names.rename("a2", "Joint Checking", actor="t") == "Joint Checking"


def test_restoring_a_name_another_account_has_taken_is_refused(
    db: Database, names: AccountNamesRepo
) -> None:
    with operation() as operation_id:
        names.assign_first("a1", _first("Everyday"), actor="t")
    UndoService(db).undo(operation_id, actor="t")
    undo_event = AuditService(db).list_events(limit=1)[0]
    names.assign_first("a2", _first("Everyday"), actor="t")
    with pytest.raises(UserError) as refused:
        names.undo_event(undo_event, actor="t")
    assert refused.value.code == error_codes.RECOVERY_NO_PATH


def test_a_review_opens_once_and_closes_once(db: Database) -> None:
    reviews = AccountNameReviewsRepo(db)
    assert reviews.open("a1", actor="t")
    assert not reviews.open("a1", actor="t")
    assert reviews.status("a1") == "pending"
    assert reviews.close("a1", status="kept", actor="cli")
    assert not reviews.close("a1", status="renamed", actor="cli")
    assert reviews.status("a1") == "kept"
    # Answered once, so nothing asks again.
    assert not reviews.open("a1", actor="t")
    assert not reviews.close("never-asked", status="kept", actor="cli")
