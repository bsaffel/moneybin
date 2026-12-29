"""What a user typed in follows its account through a merge."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest
from pytest_mock import MockerFixture

from moneybin.database import SQLMESH_ROOT, Database
from moneybin.mcp.tools.accounts import (
    _balance_assertion_remove_binding,  # pyright: ignore[reportPrivateUsage]  # the binding is the contract under test
)
from moneybin.orchestration.refresh import refresh
from moneybin.repositories.account_link_decisions_repo import AccountLinkDecisionsRepo
from moneybin.services.account_links_service import AccountLinksService
from moneybin.services.balance_service import BalanceAssertionSnapshot, BalanceService
from moneybin.services.categorization import CategorizationService
from moneybin.services.doctor_service import DoctorService
from moneybin.services.import_request import ImportRequest
from moneybin.services.import_service import ImportService
from moneybin.services.mutation_context import operation
from moneybin.services.transaction_service import TransactionService
from moneybin.services.undo_service import UndoService
from tests.moneybin.db_helpers import ensure_category, install_prep_view

_MODEL = SQLMESH_ROOT / "models" / "prep" / "stg_manual__transactions.sql"
_FIXTURE = Path(__file__).parents[2] / "fixtures" / "ofx" / "sample_minimal.ofx"


def _transform(db: Database) -> None:
    result = refresh(db, steps=["transform"])
    assert result.applied, result.error


def _import_account(db: Database, tmp_path: Path, number: str) -> str:
    """Import a made-up statement for ``number`` and return its account's id."""
    path = tmp_path / f"{number}.ofx"
    path.write_text(_FIXTURE.read_text().replace("1111", number))
    ImportService(db).import_file(
        path,
        ImportRequest(account_bindings={"@0": "new"}),
        refresh=False,
        interactive=False,
    )
    row = db.execute(
        "SELECT account_id FROM app.account_links WHERE ref_value = ?", [number]
    ).fetchone()
    assert row is not None
    return str(row[0])


def _merge(db: Database, absorbed: str, survivor: str) -> str:
    """Accept a merge the way a user does; return its operation id."""
    decision_id = f"dec_{absorbed}"
    AccountLinkDecisionsRepo(db).insert(
        decision_id=decision_id,
        provisional_account_id=absorbed,
        candidate_account_id=survivor,
        confidence_score=None,
        match_signals={},
        decided_by="auto",
        match_reason=None,
        actor="system",
    )
    with operation() as merge:
        AccountLinksService(db, actor="cli").set(
            decision_id, target_account_id=survivor
        )
    return merge


def _manual_account(db: Database) -> str:
    rows = db.execute(
        "SELECT account_id FROM core.fct_transactions WHERE source_type = 'manual'"
    ).fetchall()
    assert len(rows) == 1
    return str(rows[0][0])


def _curation(db: Database) -> tuple[object, ...]:
    """Everything a user attached to the hand-entered row, and its id."""
    row = db.execute(
        """
        SELECT transaction_id, transaction_date, amount, description, category,
               notes, tags, splits
        FROM core.fct_transactions WHERE source_type = 'manual'
        """
    ).fetchone()
    assert row is not None
    return row


def _doctor(db: Database, name: str) -> str:
    return next(
        r.status for r in DoctorService(db).run_all().invariants if r.name == name
    )


def _orphan_check(db: Database) -> str:
    return _doctor(db, "fct_transactions_fk_integrity")


@pytest.fixture()
def accounts(db: Database, tmp_path: Path) -> tuple[str, str, str]:
    """Three accounts; the first holds a curated hand-entered transaction."""
    ids = [_import_account(db, tmp_path, n) for n in ("1111", "2222", "3333")]
    _transform(db)
    TransactionService(db).create_manual_batch(
        [
            {
                "account": ids[0],
                "amount": Decimal("-12.00"),
                "transaction_date": "2026-01-10",
                "description": "Cash lunch",
            }
        ],
        actor="cli",
    )
    row = db.execute(
        "SELECT transaction_id FROM core.fct_transactions WHERE source_type = 'manual'"
    ).fetchone()
    assert row is not None
    transaction_id = str(row[0])
    service = TransactionService(db)
    service.add_note(transaction_id, "Paid in cash", actor="cli")
    service.add_tags(transaction_id, ["lunch"], actor="cli")
    for amount in ("-7.00", "-5.00"):
        service.add_split(transaction_id, Decimal(amount), actor="cli")
    CategorizationService(db).applier.set_category_in_active_txn(
        transaction_id, category_id=ensure_category(db, "Food & Drink"), actor="cli"
    )
    _transform(db)
    curated = _curation(db)
    assert curated[1:4] == (date(2026, 1, 10), Decimal("-12.00"), "Cash lunch")
    assert all(value for value in curated[4:])
    return ids[0], ids[1], ids[2]


@pytest.mark.integration
@pytest.mark.slow
def test_a_hand_entered_transaction_follows_two_merges_and_their_undo(
    db: Database, accounts: tuple[str, str, str]
) -> None:
    first, second, third = accounts
    before = _curation(db)
    assert _manual_account(db) == first

    merge_one = _merge(db, first, second)
    assert _manual_account(db) == second
    assert _curation(db) == before
    assert _orphan_check(db) == "pass"

    merge_two = _merge(db, second, third)
    assert _manual_account(db) == third
    assert _curation(db) == before
    assert _orphan_check(db) == "pass"

    for merge, owner in ((merge_two, second), (merge_one, first)):
        UndoService(db).undo(merge, actor="cli")
        assert _manual_account(db) == owner
        assert _curation(db) == before
        assert _orphan_check(db) == "pass"


@pytest.mark.parametrize(
    ("merges", "expected"),
    [
        pytest.param([], "a", id="no merge"),
        pytest.param([("a", "b", "accepted")], "b", id="one merge"),
        pytest.param(
            [("a", "b", "accepted"), ("b", "c", "accepted"), ("c", "d", "accepted")],
            "d",
            id="three in a row",
        ),
        pytest.param([("a", "b", "pending")], "a", id="only proposed"),
        pytest.param([("a", "b", "rejected")], "a", id="rejected"),
        pytest.param([("a", "b", "reversed")], "a", id="reversed"),
        pytest.param(
            [("a", "b", "accepted"), ("a", "c", "accepted")], "a", id="two survivors"
        ),
        pytest.param(
            [("a", "b", "accepted"), ("b", "a", "accepted")], "b", id="a loop ends"
        ),
    ],
)
def test_staging_follows_only_settled_merges(
    db: Database, merges: list[tuple[str, str, str]], expected: str
) -> None:
    db.execute(
        """
        INSERT INTO app.account_links
            (link_id, account_id, ref_kind, ref_value, source_type,
             source_origin, status, decided_by, decided_at)
        VALUES ('link_a', 'a', 'source_native', 'key_a', 'ofx', 'bank',
                'reversed', 'auto', NOW())
        """
    )
    for index, (absorbed, survivor, status) in enumerate(merges):
        db.execute(
            """
            INSERT INTO app.account_link_decisions
                (decision_id, provisional_account_id, candidate_account_id,
                 status, decided_by, decided_at)
            VALUES (?, ?, ?, ?, 'user', NOW())
            """,
            [f"dec{index}", absorbed, survivor, status],
        )
    db.execute(
        """
        INSERT INTO raw.manual_transactions
            (source_transaction_id, account_id, transaction_date, amount,
             description, import_id, created_by)
        VALUES ('manual_1', 'a', DATE '2026-01-10', -12.00, 'Cash lunch',
                'imp1', 'cli')
        """
    )
    install_prep_view(db, "int_accounts__survivors")
    query = _MODEL.read_text().split(";", 1)[1]
    assert db.execute(
        f"SELECT account_id, source_account_key FROM ({query})"  # noqa: S608  # packaged model query
    ).fetchall() == [(expected, "a")]


def _balances(db: Database) -> dict[str, dict[date, Decimal]]:
    """Typed-in balances by account, checked to agree on every surface."""
    listed: dict[str, dict[date, Decimal]] = {}
    for row in BalanceService(db).list_assertions().assertions:
        listed.setdefault(row.account_id, {})[row.assertion_date] = row.balance
    flat = sorted((a, d, b) for a, days in listed.items() for d, b in days.items())
    for relation, columns, only in (
        ("core.fct_balances", "balance_date, balance", "source_type = 'assertion'"),
        ("reports.balance_drift", "assertion_date, asserted_balance", "TRUE"),
    ):
        assert (
            db.execute(
                f"SELECT account_id, {columns} FROM {relation} WHERE {only} ORDER BY ALL"  # noqa: S608  # literals above
            ).fetchall()
            == flat
        )
    for account_id, day, balance in flat:
        assert db.execute(
            """
            SELECT balance FROM core.fct_balances_daily
            WHERE account_id = ? AND balance_date = ?
            """,
            [account_id, day],
        ).fetchall() == [(balance,)]
    return listed


@pytest.mark.integration
@pytest.mark.slow
def test_typed_in_balances_follow_two_merges_and_their_undo(
    db: Database, tmp_path: Path
) -> None:
    first, second, third = (
        _import_account(db, tmp_path, n) for n in ("1111", "2222", "3333")
    )
    _transform(db)
    alone, shared = date(2026, 3, 1), date(2026, 3, 5)
    service = BalanceService(db)
    for account, day, amount in (
        (first, alone, "10.00"),
        (first, shared, "11.00"),
        (second, shared, "22.00"),
    ):
        service.assert_balance(account, day, Decimal(amount), actor="cli")
    before = {
        first: {alone: Decimal("10.00"), shared: Decimal("11.00")},
        second: {shared: Decimal("22.00")},
    }
    joined = {alone: Decimal("10.00"), shared: Decimal("22.00")}
    stored = db.execute("SELECT * FROM app.balance_assertions ORDER BY ALL").fetchall()
    fk = "app_balance_assertions_account_fk"
    assert _balances(db) == before

    merge_one = _merge(db, first, second)
    assert _balances(db) == {second: joined}
    assert _doctor(db, fk) == "pass"
    merge_two = _merge(db, second, third)
    assert _balances(db) == {third: joined}
    assert _doctor(db, fk) == "pass"
    assert (
        db.execute("SELECT * FROM app.balance_assertions ORDER BY ALL").fetchall()
        == stored
    )

    with operation() as deletion:
        assert service.delete_assertion(third, shared, actor="cli")
    assert _balances(db) == {third: {alone: Decimal("10.00")}}
    UndoService(db).undo(deletion, actor="cli")
    assert _balances(db) == {third: joined}

    UndoService(db).undo(merge_two, actor="cli")
    assert _balances(db) == {second: joined}
    UndoService(db).undo(merge_one, actor="cli")
    assert _balances(db) == before
    assert _doctor(db, fk) == "pass"


@pytest.fixture()
def merged_balances(db: Database) -> Database:
    """``near`` and ``far`` are merged into ``kept``, ``far`` through ``near``."""
    for name in ("int_accounts__survivors", "int_balance_assertions__merged"):
        install_prep_view(db, name)
    for absorbed, survivor in (("far", "near"), ("near", "kept"), ("twin", "kept")):
        db.execute(
            """
            INSERT INTO app.account_link_decisions
                (decision_id, provisional_account_id, candidate_account_id,
                 status, decided_by, decided_at)
            VALUES (?, ?, ?, 'accepted', 'user', NOW())
            """,
            [f"dec_{absorbed}", absorbed, survivor],
        )
    return db


@pytest.mark.parametrize(
    ("typed", "winner"),
    [
        pytest.param(["far", "near", "kept"], "kept", id="the survivor's own"),
        pytest.param(["near", "far"], "near", id="then the nearest merge"),
        pytest.param(["near", "twin"], "twin", id="then the latest edit"),
        pytest.param(["twin", "near"], "near", id="latest edit, other order"),
        pytest.param(["far"], "far", id="the only one"),
    ],
)
def test_one_balance_is_used_per_date(
    merged_balances: Database, typed: list[str], winner: str
) -> None:
    for minute, account in enumerate(typed):
        merged_balances.execute(
            """
            INSERT INTO app.balance_assertions
                (account_id, assertion_date, balance, updated_at)
            VALUES (?, DATE '2026-03-05', 1,
                    TIMESTAMPTZ '2026-03-05 00:00:00+00' + INTERVAL (?) MINUTE)
            """,
            [account, minute],
        )
    assert merged_balances.execute(
        """
        SELECT account_id, stored_account_id
        FROM prep.int_balance_assertions__merged
        """
    ).fetchall() == [("kept", winner)]


def test_deleting_a_balance_shows_and_removes_the_ones_behind_it(
    merged_balances: Database,
) -> None:
    day = date(2026, 3, 5)
    for account in ("far", "near"):
        merged_balances.execute(
            "INSERT INTO app.balance_assertions (account_id, assertion_date, balance) "
            "VALUES (?, ?, 1), (?, ?, 1)",
            [account, day, account, date(2026, 3, 6)],
        )
    service = BalanceService(merged_balances)
    seen: list[BalanceAssertionSnapshot] = []
    assert service.delete_assertion("kept", day, actor="cli", verify=seen.append)
    assert [s.account_id for s in seen] == ["kept"]
    rows = (seen[0], *seen[0].superseded)
    assert [r.stored_account_id for r in rows] == ["near", "far"]
    assert service.get_assertion("kept", day) is None
    assert merged_balances.execute(
        "SELECT account_id FROM app.balance_assertions ORDER BY ALL"
    ).fetchall() == [("far",), ("near",)]


def test_correcting_a_merged_balance_keeps_its_note(
    merged_balances: Database, mocker: MockerFixture
) -> None:
    mocker.patch("moneybin.services.balance_service.assert_account_exists")
    mocker.patch("moneybin.services.restate.restate_after_write")
    day = date(2026, 3, 5)
    merged_balances.execute(
        "INSERT INTO app.balance_assertions "
        "(account_id, assertion_date, balance, notes) VALUES ('far', ?, 1, 'typed')",
        [day],
    )
    service = BalanceService(merged_balances)
    with operation() as correction:
        service.assert_balance("kept", day, Decimal("2"), actor="cli")
    corrected = service.get_assertion_snapshot("kept", day)
    assert corrected is not None
    assert (corrected.stored_account_id, corrected.notes) == ("kept", "typed")

    UndoService(merged_balances).undo(correction, actor="cli")
    restored = service.get_assertion_snapshot("kept", day)
    assert restored is not None
    assert (restored.stored_account_id, restored.notes) == ("far", "typed")


def test_an_edit_to_a_hidden_balance_stales_an_approved_delete(
    merged_balances: Database,
) -> None:
    day = date(2026, 3, 5)
    for account in ("far", "kept"):
        merged_balances.execute(
            "INSERT INTO app.balance_assertions (account_id, assertion_date, balance) "
            "VALUES (?, ?, 1)",
            [account, day],
        )
    service = BalanceService(merged_balances)
    approved = service.get_assertion_snapshot("kept", day)
    assert approved is not None
    merged_balances.execute(
        "UPDATE app.balance_assertions SET balance = 2 WHERE account_id = 'far'"
    )
    current = service.get_assertion_snapshot("kept", day)
    assert current is not None and current != approved
    assert _balance_assertion_remove_binding(
        current
    ) != _balance_assertion_remove_binding(approved)
