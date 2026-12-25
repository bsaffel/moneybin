"""Account ids that are a source's account number are refused, and replaced."""

from __future__ import annotations

import shutil
from collections.abc import Generator
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from moneybin import error_codes
from moneybin.config import set_current_profile
from moneybin.database import Database
from moneybin.errors import UserError
from moneybin.orchestration.refresh import refresh
from moneybin.repositories.account_id_reissue_repo import (
    ACCOUNT_ID_COLUMNS,
    AccountIdReissueRepo,
)
from moneybin.repositories.account_link_decisions_repo import AccountLinkDecisionsRepo
from moneybin.repositories.account_links_repo import AccountLinksRepo
from moneybin.services.account_id_reissue import AccountIdReissueService, is_issued_id
from moneybin.services.account_links_service import AccountLinksService
from moneybin.services.account_resolver import AccountResolver
from moneybin.services.account_service import AccountService
from moneybin.services.balance_service import BalanceService
from moneybin.services.doctor_service import DoctorService
from moneybin.services.import_request import ImportRequest
from moneybin.services.import_service import ImportService
from moneybin.services.investment_service import InvestmentService
from moneybin.services.mutation_context import operation
from moneybin.services.transaction_service import TransactionService
from moneybin.services.undo_service import UndoService

_FIXTURE = Path(__file__).parents[2] / "fixtures" / "ofx" / "sample_minimal.ofx"
NUMBER = "400012345678"
OTHER_NUMBER = "500087654321"


def _scalar(db: Database, sql: str, params: list[object] | None = None) -> object:
    row = db.execute(sql, params or []).fetchone()
    return row[0] if row else None


def _link(
    db: Database, account_id: str, key: str, *, origin: str = "bank", link_id: str
) -> None:
    AccountLinksRepo(db).insert(
        link_id=link_id,
        account_id=account_id,
        ref_kind="source_native",
        ref_value=key,
        source_type="ofx",
        source_origin=origin,
        decided_by="auto",
        actor="system",
    )


def _transform(db: Database) -> None:
    result = refresh(db, steps=["transform"])
    assert result.applied, result.error


def _places_holding(db: Database, text: str) -> set[str]:
    """Every text or JSON ``app`` column in which ``text`` appears."""
    columns = db.execute(
        """
        SELECT table_name, column_name FROM duckdb_columns()
        WHERE schema_name = 'app' AND data_type IN ('VARCHAR', 'JSON')
          AND table_name IN (SELECT table_name FROM duckdb_tables())
        """
    ).fetchall()
    return {
        f"{table}.{column}"
        for table, column in columns
        if _scalar(
            db,
            f'SELECT COUNT(*) FROM app."{table}" '  # noqa: S608  # catalog names in a test
            f"WHERE contains(\"{column}\"::VARCHAR, '{text}')",
        )
    }


# --- which ids count -------------------------------------------------------


@pytest.mark.parametrize(
    ("account_id", "issued"),
    [
        ("0a1b2c3d4e5f", True),
        ("SYN00420001", True),
        ("SYN1234", False),
        ("400012345678", False),
        ("1234", False),
        ("plaid_abcdef", False),
        ("0A1B2C3D4E5F", False),
        ("0a1b2c3d4e5f\n", False),
    ],
)
def test_only_a_minted_or_demo_id_counts_as_issued(
    account_id: str, issued: bool
) -> None:
    assert is_issued_id(account_id) is issued


def test_every_app_column_holding_an_account_id_is_listed(db: Database) -> None:
    in_schema = {
        (str(table), str(column))
        for table, column in db.execute(
            """
            SELECT table_name, column_name FROM duckdb_columns()
            WHERE schema_name = 'app' AND column_name LIKE '%account_id%'
              AND table_name IN (SELECT table_name FROM duckdb_tables())
            """
        ).fetchall()
    }
    assert {(t.name, c) for t, c in ACCOUNT_ID_COLUMNS} == in_schema


# --- merging into an id that is not an account -----------------------------


def _pending_merge(db: Database, candidate: str) -> None:
    _link(db, "0a1b2c3d4e5f", "new-key", link_id="link1")
    AccountLinkDecisionsRepo(db).insert(
        decision_id="dec1",
        provisional_account_id="0a1b2c3d4e5f",
        candidate_account_id=candidate,
        confidence_score=None,
        match_signals={},
        decided_by="auto",
        match_reason=None,
        actor="system",
    )


def test_merge_into_an_unlinked_id_is_refused_and_can_be_rejected(
    db: Database,
) -> None:
    _pending_merge(db, NUMBER)
    service = AccountLinksService(db, actor="test")

    with pytest.raises(UserError) as refused:
        service.set("dec1", target_account_id=NUMBER)

    assert refused.value.code == error_codes.MUTATION_CONSTRAINT_VIOLATION
    assert NUMBER not in refused.value.message + (refused.value.hint or "")
    assert _scalar(db, "SELECT account_id FROM app.account_links") == "0a1b2c3d4e5f"

    service.set("dec1", target_account_id=None)
    assert _scalar(db, "SELECT status FROM app.account_link_decisions") == "rejected"


# --- planning --------------------------------------------------------------


def test_plan_leaves_issued_and_demo_ids_alone(db: Database) -> None:
    _link(db, "0a1b2c3d4e5f", NUMBER, link_id="link1")
    _link(db, "SYN00420001", "SYN00420001", link_id="link2")
    plan = AccountIdReissueService(db).plan()
    assert plan.replaceable == 0
    assert not plan.held


def test_an_id_that_two_accounts_could_own_is_held(db: Database) -> None:
    _link(db, "0a1b2c3d4e5f", NUMBER, origin="bank", link_id="link1")
    _link(db, "1a1b2c3d4e5f", NUMBER, origin="union", link_id="link2")
    db.execute(
        "INSERT INTO app.balance_assertions (account_id, assertion_date, balance) "
        "VALUES (?, DATE '2026-01-31', 10)",
        [NUMBER],
    )
    service = AccountIdReissueService(db)
    assert service.plan().held == {NUMBER}
    assert service.apply().replaced == 0
    assert _scalar(db, "SELECT account_id FROM app.balance_assertions") == NUMBER


# --- a whole profile -------------------------------------------------------


@dataclass(frozen=True)
class Profile:
    """What the profile looked like before the reissue."""

    transactions: list[tuple[object, ...]]
    investments: list[tuple[object, ...]]
    gains: list[tuple[object, ...]]
    lots_chosen: int


def _import(db: Database, tmp_path: Path, number: str, name: str) -> str:
    """Import a statement for ``number`` and return its account's id."""
    path = tmp_path / f"{name}.ofx"
    path.write_text(_FIXTURE.read_text().replace("1111", number))
    ImportService(db).import_file(
        path,
        ImportRequest(account_bindings={"@0": "new"}),
        refresh=False,
        interactive=False,
    )
    return str(
        _scalar(
            db, "SELECT account_id FROM app.account_links WHERE ref_value = ?", [number]
        )
    )


def _become_number(db: Database, account_id: str, number: str) -> None:
    """Rewrite an issued id to the account number, as old versions stored it."""
    AccountIdReissueRepo(db).replace_ids({account_id: number})


def _ledger(db: Database) -> tuple[list[tuple[object, ...]], ...]:
    return (
        db.execute(
            "SELECT transaction_id, amount, description FROM core.fct_transactions "
            "ORDER BY ALL"
        ).fetchall(),
        db.execute(
            "SELECT investment_transaction_id, type, quantity, amount "
            "FROM core.fct_investment_transactions ORDER BY ALL"
        ).fetchall(),
        db.execute(
            "SELECT acquisition_date, quantity, cost_basis "
            "FROM core.fct_realized_gains ORDER BY ALL"
        ).fetchall(),
    )


def _secret_store() -> MagicMock:
    store = MagicMock()
    store.get_key.return_value = "test-encryption-key-for-unit-tests"
    return store


def _open(path: Path) -> Database:
    return Database(
        path,
        secret_store=_secret_store(),
        no_auto_upgrade=True,
        assume_initialized=True,
        read_only=False,
    )


@pytest.fixture(scope="module")
def _built(  # built once, since it rebuilds the models several times
    _db_template: Path, tmp_path_factory: pytest.TempPathFactory
) -> tuple[Path, Profile]:
    directory = tmp_path_factory.mktemp("numbered")
    path = directory / "profile.duckdb"
    shutil.copy(_db_template, path)
    set_current_profile("test")  # the per-test one is not set yet
    with _open(path) as db:
        profile = _fill(db, directory)
    return path, profile


@pytest.fixture()
def numbered(_built: tuple[Path, Profile]) -> Profile:
    """What the ``db`` fixture's profile holds before the reissue."""
    return _built[1]


@pytest.fixture()
def db(
    request: pytest.FixtureRequest, _db_template: Path, tmp_path: Path
) -> Generator[Database, None, None]:
    """An empty profile, or the numbered one for a test that asks for it."""
    source = _db_template
    if "numbered" in request.fixturenames:
        source = request.getfixturevalue("_built")[0]
    path = tmp_path / "test.duckdb"
    shutil.copy(source, path)
    with _open(path) as database:
        yield database


def _fill(db: Database, tmp_path: Path) -> Profile:
    """An account whose id is its number, with something in every kind of table."""
    _become_number(db, _import(db, tmp_path, NUMBER, "statement"), NUMBER)
    _transform(db)
    AccountService(db).settings_update(
        NUMBER,
        actor="cli",
        account_type="investment",
        default_cost_basis_method="specific",
    )
    BalanceService(db).assert_balance(
        NUMBER, date(2026, 1, 31), Decimal("1487.50"), actor="cli"
    )
    TransactionService(db).create_manual_batch(
        [
            {
                "account": NUMBER,
                "amount": Decimal("-4.00"),
                "transaction_date": "2026-01-10",
                "description": "Cash snack",
            }
        ],
        actor="cli",
    )
    investments = InvestmentService(db)
    security = investments.upsert_security(
        security_id=None, name="Test Fund", security_type="equity", actor="cli"
    )

    def record(type_: str, day: int, quantity: str, amount: str) -> str:
        return investments.record_event(
            account_ref=NUMBER,
            security_ref=security,
            type_=type_,
            subtype=None,
            trade_date=date(2026, 1, day),
            quantity=Decimal(quantity),
            price=None,
            amount=Decimal(amount),
            fees=None,
            acquired=None,
            basis=None,
            currency_code="USD",
            description=None,
            actor="cli",
            created_by="cli",
        )[0]

    record("buy", 2, "1", "-100.00")
    record("buy", 3, "1", "-150.00")
    sold = record("sell", 20, "-1", "200.00")
    _transform(db)
    second_lot = _scalar(
        db,
        "SELECT lot_id FROM core.fct_investment_lots "
        "WHERE acquisition_date = DATE '2026-01-03'",
    )
    sold_id = _scalar(
        db,
        "SELECT investment_transaction_id FROM core.fct_investment_transactions "
        "WHERE type = 'sell'",
    )
    assert sold and second_lot and sold_id
    investments.select_lots(
        str(sold_id), [(str(second_lot), Decimal("1"))], actor="cli"
    )
    _transform(db)
    transactions, events, gains = _ledger(db)
    assert len(transactions) == 3
    assert len(events) == 3
    assert gains == [(date(2026, 1, 3), Decimal("1"), Decimal("150.00"))]
    return Profile(transactions, events, gains, 1)


def _attached(db: Database, new_id: str, before: Profile) -> None:
    """Everything the profile held is on ``new_id``, under the same ids."""
    assert _ledger(db) == (before.transactions, before.investments, before.gains)
    for relation in (
        "core.dim_accounts",
        "core.fct_transactions",
        "core.fct_investment_transactions",
        "core.fct_investment_lots",
        "app.balance_assertions",
        "app.account_settings",
        "app.account_names",
    ):
        assert db.execute(
            f"SELECT DISTINCT account_id FROM {relation}"  # noqa: S608  # fixed test names
        ).fetchall() == [(new_id,)], relation
    assert (
        _scalar(
            db,
            "SELECT COUNT(*) FROM app.lot_selections "
            "JOIN core.fct_investment_lots USING (lot_id)",
        )
        == before.lots_chosen
    )


@pytest.mark.integration
@pytest.mark.slow
def test_a_number_id_is_replaced_everywhere_and_nothing_moves(
    db: Database, numbered: Profile
) -> None:
    service = AccountIdReissueService(db, actor="cli")
    plan = service.plan()
    assert plan.renamed == {NUMBER}

    members = db.execute(
        "SELECT membership_id FROM app.investment_event_members "
        "WHERE retired_at IS NULL ORDER BY ALL"
    ).fetchall()
    result = service.apply()
    assert (result.replaced, result.held) == (1, 0)
    _transform(db)
    # Undoing a lot choice writes back the audited lot ids, so they move too.
    assert (
        db.execute("""
        SELECT after_value ->> '$.selections[0].lot_id' FROM app.audit_log
        WHERE action = 'lot_selections.set'
        EXCEPT SELECT lot_id FROM core.fct_investment_lots
    """).fetchall()
        == []
    )

    new_id = str(_scalar(db, "SELECT account_id FROM core.dim_accounts"))
    assert is_issued_id(new_id)
    _attached(db, new_id, numbered)
    # The refresh found nothing to re-review: the same memberships are live.
    assert (
        db.execute(
            "SELECT membership_id FROM app.investment_event_members "
            "WHERE retired_at IS NULL ORDER BY ALL"
        ).fetchall()
        == members
    )
    # Only columns that hold source keys, and are masked for it, still do, and
    # the audit images of the first.
    assert _places_holding(db, NUMBER) <= {
        "import_log.account_names",
        "account_links.ref_value",
        "audit_log.before_value",
        "audit_log.after_value",
    }
    assert not _scalar(
        db,
        "SELECT COUNT(*) FROM app.audit_log WHERE contains(target_id, ?) "
        "OR before_value->>'$.account_id' = ? OR after_value->>'$.account_id' = ?",
        [NUMBER, NUMBER, NUMBER],
    )
    assert service.plan().replaceable == 0
    assert service.apply().replaced == 0


@pytest.mark.integration
@pytest.mark.slow
def test_the_reissue_cannot_be_undone(db: Database, numbered: Profile) -> None:
    with operation() as operation_id:
        AccountIdReissueService(db).apply()
    operation_id = str(
        _scalar(
            db,
            "SELECT operation_id FROM app.audit_log "
            "WHERE action = 'account_id.reissue'",
        )
    )
    with pytest.raises(UserError):
        UndoService(db).undo(operation_id, actor="cli")
    assert not _scalar(
        db, "SELECT COUNT(*) FROM app.account_names WHERE account_id = ?", [NUMBER]
    )


@pytest.mark.integration
@pytest.mark.slow
def test_an_id_left_behind_by_a_later_import_joins_that_account(
    db: Database, numbered: Profile
) -> None:
    """A re-import gave the account a new id; its curation stayed on the number."""
    owner = "0a1b2c3d4e5f"
    db.execute(
        "UPDATE app.account_links SET account_id = ? WHERE account_id = ?",
        [owner, NUMBER],
    )
    service = AccountIdReissueService(db)
    assert service.plan().folded == {NUMBER: owner}
    assert service.apply().replaced == 1
    _transform(db)
    _attached(db, owner, numbered)
    assert service.plan().replaceable == 0


def _merge_away(db: Database, tmp_path: Path) -> tuple[str, str]:
    """Merge the numbered account into a second one; return it and the operation."""
    survivor = _import(db, tmp_path, OTHER_NUMBER, "other")
    _transform(db)  # the merge moves lot choices, which needs the survivor built
    AccountLinkDecisionsRepo(db).insert(
        decision_id="dec1",
        provisional_account_id=NUMBER,
        candidate_account_id=survivor,
        confidence_score=None,
        match_signals={},
        decided_by="auto",
        match_reason=None,
        actor="system",
    )
    with operation() as merge:
        AccountLinksService(db, actor="cli").set("dec1", target_account_id=survivor)
    _transform(db)
    return survivor, merge


@pytest.mark.integration
@pytest.mark.slow
def test_a_merged_away_number_keeps_its_rows_on_the_surviving_account(
    db: Database, tmp_path: Path, numbered: Profile
) -> None:
    survivor, _ = _merge_away(db, tmp_path)
    before = _ledger(db)

    result = AccountIdReissueService(db).apply()
    assert (result.replaced, result.held) == (1, 0)
    _transform(db)

    assert _ledger(db) == before
    assert db.execute("SELECT account_id FROM core.dim_accounts").fetchall() == [
        (survivor,)
    ]
    for table in ("core.fct_investment_transactions", "core.fct_transactions"):
        assert db.execute(
            f"SELECT DISTINCT account_id FROM {table}"  # noqa: S608  # literal table names
        ).fetchall() == [(survivor,)]
    decision = db.execute(
        "SELECT provisional_account_id, status FROM app.account_link_decisions"
    ).fetchone()
    assert decision is not None
    reissued = str(decision[0])
    assert is_issued_id(reissued)
    assert decision[1] == "accepted"
    assert not AccountResolver(db, actor="cli").knows_account_id(reissued)


@pytest.mark.integration
@pytest.mark.slow
def test_undoing_an_earlier_merge_brings_hand_entered_rows_back(
    db: Database, tmp_path: Path, numbered: Profile
) -> None:
    # Undoing a merge is refused while lots are chosen by hand, repair or not.
    db.execute("DELETE FROM app.lot_selections")
    _, merge = _merge_away(db, tmp_path)
    AccountIdReissueService(db).apply()
    _transform(db)
    reissued = _scalar(
        db, "SELECT provisional_account_id FROM app.account_link_decisions"
    )
    assert reissued != NUMBER

    UndoService(db).undo(merge, actor="cli")
    _transform(db)

    for sql in (
        "SELECT DISTINCT account_id FROM core.fct_investment_transactions",
        "SELECT account_id FROM core.fct_transactions WHERE source_type = 'manual'",
    ):
        assert db.execute(sql).fetchall() == [(reissued,)]


@pytest.mark.integration
@pytest.mark.slow
def test_a_failure_leaves_the_profile_as_it_was(
    db: Database, numbered: Profile, monkeypatch: pytest.MonkeyPatch
) -> None:
    def stop(*_: object, **__: object) -> None:
        raise RuntimeError("stopped")

    monkeypatch.setattr(AccountIdReissueRepo, "record", stop)
    with pytest.raises(RuntimeError, match="stopped"):
        AccountIdReissueService(db).apply()
    _attached(db, NUMBER, numbered)


@pytest.mark.integration
@pytest.mark.slow
def test_doctor_points_at_the_command_without_naming_the_id(
    db: Database, numbered: Profile
) -> None:
    def check() -> tuple[str, str]:
        result = next(
            r
            for r in DoctorService(db).run_all().invariants
            if r.name == "account_ids_issued"
        )
        return result.status, repr(result)

    status, text = check()
    assert status == "warn"
    assert "moneybin db reissue-account-ids" in text
    assert NUMBER not in text

    AccountIdReissueService(db).apply()
    assert check()[0] == "pass"
