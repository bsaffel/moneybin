"""V093 keeps one category id per row and drops the names copied beside it."""

from __future__ import annotations

import importlib
import json
from typing import Any

import duckdb
import pytest

from moneybin.database import Database
from moneybin.errors import UserError
from moneybin.repositories.budgets_repo import BudgetsRepo
from moneybin.repositories.transaction_splits_repo import TransactionSplitsRepo
from moneybin.services.audit_service import AuditService
from tests.moneybin.db_helpers import ensure_category
from tests.moneybin.migration_helpers import (
    column_exists,
    column_info,
    insert_rows,
    run_migration,
)

_V093: Any = importlib.import_module(
    "moneybin.sql.migrations.V093__store_category_ids_only"
)

#: Each table's key column, the columns an old row needed, and their values.
_ROWS: dict[str, tuple[str, tuple[str, ...], tuple[Any, ...]]] = {
    "transaction_categories": ("transaction_id", (), ()),
    "transaction_splits": (
        "split_id",
        ("transaction_id", "amount", "created_by"),
        ("t", 1, "cli"),
    ),
    "budgets": ("budget_id", ("monthly_amount", "start_month"), (100, "2026-01")),
    "categorization_rules": (
        "rule_id",
        ("name", "merchant_pattern"),
        ("Rule", "COFFEE"),
    ),
    "proposed_rules": ("proposed_rule_id", ("merchant_pattern",), ("COFFEE",)),
    "user_merchants": (
        "merchant_id",
        ("canonical_name", "created_by"),
        ("Cafe", "user"),
    ),
}
_REQUIRED = {
    "transaction_categories",
    "budgets",
    "categorization_rules",
    "proposed_rules",
}
_INDEXES = {
    "idx_transaction_splits_txn",
    "idx_proposed_rules_pattern_status",
    "idx_proposed_rules_rule_id",
}


@pytest.fixture()
def old(db: Database) -> Database:
    """The six tables as V092 left them: names present, every id optional."""
    for index in _INDEXES:
        db.execute(f"DROP INDEX app.{index}")
    for table in _ROWS:
        if table in _REQUIRED:
            db.execute(f"ALTER TABLE app.{table} ALTER category_id DROP NOT NULL")
        db.execute(f"ALTER TABLE app.{table} ADD COLUMN category VARCHAR")
        if table != "budgets":
            db.execute(f"ALTER TABLE app.{table} ADD COLUMN subcategory VARCHAR")
    db.execute(
        "CREATE INDEX idx_transaction_splits_txn "
        "ON app.transaction_splits(transaction_id)"
    )
    db.execute(
        "CREATE INDEX idx_proposed_rules_pattern_status "
        "ON app.proposed_rules(merchant_pattern, status)"
    )
    db.execute("CREATE INDEX idx_proposed_rules_rule_id ON app.proposed_rules(rule_id)")
    return db


def _add(
    db: Database, table: str, key: str, category: str | None, category_id: str | None
) -> None:
    key_column, columns, values = _ROWS[table]
    insert_rows(
        db,
        "app",
        table,
        (key_column, *columns, "category", "category_id"),
        [(key, *values, category, category_id)],
    )


def _category_ids(db: Database, table: str) -> dict[str, str | None]:
    return dict(
        db.execute(
            f"SELECT {_ROWS[table][0]}, category_id FROM app.{table}"  # noqa: S608  # test literals
        ).fetchall()
    )


@pytest.mark.parametrize("table", _ROWS)
def test_each_row_keeps_its_category(old: Database, table: str) -> None:
    groceries = ensure_category(old, "Groceries")
    travel = ensure_category(old, "Travel")
    _add(old, table, "linked", "An outdated name", travel)
    _add(old, table, "name_only", "Groceries", None)
    _add(old, table, "dangling", "Groceries", "deleted")
    _add(old, table, "unknown", "Pottery", None)

    run_migration(old, _V093.migrate)

    pottery = ensure_category(old, "Pottery")
    assert _category_ids(old, table) == {
        "linked": travel,
        "name_only": groceries,
        "dangling": groceries,
        "unknown": pottery,
    }
    assert old.execute("SELECT COUNT(*) FROM app.user_categories").fetchone() == (3,)
    assert not column_exists(old, "app", table, "category")
    assert not column_exists(old, "app", table, "subcategory")
    assert column_info(old, "app", table, "category_id")[1] is (table not in _REQUIRED)


def test_a_subcategory_is_matched_together_with_its_category(old: Database) -> None:
    ensure_category(old, "Food")
    coffee = ensure_category(old, "Food", "Coffee")
    insert_rows(
        old,
        "app",
        "transaction_categories",
        ("transaction_id", "category", "subcategory"),
        [("known", "Food", "Coffee"), ("new", "Food", "Tea")],
    )

    run_migration(old, _V093.migrate)

    assert _category_ids(old, "transaction_categories") == {
        "known": coffee,
        "new": ensure_category(old, "Food", "Tea"),
    }
    assert old.execute("SELECT COUNT(*) FROM app.user_categories").fetchone() == (3,)


def test_tables_share_one_created_category_with_an_audit_record(old: Database) -> None:
    _add(old, "budgets", "b", "Pottery", None)
    _add(old, "categorization_rules", "r", "Pottery", None)

    run_migration(old, _V093.migrate)

    [(target_id, actor, after)] = old.execute(
        """
        SELECT target_id, actor, after_value FROM app.audit_log
        WHERE action = 'user_category.insert'
        """
    ).fetchall()
    assert (
        _category_ids(old, "budgets")["b"]
        == _category_ids(old, "categorization_rules")["r"]
        == target_id
    )
    assert actor == "system"
    assert json.loads(after)["category"] == "Pottery"


def test_rows_without_a_category_stay_without_one(old: Database) -> None:
    _add(old, "user_merchants", "m", None, None)
    _add(old, "transaction_splits", "s", None, None)

    run_migration(old, _V093.migrate)

    assert _category_ids(old, "user_merchants") == {"m": None}
    assert _category_ids(old, "transaction_splits") == {"s": None}


def test_indexes_survive_and_a_second_run_changes_nothing(old: Database) -> None:
    _add(old, "proposed_rules", "p", "Pottery", None)
    _add(old, "transaction_splits", "s", "Pottery", None)

    run_migration(old, _V093.migrate)
    run_migration(old, _V093.migrate)

    indexes = {
        row[0]
        for row in old.execute("SELECT index_name FROM duckdb_indexes()").fetchall()
    }
    assert _INDEXES <= indexes
    assert old.execute("SELECT COUNT(*) FROM app.user_categories").fetchone() == (1,)


def test_a_required_id_can_no_longer_be_left_out(old: Database) -> None:
    run_migration(old, _V093.migrate)

    with pytest.raises(duckdb.ConstraintException, match="NOT NULL"):
        insert_rows(
            old,
            "app",
            "budgets",
            ("budget_id", "monthly_amount", "start_month"),
            [("b", 100, "2026-01")],
        )


def test_an_older_change_can_still_be_undone(old: Database) -> None:
    """An audit image from before the upgrade still names the category."""
    groceries = ensure_category(old, "Groceries")
    AuditService(old).record_audit_event(
        action="budget.delete",
        target=("app", "budgets", "b"),
        before={
            "budget_id": "b",
            "category": "Groceries",
            "category_id": groceries,
            "monthly_amount": "100.00",
            "start_month": "2026-01",
            "end_month": None,
            "created_at": "2026-01-01T00:00:00.000000Z",
            "updated_at": "2026-01-01T00:00:00.000000Z",
        },
        after=None,
        actor="cli",
    )
    run_migration(old, _V093.migrate)

    [event] = AuditService(old).list_events(action_pattern="budget.delete")
    BudgetsRepo(old).undo_event(event, actor="cli")

    assert _category_ids(old, "budgets") == {"b": groceries}


@pytest.mark.parametrize("known", [True, False])
def test_undo_finds_the_category_of_an_older_row_by_name(
    old: Database, known: bool
) -> None:
    """An older image can name a category without an id; it must not vanish."""
    AuditService(old).record_audit_event(
        action="split.remove",
        target=("app", "transaction_splits", "s"),
        before={
            "split_id": "s",
            "transaction_id": "t",
            "amount": "-5.00",
            "category": "Legacy",
            "subcategory": "Old",
            "category_id": None,
            "note": None,
            "ord": 0,
            "created_at": "2026-01-01T00:00:00.000000Z",
            "created_by": "cli",
        },
        after=None,
        actor="cli",
    )
    run_migration(old, _V093.migrate)
    category_id = ensure_category(old, "Legacy", "Old") if known else None

    [event] = AuditService(old).list_events(action_pattern="split.remove")
    if known:
        TransactionSplitsRepo(old).undo_event(event, actor="cli")
        assert _category_ids(old, "transaction_splits") == {"s": category_id}
    else:
        with pytest.raises(UserError, match="no longer exists"):
            TransactionSplitsRepo(old).undo_event(event, actor="cli")
