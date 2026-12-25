"""Every method on ``BaseRepo._audited_write`` / ``_audited_delete`` undoes cleanly.

One contract, checked for each method that uses the shared helpers: one audit
row, whose images are the stored row before and after, and an undo and redo that
put the table back exactly.
"""

from __future__ import annotations

from collections.abc import Callable
from decimal import Decimal
from typing import Any

import pytest

from moneybin.database import Database
from moneybin.repositories.base import BaseRepo
from moneybin.repositories.budgets_repo import BudgetsRepo
from moneybin.repositories.categorization_rules_repo import CategorizationRulesRepo
from moneybin.repositories.imports_repo import ImportsRepo
from moneybin.repositories.proposed_rules_repo import ProposedRulesRepo
from moneybin.repositories.rule_conflicts_repo import RuleConflictsRepo
from moneybin.repositories.user_categories_repo import (
    CategoryOverridesRepo,
    UserCategoriesRepo,
)
from moneybin.repositories.user_merchants_repo import UserMerchantsRepo
from moneybin.services.audit_service import AuditEvent

type Table = dict[tuple[Any, ...], dict[str, Any]]

#: One write. Receives the ``target_id`` the scenario's first write produced.
type Step = Callable[[Any, str], AuditEvent | None]

_RULE: dict[str, Any] = {
    "name": "Coffee",
    "merchant_pattern": "COFFEE",
    "match_type": "contains",
    "min_amount": Decimal("1.00"),
    "max_amount": None,
    "account_id": None,
    "category": "Food & Drink",
    "subcategory": "Coffee",
    "category_id": None,
    "priority": 10,
    "actor": "cli",
}


def _propose(repo: ProposedRulesRepo, _: str) -> AuditEvent:
    return repo.insert(
        merchant_pattern="COFFEE",
        match_type="contains",
        category="Food & Drink",
        subcategory="Coffee",
        category_id=None,
        status="pending",
        sample_txn_ids=["txn_1", "txn_2"],
        actor="system",
    )


def _conflict(repo: RuleConflictsRepo, _: str) -> AuditEvent:
    return repo.set(
        conflict_id="conflict_1",
        matcher_digest="digest",
        existing_rule_id="rule_1",
        existing_rule_updated_at="2026-01-01T00:00:00Z",
        existing_name="Coffee",
        existing_category="Food & Drink",
        existing_subcategory=None,
        existing_priority=10,
        proposed_name="Cafes",
        proposed_merchant_pattern="COFFEE",
        proposed_match_type="contains",
        proposed_min_amount=Decimal("1.00"),
        proposed_max_amount=None,
        proposed_account_id=None,
        proposed_category="Dining",
        proposed_subcategory=None,
        proposed_priority=20,
        proposed_created_by="user",
        actor="cli",
    )


SCENARIOS: dict[str, tuple[type[BaseRepo], list[Step]]] = {
    "budgets": (
        BudgetsRepo,
        [
            lambda r, _: r.insert(
                category="Groceries",
                category_id=None,
                monthly_amount=Decimal("400.00"),
                start_month="2026-01",
                actor="cli",
            ),
            lambda r, id_: r.update(
                id_, monthly_amount=Decimal("450.50"), category_id="c1", actor="cli"
            ),
            lambda r, id_: r.delete(id_, actor="cli"),
        ],
    ),
    "categorization_rules": (
        CategorizationRulesRepo,
        [
            lambda r, _: r.insert(**_RULE, created_by="user"),
            lambda r, id_: r.deactivate(id_, actor="cli", context={"reason": "test"}),
            lambda r, id_: r.set_target(id_, **_RULE | {"priority": 5}),
            lambda r, id_: r.delete(id_, actor="cli"),
        ],
    ),
    "category_overrides": (
        CategoryOverridesRepo,
        [
            lambda r, _: r.set_active("c1", is_active=False, actor="cli"),
            lambda r, id_: r.set_active(id_, is_active=True, actor="cli"),
        ],
    ),
    "imports": (
        ImportsRepo,
        [
            lambda r, _: r.set("import_1", labels=["tax"], actor="cli"),
            lambda r, id_: r.set(id_, labels=["tax", "2026"], actor="mcp"),
        ],
    ),
    "proposed_rules_approved": (
        ProposedRulesRepo,
        [
            _propose,
            lambda r, id_: r.reinforce(
                id_,
                trigger_count=2,
                sample_txn_ids=["txn_3"],
                status="pending",
                category_id="c1",
                actor="system",
            ),
            lambda r, id_: r.mark_approved(id_, rule_id="rule_1", actor="cli"),
            lambda r, id_: r.delete(id_, actor="cli"),
        ],
    ),
    "proposed_rules_rejected": (
        ProposedRulesRepo,
        [_propose, lambda r, id_: r.mark_rejected(id_, actor="cli")],
    ),
    "proposed_rules_superseded": (
        ProposedRulesRepo,
        [_propose, lambda r, id_: r.supersede(id_, actor="system")],
    ),
    "rule_conflicts": (
        RuleConflictsRepo,
        [
            _conflict,
            lambda r, id_: r.resolve(
                id_, resolution="cancel", resolved_rule_id=None, actor="cli"
            ),
            _conflict,
            lambda r, _: r.prune_stale(
                "rule_1", keep_updated_at="2026-02-01T00:00:00Z", actor="cli"
            )[0],
        ],
    ),
    "user_categories": (
        UserCategoriesRepo,
        [
            lambda r, _: r.insert(category="Hobbies", description="Fun", actor="cli"),
            lambda r, id_: r.update_active(id_, is_active=False, actor="cli"),
            lambda r, id_: r.delete(id_, actor="cli"),
        ],
    ),
    "user_merchants": (
        UserMerchantsRepo,
        [
            lambda r, _: r.insert(
                raw_pattern=None,
                match_type="oneOf",
                canonical_name="Cafe",
                category="Food & Drink",
                subcategory=None,
                category_id=None,
                created_by="user",
                exemplars=["CAFE 1"],
                actor="cli",
            ),
            lambda r, id_: r.append_exemplar(id_, "CAFE 2", actor="cli"),
            lambda r, id_: r.delete(id_, actor="cli"),
        ],
    ),
}


def _table(repo: BaseRepo) -> Table:
    """The whole live table by primary key, as audit images would record it."""
    cursor = repo._db.execute(f"SELECT * FROM {repo.table_ref.full_name}")  # noqa: S608  # TableRef constant
    names = [column[0] for column in cursor.description or []]
    rows = [
        dict(zip(names, values, strict=True)) | _decoded(repo, names, values)
        for values in cursor.fetchall()
    ]
    return {
        tuple(row[pk] for pk in repo.pk_columns): repo._serialize_for_audit(row) or {}
        for row in rows
    }


def _decoded(
    repo: BaseRepo, names: list[str], values: tuple[Any, ...]
) -> dict[str, Any]:
    by_name = dict(zip(names, values, strict=True))
    return repo._decode_row(tuple(by_name[column] for column in repo.columns))


def _changed(old: Table, new: Table) -> tuple[Any, Any]:
    """The one row that differs, as (before, after)."""
    before = [row for key, row in old.items() if new.get(key) != row]
    after = [row for key, row in new.items() if old.get(key) != row]
    assert len(before) <= 1 and len(after) <= 1
    return (before or [None])[0], (after or [None])[0]


@pytest.mark.unit
@pytest.mark.parametrize("name", SCENARIOS)
def test_each_write_is_audited_and_undoable(db: Database, name: str) -> None:
    repo_type, steps = SCENARIOS[name]
    repo = repo_type(db)
    target_id = ""
    for step in steps:
        old = _table(repo)
        audited = _audit_count(db)
        event = step(repo, target_id)
        assert event is not None
        target_id = target_id or str(event.target_id)
        new = _table(repo)

        assert _audit_count(db) == audited + 1
        assert (event.before_value, event.after_value) == _changed(old, new)
        assert event.target_id == repo._row_target_id(
            event.after_value or event.before_value or {}
        )

        undo = repo.undo_event(event, actor="cli")
        assert undo is not None
        assert undo.target_id == event.target_id
        assert _table(repo) == old
        assert repo.undo_event(undo, actor="cli") is not None
        assert _table(repo) == new


def _audit_count(db: Database) -> int:
    row = db.execute("SELECT COUNT(*) FROM app.audit_log").fetchone()
    assert row is not None
    return int(row[0])
