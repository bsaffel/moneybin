"""``BaseRepo._require_admissible``: undo refuses to restore inadmissible text.

Issue #547: #517 made the write path refuse a whitespace-only
category/subcategory, but the generic undo reverser (``BaseRepo.undo_event``)
writes a captured before-image back verbatim with no validator in the path —
so undoing a delete captured before #517 shipped (or, at the repo layer used
directly here, any row a caller wrote around the service-layer check) could
resurrect a value no live write path can produce. ``_require_admissible``
closes this by revalidating each affected table's declared
``_CATEGORY_TEXT_COLUMNS`` through the same ``validate_category_text`` the
write path calls, refusing with ``error_codes.UNDO_VALUE_INADMISSIBLE``
instead of writing the row back.

A table that names its category by id instead refuses to restore a row whose
category has since been deleted, and a category that is in use cannot be undone
away.

Repos, not services, are exercised directly: ``BaseRepo.insert``/``delete``
carry no validation of their own (validation is a service-layer concern), so
calling them with a blank category is the same shape a pre-#517 audit row
would have — no service-layer bypass or synthetic ``AuditEvent`` needed.
"""

from __future__ import annotations

from collections.abc import Callable
from decimal import Decimal

import pytest

from moneybin import error_codes
from moneybin.database import Database
from moneybin.errors import UserError
from moneybin.repositories.base import BaseRepo
from moneybin.repositories.budgets_repo import BudgetsRepo
from moneybin.repositories.categorization_decisions_repo import (
    CategorizationDecisionsRepo,
)
from moneybin.repositories.categorization_rules_repo import CategorizationRulesRepo
from moneybin.repositories.proposed_rules_repo import ProposedRulesRepo
from moneybin.repositories.rule_conflicts_repo import RuleConflictsRepo
from moneybin.repositories.transaction_categories_repo import TransactionCategoriesRepo
from moneybin.repositories.transaction_splits_repo import TransactionSplitsRepo
from moneybin.repositories.user_categories_repo import UserCategoriesRepo
from moneybin.repositories.user_merchants_repo import UserMerchantsRepo
from moneybin.services.audit_service import AuditEvent
from tests.moneybin.db_helpers import ensure_category


class TestUserCategoriesRefusesInadmissibleRestore:
    """app.user_categories: undo refuses a blank category/subcategory."""

    def test_delete_undo_refuses_blank_category(self, db: Database) -> None:
        repo = UserCategoriesRepo(db)
        cid = repo.insert(category="   ", actor="user").target_id
        assert cid is not None
        delete_event = repo.delete(cid, actor="user")

        with pytest.raises(UserError) as exc_info:
            repo.undo_event(delete_event, actor="user")

        assert exc_info.value.code == error_codes.UNDO_VALUE_INADMISSIBLE
        assert "category" in str(exc_info.value)
        # Refused, not partially applied.
        row = db.execute(
            "SELECT 1 FROM app.user_categories WHERE category_id = ?", [cid]
        ).fetchone()
        assert row is None
        # The refusal is not a dead end: recovery_actions names the concrete
        # next step (inspect the operation, recreate through the normal write
        # path) rather than leaving an empty list beside a non-recovery_no_path
        # code (data-recovery-contract.md Resolved Design Decision 6).
        assert exc_info.value.recovery_actions is not None
        action = exc_info.value.recovery_actions[0]
        assert action.tool == "system_audit"
        assert action.arguments == {
            "view": "detail",
            "operation_id": delete_event.operation_id,
        }

    def test_update_undo_refuses_blank_category(self, db: Database) -> None:
        """The UPDATE-restore branch shares the same guard as DELETE-restore.

        Simulates a legacy row that already carries a blank category (as if
        written before #517) and is then touched by an unrelated field update
        (``update_active``) — the before-image restore must still refuse.
        """
        repo = UserCategoriesRepo(db)
        cid = repo.insert(category="Dining", actor="user").target_id
        assert cid is not None
        db.conn.execute(
            "UPDATE app.user_categories SET category = '   ' WHERE category_id = ?",
            [cid],
        )
        update_event = repo.update_active(cid, is_active=False, actor="user")

        with pytest.raises(UserError) as exc_info:
            repo.undo_event(update_event, actor="user")

        assert exc_info.value.code == error_codes.UNDO_VALUE_INADMISSIBLE


def _delete_merchant(db: Database, category_id: str) -> tuple[BaseRepo, AuditEvent]:
    repo = UserMerchantsRepo(db)
    merchant_id = repo.insert(
        raw_pattern="AMZN",
        match_type="contains",
        canonical_name="Amazon",
        category_id=category_id,
        created_by="user",
        exemplars=None,
        actor="user",
    ).target_id
    assert merchant_id is not None
    return repo, repo.delete(merchant_id, actor="user")


def _delete_split(db: Database, category_id: str) -> tuple[BaseRepo, AuditEvent]:
    repo = TransactionSplitsRepo(db)
    repo.insert(
        split_id="split1",
        transaction_id="txn_1",
        amount=Decimal("10.00"),
        category_id=category_id,
        note=None,
        ord=0,
        actor="cli",
    )
    return repo, repo.delete(split_id="split1", actor="cli")


def _delete_budget(db: Database, category_id: str) -> tuple[BaseRepo, AuditEvent]:
    repo = BudgetsRepo(db)
    budget_id = repo.insert(
        category_id=category_id,
        monthly_amount=Decimal("500.00"),
        start_month="2026-01",
        actor="cli",
    ).target_id
    assert budget_id is not None
    return repo, repo.delete(budget_id, actor="cli")


def _delete_rule(db: Database, category_id: str) -> tuple[BaseRepo, AuditEvent]:
    repo = CategorizationRulesRepo(db)
    rule_id = repo.insert(
        name="Coffee rule",
        merchant_pattern="STARBUCKS",
        match_type="contains",
        min_amount=None,
        max_amount=None,
        account_id=None,
        category_id=category_id,
        priority=100,
        created_by="user",
        actor="cli",
    ).target_id
    assert rule_id is not None
    event = repo.delete(rule_id, actor="cli")
    assert event is not None
    return repo, event


def _delete_proposal(db: Database, category_id: str) -> tuple[BaseRepo, AuditEvent]:
    repo = ProposedRulesRepo(db)
    proposed_rule_id = repo.insert(
        merchant_pattern="STARBUCKS",
        match_type="contains",
        category_id=category_id,
        status="pending",
        sample_txn_ids=["txn_1"],
        actor="cli",
    ).target_id
    assert proposed_rule_id is not None
    return repo, repo.delete(proposed_rule_id, actor="cli")


def _clear_transaction(db: Database, category_id: str) -> tuple[BaseRepo, AuditEvent]:
    repo = TransactionCategoriesRepo(db)
    repo.set("txn_1", category_id=category_id, actor="cli")
    event = repo.clear("txn_1", actor="cli")
    assert event is not None
    return repo, event


_REFERENCING_ROWS = [
    _delete_merchant,
    _delete_split,
    _delete_budget,
    _delete_rule,
    _delete_proposal,
    _clear_transaction,
]


@pytest.mark.parametrize("delete_row", _REFERENCING_ROWS)
class TestRowsThatNameACategoryById:
    """Undo brings back a row only while its category still exists."""

    def test_refuses_when_the_category_is_gone(
        self,
        db: Database,
        delete_row: Callable[[Database, str], tuple[BaseRepo, AuditEvent]],
    ) -> None:
        category_id = ensure_category(db, "Dining")
        repo, event = delete_row(db, category_id)
        UserCategoriesRepo(db).delete(category_id, actor="cli")

        with pytest.raises(UserError, match="no longer exists") as exc_info:
            repo.undo_event(event, actor="cli")

        assert exc_info.value.code == error_codes.UNDO_VALUE_INADMISSIBLE
        assert exc_info.value.recovery_actions
        assert db.execute(
            f"SELECT COUNT(*) FROM {repo.table_ref.full_name}"  # noqa: S608  # TableRef constant
        ).fetchone() == (0,)

    def test_restores_the_row_while_the_category_exists(
        self,
        db: Database,
        delete_row: Callable[[Database, str], tuple[BaseRepo, AuditEvent]],
    ) -> None:
        category_id = ensure_category(db, "Dining")
        repo, event = delete_row(db, category_id)

        repo.undo_event(event, actor="cli")

        assert db.execute(
            f"SELECT category_id FROM {repo.table_ref.full_name}"  # noqa: S608  # TableRef constant
        ).fetchall() == [(category_id,)]


def test_undo_refuses_to_remove_a_category_in_use(db: Database) -> None:
    repo = UserCategoriesRepo(db)
    created = repo.insert(category="Dining", actor="cli")
    assert created.target_id is not None
    BudgetsRepo(db).insert(
        category_id=created.target_id,
        monthly_amount=Decimal("500.00"),
        start_month="2026-01",
        actor="cli",
    )

    with pytest.raises(UserError, match="used by budgets") as exc_info:
        repo.undo_event(created, actor="cli")

    assert exc_info.value.code == error_codes.TAXONOMY_CATEGORY_HAS_REFERENCES


class TestRuleConflictsRefusesInadmissibleRestore:
    """app.rule_conflicts: undo refuses a blank existing/proposed category.

    Found by the same schema sweep as ``transaction_categories`` — this repo
    uses the generic ``undo_event`` unmodified, so ``prune_stale``'s
    DELETE-undo (exercised here) and ``resolve``'s UPDATE-undo are both
    exposed the same way ``categorization_rules``/``proposed_rules`` are.
    """

    def test_delete_undo_refuses_blank_proposed_category(self, db: Database) -> None:
        repo = RuleConflictsRepo(db)
        repo.set(
            conflict_id="conflict1",
            matcher_digest="digest1",
            existing_rule_id="rule1",
            existing_rule_updated_at="2026-01-01 00:00:00",
            existing_name="Existing rule",
            existing_category="Dining",
            existing_subcategory=None,
            existing_priority=100,
            proposed_name="Proposed rule",
            proposed_merchant_pattern="STARBUCKS",
            proposed_match_type="contains",
            proposed_min_amount=None,
            proposed_max_amount=None,
            proposed_account_id=None,
            proposed_category="   ",
            proposed_subcategory=None,
            proposed_priority=100,
            proposed_created_by="ai",
            actor="cli",
        )
        # A different existing_rule_updated_at than the one just stored marks
        # the pending conflict stale, so prune_stale deletes it — a real
        # DELETE-undo scenario, not a synthetic before-image.
        delete_events = repo.prune_stale(
            "rule1", keep_updated_at="2026-01-02 00:00:00", actor="cli"
        )
        assert len(delete_events) == 1

        with pytest.raises(UserError) as exc_info:
            repo.undo_event(delete_events[0], actor="cli")

        assert exc_info.value.code == error_codes.UNDO_VALUE_INADMISSIBLE
        assert "proposed_category" in str(exc_info.value)


class TestCategorizationDecisionsRefusesInadmissibleRestore:
    """app.categorization_decisions: undo-of-undo refuses a blank snapshot.

    Found by the same schema sweep. This repo overrides ``undo_event`` and
    never rewrites ``category``/``subcategory`` on its own is_undo=False
    events (it only toggles ``reversed_at``/``reversed_by``) — but delegates
    to the generic ``BaseRepo.undo_event`` when reversing one of its own
    is_undo rows, which is the path exercised here.
    """

    def test_undo_of_reversal_refuses_blank_category_snapshot(
        self, db: Database
    ) -> None:
        from moneybin.services.audit_service import AuditService
        from moneybin.services.mutation_context import operation

        repo = CategorizationDecisionsRepo(db)
        pending = repo.ensure_pending("txn_1", actor="cli")
        decision_id = str(pending["decision_id"])
        # A blank category name (as if written before #517's write-path guard
        # existed) for update_status's accepted branch to snapshot.
        category_id = ensure_category(db, "   ")
        db.conn.execute(
            """
            INSERT INTO app.transaction_categories (transaction_id, category_id)
            VALUES ('txn_1', ?)
            """,
            [category_id],
        )
        with operation() as accept_op:
            repo.update_status(
                decision_id,
                status="accepted",
                category_id=category_id,
                merchant_id=None,
                decided_by="user",
                actor="cli",
            )
        accepted = next(
            e
            for e in AuditService(db).events_for_operation(accept_op)
            if e.action == "categorization_decision.update_status"
        )
        # The custom override reverses liveness (reversed_at/reversed_by)
        # without touching category/subcategory.
        reversal = repo.undo_event(accepted, actor="cli")
        assert reversal is not None
        assert reversal.is_undo is True

        # Undoing THAT reversal delegates to the generic reverser, which
        # restores the full before-image — including the blank snapshot.
        with pytest.raises(UserError) as exc_info:
            repo.undo_event(reversal, actor="cli")

        assert exc_info.value.code == error_codes.UNDO_VALUE_INADMISSIBLE
        assert "category" in str(exc_info.value)


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
