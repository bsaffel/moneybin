"""Audited writes to ``app.budgets`` (monthly budget targets by category).

Per ``docs/specs/app-integrity-invariant.md`` (Invariant 10), every mutation of
this table flows through a ``*Repo`` that pairs the write with an
``app.audit_log`` row inside the same DuckDB transaction. ``BudgetService``
composes this instead of raw SQL; the existence-check read and ``category_id``
resolution stay in the service.

``set_budget`` is a read-decide-write upsert keyed on a date-range overlap (not a
PK conflict), so the two write branches surface as :meth:`insert` and
:meth:`update` rather than a single ``ON CONFLICT`` statement — both emit the
``budget.set`` action (insert distinguished by ``before=None``), matching the
``category.set`` upsert taxonomy.
"""

from __future__ import annotations

import uuid
from decimal import Decimal

from moneybin.repositories.base import BaseRepo
from moneybin.services.audit_service import AuditEvent
from moneybin.tables import BUDGETS


class BudgetsRepo(BaseRepo):
    """Audited CRUD over ``app.budgets`` (budget targets)."""

    repository = "budgets"

    table_ref = BUDGETS
    pk_columns = ("budget_id",)
    columns = (
        "budget_id",
        "category",
        "category_id",
        "monthly_amount",
        "start_month",
        "end_month",
        "created_at",
        "updated_at",
    )
    # #517's blank-text rule; restore-path enforcement lives in
    # BaseRepo._require_admissible (#547). No subcategory column on this table.
    _CATEGORY_TEXT_COLUMNS = ("category",)

    def insert(
        self,
        *,
        category: str,
        category_id: str | None,
        monthly_amount: Decimal,
        start_month: str,
        actor: str,
        parent_audit_id: str | None = None,
        in_outer_txn: bool = False,
    ) -> AuditEvent:
        """Insert a new budget target + audit (``budget.set``, ``before=None``)."""
        budget_id = uuid.uuid4().hex[:12]
        with self._transaction(in_outer_txn=in_outer_txn):
            return self._audited_write(
                f"""
                INSERT INTO {BUDGETS.full_name}
                    (budget_id, category, category_id, monthly_amount, start_month)
                VALUES (?, ?, ?, ?, ?)
                """,  # noqa: S608  # TableRef + parameterized values
                [budget_id, category, category_id, monthly_amount, start_month],
                key=budget_id,
                before=None,
                action="budget.set",
                actor=actor,
                parent_audit_id=parent_audit_id,
            )

    def update(
        self,
        budget_id: str,
        *,
        monthly_amount: Decimal,
        category_id: str | None,
        actor: str,
        parent_audit_id: str | None = None,
        in_outer_txn: bool = False,
    ) -> AuditEvent:
        """Update an existing budget's amount + ``category_id`` + audit (``budget.set``).

        Re-resolving ``category_id`` on update heals NULL FKs left by V014's
        backfill window the first time the user touches the budget. Raises
        ``ValueError`` if no budget with this id exists (the before-image guard).
        """
        with self._transaction(in_outer_txn=in_outer_txn):
            # `CURRENT_TIMESTAMP` is correct in this plain UPDATE. The sibling
            # repos use `NOW()` only because DuckDB parses `CURRENT_TIMESTAMP` as
            # an identifier inside `ON CONFLICT DO UPDATE SET` — that quirk does
            # not apply here, so do NOT cargo-cult `NOW()` onto this statement.
            return self._audited_write(
                f"""
                UPDATE {BUDGETS.full_name}
                SET monthly_amount = ?,
                    category_id = ?,
                    updated_at = CURRENT_TIMESTAMP
                WHERE budget_id = ?
                """,  # noqa: S608  # TableRef + parameterized values
                [monthly_amount, category_id, budget_id],
                key=budget_id,
                before=self._require_row(budget_id),
                action="budget.set",
                actor=actor,
                parent_audit_id=parent_audit_id,
            )

    def delete(
        self,
        budget_id: str,
        *,
        actor: str,
        in_outer_txn: bool = False,
    ) -> AuditEvent:
        """Delete one budget with its full audit before-image."""
        with self._transaction(in_outer_txn=in_outer_txn):
            return self._audited_delete(
                self._require_row(budget_id),
                action="budget.delete",
                actor=actor,
            )

    def delete_by_category(
        self,
        category_id: str,
        *,
        actor: str,
        in_outer_txn: bool = False,
    ) -> list[AuditEvent]:
        """Delete every budget using one category, with per-row audit."""
        with self._transaction(in_outer_txn=in_outer_txn):
            budget_ids = [
                str(row[0])
                for row in self._db.execute(
                    f"SELECT budget_id FROM {BUDGETS.full_name} "  # noqa: S608  # TableRef + parameterized value
                    "WHERE category_id = ? ORDER BY budget_id",
                    [category_id],
                ).fetchall()
            ]
            return [
                self.delete(budget_id, actor=actor, in_outer_txn=True)
                for budget_id in budget_ids
            ]
