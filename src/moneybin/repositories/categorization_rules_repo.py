"""Audited writes to ``app.categorization_rules`` (auto-categorization rules).

Per ``docs/specs/app-integrity-invariant.md`` (Invariant 10), every mutation of
this table flows through a ``*Repo`` that pairs the write with an
``app.audit_log`` row inside the same DuckDB transaction. Both the manual rule
writer (``CategorizationService`` via its applier) and the auto-rule promotion
path (``AutoRuleService.approve``) compose this instead of issuing raw SQL.

Category-id resolution stays in the caller (a read against
``core.dim_categories``); the repo receives the resolved ``category_id``.
"""

from __future__ import annotations

import uuid
from decimal import Decimal
from typing import Any

from moneybin.limits import to_amount_grain
from moneybin.repositories.base import BaseRepo
from moneybin.services.audit_service import AuditEvent
from moneybin.tables import CATEGORIZATION_RULES


class CategorizationRulesRepo(BaseRepo):
    """Audited CRUD over ``app.categorization_rules``."""

    repository = "categorization_rules"

    table_ref = CATEGORIZATION_RULES
    pk_columns = ("rule_id",)
    columns = (
        "rule_id",
        "name",
        "merchant_pattern",
        "match_type",
        "min_amount",
        "max_amount",
        "account_id",
        "category",
        "subcategory",
        "category_id",
        "priority",
        "is_active",
        "created_by",
        "created_at",
        "updated_at",
    )
    # #517's blank-text rule; restore-path enforcement lives in
    # BaseRepo._require_admissible (#547).
    _CATEGORY_TEXT_COLUMNS = ("category", "subcategory")

    def insert(
        self,
        *,
        name: str,
        merchant_pattern: str,
        match_type: str,
        min_amount: Decimal | float | None,
        max_amount: Decimal | float | None,
        account_id: str | None,
        category: str,
        subcategory: str | None,
        category_id: str | None,
        priority: int,
        created_by: str,
        actor: str,
        parent_audit_id: str | None = None,
        in_outer_txn: bool = False,
    ) -> AuditEvent:
        """Insert an active rule + audit. ``target_id`` is the new rule id."""
        rule_id = uuid.uuid4().hex[:12]
        with self._transaction(in_outer_txn=in_outer_txn):
            return self._audited_write(
                f"""
                INSERT INTO {CATEGORIZATION_RULES.full_name}
                    (rule_id, name, merchant_pattern, match_type,
                     min_amount, max_amount, account_id,
                     category, subcategory, category_id, priority, is_active,
                     created_by, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, true,
                        ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
                """,  # noqa: S608  # TableRef + parameterized values
                [
                    rule_id,
                    name,
                    merchant_pattern,
                    match_type,
                    # Bound at the column's own grain so DuckDB never rounds:
                    # its DOUBLE and DECIMAL casts disagree at a half cent.
                    to_amount_grain(min_amount),
                    to_amount_grain(max_amount),
                    account_id,
                    category,
                    subcategory,
                    category_id,
                    priority,
                    created_by,
                ],
                key=rule_id,
                before=None,
                action="categorization_rule.insert",
                actor=actor,
                parent_audit_id=parent_audit_id,
            )

    def deactivate(
        self,
        rule_id: str,
        *,
        actor: str,
        context: dict[str, Any] | None = None,
        parent_audit_id: str | None = None,
        in_outer_txn: bool = False,
    ) -> AuditEvent | None:
        """Soft-delete a rule (``is_active=false``); capture full before/after.

        The single deactivation path for both manual deletes and the auto-rule
        override path. Callers distinguish *why* via ``context`` (e.g.
        ``{"reason": "override_threshold", "override_count": N}``) rather than a
        separate action name, so the audit taxonomy stays
        ``<entity>.<verb>`` everywhere.

        Returns ``None`` (without emitting audit) when no rule with this id
        exists — the writer contract is lookup-or-noop, not assert-exists, so a
        missing rule is a benign ``False`` rather than a ``ValueError``.
        """
        with self._transaction(in_outer_txn=in_outer_txn):
            before = self._read_row(rule_id)
            if before is None:
                return None
            return self._audited_write(
                f"UPDATE {CATEGORIZATION_RULES.full_name} "  # noqa: S608  # TableRef constant
                f"SET is_active = false, updated_at = CURRENT_TIMESTAMP "
                f"WHERE rule_id = ?",
                [rule_id],
                key=rule_id,
                before=before,
                action="categorization_rule.deactivate",
                actor=actor,
                parent_audit_id=parent_audit_id,
                context=context,
            )

    def set_target(
        self,
        rule_id: str,
        *,
        name: str,
        merchant_pattern: str,
        match_type: str,
        min_amount: Decimal | float | None,
        max_amount: Decimal | float | None,
        account_id: str | None,
        category: str,
        subcategory: str | None,
        category_id: str | None,
        priority: int,
        actor: str,
        in_outer_txn: bool = False,
    ) -> AuditEvent:
        """Replace one rule's complete active target and audit the before-image."""
        with self._transaction(in_outer_txn=in_outer_txn):
            return self._audited_write(
                f"""
                UPDATE {CATEGORIZATION_RULES.full_name}
                SET name = ?, merchant_pattern = ?, match_type = ?,
                    min_amount = ?, max_amount = ?, account_id = ?,
                    category = ?, subcategory = ?, category_id = ?, priority = ?,
                    is_active = true, updated_at = CURRENT_TIMESTAMP
                WHERE rule_id = ?
                """,  # noqa: S608  # TableRef + parameterized values
                [
                    name,
                    merchant_pattern,
                    match_type,
                    to_amount_grain(min_amount),
                    to_amount_grain(max_amount),
                    account_id,
                    category,
                    subcategory,
                    category_id,
                    priority,
                    rule_id,
                ],
                key=rule_id,
                before=self._require_row(rule_id),
                action="categorization_rule.set",
                actor=actor,
            )

    def delete(
        self,
        rule_id: str,
        *,
        actor: str,
        in_outer_txn: bool = False,
    ) -> AuditEvent | None:
        """Hard-delete one rule while retaining its full audited recovery image."""
        with self._transaction(in_outer_txn=in_outer_txn):
            before = self._read_row(rule_id)
            if before is None:
                return None
            return self._audited_delete(
                before,
                action="categorization_rule.delete",
                actor=actor,
            )

    def delete_by_category(
        self,
        category_id: str,
        *,
        actor: str,
        in_outer_txn: bool = False,
    ) -> list[AuditEvent]:
        """Delete every rule using one category, with per-row audit."""
        with self._transaction(in_outer_txn=in_outer_txn):
            rule_ids = [
                str(row[0])
                for row in self._db.execute(
                    f"SELECT rule_id FROM {CATEGORIZATION_RULES.full_name} "  # noqa: S608  # TableRef + parameterized value
                    "WHERE category_id = ? ORDER BY rule_id",
                    [category_id],
                ).fetchall()
            ]
            events: list[AuditEvent] = []
            for rule_id in rule_ids:
                event = self.delete(
                    rule_id,
                    actor=actor,
                    in_outer_txn=True,
                )
                if event is not None:
                    events.append(event)
            return events
