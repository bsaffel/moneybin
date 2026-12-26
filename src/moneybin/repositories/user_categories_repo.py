"""Audited writes to ``app.user_categories`` and ``app.category_overrides``.

Per ``docs/specs/app-integrity-invariant.md`` (Invariant 10), every mutation
of these tables flows through a ``*Repo`` that pairs the write with an
``app.audit_log`` row inside the same DuckDB transaction. ``CategorizationService``
(via its applier) composes these instead of issuing raw mutation SQL.

The two tables are co-located because the service mutates them together:
``toggle_category`` branches on whether a category is a seeded default
(→ ``category_overrides``) or user-created (→ ``user_categories``).
"""

from __future__ import annotations

import uuid

from moneybin.repositories.base import BaseRepo
from moneybin.services.audit_service import AuditEvent
from moneybin.tables import CATEGORY_OVERRIDES, USER_CATEGORIES


class UserCategoriesRepo(BaseRepo):
    """Audited CRUD over ``app.user_categories`` (user-created categories)."""

    repository = "user_categories"

    table_ref = USER_CATEGORIES
    pk_columns = ("category_id",)
    columns = (
        "category_id",
        "category",
        "subcategory",
        "description",
        "class",
        "is_active",
        "created_at",
        "updated_at",
    )
    # #517's blank-text rule; restore-path enforcement lives in
    # BaseRepo._require_admissible (#547).
    _CATEGORY_TEXT_COLUMNS = ("category", "subcategory")

    def insert(
        self,
        *,
        category: str,
        subcategory: str | None = None,
        description: str | None = None,
        actor: str,
        parent_audit_id: str | None = None,
        in_outer_txn: bool = False,
    ) -> AuditEvent:
        """Insert a new user category (active) + audit. ``target_id`` is the new id."""
        category_id = uuid.uuid4().hex[:12]
        with self._transaction(in_outer_txn=in_outer_txn):
            return self._audited_write(
                f"""
                INSERT INTO {USER_CATEGORIES.full_name}
                    (category_id, category, subcategory, description,
                     is_active, created_at, updated_at)
                VALUES (?, ?, ?, ?, true, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
                """,  # noqa: S608  # TableRef + parameterized values
                [category_id, category, subcategory, description],
                key=category_id,
                before=None,
                action="user_category.insert",
                actor=actor,
                parent_audit_id=parent_audit_id,
            )

    def update_active(
        self,
        category_id: str,
        *,
        is_active: bool,
        actor: str,
        parent_audit_id: str | None = None,
        in_outer_txn: bool = False,
    ) -> AuditEvent:
        """Set ``is_active`` on a user category; capture full before/after."""
        with self._transaction(in_outer_txn=in_outer_txn):
            return self._audited_write(
                f"UPDATE {USER_CATEGORIES.full_name} "  # noqa: S608  # TableRef constant
                f"SET is_active = ?, updated_at = CURRENT_TIMESTAMP "
                f"WHERE category_id = ?",
                [is_active, category_id],
                key=category_id,
                before=self._require_row(category_id),
                action="user_category.update_active",
                actor=actor,
                parent_audit_id=parent_audit_id,
            )

    def delete(
        self,
        category_id: str,
        *,
        actor: str,
        parent_audit_id: str | None = None,
        in_outer_txn: bool = False,
    ) -> AuditEvent:
        """Hard-delete a user category; capture the full prior row in ``before``."""
        with self._transaction(in_outer_txn=in_outer_txn):
            return self._audited_delete(
                self._require_row(category_id),
                action="user_category.delete",
                actor=actor,
                parent_audit_id=parent_audit_id,
            )


class CategoryOverridesRepo(BaseRepo):
    """Audited upsert over ``app.category_overrides`` (deactivation of defaults).

    The only mutation users can make to a seeded default category is toggling
    its visibility, recorded here as an INSERT…ON CONFLICT upsert keyed by
    ``category_id``.
    """

    repository = "category_overrides"

    table_ref = CATEGORY_OVERRIDES
    pk_columns = ("category_id",)
    columns = (
        "category_id",
        "is_active",
        "updated_at",
    )

    def set_active(
        self,
        category_id: str,
        *,
        is_active: bool,
        actor: str,
        parent_audit_id: str | None = None,
        in_outer_txn: bool = False,
    ) -> AuditEvent:
        """Upsert the active flag for a default category; capture full before/after."""
        with self._transaction(in_outer_txn=in_outer_txn):
            return self._audited_write(
                f"""
                INSERT INTO {CATEGORY_OVERRIDES.full_name}
                    (category_id, is_active, updated_at)
                VALUES (?, ?, CURRENT_TIMESTAMP)
                ON CONFLICT (category_id) DO UPDATE
                    SET is_active = excluded.is_active,
                        updated_at = excluded.updated_at
                """,  # noqa: S608  # TableRef + parameterized values
                [category_id, is_active],
                key=category_id,
                before=self._read_row(category_id),
                action="category_override.set_active",
                actor=actor,
                parent_audit_id=parent_audit_id,
            )
