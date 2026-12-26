"""SecurityLinksRepo — provider-id -> canonical security binding writes (M1G.4).

Every mutation pairs an app.audit_log row (Invariant 10). N:1 — one security_id
may hold many provider refs (Plaid security_id churn on corporate actions
re-binds to the same canonical security).
"""

from __future__ import annotations

import uuid
from typing import Any, ClassVar

import duckdb

from moneybin import error_codes
from moneybin.errors import UserError
from moneybin.repositories.links_base_repo import LinksRepoBase
from moneybin.services.audit_service import AuditEvent
from moneybin.tables import MANUAL_INVESTMENT_TRANSACTIONS, SECURITY_LINKS, TableRef


class SecurityLinksRepo(LinksRepoBase):
    """Audited CRUD over ``app.security_links``."""

    repository: ClassVar[str] = "security_links"
    table_ref: ClassVar[TableRef] = SECURITY_LINKS
    columns: ClassVar[tuple[str, ...]] = (
        "link_id",
        "security_id",
        "ref_kind",
        "ref_value",
        "source_type",
        "status",
        "decided_by",
        "decided_at",
        "reversed_at",
        "reversed_by",
    )
    action_prefix: ClassVar[str] = "security_link"
    target_column: ClassVar[str] = "security_id"

    def list_manual_links_for_import(self, import_id: str) -> tuple[str, ...]:
        """Accepted routes whose immutable observations belong to this batch."""
        rows = self._db.execute(
            f"""
            SELECT links.link_id FROM {SECURITY_LINKS.full_name} AS links
            JOIN {MANUAL_INVESTMENT_TRANSACTIONS.full_name} AS observations
              ON observations.source_transaction_id = links.ref_value
            WHERE observations.import_id = ? AND links.source_type = 'manual'
              AND links.ref_kind = 'manual_investment_transaction_id'
              AND links.status = 'accepted'
            ORDER BY links.link_id
            """,  # noqa: S608  # TableRef constants and parameterized import id
            [import_id],
        ).fetchall()
        return tuple(str(row[0]) for row in rows)

    def _guard_undo(self, row: dict[str, Any]) -> None:
        """An audited undo cannot restore a route after irreversible Raw deletion."""
        if (
            row["source_type"] != "manual"
            or row["ref_kind"] != "manual_investment_transaction_id"
        ):
            return
        observation = self._db.execute(
            f"SELECT 1 FROM {MANUAL_INVESTMENT_TRANSACTIONS.full_name} "  # noqa: S608  # TableRef and parameterized source id
            "WHERE source_transaction_id = ?",
            [row["ref_value"]],
        ).fetchone()
        if observation is None:
            raise UserError(
                "Cannot restore a manual Security Link whose source observation "
                "no longer exists.",
                code=error_codes.RECOVERY_NO_PATH,
            )

    def lookup(self, *, ref_kind: str, ref_value: str, source_type: str) -> str | None:
        """Accepted ``security_id`` bound to this provider ref, or ``None``. Read-only.

        The resolver's rung-1 "is this ref already bound?" question. Returns
        ``None`` when the table does not yet exist, so a fresh DB reads as
        unbound rather than raising.
        """
        try:
            return self._accepted_target({
                "source_type": source_type,
                "ref_kind": ref_kind,
                "ref_value": ref_value,
            })
        except duckdb.CatalogException:
            return None

    def insert(
        self,
        *,
        security_id: str,
        ref_kind: str,
        ref_value: str,
        source_type: str,
        decided_by: str,
        actor: str,
        link_id: str | None = None,
        status: str = "accepted",
        parent_audit_id: str | None = None,
        in_outer_txn: bool = False,
        undoes_operation_id: str | None = None,
    ) -> AuditEvent:
        """Insert a new security-link binding + paired audit. ``target_id`` is ``link_id``.

        Mints a 12-hex ``link_id`` (Strategy 3, ``identifiers.md``) when
        ``link_id`` is ``None``.
        """
        return self._insert_link(
            values={
                "link_id": link_id if link_id is not None else uuid.uuid4().hex[:12],
                "security_id": security_id,
                "ref_kind": ref_kind,
                "ref_value": ref_value,
                "source_type": source_type,
                "status": status,
                "decided_by": decided_by,
            },
            actor=actor,
            parent_audit_id=parent_audit_id,
            in_outer_txn=in_outer_txn,
            undoes_operation_id=undoes_operation_id,
        )

    def repoint(
        self,
        *,
        link_id: str,
        new_security_id: str,
        decided_by: str,
        actor: str,
        parent_audit_id: str | None = None,
        in_outer_txn: bool = False,
        undoes_operation_id: str | None = None,
    ) -> AuditEvent:
        """Move an accepted link to another security; see :meth:`_repoint`."""
        return self._repoint(
            link_id=link_id,
            new_target=new_security_id,
            decided_by=decided_by,
            actor=actor,
            parent_audit_id=parent_audit_id,
            in_outer_txn=in_outer_txn,
            undoes_operation_id=undoes_operation_id,
        )
