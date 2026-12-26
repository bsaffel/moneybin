"""MerchantLinksRepo — provider-id -> canonical merchant binding writes (M1T).

Every mutation pairs an app.audit_log row (Invariant 10). N:1 — one merchant_id
may hold many provider ids.
"""

from __future__ import annotations

from typing import ClassVar

from moneybin.repositories.links_base_repo import LinksRepoBase
from moneybin.services.audit_service import AuditEvent
from moneybin.tables import MERCHANT_LINKS, TableRef


class MerchantLinksRepo(LinksRepoBase):
    """Audited CRUD over ``app.merchant_links``."""

    repository: ClassVar[str] = "merchant_links"
    table_ref: ClassVar[TableRef] = MERCHANT_LINKS
    columns: ClassVar[tuple[str, ...]] = (
        "link_id",
        "merchant_id",
        "ref_kind",
        "ref_value",
        "source_type",
        "status",
        "decided_by",
        "decided_at",
        "reversed_at",
        "reversed_by",
    )
    action_prefix: ClassVar[str] = "merchant_link"
    target_column: ClassVar[str] = "merchant_id"

    def insert(
        self,
        *,
        link_id: str,
        merchant_id: str,
        ref_kind: str,
        ref_value: str,
        source_type: str,
        decided_by: str,
        actor: str,
        status: str = "accepted",
        parent_audit_id: str | None = None,
        in_outer_txn: bool = False,
    ) -> AuditEvent:
        """Insert a new merchant-link binding + paired audit. ``target_id`` is ``link_id``."""
        return self._insert_link(
            values={
                "link_id": link_id,
                "merchant_id": merchant_id,
                "ref_kind": ref_kind,
                "ref_value": ref_value,
                "source_type": source_type,
                "status": status,
                "decided_by": decided_by,
            },
            actor=actor,
            parent_audit_id=parent_audit_id,
            in_outer_txn=in_outer_txn,
        )

    def repoint(
        self,
        *,
        link_id: str,
        new_merchant_id: str,
        decided_by: str,
        actor: str,
        parent_audit_id: str | None = None,
        in_outer_txn: bool = False,
    ) -> AuditEvent:
        """Move an accepted link to another merchant; see :meth:`_repoint`."""
        return self._repoint(
            link_id=link_id,
            new_target=new_merchant_id,
            decided_by=decided_by,
            actor=actor,
            parent_audit_id=parent_audit_id,
            in_outer_txn=in_outer_txn,
        )

    def lookup(
        self, source_type: str, ref_value: str, *, ref_kind: str = "merchant_entity_id"
    ) -> str | None:
        """Return the accepted ``merchant_id`` for a provider ref, or ``None``."""
        return self._accepted_target({
            "source_type": source_type,
            "ref_kind": ref_kind,
            "ref_value": ref_value,
        })
