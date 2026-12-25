"""Audited writes to ``app.account_links`` (M1S native-ref -> canonical mapping).

Per ``docs/specs/app-integrity-invariant.md`` (Invariant 10), every mutation of
this table flows through this repo, which pairs the write with an
``app.audit_log`` row inside the same DuckDB transaction. The ``AccountResolver``
(M1S.2) composes this instead of issuing raw mutation SQL.
"""

from __future__ import annotations

from typing import ClassVar

from moneybin.repositories.links_base_repo import LinksRepoBase
from moneybin.services.audit_service import AuditEvent
from moneybin.tables import ACCOUNT_LINKS, TableRef


class AccountLinksRepo(LinksRepoBase):
    """Audited CRUD over ``app.account_links``."""

    repository: ClassVar[str] = "account_links"
    table_ref: ClassVar[TableRef] = ACCOUNT_LINKS
    columns: ClassVar[tuple[str, ...]] = (
        "link_id",
        "account_id",
        "ref_kind",
        "ref_value",
        "source_type",
        "source_origin",
        "status",
        "decided_by",
        "decided_at",
        "reversed_at",
        "reversed_by",
    )
    action_prefix: ClassVar[str] = "account_link"
    target_column: ClassVar[str] = "account_id"

    def _ref_key(self, ref_kind: str) -> tuple[str, ...]:
        """A native id is unique per source; a strong ref is unique everywhere."""
        if ref_kind == "source_native":
            return ("source_type", "source_origin", "ref_kind", "ref_value")
        return ("ref_kind", "ref_value")

    def insert(
        self,
        *,
        link_id: str,
        account_id: str,
        ref_kind: str,
        ref_value: str,
        source_type: str,
        source_origin: str,
        decided_by: str,
        actor: str,
        status: str = "accepted",
        parent_audit_id: str | None = None,
        in_outer_txn: bool = False,
    ) -> AuditEvent:
        """Insert a new account-link mapping + paired audit. ``target_id`` is ``link_id``."""
        return self._insert_link(
            values={
                "link_id": link_id,
                "account_id": account_id,
                "ref_kind": ref_kind,
                "ref_value": ref_value,
                "source_type": source_type,
                "source_origin": source_origin,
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
        new_account_id: str,
        decided_by: str,
        actor: str,
        parent_audit_id: str | None = None,
        in_outer_txn: bool = False,
    ) -> AuditEvent:
        """Move an accepted link to another account; see :meth:`_repoint`."""
        return self._repoint(
            link_id=link_id,
            new_target=new_account_id,
            decided_by=decided_by,
            actor=actor,
            parent_audit_id=parent_audit_id,
            in_outer_txn=in_outer_txn,
        )
