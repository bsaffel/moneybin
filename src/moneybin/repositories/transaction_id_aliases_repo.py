"""Audited writes to ``app.transaction_id_aliases`` (M1S old_id -> new_id map).

Per ``docs/specs/app-integrity-invariant.md`` (Invariant 10), the mutation flows
through this repo, which pairs the write with an ``app.audit_log`` row inside the
same DuckDB transaction. No row is ever deleted: each ``old_transaction_id``
forwards to exactly one ``new_transaction_id`` (enforced by the PK and the guard
below). Only a row whose merge was undone is pointed elsewhere, when its id is
superseded again (:meth:`redirect`). The transform-layer re-key (M1S.3) and
future id-changing merges seed it.

NOTE (M1S.3): the backfill writes one alias per re-keyed transaction. If that
audit volume proves heavy, M1S.3 may switch the backfill to a bulk path; the repo
is internal, so that is a two-way door.
"""

from __future__ import annotations

from moneybin.repositories.base import BaseRepo
from moneybin.services.audit_service import AuditEvent
from moneybin.tables import TRANSACTION_ID_ALIASES


class TransactionIdAliasesRepo(BaseRepo):
    """Audited, never-deleting writes to ``app.transaction_id_aliases``."""

    table_ref = TRANSACTION_ID_ALIASES
    pk_columns = ("old_transaction_id",)
    columns = (
        "old_transaction_id",
        "new_transaction_id",
        "created_at",
    )
    watermark_columns = ("created_at",)

    def undo_event(
        self,
        event: AuditEvent,
        *,
        actor: str,
        in_outer_txn: bool = False,
    ) -> AuditEvent | None:
        """Refuse to undo — an alias is never taken away.

        ``BaseRepo.undo_event`` reverses an INSERT with a DELETE; for this table
        that removes a forward pointer and orphans every reference that resolves
        ``old_transaction_id`` through it (the "never an orphan" contract). Aliases
        are derived from merges, so the merge — not the alias row — is the undoable
        unit. Raising here keeps ``undo_dispatch`` from silently orphaning a ref.
        """
        raise ValueError(
            "transaction_id_aliases rows are not individually undoable "
            "(deleting one would orphan references that forward through it)"
        )

    def insert(
        self,
        *,
        old_transaction_id: str,
        new_transaction_id: str,
        actor: str,
        parent_audit_id: str | None = None,
        in_outer_txn: bool = False,
    ) -> AuditEvent:
        """Append one old -> new forwarding alias + paired audit.

        Raises ``ValueError`` if ``old_transaction_id`` already
        forwards (a clean error ahead of the raw PK-constraint violation), so a
        conflicting re-alias can't silently overwrite an existing pointer.
        """
        with self._transaction(in_outer_txn=in_outer_txn):
            if self._read_row(old_transaction_id) is not None:
                raise ValueError(
                    f"transaction_id_aliases: {old_transaction_id} is already aliased"
                )
            return self._audited_write(
                f"""
                INSERT INTO {TRANSACTION_ID_ALIASES.full_name} (
                    old_transaction_id, new_transaction_id, created_at
                ) VALUES (?, ?, CURRENT_TIMESTAMP)
                """,  # noqa: S608  # TableRef + parameterized values
                [old_transaction_id, new_transaction_id],
                key=old_transaction_id,
                before=None,
                action="transaction_id_alias.insert",
                actor=actor,
                parent_audit_id=parent_audit_id,
            )

    def redirect(
        self,
        *,
        old_transaction_id: str,
        new_transaction_id: str,
        actor: str,
        parent_audit_id: str | None = None,
        in_outer_txn: bool = False,
    ) -> AuditEvent:
        """Point an existing alias at the id its transaction takes now + audit.

        For an id whose earlier merge was undone and which has been superseded
        again. The caller checks the undo; this only requires the row to exist.
        """
        with self._transaction(in_outer_txn=in_outer_txn):
            return self._audited_write(
                f"""
                UPDATE {TRANSACTION_ID_ALIASES.full_name}
                SET new_transaction_id = ?, created_at = CURRENT_TIMESTAMP
                WHERE old_transaction_id = ?
                """,  # noqa: S608  # TableRef + parameterized values
                [new_transaction_id, old_transaction_id],
                key=old_transaction_id,
                before=self._require_row(old_transaction_id),
                action="transaction_id_alias.redirect",
                actor=actor,
                parent_audit_id=parent_audit_id,
            )
