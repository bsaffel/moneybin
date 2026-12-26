"""Audited writes to ``app.balance_assertions`` (user-entered balance anchors).

Per ``docs/specs/app-integrity-invariant.md`` (Invariant 10), every mutation of
this table flows through a ``*Repo`` that pairs the write with an
``app.audit_log`` row inside the same DuckDB transaction. ``BalanceService``
composes this instead of raw SQL; reads stay in the service.

The table has a **composite** primary key ``(account_id, assertion_date)``, but
``app.audit_log.target_id`` is a single string. The repo maps the pair to a
composite ``target_id`` of ``"{account_id}|{assertion_date ISO}"``.
"""

from __future__ import annotations

from datetime import date
from decimal import Decimal

from moneybin.repositories.base import BaseRepo
from moneybin.services.audit_service import AuditEvent
from moneybin.tables import BALANCE_ASSERTIONS


class BalanceAssertionsRepo(BaseRepo):
    """Audited CRUD over ``app.balance_assertions`` (one row per account+date)."""

    repository = "balance_assertions"

    table_ref = BALANCE_ASSERTIONS
    pk_columns = ("account_id", "assertion_date")
    columns = (
        "account_id",
        "assertion_date",
        "balance",
        "notes",
        "created_at",
        "updated_at",
    )

    def set(
        self,
        account_id: str,
        assertion_date: date,
        *,
        balance: Decimal,
        notes: str | None,
        actor: str,
        parent_audit_id: str | None = None,
        in_outer_txn: bool = False,
    ) -> AuditEvent:
        """Insert-or-update one balance assertion + audit (``balance_assertion.set``).

        Captures the full prior row (or ``None`` on insert) as ``before`` and the
        full resulting row as ``after``. ``created_at`` is preserved on update;
        ``updated_at`` refreshes via ``NOW()`` (DuckDB parses ``CURRENT_TIMESTAMP``
        as an identifier inside ``DO UPDATE``).
        """
        with self._transaction(in_outer_txn=in_outer_txn):
            before = self._read_row((account_id, assertion_date))
            return self._audited_write(
                f"""
                INSERT INTO {BALANCE_ASSERTIONS.full_name}
                    (account_id, assertion_date, balance, notes)
                VALUES (?, ?, ?, ?)
                ON CONFLICT (account_id, assertion_date) DO UPDATE SET
                    balance = excluded.balance,
                    notes = excluded.notes,
                    updated_at = NOW()
                """,  # noqa: S608  # TableRef + parameterized values
                [account_id, assertion_date, balance, notes],
                key=(account_id, assertion_date),
                before=before,
                action="balance_assertion.set",
                actor=actor,
                parent_audit_id=parent_audit_id,
            )

    def delete(
        self,
        account_id: str,
        assertion_date: date,
        *,
        actor: str,
        parent_audit_id: str | None = None,
        in_outer_txn: bool = False,
    ) -> AuditEvent | None:
        """Delete one assertion; ``None`` when there's nothing to delete (silent no-op)."""
        with self._transaction(in_outer_txn=in_outer_txn):
            before = self._read_row((account_id, assertion_date))
            if before is None:
                return None
            return self._audited_delete(
                before,
                action="balance_assertion.delete",
                actor=actor,
                parent_audit_id=parent_audit_id,
            )
