"""Audited writes to ``app.exchange_rate_overrides`` (user rate corrections).

Per ``docs/specs/app-integrity-invariant.md`` (Invariant 10), every mutation of
this table flows through a ``*Repo`` that pairs the write with an
``app.audit_log`` row inside the same DuckDB transaction. ``CurrencyService``
composes this instead of raw SQL; reads stay in the service.

The table has a **composite** primary key ``(from_currency, to_currency,
rate_date)``, but ``app.audit_log.target_id`` is a single string. The repo maps
the triple to a composite ``target_id`` of
``"{from_currency}|{to_currency}|{rate_date ISO}"``; the doctor's audit-coverage
check projects the matching expression via its ``pk_expr`` hook.

``delete`` is not CRUD symmetry. An override outranks the cached provider rate
for its own pair and date, and ``set`` can only replace the value — so without
``delete`` a correction is unreachable once written and that date can never
return to the rate the provider published. ``surface-design.md`` requires the
paired ``_delete`` for this mutation shape for the same reason.
"""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from typing import Any

from moneybin.repositories.base import BaseRepo
from moneybin.services.audit_service import AuditEvent
from moneybin.tables import EXCHANGE_RATE_OVERRIDES


class ExchangeRateOverridesRepo(BaseRepo):
    """Audited CRUD over ``app.exchange_rate_overrides`` (one rate per pair+date)."""

    repository = "exchange_rate_overrides"

    table_ref = EXCHANGE_RATE_OVERRIDES
    pk_columns = ("from_currency", "to_currency", "rate_date")
    columns = (
        "from_currency",
        "to_currency",
        "rate_date",
        "rate",
        "note",
        "created_at",
        "updated_at",
    )

    def _row_target_id(self, row: dict[str, Any]) -> str:
        """Composite ``target_id``, matching the doctor coverage check's ``pk_expr``.

        The key's first column alone would file an undo under a different id
        than the change it reverses, and ``UndoService`` would then miss a later
        correction and reinstate a stale rate over it. The date is a ``date``
        in a live row and an ISO string in an audit image; both print the same.
        """
        return f"{row['from_currency']}|{row['to_currency']}|{row['rate_date']}"

    def set(
        self,
        from_currency: str,
        to_currency: str,
        rate_date: date,
        *,
        rate: Decimal,
        note: str | None,
        actor: str,
        parent_audit_id: str | None = None,
        in_outer_txn: bool = False,
    ) -> AuditEvent:
        """Insert-or-update one rate correction + audit (``exchange_rate_override.set``).

        Captures the full prior row (or ``None`` on insert) as ``before`` and the
        full resulting row as ``after``. ``created_at`` is preserved on update so
        a correction does not erase when the override was first authored;
        ``updated_at`` refreshes via ``NOW()`` (DuckDB parses
        ``CURRENT_TIMESTAMP`` as an identifier inside ``DO UPDATE``).
        """
        with self._transaction(in_outer_txn=in_outer_txn):
            return self._audited_write(
                f"""
                INSERT INTO {EXCHANGE_RATE_OVERRIDES.full_name}
                    (from_currency, to_currency, rate_date, rate, note)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT (from_currency, to_currency, rate_date) DO UPDATE SET
                    rate = excluded.rate,
                    note = excluded.note,
                    updated_at = NOW()
                """,  # noqa: S608  # TableRef + parameterized values
                [from_currency, to_currency, rate_date, rate, note],
                key=(from_currency, to_currency, rate_date),
                before=self._read_row((from_currency, to_currency, rate_date)),
                action="exchange_rate_override.set",
                actor=actor,
                parent_audit_id=parent_audit_id,
            )

    def delete(
        self,
        from_currency: str,
        to_currency: str,
        rate_date: date,
        *,
        actor: str,
        parent_audit_id: str | None = None,
        in_outer_txn: bool = False,
    ) -> AuditEvent | None:
        """Delete one override, returning that date to the provider's published rate.

        ``None`` when there's nothing to delete (silent no-op), matching the
        ``BalanceAssertionsRepo`` precedent for a composite-PK delete.
        """
        with self._transaction(in_outer_txn=in_outer_txn):
            before = self._read_row((from_currency, to_currency, rate_date))
            if before is None:
                return None
            return self._audited_delete(
                before,
                action="exchange_rate_override.delete",
                actor=actor,
                parent_audit_id=parent_audit_id,
            )
