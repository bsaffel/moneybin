"""Audited writes to ``app.security_price_overrides`` (user price marks).

Per ``docs/specs/app-integrity-invariant.md`` (Invariant 10), every mutation of
this table flows through a ``*Repo`` that pairs the write with an
``app.audit_log`` row inside the same DuckDB transaction. ``PriceService``
composes this instead of raw SQL; reads stay in the service.

The table has a **composite** primary key ``(security_id, price_date,
quote_currency)``, but ``app.audit_log.target_id`` is a single string. The repo
maps the triple to a composite ``target_id`` of
``"{security_id}|{price_date ISO}|{quote_currency}"``; the doctor's
audit-coverage check projects the matching expression via its ``pk_expr`` hook.

``delete`` is not CRUD symmetry. Source precedence ranks an override above every
provider row for its own date, and ``set`` can only replace the value while
keeping ``source = 'override'`` provenance — so without ``delete`` a mark is
unreachable once written and its date can never return to provider-derived
valuation. ``surface-design.md`` requires the paired ``_delete`` for this
mutation shape for the same reason.
"""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
from typing import Any

from moneybin.repositories.base import BaseRepo
from moneybin.services.audit_service import AuditEvent
from moneybin.tables import SECURITY_PRICE_OVERRIDES


class SecurityPriceRepo(BaseRepo):
    """Audited CRUD over ``app.security_price_overrides`` (one mark per security+date+currency)."""

    repository = "security_price_overrides"

    table_ref = SECURITY_PRICE_OVERRIDES
    pk_columns = ("security_id", "price_date", "quote_currency")
    columns = (
        "security_id",
        "price_date",
        "quote_currency",
        "close",
        "note",
        "created_at",
        "updated_at",
    )

    def _row_target_id(self, row: dict[str, Any]) -> str:
        """Composite ``target_id``, matching the doctor coverage check's ``pk_expr``.

        The key's first column alone would file an undo under a different id
        than the change it reverses, and ``UndoService`` would then miss a later
        correction and reinstate a stale price over it. The date is a ``date``
        in a live row and an ISO string in an audit image; both print the same.
        """
        return f"{row['security_id']}|{row['price_date']}|{row['quote_currency']}"

    def set(
        self,
        security_id: str,
        price_date: date,
        quote_currency: str,
        *,
        close: Decimal,
        note: str | None,
        actor: str,
        created_at: datetime | None = None,
        parent_audit_id: str | None = None,
        in_outer_txn: bool = False,
    ) -> AuditEvent:
        """Insert-or-update one price mark + audit (``security_price_override.set``).

        Captures the full prior row (or ``None`` on insert) as ``before`` and the
        full resulting row as ``after``. ``created_at`` is preserved on update so
        a correction does not erase when the mark was first authored;
        ``updated_at`` refreshes via ``NOW()`` (DuckDB parses
        ``CURRENT_TIMESTAMP`` as an identifier inside ``DO UPDATE``).

        ``created_at`` is for RELOCATION ONLY — a caller moving an existing mark
        between securities, which the merge does as delete-then-set. That pair
        never reaches the ``ON CONFLICT`` branch above, so the guarantee in the
        previous paragraph would not otherwise cover it, and the moved row would
        claim to have been authored at merge time while the delete's ``before``
        payload still records when the user actually typed it. Leave it ``None``
        when authoring a mark: an ordinary ``set`` is either a first write or a
        correction, and both take the row's real times.
        """
        with self._transaction(in_outer_txn=in_outer_txn):
            return self._audited_write(
                f"""
                INSERT INTO {SECURITY_PRICE_OVERRIDES.full_name}
                    (security_id, price_date, quote_currency, close, note, created_at)
                VALUES (?, ?, ?, ?, ?, COALESCE(?::TIMESTAMPTZ, NOW()))
                ON CONFLICT (security_id, price_date, quote_currency) DO UPDATE SET
                    close = excluded.close,
                    note = excluded.note,
                    updated_at = NOW()
                """,  # noqa: S608  # TableRef + parameterized values
                [security_id, price_date, quote_currency, close, note, created_at],
                key=(security_id, price_date, quote_currency),
                before=self._read_row((security_id, price_date, quote_currency)),
                action="security_price_override.set",
                actor=actor,
                parent_audit_id=parent_audit_id,
            )

    def delete(
        self,
        security_id: str,
        price_date: date,
        quote_currency: str,
        *,
        actor: str,
        parent_audit_id: str | None = None,
        in_outer_txn: bool = False,
    ) -> AuditEvent | None:
        """Delete one mark, returning that date to provider-derived valuation.

        ``None`` when there's nothing to delete (silent no-op), matching the
        ``BalanceAssertionsRepo`` precedent for a composite-PK delete.
        """
        with self._transaction(in_outer_txn=in_outer_txn):
            before = self._read_row((security_id, price_date, quote_currency))
            if before is None:
                return None
            return self._audited_delete(
                before,
                action="security_price_override.delete",
                actor=actor,
                parent_audit_id=parent_audit_id,
            )
