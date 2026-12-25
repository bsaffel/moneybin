"""``LinksRepoBase`` — shared mechanics for provider-reference link tables.

``app.account_links``, ``app.merchant_links`` and ``app.security_links`` each
bind a provider's reference to one canonical entity, and may bind many
references to the same entity. Each reference has at most one accepted link.
DuckDB has no partial unique index, so that rule is enforced here.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from typing import Any, ClassVar

import duckdb

from moneybin import error_codes
from moneybin.errors import UserError
from moneybin.repositories.base import BaseRepo, quote_ident
from moneybin.services.audit_service import AuditEvent
from moneybin.tables import AUDIT_LOG

#: Columns that describe one link rather than the reference it binds.
_LINK_STATE_COLUMNS = frozenset({
    "link_id",
    "status",
    "decided_at",
    "reversed_at",
    "reversed_by",
})


class LinksRepoBase(BaseRepo):
    """Audited insert, reverse and re-point for one kind of link.

    ``decided_by``/``reversed_by`` are *domain* columns (``auto``/``user``/
    ``system``) distinct from the audit ``actor`` (``cli``/``mcp``/``system``).
    """

    abstract: ClassVar[bool] = True
    pk_columns: ClassVar[tuple[str, ...]] = ("link_id",)
    watermark_columns: ClassVar[tuple[str, ...]] = ("decided_at", "reversed_at")
    columns: ClassVar[tuple[str, ...]]
    action_prefix: ClassVar[str]

    #: The column naming the canonical entity a link points to.
    target_column: ClassVar[str]

    def __init_subclass__(cls, **kwargs: object) -> None:
        """Treat concrete link tables as concrete while keeping this base abstract."""
        cls.abstract = False
        super().__init_subclass__(**kwargs)

    def _fetch_row(self, link_id: str) -> dict[str, Any] | None:
        """Read one link by its id."""
        return self._fetch_one(self.table_ref, self.columns, "link_id", link_id)

    def _ref_key(self, ref_kind: str) -> tuple[str, ...]:
        """Columns that together identify one provider reference of this kind."""
        return ("source_type", "ref_kind", "ref_value")

    def _accepted_link(self, ref: Mapping[str, Any]) -> tuple[str, str] | None:
        """The (link id, canonical id) this reference is linked to now, or ``None``."""
        key = self._ref_key(ref["ref_kind"])
        where = " AND ".join(f"{quote_ident(column)} = ?" for column in key)
        row = self._db.execute(
            f"SELECT link_id, {quote_ident(self.target_column)} "  # noqa: S608  # TableRef + code-supplied quoted columns; values parameterized
            f"FROM {self.table_ref.full_name} "
            f"WHERE status = 'accepted' AND {where} LIMIT 1",
            [ref[column] for column in key],
        ).fetchone()
        return (str(row[0]), str(row[1])) if row is not None else None

    def _accepted_target(self, ref: Mapping[str, Any]) -> str | None:
        """The canonical id this reference is linked to now, or ``None``."""
        link = self._accepted_link(ref)
        return link[1] if link is not None else None

    def was_undone(self, target: str, ref: Mapping[str, Any]) -> bool:
        """Whether the user undid a link from this reference to ``target``.

        Automatic linking asks here first: it would reach the same answer from
        the same inputs and quietly reverse the user's undo.

        ``system audit undo`` deletes the row, so only the audit log records it.
        :meth:`reverse` leaves a ``reversed`` row instead. A row reversed by
        ``auto`` is housekeeping, not the user's judgement, and doesn't count.
        """
        key = self._ref_key(ref["ref_kind"])
        matches = {self.target_column: target, **{c: ref[c] for c in key}}
        where = " AND ".join(f"{quote_ident(column)} = ?" for column in matches)
        logged = " AND ".join(
            f"json_extract_string(before_value, '$.{column}') = ?" for column in matches
        )
        try:
            row = self._db.execute(
                f"""
                SELECT 1 FROM {self.table_ref.full_name}
                WHERE status = 'reversed' AND reversed_by IS DISTINCT FROM 'auto'
                  AND {where}
                UNION ALL
                SELECT 1 FROM {AUDIT_LOG.full_name}
                WHERE is_undo AND action = ? AND {logged}
                LIMIT 1
                """,  # noqa: S608  # TableRef + code-supplied columns; values parameterized
                [
                    *matches.values(),
                    f"{self.action_prefix}.insert.undo",
                    *matches.values(),
                ],
            ).fetchone()
        except duckdb.CatalogException:
            return False
        return row is not None

    def _guard_uniqueness(self, ref: Mapping[str, Any]) -> None:
        """Refuse a second accepted link for one provider reference.

        Raises ``UserError``, not ``ValueError``: ``system audit undo`` reaches
        this guard, and the CLI renders a ``ValueError`` as a stack trace. The
        message omits ``ref_value``, which can be a full account number.
        """
        if self._accepted_link(ref) is None:
            return
        key = self._ref_key(ref["ref_kind"])
        shown = ", ".join(
            f"{column}={ref[column]!r}" for column in key if column != "ref_value"
        )
        raise UserError(
            f"{self.table_ref.name}: an accepted binding already exists for this "
            f"({', '.join(key)}); {shown}",
            code=error_codes.MUTATION_CONSTRAINT_VIOLATION,
        )

    def _guard_undo(self, row: dict[str, Any]) -> None:
        """Refuse an undo that would accept a link its table can't take back."""

    def _insert_row(self, row: dict[str, Any]) -> None:
        """Guard an accepted link that undo is about to re-insert."""
        if row["status"] == "accepted":
            self._guard_undo(row)
            self._guard_uniqueness(row)
        super()._insert_row(row)

    def _restore_row(self, *, before: dict[str, Any], locate: dict[str, Any]) -> None:
        """Guard a reversed link that undo is about to accept again."""
        if before["status"] == "accepted" and locate["status"] != "accepted":
            self._guard_undo(before)
            holder = self._accepted_link(before)
            if holder is not None and not self._replaced_by(
                str(before["link_id"]), holder[0]
            ):
                self._guard_uniqueness(before)
        super()._restore_row(before=before, locate=locate)

    def _replaced_by(self, link_id: str, holder_id: str) -> bool:
        """Whether one operation both reversed ``link_id`` and created ``holder_id``.

        Moves saved before 2026-07-12 (#318) audited the insert first, so their
        undo restores the old link before it deletes the new one. The conflict is
        over by the end of that undo.
        """
        schema, table = self._audit_target
        row = self._db.execute(
            f"""
            SELECT 1
            FROM {AUDIT_LOG.full_name} AS reversal
            JOIN {AUDIT_LOG.full_name} AS creation USING (operation_id)
            WHERE reversal.target_schema = ? AND reversal.target_table = ?
              AND creation.target_schema = ? AND creation.target_table = ?
              AND reversal.target_id = ? AND reversal.action = ?
              AND creation.target_id = ? AND creation.action = ?
            LIMIT 1
            """,  # noqa: S608  # TableRef constant; values parameterized
            [
                schema,
                table,
                schema,
                table,
                link_id,
                f"{self.action_prefix}.repoint",
                holder_id,
                f"{self.action_prefix}.insert",
            ],
        ).fetchone()
        return row is not None

    def _insert_link(
        self,
        *,
        values: Mapping[str, Any],
        actor: str,
        parent_audit_id: str | None = None,
        in_outer_txn: bool = False,
        undoes_operation_id: str | None = None,
    ) -> AuditEvent:
        """Insert one link and its paired audit row from the table's own values."""
        link_id = str(values["link_id"])
        column_sql = ", ".join(quote_ident(column) for column in values)
        placeholders = ", ".join("?" for _ in values)
        with self._transaction(in_outer_txn=in_outer_txn):
            if values["status"] == "accepted":
                self._guard_uniqueness(values)
            self._db.execute(
                f"INSERT INTO {self.table_ref.full_name} "  # noqa: S608  # TableRef + code-supplied quoted columns; values parameterized
                f"({column_sql}, decided_at) "
                f"VALUES ({placeholders}, CURRENT_TIMESTAMP)",
                list(values.values()),
            )
            after = self._fetch_row(link_id)
            return self._emit_audit(
                action=f"{self.action_prefix}.insert",
                target=(*self._audit_target, link_id),
                before=None,
                after=self._serialize_for_audit(after),
                actor=actor,
                parent_audit_id=parent_audit_id,
                is_undo=undoes_operation_id is not None,
                undoes_operation_id=undoes_operation_id,
            )

    def _mark_reversed(
        self,
        before: dict[str, Any],
        *,
        action: str,
        reversed_by: str,
        actor: str,
        parent_audit_id: str | None,
        undoes_operation_id: str | None = None,
    ) -> AuditEvent:
        """Reverse one link and audit it, inside the caller's transaction."""
        link_id = str(before["link_id"])
        self._db.execute(
            f"UPDATE {self.table_ref.full_name} "  # noqa: S608  # TableRef + parameterized values
            "SET reversed_at = CURRENT_TIMESTAMP, reversed_by = ?, "
            "status = 'reversed' WHERE link_id = ?",
            [reversed_by, link_id],
        )
        after = self._fetch_row(link_id)
        return self._emit_audit(
            action=f"{self.action_prefix}.{action}",
            target=(*self._audit_target, link_id),
            before=self._serialize_for_audit(before),
            after=self._serialize_for_audit(after),
            actor=actor,
            parent_audit_id=parent_audit_id,
            is_undo=undoes_operation_id is not None,
            undoes_operation_id=undoes_operation_id,
        )

    def reverse(
        self,
        *,
        link_id: str,
        reversed_by: str,
        actor: str,
        parent_audit_id: str | None = None,
        in_outer_txn: bool = False,
    ) -> AuditEvent:
        """Reverse an accepted link, freeing its reference for a new one.

        Raises ``ValueError`` when no link with this id exists, or when it is
        already reversed: reversing again would overwrite who reversed it and when.
        """
        with self._transaction(in_outer_txn=in_outer_txn):
            before = self._require(self._fetch_row(link_id), "link_id", link_id)
            if before["status"] == "reversed":
                raise ValueError(
                    f"{self.table_ref.name}: link {link_id} already reversed"
                )
            return self._mark_reversed(
                before,
                action="reverse",
                reversed_by=reversed_by,
                actor=actor,
                parent_audit_id=parent_audit_id,
            )

    def _repoint(
        self,
        *,
        link_id: str,
        new_target: str,
        decided_by: str,
        actor: str,
        parent_audit_id: str | None = None,
        in_outer_txn: bool = False,
        undoes_operation_id: str | None = None,
    ) -> AuditEvent:
        """Move an accepted link to another canonical entity (merge primitive).

        Reverses the old row and inserts a new accepted one with the same
        reference. The new row keeps the old row's ``decided_by``, because moving
        a reference doesn't re-answer who decided what it names; ``decided_by``
        here is who made the move, recorded as the old row's ``reversed_by``.
        ``PriceService._binding_is_stale`` re-derives only ``auto`` links, so
        stamping the mover would stop it retiring a stale one.

        **The two audit rows are emitted in mutation order.** Undo replays an
        operation's rows in reverse. With the insert audited first, redoing a
        merge would re-insert the new row while the old one is still accepted,
        and :meth:`_guard_uniqueness` would refuse it.

        Raises ``ValueError`` when ``link_id`` is not found, already points to
        ``new_target``, or is not accepted.
        """
        with self._transaction(in_outer_txn=in_outer_txn):
            before = self._require(self._fetch_row(link_id), "link_id", link_id)
            if before[self.target_column] == new_target:
                raise ValueError(
                    f"{self.table_ref.name} repoint: link {link_id!r} already "
                    f"points to {self.target_column}={new_target!r}"
                )
            if before["status"] != "accepted":
                raise ValueError(
                    f"{self.table_ref.name} repoint: link {link_id!r} has status="
                    f"{before['status']!r}; can only re-point an accepted link"
                )
            event = self._mark_reversed(
                before,
                action="repoint",
                reversed_by=decided_by,
                actor=actor,
                parent_audit_id=parent_audit_id,
                undoes_operation_id=undoes_operation_id,
            )
            carried = {
                column: value
                for column, value in before.items()
                if column not in _LINK_STATE_COLUMNS
            }
            self._insert_link(
                values={
                    **carried,
                    self.target_column: new_target,
                    "link_id": uuid.uuid4().hex[:12],
                    "status": "accepted",
                },
                actor=actor,
                parent_audit_id=parent_audit_id,
                in_outer_txn=True,
                undoes_operation_id=undoes_operation_id,
            )
            return event
