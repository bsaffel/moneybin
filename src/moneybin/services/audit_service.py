"""Unified audit log emission and query.

Every in-scope mutating service calls ``record_audit_event()`` inside the same
DuckDB transaction as its mutation. The surface (CLI/MCP) supplies the actor;
the service supplies action + target + before/after.

``ExportService`` is the one deliberate exception: an export's mutation is
external I/O — a file on disk or a Sheets tab — so there is no DuckDB
transaction to share. It records its receipt afterwards on a best-effort
basis, and a failed record never converts a published export into an error.

See ``docs/specs/transaction-curation.md`` (§Audit log, Req 25–31) and the
schema in ``src/moneybin/sql/schema/app_audit_log.sql``.
"""

from __future__ import annotations

import json
import logging
import uuid
from dataclasses import dataclass, replace
from typing import Any

from moneybin.database import Database
from moneybin.privacy.redaction import mask_audit_identifier, redact_audit_image
from moneybin.services.mutation_context import current_operation_id
from moneybin.tables import AUDIT_LOG
from moneybin.temporal import format_utc

logger = logging.getLogger(__name__)

# Takes the transaction id three times.
_TRANSACTION_EVENTS = """(
    target_id = ?
    OR json_extract_string(before_value, '$.transaction_id') = ?
    OR json_extract_string(after_value, '$.transaction_id') = ?
)"""


@dataclass(frozen=True)
class AuditEvent:
    """One row of ``app.audit_log``.

    ``occurred_at`` may be empty when returned from ``record_audit_event``
    (the DB defaults it via ``CURRENT_TIMESTAMP``); it is always populated
    when read back via ``list_events`` or ``chain_for``.
    """

    audit_id: str
    occurred_at: str
    actor: str
    action: str
    target_schema: str | None
    target_table: str | None
    target_id: str | None
    before_value: dict[str, Any] | None
    after_value: dict[str, Any] | None
    parent_audit_id: str | None
    operation_id: str
    context_json: dict[str, Any] | None = None
    is_undo: bool = False
    undoes_operation_id: str | None = None

    def masked(self) -> AuditEvent:
        """Return the copy a surface may show; undo keeps reading the stored images."""
        schema, table = self.target_schema, self.target_table
        return replace(
            self,
            target_id=mask_audit_identifier(schema, table, self.target_id),
            before_value=redact_audit_image(schema, table, self.before_value),
            after_value=redact_audit_image(schema, table, self.after_value),
            context_json=redact_audit_image(None, None, self.context_json),
        )

    def to_dict(self) -> dict[str, Any]:
        """Serialize the masked event to a JSON-friendly CLI envelope payload."""
        event = self.masked()
        return {
            "audit_id": event.audit_id,
            "occurred_at": event.occurred_at,
            "actor": event.actor,
            "action": event.action,
            "target_schema": event.target_schema,
            "target_table": event.target_table,
            "target_id": event.target_id,
            "before_value": event.before_value,
            "after_value": event.after_value,
            "parent_audit_id": event.parent_audit_id,
            "operation_id": event.operation_id,
            "context_json": event.context_json,
            "is_undo": event.is_undo,
            "undoes_operation_id": event.undoes_operation_id,
        }


class AuditService:
    """Emit and query ``app.audit_log``."""

    def __init__(self, db: Database) -> None:
        """Bind the service to an open Database connection."""
        self._db = db

    def record_audit_event(
        self,
        *,
        action: str,
        target: tuple[str | None, str | None, str | None],
        before: dict[str, Any] | None,
        after: dict[str, Any] | None,
        actor: str,
        parent_audit_id: str | None = None,
        context: dict[str, Any] | None = None,
        is_undo: bool = False,
        undoes_operation_id: str | None = None,
    ) -> AuditEvent:
        """Insert one audit event. Caller manages the surrounding txn.

        ``is_undo`` / ``undoes_operation_id`` mark rows written by the undo
        consumer (REC-PR3); a normal mutation leaves them at the defaults.
        """
        target_schema, target_table, target_id = target
        # Full UUID4 hex (32 chars). Audit log grows with every mutation plus
        # per-row tag.rename_row children — well past identifiers.md's 100K-row
        # threshold for full UUIDs over short app entity lifetimes. Internal
        # id; readability is not a constraint here.
        audit_id = uuid.uuid4().hex
        # Group key for this MCP/CLI call, read from the ambient MutationContext
        # set at the surface seam. Outside any context (a bare repo call) the
        # getter mints a fresh op_<uuid4_hex> so a lone mutation is its own
        # operation — operation_id is NOT NULL by design.
        operation_id = current_operation_id()
        self._db.conn.execute(
            f"""
            INSERT INTO {AUDIT_LOG.full_name} (
                audit_id, actor, action,
                target_schema, target_table, target_id,
                before_value, after_value, parent_audit_id, operation_id,
                context_json, is_undo, undoes_operation_id
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,  # AUDIT_LOG is a TableRef constant, values parameterized
            [
                audit_id,
                actor,
                action,
                target_schema,
                target_table,
                target_id,
                json.dumps(before) if before is not None else None,
                json.dumps(after) if after is not None else None,
                parent_audit_id,
                operation_id,
                json.dumps(context) if context is not None else None,
                is_undo,
                undoes_operation_id,
            ],
        )
        logger.debug(f"audit_event audit_id={audit_id} action={action} actor={actor}")
        return AuditEvent(
            audit_id=audit_id,
            occurred_at="",
            actor=actor,
            action=action,
            target_schema=target_schema,
            target_table=target_table,
            target_id=target_id,
            before_value=before,
            after_value=after,
            parent_audit_id=parent_audit_id,
            operation_id=operation_id,
            context_json=context,
            is_undo=is_undo,
            undoes_operation_id=undoes_operation_id,
        )

    def record_audit_events(
        self,
        *,
        action: str,
        changes: list[
            tuple[
                tuple[str | None, str | None, str | None],
                dict[str, Any] | None,
                dict[str, Any] | None,
            ]
        ],
        actor: str,
        parent_audit_id: str | None = None,
    ) -> list[AuditEvent]:
        """Insert same-action audit rows with one multi-row statement.

        Each change remains a separate audit row, so operation-level undo keeps
        its existing row-grain behavior while batch writers avoid one round trip
        per affected record.
        """
        if not changes:
            return []
        operation_id = current_operation_id()
        events: list[AuditEvent] = []
        params: list[Any] = []
        for target, before, after in changes:
            target_schema, target_table, target_id = target
            audit_id = uuid.uuid4().hex
            params.extend([
                audit_id,
                actor,
                action,
                target_schema,
                target_table,
                target_id,
                json.dumps(before) if before is not None else None,
                json.dumps(after) if after is not None else None,
                parent_audit_id,
                operation_id,
                None,
                False,
                None,
            ])
            events.append(
                AuditEvent(
                    audit_id=audit_id,
                    occurred_at="",
                    actor=actor,
                    action=action,
                    target_schema=target_schema,
                    target_table=target_table,
                    target_id=target_id,
                    before_value=before,
                    after_value=after,
                    parent_audit_id=parent_audit_id,
                    operation_id=operation_id,
                )
            )
        values = ", ".join(
            "(" + ", ".join("?" for _ in range(13)) + ")" for _ in changes
        )
        self._db.conn.execute(
            f"""
            INSERT INTO {AUDIT_LOG.full_name} (
                audit_id, actor, action,
                target_schema, target_table, target_id,
                before_value, after_value, parent_audit_id, operation_id,
                context_json, is_undo, undoes_operation_id
            ) VALUES {values}
            """,  # Placeholder count derives only from batch length
            params,
        )
        logger.debug(f"audit_events count={len(events)} action={action} actor={actor}")
        return events

    @staticmethod
    def _event_filters(
        *,
        actor: str | None,
        action_pattern: str | None,
        target_table: str | None,
        target_id: str | None,
        from_ts: str | None,
        to_ts: str | None,
        snapshot: tuple[str, str] | None,
    ) -> tuple[list[str], list[Any]]:
        """Return the predicates ``list_events`` and ``count_events`` share."""
        clauses: list[str] = []
        params: list[Any] = []
        if actor is not None:
            clauses.append("actor = ?")
            params.append(actor)
        if action_pattern is not None:
            clauses.append("action LIKE ?")
            params.append(action_pattern)
        if target_table is not None:
            clauses.append("target_table = ?")
            params.append(target_table)
        if target_id is not None:
            clauses.append("target_id = ?")
            params.append(target_id)
        if from_ts is not None:
            clauses.append("occurred_at >= ?")
            params.append(from_ts)
        if to_ts is not None:
            clauses.append("occurred_at <= ?")
            params.append(to_ts)
        if snapshot is not None:
            clauses.append(
                "(occurred_at < CAST(? AS TIMESTAMPTZ) OR "
                "(occurred_at = CAST(? AS TIMESTAMPTZ) AND audit_id <= ?))"
            )
            params.extend([snapshot[0], snapshot[0], snapshot[1]])
        return clauses, params

    def list_events(
        self,
        *,
        actor: str | None = None,
        action_pattern: str | None = None,
        target_table: str | None = None,
        target_id: str | None = None,
        from_ts: str | None = None,
        to_ts: str | None = None,
        limit: int | None = 100,
        snapshot: tuple[str, str] | None = None,
        after: tuple[str, str] | None = None,
    ) -> list[AuditEvent]:
        """Return filtered events in stable newest-first order."""
        clauses, params = self._event_filters(
            actor=actor,
            action_pattern=action_pattern,
            target_table=target_table,
            target_id=target_id,
            from_ts=from_ts,
            to_ts=to_ts,
            snapshot=snapshot,
        )
        if after is not None:
            clauses.append(
                "(occurred_at < CAST(? AS TIMESTAMPTZ) OR "
                "(occurred_at = CAST(? AS TIMESTAMPTZ) AND audit_id < ?))"
            )
            params.extend([after[0], after[0], after[1]])
        where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
        limit_sql = ""
        if limit is not None:
            limit_sql = "LIMIT ?"
            params.append(limit)
        rows = self._db.conn.execute(
            f"""
            SELECT audit_id, occurred_at, actor, action,
                   target_schema, target_table, target_id,
                   before_value, after_value, parent_audit_id,
                   operation_id, context_json, is_undo, undoes_operation_id
              FROM {AUDIT_LOG.full_name}
              {where}
              ORDER BY occurred_at DESC, audit_id DESC
              {limit_sql}
            """,  # controlled fragments + parameterized filters
            params,
        ).fetchall()
        return [self._row_to_event(r) for r in rows]

    def count_events(
        self,
        *,
        actor: str | None = None,
        action_pattern: str | None = None,
        target_table: str | None = None,
        target_id: str | None = None,
        from_ts: str | None = None,
        to_ts: str | None = None,
        snapshot: tuple[str, str] | None = None,
    ) -> int:
        """Count every event the same filters match in ``list_events``."""
        clauses, params = self._event_filters(
            actor=actor,
            action_pattern=action_pattern,
            target_table=target_table,
            target_id=target_id,
            from_ts=from_ts,
            to_ts=to_ts,
            snapshot=snapshot,
        )
        where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
        row = self._db.conn.execute(
            f"SELECT COUNT(*) FROM {AUDIT_LOG.full_name} {where}",  # controlled fragments + parameterized filters
            params,
        ).fetchone()
        return int(row[0]) if row is not None else 0

    def events_for_transaction(
        self, transaction_id: str, *, limit: int = 100
    ) -> list[AuditEvent]:
        """Return audit rows relating to one transaction, newest first.

        Row-grain ``target_id`` (REC-PR3) keys a child entity's audit row by its own
        PK (``note_id``, ``split_id``, ``transaction_id:tag``), not the parent — so
        this matches both ``target_id`` (transaction-level mutations like
        ``category.set``) and the ``transaction_id`` captured in the before/after row
        image (child mutations), keeping the per-transaction audit view complete.
        """
        rows = self._db.conn.execute(
            f"""
            SELECT audit_id, occurred_at, actor, action,
                   target_schema, target_table, target_id,
                   before_value, after_value, parent_audit_id,
                   operation_id, context_json, is_undo, undoes_operation_id
              FROM {AUDIT_LOG.full_name}
             WHERE {_TRANSACTION_EVENTS}
             ORDER BY occurred_at DESC, rowid DESC
             LIMIT ?
            """,  # undo-columns fragment is a controlled literal
            [transaction_id, transaction_id, transaction_id, limit],
        ).fetchall()
        return [self._row_to_event(r) for r in rows]

    def count_events_for_transaction(self, transaction_id: str) -> int:
        """Count every audit row ``events_for_transaction`` can return."""
        row = self._db.conn.execute(
            f"""
            SELECT COUNT(*)
              FROM {AUDIT_LOG.full_name}
             WHERE {_TRANSACTION_EVENTS}
            """,  # controlled predicate fragment
            [transaction_id, transaction_id, transaction_id],
        ).fetchone()
        return int(row[0]) if row is not None else 0

    def events_for_operation(self, operation_id: str) -> list[AuditEvent]:
        """Return every audit row written under one ``operation_id``, oldest first.

        The undo consumer (REC-PR3) loads an operation as a unit: ``UndoService``
        reverses the rows newest-first and ``system_audit_get`` exposes their
        full before/after.

        Tiebreak on ``rowid`` (monotonic, append-only), never ``audit_id``: every
        row in one operation shares ``occurred_at`` (DuckDB ``CURRENT_TIMESTAMP``
        is transaction-stable) and ``audit_id`` is a random uuid4, so ordering by
        it would scramble replay order. ``rowid`` is the same write-order key
        ``UndoService._cascade_blockers`` relies on.
        """
        rows = self._db.conn.execute(
            f"""
            SELECT audit_id, occurred_at, actor, action,
                   target_schema, target_table, target_id,
                   before_value, after_value, parent_audit_id,
                   operation_id, context_json, is_undo, undoes_operation_id
              FROM {AUDIT_LOG.full_name}
             WHERE operation_id = ?
             ORDER BY occurred_at ASC, rowid ASC
            """,  # undo-columns fragment is a controlled literal
            [operation_id],
        ).fetchall()
        return [self._row_to_event(r) for r in rows]

    def chain_for(self, audit_id: str) -> list[AuditEvent]:
        """Return the parent event plus all events whose ``parent_audit_id`` matches."""
        rows = self._db.conn.execute(
            f"""
            SELECT audit_id, occurred_at, actor, action,
                   target_schema, target_table, target_id,
                   before_value, after_value, parent_audit_id,
                   operation_id, context_json, is_undo, undoes_operation_id
              FROM {AUDIT_LOG.full_name}
             WHERE audit_id = ? OR parent_audit_id = ?
             ORDER BY occurred_at ASC, audit_id ASC
            """,  # undo-columns fragment is a controlled literal
            [audit_id, audit_id],
        ).fetchall()
        return [self._row_to_event(r) for r in rows]

    @staticmethod
    def _row_to_event(row: tuple[Any, ...]) -> AuditEvent:
        return AuditEvent(
            audit_id=row[0],
            occurred_at=format_utc(row[1]),
            actor=row[2],
            action=row[3],
            target_schema=row[4],
            target_table=row[5],
            target_id=row[6],
            before_value=json.loads(row[7]) if row[7] is not None else None,
            after_value=json.loads(row[8]) if row[8] is not None else None,
            parent_audit_id=row[9],
            operation_id=row[10],
            context_json=json.loads(row[11]) if row[11] is not None else None,
            is_undo=bool(row[12]),
            undoes_operation_id=row[13],
        )
