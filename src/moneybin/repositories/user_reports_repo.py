"""Audited writes to ``app.user_reports``."""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping, Sequence
from typing import Any, Final
from uuid import uuid4

import duckdb

from moneybin.reports._framework.contract import USER_NAMESPACE
from moneybin.repositories.base import BaseRepo, quote_ident
from moneybin.services.audit_service import AuditEvent
from moneybin.tables import USER_REPORTS

logger = logging.getLogger(__name__)


#: Columns a lifecycle update may set. ``report_id`` and ``created_at`` are
#: immutable, and ``updated_at`` is stamped by the mutation itself.
_SETTABLE_COLUMNS: Final = (
    "name",
    "description",
    "query_sql",
    "params",
    "semantics",
    "is_active",
)


class Unset:
    """Sentinel distinguishing an omitted update field from an explicit ``None``.

    ``description`` is nullable, so ``None`` is a value a caller may legitimately
    write. Without this, a partial update could not tell "leave the description
    alone" from "clear the description".
    """

    def __repr__(self) -> str:
        """Render as ``UNSET`` so a partial-update traceback reads clearly."""
        return "UNSET"


UNSET: Final = Unset()


def mint_user_report_id() -> str:
    """Mint the namespaced identity for one saved report.

    The ``r`` ahead of the hex is load-bearing, not styling: ``ReportSpec``
    requires both segments to match ``[a-z][a-z0-9_-]*``, and ``uuid4().hex``
    starts with a digit for 10 of its 16 possible leading values — so a bare
    truncated uuid would fail to construct a spec about 62% of the time.
    """
    return f"{USER_NAMESPACE}:r{uuid4().hex[:12]}"


class UserReportsRepo(BaseRepo):
    """Audited storage for user-created reports."""

    repository = "user_reports"
    table_ref = USER_REPORTS
    pk_columns = ("report_id",)
    columns = (
        "report_id",
        "name",
        "description",
        "query_sql",
        "params",
        "semantics",
        "is_active",
        "created_at",
        "updated_at",
    )
    json_columns = frozenset({"params", "semantics"})
    dropped_columns = frozenset({"classes", "class_downgrades", "class_fingerprint"})

    def get(self, report_id: str) -> dict[str, Any] | None:
        """Read one saved report by its stable id, or ``None``."""
        return self._read_row(report_id)

    def list(self, *, include_archived: bool = False) -> list[dict[str, Any]]:
        """Read saved reports in stable ``report_id`` order.

        Archived rows are excluded by default, matching the catalog's default
        view (R5). Ordering is by the immutable id, not by ``name``, so a rename
        cannot reorder the catalog.
        """
        columns = ", ".join(quote_ident(column) for column in self.columns)
        where = "" if include_archived else "WHERE is_active "
        try:
            rows = self._db.execute(
                f"SELECT {columns} FROM {USER_REPORTS.full_name} "  # noqa: S608  # TableRef + allowlisted columns
                f"{where}ORDER BY report_id ASC"
            ).fetchall()
        except duckdb.CatalogException:
            # A read-only first call deliberately does not initialize schemas.
            return []
        return [self._decode_row(row) for row in rows]

    def find_by_name(self, name: str) -> dict[str, Any] | None:
        """Read one saved report by name — archived rows included.

        Archived reports keep their names, so a save onto a colliding archived
        name must be able to see it rather than reporting a bare conflict.
        """
        return self._fetch_one(
            USER_REPORTS, self.columns, "name", name, decode=self._decode_row
        )

    def _encode(self, column: str, value: object) -> object:
        """Serialize a JSON-backed column; pass every other value through."""
        return json.dumps(value) if column in self.json_columns else value

    def create(
        self,
        *,
        name: str,
        query_sql: str,
        semantics: Mapping[str, Any],
        params: Sequence[Mapping[str, Any]] = (),
        description: str | None = None,
        actor: str,
        parent_audit_id: str | None = None,
        in_outer_txn: bool = False,
    ) -> AuditEvent:
        """Persist one new saved report and emit its paired audit row."""
        report_id = mint_user_report_id()
        values: dict[str, object] = {
            "report_id": report_id,
            "name": name,
            "description": description,
            "query_sql": query_sql,
            "params": list(params),
            "semantics": dict(semantics),
        }
        columns = tuple(values)

        with self._transaction(in_outer_txn=in_outer_txn):
            event = self._audited_write(
                f"INSERT INTO {USER_REPORTS.full_name} "  # noqa: S608  # TableRef + sqlglot-quoted columns; values parameterized
                f"({', '.join(quote_ident(c) for c in columns)}) "
                f"VALUES ({', '.join('?' * len(columns))})",
                [self._encode(column, values[column]) for column in columns],
                key=report_id,
                before=None,
                action="user_report.create",
                actor=actor,
                parent_audit_id=parent_audit_id,
            )
        logger.info(f"user_report.create report_id={report_id} outcome=saved")
        return event

    def set(
        self,
        report_id: str,
        *,
        name: str | Unset = UNSET,
        description: str | None | Unset = UNSET,
        query_sql: str | Unset = UNSET,
        params: Sequence[Mapping[str, Any]] | Unset = UNSET,
        semantics: Mapping[str, Any] | Unset = UNSET,
        is_active: bool | Unset = UNSET,
        actor: str,
        parent_audit_id: str | None = None,
        in_outer_txn: bool = False,
    ) -> AuditEvent:
        """Apply a partial update to one saved report and audit the whole row.

        Only the fields the caller supplies are written.
        """
        supplied = {
            column: value
            for column, value in (
                ("name", name),
                ("description", description),
                ("query_sql", query_sql),
                ("params", params),
                ("semantics", semantics),
                ("is_active", is_active),
            )
            if not isinstance(value, Unset)
        }
        if not supplied:
            raise ValueError("set requires at least one field to update")
        assignments = [column for column in _SETTABLE_COLUMNS if column in supplied]

        with self._transaction(in_outer_txn=in_outer_txn):
            before = self._require_row(report_id)
            set_sql = ", ".join(f"{quote_ident(c)} = ?" for c in assignments)
            event = self._audited_write(
                f"UPDATE {USER_REPORTS.full_name} "  # noqa: S608  # TableRef + sqlglot-quoted columns; values parameterized
                f"SET {set_sql}, updated_at = CURRENT_TIMESTAMP "
                "WHERE report_id = ?",
                [self._encode(c, supplied[c]) for c in assignments] + [report_id],
                key=report_id,
                before=before,
                action="user_report.set",
                actor=actor,
                parent_audit_id=parent_audit_id,
            )
        logger.info(
            f"user_report.set report_id={report_id} "
            f"fields={len(assignments)} outcome=updated"
        )
        return event

    def delete(
        self,
        report_id: str,
        *,
        actor: str,
        parent_audit_id: str | None = None,
        in_outer_txn: bool = False,
    ) -> AuditEvent:
        """Remove one saved report, capturing the full row the undo path needs."""
        with self._transaction(in_outer_txn=in_outer_txn):
            event = self._audited_delete(
                self._require_row(report_id),
                action="user_report.delete",
                actor=actor,
                parent_audit_id=parent_audit_id,
            )
        logger.info(f"user_report.delete report_id={report_id} outcome=removed")
        return event
