"""Audited writes to ``app.ai_consent_grants`` (the consent ledger).

Per ``docs/specs/app-integrity-invariant.md`` (Invariant 10), every
mutation pairs with an ``app.audit_log`` row in the same DuckDB
transaction. ``ConsentService`` composes this repo; it never issues raw
consent SQL.

At-most-one-active-grant per (feature_category, backend) is enforced
here (check-then-write inside the transaction), not by a DB partial
index — writer serialization makes the check race-free and DuckDB
partial-index support is version-dependent.
"""

from __future__ import annotations

import uuid
from collections.abc import Set
from typing import Any

from moneybin import error_codes
from moneybin.database import has_column
from moneybin.errors import UserError
from moneybin.privacy.consent import ConsentMode, GrantInfo
from moneybin.repositories.base import BaseRepo, quote_ident
from moneybin.services.audit_service import AuditEvent
from moneybin.tables import AI_CONSENT_GRANTS

_COLUMNS = (
    "grant_id",
    "feature_category",
    "backend",
    "consent_mode",
    "granted_at",
    "revoked_at",
    "grant_prompt",
    "recipient_kind",
    "terms_version",
    "approved_via",
    "redaction_policy_version",
)

# V081 columns and their legacy values, for reads before V081 applies.
_V081_DEFAULTS = {
    "recipient_kind": "'ai_backend'",
    "terms_version": "NULL",
    "approved_via": "NULL",
    "redaction_policy_version": "NULL",
}

_RECIPIENT_KINDS = frozenset({"ai_backend", "ai_host"})  # no CHECK: DuckDB ADD COLUMN


def _row_to_grant(row: dict[str, Any]) -> GrantInfo:
    return GrantInfo(
        grant_id=row["grant_id"],
        feature_category=row["feature_category"],
        backend=row["backend"],
        consent_mode=ConsentMode(row["consent_mode"]),
        granted_at=row["granted_at"],
        revoked_at=row["revoked_at"],
        recipient_kind=row["recipient_kind"],
        terms_version=row["terms_version"],
        approved_via=row["approved_via"],
        redaction_policy_version=row["redaction_policy_version"],
    )


class ConsentRepo(BaseRepo):
    """Audited CRUD over ``app.ai_consent_grants``."""

    repository = "ai_consent_grants"

    table_ref = AI_CONSENT_GRANTS
    pk_columns = ("grant_id",)

    def _require_admissible(self, row: dict[str, Any], event: AuditEvent) -> None:
        """Refuse to bring an AI app's consent back: only the person grants it."""
        super()._require_admissible(row, event)
        if row.get("recipient_kind") == "ai_host" and row.get("revoked_at") is None:
            raise UserError(
                "Undo cannot restore an AI app's consent.",
                code=error_codes.PRIVACY_CONSENT_GRANT_NOT_ALLOWED,
                hint="The person can grant it again with `moneybin privacy grant "
                "<category> --recipient <app>` in their own terminal.",
            )

    def _fetch_row(self, grant_id: str) -> dict[str, Any] | None:
        return self._fetch_one(AI_CONSENT_GRANTS, _COLUMNS, "grant_id", grant_id)

    def _table_exists(self) -> bool:
        """True if app.ai_consent_grants is present in the catalog.

        Read tools open the DB read-only, which skips init_schemas/migrations
        (database.py). On a profile upgraded to this version, a read before any
        write-mode open would otherwise hit a catalog error; the list methods
        short-circuit to empty instead. Mutations always run write-mode (the
        table is created there), so they need no guard.
        """
        row = self._db.execute(
            "SELECT 1 FROM duckdb_tables() WHERE schema_name = ? AND table_name = ?",
            [AI_CONSENT_GRANTS.schema, AI_CONSENT_GRANTS.name],
        ).fetchone()
        return row is not None

    def _read_projection(self) -> str:
        """Select list that supplies V081 defaults when the columns are absent.

        A read-only open skips migrations, so an upgraded profile can still
        hold the V022 shape until the next write-mode open.
        """
        parts: list[str] = []
        for column in _COLUMNS:
            default = _V081_DEFAULTS.get(column)
            if default is not None and not has_column(
                self._db, AI_CONSENT_GRANTS, column
            ):
                parts.append(f"{default} AS {quote_ident(column)}")
            else:
                parts.append(quote_ident(column))
        return ", ".join(parts)

    def _active_for(
        self,
        feature_category: str,
        backend: str,
        recipient_kind: str = "ai_backend",
    ) -> dict[str, Any] | None:
        cols = ", ".join(quote_ident(c) for c in _COLUMNS)
        row = self._db.execute(
            f"SELECT {cols} FROM {AI_CONSENT_GRANTS.full_name} "  # noqa: S608  # TableRef + sqlglot-quoted cols
            "WHERE feature_category = ? AND backend = ? AND recipient_kind = ? "
            "AND revoked_at IS NULL",
            [feature_category, backend, recipient_kind],
        ).fetchone()
        return dict(zip(_COLUMNS, row, strict=True)) if row is not None else None

    def grant(
        self,
        *,
        feature_category: str,
        backend: str,
        consent_mode: ConsentMode,
        grant_prompt: str,
        actor: str,
        recipient_kind: str = "ai_backend",
        terms_version: str | None = None,
        approved_via: str | None = None,
        redaction_policy_version: str | None = None,
        parent_audit_id: str | None = None,
        in_outer_txn: bool = False,
    ) -> tuple[GrantInfo, bool]:
        """Grant consent; idempotent per (feature_category, backend).

        Returns ``(grant, created)``. If an active grant already exists for
        the tuple it is returned unchanged with ``created=False`` (no new
        row, no audit) — a different ``consent_mode`` on the re-grant is NOT
        applied; the existing grant and its mode are returned as-is. To change
        a mode, revoke then re-grant. Otherwise a new active grant is inserted
        with a paired audit row and ``created=True``.
        """
        if recipient_kind not in _RECIPIENT_KINDS:
            raise ValueError(f"Unknown recipient_kind: {recipient_kind!r}")
        with self._transaction(in_outer_txn=in_outer_txn):
            existing = self._active_for(feature_category, backend, recipient_kind)
            if existing is not None:
                return _row_to_grant(existing), False
            grant_id = uuid.uuid4().hex[:12]
            self._db.execute(
                f"""
                INSERT INTO {AI_CONSENT_GRANTS.full_name}
                    (grant_id, feature_category, backend, consent_mode,
                     granted_at, revoked_at, grant_prompt,
                     recipient_kind, terms_version, approved_via,
                     redaction_policy_version)
                VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP, NULL, ?, ?, ?, ?, ?)
                """,  # noqa: S608  # TableRef + parameterized values
                [
                    grant_id,
                    feature_category,
                    backend,
                    consent_mode.value,
                    grant_prompt,
                    recipient_kind,
                    terms_version,
                    approved_via,
                    redaction_policy_version,
                ],
            )
            after = self._fetch_row(grant_id)
            if after is None:  # pragma: no cover — just inserted, must exist
                raise RuntimeError(f"grant_id={grant_id!r} not found after insert")
            # Guard precedes _emit_audit so the impossible path never records an
            # after=null audit row or bumps the audit metric before rollback.
            self._emit_audit(
                action="consent.grant",
                target=(*self._audit_target, grant_id),
                before=None,
                after=self._serialize_for_audit(after),
                actor=actor,
                parent_audit_id=parent_audit_id,
            )
            return _row_to_grant(after), True

    def revoke(
        self,
        *,
        feature_category: str,
        backend: str,
        actor: str,
        recipient_kind: str = "ai_backend",
        parent_audit_id: str | None = None,
        in_outer_txn: bool = False,
    ) -> int:
        """Revoke the active grant for the (category, backend, kind). Returns 0 or 1."""
        with self._transaction(in_outer_txn=in_outer_txn):
            existing = self._active_for(feature_category, backend, recipient_kind)
            if existing is None:
                return 0
            grant_id = existing["grant_id"]
            self._db.execute(
                f"UPDATE {AI_CONSENT_GRANTS.full_name} "  # noqa: S608  # TableRef constant
                "SET revoked_at = CURRENT_TIMESTAMP WHERE grant_id = ?",
                [grant_id],
            )
            after = self._fetch_row(grant_id)
            if after is None:  # pragma: no cover — just updated, must exist
                raise RuntimeError(f"grant_id={grant_id!r} not found after revoke")
            self._emit_audit(
                action="consent.revoke",
                target=(*self._audit_target, grant_id),
                before=self._serialize_for_audit(existing),
                after=self._serialize_for_audit(after),
                actor=actor,
                parent_audit_id=parent_audit_id,
            )
            return 1

    def revoke_all(
        self,
        *,
        actor: str,
        expected_grant_ids: Set[str] | None = None,
        parent_audit_id: str | None = None,
        in_outer_txn: bool = False,
    ) -> list[GrantInfo]:
        """Revoke every active grant; one audit row per revoked grant.

        Returns the grants that were revoked (the authoritative set captured
        inside the transaction) so callers emit per-grant side effects from
        exactly what changed — no second, possibly-divergent snapshot.
        """
        with self._transaction(in_outer_txn=in_outer_txn):
            active = self.list_active()
            if expected_grant_ids is not None and {
                grant.grant_id for grant in active
            } != set(expected_grant_ids):
                raise UserError(
                    "Consent selection changed after confirmation; no grants were revoked.",
                    code=error_codes.MUTATION_CONFIRMATION_MISMATCH,
                    hint="Run 'moneybin privacy status' to review the current grants, then retry.",
                )
            for grant in active:
                before = self._fetch_row(grant.grant_id)  # before-image, pre-UPDATE
                self._db.execute(
                    f"UPDATE {AI_CONSENT_GRANTS.full_name} "  # noqa: S608  # TableRef constant
                    "SET revoked_at = CURRENT_TIMESTAMP WHERE grant_id = ?",
                    [grant.grant_id],
                )
                after = self._fetch_row(grant.grant_id)
                if after is None:  # pragma: no cover — just updated, must exist
                    raise RuntimeError(
                        f"grant_id={grant.grant_id!r} not found after revoke"
                    )
                self._emit_audit(
                    action="consent.revoke",
                    target=(*self._audit_target, grant.grant_id),
                    before=self._serialize_for_audit(before),
                    after=self._serialize_for_audit(after),
                    actor=actor,
                    parent_audit_id=parent_audit_id,
                )
            return active

    def list_active(self) -> list[GrantInfo]:
        """Return all active (non-revoked) grants, newest first."""
        if not self._table_exists():
            return []
        cols = self._read_projection()
        rows = self._db.execute(
            f"SELECT {cols} FROM {AI_CONSENT_GRANTS.full_name} "  # noqa: S608  # TableRef + quoted cols / constant defaults
            "WHERE revoked_at IS NULL ORDER BY granted_at DESC"
        ).fetchall()
        return [_row_to_grant(dict(zip(_COLUMNS, r, strict=True))) for r in rows]

    def list_all(self) -> list[GrantInfo]:
        """Return all grants including revoked, newest first (audit history)."""
        if not self._table_exists():
            return []
        cols = self._read_projection()
        rows = self._db.execute(
            f"SELECT {cols} FROM {AI_CONSENT_GRANTS.full_name} "  # noqa: S608  # TableRef + quoted cols / constant defaults
            "ORDER BY granted_at DESC"
        ).fetchall()
        return [_row_to_grant(dict(zip(_COLUMNS, r, strict=True))) for r in rows]
