"""Audited writes to ``app.account_link_decisions`` (M1S merge-proposal queue).

Per ``docs/specs/app-integrity-invariant.md`` (Invariant 10), every mutation of
this table flows through this repo, which pairs the write with an
``app.audit_log`` row inside the same DuckDB transaction. The ``AccountResolver``
(M1S.2) writes ``pending`` proposals here; the review surfaces (M1S.5) accept /
reject / reverse them.

``decided_by`` is the *domain* column (``auto``/``user``) distinct from the audit
``actor`` (the surface: ``cli``/``mcp``/``system``); the caller supplies both.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any, ClassVar

from moneybin.database import Database
from moneybin.repositories.base import LinkDecisionsRepoBase
from moneybin.services.audit_service import AuditEvent
from moneybin.tables import ACCOUNT_LINK_DECISIONS, TableRef

_ACCOUNT_LINK_DECISIONS_COLUMNS = (
    "decision_id",
    "provisional_account_id",
    "candidate_account_id",
    "confidence_score",
    "match_signals",
    "status",
    "decided_by",
    "match_reason",
    "provisional_account_name",
    "candidate_account_name",
    "decided_at",
    "reversed_at",
    "reversed_by",
)


def _refresh_account_link_pending_gauge(db: Database) -> None:
    """Avoid a repository-to-service import cycle until the gauge is needed."""
    from moneybin.services.account_resolver import (
        refresh_account_link_pending_gauge,
    )

    refresh_account_link_pending_gauge(db)


class AccountLinkDecisionsRepo(LinkDecisionsRepoBase):
    """Audited CRUD over ``app.account_link_decisions``."""

    repository: ClassVar[str] = "account_link_decisions"
    table_ref: ClassVar[TableRef] = ACCOUNT_LINK_DECISIONS
    pk_columns: ClassVar[tuple[str, ...]] = ("decision_id",)
    watermark_columns: ClassVar[tuple[str, ...]] = ("decided_at", "reversed_at")
    renamed_columns: ClassVar[Mapping[str, str]] = {
        "provisional_display_name": "provisional_account_name",
        "candidate_display_name": "candidate_account_name",
    }
    columns: ClassVar[tuple[str, ...]] = _ACCOUNT_LINK_DECISIONS_COLUMNS
    json_columns: ClassVar[frozenset[str]] = frozenset({"match_signals"})
    action_prefix: ClassVar[str] = "account_link_decision"
    pending_order_by: ClassVar[tuple[str, ...]] = (
        "provisional_account_id",
        "decision_id",
    )
    pending_gauge_hook: ClassVar[Callable[[Database], None] | None] = (
        _refresh_account_link_pending_gauge
    )

    def insert(
        self,
        *,
        decision_id: str,
        provisional_account_id: str,
        candidate_account_id: str,
        confidence_score: float | None,
        match_signals: dict[str, Any],
        decided_by: str,
        actor: str,
        status: str = "pending",
        match_reason: str | None = None,
        parent_audit_id: str | None = None,
        in_outer_txn: bool = False,
    ) -> AuditEvent:
        """Insert a merge-proposal decision + paired audit. ``target_id`` is ``decision_id``.

        ``decided_at`` is stamped ``CURRENT_TIMESTAMP``; ``match_signals`` is stored
        as JSON. The caller supplies ``decision_id`` (a fresh truncated UUID).
        """
        return self._insert_decision(
            values={
                "decision_id": decision_id,
                "provisional_account_id": provisional_account_id,
                "candidate_account_id": candidate_account_id,
                "confidence_score": confidence_score,
                "match_signals": match_signals,
                "status": status,
                "decided_by": decided_by,
                "match_reason": match_reason,
            },
            actor=actor,
            parent_audit_id=parent_audit_id,
            in_outer_txn=in_outer_txn,
        )

    def update_status(
        self,
        decision_id: str,
        *,
        status: str,
        decided_by: str,
        actor: str,
        provisional_account_name: str,
        candidate_account_name: str,
        parent_audit_id: str | None = None,
        in_outer_txn: bool = False,
    ) -> AuditEvent:
        """Transition a decision's status (e.g. pending → accepted/rejected).

        Re-stamps ``decided_at``/``decided_by``; captures full before/after.
        Raises ``ValueError`` when no decision with this id exists.

        Both display names are required rather than optional because this is the
        last moment either one can be read. Accepting re-points every accepted
        link off the provisional account, so the next transform drops it from
        ``core.dim_accounts`` and the raw fallback loses its join — a caller that
        forgot to pass them would leave the record of an irreversible merge as
        two opaque ids, and nothing would fail at the time. An empty string is a
        legitimate value (nothing named the account); omission is not a choice
        the signature offers.
        """
        return self._update_status(
            decision_id,
            status=status,
            decided_by=decided_by,
            actor=actor,
            extra_values={
                "provisional_account_name": provisional_account_name,
                "candidate_account_name": candidate_account_name,
            },
            parent_audit_id=parent_audit_id,
            in_outer_txn=in_outer_txn,
        )
