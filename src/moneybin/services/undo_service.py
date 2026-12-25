"""Undo / history / get over audited operations (REC-PR3 Phase 6).

The undo *consumer* of Invariant 10: any audited ``app.*`` mutation is reversible
as a unit keyed on ``operation_id``. Every audit row's full before/after capture
(Req 4) lets :meth:`BaseRepo.undo_event` synthesize the inverse; this service
orchestrates loading an operation, guarding it, and dispatching each row through
:func:`undo_dispatch.repo_for` inside one transaction under a fresh operation id
(so the undo is itself queryable and undoable).

**Block, don't cascade** (spec §Block-don't-cascade): when a *later* operation
touched the same ``(target_table, target_id)``, undo refuses and returns the
blocker operation ids — the agent walks the chain explicitly rather than the
service silently reversing unrelated later work.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import datetime
from time import perf_counter
from typing import Literal, cast

from moneybin import error_codes
from moneybin.database import Database
from moneybin.errors import RecoveryAction, UserError
from moneybin.metrics.registry import (
    audit_undo_rows_reversed_total,
    audit_undo_total,
)
from moneybin.repositories.base import BaseRepo
from moneybin.services.audit_service import AuditEvent, AuditService
from moneybin.services.mutation_context import operation
from moneybin.services.undo_dispatch import (
    is_registered,
    repo_for,
    undo_investment_operation,
)
from moneybin.sqlmesh_freshness import (
    fully_restates,
    input_class,
    restates,
    restating_columns,
)
from moneybin.tables import (
    ACCOUNT_LINKS,
    ACCOUNT_SETTINGS,
    AI_CONSENT_GRANTS,
    AUDIT_LOG,
    FCT_INVESTMENT_LOTS,
    FCT_INVESTMENT_TRANSACTIONS,
    INVESTMENT_MATCH_DECISIONS,
    LOT_SELECTIONS,
    SECURITY_LINKS,
    TableRef,
)
from moneybin.temporal import format_utc
from moneybin.temporal_contract import decode_audit_row, read_audit_temporal_policy

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class UndoResult:
    """Outcome of reversing one operation."""

    undo_operation_id: str
    """The fresh operation id grouping the undo's own audit rows."""
    undone_operation_id: str
    """The original operation that was reversed."""
    reversed_row_count: int
    """How many rows were inverted (markers and no-ops are skipped)."""
    tables: list[str]
    """Distinct ``app.*`` tables the undo touched."""


@dataclass(frozen=True)
class OperationSummary:
    """One operation in the audit history, grouped by ``operation_id``."""

    operation_id: str
    occurred_at: str
    actor: str
    actions: list[str]
    tables: list[str]
    row_count: int
    is_undo: bool
    undoes_operation_id: str | None
    can_undo: bool
    undo_blocked_by: list[str] | None
    recovery_actions: list[RecoveryAction]


@dataclass(frozen=True)
class OperationDetail:
    """Full before/after for every row in one operation (pre-undo inspection)."""

    operation_id: str
    events: list[AuditEvent]
    can_undo: bool
    undo_blocked_by: list[str] | None
    # Schema-qualified row targets outside the registered undo surface.
    unresolvable: list[str] | None
    # Preview facts describe selected source audit events, never inverse-row output.
    reversible_source_event_count: int
    source_tables: list[str]
    undo_refusal_code: str | None
    undo_refusal_message: str | None
    undo_recovery_actions: list[RecoveryAction] | None


@dataclass(frozen=True)
class _Undoability:
    """The conditions that decide whether one operation can be undone."""

    can_undo: bool
    blockers: list[str]
    undone_by: str | None
    unresolvable: list[str]
    unsupported_actions: list[str]


@dataclass
class _UndoLiveness:
    """Net liveness over the undo graph, computed once from its edges.

    An operation is *currently* undone iff it has an undo that is not itself
    currently undone — the recursive definition
    ``is_undone(op) = ∃U: U.undoes == op ∧ ¬is_undone(U)``. The graph branches
    after a re-undo (an op gains a second undo child once its first is reversed),
    so a parity-by-depth walk is wrong; this evaluates the definition directly,
    memoized over the (small) set of undo edges. ``_children`` maps an operation
    id to the operation ids that undo it.
    """

    _children: dict[str, list[str]]
    _memo: dict[str, bool] = field(default_factory=dict)

    def is_undone(self, operation_id: str) -> bool:
        """Whether ``operation_id``'s effects are currently reversed (net)."""
        cached = self._memo.get(operation_id)
        if cached is not None:
            return cached
        # Pre-seed False before recursing so a (theoretically impossible, since the
        # audit log is append-only and an undo always references an earlier op)
        # cycle can't recurse forever.
        self._memo[operation_id] = False
        result = any(
            not self.is_undone(child) for child in self._children.get(operation_id, [])
        )
        self._memo[operation_id] = result
        return result

    def live_undo_of(self, operation_id: str) -> str | None:
        """The id of a currently-live undo of ``operation_id``, or ``None``."""
        for child in self._children.get(operation_id, []):
            if not self.is_undone(child):
                return child
        return None


def _undo_action(
    operation_id: str, *, confidence: Literal["certain", "suggested"] = "certain"
) -> RecoveryAction:
    return RecoveryAction(
        tool="system_audit_undo",
        arguments={"operation_id": operation_id},
        rationale=f"Reverse operation {operation_id} as a unit.",
        confidence=confidence,
        idempotent=False,  # a second undo of the same op raises already_undone
    )


def _restated_inputs(events: list[AuditEvent]) -> list[TableRef]:
    """The restating ``app.*`` inputs an undo changed, per the freshness registry.

    A table with display-only columns counts only when a restating column moved
    between the before and after images, so undoing a rename restates nothing.
    """
    inputs: dict[str, TableRef] = {}
    for event in events:
        if event.target_schema != "app" or not event.target_table:
            continue
        entry = input_class(TableRef("app", event.target_table))
        if entry is None or not restates(entry.table):
            continue
        table = entry.table
        if not fully_restates(table):
            before = event.before_value or {}
            after = event.after_value or {}
            moved = {
                k for k in before.keys() | after.keys() if before.get(k) != after.get(k)
            }
            if not restating_columns(table, moved):
                continue
        inputs.setdefault(table.full_name, table)
    return list(inputs.values())


class UndoService:
    """Reverse, list, and inspect audited operations."""

    def __init__(self, db: Database, *, audit: AuditService | None = None) -> None:
        """Bind to an open Database; build an ``AuditService`` if none supplied."""
        self._db = db
        self._audit = audit if audit is not None else AuditService(db)

    def undo(
        self,
        operation_id: str,
        *,
        actor: str,
        expected_audit_ids: tuple[str, ...] | None = None,
    ) -> UndoResult:
        """Reverse every row of ``operation_id`` atomically under a new operation.

        Raises ``UserError`` with a recovery action for each refusal:
        ``UNDO_OPERATION_NOT_FOUND`` (no such op), ``UNDO_ALREADY_UNDONE`` (a prior
        undo reversed it), ``RECOVERY_NO_PATH`` (the op touched a table outside the
        undoable ``app.*`` surface, e.g. ``raw.manual_transactions``),
        ``UNDO_CASCADE_BLOCKED`` (a later op modified the same rows), or
        ``UNDO_VALUE_INADMISSIBLE`` (restoring a captured row would write back a
        value the write path no longer admits, e.g. a pre-existing blank
        category — not retryable; recreate the entity instead).
        """
        started = perf_counter()
        events = self._audit.events_for_operation(operation_id)
        if not events:
            audit_undo_total.labels(outcome="not_found").inc()
            raise self._not_found_error(operation_id)
        u = self._undoability(operation_id)
        try:
            row_events = self._reversible_events(events)
        except UserError as refusal:
            self._record_refusal_metric(refusal)
            raise
        if refusal := self._undo_refusal(operation_id, u, events, row_events):
            self._record_refusal_metric(refusal)
            raise refusal

        # Reverse in the exact reverse of write order inside one transaction under
        # a fresh operation id. ``events`` is write-ordered (events_for_operation
        # tiebreaks on rowid), so reversing it undoes the last write first — the
        # order a future parent-then-child insert needs. Marker rows (target_id is
        # None, e.g. the tag.rename parent) carry no single-row mutation, so they
        # are skipped — only the per-row children are inverted.
        with operation() as undo_op:
            try:
                with self._db.transaction():
                    from moneybin.investments.dependency_publication import (
                        dependency_publication,
                    )

                    with dependency_publication(self._db):
                        if expected_audit_ids is not None:
                            current_audit_ids = tuple(
                                event.audit_id
                                for event in self._audit.events_for_operation(
                                    operation_id
                                )
                            )
                            if current_audit_ids != expected_audit_ids:
                                raise UserError(
                                    "The operation changed after the displayed preview. "
                                    "Inspect it again before undoing.",
                                    code=error_codes.MUTATION_CONFIRMATION_MISMATCH,
                                    recovery_actions=[_undo_action(operation_id)],
                                )
                        undone: list[AuditEvent] = []
                        touched: dict[str, BaseRepo] = {}
                        self._validate_identity_selections(row_events)
                        from moneybin.repositories.manual_investment_transactions_repo import (
                            ManualInvestmentTransactionsRepo,
                        )

                        for event in row_events:
                            if (
                                event.target_schema == "raw"
                                and event.target_table
                                == "manual_investment_transactions"
                            ):
                                ManualInvestmentTransactionsRepo(
                                    self._db, audit=self._audit
                                ).validate_legacy_event(event)
                        investment_events = undo_investment_operation(
                            row_events, self._db, actor=actor
                        )
                        for event in reversed(row_events):
                            if event.audit_id in investment_events:
                                continue
                            repo = repo_for(
                                event.target_schema or "",
                                event.target_table or "",
                                self._db,
                                audit=self._audit,
                            )
                            touched.setdefault(type(repo).__name__, repo)
                            inverse = repo.undo_event(
                                event, actor=actor, in_outer_txn=True
                            )
                            if inverse is not None:
                                undone.append(inverse)
                        # Legacy Raw recovery can emit two Link inverses for one event.
                    undone = self._audit.events_for_operation(undo_op)
            except UserError as e:
                # _require_capture can raise RECOVERY_NO_PATH, and
                # _require_admissible can raise UNDO_VALUE_INADMISSIBLE, mid-loop
                # (a legacy partial-capture or now-inadmissible row). Record the
                # outcome like the pre-loop refusals do, rather than letting it
                # vanish from metrics.
                if e.code == error_codes.RECOVERY_NO_PATH:
                    audit_undo_total.labels(outcome="no_path").inc()
                elif e.code == error_codes.UNDO_VALUE_INADMISSIBLE:
                    audit_undo_total.labels(outcome="value_inadmissible").inc()
                elif e.code == error_codes.MUTATION_CONFIRMATION_MISMATCH:
                    audit_undo_total.labels(outcome="confirmation_mismatch").inc()
                raise
        if not undone:
            # Every row event was a no-op (before == after) — e.g. legacy
            # idempotent tag.add rows. Nothing was reversed; the fresh undo_op
            # carries no audit rows, so returning it would be a phantom success.
            # (Complement of the marker-only guard above, by the other filter.)
            audit_undo_total.labels(outcome="no_path").inc()
            raise UserError(
                f"Operation {operation_id!r} has no net effect to reverse "
                "(all captured rows show before == after).",
                code=error_codes.RECOVERY_NO_PATH,
            )
        # After the commit, never inside it: a gauge set from uncommitted rows
        # would survive a rollback that discarded them. And never fatal: the
        # undo is already durable, so a failed telemetry read must not report a
        # committed reversal as an error the caller would retry.
        for repo in touched.values():
            try:
                repo.refresh_pending_gauge()
            except Exception:  # telemetry never fails a committed undo
                logger.warning(
                    f"! Could not refresh the review-queue gauge for "
                    f"{type(repo).__name__} after undo {operation_id}; the count "
                    "will correct itself on the next decision."
                )
        tables = sorted({e.target_table for e in undone if e.target_table})
        audit_undo_total.labels(outcome="success").inc()
        audit_undo_rows_reversed_total.inc(len(undone))
        logger.info(
            f"audit_undo undone_op={operation_id} undo_op={undo_op} "
            f"rows={len(undone)} actor={actor}"
        )
        from moneybin.services.investment_matching_service import (
            record_committed_investment_decisions,
        )

        record_committed_investment_decisions(
            [
                ("reversed", bool((event.before_value or {}).get("auto_eligible")))
                for event in row_events
                if event.action == "investment_match.accept"
            ],
            duration_seconds=perf_counter() - started,
        )
        restated = _restated_inputs(undone)
        if restated:
            from moneybin.services.restate import restate_after_write

            restate_after_write(self._db, restated, committed_change="undo")
        return UndoResult(
            undo_operation_id=undo_op,
            undone_operation_id=operation_id,
            reversed_row_count=len(undone),
            tables=tables,
        )

    def _validate_identity_selections(self, events: list[AuditEvent]) -> None:
        """Refuse to strand later elections outside an identity operation's inverses."""
        accounts: set[str] = set()
        securities: set[str] = set()
        covered = {
            event.target_id
            for event in events
            if event.target_table == LOT_SELECTIONS.name
        }
        for event in events:
            if event.target_table not in {
                "account_links",
                "account_link_decisions",
                "security_links",
                "manual_investment_transactions",
            }:
                continue
            for image in (event.before_value, event.after_value):
                if image is None:
                    continue
                if (
                    event.target_table == "account_link_decisions"
                    and image.get("status") != "accepted"
                ):
                    continue
                if event.target_table == "security_links":
                    from moneybin.services.security_links_service import (
                        SecurityLinksService,
                    )

                    if SecurityLinksService.binds_a_feed_key(
                        str(image.get("ref_kind", ""))
                    ):
                        continue
                if event.target_table in {"account_links", "account_link_decisions"}:
                    accounts.update(
                        str(image[key])
                        for key in (
                            "account_id",
                            "provisional_account_id",
                            "candidate_account_id",
                        )
                        if image.get(key) is not None
                    )
                elif image.get("security_id") is not None:
                    securities.add(str(image["security_id"]))
        if not accounts and not securities:
            return
        selections = self._db.execute(
            f"SELECT DISTINCT investment_transaction_id FROM {LOT_SELECTIONS.full_name}",  # TableRef constant
        ).fetchall()
        uncovered = {str(row[0]) for row in selections} - covered
        if not uncovered:
            return
        refusal = UserError(
            "Cannot undo identity while later lot selections lack complete audited "
            "inverses. Undo those selections first, then retry the identity operation.",
            code=error_codes.UNDO_CASCADE_BLOCKED,
        )
        import duckdb

        account_projection = "t.account_id" if accounts else "NULL"
        try:
            rows = self._db.execute(
                f"""
                SELECT ls.investment_transaction_id, t.investment_transaction_id,
                       t.security_id, l.security_id, {account_projection}, l.account_id
                FROM {LOT_SELECTIONS.full_name} AS ls
                LEFT JOIN {FCT_INVESTMENT_TRANSACTIONS.full_name} AS t
                  ON t.investment_transaction_id = ls.investment_transaction_id
                LEFT JOIN {FCT_INVESTMENT_LOTS.full_name} AS l ON l.lot_id = ls.lot_id
                """,  # TableRefs and fixed projection chosen above
            ).fetchall()
        except (duckdb.CatalogException, duckdb.BinderException):
            raise refusal from None
        if any(
            str(row[0]) in uncovered
            and (
                row[1] is None
                or row[3] is None
                or row[2] in securities
                or row[3] in securities
                or row[4] in accounts
                or row[5] in accounts
            )
            for row in rows
        ):
            raise refusal

    def history(
        self,
        *,
        domain: str | None = None,
        since: str | None = None,
        actor: str | None = None,
        limit: int | None = 50,
        include_undone: bool = False,
        snapshot: tuple[str, str] | None = None,
        after: tuple[str, str] | None = None,
    ) -> list[OperationSummary]:
        """Return recent operations grouped by ``operation_id``, newest first.

        ``domain`` filters to operations containing an action in that family
        (e.g. ``"tag"`` → any ``tag.*`` row). ``include_undone`` controls whether
        the undo operations themselves (``is_undo=TRUE``) appear; by default they
        are hidden to reduce noise, and the originals they reversed still appear
        marked ``can_undo=False``.
        """
        clauses: list[str] = []
        params: list[object] = []
        if actor is not None:
            clauses.append("actor = ?")
            params.append(actor)
        if since is not None:
            clauses.append("occurred_at >= ?")
            params.append(since)
        if not include_undone:
            clauses.append("is_undo = FALSE")
        if domain is not None:
            clauses.append(
                f"operation_id IN (SELECT operation_id FROM {AUDIT_LOG.full_name} "  # AUDIT_LOG is a TableRef constant
                "WHERE action LIKE ?)"
            )
            params.append(f"{domain}.%")
        where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
        having_clauses: list[str] = []
        if snapshot is not None:
            having_clauses.append(
                "(MAX(occurred_at) < CAST(? AS TIMESTAMPTZ) OR "
                "(MAX(occurred_at) = CAST(? AS TIMESTAMPTZ) "
                "AND operation_id <= ?))"
            )
            params.extend([snapshot[0], snapshot[0], snapshot[1]])
        if after is not None:
            having_clauses.append(
                "(MAX(occurred_at) < CAST(? AS TIMESTAMPTZ) OR "
                "(MAX(occurred_at) = CAST(? AS TIMESTAMPTZ) "
                "AND operation_id < ?))"
            )
            params.extend([after[0], after[0], after[1]])
        having = "HAVING " + " AND ".join(having_clauses) if having_clauses else ""
        limit_sql = ""
        if limit is not None:
            limit_sql = "LIMIT ?"
            params.append(limit)
        rows = self._db.conn.execute(
            f"""
            SELECT operation_id,
                   MAX(occurred_at) AS occurred_at,
                   MAX(actor) AS actor,
                   COUNT(*) AS row_count,
                   BOOL_OR(is_undo) AS is_undo,
                   MAX(undoes_operation_id) AS undoes_operation_id,
                   list(DISTINCT action) AS actions,
                   list(DISTINCT target_table) AS tables
              FROM {AUDIT_LOG.full_name}
              {where}
             GROUP BY operation_id
             {having}
             ORDER BY MAX(occurred_at) DESC, operation_id DESC
             {limit_sql}
            """,  # WHERE built from literal clauses; values parameterized
            params,
        ).fetchall()
        liveness = self._build_undo_liveness()
        return [self._summarize(r, liveness) for r in rows]

    def history_count(
        self,
        *,
        domain: str | None = None,
        since: str | None = None,
        actor: str | None = None,
        include_undone: bool = False,
        snapshot: tuple[str, str] | None = None,
    ) -> int:
        """Count operations at or below an optional newest-first snapshot key."""
        clauses: list[str] = []
        params: list[object] = []
        if actor is not None:
            clauses.append("actor = ?")
            params.append(actor)
        if since is not None:
            clauses.append("occurred_at >= ?")
            params.append(since)
        if not include_undone:
            clauses.append("is_undo = FALSE")
        if domain is not None:
            clauses.append(
                f"operation_id IN (SELECT operation_id FROM {AUDIT_LOG.full_name} "  # AUDIT_LOG is a TableRef constant
                "WHERE action LIKE ?)"
            )
            params.append(f"{domain}.%")
        where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
        having = ""
        if snapshot is not None:
            having = (
                "HAVING MAX(occurred_at) < CAST(? AS TIMESTAMPTZ) OR "
                "(MAX(occurred_at) = CAST(? AS TIMESTAMPTZ) AND operation_id <= ?)"
            )
            params.extend([snapshot[0], snapshot[0], snapshot[1]])
        row = self._db.conn.execute(
            f"""
            SELECT COUNT(*)
            FROM (
                SELECT operation_id
                FROM {AUDIT_LOG.full_name}
                {where}
                GROUP BY operation_id
                {having}
            )
            """,  # fixed predicate fragments; values parameterized
            params,
        ).fetchone()
        return int(row[0]) if row is not None else 0

    def get(self, operation_id: str) -> OperationDetail:
        """Return full before/after for every row of one operation.

        Lets an agent pre-check what an undo would change before executing.
        Raises ``UNDO_OPERATION_NOT_FOUND`` for an unknown id.
        """
        events = self._audit.events_for_operation(operation_id)
        if not events:
            raise self._not_found_error(operation_id)
        u = self._undoability(operation_id)
        try:
            source_events = self._reversible_events(events)
            refusal = self._undo_refusal(operation_id, u, events, source_events)
        except UserError as error:
            source_events = []
            refusal = error
        return OperationDetail(
            operation_id=operation_id,
            events=events,
            can_undo=refusal is None,
            undo_blocked_by=u.blockers or None,
            unresolvable=u.unresolvable or None,
            reversible_source_event_count=len(source_events),
            source_tables=sorted({
                f"{event.target_schema}.{event.target_table}"
                for event in source_events
                if event.target_schema is not None and event.target_table is not None
            }),
            undo_refusal_code=refusal.code if refusal else None,
            undo_refusal_message=refusal.message if refusal else None,
            undo_recovery_actions=refusal.recovery_actions if refusal else None,
        )

    def _reversible_events(self, events: Iterable[AuditEvent]) -> list[AuditEvent]:
        """Compare decoded images while retaining the original audit evidence."""
        changed: list[AuditEvent] = []
        try:
            policy = read_audit_temporal_policy(self._db)
            for event in events:
                if event.target_id is None:
                    continue
                before = (
                    decode_audit_row(
                        event, event.before_value, policy, image_side="before"
                    )
                    if event.before_value is not None
                    else None
                )
                after = (
                    decode_audit_row(
                        event, event.after_value, policy, image_side="after"
                    )
                    if event.after_value is not None
                    else None
                )
                if before != after:
                    changed.append(event)
        except ValueError:
            raise UserError(
                "Cannot undo: historical timestamps lack unambiguous accepted "
                "UTC upgrade provenance. Inspect the operation and its upgrade evidence.",
                code=error_codes.RECOVERY_NO_PATH,
            ) from None
        return changed

    def _undo_refusal(
        self,
        operation_id: str,
        undoability: _Undoability,
        events: list[AuditEvent],
        source_events: list[AuditEvent],
    ) -> UserError | None:
        """Build the exact pre-write refusal shared by preview and execution."""
        if undoability.undone_by is not None:
            return UserError(
                f"Operation {operation_id!r} was already undone by "
                f"{undoability.undone_by!r}.",
                code=error_codes.UNDO_ALREADY_UNDONE,
                recovery_actions=self._available_undo_actions(
                    [undoability.undone_by], confidence="suggested"
                )
                or None,
            )
        if undoability.unresolvable:
            return UserError(
                f"Operation {operation_id!r} touched "
                f"{', '.join(undoability.unresolvable)}, outside the undoable "
                "app.* surface — not reversible via undo.",
                code=error_codes.RECOVERY_NO_PATH,
                recovery_actions=self._available_undo_actions(undoability.blockers)
                or None,
            )
        if undoability.unsupported_actions:
            return UserError(
                f"Operation {operation_id!r} has actions without an available "
                "undo path: "
                f"{', '.join(undoability.unsupported_actions)}.",
                code=error_codes.RECOVERY_NO_PATH,
            )
        if undoability.blockers:
            return UserError(
                f"Operation {operation_id!r} cannot be undone: later operations "
                "modified the same rows. Undo those first.",
                code=error_codes.UNDO_CASCADE_BLOCKED,
                recovery_actions=self._available_undo_actions(undoability.blockers)
                or None,
            )
        if not source_events:
            if any(event.target_id is not None for event in events):
                return UserError(
                    f"Operation {operation_id!r} has no net effect to reverse "
                    "(all captured rows show before == after).",
                    code=error_codes.RECOVERY_NO_PATH,
                )
            return UserError(
                f"Operation {operation_id!r} has no reversible row mutations "
                "(only marker events) — nothing to undo.",
                code=error_codes.RECOVERY_NO_PATH,
            )
        return None

    @staticmethod
    def _record_refusal_metric(refusal: UserError) -> None:
        """Record exactly one execution outcome for a shared pre-write refusal."""
        outcomes = {
            error_codes.UNDO_ALREADY_UNDONE: "already_undone",
            error_codes.RECOVERY_NO_PATH: "no_path",
            error_codes.UNDO_CASCADE_BLOCKED: "cascade_blocked",
        }
        audit_undo_total.labels(outcome=outcomes[refusal.code]).inc()

    def _summarize(
        self, row: tuple[object, ...], liveness: _UndoLiveness
    ) -> OperationSummary:
        (
            op_raw,
            occurred_at,
            actor,
            row_count,
            is_undo,
            undoes_op,
            actions_raw,
            tables_raw,
        ) = row
        operation_id = str(op_raw)
        u = self._undoability(operation_id, liveness)
        if u.can_undo:
            recovery = [_undo_action(operation_id)]
        elif u.unsupported_actions:
            recovery = []
        elif u.blockers:
            recovery = self._available_undo_actions(u.blockers)
        elif u.undone_by is not None:
            recovery = self._available_undo_actions(
                [u.undone_by], confidence="suggested"
            )
        else:
            recovery = []
        actions = cast("list[str] | None", actions_raw) or []
        tables = cast("list[str | None] | None", tables_raw) or []
        return OperationSummary(
            operation_id=operation_id,
            occurred_at=format_utc(cast(datetime, occurred_at)),
            actor=str(actor),
            actions=sorted(actions),
            tables=sorted(t for t in tables if t is not None),
            row_count=int(cast("int", row_count)) if row_count is not None else 0,
            is_undo=bool(is_undo),
            undoes_operation_id=None if undoes_op is None else str(undoes_op),
            can_undo=u.can_undo,
            undo_blocked_by=u.blockers or None,
            recovery_actions=recovery,
        )

    @staticmethod
    def _not_found_error(operation_id: str) -> UserError:
        """The shared ``UNDO_OPERATION_NOT_FOUND`` error (undo and get)."""
        return UserError(
            f"No operation found with id {operation_id!r}.",
            code=error_codes.UNDO_OPERATION_NOT_FOUND,
            recovery_actions=[
                RecoveryAction(
                    tool="system_audit",
                    arguments={"view": "history"},
                    rationale="List recent operations to find a valid id.",
                    confidence="certain",
                    idempotent=True,
                )
            ],
        )

    def _undoability(
        self, operation_id: str, liveness: _UndoLiveness | None = None
    ) -> _Undoability:
        """Compute the undo-gating conditions once, for a single operation.

        Shared by ``undo`` (which branches on the individual fields to raise its
        specialized errors), ``get``, and ``history``'s per-operation summary — so
        "what makes an operation undoable" lives in exactly one place. ``history``
        passes a prebuilt ``liveness`` so the undo-edge set loads once per call
        rather than once per operation.
        """
        if liveness is None:
            liveness = self._build_undo_liveness()
        undone_by = liveness.live_undo_of(operation_id)
        blockers = self._cascade_blockers(operation_id, liveness)
        original_events = self._audit.events_for_operation(operation_id)
        if any(event.action == "investment_match.accept" for event in original_events):
            domain_targets = {
                (event.target_schema, event.target_table, event.target_id)
                for event in original_events
                if event.target_id is not None
            }
            blockers = [
                blocker
                for blocker in blockers
                if any(
                    (event.target_schema, event.target_table, event.target_id)
                    in domain_targets
                    and event.action != "investment_match.stale"
                    and event.target_table
                    not in {
                        "investment_event_members",
                        "investment_match_field_resolutions",
                    }
                    for event in self._audit.events_for_operation(blocker)
                )
            ]
        targets = self._row_targets(operation_id)
        unresolvable = sorted(
            f"{schema}.{table}"
            for schema, table in targets
            if not is_registered(schema, table)
        )
        unsupported_actions: list[str] = []
        if (
            INVESTMENT_MATCH_DECISIONS.schema,
            INVESTMENT_MATCH_DECISIONS.name,
        ) in targets:
            from moneybin.services.investment_matching_service import (
                supports_investment_operation_undo,
            )

            rows = self._db.conn.execute(
                f"SELECT DISTINCT action FROM {AUDIT_LOG.full_name} "
                "WHERE operation_id = ? AND target_schema = ? AND target_table = ? "
                "AND target_id IS NOT NULL "
                "AND before_value IS DISTINCT FROM after_value",
                [
                    operation_id,
                    INVESTMENT_MATCH_DECISIONS.schema,
                    INVESTMENT_MATCH_DECISIONS.name,
                ],
            ).fetchall()
            actions = [str(row[0]) for row in rows]
            dependency_operation = bool(
                set(targets)
                & {
                    (table.schema, table.name)
                    for table in (ACCOUNT_SETTINGS, ACCOUNT_LINKS, SECURITY_LINKS)
                }
            )
            lifecycle_only = dependency_operation and set(actions) <= {
                "investment_match.stale"
            }
            if (
                actions
                and not supports_investment_operation_undo(actions)
                and not lifecycle_only
            ):
                unsupported_actions = sorted(actions)
        if (AI_CONSENT_GRANTS.schema, AI_CONSENT_GRANTS.name) in targets:
            # Mirrors ConsentRepo._require_admissible: undo never re-grants an app.
            restores = self._db.conn.execute(
                f"SELECT DISTINCT action FROM {AUDIT_LOG.full_name} "  # TableRef constant
                "WHERE operation_id = ? AND target_schema = ? AND target_table = ? "
                "AND json_extract_string(before_value, '$.recipient_kind') = 'ai_host' "
                "AND json_extract_string(before_value, '$.revoked_at') IS NULL",
                [operation_id, AI_CONSENT_GRANTS.schema, AI_CONSENT_GRANTS.name],
            ).fetchall()
            unsupported_actions += sorted(str(row[0]) for row in restores)
        # An operation with nothing to reverse — only marker rows (target_id NULL,
        # e.g. a tag.rename matching zero rows) or only no-ops (before == after,
        # e.g. legacy idempotent tag re-adds) — is refused by undo(), so can_undo
        # must be False here too or get()/history() would disagree.
        has_reversible_row = self._has_reversible_row(operation_id)
        return _Undoability(
            can_undo=(
                undone_by is None
                and not blockers
                and not unresolvable
                and not unsupported_actions
                and has_reversible_row
            ),
            blockers=blockers,
            undone_by=undone_by,
            unresolvable=unresolvable,
            unsupported_actions=unsupported_actions,
        )

    def _available_undo_actions(
        self,
        operation_ids: Iterable[str],
        *,
        confidence: Literal["certain", "suggested"] = "certain",
    ) -> list[RecoveryAction]:
        """Offer only directly available inverses without following recovery chains."""
        liveness = self._build_undo_liveness()
        return [
            _undo_action(operation_id, confidence=confidence)
            for operation_id in operation_ids
            if self._undoability(operation_id, liveness).can_undo
        ]

    def _has_reversible_row(self, operation_id: str) -> bool:
        """Require a proven semantic change before advertising undoability."""
        try:
            return bool(
                self._reversible_events(self._audit.events_for_operation(operation_id))
            )
        except UserError:
            return False

    def undone_operation_ids(self, operation_ids: Iterable[str]) -> frozenset[str]:
        """Which of ``operation_ids`` are *currently* reversed (net liveness).

        One scan of the undo edges answers the whole batch, so a caller holding
        many candidates pays one query rather than one each. Public because
        "was this operation undone" is a question outside this service too —
        the stranded-curation heal asks it of each alias re-key — and the
        answer must come from the same definition ``can_undo`` uses, not a
        parallel one.
        """
        liveness = self._build_undo_liveness()
        return frozenset(op for op in operation_ids if liveness.is_undone(op))

    def cascade_blockers(self, operation_id: str) -> list[str]:
        """Live operations that touched ``operation_id``'s rows afterward.

        Public for the same reason as :meth:`undone_operation_ids`: "would a
        normal undo of this operation be blocked" is a question outside this
        service too. The re-key repoint an alias forward carries is never run
        through :meth:`undo` — the alias row itself refuses to undo — so
        ``restore_forwarded_curation`` replays its rows by hand and must apply
        this exact check first, or a later edit on the survivor is silently
        overwritten by the stale pre-merge image.
        """
        return self._cascade_blockers(operation_id, self._build_undo_liveness())

    def _build_undo_liveness(self) -> _UndoLiveness:
        """Load every undo edge once and index it for net-liveness queries.

        One small scan of the undo rows (those carrying ``undoes_operation_id``)
        backs both "is this op currently undone?" and "is this candidate blocker
        still live?" — see :class:`_UndoLiveness`.
        """
        rows = self._db.conn.execute(
            f"SELECT DISTINCT operation_id, undoes_operation_id FROM {AUDIT_LOG.full_name} "  # AUDIT_LOG is a TableRef constant
            "WHERE undoes_operation_id IS NOT NULL"
        ).fetchall()
        children: dict[str, list[str]] = {}
        for undo_op, undone_op in rows:
            children.setdefault(str(undone_op), []).append(str(undo_op))
        return _UndoLiveness(children)

    def _row_targets(self, operation_id: str) -> list[tuple[str, str]]:
        """Distinct ``(target_schema, target_table)`` of this op's row mutations.

        Only rows with a non-null ``target_id`` — marker rows carry no row
        mutation. One query backs both the unresolvable-table check and the
        marker-only check (empty result), instead of loading and JSON-decoding
        every row's full before/after payload.
        """
        rows = self._db.conn.execute(
            f"SELECT DISTINCT target_schema, target_table FROM {AUDIT_LOG.full_name} "  # AUDIT_LOG is a TableRef constant
            "WHERE operation_id = ? AND target_id IS NOT NULL",
            [operation_id],
        ).fetchall()
        return [(str(schema or ""), str(table or "")) for schema, table in rows]

    def _cascade_blockers(
        self, operation_id: str, liveness: _UndoLiveness
    ) -> list[str]:
        """Operation ids that modified this op's rows *after* it, newest first.

        A later operation blocks only if it is a still-live *forward* mutation:
        undo rows (``is_undo=TRUE``) restore prior state rather than introduce a
        conflicting change, and a forward op whose effect is *currently* undone no
        longer conflicts. Excluding both is what makes the documented walk — "undo
        the blocker, then the original undoes cleanly" — actually work.

        "Currently undone" is net liveness, not "was ever undone": after a
        blocker is round-tripped (undo then undo-the-undo) its effect is live
        again and it must block once more, so the live check is delegated to
        :meth:`_UndoLiveness.is_undone` rather than a "ever appears in
        ``undoes_operation_id``" subquery.

        Ordered by ``rowid`` (monotonic, append-only audit log) rather than
        ``occurred_at`` so sub-second sequential operations order deterministically.
        """
        rows = self._db.conn.execute(
            f"""
            WITH audit_targets AS (
                SELECT target_schema, target_table, target_id, rowid,
                       operation_id, is_undo
                FROM {AUDIT_LOG.full_name}
                UNION ALL
                SELECT 'identity', 'manual_investment_security',
                       CASE WHEN target_table = 'manual_investment_transactions'
                            THEN target_id
                            ELSE COALESCE(json_extract_string(after_value, '$.ref_value'),
                                          json_extract_string(before_value, '$.ref_value'))
                       END,
                       rowid, operation_id, is_undo
                FROM {AUDIT_LOG.full_name}
                WHERE (target_schema = 'raw' AND target_table = 'manual_investment_transactions')
                   OR (target_schema = 'app' AND target_table = 'security_links'
                       AND COALESCE(json_extract_string(after_value, '$.ref_kind'),
                                    json_extract_string(before_value, '$.ref_kind')) = 'manual_investment_transaction_id'
                       AND COALESCE(json_extract_string(after_value, '$.source_type'),
                                    json_extract_string(before_value, '$.source_type')) = 'manual')
            ), op_rows AS (
                SELECT target_schema, target_table, target_id, rowid
                  FROM audit_targets
                 WHERE operation_id = ?
            ),
            boundary AS (SELECT MAX(rowid) AS r FROM op_rows)
            SELECT a.operation_id, MAX(a.rowid) AS latest
              FROM audit_targets a
              JOIN (
                  SELECT DISTINCT target_schema, target_table, target_id
                    FROM op_rows WHERE target_id IS NOT NULL
              ) t
                ON a.target_schema = t.target_schema
               AND a.target_table = t.target_table
               AND a.target_id = t.target_id
             WHERE a.operation_id <> ?
               AND a.rowid > (SELECT r FROM boundary)
               AND a.is_undo = FALSE
             GROUP BY a.operation_id
             ORDER BY latest DESC
            """,  # AUDIT_LOG is a TableRef constant, values parameterized
            [operation_id, operation_id],
        ).fetchall()
        return [str(r[0]) for r in rows if not liveness.is_undone(str(r[0]))]
