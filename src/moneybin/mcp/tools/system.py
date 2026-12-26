"""system_* tools — data status meta-view."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from typing import Annotated, Any, Literal, NamedTuple, cast

from fastmcp import FastMCP
from pydantic import Field

from moneybin import error_codes
from moneybin.adapters import system_status_adapters as status_adapters
from moneybin.errors import (
    UserError,
    classify_user_error,
    exception_origin,
)
from moneybin.mcp._registration import register
from moneybin.mcp.decorator import mcp_tool
from moneybin.privacy.classification import classify
from moneybin.privacy.payloads.categorize import (
    AutoStatsPayload,
    CategorizeStatsWithAutoPayload,
)
from moneybin.privacy.payloads.system import (
    AuditDetail,
    AuditEvents,
    AuditHistory,
    CategorizationStatus,
    DoctorStatus,
    ExportsStatus,
    InvariantResultPayload,
    OverviewStatus,
    RecoveryActionPayload,
    SectionUnavailable,
    SystemAuditCoarsePayload,
    SystemAuditHistoryEntryPayload,
    SystemAuditUndoPayload,
    SystemDoctorPayload,
    SystemStatusCoarsePayload,
    SystemStatusGsheetRow,
    audit_event_payload,
)
from moneybin.privacy.sensitivity import Sensitivity
from moneybin.protocol.envelope import ResponseEnvelope, build_envelope
from moneybin.protocol.pagination import (
    KeysetPosition,
    SortDirection,
    canonical_iso_timestamp,
    encode_keyset_cursor,
    read_cursor,
    reject_inverted_keyset,
    validate_keyset_shape,
)

logger = logging.getLogger(__name__)

# Display order of both audit views: `ORDER BY occurred_at DESC, <id> DESC`.
_AUDIT_KEY_DIRECTIONS: tuple[SortDirection, ...] = ("desc", "desc")


def _gsheet_action_hints(needs_attention: list[SystemStatusGsheetRow]) -> list[str]:
    """Generate per-row action hints for connections that need attention.

    drift_detected → gsheet_connect hint (MCP-invokable). auth_expired →
    CLI re-auth message (the OAuth flow opens a browser, no MCP equivalent).
    Other non-healthy statuses (unreachable, rate_limited) get a generic
    gsheet_status hint pointing at the diagnostic tool.
    """
    hints: list[str] = []
    for row in needs_attention:
        status = row.status
        cid = row.connection_id
        if status == "drift_detected":
            hints.append(
                f"Run gsheet_connect(connection_id='{cid}') to re-detect "
                "the sheet structure and re-pin the column mapping."
            )
        elif status == "auth_expired":
            hints.append(
                "Re-authenticate with gsheet_connect(force_reauth=True), or run "
                "`moneybin gsheet auth` (CLI). Both drive the same "
                "in-process OAuth flow."
            )
        else:
            hints.append(
                f"Run gsheet(view='status', connection_id='{cid}') to inspect the "
                f"failure detail (status={status})."
            )
    return hints


class _StatusSection(NamedTuple):
    """One section's payload, with its hints and why it is incomplete, if it is."""

    view: OverviewStatus | DoctorStatus | CategorizationStatus | ExportsStatus
    actions: list[str]
    degraded_reason: str | None = None


def _overview_section() -> _StatusSection:
    """Load the data inventory, review counts, freshness and build identity."""
    from moneybin.config import get_settings
    from moneybin.database import DatabaseLockError, get_database
    from moneybin.services.system_service import SystemService, database_connections

    # Collect the file-lock / lsof connection view BEFORE opening the DB: it
    # reads the lock file and lsof (no DB connection needed) and must stay
    # reachable when a writer holds the lock — the DatabaseLockError recovery
    # action points here precisely to identify that holder. Opening the DB
    # first would let a read-only open retry-then-fail under contention, so the
    # diagnostic would time out exactly when it is needed.
    db_path = get_settings().database.path
    db_connections = status_adapters.database_connections_info(
        database_connections(db_path)
    )

    try:
        # Short max_wait: this is the DatabaseLockError recovery tool, so under
        # contention it must degrade fast rather than burn a third of the 30 s
        # MCP dispatch budget retrying the read. The diagnostic does not need the
        # read to succeed — db_connections is captured before the open and
        # recomputed in the except branch below.
        with get_database(read_only=True, max_wait=2.0) as db:
            service = SystemService(db)
            status = service.status()
            gsheet = status_adapters.gsheet_info(service.gsheet_connections())
    except DatabaseLockError:
        # Re-snapshot before degrading: a writer can acquire the lock between the
        # preflight snapshot above and this read failing, so the preflight view
        # may predate the writer and report no holder. Recomputing here names the
        # writer that actually caused the lock — exactly what the
        # DatabaseLockError recovery action sends the agent to system_status for.
        # Only database_connections is real in this payload; the inventory is
        # zero-filled and flagged degraded so the agent trusts nothing else.
        return _StatusSection(
            view=OverviewStatus(
                overview=status_adapters.locked_overview_payload(
                    status_adapters.database_connections_info(
                        database_connections(db_path)
                    )
                )
            ),
            degraded_reason=(
                "A writer holds the database lock; the data inventory is "
                "unavailable until it releases. See database_connections for "
                "the holder."
            ),
            actions=[
                "Inspect database_connections for the writer holding the lock, "
                "then wait and retry or surface the contention to the user",
            ],
        )

    actions = [
        "Use reviews for per-queue review counts",
        "Use reports(report_id='core:spending_trend') for a spending trend snapshot",
    ]
    if status.schema_drift:
        actions.append(
            "Run refresh_run to rebuild stale models — "
            f"{len(status.schema_drift)} core table(s) drifted"
        )

    if status.transforms_pending:
        # Name the cause that actually fired. "raw imports are newer" is wrong
        # when a model was never built, and the payload already knows which.
        cause = (
            f"{len(status.transforms_missing_models)} registered model(s) are not built"
            if status.transforms_missing_models
            else "raw imports are newer than the last refresh"
        )
        actions.append(f"Run refresh_run to refresh derived tables ({cause})")

    actions.extend(_gsheet_action_hints(gsheet.needs_attention))
    actions.extend(status.withheld.agent_hints)

    return _StatusSection(
        view=OverviewStatus(
            overview=status_adapters.overview_payload(status, gsheet, db_connections)
        ),
        actions=actions,
    )


def _doctor_section(full: bool) -> _StatusSection:
    """Run the integrity checks; ``full`` scans every protected row, not a sample."""
    from moneybin.database import get_database
    from moneybin.services.doctor_service import DoctorService

    with get_database(read_only=True) as db:
        report = DoctorService(db).run_all(verbose=False, full=full)

    actions: list[str] = []
    if report.failing > 0:
        actions.append(
            "Run moneybin system doctor --verbose for affected transaction IDs"
        )

    return _StatusSection(
        view=DoctorStatus(
            doctor=SystemDoctorPayload(
                passing=report.passing,
                failing=report.failing,
                warning=report.warning,
                skipped=report.skipped,
                transaction_count=report.transaction_count,
                invariants=[
                    InvariantResultPayload(
                        name=r.name,
                        status=r.status,
                        detail=r.detail,
                        affected_ids=r.affected_ids,
                        account_ids=r.account_ids,
                        recovery_actions=[
                            RecoveryActionPayload(
                                tool=a.tool,
                                arguments=a.arguments,
                                rationale=a.rationale,
                                confidence=a.confidence,
                                idempotent=a.idempotent,
                            )
                            for a in (r.recovery_actions or [])
                        ],
                    )
                    for r in report.invariants
                ],
            )
        ),
        actions=actions,
    )


@mcp_tool(read_only=False, timeout_seconds=180.0)
def system_audit_undo(operation_id: str) -> ResponseEnvelope[SystemAuditUndoPayload]:
    """Reverse every app.* mutation in one operation as a unit, keyed on operation_id.

    The undo *consumer* for any audited annotation/correction (notes, tags,
    splits, categories, budgets, rules, merchants, match decisions). Synthesizes
    each row's inverse from its audit before/after image and writes new audit
    rows under a fresh ``undo_operation_id``. Redo is offered only when that
    operation supports it; investment rejection undo cannot currently be redone.

    Block-don't-cascade: if a *later* operation modified the same rows, this
    refuses with ``undo_cascade_blocked`` and lists the blocker operation ids in
    ``recovery_actions`` (newest first) — undo those first, then retry. Other
    refusals: ``undo_operation_not_found``, ``undo_already_undone``,
    ``recovery_no_path`` (the operation touched a table outside the undoable
    app.* surface, e.g. a manual import — re-import to recover instead), and
    ``undo_value_inadmissible`` (restoring the captured row would write back a
    value the write path no longer admits, e.g. a pre-existing blank category —
    not retryable; recreate the entity with a valid value instead).

    Writes app.audit_log plus the reversed app.* rows. When supported, the
    returned action reverts this undo using its undo_operation_id.
    """
    from moneybin.database import get_database
    from moneybin.orchestration.account_mutations import undo_operation
    from moneybin.services.undo_service import UndoService

    with get_database(read_only=False) as db:
        result = undo_operation(db, operation_id, actor="mcp")
        can_redo = UndoService(db).get(result.undo_operation_id).can_undo
    return build_envelope(
        data=SystemAuditUndoPayload(
            undo_operation_id=result.undo_operation_id,
            undone_operation_id=result.undone_operation_id,
            reversed_row_count=result.reversed_row_count,
            tables=result.tables,
        ),
        actions=[
            "Undo this undo with "
            f"system_audit_undo(operation_id='{result.undo_operation_id}')",
        ]
        if can_redo
        else [],
    )


def _audit_history(
    *,
    limit: int,
    snapshot: tuple[str, str] | None,
    after: tuple[str, str] | None,
) -> list[SystemAuditHistoryEntryPayload]:
    """List audited operations, newest first, with whether each can be undone."""
    from moneybin.database import get_database
    from moneybin.services.undo_service import UndoService

    with get_database(read_only=True) as db:
        operations = UndoService(db).history(
            limit=limit,
            snapshot=snapshot,
            after=after,
        )
    return [
        SystemAuditHistoryEntryPayload(
            operation_id=o.operation_id,
            occurred_at=o.occurred_at,
            actor=o.actor,
            actions=o.actions,
            tables=o.tables,
            row_count=o.row_count,
            is_undo=o.is_undo,
            undoes_operation_id=o.undoes_operation_id,
            can_undo=o.can_undo,
            undo_blocked_by=o.undo_blocked_by,
            recovery_actions=[
                RecoveryActionPayload(
                    tool=ra.tool,
                    arguments=ra.arguments,
                    rationale=ra.rationale,
                    confidence=ra.confidence,
                    idempotent=ra.idempotent,
                )
                for ra in o.recovery_actions
            ],
        )
        for o in operations
    ]


def _audit_operation(operation_id: str) -> tuple[AuditDetail, list[str]]:
    """Read one operation's full before/after, and how it can be undone."""
    from moneybin.database import get_database
    from moneybin.services.undo_service import UndoService

    with get_database(read_only=True) as db:
        detail = UndoService(db).get(operation_id)
    if detail.can_undo:
        hint = f"Reverse with system_audit_undo(operation_id='{operation_id}')"
    elif detail.undo_blocked_by:
        hint = (
            f"Blocked by later operations — undo those first: {detail.undo_blocked_by}"
        )
    elif detail.unresolvable:
        hint = (
            "Cannot be undone — this operation touched data outside the undoable "
            "app.* surface (e.g. a raw import); re-apply manually."
        )
    else:
        hint = detail.undo_refusal_message or (
            "Cannot be undone as-is — it was already reversed or changed no "
            "reversible rows."
        )
    return AuditDetail(
        operation_id=operation_id,
        audit_id=None,
        events=[audit_event_payload(e) for e in detail.events],
        can_undo=detail.can_undo,
        undo_blocked_by=detail.undo_blocked_by,
    ), [hint]


def _unavailable_section(section: str, exc: Exception) -> SectionUnavailable:
    """Mark one status section unavailable instead of failing the whole call."""
    classified = classify_user_error(exc)
    if classified is not None:
        # Carry the hint too: classify_user_error already built the remedy
        # (a locked database says to close the other connection), and dropping
        # it leaves the agent a code with no way forward.
        return SectionUnavailable(
            section=cast(Any, section),
            code=classified.code,
            reason=classified.message,
            hint=classified.hint,
        )
    # Frame chain only — an exception message can embed SQL fragments and
    # financial data, and the log is not exempt from that (see exception_origin).
    logger.error(
        f"system_status section {section} raised {type(exc).__name__} "
        f"at {exception_origin(exc)}"
    )
    return SectionUnavailable(
        section=cast(Any, section),
        code=error_codes.INFRA_UNCLASSIFIED_ERROR,
        reason=f"Section failed with an unhandled {type(exc).__name__}",
    )


def _categorization_section(include_auto: bool) -> _StatusSection:
    """Load coverage of the transactions that need a category.

    ``plaid_unmapped`` counts the whole ledger, so it can exceed the total.
    """
    from moneybin.database import get_database
    from moneybin.services.auto_rule_service import AutoRuleService
    from moneybin.services.categorization import CategorizationService

    actions = ["Use reviews(kind='categorization') for uncategorized transactions"]
    with get_database(read_only=True) as db:
        overall = CategorizationService(db).queries.stats().to_payload()
        if not include_auto:
            return _StatusSection(CategorizationStatus(statistics=overall), actions)
        auto = AutoRuleService(db).stats()
    return _StatusSection(
        view=CategorizationStatus(
            statistics=CategorizeStatsWithAutoPayload(
                overall=overall,
                auto=AutoStatsPayload(
                    active_auto_rules=auto.active_auto_rules,
                    pending_proposals=auto.pending_proposals,
                    transactions_categorized=auto.transactions_categorized,
                ),
            )
        ),
        actions=[
            *actions,
            "Use transactions_categorize_rules(view='history') to inspect "
            "persisted rule state changes",
        ],
    )


def _export_section() -> _StatusSection:
    """Load export destinations and whether each is ready."""
    from moneybin.database import get_database
    from moneybin.exports.service import ExportService

    with get_database(read_only=True) as db:
        readiness = ExportService(db).status()
    return _StatusSection(
        view=status_adapters.exports_status(readiness),
        actions=[
            "Deliver a bundle or report with export_run.",
            "Configure a named destination with exports_set.",
        ],
    )


_AUDIT_CURSOR_INVALID = "invalid audit cursor; restart pagination without a cursor"


def _audit_position(
    cursor: str | None,
    view: Literal["events", "history"],
) -> KeysetPosition | None:
    """Decode an audit keyset cursor and reject malformed or cross-view reuse."""
    return read_cursor(
        cursor,
        namespace="system_audit",
        scope={"view": view, "temporal_contract": 2},
        invalid=UserError(_AUDIT_CURSOR_INVALID, code=error_codes.INFRA_INVALID_INPUT),
    )


def _audit_bounds(
    position: KeysetPosition | None,
) -> tuple[tuple[str, str] | None, tuple[str, str] | None]:
    """Validate and narrow decoded audit keys to timestamp/id string pairs."""
    if position is None:
        return None, None
    try:
        validate_keyset_shape(position, key_types=(str, str))
        snapshot = _canonical_audit_key(position.snapshot)
        after = _canonical_audit_key(position.after)
        reject_inverted_keyset(
            KeysetPosition(snapshot=snapshot, after=after, total=position.total),
            _AUDIT_KEY_DIRECTIONS,
        )
    except ValueError as exc:
        raise UserError(
            _AUDIT_CURSOR_INVALID, code=error_codes.INFRA_INVALID_INPUT
        ) from exc
    return (
        snapshot,
        after,
    )


def _canonical_audit_key(key: tuple[object, ...]) -> tuple[str, str]:
    """Return one audit key in canonical UTC before comparing its text."""
    occurred_at, row_id = cast(tuple[str, str], key)
    if not row_id:
        raise ValueError("audit cursor carries an empty id")
    return canonical_iso_timestamp(occurred_at), row_id


def _audit_list_actions(
    view: Literal["events", "history"],
    *,
    limit: int,
    next_cursor: str | None,
) -> list[str]:
    """Return hints that remain valid on the consolidated public surface."""
    actions = [
        "Inspect an operation with system_audit(view='detail', operation_id=...)"
    ]
    if view == "history":
        actions.append("Reverse an operation with system_audit_undo(operation_id=...)")
    if next_cursor is not None:
        actions.append(
            f"Continue with system_audit(view='{view}', limit={limit}, "
            f"cursor='{next_cursor}')"
        )
    return actions


@mcp_tool(
    dynamic_classification=True,
    maximum_sensitivity=Sensitivity.CRITICAL,
    read_only=False,
)
async def system_status(
    sections: list[Literal["overview", "doctor", "categorization", "exports"]]
    | None = None,
    detail: Literal["summary", "full"] = "summary",
) -> ResponseEnvelope[SystemStatusCoarsePayload]:
    """Return selected system overview, integrity, and categorization sections."""
    requested = (
        ["overview", "doctor", "categorization", "exports"]
        if sections is None
        else sections
    )
    if not requested:
        raise ValueError("At least one system status section is required.")
    if len(set(requested)) != len(requested):
        raise ValueError("System status sections must not contain duplicates.")

    full = detail == "full"
    loaders: dict[str, Callable[[], _StatusSection]] = {
        "overview": _overview_section,
        "doctor": lambda: _doctor_section(full),
        "categorization": lambda: _categorization_section(full),
        "exports": _export_section,
    }
    selected: list[
        OverviewStatus
        | DoctorStatus
        | CategorizationStatus
        | ExportsStatus
        | SectionUnavailable
    ] = []
    actions: list[str] = []
    degraded_reasons: list[str] = []
    for section in requested:
        if section not in loaders:
            raise ValueError("Unknown system status section.")
        # One failing section must not destroy the others: every section is
        # produced independently and an unavailable marker takes its place.
        try:
            loaded = await asyncio.to_thread(loaders[section])
        except Exception as exc:  # degrade this section, keep the rest
            unavailable = _unavailable_section(section, exc)
            selected.append(unavailable)
            degraded_reasons.append(f"{section}: {unavailable.reason}")
            continue
        selected.append(loaded.view)
        actions.extend(loaded.actions)
        if loaded.degraded_reason is not None:
            degraded_reasons.append(loaded.degraded_reason)

    payload = SystemStatusCoarsePayload(sections=selected)
    # The payload's type spans every section; declare only the requested ones.
    classification = classify(*(type(section) for section in selected))
    return build_envelope(
        data=payload,
        sensitivity=classification.sensitivity,
        classes_returned=classification.classes_returned,
        total_count=len(selected),
        returned_count=len(selected),
        actions=list(dict.fromkeys(actions)),
        degraded=bool(degraded_reasons),
        degraded_reason=" ".join(dict.fromkeys(degraded_reasons)) or None,
    )


@mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.HIGH)
async def system_audit(
    view: Literal["events", "history", "detail"] = "events",
    operation_id: str | None = None,
    audit_id: str | None = None,
    limit: Annotated[int, Field(strict=True, ge=1)] = 50,
    cursor: str | None = None,
) -> ResponseEnvelope[SystemAuditCoarsePayload]:
    """List audit events or operations, or inspect one operation/event chain."""
    if view == "detail":
        if (operation_id is None) == (audit_id is None):
            raise UserError(
                "Audit detail requires exactly one of operation_id or audit_id.",
                code=error_codes.AUDIT_IDENTIFIER_REQUIRED,
            )
        if cursor is not None:
            raise UserError(
                "Audit detail does not accept a cursor.",
                code=error_codes.AUDIT_CURSOR_NOT_ALLOWED,
            )
    elif operation_id is not None or audit_id is not None:
        raise UserError(
            "operation_id and audit_id are only valid for audit detail.",
            code=error_codes.AUDIT_IDENTIFIER_NOT_ALLOWED,
        )

    if view == "events":
        from moneybin.database import get_database
        from moneybin.services.audit_service import AuditService

        position = _audit_position(cursor, "events")
        snapshot, after = _audit_bounds(position)
        with get_database(read_only=True) as db:
            service = AuditService(db)
            events = service.list_events(
                limit=limit + 1,
                snapshot=snapshot,
                after=after,
            )
            page = [audit_event_payload(event) for event in events[:limit]]
            has_more = len(events) > limit
            snapshot_key = (
                snapshot
                if snapshot is not None
                else ((str(page[0].occurred_at), page[0].audit_id) if page else None)
            )
            total_count = (
                position.total
                if position is not None
                else service.count_events(snapshot=snapshot_key)
            )
        if has_more and page and snapshot_key is not None:
            next_cursor = encode_keyset_cursor(
                namespace="system_audit",
                scope={"view": "events", "temporal_contract": 2},
                snapshot=snapshot_key,
                after=(str(page[-1].occurred_at), page[-1].audit_id),
                total=total_count,
            )
        else:
            next_cursor = None
        payload = AuditEvents(events=page)
        return build_envelope(
            data=payload,
            total_count=total_count,
            returned_count=len(page),
            next_cursor=next_cursor,
            actions=_audit_list_actions(
                "events",
                limit=limit,
                next_cursor=next_cursor,
            ),
        )

    if view == "history":
        position = _audit_position(cursor, "history")
        snapshot, after = _audit_bounds(position)
        rows = await asyncio.to_thread(
            _audit_history, limit=limit + 1, snapshot=snapshot, after=after
        )
        page = rows[:limit]
        has_more = len(rows) > limit
        snapshot_key = (
            snapshot
            if snapshot is not None
            else ((str(page[0].occurred_at), page[0].operation_id) if page else None)
        )
        if position is not None:
            total_count = position.total
        else:
            from moneybin.database import get_database
            from moneybin.services.undo_service import UndoService

            with get_database(read_only=True) as db:
                total_count = UndoService(db).history_count(snapshot=snapshot_key)
        if has_more and page and snapshot_key is not None:
            next_cursor = encode_keyset_cursor(
                namespace="system_audit",
                scope={"view": "history", "temporal_contract": 2},
                snapshot=snapshot_key,
                after=(str(page[-1].occurred_at), page[-1].operation_id),
                total=total_count,
            )
        else:
            next_cursor = None
        payload = AuditHistory(operations=page)
        return build_envelope(
            data=payload,
            total_count=total_count,
            returned_count=len(page),
            next_cursor=next_cursor,
            actions=_audit_list_actions(
                "history",
                limit=limit,
                next_cursor=next_cursor,
            ),
        )

    if operation_id is not None:
        payload, actions = await asyncio.to_thread(_audit_operation, operation_id)
        return build_envelope(
            data=payload,
            total_count=len(payload.events),
            returned_count=len(payload.events),
            actions=actions,
        )

    from moneybin.database import get_database
    from moneybin.services.audit_service import AuditService

    audit_id_value = cast(str, audit_id)
    with get_database(read_only=True) as db:
        events = AuditService(db).chain_for(audit_id_value)
    if not events:
        raise UserError(
            "No audit event found for the supplied audit_id.",
            code=error_codes.AUDIT_IDENTIFIER_NOT_FOUND,
        )
    payload = AuditDetail(
        operation_id=None,
        audit_id=audit_id_value,
        events=[audit_event_payload(event) for event in events],
        can_undo=None,
        undo_blocked_by=None,
    )
    return build_envelope(
        data=payload,
        total_count=len(payload.events),
        returned_count=len(payload.events),
        actions=[
            "Use the event operation_id with system_audit(view='detail', "
            "operation_id=...) to inspect undoability."
        ],
    )


def register_system_tools(mcp: FastMCP) -> None:
    """Register the standard system orientation and recovery boundaries."""
    register(
        mcp,
        system_status,
        "system_status",
        "Return selected operator status sections. Sections cover overview "
        "inventory, integrity doctor checks, categorization coverage, and export "
        "readiness. "
        "detail='full' deepens the "
        "doctor scan and includes auto-categorization health. "
        "overview.build names the version and commit this server is running; "
        "cite it before concluding that live behavior contradicts the code, "
        "because a long-lived process can predate the checkout.",
    )
    register(
        mcp,
        system_audit,
        "system_audit",
        "List recent audit events or operation history, or inspect one operation "
        "or parent audit event in detail. Detail requires exactly one identifier.",
    )
    register(
        mcp,
        system_audit_undo,
        "system_audit_undo",
        "Undo one complete audited operation by operation_id. The inverse "
        "mutation is itself audited; redo is offered only when supported. "
        "Dependency conflicts return the blocking operation IDs.",
    )
