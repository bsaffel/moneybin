"""Typed payload dataclasses for transform, system, and refresh surfaces.

Each field carries ``Annotated[T, DataClass.X]`` metadata so the Phase 6
middleware can derive sensitivity via ``derive_tier`` without inspecting
tool source code directly.

Export status includes user-supplied destination names and therefore derives
Tier.MEDIUM. It excludes exported financial rows, destination paths,
spreadsheet URLs, and workbook identifiers.

Tier derivation summary:
  Payloads made only from TXN_TYPE, AGGREGATE, TIMESTAMP_OBSERVABILITY, and
  RECORD_ID derive Tier.LOW. DESCRIPTION and USER_NOTE derive Tier.MEDIUM;
  payloads that include either class inherit that tier.

  - ``TransformStatusPayload``      → Tier.LOW (RECORD_ID + TXN_TYPE + TIMESTAMP_OBSERVABILITY)
  - ``TransformPlanPayload``        → Tier.LOW (model name lists = RECORD_ID, bool = TXN_TYPE)
  - ``TransformValidationError``    → Tier.MEDIUM (message = DESCRIPTION)
  - ``TransformValidatePayload``    → Tier.MEDIUM (via TransformValidationError)
  - ``TransformAuditRow``           → Tier.MEDIUM (detail = DESCRIPTION)
  - ``TransformAuditPayload``       → Tier.MEDIUM (via TransformAuditRow)
  - ``SystemStatusAccountsInfo``    → Tier.LOW (AGGREGATE only)
  - ``SystemStatusTransactionsInfo``→ Tier.LOW (AGGREGATE + TIMESTAMP_OBSERVABILITY only)
  - ``SchemaDriftTable``            → Tier.LOW (RECORD_ID + TXN_TYPE)
  - ``SystemStatusWriter``          → Tier.LOW (RECORD_ID + TXN_TYPE + TIMESTAMP_OBSERVABILITY)
  - ``SystemStatusReader``          → Tier.LOW (RECORD_ID + TXN_TYPE)
  - ``SystemStatusDatabaseConnectionsInfo`` → Tier.LOW (composition only)
  - ``SystemStatusBuildInfo``       → Tier.LOW (AGGREGATE + RECORD_ID)
  - ``SystemStatusPayload``         → Tier.LOW (no DESCRIPTION fields)
  - ``ExportsStatus``               → Tier.MEDIUM (destination name = USER_NOTE)
  - ``InvariantResultPayload``      → Tier.MEDIUM (detail = DESCRIPTION, affected_ids = RECORD_ID, account_ids = ACCOUNT_IDENTIFIER)
  - ``SystemDoctorPayload``         → Tier.MEDIUM (via InvariantResultPayload)
  - ``RefreshRunPayload``           → Tier.MEDIUM (error = DESCRIPTION)
  - ``SystemAuditEventPayload``     → Tier.HIGH (masked before_value, after_value = TXN_AMOUNT)
  - ``SystemAuditPayload``          → Tier.HIGH (via SystemAuditEventPayload)
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from moneybin.privacy.payloads.categorize import (
    CategorizeStatsPayload,
    CategorizeStatsWithAutoPayload,
)
from moneybin.privacy.taxonomy import DataClass
from moneybin.protocol.row_set import NO_ROW_SET, row_set

if TYPE_CHECKING:
    from moneybin.services.audit_service import AuditEvent

# ---------------------------------------------------------------------------
# transform_status payload
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class TransformStatusPayload:
    """Payload for ``transform_status`` — SQLMesh environment + freshness."""

    environment: Annotated[str, DataClass.RECORD_ID]
    initialized: Annotated[bool, DataClass.TXN_TYPE]
    last_apply_at: Annotated[str | None, DataClass.TIMESTAMP_OBSERVABILITY]
    pending: Annotated[bool, DataClass.TXN_TYPE]
    latest_import_at: Annotated[str | None, DataClass.TIMESTAMP_OBSERVABILITY]


# ---------------------------------------------------------------------------
# transform_plan payload
# ---------------------------------------------------------------------------


@row_set(NO_ROW_SET)
@dataclass(frozen=True, slots=True)
class TransformPlanPayload:
    """Payload for ``transform_plan`` — pending SQLMesh model change sets."""

    has_changes: Annotated[bool, DataClass.TXN_TYPE]
    directly_modified: Annotated[list[str], DataClass.RECORD_ID]
    indirectly_modified: Annotated[list[str], DataClass.RECORD_ID]
    added: Annotated[list[str], DataClass.RECORD_ID]
    removed: Annotated[list[str], DataClass.RECORD_ID]


# ---------------------------------------------------------------------------
# transform_validate payload
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class TransformValidationError:
    """One parse/resolve error from ``transform_validate``."""

    model: Annotated[str, DataClass.RECORD_ID]
    message: Annotated[str, DataClass.DESCRIPTION]


@row_set(NO_ROW_SET)
@dataclass(frozen=True, slots=True)
class TransformValidatePayload:
    """Payload for ``transform_validate`` — parse/resolve check result."""

    valid: Annotated[bool, DataClass.TXN_TYPE]
    errors: list[TransformValidationError]


# ---------------------------------------------------------------------------
# transform_audit payload
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class TransformAuditRow:
    """One per-audit result row from ``transform_audit``."""

    name: Annotated[str, DataClass.RECORD_ID]
    status: Annotated[str, DataClass.TXN_TYPE]
    detail: Annotated[str | None, DataClass.DESCRIPTION]


@row_set("audits")
@dataclass(frozen=True, slots=True)
class TransformAuditPayload:
    """Payload for ``transform_audit`` — SQLMesh data-quality audit results."""

    passed: Annotated[int, DataClass.AGGREGATE]
    failed: Annotated[int, DataClass.AGGREGATE]
    audits: list[TransformAuditRow]


# ---------------------------------------------------------------------------
# system_status payload
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class SystemStatusAccountsInfo:
    """Account count sub-object inside SystemStatusPayload."""

    count: Annotated[int, DataClass.AGGREGATE]
    # Imported but unlinked, so absent from `count`; actions[] names the repair.
    withheld: Annotated[int, DataClass.AGGREGATE] = 0


@row_set(NO_ROW_SET)
@dataclass(frozen=True, slots=True)
class SystemStatusTransactionsInfo:
    """Transaction count + range sub-object inside SystemStatusPayload."""

    count: Annotated[int, DataClass.AGGREGATE]
    # AGGREGATE not TXN_DATE: this is min/max of every transaction date — a
    # 2-element summary of the dataset's span, not individual transaction dates.
    date_range: Annotated[list[str | None], DataClass.AGGREGATE]
    last_import_at: Annotated[str | None, DataClass.TIMESTAMP_OBSERVABILITY]


@dataclass(frozen=True, slots=True)
class SystemStatusReviewQueueInfo:
    """Review queue sub-object inside SystemStatusPayload."""

    pending_review: Annotated[int, DataClass.AGGREGATE]


@dataclass(frozen=True, slots=True)
class SystemStatusReviewsInfo:
    """Every review queue together, inside SystemStatusPayload."""

    # Items that need the person. Optional suggestions are counted apart.
    pending_review: Annotated[int, DataClass.AGGREGATE]
    suggestions: Annotated[int, DataClass.AGGREGATE]
    # Pending count by `reviews` kind, one per declared queue, so a new queue
    # is reported here without a block of its own.
    queues: Annotated[dict[str, int], DataClass.AGGREGATE]


@dataclass(frozen=True, slots=True)
class SystemStatusCategorizationInfo:
    """Categorization queue sub-object inside SystemStatusPayload."""

    # Every transaction with no category. ``pending_review`` is smaller: it
    # leaves out the ones whose last proposal was rejected.
    uncategorized: Annotated[int, DataClass.AGGREGATE]
    pending_review: Annotated[int, DataClass.AGGREGATE]


@row_set(NO_ROW_SET)
@dataclass(frozen=True, slots=True)
class SystemStatusTransformsInfo:
    """Transform freshness sub-object inside SystemStatusPayload.

    ``missing_models`` names registered SQLMesh models with no relation built.
    A bare ``pending`` flag cannot distinguish "one import is waiting" from
    "a table your query needs does not exist", and only the second is a reason
    to stop and rebuild before trusting a result.
    """

    pending: Annotated[bool, DataClass.TXN_TYPE]
    last_apply_at: Annotated[str | None, DataClass.TIMESTAMP_OBSERVABILITY]
    missing_models: Annotated[list[str], DataClass.TXN_TYPE]


@row_set(NO_ROW_SET)
@dataclass(frozen=True, slots=True)
class SchemaDriftTable:
    """One drifted table entry inside SystemStatusPayload.schema_drift."""

    name: Annotated[str, DataClass.RECORD_ID]
    missing_columns: Annotated[list[str], DataClass.TXN_TYPE]


@row_set(NO_ROW_SET)
@dataclass(frozen=True, slots=True)
class SystemStatusSchemaDrift:
    """Schema drift info inside SystemStatusPayload, present only when drift detected."""

    tables: list[SchemaDriftTable]
    remediation: Annotated[str, DataClass.TXN_TYPE]


@dataclass(frozen=True, slots=True)
class SystemStatusGsheetRow:
    """One Google Sheets connection needing attention inside the gsheet block."""

    connection_id: Annotated[str, DataClass.RECORD_ID]
    # workbook_name / sheet_name are user-chosen labels identifying the connected
    # source — treated like an institution/source name (LOW), not financial PII,
    # matching the app.gsheet_connections registry block. The sheet's *contents*
    # never appear here, only the connection's metadata.
    workbook_name: Annotated[str | None, DataClass.INSTITUTION]
    sheet_name: Annotated[str | None, DataClass.INSTITUTION]
    status: Annotated[str, DataClass.TXN_TYPE]
    reason: Annotated[str | None, DataClass.TXN_TYPE]


@row_set(NO_ROW_SET)
@dataclass(frozen=True, slots=True)
class SystemStatusGsheetInfo:
    """Google Sheets connection-health sub-object inside SystemStatusPayload."""

    total_connections: Annotated[int, DataClass.AGGREGATE]
    by_status: Annotated[dict[str, int], DataClass.AGGREGATE]
    needs_attention: list[SystemStatusGsheetRow]


@dataclass(frozen=True, slots=True)
class SystemStatusWriter:
    """One active writer holding the per-profile write critical-section file lock.

    Populated from the lock-file metadata payload written by
    ``moneybin.db_lock.lock.write_lock``. At most one writer is present at a
    time — the file lock is exclusive.
    """

    pid: Annotated[int, DataClass.RECORD_ID]
    command: Annotated[str, DataClass.TXN_TYPE]
    started_at: Annotated[str, DataClass.TIMESTAMP_OBSERVABILITY]
    operation_type: Annotated[str, DataClass.TXN_TYPE]


@dataclass(frozen=True, slots=True)
class SystemStatusReader:
    """One concurrent reader process identified via lsof + ps enumeration."""

    pid: Annotated[int, DataClass.RECORD_ID]
    command: Annotated[str, DataClass.TXN_TYPE]


@row_set(NO_ROW_SET)
@dataclass(frozen=True, slots=True)
class SystemStatusDatabaseConnectionsInfo:
    """Per-profile inventory of active database connections.

    Writers come from the file-lock metadata (rich: ``started_at``,
    ``operation_type``). Readers come from lsof + ps (best-effort; pid +
    cmdline only). At most one writer is present at a time — the file lock
    is exclusive.
    """

    writers: list[SystemStatusWriter]
    readers: list[SystemStatusReader]


@dataclass(frozen=True, slots=True)
class SystemStatusBuildInfo:
    """Which build of MoneyBin this server process is actually running.

    Operations metadata, not user data: a version string and a commit id
    describe the software, not the ledger. Classified RECORD_ID (LOW) on that
    basis — see `.claude/rules/security.md`, "Operations metadata is judged by
    disclosure, not by column class".

    Load-bearing because a stdio MCP server is pinned to whatever the checkout
    held when it started. A caller who cannot name the build cannot distinguish
    a stale process from a real defect, and will attribute one to the other.
    """

    # AGGREGATE rather than RECORD_ID to match every registry column named
    # ``version``; the registry-sync guard cross-checks payload fields by name,
    # and two classes for one column name is the drift it exists to catch.
    # None when the distribution metadata is unreadable — the same posture as
    # ``revision``: say nothing rather than guess.
    version: Annotated[str | None, DataClass.AGGREGATE]
    # The version alone cannot identify a build — it reads the same on every
    # commit between releases. ``revision`` is what actually separates two
    # servers started days apart. None when running from an installed wheel,
    # which has no repository to interrogate. RECORD_ID because a commit id is
    # exactly that: an opaque surrogate, with no registry column to match.
    revision: Annotated[str | None, DataClass.RECORD_ID]


@dataclass(frozen=True, slots=True)
class SystemStatusPayload:
    """Payload for ``system_status`` — data inventory snapshot."""

    accounts: SystemStatusAccountsInfo
    transactions: SystemStatusTransactionsInfo
    # Per-queue blocks published before ``reviews.queues`` listed every queue.
    matches: SystemStatusReviewQueueInfo
    account_links: SystemStatusReviewQueueInfo
    merchant_links: SystemStatusReviewQueueInfo
    security_links: SystemStatusReviewQueueInfo
    investment_matches: SystemStatusReviewQueueInfo
    account_names: SystemStatusReviewQueueInfo
    auto_rules: SystemStatusReviewQueueInfo
    rule_conflicts: SystemStatusReviewQueueInfo
    source_categories: SystemStatusReviewQueueInfo
    categorization: SystemStatusCategorizationInfo
    reviews: SystemStatusReviewsInfo
    transforms: SystemStatusTransformsInfo
    schema_drift: SystemStatusSchemaDrift | None
    gsheet: SystemStatusGsheetInfo
    # Always populated — system_status reports it on both the normal path and
    # the degraded "database locked" path (it reads the lock file + lsof, no DB
    # connection required).
    database_connections: SystemStatusDatabaseConnectionsInfo
    # Same contract as database_connections, and for the same reason: it needs
    # no DB connection, and the degraded path is exactly when a caller most
    # needs to know which build produced the answer.
    build: SystemStatusBuildInfo


# ---------------------------------------------------------------------------
# system_doctor payload
# ---------------------------------------------------------------------------


@row_set(NO_ROW_SET)
@dataclass(frozen=True, slots=True)
class InvariantResultPayload:
    """One pipeline invariant check result inside SystemDoctorPayload.

    ``recovery_actions`` carries the doctor-recipe-produced
    :class:`RecoveryActionPayload` list for failing/warning invariants — pass
    and skipped invariants always carry an empty list. Mirrors the precedent
    set by :class:`SystemAuditHistoryEntryPayload.recovery_actions`.
    """

    name: Annotated[str, DataClass.RECORD_ID]
    status: Annotated[str, DataClass.TXN_TYPE]
    detail: Annotated[str | None, DataClass.DESCRIPTION]
    affected_ids: Annotated[list[str], DataClass.RECORD_ID]
    account_ids: list[Annotated[str, DataClass.ACCOUNT_IDENTIFIER]]
    recovery_actions: list[RecoveryActionPayload]


@row_set("invariants")
@dataclass(frozen=True, slots=True)
class SystemDoctorPayload:
    """Payload for ``system_doctor`` — pipeline integrity check results."""

    passing: Annotated[int, DataClass.AGGREGATE]
    failing: Annotated[int, DataClass.AGGREGATE]
    warning: Annotated[int, DataClass.AGGREGATE]
    skipped: Annotated[int, DataClass.AGGREGATE]
    transaction_count: Annotated[int, DataClass.AGGREGATE]
    invariants: list[InvariantResultPayload]


# ---------------------------------------------------------------------------
# dormant coarse system_status payload
# ---------------------------------------------------------------------------


class OverviewStatus(BaseModel):
    """The existing data-inventory projection inside sectioned system status."""

    model_config = ConfigDict(frozen=True)

    kind: Literal["overview"] = "overview"
    overview: SystemStatusPayload


class DoctorStatus(BaseModel):
    """The existing integrity-check projection inside sectioned system status."""

    model_config = ConfigDict(frozen=True)

    kind: Literal["doctor"] = "doctor"
    doctor: SystemDoctorPayload


class CategorizationStatus(BaseModel):
    """The existing categorization statistics inside sectioned system status."""

    model_config = ConfigDict(frozen=True)

    kind: Literal["categorization"] = "categorization"
    statistics: CategorizeStatsPayload | CategorizeStatsWithAutoPayload


@row_set(NO_ROW_SET)
class SystemStatusExportDestination(BaseModel):
    """Privacy-safe readiness for one configured export destination."""

    model_config = ConfigDict(frozen=True)

    name: Annotated[str, DataClass.USER_NOTE]
    kind: Annotated[Literal["local", "sheets"], DataClass.TXN_TYPE]
    ready: Annotated[bool, DataClass.TXN_TYPE]
    write_capable: Annotated[bool, DataClass.TXN_TYPE]
    reasons: Annotated[list[str], DataClass.TXN_TYPE]


@row_set("destinations")
class ExportsStatus(BaseModel):
    """Export destination readiness inside sectioned system status."""

    model_config = ConfigDict(frozen=True)

    kind: Literal["exports"] = "exports"
    destinations: list[SystemStatusExportDestination]


class SectionUnavailable(BaseModel):
    """A requested section that could not be produced, and why.

    Keeps one failing section from destroying the rest: every healthy section
    still returns, this marker names the one that did not, and
    ``summary.degraded`` flags the response as partial. ``reason`` carries whatever
    ``classify_user_error`` produced. That is the same string an
    undegraded error envelope would have carried, not a stricter guarantee:
    several classifier branches build the message from the exception itself
    (``OSError`` includes ``filename``; ``ValueError`` / ``LookupError`` use
    ``str(exc)``), so treat it with the same care as any error message.
    """

    model_config = ConfigDict(frozen=True)

    kind: Literal["unavailable"] = "unavailable"
    section: Annotated[
        Literal["overview", "doctor", "categorization", "exports"], DataClass.TXN_TYPE
    ]
    code: Annotated[str, DataClass.TXN_TYPE]
    # Free text, not a curated label: the classifier branches above interpolate
    # the exception, so this is classified like any other free-form string
    # rather than as the low-tier enum `code` genuinely is.
    reason: Annotated[str, DataClass.DESCRIPTION]
    hint: Annotated[str | None, DataClass.DESCRIPTION] = None


SystemStatusSection = Annotated[
    OverviewStatus
    | DoctorStatus
    | CategorizationStatus
    | ExportsStatus
    | SectionUnavailable,
    Field(discriminator="kind"),
]


@row_set("sections")
class SystemStatusCoarsePayload(BaseModel):
    """Selected status sections in deterministic request order."""

    model_config = ConfigDict(frozen=True)

    kind: Literal["sections"] = "sections"
    sections: list[SystemStatusSection]


# ---------------------------------------------------------------------------
# refresh_run payload
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class SelfHealActionRow:
    """One self-heal recipe execution inside RefreshRunPayload.

    Carrier ships ahead of the self-heal safelist (M2D PR 7); the list is
    empty until that lands. All fields are operational metadata (Tier.LOW).
    """

    recipe_id: Annotated[str, DataClass.RECORD_ID]
    rows_affected: Annotated[int, DataClass.AGGREGATE]
    operation_id: Annotated[str, DataClass.RECORD_ID]
    timestamp: Annotated[str, DataClass.TIMESTAMP_OBSERVABILITY]


@row_set(NO_ROW_SET)
@dataclass(frozen=True, slots=True)
class RefreshStageRow:
    """What one pipeline step did inside RefreshRunPayload.

    All operational metadata (Tier.LOW): ``step`` is a fixed label from the
    canonical step list, ``counts`` holds plain decision and row counts naming
    no transaction, and ``ran`` separates a step that examined rows and found
    none from one that examined nothing. A step the caller never requested has
    no row at all, so the three states stay distinct — the zero counts of a
    step that declined to run cannot be read as "found nothing".

    ``error`` is DESCRIPTION for the same reason the payload's other error
    strings are: a step's error text can embed a model path.
    """

    step: Annotated[str, DataClass.TXN_TYPE]
    ran: Annotated[bool, DataClass.TXN_TYPE]
    counts: Annotated[dict[str, int], DataClass.AGGREGATE]
    error: Annotated[str | None, DataClass.DESCRIPTION]


@row_set(NO_ROW_SET)
@dataclass(frozen=True, slots=True)
class RefreshRunPayload:
    """Payload for ``refresh_run`` — pipeline execution result.

    ``error`` is DESCRIPTION (Tier.MEDIUM): a SQLMesh error type name is
    non-PII, but we conservatively classify it as DESCRIPTION since error
    strings in adjacent tooling sometimes embed model paths. It describes a
    SQLMesh apply failure only. An ``investment_match`` crash blocks its
    dependent transform and reports its own error
    inside its ``stages`` entry, so a caller reads one place per step rather
    than a flat field per step.

    ``identity_errors`` contains only fixed domain labels and is therefore
    TXN_TYPE (Tier.LOW). It stays a top-level list because it names *which*
    domains failed, and one stage ``error`` string cannot carry two domains
    that failed independently.
    """

    applied: Annotated[bool, DataClass.TXN_TYPE]
    duration_seconds: Annotated[float | None, DataClass.AGGREGATE]
    error: Annotated[str | None, DataClass.DESCRIPTION]
    identity_errors: Annotated[list[str], DataClass.TXN_TYPE]
    # Accepted transfers this operation reversed. AGGREGATE (Tier.LOW) — a
    # count naming no transaction. Top-level rather than inside the match
    # stage's counts because it is an operation total, not a match-step count:
    # a merge invalidates an accepted transfer either by collapsing its two
    # legs (the matcher's own reconciliation) or by collapsing its two
    # accounts, and the second happens inside `AccountLinksService.set`'s
    # transaction and reaches no matcher. One counter because the user is owed
    # one fact — a transfer they accepted is gone.
    transfers_retired: Annotated[int, DataClass.AGGREGATE]
    self_heal_actions: list[SelfHealActionRow]
    # One entry per step this run actually executed, in pipeline order. A step
    # the caller did not request is absent rather than present-and-zero, so a
    # narrowed `steps=[...]` call reports only what it ran.
    stages: list[RefreshStageRow]
    # The currency pairs the provider could not answer. A pair is CURRENCY
    # (Tier.LOW): it names no account and discloses no amount. These are not
    # counts — how many rates were written is `stages`' business — they name
    # the pairs a retry will never fill, which is what routes the user to
    # `moneybin fx set`.
    #
    # The three lists are separate because their remedies are: a failed pair
    # retries itself on the next refresh, an unsupported one never will and
    # only `moneybin fx set` can fill it, and a discarded one had its answer
    # thrown away by a MoneyBin gate rather than by the provider. Merging any
    # two would send a user to the wrong remedy — record rates by hand over a
    # dropped connection, or wait out an outage that already ended.
    #
    # `rate_pairs_discarded` is the only one that can carry a pair the run also
    # wrote rates for: it means part of the answer was unusable, so coverage may
    # be short on some dates rather than absent on all of them.
    rate_pairs_failed: Annotated[list[str], DataClass.CURRENCY] = field(
        default_factory=list
    )
    rate_pairs_unsupported: Annotated[list[str], DataClass.CURRENCY] = field(
        default_factory=list
    )
    rate_pairs_discarded: Annotated[list[str], DataClass.CURRENCY] = field(
        default_factory=list
    )


# ---------------------------------------------------------------------------
# system_audit payload (batch 4 carryover → typed in this batch)
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class SystemAuditEventPayload:
    """One audit log event row inside SystemAuditPayload.

    ``before_value`` and ``after_value`` are masked per column before they reach
    this payload (``audit_event_payload``). What survives can carry financial
    values (e.g. a budget monthly_amount change), hence TXN_AMOUNT (Tier.HIGH)
    here rather than the registry's whole-masking class for the raw JSON column.
    """

    audit_id: Annotated[str, DataClass.RECORD_ID]
    occurred_at: Annotated[str, DataClass.TIMESTAMP_OBSERVABILITY]
    actor: Annotated[str, DataClass.TXN_TYPE]
    action: Annotated[str, DataClass.TXN_TYPE]
    target_schema: Annotated[str | None, DataClass.RECORD_ID]
    target_table: Annotated[str | None, DataClass.RECORD_ID]
    target_id: Annotated[str | None, DataClass.RECORD_ID]
    before_value: Annotated[Any, DataClass.TXN_AMOUNT]
    after_value: Annotated[Any, DataClass.TXN_AMOUNT]
    parent_audit_id: Annotated[str | None, DataClass.RECORD_ID]
    operation_id: Annotated[str, DataClass.RECORD_ID]
    context_json: Annotated[Any, DataClass.DESCRIPTION]
    is_undo: Annotated[bool, DataClass.TXN_TYPE]
    undoes_operation_id: Annotated[str | None, DataClass.RECORD_ID]


def audit_event_payload(event: AuditEvent) -> SystemAuditEventPayload:
    """Project one audit row into the classified wire row, masked."""
    masked = event.masked()
    return SystemAuditEventPayload(
        audit_id=masked.audit_id,
        occurred_at=masked.occurred_at,
        actor=masked.actor,
        action=masked.action,
        target_schema=masked.target_schema,
        target_table=masked.target_table,
        target_id=masked.target_id,
        before_value=masked.before_value,
        after_value=masked.after_value,
        parent_audit_id=masked.parent_audit_id,
        operation_id=masked.operation_id,
        context_json=masked.context_json,
        is_undo=masked.is_undo,
        undoes_operation_id=masked.undoes_operation_id,
    )


@row_set("events")
@dataclass(frozen=True, slots=True)
class SystemAuditPayload:
    """Payload for ``system_audit`` — filtered audit log events."""

    events: list[SystemAuditEventPayload]


# ---------------------------------------------------------------------------
# system_audit_undo / _history / _get payloads (REC-PR3)
# ---------------------------------------------------------------------------


@row_set("tables")
@dataclass(frozen=True, slots=True)
class SystemAuditUndoPayload:
    """Payload for ``system_audit_undo`` — outcome of reversing one operation.

    Carries no financial values (only ids + counts), so it derives Tier.LOW even
    though the rows it reversed may have. The fresh ``undo_operation_id`` lets the
    agent undo the undo.
    """

    undo_operation_id: Annotated[str, DataClass.RECORD_ID]
    undone_operation_id: Annotated[str, DataClass.RECORD_ID]
    reversed_row_count: Annotated[int, DataClass.AGGREGATE]
    tables: Annotated[list[str], DataClass.RECORD_ID]


@dataclass(frozen=True, slots=True)
class RecoveryActionPayload:
    """A structured next-step action mirroring :class:`moneybin.errors.RecoveryAction`.

    Lets a read surface carry the same pre-built ``tool(**arguments)`` the error
    envelope carries — all low-sensitivity (a tool name, ids, and prose), so it
    never raises the enclosing payload's tier.
    """

    tool: Annotated[str, DataClass.RECORD_ID]
    arguments: Annotated[dict[str, Any], DataClass.RECORD_ID]
    rationale: Annotated[str, DataClass.DESCRIPTION]
    # AGGREGATE (not TXN_TYPE) only to match the name-based privacy registry, which
    # already classifies the `confidence` column (match-proposal score). This field
    # is the action-confidence literal ("certain"/"suggested") — a different concept
    # sharing the name — but both classes are Tier.LOW, so the wire key stays
    # `confidence` (consistent with the error envelope's recovery_actions).
    confidence: Annotated[str, DataClass.AGGREGATE]
    idempotent: Annotated[bool, DataClass.TXN_TYPE]


@row_set(NO_ROW_SET)
@dataclass(frozen=True, slots=True)
class SystemAuditHistoryEntryPayload:
    """One operation in ``system_audit_history``, grouped by ``operation_id``.

    Undoability is expressed structurally via ``can_undo`` + ``undo_blocked_by``
    (the blocker operation ids the agent must undo first); ``recovery_actions``
    carries the pre-built undo call(s) for this operation's state (undo it, undo
    the blockers, or undo the undo). No financial values appear, so the entry
    derives Tier.LOW.
    """

    operation_id: Annotated[str, DataClass.RECORD_ID]
    occurred_at: Annotated[str, DataClass.TIMESTAMP_OBSERVABILITY]
    actor: Annotated[str, DataClass.TXN_TYPE]
    actions: Annotated[list[str], DataClass.TXN_TYPE]
    tables: Annotated[list[str], DataClass.RECORD_ID]
    row_count: Annotated[int, DataClass.AGGREGATE]
    is_undo: Annotated[bool, DataClass.TXN_TYPE]
    undoes_operation_id: Annotated[str | None, DataClass.RECORD_ID]
    can_undo: Annotated[bool, DataClass.TXN_TYPE]
    undo_blocked_by: Annotated[list[str] | None, DataClass.RECORD_ID]
    recovery_actions: list[RecoveryActionPayload]


@row_set("operations")
@dataclass(frozen=True, slots=True)
class SystemAuditHistoryPayload:
    """Payload for ``system_audit_history`` — recent operations, newest first."""

    operations: list[SystemAuditHistoryEntryPayload]


@row_set("events")
@dataclass(frozen=True, slots=True)
class SystemAuditGetPayload:
    """Payload for ``system_audit_get`` — full before/after for one operation.

    Reuses :class:`SystemAuditEventPayload`, whose ``before_value`` /
    ``after_value`` are TXN_AMOUNT, so this payload derives the same high tier as
    ``system_audit`` — the agent can pre-check exactly what an undo would change.
    """

    operation_id: Annotated[str, DataClass.RECORD_ID]
    events: list[SystemAuditEventPayload]
    can_undo: Annotated[bool, DataClass.TXN_TYPE]
    undo_blocked_by: Annotated[list[str] | None, DataClass.RECORD_ID]


# ---------------------------------------------------------------------------
# dormant coarse system_audit payload
# ---------------------------------------------------------------------------


@row_set("events")
class AuditEvents(BaseModel):
    """Recent audit events."""

    model_config = ConfigDict(frozen=True)

    kind: Literal["events"] = "events"
    events: list[SystemAuditEventPayload]


@row_set("operations")
class AuditHistory(BaseModel):
    """Recent audited operations with undoability metadata."""

    model_config = ConfigDict(frozen=True)

    kind: Literal["history"] = "history"
    operations: list[SystemAuditHistoryEntryPayload]


@row_set("events")
class AuditDetail(BaseModel):
    """One operation or one parent audit event and its child chain."""

    model_config = ConfigDict(frozen=True)

    kind: Literal["detail"] = "detail"
    operation_id: Annotated[str | None, DataClass.RECORD_ID]
    audit_id: Annotated[str | None, DataClass.RECORD_ID]
    events: list[SystemAuditEventPayload]
    can_undo: Annotated[bool | None, DataClass.TXN_TYPE]
    undo_blocked_by: Annotated[list[str] | None, DataClass.RECORD_ID]


SystemAuditCoarsePayload = Annotated[
    AuditEvents | AuditHistory | AuditDetail,
    Field(discriminator="kind"),
]
