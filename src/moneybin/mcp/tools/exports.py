"""Thin MCP adapters for export delivery and destination target state."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated, Literal, Self, cast

from fastmcp import FastMCP
from fastmcp.server.dependencies import get_context
from fastmcp.server.elicitation import AcceptedElicitation, ScalarElicitationType
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    TypeAdapter,
    model_validator,
)
from pydantic.dataclasses import dataclass as form

from moneybin import error_codes
from moneybin.config import get_settings
from moneybin.database import get_database
from moneybin.errors import UserError
from moneybin.exports.models import (
    ExportCommand,
    ExportDestination,
    ExportReceipt,
    RedactionMode,
    local_export_publish_error,
)
from moneybin.exports.service import ExportService
from moneybin.mcp._registration import register
from moneybin.mcp.confirmation import (
    ConfirmationBinding,
    ConfirmationGrant,
    grant_confirmation_or_raise,
)
from moneybin.mcp.decorator import mcp_tool
from moneybin.mcp.direct_input import supports_direct_input
from moneybin.mcp.elicitation import (
    FORM_CONFIG,
    PromptFailure,
    elicit_form,
    record_unavailable,
    supports_elicitation,
)
from moneybin.privacy.taxonomy import DataClass
from moneybin.protocol.envelope import ResponseEnvelope, build_envelope
from moneybin.repositories.export_destinations_repo import ExportDestinationsRepo
from moneybin.services.audit_service import AuditEvent
from moneybin.services.entity_reference import AmbiguousEntity, MissingEntity

_ACTOR = "mcp"
_SHEETS_TAB_PREFIX = "MoneyBin"
RedactionChoice = Literal["redacted", "unredacted"]


class _StrictRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class BundleExportSubject(_StrictRequest):
    """The closed canonical portability bundle."""

    kind: Literal["bundle"]


class ReportExportSubject(_StrictRequest):
    """One registered report and typed parameter binding."""

    kind: Literal["report"]
    report_id: Annotated[str, Field(min_length=1)]
    parameters: dict[str, JsonValue] = Field(default_factory=dict)


ExportSubjectRequest = Annotated[
    BundleExportSubject | ReportExportSubject,
    Field(discriminator="kind"),
]


class LocalExportDestination(_StrictRequest):
    """One named local delivery target and its local-only options."""

    kind: Literal["local"]
    name: Annotated[str, Field(min_length=1)]
    format: Literal["csv", "parquet", "xlsx"] = "csv"
    compression: Literal["zip"] | None = None

    @model_validator(mode="after")
    def _validate_compression(self) -> Self:
        if self.format == "xlsx" and self.compression is not None:
            raise ValueError("XLSX is already compressed and rejects ZIP compression")
        return self


class SheetsExportDestination(_StrictRequest):
    """One named Sheets delivery target with native format semantics."""

    kind: Literal["sheets"]
    name: Annotated[str, Field(min_length=1)]


ExportDestinationRequest = Annotated[
    LocalExportDestination | SheetsExportDestination,
    Field(discriminator="kind"),
]


def _state_schema(required: str, *forbidden: str) -> dict[str, JsonValue]:
    return {
        "allOf": [
            {
                "if": {
                    "properties": {"state": {"const": "present"}},
                    "required": ["state"],
                },
                "then": {
                    "required": [required],
                    "properties": {required: {"not": {"type": "null"}}},
                },
                "else": {
                    "not": {"anyOf": [{"required": [name]} for name in forbidden]}
                },
            }
        ]
    }


class LocalDestinationTarget(_StrictRequest):
    """Present or absent target state for one named local destination."""

    model_config = ConfigDict(
        extra="forbid",
        strict=True,
        json_schema_extra=_state_schema("local_path", "local_path"),
    )

    kind: Literal["local"]
    state: Literal["present", "absent"]
    name: Annotated[str, Field(min_length=1)]
    local_path: Annotated[str, Field(min_length=1)] | None = None

    @model_validator(mode="after")
    def _validate_state(self) -> Self:
        if self.state == "present" and self.local_path is None:
            raise ValueError("Present local destinations require local_path")
        if self.state == "absent" and "local_path" in self.model_fields_set:
            raise ValueError("Absent local destinations forbid local_path")
        if self.local_path is not None and not Path(self.local_path).is_absolute():
            raise ValueError("Local destination paths must be absolute")
        return self


class SheetsDestinationTarget(_StrictRequest):
    """Present or absent target state for one named Sheets destination."""

    model_config = ConfigDict(
        extra="forbid",
        strict=True,
        json_schema_extra=_state_schema(
            "spreadsheet_id",
            "spreadsheet_id",
            "managed_tab_prefix",
        ),
    )

    kind: Literal["sheets"]
    state: Literal["present", "absent"]
    name: Annotated[str, Field(min_length=1)]
    spreadsheet_id: Annotated[str, Field(min_length=1)] | None = None
    managed_tab_prefix: Annotated[str, Field(min_length=1)] | None = None

    @model_validator(mode="after")
    def _validate_state(self) -> Self:
        if self.state == "present" and self.spreadsheet_id is None:
            raise ValueError("Present Sheets destinations require spreadsheet_id")
        configured = {"spreadsheet_id", "managed_tab_prefix"} & self.model_fields_set
        if self.state == "absent" and configured:
            raise ValueError("Absent Sheets destinations forbid target fields")
        return self


ExportDestinationTarget = Annotated[
    LocalDestinationTarget | SheetsDestinationTarget,
    Field(discriminator="kind"),
]


@dataclass(frozen=True, slots=True)
class ExportDestinationOutput:
    """Privacy-classified destination identity in an export receipt."""

    destination_id: Annotated[str | None, DataClass.RECORD_ID]
    name: Annotated[str, DataClass.USER_NOTE]
    kind: Annotated[Literal["local", "sheets"], DataClass.TXN_TYPE]
    local_path: Annotated[str | None, DataClass.USER_NOTE]


@dataclass(frozen=True, slots=True)
class ExportReceiptOutput:
    """Transport projection of a completed export receipt."""

    subject: Annotated[dict[str, object], DataClass.USER_NOTE]
    format: Annotated[Literal["csv", "parquet", "xlsx", "sheets"], DataClass.TXN_TYPE]
    redaction_mode: Annotated[RedactionChoice, DataClass.TXN_TYPE]
    destination: ExportDestinationOutput
    artifact_path: Annotated[str | None, DataClass.USER_NOTE]
    compressed_artifact_path: Annotated[str | None, DataClass.USER_NOTE]
    sheets_identity: Annotated[str | None, DataClass.RECORD_ID]
    row_counts: Annotated[dict[str, int], DataClass.AGGREGATE]
    output_classes: Annotated[dict[str, dict[str, str]], DataClass.AGGREGATE]
    checksums: Annotated[dict[str, str], DataClass.RECORD_ID]
    export_id: Annotated[str, DataClass.RECORD_ID]


@dataclass(frozen=True, slots=True)
class ExportDestinationStateOutput:
    """Observed target state after one destination mutation."""

    destination_id: Annotated[str | None, DataClass.RECORD_ID]
    kind: Annotated[Literal["local", "sheets"], DataClass.TXN_TYPE]
    name: Annotated[str, DataClass.USER_NOTE]
    state: Annotated[Literal["present", "absent"], DataClass.TXN_TYPE]


@dataclass(frozen=True, slots=True)
class ExportDestinationSetOutput:
    """Audited receipt for one destination target-state assertion."""

    destination: ExportDestinationStateOutput
    operation_id: Annotated[str, DataClass.RECORD_ID]


@form(config=FORM_CONFIG)
class _RedactionAnswer(ScalarElicitationType[RedactionChoice]):
    value: RedactionChoice = Field(
        title="Export redaction mode",
        description="Choose redacted (the safe default) or explicitly choose unredacted.",
    )


def _redaction_refusal(reason: str) -> UserError:
    return UserError(
        "Choose redacted or unredacted output explicitly before exporting. "
        "Nothing was written.",
        code=error_codes.MUTATION_REDACTION_CHOICE_REQUIRED,
        hint="Retry export_run with redaction_mode='redacted' or 'unredacted'.",
        details={
            "default": "redacted",
            "options": ["redacted", "unredacted"],
            "reason": reason,
        },
    )


async def _select_redaction_mode(
    explicit: RedactionMode | None, *, binding: bytes = b""
) -> RedactionMode:
    """Require one current-run choice, using elicitation only when omitted."""
    if explicit is not None:
        return explicit
    try:
        ctx = get_context()
    except RuntimeError as exc:
        record_unavailable(None, site="export_redaction")
        raise _redaction_refusal("no_session") from exc
    if not supports_elicitation(ctx) and not supports_direct_input(ctx):
        record_unavailable(ctx, site="export_redaction")
        raise _redaction_refusal("client_unsupported")
    result = await elicit_form(
        ctx,
        "Choose the redaction policy for this export run.",
        response_type=_RedactionAnswer,
        binding=binding,
        site="export_redaction",
    )
    if result is None:
        # Refuse rather than assume "redacted": the choice is the user's, and a
        # silent default here is the inference this prompt exists to prevent.
        raise _redaction_refusal("timeout")
    if isinstance(result, PromptFailure):
        raise _redaction_refusal(result.value)
    if not isinstance(result, AcceptedElicitation):
        raise _redaction_refusal("declined")
    if result.data not in ("redacted", "unredacted"):
        raise _redaction_refusal("invalid_response")
    return result.data


def _receipt_output(receipt: ExportReceipt) -> ExportReceiptOutput:
    return ExportReceiptOutput(
        subject=dict(receipt.subject),
        format=receipt.format,
        redaction_mode=receipt.redaction_mode,
        destination=ExportDestinationOutput(
            destination_id=receipt.destination.destination_id,
            name=receipt.destination.name,
            kind=receipt.destination.kind,
            local_path=(
                str(receipt.destination.local_path)
                if receipt.destination.local_path is not None
                else None
            ),
        ),
        artifact_path=(
            str(receipt.artifact_path) if receipt.artifact_path is not None else None
        ),
        compressed_artifact_path=(
            str(receipt.compressed_artifact_path)
            if receipt.compressed_artifact_path is not None
            else None
        ),
        sheets_identity=receipt.sheets_identity,
        row_counts=dict(receipt.row_counts),
        output_classes={
            table: dict(classes) for table, classes in receipt.output_classes.items()
        },
        checksums=dict(receipt.checksums),
        export_id=receipt.export_id,
    )


def _run_export(
    subject: BundleExportSubject | ReportExportSubject,
    destination_request: LocalExportDestination | SheetsExportDestination,
    redaction_mode: RedactionMode,
    expected: ExportDestination | None = None,
) -> ExportReceipt:
    def verify_destination(live: ExportDestination) -> None:
        if live != expected:
            raise UserError(
                "The export destination changed. Request fresh approval.",
                code=error_codes.MUTATION_CONFIRMATION_MISMATCH,
            )

    reference = f"{destination_request.kind}:{destination_request.name}"
    format_ = (
        destination_request.format
        if isinstance(destination_request, LocalExportDestination)
        else "sheets"
    )
    compress_zip = (
        destination_request.compression == "zip"
        if isinstance(destination_request, LocalExportDestination)
        else False
    )
    try:
        command = ExportCommand(
            subject_kind=subject.kind,
            report_id=(
                subject.report_id if isinstance(subject, ReportExportSubject) else None
            ),
            report_parameters=(
                subject.parameters if isinstance(subject, ReportExportSubject) else {}
            ),
            destination_reference=reference,
            format=format_,
            redaction_mode=redaction_mode,
            compress_zip=compress_zip,
        )
        if expected is None:
            return ExportService.run(command, actor=_ACTOR)
        return ExportService.run(
            command, actor=_ACTOR, on_destination_resolved=verify_destination
        )
    except OSError as exc:
        if destination_request.kind != "local":
            raise
        raise local_export_publish_error() from exc


@mcp_tool(
    domain="exports",
    read_only=False,
    idempotent=False,
    open_world=True,
    timeout_seconds=300.0,
)
async def export_run(
    subject: ExportSubjectRequest,
    destination: ExportDestinationRequest,
    redaction_mode: RedactionMode | None = None,
) -> ResponseEnvelope[ExportReceiptOutput]:
    """Publish one bundle or registered-report delivery event."""
    expected = None
    binding = b""
    if redaction_mode is None and supports_direct_input():

        def resolve() -> ExportDestination:
            with get_database(read_only=True) as db:
                return ExportService(db).resolve_destination(
                    f"{destination.kind}:{destination.name}"
                )

        expected = await asyncio.to_thread(resolve)
        binding = TypeAdapter(ExportDestination).dump_json(expected)
    selected_redaction = await _select_redaction_mode(redaction_mode, binding=binding)
    receipt = await asyncio.to_thread(
        _run_export,
        subject,
        destination,
        selected_redaction,
        expected,
    )
    return build_envelope(
        data=_receipt_output(receipt),
        recovery_actions=list(receipt.recovery_actions),
        actions=[
            "Inspect destination readiness with system_status(sections=['exports'])."
        ],
    )


def _missing_destination() -> UserError:
    return UserError(
        "Export destination not found.",
        code=error_codes.MUTATION_NOT_FOUND,
    )


def _removal_binding(
    target: LocalDestinationTarget | SheetsDestinationTarget,
    destination: ExportDestination,
) -> ConfirmationBinding:
    """Bind absence approval to the exact saved destination before-state."""
    if destination.destination_id is None:
        raise ValueError("Saved export destination is missing destination_id")
    return ConfirmationBinding(
        arguments={
            "target": target.model_dump(mode="json"),
            "destination_before_state": {
                "kind": destination.kind,
                "name": destination.name,
                "local_path": (
                    str(destination.local_path)
                    if destination.local_path is not None
                    else None
                ),
                "spreadsheet_id": destination.spreadsheet_id,
                "managed_tab_prefix": destination.managed_tab_prefix,
            },
        },
        resolved_ids=(destination.destination_id,),
        actor=_ACTOR,
        profile=get_settings().profile,
        authorization_context="local-profile",
        operation_kind="export_destination_remove",
        blast_radius={"saved_destinations": 1},
    )


def _preview_removal(
    target: LocalDestinationTarget | SheetsDestinationTarget,
) -> ExportDestination:
    """Resolve the exact saved destination without starting a mutation."""
    with get_database(read_only=True) as db:
        repo = ExportDestinationsRepo(db)
        resolved = repo.resolve(target.name)
    if isinstance(resolved, MissingEntity):
        raise _missing_destination()
    if isinstance(resolved, AmbiguousEntity):
        raise UserError(
            "Export destination reference is ambiguous.",
            code=error_codes.MUTATION_AMBIGUOUS,
            details={"candidate_ids": list(resolved.candidate_ids)},
        )
    if resolved.kind != target.kind:
        raise UserError(
            f"Export destination is configured as {resolved.kind}, not {target.kind}.",
            code=error_codes.MUTATION_INVALID_INPUT,
        )
    return resolved


def _remove_destination_confirmed(
    target: LocalDestinationTarget | SheetsDestinationTarget,
    grant: ConfirmationGrant,
) -> AuditEvent:
    """Remove only after a fresh in-transaction approval binding check."""
    with get_database(read_only=False) as db:
        repo = ExportDestinationsRepo(db)
        event = repo.remove(
            target.name,
            actor=_ACTOR,
            verify=lambda live: grant.verify(_removal_binding(target, live)),
        )
    if isinstance(event, MissingEntity):
        raise _missing_destination()
    if isinstance(event, AmbiguousEntity):
        raise UserError(
            "Export destination reference is ambiguous.",
            code=error_codes.MUTATION_AMBIGUOUS,
            details={"candidate_ids": list(event.candidate_ids)},
        )
    return event


def _set_destination(
    target: LocalDestinationTarget | SheetsDestinationTarget,
) -> AuditEvent:
    if target.state == "present" and isinstance(target, SheetsDestinationTarget):
        return ExportService.set_sheets_destination(
            name=target.name,
            spreadsheet_id=cast(str, target.spreadsheet_id),
            managed_tab_prefix=target.managed_tab_prefix or _SHEETS_TAB_PREFIX,
            actor=_ACTOR,
        )
    with get_database(read_only=False) as db:
        repo = ExportDestinationsRepo(db)
        if isinstance(target, LocalDestinationTarget):
            return repo.set_local(
                name=target.name,
                local_path=Path(cast(str, target.local_path)).expanduser().resolve(),
                actor=_ACTOR,
            )
        raise RuntimeError("Unsupported export destination target")


@mcp_tool(
    domain="exports",
    read_only=False,
    destructive=True,
    idempotent=True,
    open_world=True,
    timeout_seconds=300.0,
)
async def exports_set(
    target: ExportDestinationTarget,
    confirmation_token: str | None = None,
) -> ResponseEnvelope[ExportDestinationSetOutput]:
    """Assert one named local or Sheets destination's target state."""
    if target.state == "present":
        if confirmation_token is not None:
            raise UserError(
                "confirmation_token is valid only for state='absent'.",
                code=error_codes.MUTATION_INVALID_INPUT,
            )
        event = await asyncio.to_thread(_set_destination, target)
    else:
        destination = await asyncio.to_thread(_preview_removal, target)
        grant = await grant_confirmation_or_raise(
            binding=(
                _removal_binding(target, destination)
                if confirmation_token is None
                else None
            ),
            message=(
                "Remove this saved export destination configuration? Existing "
                "artifacts and Sheets tabs will not be deleted."
            ),
            confirmation_token=confirmation_token,
        )
        event = await asyncio.to_thread(_remove_destination_confirmed, target, grant)
    return build_envelope(
        data=ExportDestinationSetOutput(
            destination=ExportDestinationStateOutput(
                destination_id=event.target_id,
                kind=target.kind,
                name=target.name,
                state=target.state,
            ),
            operation_id=event.operation_id,
        ),
        actions=[
            "Inspect destination readiness with system_status(sections=['exports'])."
        ],
    )


def register_export_tools(mcp: FastMCP) -> None:
    """Register the two admitted export write identities.

    ``export_run`` is one discrete delivery event; ``exports_set`` is one
    idempotent destination target-state mutation. Readiness stays on
    ``system_status(sections=['exports'])`` rather than consuming a third slot.
    """
    register(
        mcp,
        export_run,
        "export_run",
        "Publish one canonical bundle or registered report to a named local or "
        "Sheets destination. This is one discrete delivery event, so retries may "
        "create another immutable local artifact. Redaction must be selected for "
        "this run; omission elicits redacted (default) versus unredacted and "
        "refuses when elicitation is unavailable. Returns receipt identity, row "
        "counts, output classes, and checksums, and makes a best-effort record "
        "of that receipt in app.audit_log for later system_audit() recovery — "
        "recording can fail after a successful publish, so treat this response "
        "as the only certain copy; the artifact is permanent — no revert.",
        privacy_actor="export_run",
    )
    register(
        mcp,
        exports_set,
        "exports_set",
        "Assert one named export destination's local or Sheets target state. "
        "state='present' upserts the typed target; state='absent' removes only "
        "MoneyBin configuration and never deletes artifacts, workbooks, or tabs. "
        "Writes app.export_destinations through its audited repository; revert "
        "with system_audit_undo(operation_id=...). Read readiness with "
        "system_status(sections=['exports']).",
        privacy_actor="exports_set",
    )
