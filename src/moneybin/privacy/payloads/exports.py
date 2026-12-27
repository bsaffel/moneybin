"""Typed payloads shared by the export CLI commands and MCP tools."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Annotated, Literal

from moneybin.privacy.taxonomy import DataClass
from moneybin.protocol.row_set import NO_ROW_SET, row_set

if TYPE_CHECKING:
    from moneybin.exports.models import ExportReceipt


@dataclass(frozen=True, slots=True)
class ExportDestinationOutput:
    """Privacy-classified destination identity in an export receipt."""

    destination_id: Annotated[str | None, DataClass.RECORD_ID]
    name: Annotated[str, DataClass.USER_NOTE]
    kind: Annotated[Literal["local", "sheets"], DataClass.TXN_TYPE]
    local_path: Annotated[str | None, DataClass.RECORD_ID]


@dataclass(frozen=True, slots=True)
class ExportReceiptOutput:
    """Transport projection of a completed export receipt."""

    subject: Annotated[dict[str, object], DataClass.USER_NOTE]
    format: Annotated[Literal["csv", "parquet", "xlsx", "sheets"], DataClass.TXN_TYPE]
    redaction_mode: Annotated[Literal["redacted", "unredacted"], DataClass.TXN_TYPE]
    destination: ExportDestinationOutput
    artifact_path: Annotated[str | None, DataClass.USER_NOTE]
    compressed_artifact_path: Annotated[str | None, DataClass.USER_NOTE]
    sheets_identity: Annotated[str | None, DataClass.RECORD_ID]
    row_counts: Annotated[dict[str, int], DataClass.AGGREGATE]
    output_classes: Annotated[dict[str, dict[str, str]], DataClass.AGGREGATE]
    checksums: Annotated[dict[str, str], DataClass.RECORD_ID]
    export_id: Annotated[str, DataClass.RECORD_ID]

    @classmethod
    def from_receipt(cls, receipt: ExportReceipt) -> ExportReceiptOutput:
        """Project a service receipt, with every path absolute."""
        return cls(
            subject=dict(receipt.subject),
            format=receipt.format,
            redaction_mode=receipt.redaction_mode,
            destination=ExportDestinationOutput(
                destination_id=receipt.destination.destination_id,
                name=receipt.destination.name,
                kind=receipt.destination.kind,
                local_path=(
                    str(receipt.destination.local_path.resolve())
                    if receipt.destination.local_path is not None
                    else None
                ),
            ),
            artifact_path=(
                str(receipt.artifact_path.resolve())
                if receipt.artifact_path is not None
                else None
            ),
            compressed_artifact_path=(
                str(receipt.compressed_artifact_path.resolve())
                if receipt.compressed_artifact_path is not None
                else None
            ),
            sheets_identity=receipt.sheets_identity,
            row_counts=dict(receipt.row_counts),
            output_classes={
                table: dict(classes)
                for table, classes in receipt.output_classes.items()
            },
            checksums=dict(receipt.checksums),
            export_id=receipt.export_id,
        )


@row_set(NO_ROW_SET)
@dataclass(frozen=True, slots=True)
class ExportDestinationStatusOutput:
    """One saved export destination without a Sheets source identity.

    ``reasons`` explains why this one destination is not ready; it is an
    attribute of the destination, not a collection the payload returns.
    """

    destination_id: Annotated[str | None, DataClass.RECORD_ID]
    name: Annotated[str, DataClass.USER_NOTE]
    kind: Annotated[Literal["local", "sheets"], DataClass.TXN_TYPE]
    local_path: Annotated[str | None, DataClass.RECORD_ID]
    ready: Annotated[bool, DataClass.TXN_TYPE]
    write_capable: Annotated[bool, DataClass.TXN_TYPE]
    reasons: Annotated[list[str], DataClass.TXN_TYPE]


@row_set("destinations")
@dataclass(frozen=True, slots=True)
class ExportDestinationsOutput:
    """Typed wrapper retaining destination privacy metadata in JSON mode."""

    destinations: list[ExportDestinationStatusOutput]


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
