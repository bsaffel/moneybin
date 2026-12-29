"""Adapters that project import results and stored formats into typed payload rows.

`moneybin import formats list` and `import_status(sections=["formats"])` answer the
same question and now return the same rows, so the projection lives once here
rather than being spelled twice with drifting field names.

Pure: no I/O, no side-effects.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, cast

from moneybin import error_codes
from moneybin.errors import UserError
from moneybin.privacy.payloads.imports import (
    ImportCreatedAccount,
    ImportFormatDetail,
    ImportFormatRow,
    ImportPdfFormatDetail,
    ImportPdfFormatRow,
)
from moneybin.temporal import format_utc

if TYPE_CHECKING:
    from collections.abc import Container, Mapping, Sequence
    from datetime import datetime

    from moneybin.extractors.tabular.formats import TabularFormat
    from moneybin.repositories.pdf_formats_repo import PdfFormat
    from moneybin.services.import_service import CreatedAccount


_REVERT_FAILURE_CODES = {
    "not_found": error_codes.IMPORT_REVERT_NOT_FOUND,
    "already_reverted": error_codes.IMPORT_REVERT_ALREADY_REVERTED,
    "unsupported": error_codes.IMPORT_REVERT_UNSUPPORTED,
    "superseded": error_codes.IMPORT_REVERT_SUPERSEDED,
}


def import_revert_error(result: Mapping[str, str | int]) -> UserError:
    """The refusal for an import that a revert left as it was."""
    status = str(result.get("status"))
    return UserError(
        str(result.get("reason") or f"Cannot revert (status={status})"),
        code=_REVERT_FAILURE_CODES.get(status, error_codes.IMPORT_REVERT_UNSUPPORTED),
    )


def _iso_timestamp(value: datetime | None) -> str | None:
    """Emit the stored instant in canonical UTC, or None when never used."""
    return None if value is None else format_utc(value)


def tabular_format_row(
    fmt: TabularFormat, *, builtin: Container[str]
) -> ImportFormatRow:
    """Project one tabular format for the catalogue listing.

    ``builtin`` is the set of shipped format names, so ``source`` distinguishes
    a format MoneyBin ships from one the user saved — the field a caller needs
    before deciding whether deleting it is safe.
    """
    return ImportFormatRow(
        name=fmt.name,
        institution_name=fmt.institution_name,
        file_type=fmt.file_type,
        sign_convention=fmt.sign_convention,
        date_format=fmt.date_format,
        number_format=fmt.number_format,
        multi_account=fmt.multi_account,
        header_signature=fmt.header_signature,
        source="builtin" if fmt.name in builtin else "user",
    )


def pdf_format_row(pdf_format: PdfFormat) -> ImportPdfFormatRow:
    """Project one saved PDF format for the catalogue listing."""
    return ImportPdfFormatRow(
        name=pdf_format.name,
        institution_name=pdf_format.institution_name,
        document_kind=pdf_format.document_kind,
        routing=pdf_format.routing,
        front_end=pdf_format.front_end,
        version=pdf_format.version,
        times_used=pdf_format.times_used,
        last_used_at=_iso_timestamp(pdf_format.last_used_at),
    )


def tabular_format_detail(fmt: TabularFormat) -> ImportFormatDetail:
    """Project everything stored about one tabular format."""
    return ImportFormatDetail(
        name=fmt.name,
        institution_name=fmt.institution_name,
        file_type=fmt.file_type,
        delimiter=fmt.delimiter,
        encoding=fmt.encoding,
        skip_rows=fmt.skip_rows,
        sheet=fmt.sheet,
        sign_convention=fmt.sign_convention,
        date_format=fmt.date_format,
        number_format=fmt.number_format,
        multi_account=fmt.multi_account,
        header_signature=fmt.header_signature,
        field_mapping=dict(fmt.field_mapping),
        skip_trailing_patterns=fmt.skip_trailing_patterns,
    )


def pdf_format_detail(pdf_format: PdfFormat) -> ImportPdfFormatDetail:
    """Project everything stored about one PDF format, recipe included."""
    return ImportPdfFormatDetail(
        name=pdf_format.name,
        institution_name=pdf_format.institution_name,
        document_kind=pdf_format.document_kind,
        routing=pdf_format.routing,
        front_end=pdf_format.front_end,
        sign_convention=pdf_format.sign_convention,
        date_format=pdf_format.date_format,
        number_format=pdf_format.number_format,
        version=pdf_format.version,
        times_used=pdf_format.times_used,
        last_used_at=_iso_timestamp(pdf_format.last_used_at),
        source=pdf_format.source,
        extraction_recipe=cast("dict[str, Any] | None", pdf_format.extraction_recipe),
    )


def created_account_rows(
    accounts: Sequence[CreatedAccount],
) -> list[ImportCreatedAccount]:
    """Project the accounts an import minted into the typed envelope rows."""
    return [
        ImportCreatedAccount(
            account_id=a.account_id,
            account_name=a.account_name,
            currency_code=a.currency_code,
        )
        for a in accounts
    ]
