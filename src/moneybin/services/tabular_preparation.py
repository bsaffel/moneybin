"""Read-only tabular preparation shared by CLI application and staged previews."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from moneybin.extractors.tabular.column_mapper import MappingResult

from moneybin import error_codes
from moneybin.errors import UserError


def read_tabular_source(
    path: Path,
    *,
    no_size_limit: bool = False,
    format_override: str | None = None,
    delimiter_override: str | None = None,
    encoding_override: str | None = None,
) -> bytes:
    """Enforce the size gate before materializing one exact source snapshot."""
    from moneybin.extractors.tabular.format_detector import detect_format

    format_info = detect_format(
        path,
        no_size_limit=no_size_limit,
        format_override=format_override,
        delimiter_override=delimiter_override,
        encoding_override=encoding_override,
    )
    with path.open("rb") as handle:
        source_bytes = handle.read(format_info.file_size + 1)
    if len(source_bytes) != format_info.file_size:
        raise UserError(
            "The file changed while MoneyBin was preparing its preview. Retry.",
            code=error_codes.IMPORT_PREVIEW_CHANGED,
        )
    return source_bytes


def detect_tabular_mapping(
    df: Any,
    *,
    file_type: str,
    date_format: str | None = None,
    overrides: dict[str, str] | None = None,
    omitted_fields: frozenset[str] = frozenset(),
) -> MappingResult:
    """Use one normalization/detection path before any account/sign metadata."""
    from moneybin.config import get_settings
    from moneybin.extractors.tabular.column_mapper import map_columns
    from moneybin.extractors.tabular.readers import (
        normalize_excel_date_columns_for_detection,
    )

    bands = get_settings().import_.confidence
    detection_df = normalize_excel_date_columns_for_detection(
        df, file_type=file_type, date_format=date_format
    )
    return map_columns(
        detection_df,
        overrides=overrides,
        omitted_fields=omitted_fields,
        t_high=bands.t_high,
        t_med=bands.t_med,
        declared_date_format=date_format,
    )
