"""TabularFormat model and format loading/persistence.

Formats describe how to read a specific institution's tabular export:
column mapping, date format, sign convention, delimiter, etc. Built-in
formats ship as YAML files; user formats are stored in the database.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import TYPE_CHECKING, Literal, cast, get_args

import yaml
from pydantic import BaseModel

from moneybin.errors import exception_origin
from moneybin.tables import TABULAR_FORMATS

if TYPE_CHECKING:
    from moneybin.database import Database

logger = logging.getLogger(__name__)

_BUILTIN_FORMATS_DIR = (
    Path(__file__).resolve().parent.parent.parent / "data" / "tabular_formats"
)

SignConventionType = Literal[
    "negative_is_expense", "negative_is_income", "split_debit_credit"
]
NumberFormatType = Literal["us", "european", "swiss_french", "zero_decimal"]
ConfidenceType = Literal["high", "medium", "low"]

# The tabular schema's only date-typed destination fields (raw_tabular_
# transactions.sql declares exactly these two as DATE). Lives here rather
# than in readers.py so a polars-free caller (import_confirmation.py) can
# import it without pulling polars into the CLI cold-start path — readers.py
# re-exports nothing; every importer names this module directly.
DATE_TYPED_TABULAR_FIELDS: tuple[str, ...] = ("transaction_date", "post_date")


class TabularFormat(BaseModel, frozen=True):
    """Column mapping for a specific institution's tabular export format.

    Immutable (frozen) for safety — create a new instance to modify.
    """

    name: str
    """Machine identifier, e.g. ``chase_credit``."""

    institution_name: str
    """Human-readable institution name, e.g. ``Chase``."""

    file_type: str = "auto"
    """Expected file type: csv, tsv, xlsx, parquet, feather, pipe, or auto."""

    delimiter: str | None = None
    """Explicit delimiter for text formats; None = auto-detect."""

    encoding: str = "utf-8"
    """Character encoding for text formats."""

    skip_rows: int = 0
    """Non-data rows to skip before the header row.

    ``0`` means "detect" — ``resolve_read_settings`` treats it as no opinion
    and lets header detection run. No writer currently sets a non-zero value;
    see the comment beside the auto-save's ``TabularFormat(...)`` in
    ``import_service.py`` for why that is deliberate.
    """

    sheet: str | None = None
    """Excel sheet name; None = auto-select largest."""

    header_signature: list[str]
    """Column names that fingerprint this format (case-insensitive subset)."""

    field_mapping: dict[str, str]
    """Destination field → source column name mapping."""

    sign_convention: SignConventionType
    """How amounts are represented in the source."""

    date_format: str
    """strftime format string for date parsing."""

    number_format: NumberFormatType = "us"
    """Number convention: us, european, swiss_french, zero_decimal."""

    skip_trailing_patterns: list[str] | None = None
    """Regex patterns for trailing junk rows. None = use defaults."""

    multi_account: bool = False
    """Whether this format has per-row account identification."""

    source: str = "detected"
    """How created: detected, manual, built-in-override."""

    times_used: int = 0
    """Successful import count."""

    last_used_at: str | None = None
    """Timestamp of last successful import."""

    def matches_headers(self, file_headers: list[str]) -> bool:
        """Check if a file's headers match this format's signature.

        Case-insensitive subset match: every header in the signature must
        appear in the file's headers.

        Args:
            file_headers: Column headers from the source file.

        Returns:
            True if signature is a subset of file_headers.
        """
        normalized_file = {h.strip().lower() for h in file_headers}
        return all(
            sig.strip().lower() in normalized_file for sig in self.header_signature
        )

    def to_yaml(self, path: Path) -> None:
        """Serialize this format to a YAML file.

        Args:
            path: File path to write.
        """
        data = self.model_dump(
            exclude={"times_used", "last_used_at", "source"},
            exclude_none=True,
        )
        # Convert file_type 'auto' default to omit from YAML
        if data.get("file_type") == "auto":
            data.pop("file_type", None)
        with open(path, "w") as f:
            yaml.dump(data, f, default_flow_style=False, sort_keys=False)

    @classmethod
    def from_yaml(cls, path: Path) -> TabularFormat:
        """Load a format from a YAML file.

        Args:
            path: Path to YAML file.

        Returns:
            TabularFormat instance.
        """
        with open(path) as f:
            data = yaml.safe_load(f)
        # YAML files use 'format' key for file_type (legacy compat)
        if "format" in data and "file_type" not in data:
            data["file_type"] = data.pop("format")
        return cls(**data)


@dataclass(frozen=True, slots=True)
class EffectiveReadSettings:
    """What a matched format contributes to a read, resolved against CLI flags.

    Every command that reads a tabular file has to resolve the same eight
    values, and each one it skips is a way for a preview to disagree with the
    import it previews: a format naming an Excel sheet reads a different sheet
    when `sheet` is dropped, and a format with `skip_rows` finds a different
    header. Two hand-written copies of this resolution drifted apart exactly
    that way, so it lives here, beside the format the values come from.
    """

    format_override: str | None
    delimiter: str | None
    encoding: str | None
    sheet: str | None
    skip_rows: int | None
    skip_trailing_patterns: list[str] | None
    date_format: str | None
    number_format: NumberFormatType | None


def resolve_read_settings(
    matched_format: TabularFormat | None,
    *,
    delimiter: str | None = None,
    encoding: str | None = None,
    sheet: str | None = None,
    date_format: str | None = None,
    number_format: str | None = None,
) -> EffectiveReadSettings:
    """Resolve a caller's read flags against a matched format's own settings.

    An explicit flag always outranks the format. A `file_type` of ``"auto"``
    and a `skip_rows` of 0 are the model's "no opinion" defaults, so both
    resolve to ``None`` and leave detection to run.

    `number_format` is validated here, unlike the other flags: it is a
    `Literal` and callers may pass a raw, unvalidated string (the tabular
    import service accepts one ahead of its own later validation). An invalid
    value is treated as absent — falling through to the format's own
    (already-valid) value — rather than raised, so this resolver never turns
    a bad flag into an exception the caller didn't ask for. A format's own
    `number_format` is a validated Pydantic model field and needs no such
    check.
    """
    return EffectiveReadSettings(
        format_override=(
            matched_format.file_type
            if matched_format and matched_format.file_type != "auto"
            else None
        ),
        delimiter=delimiter or (matched_format.delimiter if matched_format else None),
        encoding=encoding or (matched_format.encoding if matched_format else None),
        sheet=sheet or (matched_format.sheet if matched_format else None),
        skip_rows=(
            matched_format.skip_rows
            if matched_format and matched_format.skip_rows
            else None
        ),
        skip_trailing_patterns=(
            matched_format.skip_trailing_patterns if matched_format else None
        ),
        date_format=date_format
        or (matched_format.date_format if matched_format else None),
        number_format=(
            cast(NumberFormatType, number_format)
            if number_format in get_args(NumberFormatType)
            else (matched_format.number_format if matched_format else None)
        ),
    )


@lru_cache(maxsize=1)
def load_builtin_formats() -> dict[str, TabularFormat]:
    """Load all built-in format YAML files.

    Returns:
        Dict mapping format name to TabularFormat instance.
    """
    formats: dict[str, TabularFormat] = {}
    if not _BUILTIN_FORMATS_DIR.exists():
        logger.warning(f"Built-in formats directory not found: {_BUILTIN_FORMATS_DIR}")
        return formats

    for yaml_path in sorted(_BUILTIN_FORMATS_DIR.glob("*.yaml")):
        try:
            fmt = TabularFormat.from_yaml(yaml_path)
            formats[fmt.name] = fmt
            logger.debug(f"Loaded built-in format: {fmt.name}")
        except (yaml.YAMLError, OSError, ValueError):
            logger.warning(f"Failed to load format: {yaml_path}", exc_info=True)

    return formats


def save_format_to_db(
    db: Database,
    fmt: TabularFormat,
    *,
    actor: str,
    in_outer_txn: bool = False,
) -> None:
    """Persist a TabularFormat to ``app.tabular_formats`` (audited via the repo).

    Delegates to ``TabularFormatsRepo.set`` — the idempotent upsert (INSERT OR
    REPLACE on ``name``) that pairs the write with an ``app.audit_log`` row in
    one transaction (Invariant 10). Re-saving a format with the same name
    updates all fields in place.

    Args:
        db: Active Database connection.
        fmt: Format to persist.
        actor: Audit actor for the write (e.g. ``"system"`` for an auto-detected
            format saved during import, ``"cli"``/``"mcp"`` for an explicit save).
        in_outer_txn: Join a transaction already owned by the caller.
    """
    # deferred to avoid a runtime database import in this loader module
    from moneybin.repositories.tabular_formats_repo import (
        TabularFormatsRepo,
    )

    TabularFormatsRepo(db).set(
        name=fmt.name,
        institution_name=fmt.institution_name,
        file_type=fmt.file_type,
        delimiter=fmt.delimiter,
        encoding=fmt.encoding,
        skip_rows=fmt.skip_rows,
        sheet=fmt.sheet,
        header_signature=fmt.header_signature,
        field_mapping=fmt.field_mapping,
        sign_convention=fmt.sign_convention,
        date_format=fmt.date_format,
        number_format=fmt.number_format,
        skip_trailing_patterns=fmt.skip_trailing_patterns,
        multi_account=fmt.multi_account,
        source=fmt.source,
        times_used=fmt.times_used,
        last_used_at=fmt.last_used_at,
        actor=actor,
        in_outer_txn=in_outer_txn,
    )
    logger.debug(f"Saved format to DB: {fmt.name}")


def load_formats_from_db(db: Database) -> dict[str, TabularFormat]:
    """Load all user-saved formats from app.tabular_formats.

    Args:
        db: Active Database connection.

    Returns:
        Dict mapping format name to TabularFormat. Returns empty dict if
        the table does not exist yet or contains no rows.
    """
    try:
        rows = db.execute(
            f"""
            SELECT
                name, institution_name, file_type, delimiter, encoding,
                skip_rows, sheet, header_signature, field_mapping,
                sign_convention, date_format, number_format,
                skip_trailing_patterns, multi_account, source,
                times_used, last_used_at
            FROM {TABULAR_FORMATS.full_name}
            ORDER BY name
            """  # noqa: S608  # TABULAR_FORMATS is a TableRef constant
        ).fetchall()
    except Exception:  # table may not exist before first migration
        logger.debug("app.tabular_formats not available; returning empty format set")
        return {}

    formats: dict[str, TabularFormat] = {}
    for row in rows:
        (
            name,
            institution_name,
            file_type,
            delimiter,
            encoding,
            skip_rows,
            sheet,
            header_signature_raw,
            field_mapping_raw,
            sign_convention,
            date_format,
            number_format,
            skip_trailing_raw,
            multi_account,
            source,
            times_used,
            last_used_at,
        ) = row
        try:
            fmt = TabularFormat(
                name=name,
                institution_name=institution_name,
                file_type=file_type,
                delimiter=delimiter,
                encoding=encoding,
                skip_rows=skip_rows,
                sheet=sheet,
                header_signature=json.loads(header_signature_raw),
                field_mapping=json.loads(field_mapping_raw),
                sign_convention=sign_convention,
                date_format=date_format,
                number_format=number_format,
                skip_trailing_patterns=json.loads(skip_trailing_raw)
                if skip_trailing_raw is not None
                else None,
                multi_account=bool(multi_account),
                source=source,
                times_used=times_used or 0,
                last_used_at=str(last_used_at) if last_used_at is not None else None,
            )
            formats[fmt.name] = fmt
        except (ValueError, TypeError) as e:
            # A validation error quotes the row, which may hold header cells.
            logger.warning(
                f"Skipping malformed DB format row: {name!r}: "
                f"{type(e).__name__} at {exception_origin(e)}"
            )

    logger.debug(f"Loaded {len(formats)} format(s) from DB")
    return formats


def delete_format_from_db(db: Database, name: str, *, actor: str) -> bool:
    """Delete a user-saved format by name (audited via the repo).

    Delegates to ``TabularFormatsRepo.delete``, which captures the full prior
    row in the paired ``app.audit_log`` entry (Invariant 10).

    Args:
        db: Active Database connection.
        name: Format name to delete.
        actor: Audit actor for the write (e.g. ``"cli"``).

    Returns:
        True if the format was found and deleted, False if not found.
    """
    # deferred to avoid a runtime database import in this loader module
    from moneybin.repositories.tabular_formats_repo import (
        TabularFormatsRepo,
    )

    event = TabularFormatsRepo(db).delete(name, actor=actor)
    if event is None:
        return False
    logger.debug(f"Deleted format from DB: {name!r}")
    return True


def merge_formats(
    builtins: dict[str, TabularFormat],
    user_formats: dict[str, TabularFormat],
) -> dict[str, TabularFormat]:
    """Merge built-in and user-defined formats, with user formats taking priority.

    Args:
        builtins: Formats loaded from built-in YAML files.
        user_formats: Formats loaded from the database.

    Returns:
        Combined dict where user_formats override builtins on name collision.
    """
    return {**builtins, **user_formats}
