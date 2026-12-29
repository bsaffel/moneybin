"""``ImportLogRepo`` — batch-lifecycle bookkeeping over ``app.import_log``.

Both tabular and OFX import paths call these methods to create batches
(``begin_import``), finalize them with row counts (``finalize_import``, or
``mark_failed`` while another error is being raised),
query history (``get_import_history``), and check for prior imports of a
source file (``find_existing_import``). ``open_import``/``close_import``/
``mark_reverted`` cover the callers that don't fit that shape (see their
docstrings).

``app.import_log`` is bookkeeping the import pipeline writes to itself, not
user-editable app state, so it is not a *protected* ``app.*`` table under
``docs/specs/app-integrity-invariant.md`` Invariant 10 — this repo
deliberately does NOT subclass ``BaseRepo``: no paired audit row, no undo
dispatch. It lives under ``repositories/`` anyway, beside ``ImportsRepo``
(which owns the ``app.imports`` labels overlay for the same logical entity),
because "batch-lifecycle bookkeeping over one table" is exactly what every
other repo in this package does — the audit/undo machinery is what a
protected ``app.*`` mutation additionally needs, not what makes a class a
repo. Every write to this table still routes through this file (or
``base.py``/``audit_service.py``/a migration script) — the same caller
allowlist Invariant 10's lint rule enforces for protected tables — because
MB-255 moved the table into ``app``, where the lint derives its protected set
from every ``app.*`` ``TableRef`` and would otherwise flag a raw mutation
written anywhere else (as it did for the two call sites this repo's
``open_import``/``close_import``/``mark_reverted`` methods replaced).

The module is also the single source of truth for which raw tables a given
source_type populates — see ``REVERT_TABLES`` below.
``ImportService.revert_confirmed`` (see ``moneybin/services/import_service.py``)
consults this allowlist; the revert operation itself lives on the service, not
here.
"""

from __future__ import annotations

import json
import logging
import uuid
from dataclasses import dataclass
from typing import Literal, get_args

from moneybin.database import Database
from moneybin.errors import exception_origin
from moneybin.tables import (
    IMPORT_LOG,
    MANUAL_INVESTMENT_TRANSACTIONS,
    MANUAL_TRANSACTIONS,
    OFX_ACCOUNTS,
    OFX_BALANCES,
    OFX_TRANSACTIONS,
    PDF_BALANCES,
    PDF_SEEDS,
    TABULAR_ACCOUNTS,
    TABULAR_TRANSACTIONS,
    TableRef,
)
from moneybin.temporal import format_utc

logger = logging.getLogger(__name__)


_SourceType = Literal[
    "csv", "tsv", "excel", "parquet", "feather", "pipe", "ofx", "manual", "pdf"
]

_IMPORT_HISTORY_COLUMNS = [
    "import_id",
    "source_file",
    "source_type",
    "source_origin",
    "format_name",
    "status",
    "rows_imported",
    "rows_rejected",
    "detection_confidence",
    "started_at",
    "completed_at",
]


# Allowlist mapping source_type → raw tables that carry rows for that type.
# ImportService.plan_revert()/revert_confirmed() consult this to know what to
# count and delete. Adding a new
# format means adding an entry here AND ensuring those tables have an
# import_id column.
_TABULAR_RAW_TABLES = [TABULAR_TRANSACTIONS, TABULAR_ACCOUNTS]
REVERT_TABLES: dict[str, list[TableRef]] = {
    "csv": _TABULAR_RAW_TABLES,
    "tsv": _TABULAR_RAW_TABLES,
    "excel": _TABULAR_RAW_TABLES,
    "parquet": _TABULAR_RAW_TABLES,
    "feather": _TABULAR_RAW_TABLES,
    "pipe": _TABULAR_RAW_TABLES,
    "ofx": [OFX_TRANSACTIONS, OFX_ACCOUNTS, OFX_BALANCES],
    # Manual cash entries and manual investment events share source_type
    # "manual" but write to different raw tables; revert is keyed on import_id
    # and each batch's rows live in exactly one table, so listing both is safe
    # (a cash-only batch deletes 0 investment rows and vice versa).
    "manual": [MANUAL_TRANSACTIONS, MANUAL_INVESTMENT_TRANSACTIONS],
    # A PDF import writes pdf_seeds (not a statement) or the transaction,
    # account and balance tables. All are listed so revert clears whichever the
    # import wrote to. The delete filters by import_id, so non-PDF rows in the
    # tabular tables are never touched.
    "pdf": [PDF_SEEDS, TABULAR_TRANSACTIONS, TABULAR_ACCOUNTS, PDF_BALANCES],
}


ImportOutcome = Literal[
    "imported", "needs_decision", "needs_help", "kept_as_tables", "unsupported"
]
IMPORT_OUTCOMES: tuple[str, ...] = get_args(ImportOutcome)


def _validate_outcome(outcome: str) -> None:
    """Reject a value the table's CHECK would, which upgraded databases lack."""
    if outcome not in IMPORT_OUTCOMES:
        raise ValueError(f"Invalid import outcome: {outcome!r}")


@dataclass(frozen=True)
class ImportHistoryPage:
    """One keyset page bound to an immutable import-history high-water mark."""

    records: list[dict[str, str | int | None]]
    total_count: int
    snapshot_started_at: str | None
    snapshot_import_id: str | None
    has_more: bool


class ImportLogRepo:
    """Batch-lifecycle bookkeeping over ``app.import_log`` (see module docstring)."""

    def __init__(self, db: Database) -> None:
        """Bind to an open Database connection."""
        self._db = db

    def begin_import(
        self,
        *,
        source_file: str,
        source_type: _SourceType,
        source_origin: str,
        account_names: list[str],
        format_name: str | None = None,
        format_source: str | None = None,
        file_sha256: str | None = None,
        source_sheet: str | None = None,
    ) -> str:
        """Create an import_log row in 'importing' state. Returns the new import_id (UUID).

        Args:
            source_file: Absolute path to the imported file.
            source_type: File format marker (csv, ofx, etc.). Must be a key of
                REVERT_TABLES — anything else cannot be reverted.
            source_origin: Format/institution identifier (e.g., 'wells_fargo', 'tiller').
            account_names: List of account names this import touches.
            format_name: Tabular format name if a format matched; None for OFX.
            format_source: How the format was resolved ('built-in', 'saved', 'detected').
                None for OFX.
            file_sha256: Digest of the source file's bytes, from
                ``moneybin.utils.file.file_sha256``. Lets ``find_existing_import``
                recognize the same document under a different path. None only for
                callers with no file on disk.
            source_sheet: Worksheet read from an Excel workbook; None otherwise.

        Returns:
            UUID import_id for this batch.

        Raises:
            ValueError: If source_type is not in REVERT_TABLES.
        """
        if source_type not in REVERT_TABLES:
            raise ValueError(
                f"Unknown source_type {source_type!r}; "
                f"must be one of {sorted(REVERT_TABLES)}"
            )
        import_id = str(uuid.uuid4())
        self._db.execute(
            f"""
            INSERT INTO {IMPORT_LOG.full_name} (
                import_id, source_file, file_sha256, source_sheet, source_type,
                source_origin, format_name, format_source, account_names, status
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'importing')
            """,
            [
                import_id,
                source_file,
                file_sha256,
                source_sheet,
                source_type,
                source_origin,
                format_name,
                format_source,
                json.dumps(account_names),
            ],
        )
        logger.info(f"Created import batch: {import_id[:8]}...")
        return import_id

    def open_import(
        self,
        import_id: str,
        *,
        source_file: str,
        source_type: str,
        source_origin: str,
        account_names: list[str],
        format_name: str | None = None,
        format_source: str | None = None,
    ) -> None:
        """Create an import_log row in 'importing' state under a caller-minted id.

        For callers that mint their own import_id before the row exists and
        whose source_type sits outside REVERT_TABLES — gsheet pulls, whose
        drift-vs-revert lifecycle (``app.gsheet_connections.status``) is
        distinct from the tabular/OFX revert path. Most callers want
        ``begin_import`` instead: it mints the id itself and validates
        source_type against REVERT_TABLES.
        """
        self._db.execute(
            f"""
            INSERT INTO {IMPORT_LOG.full_name} (
                import_id, source_file, source_type, source_origin,
                format_name, format_source, account_names, status
            ) VALUES (?, ?, ?, ?, ?, ?, ?, 'importing')
            """,
            [
                import_id,
                source_file,
                source_type,
                source_origin,
                format_name,
                format_source,
                json.dumps(account_names),
            ],
        )

    def close_import(
        self,
        import_id: str,
        *,
        status: Literal["complete", "failed"],
        rows_imported: int,
        outcome: ImportOutcome,
    ) -> None:
        """Finalize an import_log row opened via ``open_import``.

        Narrower than ``finalize_import``: gsheet pulls carry no
        rejection/format-detection metadata and never close 'partial'.
        """
        _validate_outcome(outcome)
        self._db.execute(
            f"""
            UPDATE {IMPORT_LOG.full_name}
               SET status = ?,
                   rows_imported = ?,
                   outcome = ?,
                   completed_at = CURRENT_TIMESTAMP
             WHERE import_id = ?
            """,
            [status, rows_imported, outcome, import_id],
        )

    def mark_reverted(self, import_id: str) -> None:
        """Stamp an import_log row 'reverted' with a revert timestamp.

        Called by ``ImportService.revert_confirmed`` inside its own
        transaction, after the batch's raw rows have been deleted.
        """
        self._db.execute(
            f"""
            UPDATE {IMPORT_LOG.full_name} SET
                status = 'reverted',
                reverted_at = CURRENT_TIMESTAMP
            WHERE import_id = ?
            """,
            [import_id],
        )

    def mark_reverted_under(self, source_prefix: str) -> None:
        """Stamp every live batch whose ``source_file`` starts with the prefix.

        For the synthetic generator, whose batches share a ``synthetic://`` path
        and whose raw rows it deletes or rewrites as a set.
        """
        self._db.execute(
            f"""
            UPDATE {IMPORT_LOG.full_name} SET
                status = 'reverted',
                reverted_at = CURRENT_TIMESTAMP
            WHERE starts_with(source_file, ?) AND status <> 'reverted'
            """,
            [source_prefix],
        )

    def update_format(
        self,
        import_id: str,
        *,
        format_name: str | None,
        format_source: str | None,
    ) -> None:
        """Backfill the format columns on an in-flight import_log row.

        Tabular imports know the format before calling ``begin_import`` and pass
        it in there. PDFs route AFTER ``begin_import`` so the format is unknown
        at that point — this helper closes the observability gap by stamping
        ``format_name`` and ``format_source`` once the routing decision is in.
        Without it every PDF entry in ``app.import_log`` has NULL format
        columns and users can't tell whether a replay or auto-derive served
        that import.
        """
        self._db.execute(
            f"""
            UPDATE {IMPORT_LOG.full_name}
            SET format_name = ?, format_source = ?
            WHERE import_id = ?
            """,
            [format_name, format_source, import_id],
        )

    def finalize_import(
        self,
        import_id: str,
        *,
        status: Literal["complete", "partial", "failed"],
        rows_total: int,
        rows_imported: int,
        outcome: ImportOutcome,
        rows_rejected: int = 0,
        rows_skipped_trailing: int = 0,
        rejection_details: list[dict[str, str]] | None = None,
        detection_confidence: str | None = None,
        number_format: str | None = None,
        date_format: str | None = None,
        sign_convention: str | None = None,
        balance_validated: bool | None = None,
    ) -> None:
        """Finalize an import batch with status and counts.

        The trailing arguments after rows_skipped_trailing are tabular-specific
        metadata. OFX callers leave them at their defaults (all None / not supplied).
        ``rows_imported`` counts transactions for ``imported`` and table rows for
        ``kept_as_tables``.
        """
        _validate_outcome(outcome)
        self._db.execute(
            f"""
            UPDATE {IMPORT_LOG.full_name} SET
                status = ?,
                outcome = ?,
                rows_total = ?,
                rows_imported = ?,
                rows_rejected = ?,
                rows_skipped_trailing = ?,
                rejection_details = ?,
                detection_confidence = ?,
                number_format = ?,
                date_format = ?,
                sign_convention = ?,
                balance_validated = ?,
                completed_at = CURRENT_TIMESTAMP
            WHERE import_id = ?
            """,
            [
                status,
                outcome,
                rows_total,
                rows_imported,
                rows_rejected,
                rows_skipped_trailing,
                json.dumps(rejection_details) if rejection_details else None,
                detection_confidence,
                number_format,
                date_format,
                sign_convention,
                balance_validated,
                import_id,
            ],
        )
        logger.info(
            f"Import {import_id[:8]}... finalized: {status} "
            f"({rows_imported} imported, {rows_rejected} rejected)"
        )

    def mark_failed(
        self,
        import_id: str,
        *,
        rows_total: int = 0,
        rows_imported: int = 0,
        rows_rejected: int = 0,
        outcome: ImportOutcome = "needs_help",
    ) -> None:
        """Mark a started import ``failed``; the caller re-raises its own error."""
        try:
            self.finalize_import(
                import_id,
                status="failed",
                rows_total=rows_total,
                rows_imported=rows_imported,
                outcome=outcome,
                rows_rejected=rows_rejected,
            )
        except Exception as e:  # must not replace the error being raised
            logger.warning(
                f"finalize_import(failed) raised for import_id={import_id[:8]}...: "
                f"{type(e).__name__} at {exception_origin(e.__cause__ or e)}"
            )

    def get_import_history(
        self,
        *,
        limit: int = 20,
        import_id: str | None = None,
    ) -> list[dict[str, str | int | None]]:
        """Query the import_log. If import_id is given, returns at most one row."""
        if import_id:
            rows = self._db.execute(
                f"""
                SELECT import_id, source_file, source_type, source_origin,
                       format_name, status, rows_imported, rows_rejected,
                       detection_confidence, started_at, completed_at
                FROM {IMPORT_LOG.full_name}
                WHERE import_id = ?
                """,
                [import_id],
            ).fetchall()
        else:
            rows = self._db.execute(
                f"""
                SELECT import_id, source_file, source_type, source_origin,
                       format_name, status, rows_imported, rows_rejected,
                       detection_confidence, started_at, completed_at
                FROM {IMPORT_LOG.full_name}
                ORDER BY started_at DESC
                LIMIT ?
                """,
                [limit],
            ).fetchall()

        return [dict(zip(_IMPORT_HISTORY_COLUMNS, row, strict=True)) for row in rows]

    def get_import_history_page(
        self,
        *,
        limit: int,
        snapshot_started_at: str | None = None,
        snapshot_import_id: str | None = None,
        after_started_at: str | None = None,
        after_import_id: str | None = None,
        snapshot_total: int | None = None,
    ) -> ImportHistoryPage:
        """Read one bounded ``started_at DESC, import_id DESC`` keyset page."""
        if limit < 0:
            raise ValueError("limit must be non-negative")
        if (snapshot_started_at is None) != (snapshot_import_id is None):
            raise ValueError("snapshot fields must be supplied together")
        if (after_started_at is None) != (after_import_id is None):
            raise ValueError("after fields must be supplied together")
        if snapshot_total is not None and snapshot_total < 0:
            raise ValueError("snapshot_total must be non-negative")

        if snapshot_started_at is None:
            head = self._db.execute(
                f"""
                SELECT started_at, import_id
                FROM {IMPORT_LOG.full_name}
                ORDER BY started_at DESC, import_id DESC
                LIMIT 1
                """  # TableRef constant
            ).fetchone()
            if head is None:
                return ImportHistoryPage(
                    records=[],
                    total_count=0,
                    snapshot_started_at=None,
                    snapshot_import_id=None,
                    has_more=False,
                )
            snapshot_started_at = format_utc(head[0])
            snapshot_import_id = str(head[1])

        if snapshot_total is None:
            count_row = self._db.execute(
                f"""
                SELECT COUNT(*)
                FROM {IMPORT_LOG.full_name}
                WHERE started_at < CAST(? AS TIMESTAMPTZ)
                   OR (started_at = CAST(? AS TIMESTAMPTZ) AND import_id <= ?)
                """,  # TableRef constant + parameterized keyset bound
                [snapshot_started_at, snapshot_started_at, snapshot_import_id],
            ).fetchone()
            snapshot_total = int(count_row[0]) if count_row is not None else 0

        rows = self._db.execute(
            f"""
                SELECT import_id, source_file, source_type, source_origin,
                       format_name, status, rows_imported, rows_rejected,
                       detection_confidence, started_at, completed_at
                FROM {IMPORT_LOG.full_name}
                WHERE (
                       started_at < CAST(? AS TIMESTAMPTZ)
                   OR (started_at = CAST(? AS TIMESTAMPTZ) AND import_id <= ?)
                )
                  AND (
                       CAST(? AS TIMESTAMPTZ) IS NULL
                    OR started_at < CAST(? AS TIMESTAMPTZ)
                    OR (started_at = CAST(? AS TIMESTAMPTZ) AND import_id < ?)
                  )
                ORDER BY started_at DESC, import_id DESC
                LIMIT ?
                """,  # TableRef constant + parameterized snapshot head
            [
                snapshot_started_at,
                snapshot_started_at,
                snapshot_import_id,
                after_started_at,
                after_started_at,
                after_started_at,
                after_import_id,
                limit + 1,
            ],
        ).fetchall()
        page_rows = rows[:limit]
        return ImportHistoryPage(
            records=[
                dict(zip(_IMPORT_HISTORY_COLUMNS, row, strict=True))
                for row in page_rows
            ],
            total_count=snapshot_total,
            snapshot_started_at=snapshot_started_at,
            snapshot_import_id=snapshot_import_id,
            has_more=len(rows) > limit,
        )

    def get_source_outcomes(
        self, source_files: tuple[str, str]
    ) -> dict[str, tuple[ImportOutcome | None, int]]:
        """Map each import_id logged for either path spelling to (outcome, rows)."""
        rows = self._db.execute(
            f"""
            SELECT import_id, outcome, rows_imported
            FROM {IMPORT_LOG.full_name}
            WHERE source_file IN (?, ?)
            """,
            list(source_files),
        ).fetchall()
        return {row[0]: (row[1], row[2] or 0) for row in rows}

    def find_existing_import(
        self,
        source_file: str,
        *,
        file_sha256: str | None = None,
        source_sheet: str | None = None,
    ) -> tuple[str, str] | None:
        """Return (import_id, status) for the most recent live batch, or None.

        Matches on the file's content digest, so a second download saved as
        ``statement (1).pdf`` and a statement filed out of Downloads are both
        recognized as the document they already are.

        Path matching is scoped to rows that carry no digest — batches imported
        before ``file_sha256`` existed, which cannot be re-derived because their
        source file may be long gone. Once a row has a real digest, content alone
        identifies it: reusing one filename across months is ordinary, and matching
        such a row on path would reject a genuinely new statement as already
        imported.

        That fallback retires per path. Nothing backfills a legacy NULL — a
        ``--force`` re-import writes a new digest-backed row *beside* the legacy one
        — so left live it would answer for its path forever and reject every later
        statement saved to a reused download target. A digest-backed batch at the
        same path means content is available there, which subsumes it.

        A NULL is a wildcard in neither direction: a caller with no digest never
        collapses two legacy rows at different paths.

        ``source_sheet`` narrows a digest match to one worksheet, since a workbook
        can hold several and an import reads one. ``""`` matches a batch that
        recorded none; None matches any.

        Excludes 'reverted' and 'failed' rows. Returns 'importing' batches too
        so callers can distinguish a successful prior import from a crashed
        in-progress one in their error messages.
        """
        row = self._db.execute(
            f"""
            SELECT import_id, status
            FROM {IMPORT_LOG.full_name}
            WHERE (
                    (
                      source_file = ?
                      AND file_sha256 IS NULL
                      AND NOT EXISTS (
                        SELECT 1
                        FROM {IMPORT_LOG.full_name} AS digested
                        WHERE digested.source_file = ?
                          AND NOT digested.file_sha256 IS NULL
                          AND digested.status NOT IN ('reverted', 'failed')
                      )
                    )
                 OR (
                      ? IS NOT NULL
                      AND file_sha256 = ?
                      AND (? IS NULL OR COALESCE(source_sheet, '') = ?)
                    )
              )
              AND status NOT IN ('reverted', 'failed')
            ORDER BY started_at DESC
            LIMIT 1
            """,
            [
                source_file,
                source_file,
                file_sha256,
                file_sha256,
                source_sheet,
                source_sheet,
            ],
        ).fetchone()
        if row is None:
            return None
        return (row[0], row[1])
