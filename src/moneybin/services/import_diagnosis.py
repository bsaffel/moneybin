"""Why a file needs help, and what the person can do about it.

One diagnosis builder and one choices builder for every import surface
(smart-import-recovery.md Requirements 12 to 15). Everything here is a number or
a value from a list in this file or ``recipe.UnplacedCause``: never text from the
file, a file name or an exception message.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Literal, cast, get_args

from moneybin.extractors.pdf.recipe import (
    UnplacedCause,
    UnplacedRow,
    describe_unplaced,
)
from moneybin.services.import_next_steps import ImportStep

Stage = Literal["text", "table", "dates", "amounts", "balances"]
ReasonCode = Literal[
    # PDF routing reasons (extractors/pdf/routing.py)
    "low_confidence",
    "no_transaction_table",
    "transaction_table_underivable",
    "reconciliation_failed",
    "replay_reconciliation_failed",
    "metadata_incomplete",
    "no_rows",
    "unsupported_number_format",
    # Every file type
    "file_not_found",
    "file_not_opened",
    "file_unreadable",
    "password_protected",
    "date_format_mismatch",
    "rows_rejected",
    "transform_failed",
    "balances_only",
    "load_failed",
    "import_refused",
    "unrecognized",
]

# The stage is None when reading the file is not what failed.
_REASONS: dict[ReasonCode, tuple[Stage | None, str]] = {
    "low_confidence": ("table", "The transaction table could not be read reliably"),
    "no_transaction_table": (
        "table",
        "This looks like a statement, but no transaction table was found",
    ),
    "transaction_table_underivable": (
        "table",
        "The columns of the transaction table could not be worked out",
    ),
    "reconciliation_failed": (
        "balances",
        "The transactions do not add up to the change in the balance",
    ),
    "replay_reconciliation_failed": (
        "balances",
        "The saved layout no longer adds up to the change in the balance",
    ),
    "metadata_incomplete": (
        "balances",
        "The opening or closing balance was not found, so nothing could be checked",
    ),
    "no_rows": ("table", "No transaction rows were found"),
    "unsupported_number_format": (
        "amounts",
        "The amounts use a number format MoneyBin does not read yet",
    ),
    "file_not_found": (
        "text",
        "There is no file at this path. Check the spelling, then try again",
    ),
    "file_not_opened": ("text", "The file could not be opened"),
    "file_unreadable": ("text", "The file is damaged or not in the format it claims"),
    "password_protected": (
        "text",
        "The file is protected by a password, so it could not be read",
    ),
    "date_format_mismatch": (
        "dates",
        "Most dates do not match the date format this import used",
    ),
    "rows_rejected": ("table", "No row had a date and an amount that could be read"),
    "transform_failed": ("table", "The rows could not be turned into transactions"),
    "balances_only": ("table", "The file has accounts or balances but no transactions"),
    "load_failed": (None, "The file was read, but saving its rows failed"),
    "import_refused": (
        None,
        "MoneyBin stopped before loading this file",
    ),
    "unrecognized": (None, "MoneyBin could not read this file"),
}

CAUSE_STAGES: dict[UnplacedCause, Stage] = {
    "more columns than the layout has": "table",
    "fewer columns than the layout has": "table",
    "cut off where the layout ends the table": "table",
    "a value does not match the layout": "table",
    "no year on the date, and no statement period was found": "dates",
    "the date does not fit the statement period": "dates",
    "the line took too long to read": "table",
    "the date could not be read": "dates",
    "the amount could not be read": "amounts",
}

# Routing found a transaction table but could not finish it, so an AI-written
# layout may work. The other PDF reasons have no table, or a layout cannot fix them.
BRIDGE_ELIGIBLE_REASONS: frozenset[str] = frozenset({
    "low_confidence",
    "replay_reconciliation_failed",
    "reconciliation_failed",
    "metadata_incomplete",
    "transaction_table_underivable",
})

# Another copy of the file would stop at the same place.
_NO_DOWNLOAD: frozenset[ReasonCode] = frozenset({
    "file_not_found",
    "file_not_opened",
    "load_failed",
    "import_refused",
})

# ``rows_not_placed`` still counts every row past this.
_MAX_ROWS_LISTED = 50


@dataclass(frozen=True)
class ImportDiagnosis:
    """Why one file needs help. Build with ``diagnose``."""

    reason: ReasonCode
    stage: Stage | None
    unplaced: tuple[UnplacedRow, ...] = ()
    rows_read: int | None = None
    """None when reading stopped before rows were counted."""
    balances_found: bool | None = None
    """None when the balances were never looked for."""
    nothing_saved: bool = False
    """True when the attempt only read the file, or was rolled back."""

    @property
    def summary(self) -> str:
        """The reason as one sentence, naming the unplaced rows if there are any."""
        if self.unplaced and self.rows_read is not None:
            return f"{describe_unplaced(self.unplaced, self.rows_read)}."
        return f"{_REASONS[self.reason][1]}."

    @property
    def saved(self) -> str:
        """What the attempt left behind, as one sentence."""
        if self.nothing_saved:
            return "Nothing was imported."
        if self.reason == "balances_only":
            if self.balances_found:
                return "The accounts and balances were saved."
            return "The accounts were saved."
        if self.reason == "load_failed":
            return "Some of it may have been saved; see 'moneybin import history'."
        # The accounts the file names are saved before its rows are.
        if self.reason in ("rows_rejected", "transform_failed"):
            return "No transactions were imported."
        return "Nothing was imported."

    def to_dict(self) -> dict[str, Any]:
        """The JSON form."""
        return {
            "reason": self.reason,
            "stage": self.stage,
            "summary": self.summary,
            "rows_read": self.rows_read,
            "rows_not_placed": (None if self.rows_read is None else len(self.unplaced)),
            "balances_found": self.balances_found,
            "rows": [
                {"row": row.line, "cause": row.cause}
                if row.page is None
                else {"page": row.page, "line": row.line, "cause": row.cause}
                for row in self.unplaced[:_MAX_ROWS_LISTED]
            ],
        }


def diagnose(
    reason: str,
    *,
    unplaced: tuple[UnplacedRow, ...] = (),
    rows_read: int | None = None,
    balances_found: bool | None = None,
) -> ImportDiagnosis:
    """Build a diagnosis; a reason outside the list becomes ``unrecognized``."""
    known = reason in get_args(ReasonCode)
    code = cast(ReasonCode, reason) if known else "unrecognized"
    stage = _REASONS[code][0]
    if unplaced:
        stages: set[Stage] = {CAUSE_STAGES[row.cause] for row in unplaced}
        stage = stages.pop() if len(stages) == 1 else "table"
    return ImportDiagnosis(code, stage, unplaced, rows_read, balances_found)


_ATTRIBUTE = "import_diagnosis"


def attach_diagnosis(exc: BaseException, diagnosis: ImportDiagnosis) -> None:
    """Put a diagnosis on an error, whatever class it is, for surfaces to read."""
    setattr(exc, _ATTRIBUTE, diagnosis)


def attached_diagnosis(exc: BaseException) -> ImportDiagnosis | None:
    """The diagnosis the raise site put on an error, if it did."""
    return getattr(exc, _ATTRIBUTE, None)


@dataclass(frozen=True)
class ImportChoice:
    """One thing the person can do next. MoneyBin never picks one."""

    kind: Literal["unlock", "download", "ai_help", "leave"]
    step: ImportStep


def choices_for(
    diagnosis: ImportDiagnosis,
    path: str,
    file_type: str,
    *,
    attempted: bool = True,
    ai_layout_rejected: bool = False,
) -> tuple[ImportChoice, ...]:
    """The choices that apply to this file, in the order to offer them.

    ``attempted`` is False for a diagnosis alone, which saved nothing.
    ``ai_layout_rejected`` keeps AI help on offer: a revised layout can fix it.
    """
    if diagnosis.reason == "file_not_found":
        return ()
    choices: list[ImportChoice] = []
    if diagnosis.reason == "password_protected":
        choices.append(
            ImportChoice(
                "unlock",
                ImportStep(
                    "Open the file, save a copy without the password, then import "
                    "the copy",
                    ("import", "files", "UNLOCKED_FILE"),
                ),
            )
        )
    if diagnosis.reason not in _NO_DOWNLOAD:
        if diagnosis.reason == "balances_only":
            text = (
                "If you expected transactions, download a period that has some, "
                "then import it"
            )
        elif file_type == "pdf":
            text = "Download a CSV or OFX file from your institution, then import it"
        else:
            other = "a CSV" if file_type == "ofx" else "an OFX"
            text = (
                f"Download the file again, or {other} file instead, from your "
                "institution, then import it"
            )
        choices.append(
            ImportChoice(
                "download", ImportStep(text, ("import", "files", "DOWNLOADED_FILE"))
            )
        )
    if file_type == "pdf" and (
        ai_layout_rejected or diagnosis.reason in BRIDGE_ELIGIBLE_REASONS
    ):
        choices.append(
            ImportChoice(
                "ai_help",
                ImportStep(
                    "Use AI help (sends this statement, with its names, transactions "
                    "and balances, to your AI app after you agree)",
                    ("import", "preview", path),
                ),
            )
        )
    leave = (
        "Leave it; nothing from this file is written"
        if not attempted or diagnosis.saved == "Nothing was imported."
        else "Leave it; what was saved stays"
    )
    choices.append(ImportChoice("leave", ImportStep(leave)))
    return tuple(choices)
