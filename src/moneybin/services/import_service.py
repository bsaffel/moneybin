"""Unified import service for financial data files.

This service handles the full import pipeline: detect file type, extract
data, load to raw tables, and run SQLMesh transforms. Both CLI commands and
MCP tools call this same service — no duplication.
"""

import dataclasses
import hashlib
import json
import logging
import time
from collections import Counter
from collections.abc import (
    Callable,
    Collection,
    Generator,
    Iterable,
    Mapping,
    Sequence,
)
from contextlib import contextmanager, suppress
from dataclasses import asdict, dataclass, field, replace
from datetime import date, timedelta
from decimal import Decimal, InvalidOperation
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, NoReturn, cast, get_args

import duckdb

if TYPE_CHECKING:
    import polars as pl

    from moneybin.extractors.pdf.ir import PdfDocument
    from moneybin.extractors.pdf.metadata import SignConvention
    from moneybin.extractors.pdf.routing import RouteDecision
    from moneybin.extractors.tabular import TabularExtractor
    from moneybin.extractors.tabular.column_mapper import MappingResult
    from moneybin.extractors.tabular.format_detector import FormatInfo
    from moneybin.extractors.tabular.formats import TabularFormat
    from moneybin.extractors.tabular.readers import ReadResult
    from moneybin.extractors.tabular.transforms import TransformResult
    from moneybin.privacy.disclosure import AIHost
    from moneybin.repositories.pdf_formats_repo import PdfFormat

from moneybin import error_codes
from moneybin.database import (
    Database,
    DatabaseCryptoError,
    DatabaseKeyError,
    DatabaseLockError,
    DatabaseNotInitializedError,
    DatabaseUpgradeRequiredError,
    SchemaDriftError,
    get_database,
    require_current_schema,
)
from moneybin.errors import UserError, classify_user_error, exception_origin
from moneybin.extractors.account_identity import (
    AccountNameFacts,
    IncomingTransaction,
    SourceAccount,
    account_category,
    account_handle,
    first_name_for,
    written_label,
)
from moneybin.extractors.confidence import Confidence
from moneybin.extractors.institution_resolution import resolve_institution_tabular
from moneybin.extractors.pdf.confidence import sign_row_counts, sign_sample_rows
from moneybin.extractors.pdf.fingerprint import (
    file_alias,
    is_saveable_layout,
    layout_key,
    pdf_format_name,
    prints_issuer_as_word,
)
from moneybin.extractors.pdf.identity import (
    PdfAccountIdentity,
    PrintedCard,
    derive_pdf_source_account,
    printed_identifier,
    printed_label_key,
    printed_last_four,
)
from moneybin.extractors.pdf.metadata import to_account_number_mask
from moneybin.extractors.pdf.recipe import UnplacedRow
from moneybin.extractors.pdf.routing import (
    incoming_pdf_transactions,
    metadata_under_sign,
    normalize_pdf_amount,
    pdf_account_type,
)
from moneybin.extractors.tabular.account_label import (
    last4_from_account_number,
    parse_account_label,
)
from moneybin.extractors.tabular.formats import (
    EffectiveReadSettings,
    NumberFormatType,
    SignConventionType,
    TabularFormat,
    resolve_read_settings,
)
from moneybin.metrics.observations import (
    RECORD_NOW,
    MetricObservations,
    ObservationDisposition,
)
from moneybin.metrics.registry import (
    ACCOUNT_LINK_OUTCOMES_TOTAL,
    IMPORT_DURATION_SECONDS,
    IMPORT_ERRORS_TOTAL,
    IMPORT_RECORDS_TOTAL,
    TABULAR_DETECTION_CONFIDENCE,
    TABULAR_FORMAT_MATCHES,
    TABULAR_IMPORT_BATCHES,
)
from moneybin.orchestration.refresh import refresh as _refresh
from moneybin.orchestration.refresh import step_outcome as _step_outcome
from moneybin.repositories.account_names_repo import (
    AccountNamesRepo,
    check_account_name,
)
from moneybin.repositories.import_log_repo import (
    IMPORT_OUTCOMES,
    REVERT_TABLES,
    ImportHistoryPage,
    ImportLogRepo,
    ImportOutcome,
)
from moneybin.repositories.imports_repo import ImportsRepo
from moneybin.repositories.pdf_formats_repo import PdfFormatsRepo
from moneybin.repositories.profile_settings_repo import ProfileSettingsRepo
from moneybin.services._validators import validate_slug
from moneybin.services.account_resolution_types import (
    AccountProposalDict,
    ResolvedAccount,
)
from moneybin.services.account_resolver import (
    AccountResolver,
    fetch_account_name,
    institution_key,
)
from moneybin.services.account_service import AccountService
from moneybin.services.audit_service import AuditService
from moneybin.services.import_confirmation import (
    ActorKind,
    AIAssistanceRequired,
    BridgePayload,
    Channel,
    ConfirmationRequired,
    DisclosureApproval,
    DisclosureConsent,
    ImportConfirmationRequiredError,
    ProposedMapping,
    SignConventionProposal,
    confirmation_payload_dict,
    stamp_files_waiting,
)
from moneybin.services.import_diagnosis import (
    BRIDGE_ELIGIBLE_REASONS,
    ImportChoice,
    ImportDiagnosis,
    ReasonCode,
    attach_diagnosis,
    attached_diagnosis,
    choices_for,
    diagnose,
)
from moneybin.services.import_request import (
    AccountBindings,
    ImportRequest,
    ProposalBindings,
    is_proposal_ref,
    proposal_ref,
)
from moneybin.services.ledger_overlap import probe_incoming_ledger_overlap
from moneybin.services.refresh_outcome import RefreshStepOutcome
from moneybin.sql.seed_view import seed_view_name
from moneybin.tables import (
    AUDIT_LOG,
    IMPORTS,
    OFX_TRANSACTIONS,
    SECURITY_LINKS,
    TABULAR_TRANSACTIONS,
    TableRef,
)
from moneybin.utils.file import source_sha256

logger = logging.getLogger(__name__)


class ImportRefreshError(RuntimeError):
    """A closing refresh that failed after it had already reversed transfers.

    Sibling of ``MatchRunError``, and carries state for the same reason: the
    refresh reconciles inside its *match* step and commits there, so a transform
    apply that dies afterwards leaves those reversals on disk. Without a carrier
    the count dies with the exception and the command exits reporting a failed
    transform while saying nothing about a decision the user made being undone.

    Subclasses ``RuntimeError`` because that is what this raise site has always
    been and callers catch it as such; the narrower type only adds the payload.
    """

    def __init__(
        self,
        message: str,
        *,
        transfers_retired: int,
        result: "ImportResult | None" = None,
    ) -> None:
        """Carry committed import and transfer state past a failed refresh."""
        super().__init__(message)
        self.transfers_retired = transfers_retired
        self.result = result


RowKind = Literal["transactions", "table_rows"]

# What a result reports: the outcome written to ``app.import_log``, or
# ``already_imported`` for a repeat file, which writes no row.
ResultOutcome = ImportOutcome | Literal["already_imported"]

# Outcomes that leave the file's rows where the user wants them.
SUCCESS_OUTCOMES: frozenset[ResultOutcome] = frozenset({
    "imported",
    "kept_as_tables",
    "already_imported",
})

# Substring → (error_code, stage) for ValueError messages from ImportService.
# Notes on retired patterns:
#   "low_confidence_mapping" — removed in the smart-import-confirm spec;
#     _import_tabular now raises ImportConfirmationRequiredError, which every
#     surface intercepts before classifying a failure.
#   "Single-account files require" (account-name error code) — removed; bare
#     single-account imports now raise ImportConfirmationRequiredError with
#     reason="account_confirmation" and wait for an answer.
VALUE_ERROR_CODES: tuple[tuple[str, str, str], ...] = (
    ("Unsupported file type", "unsupported_file_type", "detect_file_type"),
    ("No data rows found", "empty_file", "read_file"),
    ("Transform failed", "transform_error", "transform"),
)

# Failure codes that mean unsupported when the attempt wrote no log row.
_UNSUPPORTED_CODES = frozenset({
    "unsupported_file_type",
    error_codes.IMPORT_PDF_NO_TEXT_LAYER,
    error_codes.IMPORT_PDF_NO_TABLES,
})


def row_kind_for(outcome: ResultOutcome) -> RowKind:
    """What ``row_count`` counts for an outcome."""
    return "table_rows" if outcome == "kept_as_tables" else "transactions"


def failed_outcome(error_code: str | None) -> ImportOutcome:
    """Outcome of a failed attempt that wrote no log row."""
    return "unsupported" if error_code in _UNSUPPORTED_CODES else "needs_help"


def failure_code(exc: Exception) -> str | None:
    """The code naming why an import raised, or None for an unrecognized one."""
    if isinstance(exc, ValueError):
        message = str(exc)
        for needle, code, _stage in VALUE_ERROR_CODES:
            if needle in message:
                return code
    classified = classify_user_error(exc)
    return classified.code if classified else None


def stop_outcome(stop: ConfirmationRequired) -> ImportOutcome:
    """Outcome of an import that stopped to ask; AI help means it needs help."""
    if isinstance(stop.proposed, AIAssistanceRequired):
        return "needs_help"
    return "needs_decision"


def outcome_fields(outcome: ResultOutcome, row_count: int = 0) -> dict[str, Any]:
    """The three fields every import result carries; only saved rows count."""
    return {
        "outcome": outcome,
        "row_count": row_count if outcome in SUCCESS_OUTCOMES else 0,
        "row_kind": row_kind_for(outcome),
    }


def outcome_phrase(outcome: str | None, row_count: int, row_kind: str) -> str:
    """The text form of a result's outcome, row count and row kind."""
    noun = "table row" if row_kind == "table_rows" else "transaction"
    return f"{outcome}, {row_count} {noun}{'' if row_count == 1 else 's'}"


REPEAT_NOT_CHECKED = "Preview does not check whether this file was already imported."


def would_import(outcome: ImportOutcome, row_count: int = 0) -> str:
    """A preview's prediction, worded as something that has not happened."""
    text = f"Would import: {outcome_phrase(**outcome_fields(outcome, row_count))}"
    # A repeat file is a no-op on import, so only a row-landing prediction can mislead.
    return f"{text}. {REPEAT_NOT_CHECKED}" if outcome in SUCCESS_OUTCOMES else text


def outcome_error(
    exc: Exception,
    *,
    outcome: ImportOutcome | None = None,
    row_count: int = 0,
    hint: str | None = None,
) -> UserError | None:
    """``exc`` as a user error naming its outcome, or None if unrecognized.

    ``hint`` adds the outcome's wording after the error's own hint.
    """
    classified = classify_user_error(exc)
    if classified is None:
        return None
    if classified.details and "outcome" in classified.details:
        return classified
    code = failure_code(exc)
    outcome = outcome or failed_outcome(code)
    if code != "unsupported_file_type":
        code = classified.code
    hints = [h for h in (classified.hint, hint) if h]
    return UserError(
        classified.message,
        code=code,
        hint=" ".join(hints) or None,
        details={**(classified.details or {}), **outcome_fields(outcome, row_count)},
        recovery_actions=classified.recovery_actions,
    )


@contextmanager
def preview_outcome_errors() -> Generator[None]:
    """Name the predicted outcome on whatever error a preview raises."""
    try:
        yield
    except Exception as exc:
        code = failure_code(exc)
        error = outcome_error(exc, hint=f"{would_import(failed_outcome(code))}.")
        if error is None or error is exc:
            raise
        raise error from exc


def _predict_ofx_outcome(
    path: Path,
) -> tuple[ImportOutcome, int, ImportDiagnosis | None]:
    """What importing this OFX file would report: outcome, rows, any diagnosis."""
    from moneybin.extractors.ofx.extractor import (
        incoming_ofx_transactions,
        parse_ofx_content,
    )

    content = path.read_bytes()
    try:
        parsed = parse_ofx_content(content, source_label=path.name)
        rows = sum(len(found) for found in incoming_ofx_transactions(parsed).values())
    except Exception:  # ofxparse raises untyped errors on bad content
        return "needs_help", 0, diagnose("file_unreadable")
    if not rows:
        empty = ImportResult(file_path=str(path), file_type="ofx")
        empty.accounts = len(parsed.accounts)
        empty.balances = sum(1 for account in parsed.accounts if account.statement)
        return "needs_help", 0, _no_rows_diagnosis(empty)
    try:
        with get_database(read_only=True) as db:
            stop = ImportService(db).predict_ofx_stop(path, parsed)
    except (DatabaseNotInitializedError, DatabaseKeyError):
        stop = "needs_decision"  # accounts cannot be checked without one
    return (stop, 0, None) if stop else ("imported", rows, None)


def require_previewable(path: Path) -> None:
    """Refuse a preview of a file that has no preview step.

    An unsupported type raises as an import would. OFX/QFX/QBO import directly,
    so the refusal names what importing one would report.
    """
    if detect_import_file_type(path) != "ofx":
        return
    outcome, rows, diagnosis = _predict_ofx_outcome(path)
    refusal = UserError(
        "OFX/QFX/QBO files import directly with import_files; their structured "
        "financial format has no column-mapping preview.",
        code=error_codes.IMPORT_PREVIEW_DIRECT_IMPORT_REQUIRED,
        hint=f"{would_import(outcome, rows)}.",
        details=outcome_fields(outcome, rows),
    )
    if diagnosis is not None:
        attach_diagnosis(refusal, diagnosis)
    raise refusal


@dataclass(frozen=True, slots=True)
class CreatedAccount:
    """One canonical account an import minted.

    The visible half of "gate the merge, not the mint": a first-contact mint no
    longer stops the import, so the import has to say what it created. Both
    fields are safe to show — ``account_id`` is an opaque uuid4[:12], and
    ``account_name`` is the name ``core.dim_accounts`` stores for the account,
    derived at mint time from the same seed registries the model joins, never
    its ``source_account_key``, which is an account number on several channels.

    Announcing the *stored* name is the contract, not a nicety. This row is the
    only place a first-contact mint is disclosed, and the agent is told to
    report it to the user; a name derived any other way sends them looking for
    an account ``accounts`` answers to under a different one. That cuts both
    ways: where the file named the account itself the model uses that name, so
    this row shows it too, and where nothing can name the account both read
    ``Unnamed account``.
    """

    account_id: str
    account_name: str
    currency_code: str | None
    """What the account's amounts count in; ``None`` leaves them out of totals."""

    def as_row(self) -> dict[str, str | None]:
        """The row every surface reports for this account."""
        return asdict(self)


def authored_label_parts(label: str) -> tuple[str, str, str | None]:
    """Return ``(display_label, clean_name, last_four)`` for an authored label.

    Every authored-label site goes through here so the parse cannot drift
    apart: one path derives the key, one takes --new-account, one reads a
    tabular file's Account column, one reads a connected Google Sheet's, and
    all four feed the same two consumers. Public for that last caller — the
    gsheet transactions adapter imports it rather than re-deriving a label,
    which is what keeps one account exported through both channels named once.

    The label is free text and is not masked; only the last-four token the
    parser recognizes is lifted out of the name.
    """
    clean_name, last_four = parse_account_label(label)
    return (clean_name, clean_name, last_four)


def _quote_caller_keys(keys: Iterable[str]) -> str:
    """Render caller-supplied binding/metadata keys for a refusal hint."""
    return ", ".join(repr(key) for key in sorted(keys))


class CallerKeyRefusalError(UserError, ValueError):
    """A refusal naming keys the caller sent; the keys ride ``hint``, never ``message``.

    A key can be an institution's account number, so ``message`` stays free of
    it and reusable. ``report_user_error`` logs neither field. Still a
    ``ValueError`` for the callers that catch one.
    """

    def __init__(
        self, message: str, *, keys: Iterable[str], remedy: str | None = None
    ) -> None:
        """Build the refusal with ``keys``, then ``remedy``, in the hint."""
        hint = f"Refused: {_quote_caller_keys(keys)}."
        super().__init__(
            message,
            code=error_codes.INFRA_INVALID_INPUT,
            hint=f"{hint} {remedy}" if remedy else hint,
        )


def created_account(
    resolved: ResolvedAccount, *currencies: str | None
) -> CreatedAccount | None:
    """The account this resolve minted, or None when it adopted an existing one.

    ``currencies`` are in the order ``prep.int_accounts__merged`` prefers them.

    One definition of "created" for every channel, so a new channel cannot
    report a different set than the one it bound. An account whose possible
    duplicate waits for review counts: a sheet pull creates one unasked.
    """
    if resolved.account_name is None:
        return None
    return CreatedAccount(
        account_id=resolved.account_id,
        account_name=resolved.account_name,
        currency_code=next((c for c in currencies if c), None),
    )


@dataclass(frozen=True, slots=True)
class ConfirmedCard:
    """The card a loaded PDF statement prints, and the account it went into."""

    card: PrintedCard
    account_id: str


@dataclass(frozen=True, slots=True)
class BoundAccount:
    """The existing account another file's approval put this statement into.

    Both fields are safe to show, as ``CreatedAccount``'s are.
    """

    account_id: str
    account_name: str


@dataclass
class ImportResult:
    """Summary of what was imported."""

    file_path: str
    file_type: str
    accounts: int = 0
    transactions: int = 0
    balances: int = 0
    date_range: str = ""
    details: dict[str, Any] = field(default_factory=dict)
    diagnosis: ImportDiagnosis | None = None
    """Why no row loaded, where the importer knows more than "none did"."""
    core_tables_rebuilt: bool = False
    transfers_retired: int = 0
    """Standing transfers this import's own refresh reversed.

    Twin of ``BatchImportResult.transfers_retired``: the closing refresh runs
    the matcher, so folding a duplicate can undo a transfer the user accepted.
    Unlike ``core_tables_rebuilt`` this reports something undone, so it has to
    reach the surface rather than being inferred from a success."""
    transforms_duration_seconds: float | None = None
    """How long that refresh took; None when none ran."""
    transforms_error: str | None = None
    """Why that refresh left the derived tables unbuilt; None when it did not fail."""
    refresh_steps: RefreshStepOutcome | None = None
    """What that same refresh's four best-effort steps did.

    Twin of ``BatchImportResult.refresh_steps``, and carried for the same
    reason the count above is: a single-file import runs the whole cascade too,
    so it reaches the network for exchange rates. Everything downstream reads
    the synthesized batch, so this has to ride across onto it."""
    sign_correction_suggested: bool = False
    """True if running balance suggests sign inversion; amounts were NOT auto-corrected."""
    sign_assumed: str | None = None
    """The sign convention the import proceeded with when the file could not
    disambiguate it; None when the sign was explicit or unambiguous."""
    sign_override_replayed: bool = False
    """True when this PDF replayed a saved recipe whose sign convention a human set
    with `sign=` — the card-marker detector is bypassed for that format, so the
    replay is surfaced rather than applied silently."""
    import_id: str | None = None
    """UUID of the app.import_log row this import created.

    The earlier import's row when ``already_imported``."""
    already_imported: bool = False
    """The import log already held this file, so nothing was read or written."""
    refresh_owed: bool = False
    """For an ``already_imported`` file: derived tables are behind raw data."""
    outcome: ResultOutcome | None = None
    """What the import came to; the value written to ``app.import_log.outcome``.

    ``already_imported`` for a repeat file, which writes no row."""
    row_kind: Literal["transactions", "table_rows"] | None = None
    """What ``row_count`` counts: transactions, or seeded PDF table rows."""
    row_count: int = 0
    """Rows written to ``app.import_log.rows_imported``; ``row_kind`` says what they are."""
    accounts_created: tuple[CreatedAccount, ...] = ()
    """Canonical accounts this import minted; empty when every account was adopted.

    Populated at each channel's ``resolve()`` pass, filtered to
    ``outcome == "minted_new"`` — the same filter ``_capture_new_account_metadata``
    uses, and for the same reason: a ``pending_review`` provisional is
    ``is_new`` too, but a later accept abandons its id, so reporting it would
    name an account the user can never find."""
    pdf_format_name: str | None = None
    """Name a PDF recipe was actually persisted under, or None if not saved
    (save_format off, unsaveable layout, or save_new skipped/failed). Set only on a
    confirmed save_new so apply_pdf_bridge_response never claims a save that didn't
    land."""
    layout_key: str | None = None
    """``fingerprint.layout_key`` of the PDF layout these transactions were read with.

    None when the layout could not be saved, or the file was not read again.
    Says nothing about whether it *was* saved; ``app.pdf_formats`` does."""
    confirmed_card: ConfirmedCard | None = field(default=None, repr=False)
    """Lets this import's account cover the card's other waiting statements.

    None when the request carried no person's answer, the statement names no known
    institution or no last four, or the file was not read again. Internal: no
    surface may put it in a payload."""
    bound_account: BoundAccount | None = None
    """Where a ``confirmed_card`` put this file; None when nothing was bound so."""
    field_mapping: dict[str, str] | None = None
    """Authoritative destination → source column mapping the load used.

    Populated for tabular imports from the resolved (matched-format or
    confirmed) mapping. None for OFX/non-tabular paths. Callers
    (import_confirm response, audit log) should prefer this over re-running
    detection, which can diverge in ambiguous-header edge cases."""

    @property
    def rows_loaded(self) -> int:
        """Per-file row count for CLI/MCP JSON output.

        Mirrors ``PerFileResult.rows_loaded``: prefer ``details['seed_rows']``
        when populated (PDF seed path writes no transactions; the seed row
        count is the meaningful one), else fall back to ``transactions``.
        Without this, single-file JSON output reports ``rows_loaded: 0`` for
        every seed-path PDF — same regression that ``import_files`` fixed by
        introducing this property on ``PerFileResult``.
        """
        return self.details.get("seed_rows", self.transactions)

    @property
    def needs_refresh(self) -> bool:
        """Whether this file's rows await a transform refresh.

        Keys on rows *extracted*, not newly inserted: raw inserts are INSERT OR
        IGNORE, so a re-import after a failed refresh reports zero inserts while
        the rows still await transform. Seed-path PDFs write nothing tabular, so
        they never warrant a refresh. A file already imported loaded nothing, so
        it warrants one only when an earlier refresh failed or was deferred.
        """
        if self.already_imported:
            return self.refresh_owed
        return self.file_type in ("ofx", "tabular") or (
            self.file_type == "pdf"
            and self.details.get("transactions_extracted", 0) > 0
        )

    @property
    def file_status(self) -> Literal["imported", "already_imported"]:
        """This file's ``PerFileResult.status``."""
        return "already_imported" if self.already_imported else "imported"

    def summary(self) -> str:
        """Human-readable import summary."""
        label = _display_label(self.file_type, Path(self.file_path))
        if self.already_imported:
            return f"{label} file already imported, nothing to do: {self.file_path}"
        lines = [f"Imported {label} file: {self.file_path}"]

        if self.accounts:
            lines.append(f"  Accounts: {self.accounts}")
        if self.transactions:
            lines.append(f"  Transactions: {self.transactions}")
        if self.balances:
            lines.append(f"  Balances: {self.balances}")
        # PDF Phase 1 sets transactions=0 (no core rows land), so surface the
        # seed-row count instead — otherwise the summary tells the user
        # nothing about what landed.
        if "seed_rows" in self.details:
            seeded = self.details["seed_rows"]
            extracted = self.details.get("seed_rows_extracted", seeded)
            if extracted == seeded:
                lines.append(f"  Seed rows: {seeded}")
            else:
                lines.append(
                    f"  Seed rows: {seeded} (extracted {extracted}, "
                    f"{extracted - seeded} already present from prior import)"
                )
        if self.date_range:
            lines.append(f"  Date range: {self.date_range}")
        if self.core_tables_rebuilt:
            lines.append("  Core tables rebuilt (dim_accounts, fct_transactions)")

        return "\n".join(lines)


@dataclass(frozen=True, slots=True)
class SavedFormatDeletePlan:
    """Exact live state bound to one saved-format deletion approval."""

    format_name: str
    state_sha256: str

    @property
    def blast_radius(self) -> dict[str, int]:
        """The one-row destructive impact for confirmation metadata."""
        return {"saved_formats": 1}


ImportRevertOutcome = Literal[
    "revertable",
    "not_found",
    "already_reverted",
    "unsupported",
    "superseded",
]


@dataclass(frozen=True, slots=True)
class ImportRevertPlan:
    """Exact live state bound to one import reversion approval.

    Non-revertable outcomes are plans too, so a batch that flips state between
    approval and commit changes the binding rather than slipping past it.
    """

    import_id: str
    outcome: ImportRevertOutcome
    reason: str | None = None
    source_type: str | None = None
    source_origin: str | None = None
    table_counts: tuple[tuple[str, int], ...] = ()
    security_link_ids: tuple[str, ...] = ()

    @property
    def revertable(self) -> bool:
        """Whether this plan would actually delete or flip anything."""
        return self.outcome == "revertable"

    @property
    def rows_to_delete(self) -> int:
        """The total raw rows this reversion would destroy."""
        return sum(count for _, count in self.table_counts)

    @property
    def blast_radius(self) -> dict[str, int]:
        """The per-table destructive impact for confirmation metadata."""
        radius = dict(self.table_counts)
        radius["total_rows"] = self.rows_to_delete
        if self.security_link_ids:
            radius["security_links_reversed"] = len(self.security_link_ids)
        return radius

    def as_result(self) -> dict[str, str | int]:
        """Return the legacy non-revertable response for this outcome."""
        if self.reason is None:
            return {"status": self.outcome}
        return {"status": self.outcome, "reason": self.reason}


@dataclass(frozen=True)
class PerFileResult:
    """One file's outcome inside a batch import.

    ``status="confirmation_required"`` is used when ``_import_one`` raised
    ``ImportConfirmationRequiredError`` — the file's detector proposal is
    captured in ``confirmation_payload`` so the multi-file MCP envelope
    can list per-file pending entries with enough context for the agent
    to invoke ``import_confirm`` on each.
    """

    path: str
    status: Literal["imported", "already_imported", "failed", "confirmation_required"]
    source_type: str | None
    stop: ConfirmationRequired | None = None
    """What the import stopped to ask, for a surface that says how to answer it."""
    rows_loaded: int = 0
    rows_skipped: int = 0
    import_id: str | None = None
    error: str | None = None
    error_code: str | None = None
    """Stable error code from `classify_user_error`; None when unclassified.

    Paired with `error`: when this is set, `error` holds the classified
    (sanitized) message. When None, `error` holds only the exception class
    name — raw str(e) may embed PII, so unclassified failures stay opaque.
    """
    hint: str | None = None
    """Actionable recovery advice from the classified `UserError`; None when
    unclassified.

    Set together with `error_code` and from the same source. This is what makes
    a permission failure fixable — the chmod/chown advice on EACCES, the macOS
    Full-Disk-Access walkthrough on a TCC block. Like `error`, it never comes
    from raw str(e).
    """
    details: dict[str, Any] | None = None
    """Structured facts behind `error_code`, for branching instead of parsing.

    A permission failure carries `errno`, `platform`, and — when the macOS
    branch fires — `protected_root`. `hint` says the same thing in prose, but
    prose is not a contract: an agent that wants to know whether this was a TCC
    denial should read `details["protected_root"]`, not grep the hint. Travels
    with `error_code` and `hint`; None whenever they are.
    """
    sign_correction_suggested: bool = False
    """True if running balance suggests sign inversion; amounts were NOT auto-corrected."""
    sign_assumed: str | None = None
    """Mirrors ``ImportResult.sign_assumed`` for batch imports — the sign
    convention this file proceeded with when it could not disambiguate one."""
    sign_override_replayed: bool = False
    """Mirrors ``ImportResult.sign_override_replayed`` for batch imports — a saved
    `sign=` override replayed onto this file, bypassing the card-marker detector."""

    accounts_created: tuple[CreatedAccount, ...] = ()
    """Mirrors ``ImportResult.accounts_created`` for batch imports.

    Per file, not per batch: a ten-file import that mints one account has to say
    which file brought it."""

    confirmation_payload: dict[str, object] | None = None
    """Populated only when status == 'confirmation_required': detector proposal
    + samples + flagged + missing_required so the agent can call
    ``import_confirm`` per file. None on every other row."""

    outcome: ResultOutcome | None = None
    """What the file came to; equals ``app.import_log.outcome`` when a row exists."""
    row_count: int = 0
    """Rows written; ``row_kind`` says what they are."""
    row_kind: RowKind = "transactions"

    diagnosis: ImportDiagnosis | None = None
    """Why the file needs help; set exactly when ``outcome`` is ``needs_help``."""
    choices: tuple[ImportChoice, ...] = ()
    """What the person can do about it, in the order to offer."""


@dataclass(frozen=True)
class BatchImportResult:
    """Outcome of an import_files call.

    Note: ``per_file`` is a list (mutable), so instances aren't hashable —
    matches the precedent set by other frozen result dataclasses in the
    services layer.
    """

    per_file: list[PerFileResult]
    transforms_applied: bool
    transforms_duration_seconds: float | None
    transforms_error: str | None = None
    # An import's closing refresh runs the matcher, so folding a duplicate can
    # reverse a transfer the user had accepted. Unlike the transform fields,
    # this one reports something undone rather than something built.
    transfers_retired: int = 0
    # The rest of that refresh: a categorizer, an identity pass and a network
    # rate backfill all run here too, and `transforms_error` above reports none
    # of them. None means no refresh ran.
    refresh_steps: RefreshStepOutcome | None = None

    @property
    def imported_count(self) -> int:
        """Number of files that imported successfully."""
        return sum(1 for r in self.per_file if r.status == "imported")

    @property
    def already_imported_count(self) -> int:
        """Number of files the import log already held; nothing was loaded."""
        return sum(1 for r in self.per_file if r.status == "already_imported")

    @property
    def failed_count(self) -> int:
        """Number of files that failed to import."""
        return sum(1 for r in self.per_file if r.status == "failed")

    @property
    def confirmation_required_count(self) -> int:
        """Number of files awaiting an explicit confirmation."""
        return sum(1 for r in self.per_file if r.status == "confirmation_required")

    @property
    def outcome_counts(self) -> dict[str, int]:
        """Files per outcome, in the outcome vocabulary's order; zeros omitted."""
        counts = Counter(r.outcome for r in self.per_file)
        names = (*IMPORT_OUTCOMES, "already_imported")
        return {name: counts[name] for name in names if counts[name]}

    @property
    def total_count(self) -> int:
        """Total number of files attempted in this batch."""
        return len(self.per_file)


_DATABASE_ERRORS = (
    duckdb.Error,
    DatabaseCryptoError,
    DatabaseKeyError,
    DatabaseLockError,
    DatabaseNotInitializedError,
    DatabaseUpgradeRequiredError,
    SchemaDriftError,
)


def _pdf_diagnosis(doc: "PdfDocument", decision: "RouteDecision") -> ImportDiagnosis:
    """The diagnosis of a statement routing could not load."""
    from moneybin.extractors.pdf.metadata import capture_metadata

    balances_found = decision.metadata.is_complete_for_reconciliation()
    # Many decisions stop before metadata capture, so look for balances again;
    # "metadata_incomplete" means the capture ran and missed one.
    if not balances_found and decision.reason != "metadata_incomplete":
        balances_found = capture_metadata(
            "\n".join(doc.text_lines)
        ).is_complete_for_reconciliation()
    return diagnose(
        decision.reason,
        unplaced=decision.unplaced,
        rows_read=decision.rows_read or len(decision.rows),
        balances_found=balances_found,
    )


def _unreadable_error(
    exc: Exception, reason: ReasonCode = "file_unreadable"
) -> Exception:
    """``exc``, diagnosed; reworded when a surface would print its message.

    A parser's own ``ValueError`` can quote a cell, and ``classify_user_error``
    prints the message of these types.
    """
    from polars.exceptions import NoDataError

    if attached_diagnosis(exc) is not None:
        return exc
    if isinstance(exc, UserError):  # a refusal, which says why
        attach_diagnosis(exc, diagnose("import_refused"))
        return exc
    if isinstance(exc, NoDataError):  # an empty CSV
        attach_diagnosis(exc, diagnose("no_rows", rows_read=0))
        return exc
    error: Exception = exc
    if isinstance(exc, (ValueError, LookupError, InvalidOperation)):
        error = ValueError(f"Could not read this file: {type(exc).__name__}")
    attach_diagnosis(error, diagnose(reason))
    return error


def _unreadable_pdf_error(exc: Exception) -> Exception:
    """A PDF the extractor could not open."""
    from moneybin.extractors.pdf.extractor import needs_password

    return _unreadable_error(
        exc, "password_protected" if needs_password(exc) else "file_unreadable"
    )


def _unfinished_pdf_error(exc: Exception) -> Exception:
    """A PDF routing could not finish reading."""
    error: Exception = exc
    if isinstance(exc, ValueError):  # printed as is, and it can quote a row
        error = ValueError(f"Could not finish reading this PDF: {type(exc).__name__}")
    attach_diagnosis(error, diagnose("unrecognized"))
    return error


def _invalid_ofx_error(exc: Exception) -> ValueError:
    """An OFX file that does not parse; type name only, as messages quote rows."""
    error = ValueError(f"Invalid OFX file format: {type(exc).__name__}")
    attach_diagnosis(error, diagnose("file_unreadable"))
    return error


def _tabular_diagnosis(result: "TransformResult", rows_read: int) -> ImportDiagnosis:
    """The diagnosis of a CSV or Excel file none of whose rows loaded."""
    rows = tuple(
        # The rejection text quotes the cell, so only its kind is kept.
        UnplacedRow(
            page=None,
            line=r.row_number,
            cause="the date could not be read"
            if r.reason.startswith(("Missing date", "Unparseable date"))
            else "the amount could not be read",
        )
        for r in result.rejection_details
    )
    return diagnose("rows_rejected", unplaced=rows, rows_read=rows_read)


def _file_type_label(path: Path) -> str:
    """A file type from a closed list, for choices and metrics."""
    from moneybin.extractors.tabular.format_detector import (
        TABULAR_EXTENSIONS,
        file_type_from_extension,
    )

    try:
        kind = _detect_file_type(path)
    except (OSError, ValueError):  # missing, locked or unsupported
        kind = "tabular" if path.suffix.lower() in TABULAR_EXTENSIONS else "other"
        if path.suffix.lower() == ".pdf":
            kind = "pdf"
    return file_type_from_extension(path) if kind == "tabular" else kind


def needs_help_choices(
    path: str,
    diagnosis: ImportDiagnosis | None,
    *,
    attempted: bool = True,
    ai_layout_rejected: bool = False,
) -> tuple[ImportChoice, ...]:
    """The choices for the file at ``path``; none without a diagnosis."""
    if diagnosis is None:
        return ()
    return choices_for(
        diagnosis,
        path,
        _file_type_label(Path(path)),
        attempted=attempted,
        ai_layout_rejected=ai_layout_rejected,
    )


def count_needs_help(path: str, diagnosis: ImportDiagnosis | None) -> None:
    """Count one file's final result; a result without a diagnosis is not counted.

    Call it once per file, where its result is settled: a surface can build more
    than one ``PerFileResult`` on the way there.
    """
    from moneybin.metrics.registry import IMPORT_NEEDS_HELP_TOTAL

    if diagnosis is not None:
        IMPORT_NEEDS_HELP_TOTAL.labels(
            file_type=_file_type_label(Path(path)), reason=diagnosis.reason
        ).inc()


def _pdf_statement_balances(
    decision: "RouteDecision",
) -> tuple[list[tuple[str, date, Decimal]], Counter[str]]:
    """The statement's balances as ``(kind, date, amount)``, and what was skipped.

    Amounts owed are negative: the statement's sign convention, which its rows
    already reconciled under, decides the direction.
    """
    metadata = decision.metadata
    if decision.recipe is None:  # pragma: no cover — only loading decisions call
        raise ValueError("A PDF statement loaded without a recipe.")
    factor = -1 if decision.recipe.sign_convention == "negative_is_income" else 1
    start = metadata.period_start
    printed = (
        (
            "opening",
            start - timedelta(days=1) if start else None,
            metadata.opening_balance,
        ),
        ("closing", metadata.period_end, metadata.closing_balance),
    )
    balances: list[tuple[str, date, Decimal]] = []
    skipped: Counter[str] = Counter()
    for kind, balance_date, amount in printed:
        if amount is None:
            skipped["unreadable_sign"] += 1
        elif balance_date is None:
            skipped["no_period_date"] += 1
        else:
            balances.append((kind, balance_date, factor * amount))
    return balances, skipped


def _pdf_account_identifiers(
    doc: "PdfDocument", decision: "RouteDecision", file_sha256: str
) -> list[str]:
    """Account numbers this document identifies, for redaction before release.

    Many bridge-eligible decisions stop before metadata capture, so the default
    anchors are also run over the text. A last-four-only identifier redacts
    nothing beyond itself (the redactor keeps the last four).
    """
    from moneybin.extractors.pdf.identity import derive_pdf_account_identity
    from moneybin.extractors.pdf.metadata import capture_metadata

    found: list[str] = []
    for metadata in (decision.metadata, capture_metadata("\n".join(doc.text_lines))):
        identifier = (metadata.account_id or "").strip()
        if not identifier or identifier in found:
            continue
        identity = derive_pdf_account_identity(
            identifier=identifier,
            document_sha256=file_sha256,
            identifier_is_complete=metadata.account_id_complete,
        )
        if identity.has_usable_identifier:
            found.append(identifier)
    return found


def _redacted_fingerprint(
    doc: "PdfDocument", decision: "RouteDecision", file_sha256: str
) -> dict[str, Any] | None:
    """The preview fingerprint with identified Critical values redacted.

    Its headers are raw table cells, and the preview result reaches MCP and
    CLI JSON, so it gets the same redaction as a released bridge request.
    """
    import functools

    from moneybin.extractors.pdf.bridge import redact_strings
    from moneybin.extractors.pdf.redaction import redact_critical

    if decision.fp is None:
        return None
    redact = functools.partial(
        redact_critical,
        account_identifiers=_pdf_account_identifiers(doc, decision, file_sha256),
    )
    return redact_strings(decision.fp, redact)


def _is_unreadable_statement(doc: "PdfDocument", decision: "RouteDecision") -> bool:
    """True when routing could not read a document that may be a statement.

    Fails closed: only ``no_transaction_table`` with no card disclosure and no
    transaction header is "not a statement", so a new routing reason is refused
    rather than stored as a table (smart-import-recovery.md Requirement 2).
    """
    from moneybin.extractors.pdf.routing import has_transaction_header

    if decision.outcome == "transactions":
        return False
    return (
        decision.reason != "no_transaction_table"
        or bool(decision.card_markers)
        or has_transaction_header(doc)
    )


class PDFNeedsExtractionError(UserError):
    """A PDF statement MoneyBin could not read; nothing was imported."""

    def __init__(self, reason: str, unplaced: str | None = None) -> None:
        """Carry the route reason and unplaced-row summary; never document content."""
        if reason in BRIDGE_ELIGIBLE_REASONS:
            hint = (
                "Run 'moneybin import preview <file>' to get AI help reading it, or "
                "ask an AI agent connected to MoneyBin to import it. Either way, "
                "MoneyBin asks for your consent before sharing the file's text. Or "
                "download a CSV or OFX file from the institution and import that."
            )
        else:
            hint = (
                "Download a CSV or OFX file for the same period from the "
                "institution and import that instead."
            )
        super().__init__(
            # The rows come first: the inbox sidecar cuts a message at 200 characters.
            f"{unplaced}. This PDF looks like a statement, and nothing was "
            f"imported (reason: {reason})."
            if unplaced
            else "This PDF looks like a statement, but MoneyBin could not read its "
            f"transactions (reason: {reason}). Nothing was imported.",
            code=error_codes.IMPORT_PDF_NEEDS_HELP,
            hint=hint,
        )
        self.reason = reason


class PDFNoTablesError(UserError):
    """A PDF that is not a statement and has no table structure to store."""

    def __init__(self) -> None:
        """Carry the fixed message; never document content."""
        super().__init__(
            "MoneyBin found no transactions and no tables in this PDF, so there is "
            "nothing to import.",
            code=error_codes.IMPORT_PDF_NO_TABLES,
            hint=(
                "If this is a statement, download a CSV or OFX file from the "
                "institution and import that instead."
            ),
        )


def _no_text_layer_error() -> UserError:
    """The explicit unsupported outcome for a scanned / image-only PDF."""
    return UserError(
        "This PDF has no selectable text layer — it looks scanned or "
        "image-only. Extracting transactions from it needs a "
        "vision-capable backend (an agent or bridge that can read the "
        "page image), which MoneyBin does not yet provide. Re-import a "
        "PDF that has a selectable text layer, or run the file through "
        "OCR first.",
        code=error_codes.IMPORT_PDF_NO_TEXT_LAYER,
        hint=(
            "💡 Scanned PDFs need OCR or a vision-capable agent backend "
            "(not yet supported)."
        ),
    )


# A card-statement inversion is a confident inference (the disclosures are
# unambiguous) whose COST IF WRONG is a corrupted ledger, on this import and on
# every future replay. `medium` says "eyeball this" — it is never `high`, because
# `high` is the tier an agent may self-accept at.
_CARD_SIGN_CONFIDENCE = Confidence(
    score=0.75, tier="medium", flagged=("sign_convention",), missing_required=()
)


@dataclass(frozen=True)
class PdfPreviewResult:
    """Outcome of running ``pdf_preview`` against a native-text PDF.

    Returned when the deterministic rung succeeded, or when the document is not
    a statement. A statement it could not read never returns: ``pdf_preview``
    raises ``ImportConfirmationRequiredError`` when AI help could read it and
    ``PDFNeedsExtractionError`` when it could not.
    """

    file_path: str
    deterministic: bool
    """True when the recipe ran cleanly and rows would route to transactions."""

    decision_reason: str
    """Routing reason: ``passed`` on success, ``no_transaction_table`` when the
    document is not a statement."""

    confidence: float
    row_count: int
    """Transactions, or table rows when the document is not a statement."""
    fingerprint: dict[str, Any] | None = None
    account_unconfirmed: bool = False
    """True when an import would stop to ask which account this is."""

    @property
    def outcome(self) -> ImportOutcome:
        """What an import of this document would report."""
        if self.account_unconfirmed:
            return "needs_decision"
        return "imported" if self.deterministic else "kept_as_tables"


@dataclass(frozen=True)
class BridgeApplyResult:
    """Outcome of applying a bridge response via ``apply_pdf_bridge_response``.

    ``outcome`` is ``applied`` when the agent's recipe re-executed and the
    re-executed rows passed the reconciliation gate (Req 9), or ``invalid``
    when they did not — in which case nothing loads and ``reject_reason``
    carries the routing reason (e.g. ``reconciliation_failed``).

    The divergence fields verify the agent's *expectation* against the
    *actual* re-execution (per the bridge trust model): ``expected_row_count``
    is how many rows the agent returned; ``actual_row_count`` is how many the
    recipe reproduced against the document; ``rows_diverged`` is True when they
    differ. Divergence does not block a load that reconciles — reconciliation
    on the re-executed rows is the authority — but it is surfaced so the caller
    can flag a recipe that doesn't reproduce its author's own extraction.

    ``already_imported`` means the import log held the document already: the
    recipe never ran, so ``actual_row_count`` is 0 and nothing diverged.
    """

    outcome: Literal["applied", "invalid", "already_imported"]
    import_id: str | None
    rows_loaded: int
    format_name: str | None
    expected_row_count: int
    actual_row_count: int
    rows_diverged: bool
    reject_reason: str | None = None
    accounts_created: tuple[CreatedAccount, ...] = ()
    """Mirrors ``ImportResult.accounts_created`` — the bridge is an import path
    like any other, and its caller never sees the underlying ``ImportResult``.
    Always empty on ``outcome='invalid'``: nothing loaded, so nothing minted."""
    import_result: ImportResult | None = None
    """What loaded, for ``refresh_import``; None on ``outcome='invalid'``."""
    diagnosis: ImportDiagnosis | None = None
    """Why the returned layout was rejected; set only on ``outcome='invalid'``."""


@dataclass(frozen=True)
class ResolvedMapping:
    """Final per-import mapping from the matched format or auto-detection.

    Each ``_*_tabular_layout`` method produces one of these.
    """

    field_mapping: dict[str, str]
    date_format: str
    sign_convention: SignConventionType
    number_format: NumberFormatType
    is_multi_account: bool
    confidence: str


@dataclass(frozen=True)
class ReviewedTabularPlan:
    """Complete normalized tabular parse and mapping reviewed at preview."""

    file_type: str
    delimiter: str | None
    encoding: str
    file_size: int
    field_mapping: dict[str, str]
    date_format: str | None
    """None when the detector could not read the date column. Never a
    fabricated default — that replays as a silent zero-row import."""
    sign_convention: SignConventionType
    number_format: NumberFormatType
    is_multi_account: bool
    confidence: str
    skip_rows: int
    has_header: bool
    rows_in_file: int
    rows_skipped_trailing: int
    header_signature: list[str]
    flagged_fields: list[str]
    """Fields the preview flagged as weakly matched. Required, not defaulted:
    an absent value re-scores as a clean mapping, which is how a flagged 0.85
    plan came to report score=1.0 beside its own "low" tier."""
    header_position_ambiguous: bool = False
    """Defaulted for backward compatibility with a plan persisted before this
    field existed (`from_dict` on a stale row must not raise). See
    `ReadResult.header_position_ambiguous`'s docstring: replaying THIS plan (calling
    `import_confirm`) is itself the ratification, because nothing was lost:
    the preview already showed the ambiguity and the caller chose to
    proceed."""
    sheet: str | None = None
    """The worksheet actually read. Old MCP previews had no sheet input and
    retain deterministic auto-selection against their unchanged source bytes."""
    format_name: str | None = None
    """The saved or built-in format this plan came from. Its sign was already
    approved and it names the institution, so a replay must still find it."""

    @classmethod
    def from_read(
        cls,
        format_info: "FormatInfo",
        read_result: "ReadResult",
        *,
        field_mapping: dict[str, str],
        date_format: str | None,
        sign_convention: SignConventionType,
        number_format: NumberFormatType,
        is_multi_account: bool,
        confidence: str,
        flagged_fields: list[str],
        format_name: str | None = None,
    ) -> "ReviewedTabularPlan":
        """Capture one read's exact source signature and parse accounting."""
        return cls(
            file_type=format_info.file_type,
            delimiter=format_info.delimiter,
            encoding=format_info.encoding,
            file_size=format_info.file_size,
            field_mapping=dict(field_mapping),
            date_format=date_format,
            sign_convention=sign_convention,
            number_format=number_format,
            is_multi_account=is_multi_account,
            confidence=confidence,
            skip_rows=read_result.skip_rows,
            has_header=read_result.has_header,
            rows_in_file=read_result.rows_in_file,
            rows_skipped_trailing=read_result.rows_skipped_trailing,
            header_signature=sorted(read_result.df.columns),
            flagged_fields=list(flagged_fields),
            header_position_ambiguous=read_result.header_position_ambiguous,
            sheet=read_result.sheet_used,
            format_name=format_name,
        )

    def to_dict(self) -> dict[str, Any]:
        """Return the canonical JSON-ready representation."""
        return dataclasses.asdict(self)

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> "ReviewedTabularPlan":
        """Validate and rebuild a persisted reviewed plan."""
        from pydantic import TypeAdapter

        return TypeAdapter(cls).validate_python(value)


@dataclass(frozen=True)
class TabularSource:
    """One file, what was asked of it, and how it will be read. Not parsed yet."""

    file_path: Path
    request: ImportRequest
    source_bytes: bytes | None
    digest: str
    reviewed_plan: ReviewedTabularPlan | None
    all_formats: dict[str, TabularFormat]
    builtin_names: frozenset[str]
    named_format: TabularFormat | None
    settings: EffectiveReadSettings

    @property
    def sheet(self) -> str | None:
        """The worksheet asked for, by the reviewed plan if there is one."""
        return (self.reviewed_plan or self.settings).sheet

    @property
    def read_key(self) -> tuple[object, ...]:
        """Everything that decides what a parse of this file returns."""
        plan = self.reviewed_plan
        how = (
            (self.settings, self.request.no_size_limit)
            if plan is None
            else (
                plan.file_type,
                plan.delimiter,
                plan.encoding,
                plan.file_size,
                plan.sheet,
                plan.skip_rows,
                plan.has_header,
            )
        )
        return (self.file_path, self.digest, self.request.no_row_limit, how)


@dataclass(frozen=True)
class TabularRead:
    """One parse of a file, reusable while ``key`` still describes the read wanted."""

    key: tuple[object, ...]
    format_info: "FormatInfo"
    result: "ReadResult"


@dataclass(frozen=True)
class TabularProposal:
    """The layout one read proposes, before any question about it is asked."""

    plan: ReviewedTabularPlan
    df: "pl.DataFrame"
    """The read with its date columns rendered for ``plan``."""
    samples: dict[str, list[str]]
    detected_sign: SignConventionType
    """The sign before an explicit ``--sign`` replaced it."""
    format_source: str
    matched_format: TabularFormat | None = None
    detected: "MappingResult | None" = None
    """What detection found, when no plan or saved format settled the layout."""

    @property
    def unmapped_columns(self) -> tuple[str, ...]:
        """The file's columns no field reads."""
        mapped = set(self.plan.field_mapping.values())
        return tuple(column for column in self.df.columns if column not in mapped)


@dataclass(frozen=True)
class TabularLayout:
    """Which column is which, and the frame with its date columns rendered."""

    df: "pl.DataFrame"
    mapping: ResolvedMapping
    detected_sign: SignConventionType
    """The sign before an explicit ``--sign`` replaced it."""
    format_source: str
    matched_format: TabularFormat | None = None
    sign_evidence_header: str | None = None
    flagged_fields: Sequence[str] = ()
    sign_assumed: SignConventionType | None = None


@dataclass(frozen=True)
class TabularAccounts:
    """The accounts one file presents. Every mapping is keyed by native key."""

    source_type: str
    source_origin: str
    institution: str | None
    sources: list[SourceAccount]
    fallback_keys: set[str]
    """Sources whose gate offers a pick-list of existing accounts."""
    row_keys: str | list[str]
    """The native key of every row, or one key per row."""
    names: dict[str, str]
    labels: dict[str, str]
    parsed_labels: dict[str, tuple[str, str | None]]
    number_last4: dict[str, str | None]
    institution_names: dict[str, str | None]
    """What each raw account row stores as its institution. Without the file's
    institution as a fallback an unregistered import stores NULL, and a later
    cross-source twin can't match it on (institution, last4)."""


@dataclass(frozen=True)
class TabularLoadPlan:
    """Everything a load writes, with no question left open.

    Never stored. It is stale once the file or the accounts change, so a caller
    that lets go of its connection prepares again.
    """

    source: TabularSource
    read: TabularRead
    layout: TabularLayout
    accounts: TabularAccounts
    metadata: dict[str, dict[str, str]]


@dataclass(frozen=True)
class PreparedTabularImport:
    """What an import would do (``load``), or what it must ask first (``confirmation``)."""

    read: TabularRead
    plan: ReviewedTabularPlan
    """The parse and columns. Only a proposal while they are in question."""
    confirmation: ConfirmationRequired | None = None
    load: TabularLoadPlan | None = None
    importable_rows: int = 0  # rows the transform accepts
    diagnosis: ImportDiagnosis | None = None  # when it accepts none


@dataclass(frozen=True)
class TabularPreview:
    """What a preview shows: the import's own plan and the outcome it would report."""

    read: TabularRead
    proposal: TabularProposal
    outcome: ImportOutcome
    importable_rows: int = 0
    confirmation: ConfirmationRequired | None = None
    diagnosis: ImportDiagnosis | None = None
    """Why the outcome is ``needs_help``."""

    @property
    def plan(self) -> ReviewedTabularPlan:
        """The plan the import would load."""
        return self.proposal.plan


def _open_tabular(
    db: Database | None,
    file_path: Path,
    request: ImportRequest,
    *,
    source_bytes: bytes | None,
    reviewed_plan: ReviewedTabularPlan | None = None,
) -> TabularSource:
    """Check the request and settle how to read the file, before parsing it."""
    from moneybin.extractors.tabular.formats import (
        load_builtin_formats,
        load_formats_from_db,
        merge_formats,
    )

    # Fail fast on bad account_metadata before any DB writes — a later raise
    # mid-resolve would orphan account_links rows with no import batch.
    _validate_account_metadata(request.account_metadata)

    if request.omitted_fields:
        from moneybin.services.import_confirmation import validate_omitted_fields

        validate_omitted_fields(request.omitted_fields, request.overrides)
        if reviewed_plan is not None:
            raise ValueError(
                "Optional omissions require a fresh tabular mapping, not a saved format or reviewed plan."
            )

    builtin_formats = load_builtin_formats()
    saved_formats = load_formats_from_db(db) if db is not None else {}
    all_formats = merge_formats(builtin_formats, saved_formats)

    named_format: TabularFormat | None = None
    if reviewed_plan is None and request.format_name:
        named_format = _selected_tabular_format(all_formats, request.format_name)
    elif reviewed_plan is not None and reviewed_plan.format_name:
        named_format = all_formats.get(reviewed_plan.format_name)

    # Stage 1: Format detection — apply matched format's properties as
    # defaults.
    #
    # `date_format` here is the earliest declared-format signal available
    # before the read: an explicit --date-format, or an explicit --format's
    # own saved date_format. The header-signature match (_tabular_layout, once
    # df.columns is known) can name matched_format later than this, so it
    # isn't available yet — a headerless file matched only by signature
    # still relies on the built-in _DATE_FORMATS scan for THIS read.
    # See _looks_like_data_row's docstring for why this closes #604:
    # a caller-declared format outside _DATE_FORMATS (e.g. %Y%m%d)
    # would otherwise never be recognized as data, so a genuinely
    # headerless file loses its first row to the (0, True) fallback.
    read_settings = resolve_read_settings(
        named_format,
        delimiter=request.delimiter,
        encoding=request.encoding,
        sheet=request.sheet,
        date_format=request.date_format,
        number_format=request.number_format,
    )

    return TabularSource(
        file_path=file_path,
        request=request,
        source_bytes=source_bytes,
        digest=source_sha256(file_path, source_bytes),
        reviewed_plan=reviewed_plan,
        all_formats=all_formats,
        builtin_names=frozenset(builtin_formats),
        named_format=named_format,
        settings=read_settings,
    )


def _read_tabular(
    source: TabularSource, held_read: TabularRead | None = None
) -> TabularRead:
    """Parse the file, or reuse a held parse made the same way from it."""
    from moneybin.extractors.tabular.format_detector import (
        FormatInfo,
        detect_format,
    )
    from moneybin.extractors.tabular.readers import read_file

    if held_read is not None and held_read.key == source.read_key:
        return held_read
    request = source.request
    settings = source.settings
    plan = source.reviewed_plan
    if plan is None:
        format_info = detect_format(
            source.file_path,
            source_bytes=source.source_bytes,
            format_override=settings.format_override,
            delimiter_override=settings.delimiter,
            encoding_override=settings.encoding,
            no_size_limit=request.no_size_limit,
        )
        result = read_file(
            source.file_path,
            format_info,
            sheet=settings.sheet,
            skip_rows=settings.skip_rows,
            skip_trailing_patterns=settings.skip_trailing_patterns,
            no_row_limit=request.no_row_limit,
            source_bytes=source.source_bytes,
            declared_date_format=settings.date_format,
        )
    else:
        format_info = FormatInfo(
            file_type=plan.file_type,
            delimiter=plan.delimiter,
            encoding=plan.encoding,
            file_size=plan.file_size,
        )
        result = read_file(
            source.file_path,
            format_info,
            sheet=plan.sheet,
            skip_rows=plan.skip_rows,
            no_row_limit=request.no_row_limit,
            source_bytes=source.source_bytes,
            has_header=plan.has_header,
        )
    return TabularRead(key=source.read_key, format_info=format_info, result=result)


def _require_rows(source: TabularSource, read: TabularRead) -> None:
    if len(read.result.df) == 0:
        error = ValueError(f"No data rows found in {source.file_path.name}")
        attach_diagnosis(error, diagnose("no_rows", rows_read=0))
        raise error


def _propose_tabular(source: TabularSource, read: TabularRead) -> TabularProposal:
    """Lay the file out by a reviewed plan, a saved format, or detection.

    Asks and refuses nothing about the layout itself, so a preview can show it
    beside the question an import would stop at.
    """
    from moneybin.extractors.tabular.column_mapper import collect_field_samples
    from moneybin.extractors.tabular.readers import (
        normalize_excel_date_columns_after_mapping,
    )

    request = source.request
    columns = read.result.df.columns
    matched_format = source.named_format
    # Corrected columns are a fresh layout, so only a named format outranks them.
    if source.reviewed_plan is None and not matched_format and not request.overrides:
        matched_format = next(
            (
                fmt
                for fmt in source.all_formats.values()
                if fmt.matches_headers(list(columns))
            ),
            None,
        )
    if request.omitted_fields and matched_format is not None:
        raise ValueError(
            "Optional omissions require a fresh tabular mapping, not a saved format or reviewed plan."
        )

    detected: MappingResult | None = None
    if source.reviewed_plan is not None:
        _check_plan_fits_read(source.reviewed_plan, read)
        proposed = source.reviewed_plan
        format_source = "reviewed"
    elif matched_format:
        proposed = ReviewedTabularPlan.from_read(
            read.format_info,
            read.result,
            # A format may name optional columns this file lacks. A stored plan
            # keeps only the ones it can replay.
            field_mapping={
                field: column
                for field, column in matched_format.field_mapping.items()
                if column in columns
            },
            date_format=matched_format.date_format,
            sign_convention=matched_format.sign_convention,
            number_format=matched_format.number_format,
            is_multi_account=matched_format.multi_account,
            confidence="high",
            flagged_fields=[],
        )
        format_source = (
            "built-in" if matched_format.name in source.builtin_names else "saved"
        )
    else:
        proposed, detected = _detect_tabular_plan(source, read)
        format_source = "detected"

    # The one place an explicit flag replaces what the layout says, so the
    # format a preview shows, the check validates and the load applies are one.
    plan = ReviewedTabularPlan.from_read(
        read.format_info,
        read.result,
        field_mapping=proposed.field_mapping,
        date_format=request.date_format or proposed.date_format,
        sign_convention=cast(SignConventionType, request.sign)
        if request.sign
        else proposed.sign_convention,
        number_format=request.number_format or proposed.number_format,
        is_multi_account=proposed.is_multi_account,
        confidence=proposed.confidence,
        flagged_fields=proposed.flagged_fields,
        format_name=matched_format.name if matched_format else None,
    )
    # Excel's native-date columns read as "<date> 00:00:00" text until this
    # renders them, once, against the final mapping and format.
    df = normalize_excel_date_columns_after_mapping(
        read.result.df,
        file_type=read.format_info.file_type,
        field_mapping=plan.field_mapping,
        date_format=plan.date_format,
    )
    return TabularProposal(
        plan=plan,
        df=df,
        samples=collect_field_samples(df, plan.field_mapping),
        detected_sign=proposed.sign_convention,
        format_source=format_source,
        matched_format=matched_format,
        detected=detected,
    )


def _check_plan_fits_read(plan: ReviewedTabularPlan, read: TabularRead) -> None:
    """Refuse to replay a reviewed plan on a read it does not describe."""
    columns = read.result.df.columns
    if sorted(columns) != plan.header_signature:
        raise UserError(
            "The stored import snapshot no longer matches its reviewed "
            "header signature.",
            code=error_codes.IMPORT_PREVIEW_PLAN_MISMATCH,
        )
    if read.result.rows_in_file != plan.rows_in_file:
        raise UserError(
            "The stored import snapshot no longer matches its reviewed row accounting.",
            code=error_codes.IMPORT_PREVIEW_PLAN_MISMATCH,
        )
    if set(plan.field_mapping.values()).difference(columns):
        raise UserError(
            "The reviewed import mapping references unavailable columns.",
            code=error_codes.IMPORT_PREVIEW_PLAN_MISMATCH,
        )


def _detect_tabular_plan(
    source: TabularSource, read: TabularRead
) -> tuple[ReviewedTabularPlan, "MappingResult"]:
    """Detect the columns and merge the caller's corrections into them.

    A correction that names no real column is left out here;
    ``resolve_or_confirm`` is what explains it to the caller.
    """
    from moneybin.config import get_settings
    from moneybin.extractors.tabular.field_aliases import FIELD_ALIASES
    from moneybin.services.import_confirmation import (
        MappingValidationError,
        coerce_confidence_tier,
        coerce_number_format,
        coerce_sign_convention,
        tabular_required_fields,
        validate_partial_mapping,
    )
    from moneybin.services.tabular_preparation import detect_tabular_mapping

    request = source.request
    overrides = request.overrides or {}
    df = read.result.df
    detected = detect_tabular_mapping(
        df,
        file_type=read.format_info.file_type,
        date_format=request.date_format,
        overrides=request.overrides,
        omitted_fields=request.omitted_fields,
    )
    field_mapping = detected.field_mapping
    confidence = detected.confidence
    if overrides:
        with suppress(MappingValidationError):
            field_mapping = validate_partial_mapping(
                proposed=field_mapping,
                override=overrides,
                available_columns=tuple(df.columns),
                required_fields=tabular_required_fields(
                    proposed_keys=set(field_mapping), override_keys=set(overrides)
                ),
                valid_destinations=tuple(FIELD_ALIASES),
            )
        # Re-scored, not promoted: a correction answers only for the fields it
        # names, and an untouched weak match must not become self-acceptable.
        bands = get_settings().import_.confidence
        confidence = coerce_confidence_tier(
            field_mapping=field_mapping,
            detected_flagged=detected.flagged_fields,
            override_keys=set(overrides),
            date_format=detected.date_format,
            t_high=bands.t_high,
            t_med=bands.t_med,
        )
    plan = ReviewedTabularPlan.from_read(
        read.format_info,
        read.result,
        field_mapping=field_mapping,
        date_format=detected.date_format,
        sign_convention=coerce_sign_convention(
            field_mapping=field_mapping, detected=detected.sign_convention
        ),
        number_format=coerce_number_format(
            field_mapping=field_mapping,
            sample_values=detected.sample_values,
            detected=detected.number_format,
        ),
        is_multi_account=detected.is_multi_account,
        confidence=confidence,
        flagged_fields=[f for f in detected.flagged_fields if f not in overrides],
    )
    return plan, detected


def preview_tabular_import(
    file_path: Path,
    request: ImportRequest,
    *,
    source_bytes: bytes | None = None,
    actor_kind: ActorKind = "human",
) -> TabularPreview:
    """Show what importing this file would do. Writes nothing, needs no database.

    ``source_bytes`` is a snapshot the caller already read within the size limit.
    """
    try:
        with get_database(read_only=True) as db:
            return _preview_tabular(db, file_path, request, source_bytes, actor_kind)
    except (DatabaseNotInitializedError, DatabaseKeyError):
        return _preview_tabular(None, file_path, request, source_bytes, actor_kind)


def _preview_tabular(
    db: Database | None,
    file_path: Path,
    request: ImportRequest,
    source_bytes: bytes | None,
    actor_kind: ActorKind,
) -> TabularPreview:
    from moneybin.extractors.tabular.format_detector import TabularLimitError

    source = _open_tabular(db, file_path, request, source_bytes=source_bytes)
    try:
        read = _read_tabular(source)
    except TabularLimitError:  # refused for its size
        raise
    except Exception as exc:
        # As the import: the file is not at fault for the caller's options, nor
        # for bytes that could not be fetched.
        if (isinstance(exc, OSError) and source_bytes is None) or any((
            request.format_name,
            request.sheet,
            request.delimiter,
            request.encoding,
            request.date_format,
        )):
            raise
        error = _unreadable_error(exc)
        if error is exc:
            raise
        raise error from exc
    proposal = _propose_tabular(source, read)
    if len(proposal.df) == 0:
        return TabularPreview(
            read, proposal, "needs_help", diagnosis=diagnose("no_rows", rows_read=0)
        )
    if db is None:  # accounts cannot be checked without one
        return TabularPreview(
            read,
            proposal,
            "needs_decision",
            confirmation=_header_question(read, proposal),
        )
    try:
        prepared = ImportService(db).plan_tabular_preview(
            source, read, proposal, actor_kind=actor_kind
        )
    except Exception as exc:
        code = failure_code(exc)
        if code is None:
            raise
        outcome = failed_outcome(code)
        why = _failure_diagnosis(exc, logged=False) if outcome == "needs_help" else None
        return TabularPreview(read, proposal, outcome, diagnosis=why)
    if prepared.confirmation is not None:
        return TabularPreview(
            read,
            proposal,
            stop_outcome(prepared.confirmation),
            confirmation=prepared.confirmation,
        )
    rows = prepared.importable_rows
    return TabularPreview(
        read,
        proposal,
        "imported" if rows else "needs_help",
        importable_rows=rows,
        diagnosis=prepared.diagnosis,
    )


def declared_date_format_reads_column(
    df: Any,
    field_mapping: dict[str, str],
    date_format: str,
) -> bool:
    """Whether a declared date format reads the mapped date column.

    The import's bar, not the detector's: `detect_date_format` holds a
    declaration to `_MIN_PARSE_RATE` because it decides what detection
    *believes*, while the loader accepts it at `_MIN_OVERRIDE_PARSE_RATE` and
    reports the rows it could not read. A surface that predicts the import —
    `import preview` — has to ask this question rather than the detector's, or
    it reports "not detected" for a format the import will happily use.

    False when no mapped date column exists to read.
    """
    import polars as pl

    from moneybin.extractors.tabular.date_detection import format_parses

    date_column = field_mapping.get("transaction_date")
    if date_column is None or date_column not in df.columns:
        return False
    return format_parses(df[date_column].cast(pl.Utf8).to_list(), date_format)


def _validate_date_format_override(
    df: Any,
    field_mapping: dict[str, str],
    date_format_override: str | None,
) -> None:
    """Refuse a caller date format that cannot read the mapped date column.

    An unreadable strptime string is not a slow failure: the transform drops
    every row it cannot parse and the import reports success with
    rows_loaded=0. Called from two points because it must run *before* any
    success metric on whichever branch reaches it — the first-contact branch
    records an accepted/overridden confirmation before the branches converge,
    and on the CLI path `observations` is live, so that counter applies
    immediately and no rollback undoes it.

    Reads the WHOLE column, not collect_samples' 20-row head: a sample answers
    "what does this look like", this answers "does this format read the
    column", and a dirty prefix must not refuse a file whose remaining rows
    parse.
    """
    if date_format_override is None:
        return
    date_column = field_mapping.get("transaction_date")
    if date_column is None or date_column not in df.columns:
        return
    if declared_date_format_reads_column(df, field_mapping, date_format_override):
        return
    # The column is not named: a heading is text from the file.
    error = UserError(
        f"Date format {date_format_override!r} could not read the date column. "
        "Importing with it would drop most rows. Check the format against the "
        "column's own values.",
        code=error_codes.IMPORT_INVALID_DATE_FORMAT,
    )
    # No counts: the check stops before any row is placed.
    attach_diagnosis(error, diagnose("date_format_mismatch"))
    raise error


def unloadable_plan_question(
    plan: ReviewedTabularPlan, proposal: TabularProposal
) -> ConfirmationRequired | None:
    """What to correct in a plan that no confirmation can load, else ``None``.

    Without this the transform drops every row it cannot parse and the confirm
    "succeeds" with nothing loaded. A corrected mapping needs a fresh preview, not
    a changed confirm call.
    """
    if plan.confidence != "low" and plan.date_format is not None:
        return None
    from moneybin.config import get_settings
    from moneybin.extractors.confidence import tier_for
    from moneybin.extractors.tabular.column_mapper import score_mapping
    from moneybin.services.import_confirmation import classify_unconfirmable_plan

    # The plan stores the tier, not the score. Scoring it with the preview's own
    # flags keeps the refusal naming the fields that earned the tier.
    score, missing_required = score_mapping(
        plan.field_mapping, list(plan.flagged_fields), plan.date_format
    )
    # The tier the preview showed: an unread date alone scores medium.
    bands = get_settings().import_.confidence
    return ConfirmationRequired(
        channel="tabular",
        confidence=Confidence(
            score=score,
            tier="low"
            if plan.confidence == "low"
            else tier_for(score, t_high=bands.t_high, t_med=bands.t_med),
            flagged=tuple(plan.flagged_fields),
            missing_required=missing_required,
        ),
        # Names the file's own columns, so a caller can correct the mapping
        # without guessing one.
        proposed=ProposedMapping(
            field_mapping=dict(plan.field_mapping),
            sample_values=proposal.samples,
            unmapped_columns=proposal.unmapped_columns,
        ),
        samples=proposal.samples,
        # Not the header question: the preview shows it, and replaying the plan
        # is what answers it.
        reason=classify_unconfirmable_plan(
            date_format=plan.date_format,
            field_mapping=plan.field_mapping,
            flagged_fields=list(plan.flagged_fields),
        ),
    )


def _header_question(
    read: TabularRead, proposal: TabularProposal
) -> ConfirmationRequired | None:
    """Whether the row above the detected header is a transaction, if one is in doubt."""
    if not read.result.header_position_ambiguous:
        return None
    return ConfirmationRequired(
        channel="tabular",
        confidence=Confidence(score=0.0, tier="low", flagged=(), missing_required=()),
        proposed=ProposedMapping(
            field_mapping=dict(proposal.plan.field_mapping),
            sample_values=proposal.samples,
            unmapped_columns=proposal.unmapped_columns,
        ),
        reason="header_position_ambiguous",
        samples=proposal.samples,
        header_position_ambiguous_rows=read.result.header_position_ambiguous_rows,
        header_position_ambiguous_header_cells=(
            read.result.header_position_ambiguous_header_cells
        ),
    )


def _gate_header_position_ambiguous(
    read: TabularRead,
    proposal: TabularProposal,
    *,
    tier: str,
    confirm: bool,
    observations: MetricObservations,
) -> None:
    """Ask whether the row above the detected header is a transaction.

    Only ``confirm`` settles it. A column correction does not, although it settles
    the mapping question: it answers which column is which, and letting it stand
    for this too would accept a guess the caller was never shown. Call this before
    counting any resolution, so one refused import never counts as resolved.
    """
    question = _header_question(read, proposal)
    if question is None:
        return
    if confirm:
        _warn_header_confirmed()
        return
    from moneybin.metrics.registry import IMPORT_CONFIRMATIONS_TOTAL

    observations.counter(
        IMPORT_CONFIRMATIONS_TOTAL,
        labels={"channel": "tabular", "tier": tier, "outcome": "declined"},
        disposition="rollback",
    )
    raise ImportConfirmationRequiredError(question)


def _warn_header_confirmed() -> None:
    """Stay visible once the header is confirmed: that settles the risk, not the outcome."""
    logger.warning(
        "⚠️  A row before the detected header also reads as a "
        "transaction. Proceeding with the detected header position "
        "as confirmed — if that row was a real transaction, it was "
        "not imported."
    )


_HONORED_ACCOUNT_SIGNALS: dict[str, frozenset[str]] = {
    "tabular": frozenset({"account", "new_account", "account_metadata"}),
    # OFX names its own accounts (``<ACCTID>``) and a file can carry several,
    # so a single whole-file pin has no coherent target.
    "ofx": frozenset({"account_metadata"}),
    # A PDF is one statement, so a single pin does have a target.
    "pdf": frozenset({"account", "account_metadata"}),
}


def channel_honors_new_account(channel: str) -> bool:
    """Whether this channel can name an account that does not exist yet.

    The channel-keyed form of :func:`honors_new_account`, for the callers that
    already know the channel and have no file to sniff — the inbox sidecar
    decides which account recoveries to print from the pending row's own
    ``channel``. Spelling that as ``channel == "tabular"`` would put a second
    copy of the table beside this one, and the next channel to gain
    ``new_account`` would have to remember both.
    """
    return "new_account" in _HONORED_ACCOUNT_SIGNALS.get(channel, frozenset())


def honors_new_account(file_path: Path) -> bool:
    """Whether this file's channel can name an account that does not exist yet.

    For a caller-supplied name the answer is enforced by
    :func:`reject_unhonored_account_signals` — passing one to a channel that
    would discard it is an error worth stopping for. This is the question its
    *other* caller has to ask first: the inbox's ``inbox/<account-slug>/``
    layout is a filing convention the user never passed as a signal, so a
    folder name must not fail an import the way a wrong flag should. Reads the
    same table the refusal reads, so the two cannot drift.

    False for a file no channel claims: ``import_file`` raises on it anyway,
    with a better message than this helper could give.
    """
    try:
        file_type = _detect_file_type(file_path)
    except ValueError:
        return False
    return channel_honors_new_account(file_type)


def reject_unhonored_account_signals(
    file_type: str,
    *,
    account: str | None = None,
    new_account: str | None = None,
    account_metadata: dict[str, dict[str, str]] | None = None,
) -> None:
    """Refuse an account signal this channel's import path would discard.

    These arguments used to be accepted and dropped on the channels that never
    forwarded them, which is the failure that cannot be noticed: the import
    binds whatever the extractor inferred while the caller believes they chose,
    and nothing at the call site suggests looking. A wrong account is expensive
    to find later and expensive to undo.

    Refuses on the first unhonored signal rather than reporting all of them —
    the caller has to fix one to get to the next, and a channel table beats a
    list of names for understanding why.
    """
    honored = _HONORED_ACCOUNT_SIGNALS.get(file_type)
    if honored is None:  # pragma: no cover — _detect_file_type raised already
        return
    supplied = (
        ("account", account),
        ("new_account", new_account),
        ("account_metadata", account_metadata),
    )
    unhonored = next(
        (name for name, value in supplied if value and name not in honored), None
    )
    if unhonored is None:
        return
    accepted = ", ".join(sorted(honored)) or "none"
    # Names both spellings: this is the one call site the CLI and the MCP tool
    # share, and a CLI user has no parameter called `account_bindings` any more
    # than an agent has a `--account-binding` flag. A refusal that names the
    # other surface's vocabulary is not actionable on the one that raised it.
    raise UserError(
        f"{unhonored} is not supported for a {file_type} import — this channel "
        f"accepts {accepted}. Name the account per detected source account with "
        "an account binding instead (--account-binding on the CLI, "
        "account_bindings via MCP); the import stops and lists them when it "
        "cannot resolve one on its own.",
        code=error_codes.IMPORT_ACCOUNT_SIGNAL_UNSUPPORTED,
    )


def per_file_failure(
    exc: Exception,
) -> tuple[str, str | None, str | None, dict[str, Any] | None]:
    """Return (error_message, error_code, hint, details) for a PerFileResult.

    Public because the single-file MCP path builds its own PerFileResult and
    must reach the same verdict this module's batch loop does.

    Classified errors carry their sanitized message, code, recovery hint, and
    structured `details`. Unclassified ones fall back to the class name with
    nothing else — raw str(e) may embed PII (see extractors/ofx/extractor.py),
    and there is no advice to give for an exception we didn't recognize.

    `details` is the fourth element rather than dropped because it is what an
    agent branches on: a permission failure carries `errno`, `platform`, and
    (on the macOS branch) `protected_root`. Returning only the hint would force
    callers to string-match prose to recover facts the classifier already knew
    — the exact pattern `error_code` exists to replace.
    """
    classified = classify_user_error(exc)
    if classified is None:
        return type(exc).__name__, None, None, None
    code = classified.code
    # An unsupported type is not a bad argument to fix.
    if failure_code(exc) == "unsupported_file_type":
        code = "unsupported_file_type"
    return classified.message, code, classified.hint, classified.details


class ImportAttempt:
    """The ``app.import_log`` row one attempt on a file writes, if it writes one."""

    def __init__(self, db: Database, source: Path) -> None:
        """Snapshot the file's rows; create this before the attempt."""
        self._log = ImportLogRepo(db)
        self._paths = (str(source), str(source.resolve()))
        self._before = self._rows()

    def _rows(self) -> dict[str, tuple[ImportOutcome | None, int]] | None:
        try:
            return self._log.get_source_outcomes(self._paths)
        except duckdb.Error as e:
            logger.warning(f"Could not read import log: {type(e).__name__}")
            return None

    def logged(self) -> tuple[ImportOutcome, int] | None:
        """(outcome, rows) of the row written since the snapshot."""
        if self._before is None:
            return None
        after = self._rows()
        if after is None:
            return None
        for import_id, (outcome, rows) in after.items():
            if import_id not in self._before and outcome is not None:
                return outcome, rows
        return None


def no_rows_reason(result: ImportResult) -> tuple[str, str, str]:
    """(error_code, message, suggestion) for an import that returned no rows."""
    if result.file_type == "ofx" and (result.accounts or result.balances):
        return (
            "no_transactions_balances_loaded",
            "The accounts and balances in this file were loaded, "
            "but it contains no transactions.",
            "No action needed for the balances. If you expected "
            "transactions, export a period that has some.",
        )
    return (
        "no_transactions_imported",
        "No transactions were imported from this file.",
        "Check the file and 'moneybin import history'.",
    )


def _outcome_hint(outcome: ResultOutcome, row_count: int = 0) -> str:
    return f"Outcome: {outcome_phrase(**outcome_fields(outcome, row_count))}."


# Refusals of the caller's answers: the file is fine, a person must answer again.
_REVIEW_AGAIN_PREFIXES = (
    "account_",
    "mutation_",
    "import_account_",
    "import_preview_",
    "import_sign_",
)


@contextmanager
def confirm_outcome_errors(attempt: ImportAttempt | None = None) -> Generator[None]:
    """Name the outcome on whatever error a confirm raises.

    The ``app.import_log`` row ``attempt`` wrote wins. A request to confirm
    passes through: it is a result, and carries its own outcome.
    """
    try:
        yield
    except ImportConfirmationRequiredError:
        raise
    except Exception as exc:
        code = failure_code(exc)
        if code is None:
            raise
        logged = attempt.logged() if attempt else None
        row_count = 0
        if logged:
            outcome, row_count = logged
        elif code.startswith(_REVIEW_AGAIN_PREFIXES):
            outcome = "needs_decision"
        else:
            outcome = failed_outcome(code)
        error = outcome_error(
            exc,
            outcome=outcome,
            row_count=row_count,
            hint=_outcome_hint(outcome, row_count),
        )
        if error is None or error is exc:
            raise
        raise error from exc


def require_rows_imported(result: ImportResult) -> None:
    """Refuse to report a confirmed file that landed no rows as imported."""
    outcome: ResultOutcome = result.outcome or "needs_help"
    if outcome in SUCCESS_OUTCOMES:
        return
    reason, message, suggestion = no_rows_reason(result)
    raise UserError(
        message,
        code=error_codes.IMPORT_NO_TRANSACTIONS_IMPORTED,
        hint=f"{suggestion} {_outcome_hint(outcome)}",
        details={**outcome_fields(outcome), "reason": reason},
    )


def imported_file_result(path: str, result: ImportResult) -> PerFileResult:
    """The per-file row for an import that returned.

    One that landed no rows is ``failed``: it is never counted or worded as
    imported. An outcome the importer did not set is never reported as success.
    """
    outcome: ResultOutcome = result.outcome or "needs_help"
    succeeded = outcome in SUCCESS_OUTCOMES
    error_code = error = hint = None
    if not succeeded:
        error_code, error, hint = no_rows_reason(result)
    diagnosis = _no_rows_diagnosis(result) if outcome == "needs_help" else None
    return PerFileResult(
        path=path,
        status=result.file_status if succeeded else "failed",
        source_type=result.file_type,
        rows_loaded=result.rows_loaded,
        import_id=result.import_id,
        error=error,
        error_code=error_code,
        hint=hint,
        sign_correction_suggested=result.sign_correction_suggested,
        sign_assumed=result.sign_assumed,
        sign_override_replayed=result.sign_override_replayed,
        accounts_created=result.accounts_created,
        outcome=outcome,
        row_count=result.row_count,
        row_kind=row_kind_for(outcome),
        diagnosis=diagnosis,
        choices=needs_help_choices(path, diagnosis),
    )


def _no_rows_diagnosis(result: ImportResult) -> ImportDiagnosis:
    """The diagnosis of an import that returned with no transactions."""
    if result.diagnosis is not None:
        return result.diagnosis
    if result.file_type == "ofx" and (result.accounts or result.balances):
        return diagnose(
            "balances_only", rows_read=0, balances_found=result.balances > 0
        )
    return diagnose("no_rows", rows_read=0)


def _failure_diagnosis(exc: Exception, *, logged: bool) -> ImportDiagnosis:
    """The diagnosis of an import that raised.

    An undiagnosed error with a log row came after the read, while saving; one
    without a row means the file was refused or never opened.
    """
    if (known := attached_diagnosis(exc)) is not None:
        return known
    if logged:
        return diagnose("load_failed")
    return diagnose("file_not_opened" if isinstance(exc, OSError) else "import_refused")


def failed_file_result(
    path: str,
    exc: Exception,
    logged: tuple[ImportOutcome, int] | None,
) -> PerFileResult:
    """The per-file row for an import that raised; ``logged`` wins when present."""
    error, error_code, hint, details = per_file_failure(exc)
    outcome, row_count = logged or (failed_outcome(failure_code(exc)), 0)
    diagnosis = (
        _failure_diagnosis(exc, logged=logged is not None)
        if outcome == "needs_help"
        else None
    )
    return PerFileResult(
        path=path,
        status="failed",
        source_type=None,
        error=error,
        error_code=error_code,
        hint=hint,
        details=details,
        outcome=outcome,
        row_count=row_count,
        row_kind=row_kind_for(outcome),
        diagnosis=diagnosis,
        choices=needs_help_choices(path, diagnosis),
    )


MAX_UNPLACED_TEXT = 5


@dataclass(frozen=True)
class FileCheck:
    """What ``import diagnose`` says about one file."""

    file: PerFileResult
    """The row ``import files`` would report; no import id, nothing was saved."""
    unplaced_text: tuple[str, ...] = ()
    """The person's own unplaced lines, in ``diagnosis.unplaced`` order.

    For a terminal only: never put these in JSON, a log or an agent's output.
    """


def _checked(
    path: Path,
    file_type: str,
    outcome: ResultOutcome,
    row_count: int = 0,
    *,
    diagnosis: ImportDiagnosis | None = None,
    unplaced_text: tuple[str, ...] = (),
) -> FileCheck:
    """A check that reached an outcome without raising."""
    status: Literal[
        "imported", "failed", "confirmation_required", "already_imported"
    ] = "imported"
    if outcome == "already_imported":
        status = "already_imported"
    elif outcome == "needs_decision":
        status = "confirmation_required"
    elif outcome not in SUCCESS_OUTCOMES:
        status = "failed"
    return FileCheck(
        PerFileResult(
            path=str(path),
            status=status,
            source_type=file_type,
            outcome=outcome,
            row_count=row_count,
            row_kind=row_kind_for(outcome),
            diagnosis=diagnosis,
            choices=needs_help_choices(str(path), diagnosis, attempted=False),
        ),
        unplaced_text,
    )


def check_file(path: Path) -> FileCheck:
    """What importing ``path`` would report. Writes nothing, anywhere.

    A database or programmer error raises: it says nothing about the file.
    """
    try:
        if not path.exists():
            raise FileNotFoundError(f"File not found: {path}")
        try:
            # "skip": an ordinary open may upgrade or rebuild what it reads.
            with get_database(read_only=True, migrations="skip") as db:
                require_current_schema(db)
                return ImportService(db).check(path)
        except (DatabaseNotInitializedError, DatabaseKeyError) as exc:
            return _check_without_database(path, exc)
    except _DATABASE_ERRORS:
        raise
    except ImportConfirmationRequiredError as exc:
        return _checked(path, exc.outcome.channel, "needs_decision")
    except Exception as exc:
        if attached_diagnosis(exc) is None and classify_user_error(exc) is None:
            raise
        failed = failed_file_result(str(path), exc, None)
        return FileCheck(
            replace(
                failed,
                choices=needs_help_choices(
                    str(path), failed.diagnosis, attempted=False
                ),
            )
        )


def _check_without_database(path: Path, unopened: Exception) -> FileCheck:
    """The reading stages alone; accounts cannot be checked without a database.

    Raises ``unopened`` for a PDF, whose saved layouts live in the database, and
    for a readable file in a locked database, where an import would fail on it.
    """
    from moneybin.services.import_request import ImportRequest

    file_type = _detect_file_type(path)
    if file_type == "pdf":
        raise unopened
    # Keep these stages in step with ImportService.check.
    if file_type == "ofx":
        canonical = path.resolve()
        raw = canonical.read_bytes()
        _, source_origin = _read_ofx(canonical, raw)
        checked = _check_ofx_rows(path, raw, source_origin)
    else:
        source = _open_tabular(None, path, ImportRequest(), source_bytes=None)
        checked = _check_tabular_rows(source, *_read_for_check(source))
    if checked.file.outcome != "imported":
        return checked
    if isinstance(unopened, DatabaseKeyError):
        raise unopened
    return _checked(path, file_type, "needs_decision")


def _read_ofx(canonical: Path, raw: bytes) -> tuple[Any, str]:
    """Parse an OFX file and name its institution, as ``_import_ofx`` does."""
    from moneybin.extractors.institution_resolution import (
        InstitutionResolutionError,
        resolve_institution,
    )
    from moneybin.extractors.ofx.extractor import parse_ofx_content

    try:
        parsed: Any = parse_ofx_content(raw, source_label=str(canonical))
    except Exception as e:
        raise _invalid_ofx_error(e) from e
    try:
        origin = resolve_institution(
            parsed, file_path=canonical, cli_override=None, interactive=False
        )
    except InstitutionResolutionError as e:
        raise ValueError(str(e)) from e
    return parsed, origin


def _check_ofx_rows(path: Path, raw: bytes, source_origin: str) -> FileCheck:
    """Extract without loading, and report the rows ``_import_ofx`` would."""
    from moneybin.extractors.ofx import OFXExtractor

    try:
        data = OFXExtractor(create_dirs=False).extract_from_file(
            path.resolve(),
            import_id="check",
            source_origin=source_origin,
            source_bytes=raw,
        )
    except Exception as e:
        attach_diagnosis(e, diagnose("file_unreadable"))
        raise
    if len(data["transactions"]):
        return _checked(path, "ofx", "imported", len(data["transactions"]))
    empty = ImportResult(
        file_path=str(path),
        file_type="ofx",
        accounts=len(data["accounts"]),
        balances=len(data["balances"]),
    )
    return _checked(path, "ofx", "needs_help", diagnosis=_no_rows_diagnosis(empty))


def _read_for_check(source: TabularSource) -> tuple[TabularRead, TabularProposal]:
    """Read and lay out a CSV or Excel file, as ``_import_tabular`` does."""
    from moneybin.extractors.tabular.format_detector import TabularLimitError

    try:
        read = _read_tabular(source)
        _require_rows(source, read)
    except TabularLimitError:  # refused for its size
        raise
    except Exception as exc:
        error = _unreadable_error(exc)
        if error is exc:
            raise
        raise error from exc
    return read, _propose_tabular(source, read)


def _check_tabular_rows(
    source: TabularSource, read: TabularRead, proposal: TabularProposal
) -> FileCheck:
    """Refuse the values an import would, without a database to plan it with."""
    plan = proposal.plan
    _validate_date_format_override(proposal.df, plan.field_mapping, plan.date_format)
    path = source.file_path
    matched = proposal.matched_format
    # A detected layout or a doubtful header is asked about before rows are read.
    if matched is not None and not read.result.header_position_ambiguous:
        result = _transform_rows(
            proposal.df,
            plan,
            source_file=path,
            source_type=read.format_info.file_type,
            source_origin=matched.name,
        )
        if not len(result.transactions):
            return _checked_no_rows(path, result, proposal.df)
    return _checked(path, "tabular", "imported")


def _checked_no_rows(path: Path, result: "TransformResult", df: Any) -> FileCheck:
    """A CSV or Excel file none of whose rows would load."""
    diagnosis = _tabular_diagnosis(result, len(df))
    return _checked(
        path,
        "tabular",
        "needs_help",
        diagnosis=diagnosis,
        unplaced_text=tuple(
            ", ".join("" if v is None else str(v) for v in df.row(row.line - 1))
            for row in diagnosis.unplaced[:MAX_UNPLACED_TEXT]
        ),
    )


def _transform_rows(
    df: Any,
    mapping: "ReviewedTabularPlan | ResolvedMapping",
    *,
    source_file: Path,
    source_type: str,
    source_origin: str,
) -> "TransformResult":
    """What the load would accept and reject; rejection ignores the account."""
    from moneybin.extractors.tabular.transforms import transform_dataframe

    if mapping.date_format is None:
        raise RuntimeError("a settled layout has no date format")
    try:
        return transform_dataframe(
            df=df,
            field_mapping=mapping.field_mapping,
            date_format=mapping.date_format,
            sign_convention=mapping.sign_convention,
            number_format=mapping.number_format,
            account_id="preview",
            source_file=str(source_file),
            source_type=source_type,
            source_origin=source_origin,
            import_id="preview",
        )
    except Exception as e:  # classified like the load path's failure
        # Type name only: Polars errors quote the offending cell.
        error = ValueError(f"Transform failed: {type(e).__name__}")
        attach_diagnosis(error, diagnose("transform_failed", rows_read=len(df)))
        raise error from e


def confirmation_file_result(
    path: str, exc: ImportConfirmationRequiredError
) -> PerFileResult:
    """The per-file row for a file that stopped to ask."""
    diagnosis: ImportDiagnosis | None = None
    if isinstance(exc.outcome.proposed, AIAssistanceRequired):
        diagnosis = exc.outcome.proposed.diagnosis or diagnose("unrecognized")
    return PerFileResult(
        path=path,
        status="confirmation_required",
        source_type=None,
        stop=exc.outcome,
        confirmation_payload=confirmation_payload_dict(exc.outcome),
        outcome=stop_outcome(exc.outcome),
        diagnosis=diagnosis,
        choices=needs_help_choices(path, diagnosis),
    )


def _display_label(file_type: str, file_path: Path) -> str:
    """User-facing label for a detected file type.

    ``"tabular"`` is an internal bucket (CSV/TSV/XLSX/Parquet/Feather all
    share one pipeline). Resolve it to the file's actual extension so the
    user sees ``CSV`` / ``XLSX`` / ``OFX`` instead of ``TABULAR``.
    """
    if file_type == "tabular":
        return file_path.suffix.lstrip(".").upper() or "TABULAR"
    return file_type.upper()


def label_account_key(account_name: str) -> str:
    """A native key for an account label, guaranteed non-empty.

    ``slugify`` keeps only ``[a-z0-9]``, so a name written in a non-Latin
    script — or in punctuation alone — slugifies to ``""``. An empty string is
    not a key: every such account lands on the same ``source_native``
    coordinates, so the second one is refused as a contradicting binding and
    its statement never imports at all.

    The fallback digests the label rather than the file, so one name keeps one
    key across files and across pinned and unpinned imports — the property the
    slug already had for names the slug survives.
    """
    from moneybin.utils import slugify

    slug = slugify(account_name)
    if slug:
        return slug
    digest = hashlib.sha256(account_name.encode("utf-8")).hexdigest()
    return f"label-{digest[:12]}"


def _require_distinct_account_keys(cells: Sequence[object], keys: list[str]) -> None:
    """Refuse a file whose different account names derive one key.

    Loading it would file both accounts' transactions under the first one, with
    nothing to show for it. Case and spacing do not make names different: that
    is one name typed twice, and it keeps loading as one account.
    """
    names_by_key: dict[str, dict[str, tuple[str, int]]] = {}
    for row, (cell, key) in enumerate(zip(cells, keys, strict=True), start=1):
        if cell is None:
            continue
        name = str(cell)
        folded = " ".join(name.casefold().split())
        names_by_key.setdefault(key, {}).setdefault(folded, (name, row))
    collisions = [names for names in names_by_key.values() if len(names) > 1]
    if not collisions:
        return
    # The hint reaches an AI app, so a name goes through `written_label`, which
    # drops account numbers; the row still says which name is meant.
    listed = "; ".join(
        " and ".join(
            f"{written_label(name) or 'unnamed'!r} (data row {row})"
            for name, row in names.values()
        )
        for names in collisions
    )
    raise UserError(
        "This file has different account names that MoneyBin cannot tell apart, "
        "so nothing was imported.",
        code=error_codes.IMPORT_ACCOUNT_NAMES_COLLIDE,
        hint=(
            f"{listed}. MoneyBin tells a file's accounts apart by the letters "
            "a-z and digits in their names. Edit the file so different accounts "
            "differ in those, and one account is spelled the same way throughout."
        ),
    )


def _reusable_pinned_keys(
    resolver: AccountResolver,
    *,
    account_id: str,
    source_type: str,
    source_origin: str,
) -> list[str]:
    """Native keys a pinned import may reuse for this account and source.

    The lookup behind both pinned channels, so tabular and PDF answer "what does
    this account already call itself here?" identically and only their policy on
    a non-singleton answer differs.

    Residue is filtered out: a pre-fix pin left the canonical id sitting in the
    source-key column, and reusing THAT would write it straight back into raw —
    the defect this rule exists to remove, not a key to adopt.
    """
    candidates = resolver.accepted_native_keys_for_account(
        account_id=account_id,
        source_type=source_type,
        source_origin=source_origin,
    )
    residue = resolver.account_ids_ever_self_mapped(
        candidates, source_type=source_type, source_origin=source_origin
    )
    return [key for key in candidates if key not in residue]


def bare_account_key(
    file_path: Path,
    *,
    source_bytes: bytes | None = None,
) -> str:
    """Stable, content-unique source key for a single-account file with no caller-supplied identity.

    A filename stem alone is too incidental to be a source identity — two
    different-account files that share a name (two banks' ``statement.csv``)
    would collide on the same ``source_native`` ref and silently merge
    (``account-identity-resolution.md``, Decision 8 corollary). Binding the key
    to file content makes it unique per file while staying stable across the
    confirm round-trip (same bytes → same key) and idempotent on an exact
    re-import. The digest is a disambiguator, NOT an identity claim.
    """
    from moneybin.utils import slugify

    content = file_path.read_bytes() if source_bytes is None else source_bytes
    digest = hashlib.sha256(content).hexdigest()[:12]
    return f"{slugify(file_path.stem) or 'file'}-{digest}"


def rekey_bare_proposals_for_path(
    account_proposals: list[AccountProposalDict], moved_path: Path
) -> None:
    """Repoint bare content-keyed proposals to ``moved_path``'s key, in place.

    The inbox may append a collision suffix when moving a pending file
    (``statement.csv`` → ``statement-1.csv``), changing the stem *after* the
    ``account_confirmation`` proposal was built from the original name. The
    sidecar's ``--account-binding`` command must use the key that
    ``import confirm <moved_path>`` will recompute, so repoint any proposal whose
    key is this file's bare content key (its digest suffix matches the moved
    bytes); real, data-derived source keys are left untouched. A no-op when the
    stem did not change.
    """
    digest = hashlib.sha256(moved_path.read_bytes()).hexdigest()[:12]
    new_key = bare_account_key(moved_path)
    for proposal in account_proposals:
        if str(proposal.get("source_account_key", "")).endswith(f"-{digest}"):
            proposal["source_account_key"] = new_key


# Unambiguous tabular extensions: extension wins, no OFX sniffing attempted.
# (.txt / .dat are excluded because they're generic and may contain OFX content.)
_UNAMBIGUOUS_TABULAR: frozenset[str] = frozenset({
    ".csv",
    ".tsv",
    ".tab",
    ".xlsx",
    ".xls",
    ".parquet",
    ".pq",
    ".feather",
    ".arrow",
    ".ipc",
})


def _detect_file_type(file_path: Path) -> str:
    """Detect file type from extension, falling back to magic-byte sniffing.

    Returns:
        File type string: 'ofx', 'pdf', or 'tabular'.

    Raises:
        ValueError: If the file cannot be classified.
    """
    from moneybin.extractors.ofx.extractor import sniff_ofx_content
    from moneybin.extractors.tabular.format_detector import TABULAR_EXTENSIONS

    suffix = file_path.suffix.lower()
    if suffix in (".ofx", ".qfx", ".qbo"):
        return "ofx"
    if suffix in _UNAMBIGUOUS_TABULAR:
        return "tabular"

    # Magic-byte sniff wins over ambiguous extensions — a .pdf-named file
    # carrying OFX content gets the clear "ofx" route instead of an opaque
    # pdfplumber error downstream.
    if sniff_ofx_content(file_path):
        return "ofx"

    if suffix == ".pdf":
        return "pdf"
    if suffix in TABULAR_EXTENSIONS:
        return "tabular"

    raise ValueError(
        f"Unsupported file type: {suffix}. "
        f"Supported: .ofx, .qfx, .qbo, .pdf, .csv, .tsv, .xlsx, .parquet, .feather"
    )


def detect_import_file_type(file_path: Path) -> str:
    """Expose canonical channel routing to read-only import callers."""
    return _detect_file_type(file_path)


def _selected_tabular_format(
    all_formats: dict[str, TabularFormat], format_name: str | None
) -> TabularFormat | None:
    if not format_name:
        return None
    if format_name not in all_formats:
        raise ValueError(
            f"Unknown format {format_name!r}. Available: {sorted(all_formats)}"
        )
    return all_formats[format_name]


def _reads_by_detection_alone(
    path: Path,
    source_bytes: bytes | None,
    *,
    no_row_limit: bool,
    no_size_limit: bool,
) -> bool:
    """Whether the file reads into rows with none of the caller's read options.

    If it does, an option made the read fail (``--sheet``, ``--delimiter``,
    ``--encoding``, a ``--format``'s settings) and the file is readable.
    """
    from moneybin.extractors.tabular.format_detector import (
        TabularLimitError,
        detect_format,
    )
    from moneybin.extractors.tabular.readers import read_file

    try:
        info = detect_format(
            path, source_bytes=source_bytes, no_size_limit=no_size_limit
        )
        result = read_file(
            path, info, no_row_limit=no_row_limit, source_bytes=source_bytes
        )
    except TabularLimitError:  # refused for its size, so not unreadable
        return True
    except Exception:  # any parser failure means unreadable
        return False
    return len(result.df) > 0


def read_tabular_import_source(
    file_path: Path,
    *,
    db: Database,
    format_name: str | None = None,
    delimiter: str | None = None,
    encoding: str | None = None,
    no_size_limit: bool = False,
) -> bytes:
    """Bound the snapshot with the same selected read settings as import."""
    from moneybin.extractors.tabular.formats import (
        load_builtin_formats,
        load_formats_from_db,
        merge_formats,
    )
    from moneybin.services.tabular_preparation import read_tabular_source

    selected = None
    if format_name:
        selected = _selected_tabular_format(
            merge_formats(load_builtin_formats(), load_formats_from_db(db)), format_name
        )
    settings = resolve_read_settings(selected, delimiter=delimiter, encoding=encoding)
    return read_tabular_source(
        file_path,
        no_size_limit=no_size_limit,
        format_override=settings.format_override,
        delimiter_override=settings.delimiter,
        encoding_override=settings.encoding,
    )


# Fields a caller may capture for a freshly-minted ("new"-bound) account at
# import time. Mirrors the import-time-relevant subset of app.account_settings.
_NEW_ACCOUNT_META_KEYS = frozenset({
    "account_name",
    "account_subtype",
    "last_four",
    "currency_code",
})


def _validate_account_metadata(metadata: dict[str, dict[str, str]] | None) -> None:
    """Validate account_metadata field keys + values before any DB writes.

    Runs up-front (before the Phase-3 resolve()/load writes) so an unknown key or
    a malformed value fails fast. A mid-loop raise would leave the
    ``app.account_links`` rows of already-resolved accounts orphaned with no
    import batch to revert.
    """
    if not metadata:
        return
    from moneybin.services.account_service import AccountSettings

    for meta in metadata.values():
        unknown = set(meta) - _NEW_ACCOUNT_META_KEYS
        if unknown:
            raise ValueError(
                f"Unknown account_metadata field(s): {sorted(unknown)}. "
                f"Valid: {sorted(_NEW_ACCOUNT_META_KEYS)}."
            )
        # Whether the name is free is checked once the accounts are known.
        if meta.get("account_name") is not None:
            check_account_name(meta["account_name"])
        # Construct AccountSettings to trigger its __post_init__ field
        # validation (last_four 4-digits, currency code).
        AccountSettings(
            account_id="_validate_",
            last_four=meta.get("last_four"),
            account_subtype=meta.get("account_subtype"),
            currency_code=meta.get("currency_code"),
        )


def _resolve_binding_targets(
    source_accounts: list[SourceAccount], bindings: AccountBindings
) -> list[str | None]:
    """Per-source-account binding target, accepting a raw key or a positional ref.

    Raises when the two forms name one account with different targets: choosing
    a winner would bind an account to one of two ids the caller asked for, and
    the caller would never learn which — the unrecoverable-by-surprise merge
    this gate exists to prevent.

    Also raises on a key — ref or raw — that names no account in this file.
    Left unchecked either reads as "no binding for this account", so the import
    re-gates with nothing to distinguish a mistyped answer from no answer, and
    the caller re-sends the same binding forever.

    The message never names the file's own source keys. An OFX ``<ACCTID>`` is
    an account number, and this ValueError reaches an MCP caller through
    ``per_file_failure`` — echoing the caller's own unknown keys back is safe
    (they sent them), listing the real ones is not.

    A real source key wins over the positional vocabulary it happens to look
    like, but only where the two readings name the same account.
    ``source_account_key`` is untrusted file content on OFX (the ``<ACCTID>``
    verbatim), so a key of "@0" would otherwise bind both its own account AND
    proposal zero — one answer silently merging two accounts. When the readings
    name *different* accounts the key is refused instead of resolved: picking
    either one delivers the answer to an account the caller was not looking at
    and leaves the other gated behind a ref that no longer reaches it.
    """
    positions = [proposal_ref(index) for index in range(len(source_accounts))]
    valid = set(positions)
    if isinstance(bindings, ProposalBindings):
        if bindings.by_ref.keys() - valid:
            raise ValueError(
                "account_bindings_by_path references an unknown proposal_ref. "
                f"Use this file's proposal refs ({', '.join(positions) or 'none'})."
            )
        return [bindings.by_ref.get(ref) for ref in positions]
    known = {src.source_account_key for src in source_accounts}
    refs = {key for key in bindings if is_proposal_ref(key) and key not in known}
    # A key that is BOTH a real source key and a valid ref for a *different*
    # position has no safe reading. Source-key-wins (below) would answer the
    # account whose key it spells while the caller was looking at the other
    # account's ref — and through a masking surface that ref is the only
    # referent they can reproduce, so the miss is invisible and unrecoverable.
    # Same index is not ambiguous: both readings name the one account.
    for index, src in enumerate(source_accounts):
        key = src.source_account_key
        if key in bindings and key in valid and key != proposal_ref(index):
            raise ValueError(
                f"account_bindings key {key!r} is ambiguous for this file: it is "
                f"the source key for {proposal_ref(index)} and the positional ref "
                f"for {key}. Bind {proposal_ref(index)} by its own ref, and the "
                "other account by its source key — read it from the file itself "
                "(the OFX <ACCTID>, or the account column's value), because the "
                "confirmation masks it."
            )
    if unknown := sorted((refs - valid) | (set(bindings) - refs - known)):
        raise CallerKeyRefusalError(
            f"account_bindings references unknown source key(s). "
            f"This file has {len(source_accounts)} account(s) — bind by "
            f"proposal_ref ({', '.join(sorted(valid)) or 'none'}), or by a "
            "source key exactly as the confirmation reported it.",
            keys=unknown,
        )
    targets: list[str | None] = []
    for index, src in enumerate(source_accounts):
        by_key = bindings.get(src.source_account_key)
        ref = proposal_ref(index)
        by_ref = None if ref in known else bindings.get(ref)
        if by_key is not None and by_ref is not None and by_key != by_ref:
            raise ValueError(
                f"account_bindings has conflicting values for the same account: "
                f"{proposal_ref(index)} and its source key name different "
                "accounts. Send one."
            )
        targets.append(by_key if by_key is not None else by_ref)
    return targets


def _resolve_metadata_keys(
    source_accounts: list[SourceAccount], metadata: dict[str, dict[str, str]]
) -> dict[str, dict[str, str]]:
    """Re-key caller metadata from positional refs onto source keys.

    ``account_bindings`` has taken a ``proposal_ref`` since this gate shipped;
    ``account_metadata`` compared against source keys alone, and the
    confirmation masks ``source_account_key`` — so its refusal asked for a key
    the caller could not read, and naming a newly minted account was unusable on
    the masked path. One vocabulary answers the gate, whichever parameter it
    arrives in.

    Mirrors :func:`_resolve_binding_targets`: a real source key wins over the
    ref it happens to spell, and a key that names no account in this file is
    refused, because ignoring a typo would do the wrong thing invisibly. The
    refusal echoes the caller's own keys and never the file's real ones.
    """
    if not metadata:
        return {}
    known = {src.source_account_key for src in source_accounts}
    source_key_by_ref = {
        proposal_ref(index): src.source_account_key
        for index, src in enumerate(source_accounts)
    }
    resolved: dict[str, dict[str, str]] = {}
    for key, fields in metadata.items():
        target = key if key in known else source_key_by_ref.get(key, key)
        if target in resolved:
            # The ref and the source key for one account, sent together. Same
            # answer-twice problem the binding half refuses: picking a winner
            # would apply one of two metadata sets the caller asked for and
            # never say which.
            raise CallerKeyRefusalError(
                "account_metadata names the same account twice — a key and its "
                "other referent both resolve to one account. Send one.",
                keys=[key],
            )
        resolved[target] = fields
    if unknown := set(resolved) - known:
        raise CallerKeyRefusalError(
            f"account_metadata references unknown source key(s). "
            f"This file has {len(source_accounts)} "
            "account(s) — key each entry by its proposal_ref (@0, @1, …) as "
            "the confirmation reported it, or by a source key.",
            keys=unknown,
        )
    return resolved


def _ratified_binding_refs(targets: list[str | None]) -> dict[str, str]:
    """The caller's answers, re-keyed from whatever they sent to positional refs.

    A surface replaying these must not replay the caller's own keys: on OFX a
    key is the ``<ACCTID>``, and the CLI renders the replay into ``actions[]``,
    which sits outside the redaction walk. Re-keying has to happen here because
    a bound account is skipped by :meth:`_gate_account_proposals` and so never
    reaches ``account_proposals`` for a surface to look its ref up in.

    Takes the resolved targets rather than re-deriving them, so the refs cannot
    disagree with the bindings that were actually applied.

    Total by construction, so a surface can drop the caller's dict entirely:
    :func:`_resolve_binding_targets` raises on a key naming no account in this
    file, and any account a binding names is bound, so every surviving entry
    lands here.
    """
    return {
        proposal_ref(index): target
        for index, target in enumerate(targets)
        if target is not None
    }


def _apply_account_bindings(
    source_accounts: list[SourceAccount], bindings: AccountBindings
) -> tuple[list[SourceAccount], list[str | None]]:
    """Fold each source account's binding into the resolver's input fields.

    Returns the bound accounts and the per-account targets it resolved to reach
    them. Handing the targets back is what lets :func:`_ratified_binding_refs`
    re-key the same answers without resolving them a second time — two
    resolutions of one input could only ever agree or be a bug.

    A binding value of ``"new"`` sets ``force_standalone`` (mint a fresh
    account, skip the merge-candidate pass); any other value is an existing
    canonical ``account_id`` to adopt (``explicit_account_id``). Unbound
    accounts pass through unchanged so the gate can still surface them.

    A binding is keyed by either the raw ``source_account_key`` or the
    positional ``proposal_ref`` the gate surfaced — see :func:`proposal_ref`.

    Raises ``ValueError`` on an empty binding value — ``explicit_account_id=""``
    is falsy and would silently fall through to a fresh mint as if no binding
    were given, discarding the caller's intent ("magic stays visible"). That
    message names the positional ref, never the source key, for the reason
    :func:`_resolve_binding_targets` documents: on OFX the key is an account
    number and this ValueError reaches an MCP caller intact.
    """
    if not bindings:
        return source_accounts, [None] * len(source_accounts)
    targets = _resolve_binding_targets(source_accounts, bindings)
    bound: list[SourceAccount] = []
    for index, (src, target) in enumerate(zip(source_accounts, targets, strict=True)):
        if target is None:
            bound.append(src)
            continue
        if not target.strip():
            # Reject whitespace-only too: CLI input is not stripped (_parse_kv
            # keeps the raw value) and MCP passes JSON as-is, so a bare-spaces
            # value would otherwise be truthy and bind a bogus account_id.
            # Checked before the pin conflict below so a blank value is reported
            # as blank rather than as a contradiction of some other id.
            raise ValueError(
                f"account_bindings entry for {proposal_ref(index)} has an empty "
                'value; name an existing account, or use "new".'
            )
        if target.strip().lower() == "new" and target != "new":
            # "New", "NEW", "new " all fall through to the adopt branch below
            # and become an explicit_account_id. The unknown-id refusal
            # catches them, but in the vocabulary of ids rather than of the
            # keyword the caller plainly meant. Folding case and surrounding
            # space into the keyword instead would be a guess: an account_id is
            # opaque, so "New" cannot be proven to be the keyword rather than
            # an id ("magic stays visible"). Name the near miss and stop.
            raise ValueError(
                f"account_bindings entry for {proposal_ref(index)} is {target!r}; "
                'the mint keyword is exactly "new" (lowercase, no surrounding '
                "spaces). Every other value is read as an existing account."
            )
        if src.explicit_account_id and target != src.explicit_account_id:
            # A caller-supplied account_id already answered this account. The
            # binding used to overwrite it (or clear it, on "new") with nothing
            # said, so the pin the caller asked for vanished — the same
            # two-answers-one-account conflict _resolve_binding_targets refuses,
            # arriving through two parameters instead of one. Restating the same
            # id is agreement, not conflict: an agent answering a gate re-sends
            # what it already had.
            raise ValueError(
                f"account_bindings and account name different accounts for "
                f"{proposal_ref(index)}. Send one."
            )
        if target == "new":
            bound.append(
                dataclasses.replace(
                    src, force_standalone=True, explicit_account_id=None
                )
            )
        else:
            bound.append(dataclasses.replace(src, explicit_account_id=target))
    return bound, targets


def _refuse_contradicted_bindings(
    resolver: AccountResolver,
    source_accounts: list[SourceAccount],
    binding_targets: list[str | None],
) -> None:
    """Reject a binding the resolver would later refuse, before anything loads.

    A bound account skips the proposal loop, so it used to reach ``resolve()``
    unchecked — and on OFX that happens *after* the raw frames are ingested.
    ``_write_native_mapping``'s conflict guard then raised with the rows already
    written and nothing to remove them: the batch finalized ``failed``, but
    ``prep.stg_ofx__transactions`` filters on ``_row_num``, not import status,
    so the statement still surfaced — joined to the very account the binding was
    trying to move it away from. Asking here makes the refusal cost nothing,
    and gives the caller a message naming what to send instead.

    Only ``explicit_account_id`` is checked. A ``force_standalone`` ("new")
    binding over an existing native key adopts at the ladder's strong-ref step
    instead of minting, which is the documented re-import idempotency, not a
    contradiction.

    ``binding_targets`` says which parameter supplied each id — non-None for an
    ``account_bindings`` answer, None for the direct ``account``. The message
    names it, because a refusal that cites an argument the caller never sent
    sends them looking for it instead of at the one they have to change.
    """
    for index, src in enumerate(source_accounts):
        if not src.explicit_account_id:
            continue
        existing = resolver.accepted_native_account_id(src)
        if existing is None or existing == src.explicit_account_id:
            continue
        # Names the positional ref, never source_account_key, for the reason
        # _apply_account_bindings documents: this reaches an MCP caller intact.
        supplied_by = (
            f"account_bindings binds {proposal_ref(index)}"
            if binding_targets[index] is not None
            else f"account binds {proposal_ref(index)}"
        )
        raise CallerKeyRefusalError(
            f"{supplied_by} to a different account, but this file's account is "
            "already accepted onto another one.",
            keys=[src.explicit_account_id],
            remedy=f"Already accepted onto {existing!r}. Bind to it, or re-point "
            "the existing link first.",
        )


def _asks_sign_question(decision: "RouteDecision") -> bool:
    """Whether the statement's amount signs need a person's answer.

    Read it before the sign gate, which returns an answered decision.
    """
    if decision.recipe is None or decision.outcome != "transactions":
        return False
    return decision.rederived_from_sign is not None or (
        decision.recipe.sign_convention == "negative_is_income"
        and decision.matched_format_name is None
    )


def _request_answers(request: ImportRequest, decision: "RouteDecision") -> bool:
    """Whether the request answers this statement; a bare confirm needs a question."""
    confirm = request.confirm and _asks_sign_question(decision)
    return dataclasses.replace(request, confirm=confirm).carries_answer


def _printed_card(decision: "RouteDecision", doc: "PdfDocument") -> PrintedCard | None:
    """The card a statement prints; None unless both its parts are known."""
    issuer = (decision.fp or {}).get("issuer")
    # "unknown" covers every issuer the detector cannot name, so two of them
    # agreeing says nothing. Neither does a name found inside another word.
    if not issuer or issuer == "unknown" or not prints_issuer_as_word(doc, issuer):
        return None
    institution = institution_key(issuer)
    last_four = printed_last_four(decision.metadata.account_id)
    if institution is None or last_four is None:
        return None
    return PrintedCard(
        institution=institution,
        last_four=last_four,
        identifier=printed_identifier(decision.metadata.account_id),
        label=printed_label_key(decision.metadata.account_label),
        # The printed type first: an inverting recipe reads as "credit" even on
        # a statement that prints another type.
        category=account_category(decision.metadata.account_type)
        or account_category(pdf_account_type(decision)),
    )


def _confirmed_card_binding(
    decision: "RouteDecision",
    doc: "PdfDocument",
    identity: PdfAccountIdentity,
    *,
    resolver: AccountResolver,
    confirmed: ConfirmedCard,
    account_name: str,
) -> ProposalBindings | None:
    """Answer this file's account question with the account its card is already on.

    None leaves the question to the gate: another card, a file that already has
    an account, or any other account it could belong to.
    """
    card = _printed_card(decision, doc)
    if card is None or not confirmed.card.covers(
        card, account_key=printed_label_key(account_name)
    ):
        return None
    proposal = resolver.propose(identity.source, fallback=identity.identity_unknown)
    if proposal.adopted_via is not None:
        return None
    if {c.account_id for c in proposal.candidates} - {confirmed.account_id}:
        return None
    if resolver.name_matches_another_account(
        identity.source, account_id=confirmed.account_id
    ):
        return None
    return ProposalBindings({proposal_ref(0): confirmed.account_id})


def _pdf_source_account(
    decision: "RouteDecision",
    *,
    resolver: AccountResolver,
    account_id_override: str | None,
    document_sha256: str,
) -> PdfAccountIdentity:
    """Resolve the identity a PDF statement presents, then apply pin key-borrowing.

    ``derive_pdf_source_account`` builds the pure identity — everything
    ``SourceAccount`` needs from the routed decision and captured metadata,
    with no DB access. This wrapper adds the two ``AccountResolver`` reads a
    pin needs, which is why it stays in ``services/`` rather than
    ``extractors/`` (Invariant: an extractor may not touch the database).

    A pin (agents/users pointing a statement at an existing dim_accounts row)
    says WHICH account this document belongs to. It does not change what the
    document's own key is, so it normally travels in ``explicit_account_id``
    alone and the native key stays derived.

    Except that the derived key is the document's BYTES, and a bank hands out
    a byte-different PDF for the same statement (fresh internal timestamps).
    transaction_id folds the canonical account, which the pin holds still, so
    a re-download that moves only the source key forks staging's
    (transaction_id, account_id) dedup and counts the statement twice. So a
    pin reuses the key this account already answers to — the same rule the
    tabular channel applies, and the reason both call _reusable_pinned_keys.

    Applies whether or not the document names an account, because
    ``derive_pdf_account_identity`` keys EVERY statement by its bytes — an
    anchored one included — so being anchored buys no stability here. The
    collision that document key prevents (two same-issuer/same-last-four
    accounts sharing a key) is a question about inferred identity, and a pin
    states the account outright, so there is nothing left to disambiguate.

    Several remembered keys take the first in the lookup's stable order
    rather than refusing or minting. One key per adopted statement is the
    ordinary state of any card with a history, so minting there would re-open
    the double count for the accounts holding the most; refusing would
    hard-fail an import the user has no --new-account to disambiguate with.
    Which key it lands on does not matter — transaction_id already separates
    the statements — only that both imports of one statement land on the same
    one.

    Gated on the document's own key being unknown, because
    _refuse_contradicted_bindings asks whether the key on THIS SourceAccount
    is accepted elsewhere. Substituting the target's key first answers that
    trivially and loads another account's statement here; a document that
    already named its account keeps saying so.

    "Elsewhere" means another account, not this one. A key the pin target
    already owns contradicts nothing — and it is the ordinary state here,
    because the borrowed import below teaches this document's own key to the
    target. Reading that back as a reason to stop borrowing would send the
    NEXT import of the same regenerated statement to its own digest while the
    previous one sits under the borrowed key, splitting one statement across
    two keys — the exact double count the borrowing exists to prevent.
    """
    identity = derive_pdf_source_account(
        decision,
        account_id_override=account_id_override,
        document_sha256=document_sha256,
    )
    source = identity.source
    document_owner = resolver.accepted_native_account_id(source)
    if account_id_override and document_owner in (None, account_id_override):
        reusable = _reusable_pinned_keys(
            resolver,
            account_id=account_id_override,
            source_type="pdf",
            source_origin=source.source_origin,
        )
        if reusable:
            source = dataclasses.replace(source, source_account_key=reusable[0])
    return PdfAccountIdentity(source=source, identity_unknown=identity.identity_unknown)


@dataclass(frozen=True, slots=True)
class RawTableStat:
    """One row of :meth:`ImportService.raw_data_summary` — per-table row count and date span."""

    schema: str
    table: str
    rows: int
    date_min: date | None
    date_max: date | None


class ImportService:
    """Orchestrates the full file import pipeline.

    Detects file type, extracts and loads to raw tables, runs SQLMesh
    transforms, applies matching, and runs deterministic categorization.
    Both CLI commands and MCP tools call this same service — no
    duplication.
    """

    def __init__(self, db: Database, *, audit: AuditService | None = None) -> None:
        """Initialize ImportService with an open Database connection.

        ``audit`` is keyword-only so existing positional callers
        (``ImportService(db)``) continue to work unchanged. Shared with
        ``ImportsRepo`` so the labels write and its audit row land in one txn.
        """
        self._db = db
        self._audit = audit if audit is not None else AuditService(db)
        self._imports = ImportsRepo(db, audit=self._audit)
        self._pdf_formats = PdfFormatsRepo(db)
        self._import_log = ImportLogRepo(db)
        # The `failed` row owed if this attempt raises inside a caller's
        # transaction, whose rollback takes the logged one with it.
        self._attempt_row: Callable[[], None] | None = None

    def allocate_import_log(
        self,
        *,
        source_type: str,
        format_name: str,
        actor: str,
    ) -> str:
        """Allocate a fresh ``app.import_log`` row and return its ``import_id``.

        Thin wrapper around :meth:`ImportLogRepo.begin_import` that exposes
        the lifecycle to callers (manual entry, future API connectors) that
        don't have a source file but still need an ``import_id`` to
        attribute their raw rows. ``source_type`` must be in the repo's
        allowlist (see ``REVERT_TABLES``); ``actor`` is recorded as the
        ``account_names`` payload so audit consumers can trace which surface
        (cli/mcp) initiated the batch. ``format_name`` is folded into the
        synthetic ``source_file`` key alongside ``source_type`` and
        ``actor`` — callers that share ``source_type`` (e.g. manual cash
        entries and manual investment events both use ``"manual"``) but
        write to different raw tables use distinct ``format_name`` values,
        so this keeps their ``source_file`` keys distinct too. Without it,
        ``revert()``'s superseded-lookup (which matches purely on
        ``source_file``) could cross-match a batch from an unrelated domain.
        """
        return self._import_log.begin_import(
            source_file=f"<{source_type}:{format_name}:{actor}>",
            source_type=source_type,  # type: ignore[arg-type]  # runtime-validated
            source_origin=actor,
            account_names=[actor],
            format_name=format_name,
            format_source="manual",
        )

    def get_import_history(
        self,
        *,
        limit: int = 20,
        import_id: str | None = None,
    ) -> list[dict[str, str | int | None]]:
        """Read ``app.import_log`` batch history — thin wrapper for CLI/MCP.

        Backs ``moneybin import history``, the read path for one entity
        (``ImportLogRepo``) whose write path already goes through this
        service — the extractor is a parsing detail, not the import-batch
        owner.
        """
        return self._import_log.get_import_history(limit=limit, import_id=import_id)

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
        """Read one keyset page of ``app.import_log`` history.

        The paged twin of :meth:`get_import_history`, so the cursored MCP
        read reaches the same service boundary as the unpaged one rather
        than composing ``ImportLogRepo`` itself.
        """
        return self._import_log.get_import_history_page(
            limit=limit,
            snapshot_started_at=snapshot_started_at,
            snapshot_import_id=snapshot_import_id,
            after_started_at=after_started_at,
            after_import_id=after_import_id,
            snapshot_total=snapshot_total,
        )

    def raw_data_summary(self) -> list[RawTableStat]:
        """Return row counts and date ranges for every ``raw.*`` table.

        Backs ``moneybin import status``. Transaction tables (name containing
        ``"transaction"``) additionally report a date range, read from
        ``date_posted_source_date`` for OFX tables and ``transaction_date`` otherwise.
        """
        from sqlglot import exp

        tables = self._db.execute("""
            SELECT table_schema, table_name
            FROM information_schema.tables
            WHERE table_schema = 'raw'
            ORDER BY table_name
        """).fetchall()

        results: list[RawTableStat] = []
        for schema, table in tables:
            safe_schema = exp.to_identifier(schema, quoted=True).sql("duckdb")  # type: ignore[reportUnknownMemberType]  # sqlglot has no stubs
            safe_table = exp.to_identifier(table, quoted=True).sql("duckdb")  # type: ignore[reportUnknownMemberType]  # sqlglot has no stubs
            row_count = self._db.execute(
                f"SELECT COUNT(*) FROM {safe_schema}.{safe_table}"  # sqlglot-quoted catalog identifiers
            ).fetchone()
            count = row_count[0] if row_count else 0

            date_min: date | None = None
            date_max: date | None = None
            if "transaction" in table:
                date_col = (
                    "date_posted_source_date" if "ofx" in table else "transaction_date"
                )
                safe_date_col = exp.to_identifier(date_col, quoted=True).sql("duckdb")  # type: ignore[reportUnknownMemberType]  # sqlglot has no stubs
                try:
                    dates = self._db.execute(
                        f"SELECT MIN(CAST({safe_date_col} AS DATE)), MAX(CAST({safe_date_col} AS DATE)) FROM {safe_schema}.{safe_table}"  # sqlglot-quoted catalog identifiers; date_col from hardcoded map
                    ).fetchone()
                    if dates and dates[0]:
                        date_min, date_max = dates[0], dates[1]
                except (
                    Exception
                ):  # date range is best-effort; any DB failure returns empty range
                    logger.debug(f"Could not get date range for {schema}.{table}")

            results.append(
                RawTableStat(
                    schema=schema,
                    table=table,
                    rows=count,
                    date_min=date_min,
                    date_max=date_max,
                )
            )
        return results

    def _query_date_range(
        self,
        table: str,
        date_expr: str,
        file_path: Path,
    ) -> str:
        """Query min/max date range for a source file from a raw table.

        Both ``table`` and ``date_expr`` are interpolated into SQL — callers
        must only pass hardcoded trusted strings, never user input.

        Args:
            table: Qualified table name (e.g. ``raw.ofx_transactions``).
            date_expr: SQL expression for the date value — may be a bare column
                name (``transaction_date`` or ``date_posted_source_date``).
            file_path: Source file path to filter on.

        Returns:
            Date range string like ``"2024-01-01 to 2024-03-31"``, or empty
            string if unavailable.
        """
        try:
            result = self._db.execute(
                f"""
                SELECT MIN({date_expr}) AS min_date,
                       MAX({date_expr}) AS max_date
                FROM {table}
                WHERE source_file = ?
                """,  # table and date_expr are hardcoded by callers, not user input
                [str(file_path)],
            ).fetchone()
            if result and result[0]:
                return f"{result[0]} to {result[1]}"
        except (
            Exception
        ) as e:  # date range is best-effort; any DB failure returns empty string
            logger.debug(
                f"Could not determine date range from {table}: "
                f"{type(e).__name__} at {exception_origin(e.__cause__ or e)}"
            )
        return ""

    def run_transforms(self) -> bool:
        """Run the prerequisite-aware transform route; fail loudly on any blocker."""
        result = _refresh(self._db, steps=["transform"], actor="import")
        if not result.applied:
            failure = result.error or next(
                (
                    f"{stage.step}: {stage.error}"
                    for stage in result.stages
                    if stage.error
                ),
                "transform did not run",
            )
            raise RuntimeError(f"Transforms failed: {failure}")
        return True

    def _already_imported(
        self,
        path: Path,
        file_type: str,
        *,
        digest: str,
        force: bool,
        sheet: Callable[[], str | None] | None = None,
    ) -> ImportResult | None:
        """The no-op result for a file some finished batch holds, else None.

        Every file channel asks this before it can prompt or fail, because
        importing a file twice is safe and must not read as an error. Two cases
        still raise, because calling them done could hide missing rows: a batch
        that never finished, and a batch at this path with no recorded digest.

        ``sheet`` names the worksheet an Excel import would read, so the other
        sheets of an imported workbook still load. It runs only on a match,
        because naming the default sheet opens the workbook.
        """
        if force:
            return None
        existing = self._import_log.find_existing_import(str(path), file_sha256=digest)
        if (
            existing is not None
            and sheet is not None
            and self._import_log.find_existing_import("", file_sha256=digest)
        ):
            existing = self._import_log.find_existing_import(
                "", file_sha256=digest, source_sheet=sheet() or ""
            )
        if existing is None:
            return None
        existing_id, existing_status = existing
        if existing_status == "importing":
            raise ValueError(
                f"A prior import of this file is in-progress or was "
                f"interrupted (import_id {existing_id[:8]}..., "
                f"status=importing). If the previous run crashed, pass "
                f"--force to start a new batch."
            )
        # An empty path matches no row, so this asks about the content alone.
        if self._import_log.find_existing_import("", file_sha256=digest) is None:
            raise ValueError(
                f"An earlier import from this path (import_id "
                f"{existing_id[:8]}...) recorded no fingerprint, so MoneyBin "
                f"cannot tell whether this is the same file. Pass --force to "
                f"import it."
            )
        from moneybin.services.transform_service import TransformService

        return ImportResult(
            file_path=str(path),
            file_type=file_type,
            import_id=existing_id,
            already_imported=True,
            refresh_owed=TransformService(self._db).freshness().pending,
            outcome="already_imported",
            row_kind="transactions",
        )

    def predict_ofx_stop(self, path: Path, parsed: Any) -> ImportOutcome | None:
        """The stop an OFX import would raise before loading; writes nothing."""
        from moneybin.extractors.institution_resolution import (
            InstitutionResolutionError,
            resolve_institution,
        )
        from moneybin.extractors.ofx.extractor import (
            incoming_ofx_transactions,
            ofx_source_accounts,
        )

        try:
            source_origin = resolve_institution(
                parsed, file_path=path.resolve(), cli_override=None, interactive=False
            )
        except InstitutionResolutionError:
            return "needs_help"
        try:
            self._gate_account_proposals(
                AccountResolver(self._db, actor="system"),
                ofx_source_accounts(parsed, source_origin),
                None,
                channel="ofx",
                incoming_transactions=incoming_ofx_transactions(parsed),
                observations=MetricObservations(),
            )
        except ImportConfirmationRequiredError:
            return "needs_decision"
        return None

    def _import_ofx(
        self,
        file_path: Path,
        request: ImportRequest,
        *,
        interactive: bool = False,
    ) -> ImportResult:
        """Import an OFX/QFX/QBO file via the shared import-batch pipeline.

        Args:
            file_path: Path to the file.
            request: What the caller asked for. ``institution`` is consulted only
                if the resolution chain (FI/ORG → FID lookup → filename) yields
                nothing. ``force`` leaves the previous batch in place and creates
                a new one. Account answers are keyed by OFX ``<ACCTID>`` or ref.
            interactive: If True, prompt for institution when the chain yields
                nothing. False for --yes, MCP, and scripts.

        Returns:
            ImportResult with summary.

        Raises:
            ValueError: When an earlier import of this file never finished, or
                when institution can't be derived.
            ImportConfirmationRequiredError: When an account identity in the file
                is not yet ratified. Raised before any batch is opened.
        """
        from moneybin.extractors.institution_resolution import (
            InstitutionResolutionError,
            resolve_institution,
        )
        from moneybin.extractors.ofx import OFXExtractor
        from moneybin.extractors.ofx.extractor import (
            OFXLoadError,
            incoming_ofx_transactions,
            ofx_source_accounts,
            parse_ofx_content,
        )
        from moneybin.metrics.registry import OFX_IMPORT_BATCHES

        _validate_account_metadata(request.account_metadata)
        # Canonicalize the path so relative + absolute + symlink-resolved
        # variants of the same file are detected as the same source.
        canonical_path = file_path.resolve()

        result = ImportResult(file_path=str(canonical_path), file_type="ofx")
        _t0 = time.monotonic()

        # Wrap read failures as ValueError so MCP's error envelope catches them;
        # otherwise OSError leaks as an internal tool error. PermissionError is
        # deliberately re-raised intact: `classify_user_error` keys the
        # `infra_permission_denied` code and its Full-Disk-Access hint off the
        # exception type, so flattening it to ValueError here would downgrade a
        # TCC/chmod denial to `infra_invalid_input` with no recovery advice —
        # the affordance would work for tabular files but not OFX.
        try:
            with open(canonical_path, "rb") as f:
                raw = f.read()
        except PermissionError:
            IMPORT_ERRORS_TOTAL.labels(source_type="ofx", error_type="read").inc()
            raise
        except OSError as e:
            IMPORT_ERRORS_TOTAL.labels(source_type="ofx", error_type="read").inc()
            raise ValueError(f"Could not read OFX file: {e}") from e
        # Hash the raw bytes, not anything decoded from them — decoding is
        # lossy on non-UTF-8 content, so a digest taken after it would disagree
        # with every other channel's digest for the same file, and they all
        # hash raw bytes.
        digest = source_sha256(canonical_path, raw)

        # Re-import detection: content first, path as the fallback for batches
        # imported before file_sha256 existed. The check sits below the read
        # rather than at the top of the method because institution resolution
        # further down may *prompt*, which a file already imported should never
        # trigger.
        if repeat := self._already_imported(
            canonical_path, "ofx", digest=digest, force=request.force
        ):
            return repeat

        # Parse once for institution resolution and account-identity gating;
        # OFXExtractor.load() (below) parses again internally via
        # extract_from_file. These files are small — the duplicate parse is
        # fine and avoids leaking a parser-internal type into load()'s signature.
        try:
            parsed_ofx: Any = parse_ofx_content(raw, source_label=str(canonical_path))
        except Exception as e:
            IMPORT_ERRORS_TOTAL.labels(source_type="ofx", error_type="parse").inc()
            # Type name, never `e`: ofxparse exception strings can embed
            # payee/amount/memo content from the statement, and this message is
            # no longer log-only — `per_file_failure` puts the classified
            # message on the wire in `PerFileResult.error`, so interpolating
            # `e` here publishes statement contents.
            self._log_unreadable_file(
                canonical_path, source_type="ofx", file_sha256=digest
            )
            raise _invalid_ofx_error(e) from e

        # Resolve institution (raises InstitutionResolutionError on non-interactive failure)
        try:
            source_origin = resolve_institution(
                parsed_ofx,
                file_path=canonical_path,
                cli_override=request.institution,
                interactive=interactive,
            )
        except InstitutionResolutionError as e:
            IMPORT_ERRORS_TOTAL.labels(
                source_type="ofx", error_type="institution_unresolved"
            ).inc()
            raise ValueError(str(e)) from e

        # Enumerate the account identities this file presents and gate on any
        # that aren't ratified yet — BEFORE begin_import, so a gated import opens
        # no batch, ingests no rows, and writes no links. An OFX <ACCTID> is a
        # stable institution-assigned key, so the answer binds for good: the next
        # import of the same account adopts via source_native without re-asking.
        resolver = AccountResolver(self._db, actor="system")
        source_accounts = ofx_source_accounts(parsed_ofx, source_origin)
        metadata = _resolve_metadata_keys(
            source_accounts, request.account_metadata or {}
        )
        source_accounts = self._gate_account_proposals(
            resolver,
            source_accounts,
            request.account_bindings,
            channel="ofx",
            incoming_transactions=incoming_ofx_transactions(parsed_ofx),
        )
        source_accounts = self._with_given_names(resolver, source_accounts, metadata)

        # OFX <ACCTID> values are institution-assigned account numbers, not
        # display names. We pass them through to import_log as-is — the
        # naming asymmetry with tabular's account_names is intentional and
        # documented at the begin_import() call site.
        account_ids = [
            a.account_id for a in parsed_ofx.accounts if a.account_id is not None
        ]
        import_id = self._import_log.begin_import(
            source_file=str(canonical_path),
            source_type="ofx",
            source_origin=source_origin,
            account_names=account_ids,
            file_sha256=digest,
        )
        result.import_id = import_id

        # Extract and write all four raw.ofx_* tables through the encrypted
        # ingest path (OFXExtractor.load(), matching PlaidExtractor's
        # extract+write shape). Wrapped so a failure anywhere inside marks the
        # batch 'failed' instead of leaving app.import_log.status='importing'
        # and blocking re-imports.
        try:
            load_result = OFXExtractor(db=self._db).load(
                canonical_path,
                import_id=import_id,
                source_origin=source_origin,
                # The bytes `digest` was taken from, not a fresh read: a file
                # replaced in between would be recorded as one version and
                # loaded as another, so a later genuine import of the new
                # version reads as a duplicate of the old.
                source_bytes=raw,
            )
        except Exception as e:
            # load() writes each of the three raw.ofx_* tables via
            # on_conflict="upsert" (INSERT OR REPLACE, load-bearing for the
            # FITID-collision repair) and none of their primary keys include
            # import_id. A failure partway through (e.g. accounts landed, then
            # transactions raised) therefore does NOT mean "this import_id's
            # rows are safe to delete" the way tabular/PDF's
            # on_conflict="ignore" writes do: a row already present under an
            # older import_id gets replaced in place and re-stamped with THIS
            # import_id, so a DELETE WHERE import_id = ? here would destroy
            # data from a prior, unrelated import. Finalize with the real
            # partial counts OFXLoadError carries instead of a hardcoded zero
            # or a destructive cleanup.
            #
            # OFXLoadError is raised only once extraction has succeeded and a
            # raw-table write failed, so it is also what keeps the error metric
            # honest now that load() fuses the two phases behind one except:
            # without it, a schema rejection during extraction — which never
            # touches the database — would be counted as a write failure.
            write_failed = isinstance(e, OFXLoadError)
            partial_total = e.rows_loaded.total_rows if write_failed else 0
            partial_transactions = (
                e.rows_loaded.transactions_loaded if write_failed else 0
            )
            self._import_log.finalize_import(
                import_id,
                status="failed",
                rows_total=partial_total,
                rows_imported=partial_transactions,
                outcome="needs_help",
            )
            OFX_IMPORT_BATCHES.labels(status="failed").inc()
            IMPORT_ERRORS_TOTAL.labels(
                source_type="ofx",
                error_type="load" if write_failed else "extract",
            ).inc()
            if not write_failed:
                attach_diagnosis(e, diagnose("file_unreadable"))
            raise

        rows_loaded: dict[str, int] = {
            "accounts": load_result.accounts_loaded,
            "transactions": load_result.transactions_loaded,
            "balances": load_result.balances_loaded,
        }

        # Resolve each OFX account to a canonical account_id, populating
        # app.account_links (source_native + scoped full_number strong refs) so
        # the staging translation JOIN is total for new OFX imports. Additive:
        # raw.ofx_accounts.source_account_key holds the source-native ACCTID. Runs
        # after the raw load so links exist iff their raw account rows landed; a
        # separate try/except finalizes 'failed' rather than leaving the batch
        # stuck in 'importing'. Resolves the SAME list the gate proposed, so the
        # identity confirmed above is exactly the one bound here.
        try:
            created: list[CreatedAccount] = []
            stated = {
                a.account_id: getattr(a, "curdef", None) for a in parsed_ofx.accounts
            }
            for src in source_accounts:
                resolved_account = resolver.resolve(src)
                given = metadata.get(src.source_account_key, {})
                ACCOUNT_LINK_OUTCOMES_TOTAL.labels(
                    result=resolved_account.outcome
                ).inc()
                if minted := created_account(
                    resolved_account,
                    given.get("currency_code"),
                    stated.get(src.source_account_key),
                ):
                    created.append(minted)
                self._capture_new_account_metadata(resolved_account, given)
            result.accounts_created = tuple(created)
        except Exception:
            self._import_log.finalize_import(
                import_id,
                status="failed",
                rows_total=sum(rows_loaded.values()),
                rows_imported=rows_loaded["transactions"],
                outcome="needs_help",
            )
            OFX_IMPORT_BATCHES.labels(status="failed").inc()
            IMPORT_ERRORS_TOTAL.labels(source_type="ofx", error_type="resolve").inc()
            raise

        # Total across all four OFX tables — balance-only statements still
        # count as a successful import. Zero rows means nothing was written
        # (e.g., empty statement period); record as 'failed' so the metric
        # and import log accurately reflect that no data landed.
        total_rows = sum(rows_loaded.values())
        finalize_status: Literal["complete", "partial", "failed"] = (
            "complete" if total_rows > 0 else "failed"
        )
        # IMPORT_RECORDS_TOTAL stays scoped to transactions for cross-source
        # comparability with tabular/Plaid metrics.
        transactions_imported = rows_loaded["transactions"]

        # rows_imported counts transactions, matching ImportResult.row_count;
        # rows_total keeps the all-table count. Outcome keys on transactions like
        # tabular and PDF: a file with accounts or balances but none needs help.
        outcome: ImportOutcome = (
            "imported" if transactions_imported > 0 else "needs_help"
        )
        self._import_log.finalize_import(
            import_id,
            status=finalize_status,
            rows_total=total_rows,
            rows_imported=transactions_imported,
            outcome=outcome,
        )
        result.outcome = outcome
        result.row_kind = "transactions"
        result.row_count = transactions_imported
        OFX_IMPORT_BATCHES.labels(status=finalize_status).inc()
        IMPORT_RECORDS_TOTAL.labels(source_type="ofx").inc(transactions_imported)
        IMPORT_DURATION_SECONDS.labels(source_type="ofx").observe(
            time.monotonic() - _t0
        )

        result.accounts = rows_loaded["accounts"]
        result.transactions = rows_loaded["transactions"]
        result.balances = rows_loaded["balances"]
        result.details = rows_loaded

        if transactions_imported > 0:
            result.date_range = self._query_date_range(
                OFX_TRANSACTIONS.full_name, "date_posted_source_date", canonical_path
            )

        return result

    def _capture_new_account_metadata(
        self,
        resolved: ResolvedAccount,
        metadata: dict[str, str],
        *,
        in_outer_txn: bool = False,
    ) -> None:
        """Write user-supplied metadata for a freshly-minted account to settings.

        Only for a genuinely new account (``outcome="minted_new"``). A
        ``pending_review`` provisional is ``is_new`` too, but accepting its
        proposal abandons the provisional id and would orphan the settings; an
        adopted account keeps the settings it has.

        Field keys + values are validated up-front by ``_validate_account_metadata``
        (before any writes), so this method assumes a clean ``meta``. The write
        lands in ``app.account_settings`` (audited, Invariant 10) for the minted
        id even before the account materializes in ``core.dim_accounts`` — the
        next transform's LEFT JOIN folds the values in (``dim_accounts.sql``).
        The display name is not among them: the mint itself stores it.
        """
        from moneybin.repositories.account_settings_repo import AccountSettingsRepo
        from moneybin.services.account_service import AccountSettings

        meta = {key: value for key, value in metadata.items() if key != "account_name"}
        if not meta:
            return
        if resolved.outcome != "minted_new":
            # Routine: a binding adopted an existing account. Not an error.
            logger.info(
                "account_metadata ignored: account resolved to "
                f"{resolved.outcome!r}, not a new mint."
            )
            return

        # Construct AccountSettings first so its __post_init__ validation runs
        # (last_four 4-digits, currency 3-letter, etc.).
        settings = AccountSettings(
            account_id=resolved.account_id,
            last_four=meta.get("last_four"),
            account_subtype=meta.get("account_subtype"),
            currency_code=meta.get("currency_code"),
        )
        AccountSettingsRepo(self._db, audit=self._audit).set(
            account_id=settings.account_id,
            official_name=settings.official_name,
            last_four=settings.last_four,
            account_subtype=settings.account_subtype,
            holder_category=settings.holder_category,
            currency_code=settings.currency_code,
            credit_limit=settings.credit_limit,
            archived=settings.archived,
            archived_at=settings.archived_at,
            include_in_net_worth=settings.include_in_net_worth,
            default_cost_basis_method=settings.default_cost_basis_method,
            investment_source_type=None,
            investment_source_type_changed_at=None,
            archived_changed_at=None,
            currency_code_changed_at=None,
            default_cost_basis_method_changed_at=None,
            actor="import",
            in_outer_txn=in_outer_txn,
        )

    def _with_given_names(
        self,
        resolver: AccountResolver,
        source_accounts: list[SourceAccount],
        metadata: dict[str, dict[str, str]],
    ) -> list[SourceAccount]:
        """Attach the names given for accounts this import creates, or refuse one.

        Runs before the first resolve, so a name that is taken stops the import
        with nothing written. A name given for an account that already exists is
        ignored, which keeps a re-import with the same metadata working.

        Accounts with a given name come first in the result: a name MoneyBin
        writes takes the next free number, while a given one that a sibling had
        already taken would fail halfway through the resolve pass.
        """
        names = AccountNamesRepo(self._db)
        given: dict[str, str] = {}
        named: list[SourceAccount] = []
        for src in source_accounts:
            name = metadata.get(src.source_account_key, {}).get("account_name")
            if name is None or not resolver.propose(src).is_new:
                named.append(src)
                continue
            name = names.validate(name)
            if account_handle(name) in given:
                raise UserError(
                    "Two accounts in this file were given the same name.",
                    code=error_codes.MUTATION_INVALID_INPUT,
                    hint="Give each account its own account_name.",
                )
            given[account_handle(name)] = src.source_account_key
            named.append(replace(src, given_name=name))
        return sorted(named, key=lambda src: src.given_name is None)

    def _gate_account_proposals(
        self,
        resolver: AccountResolver,
        source_accounts: list[SourceAccount],
        bindings: AccountBindings | None,
        *,
        channel: Channel,
        resolved_mapping: dict[str, str] | None = None,
        fallback_keys: Collection[str] = (),
        incoming_transactions: Mapping[str, Sequence[IncomingTransaction]]
        | None = None,
        observations: MetricObservations = RECORD_NOW,
        printed_card: PrintedCard | None = None,
        pdf_layout_key: str | None = None,
    ) -> list[SourceAccount]:
        """Fold in the caller's answers, then stop on any identity still open.

        Returns the ratified accounts for the resolve pass. Applying the
        bindings here rather than at each call site is what makes "gate what you
        are about to resolve" structural: every channel used to apply-then-gate
        as two statements, and a channel that forgot the first got a gate it
        could never satisfy.

        Propose-then-bind: ``propose()`` is read-only, so an unratified identity
        raises ``ImportConfirmationRequiredError`` (no rows load, no links
        written) and the caller answers with an ``account_bindings`` entry —
        adopt an existing id, or declare ``"new"``. Only then does ``resolve()``
        write anything.

        The predicate is ``AccountProposal.requires_confirm`` in full, both
        clauses: weak merge candidates surface, and so does a source that stated
        no identity at all (``identity_unknown``). A first-contact mint of a
        STATED identity does not — it has nothing to merge into and no other
        answer available, so gating it made a first import of N files cost N
        confirms that each had exactly one legal answer. It is reported instead,
        through ``accounts_created``. A remembered binding never re-asks: the
        second import of the same source hits ``source_native`` in the
        resolution ladder, sets ``adopted_via``, and passes straight through.
        The confirm therefore costs one answer per new account identity, once,
        not one per file.

        Actor-independent by design: an agent never self-picks an account
        identity. It receives the same pre-load stop as a human, surfaced as a
        ``confirmation_required`` envelope. This deliberately drops the earlier
        non-human early return, under which agent-driven imports bound accounts
        with no confirm at all — the path most likely to run unattended and
        least likely to have a wrong binding noticed.

        ``fallback_keys`` names the source keys that get ``propose(fallback=True)``
        — a decision-support pick-list of existing accounts instead of an empty
        ``candidates``, and the flag that sets ``identity_unknown``. Two sources
        opt in, both for the same reason: the bare single-account tabular import
        (no ``--new-account``, no account column) and a PDF whose text yields no
        account anchor. Each would otherwise mint under a filename guess, and an
        empty pick-list would force the user to type a raw account id. Every
        other source leaves it off, because a named account that matches nothing
        should mint, not be offered an unrelated list.

        Metrics are emitted here rather than left to ``resolve()``. The gate
        answers every weak candidate before resolution runs, so no import
        reaches ``resolve()``'s candidate pass any more — the confidence
        histogram it used to feed would read zero for the interactive path.
        ``disposition="rollback"`` because raising is this call's success case.

        ``incoming_transactions`` is keyed by ``source_account_key``, not one
        flat sequence, so a multi-account file (a tabular export with several
        accounts, an OFX file with several ``<STMTRS>`` blocks) probes each
        candidate against only the rows belonging to ITS OWN source account.
        A single shared sequence would let one account's rows count as
        overlap evidence for a sibling account merely because both arrived in
        the same file. A source key with no entry (or an empty tuple) leaves
        every candidate's ``overlap`` at ``None`` — unmeasured, not a
        measured zero — same as passing nothing at all.
        """
        source_accounts, binding_targets = _apply_account_bindings(
            source_accounts, self._resolve_bindings(bindings or {})
        )
        ratified = _ratified_binding_refs(binding_targets)
        _refuse_contradicted_bindings(resolver, source_accounts, binding_targets)
        wanted_fallback = set(fallback_keys)
        names = AccountNamesRepo(self._db)
        reserved: set[str] = set()
        proposals: list[AccountProposalDict] = []
        # enumerate over the FULL list, not the surfaced subset: bindings are
        # applied above, so a ref can only index the file's own accounts.
        # Numbering what gets surfaced would shift every ref as soon as one
        # account resolved strongly.
        for index, src in enumerate(source_accounts):
            # A bound account (explicit_account_id / force_standalone) is already
            # decided; only unratified accounts gate.
            if src.explicit_account_id:
                continue
            if src.force_standalone:
                names.suggest(first_name_for(src), reserved=reserved)
                continue
            proposal = resolver.propose(
                src, fallback=src.source_account_key in wanted_fallback
            )
            own_transactions = (incoming_transactions or {}).get(
                src.source_account_key
            ) or ()
            if own_transactions and proposal.candidates:
                proposal = dataclasses.replace(
                    proposal,
                    candidates=tuple(
                        dataclasses.replace(
                            candidate,
                            overlap=probe_incoming_ledger_overlap(
                                self._db,
                                transactions=own_transactions,
                                against_account_id=candidate.account_id,
                            ),
                        )
                        for candidate in proposal.candidates
                    ),
                )
            if not proposal.requires_confirm and not proposal.is_new:
                continue
            # Every account this file could create reserves its name, so no two
            # suggestions in one file are the same.
            suggested = names.suggest(first_name_for(src), reserved=reserved)
            if proposal.requires_confirm:
                proposals.append(
                    proposal.to_dict(
                        proposal_ref=proposal_ref(index), suggested_name=suggested
                    )
                )
        if not proposals:
            return source_accounts
        from moneybin.extractors.confidence import Confidence
        from moneybin.metrics.registry import (
            ACCOUNT_LINK_OVERLAP_RATIO,
            IMPORT_CONFIRMATIONS_TOTAL,
        )

        # Observe the measured overlap, not the resolver's per-signal constant:
        # the constant is the same for every candidate on a rung, so a histogram
        # of it reported which rungs fired and never whether a proposal was any
        # good. A candidate with no comparable period is skipped rather than
        # recorded as 0.0 — no shared period is absence of evidence, and folding
        # it in as a zero would read as evidence against every such pair.
        for surfaced in proposals:
            for candidate in surfaced["candidates"]:
                comparable = candidate.get("overlap_comparable")
                matched = candidate.get("overlap_matched")
                if type(comparable) is not int or type(matched) is not int:
                    continue
                if comparable == 0:
                    continue
                observations.observe(
                    ACCOUNT_LINK_OVERLAP_RATIO,
                    matched / comparable,
                    labels={},
                    disposition="rollback",
                )
        observations.counter(
            IMPORT_CONFIRMATIONS_TOTAL,
            # tier mirrors the Confidence below: the layout is settled, only the
            # account identity is open.
            labels={"channel": channel, "tier": "high", "outcome": "proposed"},
            disposition="rollback",
        )

        raise ImportConfirmationRequiredError(
            ConfirmationRequired(
                channel=channel,
                # The layout is already settled (tabular: the column mapping
                # resolved; ofx/pdf: nothing to map). Only the account identity
                # is in question, so high/1.0 is honest.
                confidence=Confidence(
                    score=1.0, tier="high", flagged=(), missing_required=()
                ),
                proposed=ProposedMapping(
                    field_mapping=resolved_mapping or {},
                    sample_values={},
                    unmapped_columns=(),
                ),
                reason="account_confirmation",
                account_proposals=proposals,
                card=(printed_card.institution, printed_card.last_four)
                if printed_card
                else None,
                layout_key=pdf_layout_key,
                ratified_bindings=ratified,
            )
        )

    def _resolve_bindings(self, bindings: AccountBindings) -> AccountBindings:
        """Turn each binding's account name, handle or id into an ``account_id``.

        Blank values and spellings of ``"new"`` pass through for
        :func:`_apply_account_bindings` to read or refuse.
        """
        accounts = AccountService(self._db)
        values = bindings.by_ref if isinstance(bindings, ProposalBindings) else bindings
        resolved = {
            key: value
            if value.strip().lower() in ("", "new")
            else accounts.resolve_account(value)
            for key, value in values.items()
        }
        return (
            ProposalBindings(resolved)
            if isinstance(bindings, ProposalBindings)
            else resolved
        )

    def _select_account(
        self, account: str | None, new_account: str | None
    ) -> tuple[str | None, str | None]:
        """The ``account_id`` and new-account name the caller chose for a file."""
        if account and new_account:
            raise UserError(
                "Pass either an existing account or a new account's name, not both.",
                code=error_codes.MUTATION_INVALID_INPUT,
            )
        accounts = AccountService(self._db)
        return (
            accounts.resolve_account(account) if account else None,
            accounts.check_new_account_name(new_account) if new_account else None,
        )

    def _pinned_native_key(
        self,
        *,
        resolver: AccountResolver,
        account_id: str,
        file_path: Path,
        source_bytes: bytes | None,
        source_type: str,
        source_origin: str,
    ) -> str:
        """The native key an import into an existing account should use.

        ``bare_account_key`` hashes the file's bytes, which identifies a
        *document*: stable for an unchanged file, different the moment a
        recurring export grows by a row. ``account_id`` is folded into
        ``transaction_id``, so a rotated key re-keys every row already imported
        and both copies clear the ``(transaction_id, account_id)`` dedup —
        double-counting the overlap, which is the very thing the pin exists to
        prevent. No file-derived key escapes this: a content hash breaks when
        the file grows, a filename breaks when it is renamed.

        So the pin itself carries the identity. Reuse the key this account
        already resolved to for this source. An account that ``--new-account``
        made from a file with no saved format has its key under that name's own
        origin, which this import cannot derive, so that key is looked up next.
        The first import has neither and falls back to the content hash, which
        every later pinned import then finds. Nothing canonical enters the
        key-space — the key stays the one the document itself produced.

        Refuses rather than guesses when the account holds several keys for one
        source: picking one would silently bind this file to whichever sorted
        first.

        Reuse only fires while this file's own key is unclaimed.
        ``_refuse_contradicted_bindings`` looks up whatever key the
        ``SourceAccount`` ends up carrying, so handing it the pin target's
        remembered key makes that lookup resolve to the target and find nothing
        to contradict — and a file already accepted onto another account loads
        here as well, putting one file's transactions on two accounts with no
        per-account view able to show it. ``_pdf_source_account`` is gated the
        identical way; a channel that skips the check is the fork the shared
        ``_reusable_pinned_keys`` exists to prevent.
        """
        # A pre-fix pin left a self-map: the canonical id sitting in the
        # source-key column. Reusing THAT would write it back into raw for this
        # import — the exact defect this change removes — so it is residue to be
        # ignored, never a key to adopt.
        own_key = bare_account_key(file_path, source_bytes=source_bytes)
        if (
            resolver.accepted_native_owner(
                source_type=source_type, source_origin=source_origin, key=own_key
            )
            is not None
        ):
            return own_key
        keys = _reusable_pinned_keys(
            resolver,
            account_id=account_id,
            source_type=source_type,
            source_origin=source_origin,
        )
        if len(keys) == 1:
            return keys[0]
        if len(keys) > 1:
            raise CallerKeyRefusalError(
                f"This account already has {len(keys)} source keys for this "
                f"{source_type} source, so MoneyBin cannot tell which one this "
                "file continues.",
                keys=[account_id],
                remedy="Leave the account out and answer the account question "
                "with a binding instead (--account-binding @0=<account> on the "
                "command line, account_bindings in a tool call).",
            )
        named_key = resolver.key_from_new_account_name(
            account_id=account_id, source_type=source_type
        )
        if named_key is not None and resolver.accepted_native_owner(
            source_type=source_type, source_origin=source_origin, key=named_key
        ) in (None, account_id):
            return named_key
        return own_key

    def _finalize_tabular_batch(
        self,
        import_id: str,
        *,
        rows_total: int,
        rows_imported: int,
        rows_rejected: int = 0,
        rows_skipped_trailing: int = 0,
        rejection_details: list[dict[str, str]] | None = None,
        detection_confidence: str | None = None,
        number_format: str | None = None,
        date_format: str | None = None,
        sign_convention: str | None = None,
        balance_validated: bool | None = None,
        observations: MetricObservations = RECORD_NOW,
        metric_disposition: ObservationDisposition = "commit",
    ) -> ImportOutcome:
        """Finalize a tabular import batch and record the TABULAR_IMPORT_BATCHES metric.

        Returns the outcome written to the log row (needs_help when nothing landed).

        Moved here from ``TabularExtractor.finalize_import_batch`` (MB-248):
        deciding and recording the batch's terminal status is import-batch
        bookkeeping, not tabular parsing, so it belongs beside the other
        ``ImportLogRepo`` calls in this service rather than on the extractor.
        """
        # Zero-row imports (whether all-rejected, all-trailing-skipped, or
        # an entirely empty file) must NOT report "complete" — that would
        # be a green signal for an import that wrote nothing. Map any
        # zero-imported outcome to "failed" so callers can detect it.
        if rows_imported == 0:
            status: Literal["complete", "partial", "failed"] = "failed"
        elif rows_rejected == 0:
            status = "complete"
        else:
            status = "partial"
        observations.counter(
            TABULAR_IMPORT_BATCHES,
            labels={"status": status},
            disposition=metric_disposition,
        )
        outcome: ImportOutcome = "imported" if rows_imported > 0 else "needs_help"
        self._import_log.finalize_import(
            import_id,
            status=status,
            rows_total=rows_total,
            rows_imported=rows_imported,
            outcome=outcome,
            rows_rejected=rows_rejected,
            rows_skipped_trailing=rows_skipped_trailing,
            rejection_details=rejection_details,
            detection_confidence=detection_confidence,
            number_format=number_format,
            date_format=date_format,
            sign_convention=sign_convention,
            balance_validated=balance_validated,
        )
        return outcome

    def _write_tabular_rows(
        self,
        extractor: "TabularExtractor",
        transactions: "pl.DataFrame",
        accounts: "pl.DataFrame",
        *,
        in_outer_txn: bool,
    ) -> int:
        """Write both raw tables in one transaction, so a failure leaves neither."""
        with self._db.transaction(join=in_outer_txn):
            rows_imported = extractor.load_transactions(transactions)
            extractor.load_accounts(accounts)
        return rows_imported

    def prepare_tabular_import(
        self,
        file_path: Path,
        request: ImportRequest,
        *,
        source_bytes: bytes,
        reviewed_plan: ReviewedTabularPlan | None = None,
        held_read: TabularRead | None = None,
        actor_kind: ActorKind = "human",
    ) -> PreparedTabularImport:
        """Work out what an import would do, or what it must ask first.

        Writes nothing. Pass an earlier result's ``read`` as ``held_read`` to
        prepare again with an answer without parsing the file again.
        """
        if _detect_file_type(file_path) != "tabular":
            raise ValueError("Preparation requires a tabular file.")
        source = _open_tabular(
            self._db,
            file_path,
            request,
            source_bytes=source_bytes,
            reviewed_plan=reviewed_plan,
        )
        read = _read_tabular(source, held_read)
        _require_rows(source, read)
        return self.plan_tabular_preview(
            source, read, _propose_tabular(source, read), actor_kind=actor_kind
        )

    def plan_tabular_preview(
        self,
        source: TabularSource,
        read: TabularRead,
        proposal: TabularProposal,
        *,
        actor_kind: ActorKind,
    ) -> PreparedTabularImport:
        """Plan the import without recording that anyone tried it."""
        account_id, account_name = self._select_account(
            source.request.account, source.request.new_account
        )
        unsaved = MetricObservations()
        prepared = self._plan_tabular(
            source,
            read,
            proposal,
            self._tabular_resolver(unsaved),
            account_id=account_id,
            account_name=account_name,
            name_given=account_name is not None,
            actor_kind=actor_kind,
            observations=unsaved,
        )
        if prepared.load is None:
            return prepared
        accepted = self._transform_unsaved(prepared.load)
        if rows := len(accepted.transactions):
            return replace(prepared, importable_rows=rows)
        why = _tabular_diagnosis(accepted, len(prepared.load.layout.df))
        return replace(prepared, importable_rows=0, diagnosis=why)

    def _transform_unsaved(self, plan: TabularLoadPlan) -> "TransformResult":
        """``_transform_rows`` for a planned load."""
        return _transform_rows(
            plan.layout.df,
            plan.layout.mapping,
            source_file=plan.source.file_path,
            source_type=plan.accounts.source_type,
            source_origin=plan.accounts.source_origin,
        )

    def _tabular_resolver(self, observations: MetricObservations) -> AccountResolver:
        return AccountResolver(
            self._db,
            actor="system",
            observations=observations,
        )

    def _import_tabular(
        self,
        file_path: Path,
        request: ImportRequest,
        *,
        source_bytes: bytes | None = None,
        reviewed_plan: ReviewedTabularPlan | None = None,
        held_read: TabularRead | None = None,
        account_name: str | None = None,
        name_given: bool = False,
        account_id: str | None = None,
        actor_kind: "ActorKind" = "human",
        in_outer_txn: bool = False,
        observations: MetricObservations = RECORD_NOW,
    ) -> ImportResult:
        """Import a tabular file: read it, plan the import, then load the plan.

        Args:
            file_path: Path to the file.
            request: What the caller asked for and the answers given so far. An
                unbound account gates when it carries weak candidates, for every
                caller.
            source_bytes: Immutable source object to parse instead of reopening path.
            reviewed_plan: Persisted parse and mapping decisions to replay exactly.
            held_read: An earlier parse of this file, reused when it still fits.
            account_name: Account name for single-account files.
            name_given: Whether a person gave ``account_name`` as the new
                account's name, so it is stored as typed. An inbox folder's
                name is only a label.
            account_id: Id of an existing account (bypasses matching).
            actor_kind: 'human' (always surfaces) or 'agent' (may self-accept at high tier).
            in_outer_txn: Join a caller-owned transaction for every write.
            observations: Where this import records its metrics.

        Returns:
            ImportResult with summary.
        """
        from moneybin.extractors.tabular.format_detector import TabularLimitError

        started = time.monotonic()
        source = _open_tabular(
            self._db,
            file_path,
            request,
            source_bytes=source_bytes,
            reviewed_plan=reviewed_plan,
        )
        # Ahead of the read and every confirmation: a file already imported needs
        # no parse options, mapping, sign or account.
        if repeat := self._tabular_repeat(source):
            return repeat

        try:
            read = _read_tabular(source, held_read)
            _require_rows(source, read)
        except TabularLimitError:  # refused for its size
            raise
        except Exception as exc:
            read_options = (
                request.format_name,
                request.sheet,
                request.delimiter,
                request.encoding,
                request.date_format,
            )
            file_at_fault = self._log_failed_tabular_read(
                file_path,
                source_bytes,
                caller_options=reviewed_plan is None
                and any(option is not None for option in read_options),
                no_row_limit=request.no_row_limit,
                no_size_limit=request.no_size_limit,
            )
            error = _unreadable_error(exc) if file_at_fault else exc
            if error is exc:
                raise
            raise error from exc

        resolver = self._tabular_resolver(observations)
        prepared = self._plan_tabular(
            source,
            read,
            _propose_tabular(source, read),
            resolver,
            account_id=account_id,
            account_name=account_name,
            name_given=name_given,
            actor_kind=actor_kind,
            observations=observations,
        )
        if prepared.confirmation is not None:
            raise ImportConfirmationRequiredError(
                prepared.confirmation, held_read=prepared.read
            )
        if prepared.load is None:
            raise RuntimeError("a prepared import has neither a plan nor a question")
        # Loaded on the connection that planned it, so the plan cannot be stale.
        try:
            return self._load_tabular_plan(
                prepared.load,
                resolver,
                started=started,
                in_outer_txn=in_outer_txn,
                observations=observations,
            )
        except Exception as exc:
            # Accounts are saved ahead of the log row, so its absence proves nothing.
            if attached_diagnosis(exc) is None:
                attach_diagnosis(exc, diagnose("load_failed"))
            raise

    def _tabular_repeat(self, source: TabularSource) -> ImportResult | None:
        """``_already_imported`` for a CSV or Excel file, worksheet by worksheet."""
        from moneybin.extractors.tabular.readers import default_excel_sheet

        path = source.file_path
        return self._already_imported(
            path,
            "tabular",
            digest=source.digest,
            force=source.request.force,
            sheet=(
                lambda: (
                    source.sheet
                    or default_excel_sheet(path, source_bytes=source.source_bytes)
                )
            )
            if path.suffix.lower() in (".xlsx", ".xls")
            else None,
        )

    def _plan_tabular(
        self,
        source: TabularSource,
        read: TabularRead,
        proposal: TabularProposal,
        resolver: AccountResolver,
        *,
        account_id: str | None,
        account_name: str | None,
        name_given: bool,
        actor_kind: ActorKind,
        observations: MetricObservations,
    ) -> PreparedTabularImport:
        """Settle columns, signs and accounts, or stop at the first open question."""
        from moneybin.extractors.tabular.transforms import (
            incoming_tabular_transactions,
        )

        request = source.request
        try:
            layout = self._tabular_layout(
                source,
                read,
                proposal,
                actor_kind=actor_kind,
                observations=observations,
            )
            mapping = layout.mapping
            self._gate_tabular_sign_convention(
                detected_sign=layout.detected_sign,
                sign=request.sign,
                human_sign_confirmation=request.human_sign_confirmation,
                is_first_contact=layout.matched_format is None,
                evidence=layout.sign_evidence_header
                or mapping.field_mapping.get("amount", ""),
                observations=observations,
            )
            accounts = self._tabular_accounts(
                source,
                read,
                layout,
                resolver,
                account_id=account_id,
                account_name=account_name,
                name_given=name_given,
            )
            # Refs first: the confirmation masks source_account_key, so a caller on
            # a multi-account file can only key metadata by the ref it showed them.
            metadata = _resolve_metadata_keys(
                accounts.sources, request.account_metadata or {}
            )
            # Gate on any account identity the caller hasn't ratified. Ledger
            # evidence comes from the raw mapped frame, before transform_dataframe
            # normalizes it further: the gate needs date/amount now, not after a
            # confirm it might never reach.
            sources = self._gate_account_proposals(
                resolver,
                accounts.sources,
                request.account_bindings or {},
                channel="tabular",
                resolved_mapping=dict(mapping.field_mapping),
                fallback_keys=accounts.fallback_keys,
                incoming_transactions=incoming_tabular_transactions(
                    df=layout.df,
                    field_mapping=mapping.field_mapping,
                    date_format=mapping.date_format,
                    sign_convention=mapping.sign_convention,
                    number_format=mapping.number_format,
                    account_ids=accounts.row_keys,
                ),
                observations=observations,
            )
        except ImportConfirmationRequiredError as exc:
            return PreparedTabularImport(
                read=read, plan=proposal.plan, confirmation=exc.outcome
            )
        return PreparedTabularImport(
            read=read,
            plan=proposal.plan,
            load=TabularLoadPlan(
                source=source,
                read=read,
                layout=layout,
                accounts=replace(accounts, sources=sources),
                metadata=metadata,
            ),
        )

    def _tabular_layout(
        self,
        source: TabularSource,
        read: TabularRead,
        proposal: TabularProposal,
        *,
        actor_kind: ActorKind,
        observations: MetricObservations,
    ) -> TabularLayout:
        """Settle the proposed layout, or stop at the question it leaves open."""
        from moneybin.extractors.tabular.sign_convention import (
            validate_explicit_sign_shape,
        )

        request = source.request
        plan = proposal.plan
        matched_format = proposal.matched_format
        if source.reviewed_plan is not None:
            self._gate_replayed_plan(
                source.reviewed_plan, proposal, observations=observations
            )
            # Its preview showed the row, and replaying the plan confirmed it.
            if source.reviewed_plan.header_position_ambiguous:
                _warn_header_confirmed()
        # An unreadable format must refuse before any outcome is recorded: the
        # transform would drop every row and still report success.
        _validate_date_format_override(
            proposal.df, plan.field_mapping, plan.date_format
        )
        if proposal.detected is not None:
            self._gate_detected_plan(
                source,
                read,
                proposal,
                proposal.detected,
                actor_kind=actor_kind,
                observations=observations,
            )
        elif source.reviewed_plan is None:
            _gate_header_position_ambiguous(
                read,
                proposal,
                tier=plan.confidence,
                confirm=request.confirm,
                observations=observations,
            )
        if plan.date_format is None:
            raise RuntimeError("a settled layout has no date format")
        # The tier detection gave, which a caller's corrections do not raise.
        confidence = (
            proposal.detected.confidence if proposal.detected else plan.confidence
        )

        # Record format match and detection confidence metrics
        if matched_format:
            from moneybin.metrics.registry import IMPORT_KNOWN_FORMAT_REUSE_TOTAL

            observations.counter(
                IMPORT_KNOWN_FORMAT_REUSE_TOTAL,
                labels={"channel": "tabular"},
            )
            observations.counter(
                TABULAR_FORMAT_MATCHES,
                labels={
                    "format_name": matched_format.name,
                    "format_source": proposal.format_source,
                },
            )
        observations.counter(
            TABULAR_DETECTION_CONFIDENCE,
            labels={"confidence": confidence},
        )

        # typing.cast has no runtime effect, so an invalid value would otherwise
        # surface deep inside SQLMesh and leave the import log row unfinished.
        if request.sign and request.sign not in get_args(SignConventionType):
            raise UserError(
                f"Invalid sign convention: {request.sign!r}. "
                f"Valid values: {list(get_args(SignConventionType))}.",
                code=error_codes.IMPORT_INVALID_SIGN_CONVENTION,
            )
        if request.number_format and request.number_format not in get_args(
            NumberFormatType
        ):
            raise UserError(
                f"Invalid number format: {request.number_format!r}. "
                f"Valid values: {list(get_args(NumberFormatType))}.",
                code=error_codes.IMPORT_INVALID_NUMBER_FORMAT,
            )
        if request.sign:
            validate_explicit_sign_shape(
                plan.field_mapping,
                cast(SignConventionType, request.sign),
            )

        sign_assumed: SignConventionType | None = None
        if (
            proposal.detected is not None
            and proposal.detected.sign_needs_confirmation
            and not request.sign
            and plan.sign_convention != "negative_is_income"
        ):
            # The CLI's own attention line is the one the user sees.
            sign_assumed = plan.sign_convention
            logger.info(
                "Sign convention is ambiguous (all amounts appear positive). "
                f"Proceeding with '{plan.sign_convention}' — "
                "use --sign to override if expense amounts look wrong."
            )
        return TabularLayout(
            df=proposal.df,
            mapping=ResolvedMapping(
                field_mapping=plan.field_mapping,
                date_format=plan.date_format,
                sign_convention=plan.sign_convention,
                number_format=plan.number_format,
                is_multi_account=plan.is_multi_account,
                confidence=confidence,
            ),
            detected_sign=proposal.detected_sign,
            format_source=proposal.format_source,
            matched_format=matched_format,
            sign_evidence_header=(
                proposal.detected.sign_evidence_header if proposal.detected else None
            ),
            flagged_fields=plan.flagged_fields,
            sign_assumed=sign_assumed,
        )

    def _gate_replayed_plan(
        self,
        reviewed_plan: ReviewedTabularPlan,
        proposal: TabularProposal,
        *,
        observations: MetricObservations,
    ) -> None:
        """Refuse a reviewed plan that no confirmation can make loadable."""
        question = unloadable_plan_question(reviewed_plan, proposal)
        if question is None:
            return
        from moneybin.metrics.registry import IMPORT_CONFIRMATIONS_TOTAL

        observations.counter(
            IMPORT_CONFIRMATIONS_TOTAL,
            labels={
                "channel": "tabular",
                "tier": question.confidence.tier,
                "outcome": "declined",
            },
            disposition="rollback",
        )
        raise ImportConfirmationRequiredError(question)

    def _gate_detected_plan(
        self,
        source: TabularSource,
        read: TabularRead,
        proposal: TabularProposal,
        detected: "MappingResult",
        *,
        actor_kind: ActorKind,
        observations: MetricObservations,
    ) -> None:
        """Ask about a detected layout until the caller or its confidence settles it."""
        from moneybin.config import get_settings
        from moneybin.extractors.tabular.field_aliases import FIELD_ALIASES
        from moneybin.metrics.registry import (
            IMPORT_CONFIRMATIONS_TOTAL,
            IMPORT_DETECTION_SCORE,
            IMPORT_OVERRIDE_TOTAL,
            IMPORT_SELF_ACCEPT_TOTAL,
        )
        from moneybin.services.import_confirmation import (
            Accept,
            ConfirmationRequired,
            Override,
            ProposedMapping,
            classify_unconfirmable_plan,
            resolve_or_confirm,
            tabular_required_fields,
        )

        request = source.request
        plan = proposal.plan
        settings = get_settings()
        bands = settings.import_.confidence
        confidence = detected.to_confidence(t_high=bands.t_high, t_med=bands.t_med)
        proposed = ProposedMapping(
            field_mapping=plan.field_mapping,
            sample_values=proposal.samples,
            unmapped_columns=proposal.unmapped_columns,
        )
        signal: Accept | Override | None = None
        if request.overrides:
            signal = Override(mapping=request.overrides)
        elif request.confirm:
            signal = Accept()

        def count(outcome: str, disposition: ObservationDisposition = "commit") -> None:
            observations.counter(
                IMPORT_CONFIRMATIONS_TOTAL,
                labels={
                    "channel": "tabular",
                    "tier": confidence.tier,
                    "outcome": outcome,
                },
                disposition=disposition,
            )

        # Every detection belongs here, the refused ones too: the confidence
        # bands are tuned from this distribution, so dropping either end biases it.
        observations.observe(
            IMPORT_DETECTION_SCORE,
            confidence.score,
            labels={},
            disposition="either",
        )

        if plan.date_format is None:
            # Unloadable at any tier, and ahead of resolve_or_confirm because an
            # Override settles there even at low.
            count("declined", "rollback")
            outcome = ConfirmationRequired(
                channel="tabular",
                confidence=confidence,
                proposed=proposed,
                reason="unknown_layout",
                samples=dict(proposed.sample_values),
            )
        else:
            outcome = resolve_or_confirm(
                channel="tabular",
                confidence=confidence,
                proposed=proposed,
                available_columns=tuple(proposal.df.columns),
                required_fields=tabular_required_fields(
                    proposed_keys=set(plan.field_mapping),
                    override_keys=set(request.overrides or {}),
                ),
                valid_destinations=tuple(FIELD_ALIASES),
                signal=signal,
                self_accept_enabled=settings.import_.self_accept_high,
                actor_kind=actor_kind,
            )
            if isinstance(outcome, ConfirmationRequired):
                count("declined")

        if isinstance(outcome, ConfirmationRequired):
            if outcome.reason != "unknown_layout":
                raise ImportConfirmationRequiredError(outcome)
            # Name the cause, or every surface prescribes a mapping retry for one
            # a mapping retry cannot answer. A caller who already confirmed has
            # answered the header question.
            asks_header = read.result.header_position_ambiguous and not request.confirm
            raise ImportConfirmationRequiredError(
                replace(
                    outcome,
                    reason=classify_unconfirmable_plan(
                        date_format=plan.date_format,
                        field_mapping=plan.field_mapping,
                        flagged_fields=list(detected.flagged_fields),
                        header_position_ambiguous=asks_header,
                    ),
                    header_position_ambiguous_rows=(
                        read.result.header_position_ambiguous_rows
                        if asks_header
                        else ()
                    ),
                    header_position_ambiguous_header_cells=(
                        read.result.header_position_ambiguous_header_cells
                        if asks_header
                        else ()
                    ),
                )
            )

        # Any gate that can still refuse belongs above the counters below, or one
        # refused import counts as both resolved and declined.
        _gate_header_position_ambiguous(
            read,
            proposal,
            tier=confidence.tier,
            confirm=request.confirm,
            observations=observations,
        )
        if outcome.self_accepted:
            observations.counter(
                IMPORT_SELF_ACCEPT_TOTAL, labels={"channel": "tabular"}
            )
        if isinstance(signal, Override):
            observations.counter(IMPORT_OVERRIDE_TOTAL, labels={"channel": "tabular"})
            count("overridden")
        else:
            count("accepted")

    def _tabular_accounts(
        self,
        source: TabularSource,
        read: TabularRead,
        layout: TabularLayout,
        resolver: AccountResolver,
        *,
        account_id: str | None,
        account_name: str | None,
        name_given: bool,
    ) -> TabularAccounts:
        """List the accounts the file presents, one per native key, unresolved."""
        from moneybin.utils import slugify

        df = layout.df
        file_path = source.file_path
        resolved = layout.mapping
        matched_format = layout.matched_format
        # Determine account info
        source_type = read.format_info.file_type
        if source_type in ("semicolon", "pipe"):
            source_type = "csv"

        # source_origin scopes the source_native key; compute before resolution so
        # raw.* and app.account_links.source_origin stay identical (a later staging
        # JOIN keys on it). Do NOT change how source_origin is derived.
        # This is the EXPORTER / format identity (Monarch / Tiller / bank export,
        # or the account slug for an unregistered single file) — orthogonal to the
        # per-account institution, which is resolved separately and, for
        # multi-account exporters, comes from row data (Decision 8).
        source_origin = (
            matched_format.name
            if matched_format
            else slugify(account_name or "unknown")
        )
        # institution is best-effort metadata feeding the resolver's weak-signal
        # (institution+last4) candidate pass; unknown is allowed.
        institution = resolve_institution_tabular(
            file_path=file_path,
            format_institution=(
                matched_format.institution_name if matched_format else None
            ),
            cli_override=None,  # no --institution flag on tabular yet
        )

        # account_ids stamped on raw are source-NATIVE keys (DP-1); the resolver
        # writes the native->canonical app.account_links mapping as a side effect.
        acct_name_col = resolved.field_mapping.get("account_name")
        acct_num_col = resolved.field_mapping.get("account_number")
        acct_id_to_name: dict[str, str] = {}
        # Parse each display label once: (clean_name, label_last4). Reused by the
        # resolver pass (clean name strips mask text → stronger fuzzy match) and
        # by Stage 5's account_number_masked, so authored_label_parts runs once.
        label_parsed_by_key: dict[str, tuple[str, str | None]] = {}
        # last4 from the mapped account-number column — the authoritative fallback
        # when a label carries none (e.g. "Checking" alongside an "Account Number"
        # column). Keyed by native account key.
        number_last4_by_key: dict[str, str | None] = {}
        # Per-account institution for multi-account exporter formats, from a mapped
        # Institution column (Tiller-style); else None. NEVER the exporter/tool name
        # (Decision 8 exporter/institution split). Single-account keeps the
        # format/file institution unchanged.
        multi_acct_inst: dict[str, str | None] = {}
        # Which institution_name Stage 5 will stamp on raw.tabular_accounts, and
        # therefore the one core.dim_accounts names each account by. Decided here
        # rather than at Stage 5 alone because the mint report has to state it in
        # Phase 3, before any row is written — and two spellings of one
        # expression is exactly how the reported name and the stored one drifted
        # apart. `institution` — resolved from the format or the filename at
        # Stage 1 — is the fallback for an unregistered import, whose
        # matched_format is None.
        per_account_inst = (
            resolved.is_multi_account and not account_id and not account_name
        )
        shared_institution_name = (
            matched_format.institution_name if matched_format else None
        ) or institution

        def raw_institution_name(native_key: str) -> str | None:
            """The institution_name this account's raw row will carry."""
            return (
                multi_acct_inst.get(native_key)
                if per_account_inst
                else shared_institution_name
            )

        # The display-safe label Stage 5 stamps on raw.tabular_accounts. Keyed by
        # native key, and populated ONLY where a human authored the name — the file's
        # account column or --new-account. The bare branch below synthesizes
        # one from the filename, which names the upload rather than the account.
        source_label_by_key: dict[str, str] = {}

        def tabular_name_facts(native_key: str) -> AccountNameFacts:
            """Call after `multi_acct_inst` is filled. A table states no account type."""
            return AccountNameFacts(institution_name=raw_institution_name(native_key))

        # Phase 1 — enumerate the source accounts this file presents (one per
        # native key) WITHOUT resolving, so the account-binding gate can run
        # between enumeration and the writing resolve() pass.
        source_accounts: list[SourceAccount] = []
        # Source keys whose gate offers a fallback pick-list (see the bare branch).
        fallback_keys: set[str] = set()
        if account_id:
            # A pin says which account this file belongs to; it does not rename
            # what the file calls that account. Derive the same native key the
            # unpinned branches below would, and carry the pin in
            # explicit_account_id alone.
            native_key = self._pinned_native_key(
                resolver=resolver,
                account_id=account_id,
                file_path=file_path,
                source_bytes=source.source_bytes,
                source_type=source_type,
                source_origin=source_origin,
            )
            account_ids: str | list[str] = native_key
            # Never parse a last four from the filename or the key: both can end
            # in four digits that are not the account's.
            account_name = file_path.stem or native_key
            acct_id_to_name[native_key] = account_name
            label_parsed_by_key[native_key] = (account_name, None)
            source_accounts.append(
                SourceAccount(
                    source_type=source_type,
                    source_origin=source_origin,
                    source_account_key=native_key,
                    institution=institution,
                    name_facts=tabular_name_facts(native_key),
                    explicit_account_id=account_id,
                    # Deliberately does NOT teach this file's own content key the
                    # way the PDF channel teaches a borrowed document's digest.
                    # There, transaction_id folds the canonical account, so an
                    # extra accepted key is a harmless alias. Here it is derived
                    # FROM the raw key, so an extra key is a second dedup
                    # namespace — and _pinned_native_key reads two keys back as
                    # ambiguity and refuses a file that was never ambiguous. It
                    # would also buy little: this key is the file's bytes, and a
                    # recurring export's bytes change every period, so the key
                    # taught is not the one the next unpinned import derives.
                    # Cost: an unpinned re-import of a CHANGED file stops at the
                    # confirm gate instead of self-recognising. Visible and
                    # safe, and tracked with the rest of the key-identity work.
                )
            )
        elif account_name:
            native_key = label_account_key(account_name)
            account_ids = native_key
            acct_id_to_name[native_key] = account_name
            (
                source_label_by_key[native_key],
                clean_name,
                label_last4,
            ) = authored_label_parts(account_name)
            label_parsed_by_key[native_key] = (clean_name, label_last4)
            if acct_num_col and acct_num_col in df.columns:
                for value in df[acct_num_col].to_list():
                    if l4 := last4_from_account_number(value):
                        number_last4_by_key[native_key] = l4
                        break
            source_accounts.append(
                SourceAccount(
                    source_type=source_type,
                    source_origin=source_origin,
                    source_account_key=native_key,
                    source_label=account_name,
                    given_name=account_name if name_given else None,
                    institution=institution,
                    last_four=label_last4 or number_last4_by_key.get(native_key),
                    name_facts=tabular_name_facts(native_key),
                )
            )
        elif (
            resolved.is_multi_account and acct_name_col and acct_name_col in df.columns
        ):
            account_cells = df[acct_name_col].to_list()
            raw_names = [str(v) if v is not None else "unknown" for v in account_cells]
            account_ids = [slugify(name) for name in raw_names]
            _require_distinct_account_keys(account_cells, account_ids)
            # Keys the file actually named. A blank cell arrives as NULL and is
            # filled with "unknown" above so those rows still have a key to
            # group on — but that filler reads exactly like a name someone
            # typed, and the label rung is reserved for names someone did. Left
            # out here, such an account is named from its bank fields instead.
            authored_keys = {
                aid
                for aid, cell in zip(account_ids, account_cells, strict=True)
                if cell is not None
            }
            for aid, name in zip(account_ids, raw_names, strict=True):
                if aid not in acct_id_to_name:
                    acct_id_to_name[aid] = name
            authored_parts = {
                nk: authored_label_parts(nm) for nk, nm in acct_id_to_name.items()
            }
            label_parsed_by_key = {
                nk: (clean, last4) for nk, (_, clean, last4) in authored_parts.items()
            }
            source_label_by_key.update({
                nk: display
                for nk, (display, _, _) in authored_parts.items()
                if nk in authored_keys
            })
            if acct_num_col and acct_num_col in df.columns:
                for aid, value in zip(
                    account_ids, df[acct_num_col].to_list(), strict=True
                ):
                    if number_last4_by_key.get(aid):
                        continue
                    if l4 := last4_from_account_number(value):
                        number_last4_by_key[aid] = l4
            # Per-account institution from a mapped Institution column (Tiller-style):
            # first non-null value per account key. An institution embedded only in a
            # Monarch-style account LABEL is not parsed here — label→institution
            # parsing is not implemented.
            inst_col = resolved.field_mapping.get("institution_name")
            if inst_col and inst_col in df.columns:
                for nm, inst_val in zip(raw_names, df[inst_col].to_list(), strict=True):
                    key = slugify(nm)
                    if key not in multi_acct_inst and inst_val:
                        multi_acct_inst[key] = str(inst_val)
            source_accounts.extend(
                SourceAccount(
                    source_type=source_type,
                    source_origin=source_origin,
                    source_account_key=native_key,
                    source_label=(
                        acct_id_to_name[native_key]
                        if native_key in authored_keys
                        else None
                    ),
                    institution=multi_acct_inst.get(native_key),
                    last_four=(
                        label_parsed_by_key[native_key][1]
                        or number_last4_by_key.get(native_key)
                    ),
                    name_facts=tabular_name_facts(native_key),
                )
                for native_key in acct_id_to_name
            )
        else:
            # Single-account file with no caller-supplied identity (no
            # --new-account/--account and no account-name column). The
            # account is real but unnamed — surface it through the
            # account_confirmation envelope like every other import ambiguity,
            # not a hard error ("magic stays visible"). The synthetic source key
            # is stable across the confirm round-trip, so an --account-binding
            # answer re-enumerates and applies in Phase 2; --new-account takes
            # the branch above instead.
            native_key = bare_account_key(file_path, source_bytes=source.source_bytes)
            account_ids = native_key
            placeholder_name = file_path.stem or native_key
            acct_id_to_name[native_key] = placeholder_name
            label_parsed_by_key[native_key] = (placeholder_name, None)
            if acct_num_col and acct_num_col in df.columns:
                for value in df[acct_num_col].to_list():
                    if l4 := last4_from_account_number(value):
                        number_last4_by_key[native_key] = l4
                        break
            bare_src = SourceAccount(
                source_type=source_type,
                source_origin=source_origin,
                source_account_key=native_key,
                institution=institution,
                last_four=number_last4_by_key.get(native_key),
                name_facts=tabular_name_facts(native_key),
            )
            source_accounts.append(bare_src)
            # This source has no identity signal at all, so its gate offers a
            # fallback pick-list of existing accounts rather than an empty
            # candidates: [] that would force the user to type a raw account_id.
            # The gate itself is the shared one in Phase 2 — a binding answer
            # (--account-binding <native_key>=<account|new>) re-enters here,
            # binds in Phase 2, and passes through; a MISTYPED binding key fails
            # loud on the known_keys check rather than silently re-eliciting; and
            # an exact-same-file re-import adopts via the resolver's source_native
            # step without re-prompting (idempotency, not a filename guess).
            fallback_keys.add(native_key)

        return TabularAccounts(
            source_type=source_type,
            source_origin=source_origin,
            institution=institution,
            sources=source_accounts,
            fallback_keys=fallback_keys,
            row_keys=account_ids,
            names=acct_id_to_name,
            labels=source_label_by_key,
            parsed_labels=label_parsed_by_key,
            number_last4=number_last4_by_key,
            institution_names={
                key: raw_institution_name(key) for key in acct_id_to_name
            },
        )

    def _load_tabular_plan(
        self,
        plan: TabularLoadPlan,
        resolver: AccountResolver,
        *,
        started: float,
        in_outer_txn: bool,
        observations: MetricObservations,
    ) -> ImportResult:
        """Write one complete plan: its accounts, import batch, rows and format."""
        from moneybin.extractors.tabular import TabularExtractor
        from moneybin.extractors.tabular.extractor import (
            account_default_currencies,
            build_account_dataframe,
            stated_currencies,
        )
        from moneybin.extractors.tabular.formats import save_format_to_db
        from moneybin.extractors.tabular.transforms import transform_dataframe

        source = plan.source
        request = source.request
        file_path = source.file_path
        read = plan.read
        layout = plan.layout
        accounts = plan.accounts
        df = layout.df
        resolved = layout.mapping
        matched_format = layout.matched_format
        result = ImportResult(
            file_path=str(file_path),
            file_type="tabular",
            sign_assumed=layout.sign_assumed,
        )

        # Phase 3 — resolve (writes native->canonical mapping + pending decisions),
        # then capture any caller-supplied metadata for accounts minted this import.
        source_accounts = self._with_given_names(
            resolver, accounts.sources, plan.metadata
        )
        resolved_accounts: list[tuple[str, ResolvedAccount]] = []
        for src in source_accounts:
            resolved_account = resolver.resolve(src, in_outer_txn=in_outer_txn)
            resolved_accounts.append((src.source_account_key, resolved_account))
            observations.counter(
                ACCOUNT_LINK_OUTCOMES_TOTAL,
                labels={"result": resolved_account.outcome},
            )
            self._capture_new_account_metadata(
                resolved_account,
                plan.metadata.get(src.source_account_key, {}),
                in_outer_txn=in_outer_txn,
            )

        # Create import batch
        extractor = TabularExtractor(self._db)
        import_id = self._import_log.begin_import(
            source_file=str(file_path),
            source_type=accounts.source_type,  # type: ignore[arg-type]  # runtime-validated by begin_import
            source_origin=accounts.source_origin,
            account_names=sorted(accounts.names.values()),
            format_name=matched_format.name if matched_format else None,
            format_source=layout.format_source,
            file_sha256=source.digest,
            source_sheet=read.result.sheet_used,
        )
        result.import_id = import_id
        self._note_attempt(
            file_path,
            source_type=accounts.source_type,  # type: ignore[arg-type]  # validated by begin_import above
            file_sha256=source.digest,
        )

        # Stage 4: Transform
        from moneybin.config import get_settings

        tabular_cfg = get_settings().providers.tabular
        try:
            transform_result = transform_dataframe(
                df=df,
                field_mapping=resolved.field_mapping,
                date_format=resolved.date_format,
                sign_convention=resolved.sign_convention,
                number_format=resolved.number_format,
                account_id=accounts.row_keys,
                source_file=str(file_path),
                source_type=accounts.source_type,
                source_origin=accounts.source_origin,
                import_id=import_id,
                balance_pass_threshold=tabular_cfg.balance_pass_threshold,
                balance_tolerance_cents=tabular_cfg.balance_tolerance_cents,
            )
        except (
            Exception
        ) as e:  # re-raised as ValueError after recording rejection in DB
            self._finalize_tabular_batch(
                import_id,
                rows_total=len(df),
                rows_imported=0,
                rows_rejected=len(df),
                observations=observations,
                metric_disposition="rollback",
            )
            observations.counter(
                IMPORT_ERRORS_TOTAL,
                labels={"source_type": accounts.source_type, "error_type": "transform"},
                disposition="rollback",
            )
            # Type name only, same reason as the OFX parse guard above: Polars
            # conversion errors quote the offending cell ("could not convert
            # 'SAFEWAY #123'"), and this message now reaches the wire through
            # `per_file_failure`. The rejection row recorded above keeps the
            # diagnostic detail on the operator's side of the boundary.
            error = ValueError(f"Transform failed: {type(e).__name__}")
            attach_diagnosis(error, diagnose("transform_failed", rows_read=len(df)))
            raise error from e

        # Stage 5: Load — one account record per unique account.
        try:
            stated = stated_currencies(transform_result.transactions)
            defaults = account_default_currencies(
                self._db,
                accounts.names,
                source_type=accounts.source_type,
                source_origin=accounts.source_origin,
                home_currency=ProfileSettingsRepo(self._db).get_home_currency(),
            )
            result.accounts_created = tuple(
                minted
                for key, resolved_account in resolved_accounts
                if (
                    minted := created_account(
                        resolved_account,
                        plan.metadata.get(key, {}).get("currency_code"),
                        stated.get(key),
                        defaults[key],
                    )
                )
            )
            account_df = build_account_dataframe(
                acct_id_to_name=accounts.names,
                source_label_by_key=accounts.labels,
                label_parsed_by_key=accounts.parsed_labels,
                number_last4_by_key=accounts.number_last4,
                institution_by_key=accounts.institution_names,
                file_path=file_path,
                source_type=accounts.source_type,
                source_origin=accounts.source_origin,
                import_id=import_id,
                currency_by_key=stated,
                default_currency_by_key=defaults,
            )
            rows_imported = self._write_tabular_rows(
                extractor,
                transform_result.transactions,
                account_df,
                in_outer_txn=in_outer_txn,
            )
        except Exception:
            if not in_outer_txn:  # else the transaction may already be aborted
                self._finalize_tabular_batch(
                    import_id,
                    rows_total=len(df),
                    rows_imported=0,
                    observations=observations,
                    metric_disposition="rollback",
                )
            observations.counter(
                IMPORT_ERRORS_TOTAL,
                labels={"source_type": accounts.source_type, "error_type": "load"},
                disposition="rollback",
            )
            raise

        result.outcome = self._finalize_tabular_batch(
            import_id,
            rows_total=len(df),
            rows_imported=rows_imported,
            rows_rejected=transform_result.rows_rejected,
            rows_skipped_trailing=read.result.rows_skipped_trailing,
            rejection_details=[
                {"row_number": str(r.row_number), "reason": r.reason}
                for r in transform_result.rejection_details
            ]
            or None,
            detection_confidence=resolved.confidence,
            number_format=resolved.number_format,
            date_format=resolved.date_format,
            sign_convention=resolved.sign_convention,
            balance_validated=transform_result.balance_validated,
            observations=observations,
        )

        # A caller that owns the transaction counts the rows once it commits.
        if not in_outer_txn:
            observations.counter(
                IMPORT_RECORDS_TOTAL,
                labels={"source_type": accounts.source_type},
                amount=rows_imported,
            )
            observations.observe(
                IMPORT_DURATION_SECONDS,
                time.monotonic() - started,
                labels={"source_type": accounts.source_type},
            )

        result.accounts = len(accounts.names)
        result.transactions = rows_imported
        result.row_kind = "transactions"
        result.row_count = rows_imported
        result.details = {
            "transactions": rows_imported,
            "accounts": len(accounts.names),
        }
        result.sign_correction_suggested = transform_result.sign_correction_suggested
        result.field_mapping = dict(resolved.field_mapping)

        if rows_imported == 0:
            result.diagnosis = _tabular_diagnosis(transform_result, len(df))
        else:
            result.date_range = self._query_date_range(
                TABULAR_TRANSACTIONS.full_name, "transaction_date", file_path
            )

        # Auto-save detected format for future imports.
        # Save when EITHER the detector was high/medium confidence (it
        # produced a complete proposal on its own) OR the user supplied an
        # explicit Override (they ratified the resolved mapping themselves,
        # so the resolved mapping is just as trustworthy regardless of the
        # initial detection tier). Previously this gated only on raw
        # detector tier, so a user calling import_confirm with a complete
        # override on a low-tier file got their import to succeed but the
        # --save-format flag was silently ignored.
        user_ratified_via_override = (
            bool(request.overrides) or source.reviewed_plan is not None
        )
        if (
            request.save_format
            and not matched_format
            and (
                resolved.confidence in ("high", "medium") or user_ratified_via_override
            )
            and rows_imported > 0
        ):
            try:
                # skip_rows and skip_trailing_patterns are deliberately NOT
                # persisted here (both take their model default, 0/None): a
                # saved format describes the column layout, not the header's
                # position, so every read re-detects that position fresh —
                # which adapts when a future export of this layout grows one
                # more preamble line, where a pinned position would instead
                # consume a transaction as the header. resolve_read_settings
                # already reads a format's skip_rows of 0 as "no opinion" and
                # lets detection run, so this is the behavior either way — do
                # not "fix" this omission without deciding to change that.
                detected_fmt = TabularFormat(
                    name=accounts.source_origin,
                    # Institution is best-effort metadata; the per-account label
                    # (account_name) must NEVER land here — a format describes a
                    # column layout, not an account (bug #5). "unknown" when no
                    # institution resolved; the exporter/format identity is `name`.
                    institution_name=accounts.institution or "unknown",
                    file_type=read.format_info.file_type,
                    delimiter=read.format_info.delimiter,
                    encoding=read.format_info.encoding,
                    header_signature=list(df.columns),
                    field_mapping=resolved.field_mapping,
                    sign_convention=resolved.sign_convention,
                    date_format=resolved.date_format,
                    number_format=resolved.number_format,
                    multi_account=resolved.is_multi_account,
                    source="detected",
                    times_used=1,
                )
                # Auto-detected format is a system-learned side-effect of the
                # import (source="detected"), not a user's explicit format edit —
                # audit it as actor="system" (Invariant 10).
                save_format_to_db(
                    self._db,
                    detected_fmt,
                    actor="system",
                    in_outer_txn=in_outer_txn,
                )
                logger.info(
                    f"Auto-saved format {accounts.source_origin!r} for future imports"
                )
            except Exception as e:  # format save is best-effort; import succeeded
                # A misdetected header row puts cell values in header_signature.
                logger.debug(
                    f"Could not auto-save format: {type(e).__name__} "
                    f"at {exception_origin(e.__cause__ or e)}"
                )

        return result

    def _raise_pdf_bridge_escalation(
        self,
        canonical: Path,
        doc: "PdfDocument",
        decision: "RouteDecision",
        *,
        file_sha256: str,
        disclosure_consent: DisclosureConsent | None,
        observations: MetricObservations = RECORD_NOW,
    ) -> NoReturn:
        """Stop on a bridge-eligible PDF. Always raises.

        Without ``disclosure_consent`` the proposal is a content-free
        ``AIAssistanceRequired``: no bridge request is built, nothing is audited
        or counted (pdf-disclosure-consent.md section 1). With it, Critical
        fields are redacted, the bridge request is built (the release point),
        the ``smart_import_parse`` row records the consent reference, and
        ``PDF_BRIDGE_EGRESS_TOTAL{outcome="released"}`` is bumped. Shared by
        ``pdf_preview`` and ``_import_pdf`` so both stop identically.
        """
        from moneybin.config import get_settings
        from moneybin.extractors.confidence import Confidence, tier_for

        # Routing guarantees matched_format_name is non-None for
        # replay_reconciliation_failed, but its annotation allows None —
        # falling back to propose_recipe when it's missing avoids ever emitting
        # a replay envelope with no saved recipe to show, which would
        # contradict the BridgeRequest contract.
        is_replay = (
            decision.reason == "replay_reconciliation_failed"
            and decision.matched_format_name is not None
        )
        request_kind = "replay_failed_re_derive" if is_replay else "propose_recipe"
        bands = get_settings().import_.confidence
        confidence_obj = Confidence(
            score=decision.confidence,
            tier=tier_for(decision.confidence, t_high=bands.t_high, t_med=bands.t_med),
            flagged=(),
            missing_required=(),
        )
        if disclosure_consent is not None and not disclosure_consent.covers(
            file_sha256
        ):
            # Consent is bound to the bytes the person saw; these differ.
            logger.info(
                "PDF disclosure consent does not cover these bytes; asking again"
            )
            disclosure_consent = None
        if disclosure_consent is None:
            raise ImportConfirmationRequiredError(
                ConfirmationRequired(
                    channel="pdf",
                    confidence=confidence_obj,
                    proposed=AIAssistanceRequired(
                        file_path=str(canonical),
                        file_sha256=file_sha256,
                        # The one field every consent surface already shows.
                        decision_reason=decision.reason_detail,
                        request_kind=request_kind,
                        diagnosis=_pdf_diagnosis(doc, decision),
                    ),
                    reason="ai_assistance_required",
                )
            )
        payload = self._release_pdf_bridge_payload(
            canonical,
            doc,
            decision,
            request_kind=request_kind,
            file_sha256=file_sha256,
            consent=disclosure_consent,
            observations=observations,
        )
        raise ImportConfirmationRequiredError(
            ConfirmationRequired(
                channel="pdf",
                confidence=confidence_obj,
                proposed=payload,
                reason=(
                    "validation_failure"
                    if request_kind == "replay_failed_re_derive"
                    else "unknown_layout"
                ),
            )
        )

    def _release_pdf_bridge_payload(
        self,
        canonical: Path,
        doc: "PdfDocument",
        decision: "RouteDecision",
        *,
        request_kind: Literal["propose_recipe", "replay_failed_re_derive"],
        file_sha256: str,
        consent: DisclosureConsent,
        observations: MetricObservations,
    ) -> BridgePayload:
        """Redact, build, audit and count one consented bridge release."""
        import functools

        from moneybin.extractors.pdf import bridge
        from moneybin.extractors.pdf.redaction import redact_critical
        from moneybin.metrics.registry import PDF_BRIDGE_EGRESS_TOTAL
        from moneybin.privacy.disclosure import (
            REDACTION_POLICY_VERSION,
            terms_version_for,
        )

        # For replay failures, surface both the saved format name AND the actual
        # recipe patterns the agent needs to inspect and propose a refreshed
        # version. Carrying only the name forces a first-contact parse,
        # defeating the point of the replay path.
        # recipe_for_agent, not model_dump: `sign_ratified` is not the agent's to
        # see or return (bridge.parse_bridge_response rejects a response naming it).
        saved_recipe = (
            {
                "name": decision.matched_format_name,
                "recipe": bridge.recipe_for_agent(decision.recipe)
                if decision.recipe is not None
                else None,
            }
            if request_kind == "replay_failed_re_derive"
            else None
        )
        redact = functools.partial(
            redact_critical,
            account_identifiers=_pdf_account_identifiers(doc, decision, file_sha256),
        )
        bridge_request = bridge.build_bridge_request(
            doc,
            request_kind=request_kind,
            redact=redact,
            saved_recipe_for_re_derive=saved_recipe,
        )
        host = consent.host
        self._audit.record_audit_event(
            action="smart_import_parse",
            target=("raw", "pdf_seeds", str(canonical)),
            before=None,
            after={
                "request_kind": request_kind,
                "fingerprint": bridge_request.fingerprint,
                "source_file": bridge_request.source_file,
                "decision_reason": decision.reason,
            },
            actor="system",
            context={
                "decision_reason": decision.reason,
                "confidence": decision.confidence,
                "file_sha256": file_sha256,
                "approved_via": consent.approved_via,
                "grant_id": consent.grant_id,
                "binding_id": consent.binding_id,
                "remembered": consent.remembered,
                "recipient": host.recipient_key,
                "identified": host.identified,
                "terms_version": terms_version_for(host),
                "redaction_policy_version": REDACTION_POLICY_VERSION,
            },
        )
        observations.counter(
            PDF_BRIDGE_EGRESS_TOTAL,
            labels={"outcome": "released"},
            disposition="rollback",
        )
        return BridgePayload(payload=dataclasses.asdict(bridge_request))

    def record_disclosure_decision(
        self,
        *,
        host: "AIHost",
        outcome: Literal["approved", "declined", "timeout", "expired"],
        approved_via: DisclosureApproval,
        remembered: bool,
        grant_id: str | None,
        pending: Sequence[AIAssistanceRequired],
        refusal_code: str | None = None,
        binding_id: str | None = None,
        released: bool = False,
    ) -> None:
        """Audit one consent decision covering ``pending``; no document content.

        ``refusal_code`` is the error code behind a refused relay token or flag;
        ``binding_id`` joins a one-time decision to its ``smart_import_parse`` row;
        ``released`` says whether any content actually left after an approval.
        """
        from moneybin.metrics.registry import PDF_DISCLOSURE_CONSENT_TOTAL
        from moneybin.privacy.disclosure import (
            REDACTION_POLICY_VERSION,
            terms_version_for,
        )

        self._audit.record_audit_event(
            action="smart_import_consent",
            target=("app", "ai_consent_grants", grant_id),
            before=None,
            after={
                "outcome": outcome,
                "approved_via": approved_via,
                "recipient": host.recipient_key,
                "identified": host.identified,
                "terms_version": terms_version_for(host),
                "redaction_policy_version": REDACTION_POLICY_VERSION,
                "remembered": remembered,
                "grant_id": grant_id,
                "binding_id": binding_id,
                "released": released,
                "file_sha256s": sorted(p.file_sha256 for p in pending),
                # The code alone: unplaced-row detail follows it after a colon.
                "decision_reason": ",".join(
                    sorted({p.decision_reason.partition(":")[0] for p in pending})
                ),
                "refusal_code": refusal_code,
            },
            actor="system",
        )
        PDF_DISCLOSURE_CONSENT_TOTAL.labels(
            outcome=outcome, approved_via=approved_via
        ).inc()

    def pdf_preview(
        self,
        file_path: Path,
        *,
        confirm: bool = False,
        sign: str | None = None,
        source_bytes: bytes | None = None,
        disclosure_consent: DisclosureConsent | None = None,
    ) -> PdfPreviewResult:
        """Run the Phase 2a routing state machine on a PDF without importing.

        Same machinery as ``_import_pdf`` but no side effects on raw tables and
        no ``app.import_log`` row:

        - Deterministic success (``decision.outcome == "transactions"``):
          returns ``PdfPreviewResult(deterministic=True, ...)`` with the row
          count and fingerprint. The caller can then call ``import_files``
          to actually load.
        - Bridge-eligible failure (``decision.outcome == "seed"`` with a
          ``BRIDGE_ELIGIBLE_REASONS`` reason) raises
          ``ImportConfirmationRequiredError``. Without ``disclosure_consent``
          it carries a content-free ``AIAssistanceRequired`` and writes
          nothing. With it, the redacted ``BridgePayload`` is released, the
          ``smart_import_parse`` audit row is written and
          ``PDF_BRIDGE_EGRESS_TOTAL{outcome="released"}`` is bumped.
        - Scanned / image-only PDF: raises the ``import_pdf_no_text_layer``
          ``UserError``, as ``_import_pdf`` does. Nothing leaves.
        - Any other statement it could not read: raises
          ``PDFNeedsExtractionError``, as ``_import_pdf`` does.
        - Not a statement: returns ``PdfPreviewResult(deterministic=False, ...)``,
          or raises ``PDFNoTablesError`` when it has no table to store.
        - Auto-derived credit-card statement: raises
          ``ImportConfirmationRequiredError`` carrying a
          ``SignConventionProposal`` — the same gate ``_import_pdf`` applies, so
          preview and import agree on what the statement will do to the ledger.
          ``confirm=True`` (or an explicit ``sign=``) previews past it.

        This is a read-mostly path: the only side effects are the audit row
        and metric bump of a consented release. No ``raw.*`` rows land.

        Args:
            file_path: Path to the PDF to preview.
            confirm: Ratify an auto-derived sign inversion instead of raising.
            sign: Override the detected sign convention (``SignConventionType``).
            source_bytes: Immutable PDF object to extract instead of reopening path.
            disclosure_consent: An adapter-verified consent; releases content.
        """
        from moneybin.extractors.pdf.extractor import PDFExtractor, needs_password
        from moneybin.extractors.pdf.routing import route_pdf_import

        canonical = file_path.resolve()
        try:
            if source_bytes is None:
                doc = PDFExtractor().extract(canonical)
            else:
                doc = PDFExtractor().extract(canonical, source_bytes=source_bytes)
        except Exception as exc:
            if isinstance(exc, OSError) and source_bytes is None:  # never opened
                raise
            error = _unreadable_error(
                exc, "password_protected" if needs_password(exc) else "file_unreadable"
            )
            if error is exc:
                raise
            raise error from exc
        if not doc.text_lines and not doc.tables:
            raise _no_text_layer_error()
        try:
            decision = route_pdf_import(doc, self._db)
        except _DATABASE_ERRORS:  # routing also reads saved layouts
            raise
        except Exception as exc:
            error = _unreadable_error(exc, "unrecognized")
            if error is exc:
                raise
            raise error from exc
        decision = self._gate_pdf_sign_convention(
            decision, doc=doc, sign=sign, confirm=confirm
        )

        file_sha256 = source_sha256(canonical, source_bytes)
        if decision.outcome == "transactions":
            return PdfPreviewResult(
                file_path=str(canonical),
                deterministic=True,
                decision_reason=decision.reason,
                confidence=decision.confidence,
                row_count=len(decision.rows),
                fingerprint=_redacted_fingerprint(doc, decision, file_sha256),
                account_unconfirmed=self._pdf_account_unconfirmed(
                    canonical, decision, file_sha256
                ),
            )

        if decision.reason in BRIDGE_ELIGIBLE_REASONS:
            if decision.unplaced and disclosure_consent is None:
                # A terminal prints warnings; its consent prompt names no reason.
                logger.warning(f"PDF statement not read: {decision.unplaced_summary}")
            # Always raises; content leaves only under disclosure_consent.
            self._raise_pdf_bridge_escalation(
                canonical,
                doc,
                decision,
                file_sha256=file_sha256,
                disclosure_consent=disclosure_consent,
            )

        if _is_unreadable_statement(doc, decision):
            unread = PDFNeedsExtractionError(decision.reason, decision.unplaced_summary)
            attach_diagnosis(unread, _pdf_diagnosis(doc, decision))
            raise unread
        if not doc.tables:
            raise PDFNoTablesError()

        # Not a statement: an import would store its tables.
        return PdfPreviewResult(
            file_path=str(canonical),
            deterministic=False,
            decision_reason=decision.reason,
            confidence=decision.confidence,
            row_count=sum(1 for _ in doc.iter_rows()),
            fingerprint=_redacted_fingerprint(doc, decision, file_sha256),
        )

    def _pdf_account_unconfirmed(
        self, canonical: Path, decision: "RouteDecision", file_sha256: str
    ) -> bool:
        """Whether the import's account gate would stop; writes nothing."""
        resolver = AccountResolver(self._db, actor="system")
        identity = _pdf_source_account(
            decision,
            resolver=resolver,
            account_id_override=None,
            document_sha256=file_sha256,
        )
        try:
            self._gate_account_proposals(
                resolver,
                [identity.source],
                None,
                channel="pdf",
                fallback_keys=identity.fallback_keys,
                incoming_transactions={
                    identity.source.source_account_key: incoming_pdf_transactions(
                        decision
                    )
                },
                observations=MetricObservations(),
            )
        except ImportConfirmationRequiredError:
            return True
        return False

    def apply_pdf_bridge_response(
        self,
        file_path: Path,
        bridge_response: dict[str, Any],
        request: ImportRequest,
        *,
        source_bytes: bytes | None = None,
        in_outer_txn: bool = False,
        observations: MetricObservations = RECORD_NOW,
    ) -> BridgeApplyResult:
        """Apply a driving agent's bridge response: validate, reconcile, load.

        Terminal step of the Phase 2b bridge round-trip (Reqs 8, 9). The agent
        previewed a PDF (``pdf_preview`` raised the bridge payload), extracted
        rows per the recipe it authored, and returns ``{recipe, rows}`` here.

        Trust model — re-execute, don't trust returned rows. The agent's rows
        are the *expectation*; we re-extract the document and re-run the agent's
        recipe ourselves (``route_forced_recipe``) to get the *actual* rows,
        then:

        - **Reconciliation gate (Req 9) is the authority.** It runs on the
          re-executed rows. Any non-``transactions`` outcome (reconciliation
          failure, low confidence, missing balances, …) is an invalid proposal:
          nothing loads, ``outcome="invalid"``, ``reject_reason`` carries the
          routing reason, and the egress metric records ``invalid``.
        - **Persist the recipe, load the re-executed rows.** On pass, save the
          recipe to ``app.pdf_formats`` (first contact → ``save_new``; audited,
          Invariant 10) unless ``save_format=False`` or the layout is not
          saveable (``is_saveable_layout``), then load the re-executed
          rows to ``raw.tabular_transactions`` (``source_type='pdf'``) with a
          reversible ``app.import_log`` row (Req 17).
        - **Verify expectation vs actual.** If the agent's row count differs
          from the re-executed count, ``rows_diverged=True`` is surfaced (and
          logged) — the saved recipe does not reproduce the agent's own
          extraction. This does not block a load that reconciles; the gate
          already proved the re-executed rows correct.

        Args:
            file_path: Path to the PDF the agent previewed.
            bridge_response: The agent's ``{recipe, rows}`` reply. Validated by
                ``parse_bridge_response`` — a malformed shape or a recipe that
                fails the security bounds (Req 9b) raises ``BridgeResponseError``.
            request: Only ``save_format``, the account options, ``confirm`` and
                ``force`` apply; the recipe carries the rest. ``save_format=False``
                keeps the layout fingerprint out of ``app.pdf_formats``.
                ``confirm`` is a person's approval of an inferred sign inversion.
            source_bytes: Immutable PDF object captured by the preview.
            in_outer_txn: Join a caller-owned transaction for every write.
            observations: Where this import records its metrics.
        """
        _validate_account_metadata(request.account_metadata)
        account_id, _ = self._select_account(request.account, None)
        from moneybin.extractors.pdf.bridge import (
            BridgeResponseError,
            parse_bridge_response,
        )
        from moneybin.extractors.pdf.extractor import PDFExtractor
        from moneybin.extractors.pdf.routing import route_forced_recipe
        from moneybin.metrics.registry import (
            PDF_BRIDGE_EGRESS_TOTAL,
            PDF_IMPORT_TOTAL,
        )

        # 1. Validate the agent's response. Raises BridgeResponseError on a bad
        #    shape or a recipe that fails the security bounds (Req 9b) — the
        #    caller (CLI / MCP) maps it to a user-facing error. A parse failure
        #    is an "invalid" egress per the metric's documented semantics, so
        #    bump it here (it raises before the reconciliation gate's own bump).
        try:
            response = parse_bridge_response(bridge_response)
        except BridgeResponseError:
            observations.counter(
                PDF_BRIDGE_EGRESS_TOTAL,
                labels={"outcome": "invalid"},
                disposition="rollback",
            )
            raise
        expected_row_count = len(response.rows)

        # 2. Re-extract + re-execute the recipe ourselves. The agent's rows are
        #    the expectation; these re-executed rows are what we reconcile and
        #    load — so the persisted recipe is proven to reproduce them.
        canonical = file_path.resolve()
        try:
            immutable_source_bytes = (
                source_bytes if source_bytes is not None else canonical.read_bytes()
            )
            file_sha256 = source_sha256(canonical, immutable_source_bytes)
        except Exception:
            observations.counter(
                PDF_IMPORT_TOTAL,
                labels={"outcome": "failed", "rung": "bridge"},
                disposition="rollback",
            )
            raise
        if repeat := self._already_imported(
            canonical, "pdf", digest=file_sha256, force=request.force
        ):
            return BridgeApplyResult(
                outcome="already_imported",
                import_id=repeat.import_id,
                rows_loaded=0,
                format_name=None,
                expected_row_count=expected_row_count,
                actual_row_count=0,
                rows_diverged=False,
                import_result=repeat,
            )
        try:
            doc = PDFExtractor().extract(canonical, source_bytes=immutable_source_bytes)
            decision = route_forced_recipe(doc, response.recipe)
        except Exception:
            # Mirror _import_pdf: a failed extraction/route is a failed PDF
            # import. Bump the metric (rung="bridge") before propagating so the
            # bridge path doesn't silently diverge from the deterministic one.
            observations.counter(
                PDF_IMPORT_TOTAL,
                labels={"outcome": "failed", "rung": "bridge"},
                disposition="rollback",
            )
            self._log_unreadable_file(
                canonical, source_type="pdf", file_sha256=file_sha256
            )
            raise
        if not doc.text_lines and not doc.tables:  # no recipe can read a scan
            self._log_unreadable_file(
                canonical,
                source_type="pdf",
                file_sha256=file_sha256,
                outcome="unsupported",
            )
        actual_row_count = len(decision.rows)
        rows_diverged = expected_row_count != actual_row_count

        # 3. Reconciliation gate decides (Req 9). Anything other than a clean
        #    transactions route is an invalid proposal — nothing loads.
        if decision.outcome != "transactions":
            observations.counter(
                PDF_BRIDGE_EGRESS_TOTAL,
                labels={"outcome": "invalid"},
                disposition="rollback",
            )
            logger.info(
                f"PDF bridge apply rejected: reason={decision.reason_detail} "
                f"expected_rows={expected_row_count} "
                f"actual_rows={actual_row_count}"
            )
            return BridgeApplyResult(
                outcome="invalid",
                import_id=None,
                rows_loaded=0,
                format_name=None,
                expected_row_count=expected_row_count,
                actual_row_count=actual_row_count,
                rows_diverged=rows_diverged,
                reject_reason=decision.reason_detail,
                diagnosis=_pdf_diagnosis(doc, decision),
            )

        # The bridge response is agent-authored, not a human ratification. A
        # recipe that inverts every amount therefore follows the same gate as
        # deterministic PDFs before it can persist or load any rows.
        answered = _request_answers(request, decision)
        decision = self._gate_pdf_sign_convention(
            decision,
            doc=doc,
            sign=None,
            confirm=request.confirm,
            observations=observations,
        )
        if (
            request.confirm
            and decision.recipe is not None
            and decision.recipe.sign_convention == "negative_is_income"
            and not decision.card_markers
        ):
            # A marker-free bridge recipe has no deterministic replay evidence,
            # so this human approval is the durable replay bypass.
            decision = dataclasses.replace(
                decision,
                recipe=decision.recipe.model_copy(update={"sign_ratified": True}),
            )

        # 4. Load + persist via the shared transactions path (rung="bridge").
        #    begin_import only here: the invalid path above writes nothing, so
        #    it needs no import_log row. The two ValueError guards inside
        #    _import_pdf_transactions (decision.recipe / decision.fp is None)
        #    fire before its own finalize_import try/except, but neither can
        #    fire here: we already gated on outcome=="transactions" above, and
        #    route_forced_recipe attaches both recipe and fp on that outcome —
        #    so begin_import's row can't be stranded in "importing".
        resolved_alias = file_alias(canonical)

        # Account-identity gate, same position as the deterministic path's: after
        # routing settles, before begin_import. A bridge recipe is agent-authored,
        # so the account identity it implies is no more ratified than a
        # deterministic one — and an agent must never self-pick an identity.
        # One resolver for the identity and the gate: the key reuse inside
        # _pdf_source_account reads the same accepted links the gate does, and
        # the identity the user ratifies has to be the one that gets bound.
        pdf_resolver = AccountResolver(self._db, actor="system")
        identity = _pdf_source_account(
            decision,
            resolver=pdf_resolver,
            account_id_override=account_id,
            document_sha256=file_sha256,
        )
        metadata = _resolve_metadata_keys(
            [identity.source], request.account_metadata or {}
        )
        fp = decision.fp
        gated = self._gate_account_proposals(
            pdf_resolver,
            [identity.source],
            request.account_bindings,
            channel="pdf",
            fallback_keys=identity.fallback_keys,
            incoming_transactions={
                identity.source.source_account_key: incoming_pdf_transactions(decision)
            },
            observations=observations,
            printed_card=_printed_card(decision, doc),
            pdf_layout_key=layout_key(fp)
            if fp is not None and is_saveable_layout(doc, fp)
            else None,
        )
        gated = self._with_given_names(pdf_resolver, gated, metadata)

        result = ImportResult(file_path=str(canonical), file_type="pdf")
        import_id = self._import_log.begin_import(
            source_file=str(canonical),
            source_type="pdf",
            source_origin=resolved_alias,
            account_names=[resolved_alias],
            file_sha256=file_sha256,
        )
        result.import_id = import_id
        self._note_attempt(canonical, source_type="pdf", file_sha256=file_sha256)

        # Assign the return value (it mutates `result` in place and returns it)
        # so rows_loaded below doesn't silently depend on the mutation contract
        # — matches the _import_pdf call site.
        result = self._import_pdf_transactions(
            canonical=canonical,
            resolved_alias=resolved_alias,
            import_id=import_id,
            result=result,
            decision=decision,
            doc=doc,
            save_format=request.save_format,
            bound_source=gated[0],
            account_metadata=metadata.get(gated[0].source_account_key, {}),
            rung="bridge",
            answered=answered,
            in_outer_txn=in_outer_txn,
            observations=observations,
        )

        observations.counter(
            PDF_BRIDGE_EGRESS_TOTAL,
            labels={"outcome": "applied"},
        )
        if rows_diverged:
            logger.warning(
                f"PDF bridge apply divergence: agent returned "
                f"{expected_row_count} rows but the recipe reproduced "
                f"{actual_row_count} (import_id={import_id[:8]}...). Loaded the "
                f"re-executed rows; the saved recipe does not reproduce the "
                f"agent's claimed extraction."
            )

        # Report the name _import_pdf_transactions actually persisted (set only
        # on a confirmed save_new). None when save_format is off, when the layout
        # is unsaveable (is_saveable_layout), when save_new
        # skipped a pre-existing fingerprint (the replay-failure bridge case —
        # stale recipe untouched until #40's bump_version), or when the save
        # failed for any other reason — so the result never claims a save that
        # didn't land. Agents can't read the warning log; this is their signal.
        self._attempt_row = None
        return BridgeApplyResult(
            outcome="applied",
            import_id=import_id,
            rows_loaded=result.transactions,
            format_name=result.pdf_format_name,
            expected_row_count=expected_row_count,
            actual_row_count=actual_row_count,
            rows_diverged=rows_diverged,
            reject_reason=None,
            accounts_created=result.accounts_created,
            import_result=result,
        )

    def _gate_pdf_sign_convention(
        self,
        decision: "RouteDecision",
        *,
        doc: "PdfDocument",
        sign: str | None,
        confirm: bool,
        observations: MetricObservations = RECORD_NOW,
    ) -> "RouteDecision":
        """Ratify, override, or gate an auto-derived sign inversion.

        A `negative_is_income` recipe flips every amount. The convention is not
        recoverable from the numbers (a card and a checking statement have
        identical sign distributions and both reconcile), so the inference rests
        on the document's disclosures alone — and the decision is persisted and
        replays on every future statement of this format. It is therefore never
        applied silently on first contact.

        A REPLAY (`matched_format_name` set) was confirmed once already and loads
        without asking again — the confirm is once per format, not per statement.

        ``route_forced_recipe`` (the bridge apply) also reports
        ``matched_format_name is None``. Its recipe is agent-authored, not a
        human ratification, so it deliberately follows this first-contact gate.

        The gate deliberately does NOT route through ``resolve_or_confirm``: that
        seam lets an agent self-accept at ``high``, and a silently agent-accepted
        ledger inversion is the exact outcome this gate exists to prevent.

        Bumps ``PDF_SIGN_GATE_TOTAL`` at each of its three exits: ``overridden``
        (explicit ``sign=`` accepted), ``confirmed`` (``confirm=True`` ratified
        an auto-derived inversion), ``proposed`` (raised for confirmation).
        """
        from typing import get_args

        from moneybin.extractors.pdf.routing import amount_shape_matches_sign_convention
        from moneybin.metrics.registry import PDF_SIGN_GATE_TOTAL

        recipe = decision.recipe
        if recipe is None or decision.outcome != "transactions":
            return decision
        fp = decision.fp
        question_layout = (
            layout_key(fp) if fp is not None and is_saveable_layout(doc, fp) else None
        )
        printed = _printed_card(decision, doc)
        question_card = (printed.institution, printed.last_four) if printed else None

        if sign is not None:
            if sign not in get_args(SignConventionType):
                raise UserError(
                    f"Invalid sign convention: {sign!r}. "
                    f"Valid values: {list(get_args(SignConventionType))}.",
                    code=error_codes.IMPORT_INVALID_SIGN_CONVENTION,
                )
            # The loader reads convention-specific row keys: `amount` for the
            # single-column conventions, `debit`/`credit` for the split. An
            # override that names the shape this recipe did not extract would
            # sum absent keys and write every amount as 0 — silent, and worse
            # than the inversion the override was meant to correct.
            if not amount_shape_matches_sign_convention(recipe.fields, sign):
                # The guard only fires when the shapes DON'T match, so the
                # recipe's actual shape is the opposite of what `sign` reads —
                # a `split_debit_credit` override failing means the recipe
                # extracts a single amount column, not a debit/credit pair.
                actual_shape = (
                    "single amount column"
                    if sign == "split_debit_credit"
                    else "debit/credit pair"
                )
                raise UserError(
                    f"Sign convention {sign!r} does not fit this statement's "
                    f"columns — its recipe extracts a {actual_shape} the "
                    f"convention does not read.",
                    code=error_codes.IMPORT_INVALID_SIGN_CONVENTION,
                )
            observations.counter(
                PDF_SIGN_GATE_TOTAL,
                labels={"outcome": "overridden"},
            )
            # Ratify only a DISAGREEING override. sign_ratified marks the
            # convention as a human assertion the replay guard must defer to on
            # every future statement of this format
            # (auto_derive.recipe_polarity_fits) — and deferring means the guard
            # no longer refuses a fingerprint-identical statement of the OTHER
            # kind. Only a `sign=` that contradicts the convention in force needs
            # that bypass: without it the corrected recipe is disowned on the same
            # card markers that caused the false positive, derivation re-runs, and
            # the gate raises again next month, and every month after.
            #
            # A `sign=` that AGREES buys nothing — the convention it names is
            # already the one in force, so it replays on its own — and granting it
            # the bypass would strip the guard for free, in the direction that
            # costs (see the `confirm` branch below, which declines for the same
            # reason). `or recipe.sign_ratified` preserves an EARLIER human
            # ratification: an agreeing `--sign` re-typed out of habit must not
            # revoke it.
            ratified = recipe.sign_ratified or sign != recipe.sign_convention
            metadata = decision.metadata
            if sign != recipe.sign_convention:
                metadata = metadata_under_sign(
                    decision, doc, cast("SignConvention", sign)
                )
            return dataclasses.replace(
                decision,
                metadata=metadata,
                recipe=recipe.model_copy(
                    update={"sign_convention": sign, "sign_ratified": ratified}
                ),
            )

        if decision.rederived_from_sign is not None:
            # A self-heal that changed polarity. Checked BEFORE the short-circuit
            # below for two reasons, both load-bearing: that check exempts
            # replays (this IS one — matched_format_name is set), and it only
            # proposes for negative_is_income, so an income → expense repair
            # would pass through it silently and un-invert a convention a human
            # ratified. The confirm here is per-change, not per-format: the
            # earlier ratification was about the OLD convention.
            if confirm:
                observations.counter(
                    PDF_SIGN_GATE_TOTAL,
                    labels={"outcome": "confirmed"},
                )
                return decision
            observations.counter(
                PDF_SIGN_GATE_TOTAL,
                labels={"outcome": "proposed"},
                disposition="rollback",
            )
            positive_rows, negative_rows = sign_row_counts(decision.rows)
            raise ImportConfirmationRequiredError(
                ConfirmationRequired(
                    channel="pdf",
                    confidence=_CARD_SIGN_CONFIDENCE,
                    proposed=SignConventionProposal(
                        sign_convention=recipe.sign_convention,
                        evidence=decision.card_markers,
                        sample_rows=sign_sample_rows(decision.rows),
                        positive_row_count=positive_rows,
                        negative_row_count=negative_rows,
                        # Without this every surface renders the first-contact
                        # card framing, which is backwards for an
                        # income → expense repair: it would describe --confirm
                        # as ratifying a card convention while --confirm
                        # actually accepts the as-printed one, and offer no
                        # command that keeps the convention already in force.
                        prior_sign_convention=decision.rederived_from_sign,
                        layout_key=question_layout,
                        card=question_card,
                    ),
                    reason="sign_convention",
                    error_message=(
                        f"The saved layout for this statement stopped reading it "
                        f"correctly and was re-derived. The re-derived version "
                        f"records amounts as {recipe.sign_convention!r}, not "
                        f"{decision.rederived_from_sign!r} — every amount's sign "
                        f"flips relative to how this format imported before. A "
                        f"person must confirm or override the change before "
                        f"anything is imported."
                    ),
                )
            )

        if not _asks_sign_question(decision):
            return decision

        if confirm:
            observations.counter(
                PDF_SIGN_GATE_TOTAL,
                labels={"outcome": "confirmed"},
            )
            # Deliberately NOT sign_ratified. `confirm` ratifies "this IS a card",
            # and the resulting negative_is_income recipe already replays cleanly —
            # the marker check re-confirms it on every real card statement. Setting
            # the flag here would buy nothing and would disarm the guard in the
            # direction that actually costs: a checking statement sharing this
            # format's fingerprint would import every paycheck as an expense.
            return decision

        observations.counter(
            PDF_SIGN_GATE_TOTAL,
            labels={"outcome": "proposed"},
            disposition="rollback",
        )
        positive_rows, negative_rows = sign_row_counts(decision.rows)
        raise ImportConfirmationRequiredError(
            ConfirmationRequired(
                channel="pdf",
                confidence=_CARD_SIGN_CONFIDENCE,
                proposed=SignConventionProposal(
                    sign_convention="negative_is_income",
                    evidence=decision.card_markers,
                    sample_rows=sign_sample_rows(decision.rows),
                    positive_row_count=positive_rows,
                    negative_row_count=negative_rows,
                    layout_key=question_layout,
                    card=question_card,
                ),
                reason="sign_convention",
                # A deterministic PDF has no bridge recipe to re-run, so the CLI
                # confirms it natively (--confirm / --sign). No literal path here —
                # the path isn't in scope at the gate; each surface fills in the
                # concrete command from the file it holds.
                error_message=(
                    "This looks like a credit-card statement "
                    f"(matched: {', '.join(decision.card_markers)}). Charges will be "
                    "recorded as expenses and payments as credits — every amount's "
                    "sign is inverted. A person must confirm or override this "
                    "inversion before anything is imported."
                ),
            )
        )

    def _gate_tabular_sign_convention(
        self,
        *,
        detected_sign: SignConventionType,
        sign: str | None,
        human_sign_confirmation: bool,
        is_first_contact: bool,
        evidence: str,
        observations: MetricObservations = RECORD_NOW,
    ) -> None:
        """Require a human to ratify an inferred tabular ledger inversion."""
        from moneybin.metrics.registry import TABULAR_SIGN_GATE_TOTAL

        if detected_sign != "negative_is_income" or not is_first_contact:
            return
        if sign is not None:
            observations.counter(
                TABULAR_SIGN_GATE_TOTAL,
                labels={"outcome": "overridden"},
            )
            return
        if human_sign_confirmation:
            observations.counter(
                TABULAR_SIGN_GATE_TOTAL,
                labels={"outcome": "confirmed"},
            )
            return

        observations.counter(
            TABULAR_SIGN_GATE_TOTAL,
            labels={"outcome": "proposed"},
            disposition="rollback",
        )
        raise ImportConfirmationRequiredError(
            ConfirmationRequired(
                channel="tabular",
                confidence=_CARD_SIGN_CONFIDENCE,
                proposed=SignConventionProposal(
                    sign_convention="negative_is_income",
                    evidence=(evidence,),
                    sample_rows=[],
                ),
                reason="sign_convention",
                error_message=(
                    "This tabular format would invert every amount: negative values "
                    "become income and positive values become expenses. A person "
                    "must confirm or override this inversion before anything is "
                    "imported."
                ),
            )
        )

    def _persist_replayed_sign_override(
        self,
        decision: "RouteDecision",
        *,
        import_id: str,
        in_outer_txn: bool = False,
    ) -> None:
        """Re-persist a saved format's recipe after an explicit `sign=` on a REPLAY.

        The recipe is otherwise written only on first contact, so a `sign=` on a
        later statement of a saved format would correct that one import and revert
        the next month — and since there is no edit/delete path for saved PDF
        formats, a wrong first-contact ratification would be permanent. The
        override IS the revocation path; this is what makes it one.

        Bumping the version (rather than overwriting) keeps the correction audited
        and undo-reversible, and preserves the prior recipe in
        ``audit_log.before_value``. Best-effort like every other bookkeeping write
        in this block — the read that decides whether to bump included: the rows
        already landed with the corrected convention, and no failure here may roll
        them back or abort the import before ``finalize_import``.

        Callers gate on ``save_format``: this rewrites a saved recipe, which is
        precisely what ``--no-save-format`` asks the import not to do.
        """
        name = decision.matched_format_name
        recipe = decision.recipe
        fp = decision.fp
        # A replay carries all three by construction — the format was matched BY
        # the fingerprint. The guard satisfies the type checker; it is not a branch.
        if name is None or recipe is None or fp is None:  # pragma: no cover
            return
        new_recipe = recipe.model_dump()
        try:
            saved = self._pdf_formats.get_by_fingerprint(fp)
            if saved is not None and saved.extraction_recipe == new_recipe:
                # The saved recipe already says what the user just asserted (a
                # `--sign` re-typed out of habit). Bumping would spend a version
                # and an audit row on a no-op whose before_value equals its
                # after_value.
                return
            self._pdf_formats.bump_version(
                name=name,
                new_recipe=new_recipe,
                reason="explicit sign override supplied on a replay of this format",
                # Not "system": the convention is a human assertion, not a
                # detection. The service can't see which surface it arrived on.
                actor="import",
                in_outer_txn=in_outer_txn,
            )
            logger.info(
                f"PDF format {name!r} recipe re-persisted with the user's sign "
                f"override (import_id={import_id[:8]}...)"
            )
        except Exception as e:  # format bump is bookkeeping; data is committed
            if in_outer_txn:
                raise
            logger.warning(
                f"PDF bump_version failed for format {name!r} (import_id="
                f"{import_id[:8]}...) — the sign override applied to this import "
                f"but will not replay onto the next statement"
                f": {type(e).__name__} at {exception_origin(e.__cause__ or e)}",
            )

    def _persist_self_healed_recipe(
        self,
        decision: "RouteDecision",
        *,
        import_id: str,
        in_outer_txn: bool = False,
    ) -> None:
        """Write back a recipe that routing re-derived after finding it stale.

        Without this the repair is per-import: the rows land, but
        ``app.pdf_formats`` still holds the recipe that couldn't read them, so the
        next statement of this layout fails reconciliation all over again. The
        point of self-healing is that the format stops being broken.

        Bumped rather than overwritten, like every other recipe write here — the
        prior recipe stays in ``audit_log.before_value`` so an operator can see
        what changed and undo it. Best-effort: the rows are already committed and
        no bookkeeping failure may roll them back.

        Callers gate on ``save_format``: this rewrites a saved recipe, which is
        exactly what ``--no-save-format`` asks the import not to do.
        """
        name = decision.matched_format_name
        recipe = decision.recipe
        # The reason comes from the decision because only routing knows which
        # trigger fired; a hardcoded one told every operator reading the audit
        # log that reconciliation failed, including for repairs where it didn't.
        reason = decision.rederived_reason
        # A re-derived decision carries all three by construction (see
        # _attempt_self_heal). The guard satisfies the type checker.
        if name is None or recipe is None or reason is None:  # pragma: no cover
            return
        try:
            self._pdf_formats.bump_version(
                name=name,
                new_recipe=recipe.model_dump(),
                reason=reason,
                # "system": a detection repaired its own earlier detection. No
                # human asserted anything here.
                actor="system",
                in_outer_txn=in_outer_txn,
            )
            logger.info(
                f"PDF format {name!r} recipe repaired by re-derivation "
                f"(import_id={import_id[:8]}...)"
            )
        except Exception as e:  # format bump is bookkeeping; data is committed
            if in_outer_txn:
                raise
            logger.warning(
                f"PDF bump_version failed for re-derived format {name!r} "
                f"(import_id={import_id[:8]}...) — this import landed but the "
                f"saved recipe is still stale and will fail again"
                f": {type(e).__name__} at {exception_origin(e.__cause__ or e)}",
            )

    def _log_unreadable_file(
        self,
        source: Path,
        *,
        source_type: Literal[
            "csv", "tsv", "excel", "parquet", "feather", "pipe", "ofx", "pdf"
        ],
        file_sha256: str,
        outcome: ImportOutcome = "needs_help",
    ) -> None:
        """Record one finished ``failed`` import attempt; no document content.

        Best-effort: callers are raising the import's own error.
        """
        # A caller's rollback discards this row; arm `log_rolled_back_failure` to redo it.
        self._note_attempt(
            source, source_type=source_type, file_sha256=file_sha256, outcome=outcome
        )
        try:
            alias = file_alias(source)
            import_id = self._import_log.begin_import(
                source_file=str(source),
                source_type=source_type,
                source_origin=alias,
                account_names=[alias],
                file_sha256=file_sha256,
            )
            self._import_log.finalize_import(
                import_id,
                status="failed",
                rows_total=0,
                rows_imported=0,
                outcome=outcome,
            )
        except Exception as e:  # must not replace the error being raised
            logger.warning(f"Failed import not logged: {type(e).__name__}")

    def _log_failed_tabular_read(
        self,
        file_path: Path,
        source_bytes: bytes | None,
        *,
        caller_options: bool,
        no_row_limit: bool,
        no_size_limit: bool,
    ) -> bool:
        """Log a failed CSV or Excel read, and return True, if the file is at fault."""
        from moneybin.extractors.tabular.format_detector import (
            file_type_from_extension,
        )

        try:
            digest = source_sha256(file_path, source_bytes)
        except OSError:  # the bytes were never read
            return False
        if caller_options and _reads_by_detection_alone(
            file_path,
            source_bytes,
            no_row_limit=no_row_limit,
            no_size_limit=no_size_limit,
        ):
            return False
        self._log_unreadable_file(
            file_path,
            source_type=file_type_from_extension(file_path),  # type: ignore[arg-type]  # extension map values are log source types
            file_sha256=digest,
        )
        return True

    def _note_attempt(
        self,
        source: Path,
        *,
        source_type: Literal[
            "csv", "tsv", "excel", "parquet", "feather", "pipe", "ofx", "pdf"
        ],
        file_sha256: str,
        outcome: ImportOutcome = "needs_help",
    ) -> None:
        """Remember the ``failed`` row this attempt owes until the import returns."""
        self._attempt_row = partial(
            self._log_unreadable_file,
            source,
            source_type=source_type,
            file_sha256=file_sha256,
            outcome=outcome,
        )

    def log_rolled_back_failure(self) -> None:
        """Write the ``failed`` row a caller's rollback discarded, if there is one.

        A caller that passes ``in_outer_txn=True`` calls this after rolling back.
        An import that returned owes none, whatever the caller did next.
        """
        write, self._attempt_row = self._attempt_row, None
        if write is not None:
            write()

    def _log_unreadable_pdf(
        self,
        canonical: Path,
        reason: str,
        *,
        file_sha256: str,
        observations: MetricObservations,
    ) -> None:
        """Record a statement whose text could not be read into rows."""
        from moneybin.metrics.registry import PDF_IMPORT_TOTAL

        # A text layer exists but no table could be read: help can still resolve it.
        self._log_unreadable_file(canonical, source_type="pdf", file_sha256=file_sha256)
        observations.counter(
            PDF_IMPORT_TOTAL,
            labels={"outcome": "needs_extraction", "rung": "deterministic"},
            disposition="rollback",
        )
        logger.info(f"PDF statement not read: reason={reason}")

    def _fail_pdf_import(
        self,
        import_id: str,
        *,
        outcome: ImportOutcome,
        rung: Literal["deterministic", "bridge"],
        observations: MetricObservations,
    ) -> None:
        """Log and count a PDF import as failed; the caller re-raises its error."""
        from moneybin.metrics.registry import PDF_IMPORT_TOTAL

        try:
            self._import_log.finalize_import(
                import_id,
                status="failed",
                rows_total=0,
                rows_imported=0,
                outcome=outcome,
            )
        except Exception as e:  # never masks the error the caller is raising
            logger.warning(
                f"PDF finalize_import(failed) raised for import_id={import_id[:8]}...: "
                f"{type(e).__name__} at {exception_origin(e.__cause__ or e)}"
            )
        observations.counter(
            PDF_IMPORT_TOTAL,
            labels={"outcome": "failed", "rung": rung},
            disposition="rollback",
        )

    def _import_pdf(
        self,
        file_path: Path,
        request: ImportRequest,
        *,
        source_bytes: bytes | None = None,
        account_id: str | None = None,
        actor_kind: "ActorKind" = "human",
        unattended: bool = False,
        include_unmaterialized_account_candidates: bool = False,
        confirmed_card: ConfirmedCard | None = None,
        in_outer_txn: bool = False,
        observations: MetricObservations = RECORD_NOW,
        disclosure_consent: DisclosureConsent | None = None,
    ) -> ImportResult:
        """Import a native-text PDF via the Phase 2a routing state machine.

        High-confidence PDFs with reconciling rows land in raw.tabular_transactions
        and save their auto-derived recipe to app.pdf_formats (first contact) or
        reuse the saved recipe (replay). These rows feed SQLMesh's
        stg_tabular__transactions model; refresh runs when import_file or
        import_files detect file_type="pdf".

        A statement MoneyBin cannot read never lands anywhere: the attempt is
        logged ``failed`` with zero rows and raises. With a driving agent present
        (``actor_kind="agent"``) and a bridge-eligible layout it raises the bridge
        escalation (Phase 2b, Option B) — content-free without
        ``disclosure_consent``, a redacted bridge payload with it — and the agent
        ratifies via ``import_confirm``. Everyone else gets
        ``PDFNeedsExtractionError``, and a consent is ignored. An ``unattended``
        inbox drain never discloses. Only a document that is not a statement
        lands in raw.pdf_seeds (smart-import-recovery.md Requirement 2).

        Args:
            file_path: Path to the PDF file.
            request: What the caller asked for. ``save_format=False`` suppresses
                every write to ``app.pdf_formats`` — the recipe save on first
                contact AND the re-persist a ``sign`` triggers on a replay — so a
                one-off or sensitive statement leaves no layout fingerprint.
                ``sign`` is the recovery from a false-positive card detection
                (see ``_gate_pdf_sign_convention``); ``confirm`` ratifies an
                auto-derived credit-card inversion, which otherwise raises
                ``ImportConfirmationRequiredError`` and loads nothing.
            source_bytes: Immutable PDF object to extract instead of reopening path.
            account_id: Optional override for the account_id the rows are
                attached to. Required when reconciliation passes via balances
                alone (no account anchor captured) but the user still wants
                the rows attached to an existing ``dim_accounts`` row. Without
                this or an account-binding answer, the import stops for account
                confirmation; a confirmed new account uses the document alias
                only as its display-name fallback. Mirrors the tabular path's
                ``account_id`` semantics.
            include_unmaterialized_account_candidates: Include PDF accounts loaded
                earlier in the current batch before the final core refresh.
            confirmed_card: The card a person just confirmed, and its account. A
                file printing that card goes to that account when no other
                account could be meant, and the result's ``bound_account`` says
                so; any other file is asked about as usual.
            actor_kind: 'agent' when a driving agent that can fulfill a bridge
                extraction is present (MCP, agent-driven CLI) — enables bridge
                escalation. 'human'/default raises ``PDFNeedsExtractionError``.
            unattended: Nobody is present to act on the result; never builds a
                bridge request, whatever ``actor_kind`` says.
            in_outer_txn: Join a caller-owned transaction for every write.
            observations: Where this import records its metrics.
            disclosure_consent: An adapter-verified consent; agent actors only.
        """
        from moneybin.extractors.pdf.extractor import PDFExtractor
        from moneybin.extractors.pdf.routing import route_pdf_import
        from moneybin.extractors.pdf.seed_store import write_pdf_seed
        from moneybin.metrics.registry import PDF_IMPORT_TOTAL, PDF_SEED_ROWS_TOTAL
        from moneybin.tables import PDF_SEEDS

        _validate_account_metadata(request.account_metadata)
        canonical = file_path.resolve()
        result = ImportResult(file_path=str(canonical), file_type="pdf")
        resolved_alias = file_alias(canonical)

        # Extract + route BEFORE opening an import_log row, so none is left
        # dangling. begin_import below marks the commitment to a write; a file
        # that cannot be read logs its own finished `failed` row.
        try:
            immutable_source_bytes = (
                source_bytes if source_bytes is not None else canonical.read_bytes()
            )
            file_sha256 = source_sha256(canonical, immutable_source_bytes)
        except Exception:
            observations.counter(
                PDF_IMPORT_TOTAL,
                labels={"outcome": "failed", "rung": "deterministic"},
                disposition="rollback",
            )
            raise
        # Outside both try blocks: an unfinished earlier import is not a failed
        # read of the file.
        if repeat := self._already_imported(
            canonical, "pdf", digest=file_sha256, force=request.force
        ):
            return repeat
        try:
            doc = PDFExtractor().extract(canonical, source_bytes=immutable_source_bytes)
        except Exception as exc:
            observations.counter(
                PDF_IMPORT_TOTAL,
                labels={"outcome": "failed", "rung": "deterministic"},
                disposition="rollback",
            )
            self._log_unreadable_file(
                canonical, source_type="pdf", file_sha256=file_sha256
            )
            error = _unreadable_pdf_error(exc)
            if error is exc:
                raise
            raise error from exc
        # Routing also reads saved layouts, and a database error is not a failed file.
        try:
            decision = route_pdf_import(doc, self._db)
        except Exception as exc:
            observations.counter(
                PDF_IMPORT_TOTAL,
                labels={"outcome": "failed", "rung": "deterministic"},
                disposition="rollback",
            )
            if isinstance(exc, _DATABASE_ERRORS):
                raise
            self._log_unreadable_file(
                canonical, source_type="pdf", file_sha256=file_sha256
            )
            unfinished = _unfinished_pdf_error(exc)
            if unfinished is exc:
                raise
            raise unfinished from exc

        # Scanned / image-only PDF: no selectable text layer. Nothing for the
        # deterministic rung to structure, nothing to seed, and the text bridge
        # carries document text, not page images — so even a driving agent can't
        # read it (vision backends are out of scope, Req 5). Surface an explicit,
        # actionable unsupported outcome — for agent and human callers alike,
        # hence before the bridge-escalation gate below — instead of a generic
        # no-tables failure or a silent empty seed.
        if not doc.text_lines and not doc.tables:
            observations.counter(
                PDF_IMPORT_TOTAL,
                labels={"outcome": "unsupported", "rung": "deterministic"},
                disposition="rollback",
            )
            self._log_unreadable_file(
                canonical,
                source_type="pdf",
                file_sha256=file_sha256,
                outcome="unsupported",
            )
            raise _no_text_layer_error()

        if _is_unreadable_statement(doc, decision):
            self._log_unreadable_pdf(
                canonical,
                decision.reason_detail,
                file_sha256=file_sha256,
                observations=observations,
            )
            # Bridge escalation (Option B): only for an agent someone is driving,
            # so no unattended call can build a bridge request.
            if (
                actor_kind == "agent"
                and not unattended
                and decision.reason in BRIDGE_ELIGIBLE_REASONS
            ):
                self._raise_pdf_bridge_escalation(
                    canonical,
                    doc,
                    decision,
                    file_sha256=file_sha256,
                    disclosure_consent=disclosure_consent,
                    observations=observations,
                )
            unread = PDFNeedsExtractionError(decision.reason, decision.unplaced_summary)
            attach_diagnosis(unread, _pdf_diagnosis(doc, decision))
            raise unread

        # Sign gate: an auto-derived inversion needs ratification, an explicit
        # `sign=` overrules the detector. Sits OUTSIDE the extract/route
        # try/except above — a confirmation is not a failed import, and counting
        # it as one (PDF_IMPORT_TOTAL{outcome="failed"}) would misreport the
        # gate's whole purpose. Raises before begin_import: nothing loads, and no
        # import_log row is stranded in "importing".
        answered = _request_answers(request, decision)
        decision = self._gate_pdf_sign_convention(
            decision,
            doc=doc,
            sign=request.sign,
            confirm=request.confirm,
            observations=observations,
        )

        # A saved `sign=` override just replayed: the polarity guard stood down for
        # this document (auto_derive.recipe_polarity_fits short-circuits on
        # sign_ratified), so the load runs on a human decision the detector may
        # still disagree with. Surface it — an override that acts invisibly on
        # every future statement is the magic this codebase refuses.
        #
        # Two conditions, both load-bearing. A REPLAY (matched_format_name set):
        # on first contact the user typed `sign=` in this very invocation. And no
        # `sign=` in THIS call: the gate sets sign_ratified in the same call it
        # accepts an override, so without this the user who just typed `--sign` on
        # a saved format would be told the convention came from a *saved* override
        # they are in fact supplying right now.
        if (
            request.sign is None
            and decision.recipe is not None
            and decision.recipe.sign_ratified
            and decision.matched_format_name is not None
        ):
            result.sign_override_replayed = True

        # Account-identity gate, in the position the sign gate above established:
        # after routing settles, before begin_import. Only the transactions path
        # resolves an account identity — a seeded document writes no link, so
        # there is nothing to ratify. Exact bytes use a document digest; a
        # proven-complete routing-scoped identifier can carry identity
        # across statements. A new partial-only statement remains reviewable
        # rather than silently adopting.
        # Carries the gated identity across `begin_import` to the dispatch
        # below. Declared here because the gate and the load sit in two separate
        # `outcome == "transactions"` blocks with the import-log write between
        # them — the compiler cannot see that the second implies the first, which
        # is exactly the coupling that let the load re-derive its own copy.
        pdf_bound: SourceAccount | None = None
        pdf_metadata: dict[str, str] = {}
        if decision.outcome == "transactions":
            pdf_resolver = AccountResolver(
                self._db,
                actor="system",
                include_unmaterialized_candidates=(
                    include_unmaterialized_account_candidates
                ),
            )
            identity = _pdf_source_account(
                decision,
                resolver=pdf_resolver,
                account_id_override=account_id,
                document_sha256=file_sha256,
            )
            metadata = _resolve_metadata_keys(
                [identity.source], request.account_metadata or {}
            )
            bindings = request.account_bindings
            if confirmed_card is not None and not bindings:
                account_name = fetch_account_name(self._db, confirmed_card.account_id)
                bindings = _confirmed_card_binding(
                    decision,
                    doc,
                    identity,
                    resolver=pdf_resolver,
                    confirmed=confirmed_card,
                    account_name=account_name,
                )
                if bindings is not None:
                    result.bound_account = BoundAccount(
                        account_id=confirmed_card.account_id,
                        account_name=account_name,
                    )
            fp = decision.fp
            gated = self._gate_account_proposals(
                pdf_resolver,
                [identity.source],
                bindings,
                channel="pdf",
                fallback_keys=identity.fallback_keys,
                incoming_transactions={
                    identity.source.source_account_key: incoming_pdf_transactions(
                        decision
                    )
                },
                observations=observations,
                printed_card=_printed_card(decision, doc),
                pdf_layout_key=layout_key(fp)
                if fp is not None and is_saveable_layout(doc, fp)
                else None,
            )
            pdf_bound = self._with_given_names(pdf_resolver, gated, metadata)[0]
            pdf_metadata = metadata.get(pdf_bound.source_account_key, {})

        # Committing to a write — open the import_log row now.
        import_id = self._import_log.begin_import(
            source_file=str(canonical),
            source_type="pdf",
            source_origin=resolved_alias,
            account_names=[resolved_alias],
            file_sha256=file_sha256,
        )
        result.import_id = import_id
        self._note_attempt(canonical, source_type="pdf", file_sha256=file_sha256)

        # ------------------------------------------------------------------
        # Dispatch on routing decision
        # ------------------------------------------------------------------

        if decision.outcome == "transactions":
            if pdf_bound is None:  # pragma: no cover — set under this same test
                raise ValueError(
                    "PDF routing reached the transactions load without an "
                    "account-identity gate."
                )
            return self._import_pdf_transactions(
                canonical=canonical,
                resolved_alias=resolved_alias,
                import_id=import_id,
                result=result,
                decision=decision,
                doc=doc,
                save_format=request.save_format,
                bound_source=pdf_bound,
                account_metadata=pdf_metadata,
                sign_override=request.sign,
                answered=answered,
                in_outer_txn=in_outer_txn,
                observations=observations,
            )

        # Seed path: not a statement, so its tables are stored as they are ———
        extracted = 0
        inserted = 0
        try:
            extracted, inserted = write_pdf_seed(
                self._db, doc, alias=resolved_alias, import_id=import_id
            )
            if extracted == 0:
                # A scanned / no-text-layer PDF is caught earlier with a clearer
                # unsupported error; reaching here means the document HAS a text
                # layer but no table structure the seed extractor could parse.
                raise PDFNoTablesError()
        except Exception as seed_exc:
            try:
                self._db.execute(
                    f"DELETE FROM {PDF_SEEDS.full_name} WHERE import_id = ?",
                    [import_id],
                )
            except Exception as e:  # cleanup is best-effort
                logger.warning(
                    f"PDF cleanup DELETE failed for import_id={import_id[:8]}...: "
                    f"{type(e).__name__} at {exception_origin(e.__cause__ or e)}"
                )
            # Not a statement and nothing tabular to keep: no help can read it.
            seed_outcome: ImportOutcome = (
                "unsupported"
                if isinstance(seed_exc, PDFNoTablesError)
                else "needs_help"
            )
            self._note_attempt(
                canonical,
                source_type="pdf",
                file_sha256=file_sha256,
                outcome=seed_outcome,
            )
            self._fail_pdf_import(
                import_id,
                outcome=seed_outcome,
                rung="deterministic",
                observations=observations,
            )
            raise

        self._import_log.finalize_import(
            import_id,
            status="complete",
            rows_total=extracted,
            rows_imported=inserted,
            outcome="kept_as_tables",
        )
        result.outcome = "kept_as_tables"
        result.row_kind = "table_rows"
        result.row_count = inserted
        observations.counter(
            PDF_IMPORT_TOTAL,
            labels={"outcome": "seed", "rung": "deterministic"},
        )
        observations.counter(
            PDF_SEED_ROWS_TOTAL,
            labels={"alias": resolved_alias},
            amount=inserted,
        )
        result.details = {
            "seed_rows": inserted,
            "seed_rows_extracted": extracted,
            "route_reason": decision.reason,
        }
        result.transactions = 0
        logger.info(
            f"PDF import complete (seed): alias={resolved_alias} "
            f"reason={decision.reason} "
            f"import_id={import_id[:8]}... extracted={extracted} inserted={inserted}"
        )
        return result

    def _import_pdf_transactions(
        self,
        *,
        canonical: Path,
        resolved_alias: str,
        import_id: str,
        result: ImportResult,
        decision: "RouteDecision",
        doc: "PdfDocument",
        save_format: bool = True,
        bound_source: SourceAccount,
        account_metadata: dict[str, str],
        rung: Literal["deterministic", "bridge"] = "deterministic",
        sign_override: str | None = None,
        answered: bool = False,
        in_outer_txn: bool = False,
        observations: MetricObservations = RECORD_NOW,
    ) -> ImportResult:
        """Write PDF transaction rows to raw.tabular_transactions.

        Called by _import_pdf when the routing decision is 'transactions'
        (rung="deterministic") and by apply_pdf_bridge_response after a
        bridge-authored recipe reconciles (rung="bridge"). ``rung`` only
        labels the PDF_IMPORT_TOTAL metric — the load path is identical.
        Saves a new format recipe on first contact (decision.matched_format_name is None),
        unless ``save_format`` is False — mirrors the tabular ``--no-save-format``
        semantics so a user/agent importing a one-off or sensitive statement can
        avoid persisting the layout fingerprint.

        ``bound_source`` is the account ``_gate_account_proposals`` returned,
        already carrying the caller's binding answer. It is a parameter rather
        than a derivation because this function used to re-derive it — same
        inputs, same helpers, a second copy — and OFX and tabular already thread
        the gate's return value instead. Two derivations that must agree are
        correct only by call-site convention; the one a reviewer worried about
        is the one where an edit reaches a single copy and rows bind to an
        account the gate never surfaced. There is now nothing to disagree with.

        ``sign_override`` is the caller's explicit ``sign=`` (already applied to
        ``decision.recipe`` by the gate). On a REPLAY it re-persists the corrected
        recipe — see ``_persist_replayed_sign_override`` — and ``save_format``
        gates that write too, not just the first-contact save.

        ``answered`` is whether the request answered something this statement
        asked (``_request_answers``). Without it the result carries no
        ``confirmed_card``, so nobody's silence covers another file.
        """
        import polars as pl

        from moneybin.metrics.registry import PDF_BALANCES_TOTAL, PDF_IMPORT_TOTAL
        from moneybin.tables import (
            ACCOUNT_LINKS,
            PDF_BALANCES,
            TABULAR_ACCOUNTS,
            TABULAR_TRANSACTIONS,
        )

        if decision.recipe is None:
            # Should never happen: route_pdf_import only emits outcome="transactions"
            # when a recipe was successfully derived or loaded.
            raise ValueError(
                "PDF routing returned outcome='transactions' but recipe is None"
            )

        # The identity the confirm gate produced, threaded in rather than
        # re-derived, so the ratified account and the bound one are one object.
        source_account = bound_source
        account_id = source_account.source_account_key
        # Stable document origin and fingerprint, both used further down for the
        # raw account row and the format-recipe save. Read the origin from the
        # gated identity rather than recomputing it, so there is one source of truth.
        identity_origin = source_account.source_origin
        fp = decision.fp
        if fp is None:  # pragma: no cover — _pdf_source_account already raised
            raise ValueError(
                "PDF routing returned outcome='transactions' but fp is None"
            )
        # That key is a source-NATIVE key (DP-1), exactly like the tabular
        # path's — never a canonical account id. Registering it with
        # AccountResolver is what writes the native->canonical mapping staging
        # joins on. Skipping that step let the raw key flow into dim_accounts as
        # an account in its own right, so the same card arriving from a second
        # source had nothing to be proposed against and both halves loaded.
        # Guarded like the OFX resolver loop: this runs after begin_import() but
        # outside the ingestion try below, so an unhandled raise here (e.g.
        # _write_native_mapping's conflict guard) would strand import_log at
        # status="importing" forever and never emit the failure metric.
        try:
            resolved_account = AccountResolver(
                self._db,
                actor="system",
                observations=observations,
            ).resolve(source_account, in_outer_txn=in_outer_txn)
            self._capture_new_account_metadata(
                resolved_account, account_metadata, in_outer_txn=in_outer_txn
            )
        except Exception:
            self._fail_pdf_import(
                import_id,
                outcome="needs_help",
                rung=rung,
                observations=observations,
            )
            raise
        # Every other resolve() call site records this; the spec's observability
        # section requires it for each AccountResolver outcome.
        observations.counter(
            ACCOUNT_LINK_OUTCOMES_TOTAL,
            labels={"result": resolved_account.outcome},
        )
        stated_currency = decision.metadata.currency_code
        home_currency = ProfileSettingsRepo(self._db).get_home_currency()
        if minted := created_account(
            resolved_account,
            account_metadata.get("currency_code"),
            stated_currency,
            home_currency,
        ):
            result.accounts_created = (minted,)
        if answered and (card := _printed_card(decision, doc)):
            result.confirmed_card = ConfirmedCard(card, resolved_account.account_id)

        # A transaction id folds the account id of its day. A merge moves the
        # links and leaves a reversed one behind, naming the id older rows used.
        former_account_ids = {
            str(row[0])
            for row in self._db.execute(
                f"""
                WITH former AS (
                    SELECT DISTINCT historical.account_id
                    FROM {ACCOUNT_LINKS.full_name} AS current
                    JOIN {ACCOUNT_LINKS.full_name} AS historical
                      USING (ref_kind, source_type, source_origin, ref_value)
                    WHERE current.status = 'accepted'
                      AND current.ref_kind = 'source_native'
                      AND current.source_type = 'pdf'
                      AND current.account_id = $account
                )
                SELECT account_id FROM former
                UNION
                -- Left by a one-time repair, since removed, that replaced ids.
                SELECT links.ref_value
                FROM {ACCOUNT_LINKS.full_name} AS links
                JOIN {AUDIT_LOG.full_name} AS audit
                  ON audit.target_id = links.link_id
                WHERE audit.action = 'account_link.alias'
                  AND links.source_type = 'pdf'
                  AND links.account_id IN (SELECT account_id FROM former)
                """,  # TableRef constants, value parameterized
                {"account": resolved_account.account_id},
            ).fetchall()
        } | {resolved_account.account_id}

        sign_conv: str = decision.recipe.sign_convention

        # Per-content-key dedup counter: when two rows in the same statement
        # share (date, amt, desc, canonical account) the first uses the bare content
        # hash; each subsequent collision appends an occurrence index. Position
        # within the statement (`row_number`) is intentionally NOT in the hash
        # so a recipe change that shifts row order (or rejects one extra
        # boundary line) doesn't renumber every following transaction_id and
        # defeat INSERT OR IGNORE on re-import (Req identifiers.md "content
        # hash" contract).
        # Statement scope keeps two legitimately-distinct same-content
        # transactions (e.g. two recurring $5 coffees on the same day in
        # different monthly statements for the same account) on separate
        # transaction_ids. Without this, prep.stg_tabular__transactions
        # dedups by (transaction_id, account_id) and one of the two
        # disappears from core/reports. The resolved canonical account stays
        # stable when the same statement is regenerated with different PDF
        # metadata; the document digest remains only a source-native link key.
        period_marker = ""
        if (
            decision.metadata.period_start is not None
            and decision.metadata.period_end is not None
        ):
            period_marker = (
                f"{decision.metadata.period_start.isoformat()}-"
                f"{decision.metadata.period_end.isoformat()}"
            )
        content_dup_counter: dict[str, int] = {}
        rows_list: list[dict[str, Any]] = []
        # Per row, its transaction id under each id the account has had.
        known_ids_by_row: list[set[str]] = []
        _zero = Decimal("0")
        for idx, row in enumerate(decision.rows, start=1):
            amt = normalize_pdf_amount(row, sign_conv)
            # rows are canonical-keyed by routing._canonicalize_rows. Credit-card
            # layouts with both columns produce "date" and "post_date"; we keep
            # them on distinct DB columns so neither overwrites the other.
            date_val = row.get("date")
            post_date_val = row.get("post_date")
            desc = row.get("description")

            date_iso = (
                date_val.isoformat()
                if date_val is not None and hasattr(date_val, "isoformat")
                else str(date_val)
            )
            # Build the content key from the RAW per-cell values (pre
            # sign-normalisation) so a later bug-fix to _normalize_amount
            # — for instance correcting how negative_is_income statements
            # flip signs — does not silently rotate every transaction_id.
            # If it did, INSERT OR IGNORE would no longer recognise the
            # already-imported rows and every re-import would create
            # duplicates. Per identifiers.md the content hash must be
            # stable across re-imports of the same source bytes.
            raw_amount = row.get("amount", _zero)
            raw_debit = row.get("debit", _zero)
            raw_credit = row.get("credit", _zero)
            row_content = (
                f"{period_marker}|{date_iso}|{raw_amount}|{raw_debit}|"
                f"{raw_credit}|{desc}"
            )
            dup_idx = content_dup_counter.get(row_content, 0)
            content_dup_counter[row_content] = dup_idx + 1
            occurrence = f"|{dup_idx}" if dup_idx else ""
            ids_by_account = {
                owner: "pdf_"
                + hashlib.sha256(
                    f"{row_content}|{owner}{occurrence}".encode()
                ).hexdigest()[:16]
                for owner in former_account_ids
            }
            transaction_id = ids_by_account[resolved_account.account_id]
            known_ids_by_row.append(set(ids_by_account.values()))

            rows_list.append({
                "transaction_id": transaction_id,
                "source_account_key": account_id,
                "transaction_date": date_val,
                "post_date": post_date_val,
                "amount": amt,
                "description": str(desc) if desc is not None else None,
                "source_file": str(canonical),
                "source_type": "pdf",
                # Must equal the account_links.source_origin written above —
                # prep.stg_tabular__transactions JOINs on the exact triple.
                "source_origin": identity_origin,
                "import_id": import_id,
                "row_number": idx,
            })

        transactions_extracted = len(rows_list)

        try:
            # Keep a row this account already has: one loaded from this file under
            # another document key, or from any file under a former account id.
            # Inserting it again would count the statement twice.
            candidate_ids = sorted({i for ids in known_ids_by_row for i in ids})
            placeholders = ",".join(["?"] * len(candidate_ids))
            existing_rows = self._db.execute(
                f"""
                SELECT loaded.transaction_id, loaded.source_file
                FROM {TABULAR_TRANSACTIONS.full_name} AS loaded
                JOIN {ACCOUNT_LINKS.full_name} AS link
                  ON link.status = 'accepted' AND link.ref_kind = 'source_native'
                 AND link.source_type = loaded.source_type
                 AND link.source_origin = loaded.source_origin
                 AND link.ref_value = loaded.source_account_key
                WHERE loaded.source_type = 'pdf' AND link.account_id = ?
                  AND loaded.transaction_id IN ({placeholders})
                """,  # TableRef constants and placeholders; values parameterized
                [resolved_account.account_id, *candidate_ids],
            ).fetchall()
            existing_ids = {str(row[0]) for row in existing_rows}
            current_file_ids = {
                str(row[0]) for row in existing_rows if str(row[1]) == str(canonical)
            }
            superseded_row_indexes = {
                index
                for index, known_ids in enumerate(known_ids_by_row)
                if known_ids & current_file_ids
                or (known_ids - {str(rows_list[index]["transaction_id"])})
                & existing_ids
            }
            rows_list = [
                row
                for index, row in enumerate(rows_list)
                if index not in superseded_row_indexes
            ]
            # on_conflict="ignore": tabular_transactions PRIMARY KEY is
            # (transaction_id, source_account_key, source_file). Pre-count by the SAME
            # key the table conflicts on — counting transaction_id alone would
            # under-report when the same PDF is re-imported from a different
            # path (different source_file → insert succeeds with a duplicate
            # raw row, but tx_id pre-count matched and rows_inserted=0).
            # Routing guarantees rows_list is non-empty here (every zero-row
            # outcome sets RouteDecision.outcome="seed"), but guard locally
            # anyway: an empty tx_ids list would generate
            # `WHERE transaction_id IN () AND ...`, which DuckDB rejects, and
            # the failure would land AFTER raw rows had already been ingested
            # — leaving import_log stuck in 'importing' status.
            tx_ids = [r["transaction_id"] for r in rows_list]
            src_file = str(canonical)
            if tx_ids:
                placeholders = ",".join(["?"] * len(tx_ids))
                count_before_row = self._db.execute(
                    f"SELECT COUNT(*) FROM {TABULAR_TRANSACTIONS.full_name} "
                    f"WHERE transaction_id IN ({placeholders}) "
                    f"AND source_account_key = ? AND source_file = ?",  # placeholders are ?-bound; tx_ids is parameter list
                    [*tx_ids, account_id, src_file],
                ).fetchone()
                rows_already_present = count_before_row[0] if count_before_row else 0
            else:
                rows_already_present = 0
            if rows_list:
                self._db.ingest_dataframe(
                    TABULAR_TRANSACTIONS.full_name,
                    pl.DataFrame(rows_list),
                    on_conflict="ignore",
                )
                rows_inserted = len(rows_list) - rows_already_present
            else:
                rows_inserted = 0

            # Account row to raw.tabular_accounts — without this, the SQLMesh
            # stg_tabular__accounts model never produces a core.dim_accounts
            # entry for this account_id, and reports that inner-join dim_accounts
            # (reports.spending_trend, etc.) silently drop the PDF transactions.
            # institution_name carries the issuer (Chase / American Express / …),
            # NOT the masked account number — fp["issuer"] is the canonical source.
            institution = fp.get("issuer", "unknown")
            # account_name is the human-readable display label. The captured
            # account-number mask (e.g. "****1234") is data, not a label, and
            # belongs in account_number_masked; resolved_alias is the canonical
            # slug the rest of the import is keyed on. Reduce to a last-4
            # display mask before storing — the captured value may be a full
            # institution account number ("Account Number: 123456789") and the
            # raw schema's account_number_masked column is contract-defined as
            # last-4 only.
            raw_account_id = (
                str(decision.metadata.account_id)
                if decision.metadata.account_id
                else None
            )
            # One expression, shared with the mint report `_pdf_source_account`
            # builds — the report has to state the name this row will produce
            # before the row exists. on_conflict="ignore" below means a type
            # Plaid/OFX already set is never clobbered.
            account_type = pdf_account_type(decision)
            account_df = pl.DataFrame({
                "source_account_key": [account_id],
                "account_name": [
                    source_account.source_label
                    or decision.metadata.product_name
                    or file_alias(canonical)
                ],
                # Only what the statement calls the account, never the filename.
                "account_label": [
                    source_account.source_label if source_account.source_label else None
                ],
                "account_number": [None],
                "account_number_masked": [to_account_number_mask(raw_account_id)],
                "account_type": [account_type],
                "institution_name": [str(institution) if institution else None],
                "currency": [stated_currency],
                # Importing the statement again keeps its first row ("ignore" below).
                "default_currency": [home_currency],
                "source_file": [str(canonical)],
                "source_type": ["pdf"],
                # Matches the transactions rows and the account_links row —
                # prep.stg_tabular__accounts JOINs on the same triple.
                "source_origin": [identity_origin],
                "import_id": [import_id],
            })
            # on_conflict="ignore" means a PDF account row imported before
            # account_label existed on this write (source_account_key, source_file
            # already present with account_label=NULL) keeps that NULL on
            # re-import -- this write only reaches fresh rows. Backfilling
            # already-materialized NULLs is a data-repair question (a targeted
            # UPDATE or a migration), not something a per-import write can fix
            # without risking a full upsert's loss of the original import_id/
            # extracted_at history "ignore" exists to protect. Known
            # limitation, not a regression: an account imported before this
            # fix is no worse off than it was before this fix shipped.
            self._db.ingest_dataframe(
                TABULAR_ACCOUNTS.full_name, account_df, on_conflict="ignore"
            )

            balances, skipped_balances = _pdf_statement_balances(decision)
            balances_recorded = 0
            # A forced re-run of a loaded file owns no row. Balances under its
            # id would outlive a revert of the import that owns the statement.
            owns_rows = self._db.execute(
                f"SELECT 1 FROM {TABULAR_ACCOUNTS.full_name} WHERE import_id = ? "  # TableRef constants, values parameterized
                f"UNION ALL SELECT 1 FROM {TABULAR_TRANSACTIONS.full_name} "
                "WHERE import_id = ? LIMIT 1",
                [import_id, import_id],
            ).fetchone()
            if balances and owns_rows:
                self._db.ingest_dataframe(
                    PDF_BALANCES.full_name,
                    pl.DataFrame([
                        {
                            "source_account_key": account_id,
                            "source_type": "pdf",
                            "source_origin": identity_origin,
                            "balance_date": balance_date,
                            "balance": balance,
                            "balance_kind": kind,
                            "currency_code": decision.metadata.currency_code,
                            "source_file": src_file,
                            "import_id": import_id,
                        }
                        for kind, balance_date, balance in balances
                    ]),
                    on_conflict="ignore",
                )
                recorded_row = self._db.execute(
                    f"SELECT COUNT(*) FROM {PDF_BALANCES.full_name} "  # TableRef constant, value parameterized
                    "WHERE import_id = ?",
                    [import_id],
                ).fetchone()
                balances_recorded = int(recorded_row[0]) if recorded_row else 0

        except Exception:
            for table_ref in (TABULAR_TRANSACTIONS, TABULAR_ACCOUNTS, PDF_BALANCES):
                try:
                    self._db.execute(
                        f"DELETE FROM {table_ref.full_name} WHERE import_id = ?",
                        [import_id],
                    )
                except Exception as e:  # cleanup is best-effort
                    logger.warning(
                        f"PDF cleanup DELETE failed on {table_ref.full_name} "
                        f"for import_id={import_id[:8]}...: "
                        f"{type(e).__name__} at {exception_origin(e.__cause__ or e)}"
                    )
            self._fail_pdf_import(
                import_id,
                outcome="needs_help",
                rung=rung,
                observations=observations,
            )
            raise

        # Format save + record_use happen AFTER the data-write try/except so a
        # bookkeeping failure (schema mismatch on app.pdf_formats, etc.) can't
        # trigger the cleanup DELETE on rows that already landed successfully.
        # Both are best-effort: the import succeeds either way.
        # First-contact format name (issuer slug + fingerprint hash). Shared
        # with apply_pdf_bridge_response via pdf_format_name so the two paths
        # can never drift on the naming scheme — see that helper.
        first_contact_format_name = pdf_format_name(fp)
        saveable_layout = is_saveable_layout(doc, fp)
        result.layout_key = layout_key(fp) if saveable_layout else None

        # Backfill format columns on app.import_log now that routing has
        # decided. Tabular knows its format before begin_import; PDFs only
        # know it post-routing, so without this update every PDF import_log
        # entry would carry NULL format_name/format_source and users could
        # not tell whether a replay or auto-derive served the import.
        if decision.matched_format_name is not None:
            resolved_format_name: str | None = decision.matched_format_name
            pdf_format_source = "saved"
        elif save_format and saveable_layout:
            resolved_format_name = first_contact_format_name
            pdf_format_source = "detected"
        else:
            # First-contact import that intentionally won't persist a recipe;
            # leave format_name NULL so it doesn't look saveable to operators
            # tailing import_log.
            resolved_format_name = None
            pdf_format_source = "detected"
        try:
            self._import_log.update_format(
                import_id,
                format_name=resolved_format_name,
                format_source=pdf_format_source,
            )
        except Exception as e:  # observability stamp must not roll back data
            if in_outer_txn:
                raise
            logger.warning(
                f"PDF import_log.update_format failed for import_id="
                f"{import_id[:8]}... — format columns left NULL"
                f": {type(e).__name__} at {exception_origin(e.__cause__ or e)}",
            )

        if decision.matched_format_name is not None:
            # save_format gates this exactly as it gates the first-contact
            # save_new below — re-persisting the recipe IS a format write, and
            # --no-save-format is what a user reaches for on a one-off or
            # sensitive statement they don't want teaching the saved profile.
            if sign_override is not None and save_format:
                # Takes precedence deliberately: it re-persists decision.recipe,
                # which on a re-derived decision IS the repaired recipe — so the
                # repair still lands and the two paths don't spend two versions
                # (and two audit rows) on one import.
                self._persist_replayed_sign_override(
                    decision,
                    import_id=import_id,
                    in_outer_txn=in_outer_txn,
                )
            elif decision.rederived and save_format:
                self._persist_self_healed_recipe(
                    decision,
                    import_id=import_id,
                    in_outer_txn=in_outer_txn,
                )
            try:
                self._pdf_formats.record_use(decision.matched_format_name)
            except Exception as e:  # observability bump must not roll back data
                if in_outer_txn:
                    raise
                logger.warning(
                    f"PDF record_use failed for format "
                    f"{decision.matched_format_name!r} (import_id="
                    f"{import_id[:8]}...) — counter not bumped"
                    f": {type(e).__name__} at {exception_origin(e.__cause__ or e)}",
                )
        elif not save_format:
            # First contact, but caller (CLI --no-save-format / MCP
            # save_format=False / agent) requested no persistence. Skip
            # the save_new call so the layout fingerprint never lands in
            # app.pdf_formats. Mirrors the tabular path's behaviour.
            logger.info(
                f"PDF first-contact recipe save suppressed by save_format=False "
                f"(import_id={import_id[:8]}...) — layout will be re-derived "
                f"on every future import of this format"
            )
        elif not saveable_layout:
            logger.info(
                f"PDF recipe not saved: unknown issuer and no "
                f"transaction headers (import_id={import_id[:8]}...)"
            )
        else:
            # First-contact auto-derive: persist the recipe under the
            # already-computed first_contact_format_name. The hash is built
            # from serialize_fingerprint(fp) so it stays byte-for-byte
            # identical to the JSON the repo uses for lookup + storage —
            # any drift breaks ConstraintException-based duplicate
            # detection silently.
            format_name = first_contact_format_name
            try:
                self._pdf_formats.save_new(
                    name=format_name,
                    recipe=decision.recipe.model_dump(),
                    fingerprint=fp,
                    institution_name=fp.get("issuer", "unknown"),
                    document_kind="transactions",
                    front_end="pdfplumber",
                    routing="transactions",
                    sign_convention=decision.recipe.sign_convention,
                    date_format=None,  # per-field date_format lives in recipe
                    number_format=decision.recipe.number_format,
                    # The one thing the two rungs must NOT share. Everything else
                    # on this path is deliberately identical, but self-heal's
                    # Guard A keys on `source` to decide whether it may replace a
                    # recipe with a fresh derivation — and a bridge recipe's
                    # anchors were authored by an agent and vetted by a human, so
                    # a machine guess must never silently overwrite them.
                    source="bridge" if rung == "bridge" else "detected",
                    actor="system",  # auto-detected: system-driven (Invariant 10)
                    in_outer_txn=in_outer_txn,
                )
                # Record the actually-persisted name so callers
                # (apply_pdf_bridge_response) report format_name only after a
                # confirmed save — set inside the try, so a ConstraintException
                # (pre-existing) or any swallowed save failure below leaves it None.
                result.pdf_format_name = format_name
                logger.info(
                    f"PDF format saved: name={format_name!r} "
                    f"import_id={import_id[:8]}..."
                )
            except duckdb.ConstraintException:
                # A format with this fingerprint-derived name already exists,
                # yet routing did not match it (matched_format_name is None) —
                # the saved recipe stopped serving this layout: it failed
                # model_validate on replay (→ auto-derive) or stopped
                # reconciling (→ bridge re-derive). The recipe we just ran
                # reconciled, so install it as a NEW version (Req 9a auto-bump):
                # audited + reversible via undo (Invariant 11), never a silent
                # overwrite. This closes the stuck-recipe loop where every future
                # statement of this layout would re-derive/re-escalate forever.
                try:
                    self._pdf_formats.bump_version(
                        name=format_name,
                        new_recipe=decision.recipe.model_dump(),
                        reason=(
                            "replay-guard reconciliation failure — re-derived "
                            f"recipe reconciled (rung={rung})"
                        ),
                        actor="system",  # auto-bump: system-driven (Invariant 10)
                        in_outer_txn=in_outer_txn,
                    )
                    # Record the actually-persisted name so callers
                    # (apply_pdf_bridge_response) report format_name only after a
                    # confirmed persist — the bump landed a new recipe version.
                    result.pdf_format_name = format_name
                    logger.info(
                        f"PDF format {format_name!r} recipe re-derived and "
                        f"bumped to a new version (import_id={import_id[:8]}...)"
                    )
                except Exception as e:  # format bump is bookkeeping; data is committed
                    if in_outer_txn:
                        raise
                    logger.warning(
                        f"PDF bump_version failed for format {format_name!r} "
                        f"(import_id={import_id[:8]}...) — stale recipe persists"
                        f": {type(e).__name__} at {exception_origin(e.__cause__ or e)}",
                    )
            except Exception as e:  # format save is bookkeeping; data is committed
                if in_outer_txn:
                    raise
                logger.warning(
                    f"PDF save_new failed for format {format_name!r} "
                    f"(import_id={import_id[:8]}...) — recipe not persisted"
                    f": {type(e).__name__} at {exception_origin(e.__cause__ or e)}",
                )

        # Every row already there is a safe repeat, such as a second download of
        # one statement: done, with nothing for the user to help with.
        pdf_outcome: ImportOutcome = (
            "imported" if transactions_extracted > 0 else "needs_help"
        )
        self._import_log.finalize_import(
            import_id,
            status="complete",
            rows_total=transactions_extracted,
            rows_imported=rows_inserted,
            outcome=pdf_outcome,
        )
        observations.counter(
            PDF_IMPORT_TOTAL,
            labels={"outcome": "transactions", "rung": rung},
        )
        for outcome, count in Counter({
            "recorded": balances_recorded,
            **skipped_balances,
        }).items():
            if count:
                observations.counter(
                    PDF_BALANCES_TOTAL, labels={"outcome": outcome}, amount=count
                )

        result.outcome = pdf_outcome
        result.row_kind = "transactions"
        result.row_count = rows_inserted
        result.transactions = rows_inserted
        result.accounts = 1
        result.details = {
            "transactions": rows_inserted,
            "transactions_extracted": transactions_extracted,
        }
        logger.info(
            f"PDF import complete (transactions): alias={resolved_alias} "
            f"extracted={transactions_extracted} inserted={rows_inserted} "
            f"import_id={import_id[:8]}..."
        )
        return result

    def check(self, path: Path) -> FileCheck:
        """What importing ``path`` would report; writes and counts nothing.

        Raises what the import would raise; ``check_file`` turns that into a result.
        """
        file_type = _detect_file_type(path)
        if file_type == "ofx":
            return self._check_ofx(path)
        if file_type == "pdf":
            return self._check_pdf(path)
        return self._check_tabular(path)

    def _check_pdf(self, path: Path) -> FileCheck:
        from moneybin.extractors.pdf.extractor import PDFExtractor
        from moneybin.extractors.pdf.routing import route_pdf_import

        canonical = path.resolve()
        source_bytes = canonical.read_bytes()
        digest = source_sha256(canonical, source_bytes)
        if self._already_imported(canonical, "pdf", digest=digest, force=False):
            return _checked(path, "pdf", "already_imported")
        try:
            doc = PDFExtractor().extract(canonical, source_bytes=source_bytes)
        except Exception as exc:
            raise _unreadable_pdf_error(exc) from exc
        try:
            decision = route_pdf_import(doc, self._db)
        except _DATABASE_ERRORS:
            raise
        except Exception as exc:
            raise _unfinished_pdf_error(exc) from exc
        if not doc.text_lines and not doc.tables:
            raise _no_text_layer_error()
        if _is_unreadable_statement(doc, decision):
            lines = dict(zip(doc.line_positions, doc.text_lines, strict=False))
            return _checked(
                path,
                "pdf",
                "needs_help",
                diagnosis=_pdf_diagnosis(doc, decision),
                unplaced_text=tuple(
                    lines.get((row.page or 0, row.line), "")
                    for row in decision.unplaced[:MAX_UNPLACED_TEXT]
                ),
            )
        if decision.outcome != "transactions":
            if not doc.tables:
                raise PDFNoTablesError()
            return _checked(
                path, "pdf", "kept_as_tables", sum(1 for _ in doc.iter_rows())
            )
        decision = self._gate_pdf_sign_convention(
            decision,
            doc=doc,
            sign=None,
            confirm=False,
            observations=MetricObservations(),
        )
        if self._pdf_account_unconfirmed(canonical, decision, digest):
            return _checked(path, "pdf", "needs_decision")
        return _checked(path, "pdf", "imported", len(decision.rows))

    def _check_ofx(self, path: Path) -> FileCheck:
        canonical = path.resolve()
        raw = canonical.read_bytes()
        digest = source_sha256(canonical, raw)
        if self._already_imported(canonical, "ofx", digest=digest, force=False):
            return _checked(path, "ofx", "already_imported")
        parsed, source_origin = _read_ofx(canonical, raw)
        if self.predict_ofx_stop(canonical, parsed) is not None:
            return _checked(path, "ofx", "needs_decision")
        return _check_ofx_rows(path, raw, source_origin)

    def _check_tabular(self, path: Path) -> FileCheck:
        from moneybin.services.import_request import ImportRequest

        source = _open_tabular(self._db, path, ImportRequest(), source_bytes=None)
        # Ahead of the read, as the import does.
        if self._tabular_repeat(source):
            return _checked(path, "tabular", "already_imported")
        read, proposal = _read_for_check(source)
        unsaved = MetricObservations()
        prepared = self._plan_tabular(
            source,
            read,
            proposal,
            self._tabular_resolver(unsaved),
            account_id=None,
            account_name=None,
            name_given=False,
            actor_kind="human",
            observations=unsaved,
        )
        if prepared.load is None:
            return _checked(path, "tabular", "needs_decision")
        result = self._transform_unsaved(prepared.load)
        if len(result.transactions):
            return _checked(path, "tabular", "imported", len(result.transactions))
        return _checked_no_rows(path, result, prepared.load.layout.df)

    def import_file(
        self,
        file_path: str | Path,
        request: ImportRequest | None = None,
        *,
        source_bytes: bytes | None = None,
        reviewed_plan: ReviewedTabularPlan | None = None,
        held_read: TabularRead | None = None,
        refresh: bool = True,
        interactive: bool = False,
        actor_kind: ActorKind = "human",
        unattended: bool = False,
        include_unmaterialized_account_candidates: bool = False,
        confirmed_card: ConfirmedCard | None = None,
        in_outer_txn: bool = False,
        observations: MetricObservations = RECORD_NOW,
        disclosure_consent: DisclosureConsent | None = None,
    ) -> ImportResult:
        """Import a financial data file into DuckDB.

        Auto-detects file type by extension and runs the appropriate
        extract -> load -> transform pipeline.

        Args:
            file_path: Path to the file to import.
            request: What the caller asked for, plus any answers to an earlier
                confirmation. Fields the file's type has no use for are ignored,
                except account options, which are refused.
            source_bytes: Immutable source object to parse instead of reopening path.
            reviewed_plan: Persisted parse and mapping decisions to replay exactly.
            held_read: A parse from ``prepare_tabular_import``, reused when it
                still fits so the file is not parsed again.
            refresh: Whether to run the post-load refresh pipeline (matching +
                SQLMesh apply + categorization) after loading. Defaults to
                True. PDFs that routed to ``raw.tabular_transactions``
                (deterministic path) trigger refresh so rows propagate through
                SQLMesh into ``dim_accounts``/``fct_transactions``. PDFs that
                are not statements land in ``raw.pdf_seeds`` and skip refresh — they
                wrote nothing tabular and a full SQLMesh apply for no purpose
                wastes a refresh cycle (and could raise on unrelated transform
                failures even though no PDF data needs to propagate).
            interactive: Prompt for institution when resolution fails (OFX only).
            actor_kind: 'human' (always surfaces) or 'agent' (may self-accept at high tier).
            unattended: Nobody is present to act on the result (inbox drain).
                An unreadable PDF statement raises ``PDFNeedsExtractionError``
                and never builds a bridge request, whatever ``actor_kind`` says.
            include_unmaterialized_account_candidates: Match a PDF's account
                against ones loaded since the last refresh, so a caller that
                defers the refresh across files does not mint one card twice.
            confirmed_card: What a confirmed import's result carried, so a PDF of
                the same card needs no second account answer. Never a caller's
                own choice of account; that is ``request.account``.
            in_outer_txn: Join a caller-owned transaction for every write.
            observations: Where this import records its metrics.
            disclosure_consent: Verified consent to release a bridge-eligible
                PDF's redacted content (agent actors only).

        Returns:
            ImportResult with summary of what was imported.

        Raises:
            FileNotFoundError: If the file does not exist.
            ValueError: If the file type is not supported.
        """
        result = self._import_one(
            file_path,
            request or ImportRequest(),
            source_bytes=source_bytes,
            reviewed_plan=reviewed_plan,
            held_read=held_read,
            interactive=interactive,
            actor_kind=actor_kind,
            unattended=unattended,
            include_unmaterialized_account_candidates=(
                include_unmaterialized_account_candidates
            ),
            confirmed_card=confirmed_card,
            in_outer_txn=in_outer_txn,
            observations=observations,
            disclosure_consent=disclosure_consent,
        )
        self._attempt_row = None

        # Gate rationale: see ImportResult.needs_refresh.
        if refresh and result.needs_refresh:
            self.refresh_import(result)

        logger.info(f"Import complete: {result.summary()}")
        return result

    def refresh_import(self, result: ImportResult) -> None:
        """Rebuild derived data for one committed import and record how it went.

        SQLMesh failures raise ``ImportRefreshError``. Planner blocks do not:
        they keep their stage and durable import outcome for the CLI's nonzero
        exit.
        """
        try:
            refresh_result = _refresh(self._db)
        except Exception as exc:
            # The file is saved: a result that needs help keeps its own reason.
            if result.outcome == "needs_help":
                attach_diagnosis(exc, _no_rows_diagnosis(result))
            raise
        # Ahead of the fail-loud raise: the reconciliation runs in the match
        # step and commits there, so a transform apply that dies afterwards
        # leaves the reversal on disk.
        result.transfers_retired = refresh_result.transfers_retired
        result.refresh_steps = _step_outcome(refresh_result)
        result.transforms_duration_seconds = refresh_result.duration_seconds
        result.transforms_error = refresh_result.error
        if not refresh_result.applied and not result.refresh_steps.transform_blocked:
            # Carry committed state so confirmation can archive the file
            # without retrying the import after a failed refresh.
            raise ImportRefreshError(
                f"SQLMesh transforms failed: {refresh_result.error}",
                transfers_retired=refresh_result.transfers_retired,
                result=result,
            )
        result.core_tables_rebuilt = refresh_result.applied

    def _import_one(
        self,
        file_path: str | Path,
        request: ImportRequest,
        *,
        source_bytes: bytes | None = None,
        reviewed_plan: ReviewedTabularPlan | None = None,
        held_read: TabularRead | None = None,
        interactive: bool = False,
        actor_kind: ActorKind = "human",
        unattended: bool = False,
        include_unmaterialized_account_candidates: bool = False,
        confirmed_card: ConfirmedCard | None = None,
        in_outer_txn: bool = False,
        observations: MetricObservations = RECORD_NOW,
        disclosure_consent: DisclosureConsent | None = None,
    ) -> ImportResult:
        """Extract + load one file. Does NOT run the refresh pipeline.

        Refresh (matching, SQLMesh apply, categorization) is the caller's
        responsibility — see :func:`moneybin.orchestration.refresh.refresh` and
        ``import_files``.
        """
        path = Path(file_path)

        if not path.exists():
            raise FileNotFoundError(f"File not found: {path}")

        file_type = _detect_file_type(path)
        if request.omitted_fields and file_type != "tabular":
            raise ValueError("Optional omissions require a tabular import.")
        reject_unhonored_account_signals(
            file_type,
            account=request.account,
            new_account=request.new_account or request.account_label,
            account_metadata=request.account_metadata,
        )
        account_id, given_name = self._select_account(
            request.account, request.new_account
        )
        logger.info(f"Importing {_display_label(file_type, path)} file: {path}")

        if file_type == "ofx":
            return self._import_ofx(path, request, interactive=interactive)
        if file_type == "tabular":
            return self._import_tabular(
                path,
                request,
                source_bytes=source_bytes,
                reviewed_plan=reviewed_plan,
                held_read=held_read,
                account_name=given_name or request.account_label,
                name_given=given_name is not None,
                account_id=account_id,
                actor_kind=actor_kind,
                in_outer_txn=in_outer_txn,
                observations=observations,
            )

        if file_type == "pdf":
            return self._import_pdf(
                path,
                request,
                source_bytes=source_bytes,
                account_id=account_id,
                actor_kind=actor_kind,
                unattended=unattended,
                include_unmaterialized_account_candidates=(
                    include_unmaterialized_account_candidates
                ),
                confirmed_card=confirmed_card,
                in_outer_txn=in_outer_txn,
                observations=observations,
                disclosure_consent=disclosure_consent,
            )
        raise ValueError(f"Unsupported file type: {file_type}")

    def import_files(
        self,
        paths: list[str | Path],
        request: ImportRequest | None = None,
        *,
        refresh: bool = True,
        interactive: bool = False,
        actor_kind: ActorKind = "human",
        disclosure_consent: DisclosureConsent | None = None,
        account_bindings_by_path: Mapping[Path, dict[str, str]] | None = None,
    ) -> BatchImportResult:
        """Import a list of files; run refresh once at end of batch.

        Per-file failures do not abort the batch. Refresh runs only if at
        least one file succeeded AND at least one file was transformable
        (ofx/tabular). On
        SQLMesh failure the per-file outcomes are preserved and the error
        surfaces in ``transforms_error`` on the result envelope.

        ``request`` applies to every file, so it should carry only options that
        make sense for all of them (``force``, ``confirm``); use
        ``import_file()`` for anything that describes one file. Account answers
        are keyed by the same validated paths as the batch.
        ``disclosure_consent`` applies to every bridge-eligible PDF in the call;
        without it each reports a content-free ``ai_assistance_required``
        confirmation.
        """
        from moneybin.metrics.registry import IMPORT_BATCH_SIZE

        IMPORT_BATCH_SIZE.observe(len(paths))
        shared = request or ImportRequest()
        bindings = account_bindings_by_path or {}
        per_file: list[PerFileResult] = []
        any_succeeded = False
        any_transformable = False
        for raw_path in paths:
            path = Path(raw_path)
            attempt = ImportAttempt(self._db, path)
            try:
                r = self._import_one(
                    path,
                    replace(shared, account_bindings=ProposalBindings(bindings[path]))
                    if path in bindings
                    else shared,
                    interactive=interactive,
                    actor_kind=actor_kind,
                    include_unmaterialized_account_candidates=True,
                    disclosure_consent=disclosure_consent,
                )
                per_file.append(imported_file_result(str(path), r))
                any_succeeded = True
                # Same gate as the single-file path; see ImportResult.needs_refresh.
                if r.needs_refresh:
                    any_transformable = True
            except ImportConfirmationRequiredError as e:
                # Distinct from generic failure: the file's detector formed
                # a proposal (or surfaced low-tier with no proposal); the
                # caller needs the payload to ratify or override per file.
                logger.info(
                    f"Import requires confirmation for {path}: "
                    f"tier={e.outcome.confidence.tier} reason={e.outcome.reason}"
                )
                per_file.append(confirmation_file_result(str(path), e))
            except Exception as e:  # per-file failure must not abort batch
                # Log the class name, never the message: a classified message is
                # user-safe but still names the path, and logs stay PII-free.
                logger.warning(f"Import failed for {path}: {type(e).__name__}")
                per_file.append(failed_file_result(str(path), e, attempt.logged()))

        for r in per_file:
            count_needs_help(r.path, r.diagnosis)
        stamp_files_waiting([r.confirmation_payload for r in per_file])
        applied = False
        duration_seconds: float | None = None
        error: str | None = None
        transfers_retired = 0
        refresh_steps: RefreshStepOutcome | None = None
        if refresh and any_succeeded and any_transformable:
            refresh_result = _refresh(self._db)
            applied = refresh_result.applied
            duration_seconds = refresh_result.duration_seconds
            error = refresh_result.error
            transfers_retired = refresh_result.transfers_retired
            refresh_steps = _step_outcome(refresh_result)

        return BatchImportResult(
            per_file=per_file,
            transforms_applied=applied,
            transforms_duration_seconds=duration_seconds,
            transforms_error=error,
            transfers_retired=transfers_retired,
            refresh_steps=refresh_steps,
        )

    def list_formats(
        self,
    ) -> tuple[
        dict[str, "TabularFormat"],
        dict[str, "TabularFormat"],
        list["PdfFormat"],
    ]:
        """Return the complete tabular/PDF format catalog for either surface."""
        from moneybin.extractors.tabular.formats import (
            load_builtin_formats,
            load_formats_from_db,
            merge_formats,
        )

        builtin = load_builtin_formats()
        formats = merge_formats(builtin, load_formats_from_db(self._db))
        try:
            pdf_formats = PdfFormatsRepo(self._db).list_all()
        except Exception:  # PDF catalog is optional to tabular reads.
            logger.debug("PDF formats unavailable; returning tabular formats only")
            pdf_formats = []
        return formats, builtin, pdf_formats

    def plan_saved_format_delete(self, format_name: str) -> SavedFormatDeletePlan:
        """Return the exact current saved-format state for confirmation binding."""
        from moneybin.extractors.tabular.formats import (
            load_builtin_formats,
        )
        from moneybin.repositories.tabular_formats_repo import (
            TabularFormatsRepo,
        )

        if format_name in load_builtin_formats():
            raise UserError(
                f"Built-in format {format_name!r} cannot be deleted.",
                code=error_codes.IMPORT_SAVED_FORMAT_BUILTIN_IMMUTABLE,
            )
        row = TabularFormatsRepo(self._db).get(format_name)
        if row is None:
            raise UserError(
                f"Saved format {format_name!r} was not found.",
                code=error_codes.IMPORT_SAVED_FORMAT_NOT_FOUND,
            )
        canonical = json.dumps(
            row,
            default=str,
            sort_keys=True,
            separators=(",", ":"),
        ).encode()
        return SavedFormatDeletePlan(
            format_name=format_name,
            state_sha256=hashlib.sha256(canonical).hexdigest(),
        )

    def delete_saved_format_confirmed(
        self,
        format_name: str,
        *,
        actor: str,
        verify: Callable[[SavedFormatDeletePlan], None],
    ) -> str:
        """Revalidate and audit-delete one saved format in the same transaction."""
        from moneybin.repositories.tabular_formats_repo import (
            TabularFormatsRepo,
        )

        with self._db.transaction():
            live = self.plan_saved_format_delete(format_name)
            verify(live)
            event = TabularFormatsRepo(self._db).delete(
                format_name,
                actor=actor,
                in_outer_txn=True,
            )
            if event is None:  # pragma: no cover - live plan proved row existence
                raise RuntimeError(
                    "saved format disappeared inside its write transaction"
                )
        return event.operation_id

    def plan_revert(self, import_id: str) -> ImportRevertPlan:
        """Return the exact live state bound to one import reversion.

        Read-only. The four non-revertable outcomes are plans too, so a batch
        whose state flips between approval and commit changes the confirmation
        binding instead of slipping past it.

        Args:
            import_id: UUID of the import batch in ``app.import_log``.
        """
        from moneybin.tables import IMPORT_LOG

        row = self._db.execute(
            f"SELECT source_type, status, source_file, started_at, source_origin "
            f"FROM {IMPORT_LOG.full_name} WHERE import_id = ?",
            [import_id],
        ).fetchone()

        if row is None:
            return ImportRevertPlan(
                import_id=import_id,
                outcome="not_found",
                reason=f"No import with ID {import_id}",
            )

        src_type, status, source_file, started_at, source_origin = row

        if status == "reverted":
            return ImportRevertPlan(import_id=import_id, outcome="already_reverted")

        if src_type not in REVERT_TABLES:
            return ImportRevertPlan(
                import_id=import_id,
                outcome="unsupported",
                reason=f"Cannot revert source_type {src_type!r}",
                source_type=src_type,
            )

        if src_type == "manual":
            from moneybin.services.investment_membership_service import (
                InvestmentMembershipService,
            )
            from moneybin.tables import MANUAL_INVESTMENT_TRANSACTIONS

            natives = {
                row[0]
                for row in self._db.execute(
                    f"SELECT source_transaction_id FROM {MANUAL_INVESTMENT_TRANSACTIONS.full_name} WHERE import_id = ?",
                    [import_id],
                ).fetchall()
            }  # fixed TableRef, bound batch
            InvestmentMembershipService(self._db).require_removable_sources(
                source_type="manual", native_references=natives
            )

        # Count every table the source_type populates. OFX statements with zero
        # transactions but populated accounts/balances must still be detectable
        # as live (not superseded) and reportable in rows_deleted.
        table_counts: list[tuple[str, int]] = []
        for table in REVERT_TABLES[src_type]:
            result = self._db.execute(
                f"SELECT COUNT(*) FROM {table.full_name} WHERE import_id = ?",
                [import_id],
            ).fetchone()
            table_counts.append((table.full_name, int(result[0]) if result else 0))

        if sum(count for _, count in table_counts) == 0:
            # If a later import upserted over this one's rows, surface that
            # instead of a silent no-op revert.
            reimport_row = self._db.execute(
                f"""
                SELECT import_id
                FROM {IMPORT_LOG.full_name}
                WHERE source_file = ?
                  AND import_id != ?
                  AND started_at > ?
                  AND status NOT IN ('reverted', 'failed')
                ORDER BY started_at DESC
                LIMIT 1
                """,
                [source_file, import_id, started_at],
            ).fetchone()
            if reimport_row:
                newer_id = reimport_row[0]
                return ImportRevertPlan(
                    import_id=import_id,
                    outcome="superseded",
                    reason=(
                        f"File was re-imported as {newer_id[:8]}...; "
                        f"revert that batch to remove the data."
                    ),
                    source_type=src_type,
                )

        from moneybin.repositories.security_links_repo import SecurityLinksRepo

        security_link_ids = (
            SecurityLinksRepo(self._db, audit=self._audit).list_manual_links_for_import(
                import_id
            )
            if src_type == "manual"
            else ()
        )
        return ImportRevertPlan(
            import_id=import_id,
            outcome="revertable",
            source_type=src_type,
            source_origin=source_origin,
            table_counts=tuple(table_counts),
            security_link_ids=security_link_ids,
        )

    def revert_confirmed(
        self,
        import_id: str,
        *,
        verify: Callable[[ImportRevertPlan], None],
        actor: str = "system",
    ) -> dict[str, str | int]:
        """Revalidate and revert one import batch in the same transaction.

        ``verify`` re-checks the caller's approval against the live plan read
        *inside* the write transaction, immediately before the first delete, so
        approval can never be applied to state it did not describe.

        Deleting the rows behind a merged transaction re-keys it — the dedup
        group re-anchors to a surviving member — so the curation hanging off the
        old canonical id is stranded the instant the delete lands. The repair
        runs in this same transaction rather than waiting for the next matcher
        run: an annotation must not be invisible in between, and a repair that
        cannot commit means the revert that stranded it must not commit either.

        Returns:
            ``{'status': 'reverted', 'rows_deleted': N}`` on success, else the
            live non-revertable outcome.
        """
        # Deferred: `matching.aliasing` reaches back into the repositories,
        # whose base -> audit chain re-enters this package.
        from moneybin.matching.aliasing import (
            AliasForwardResult,
            forward_rekeyed_transaction_ids,
            record_committed_alias_forwarding,
        )
        from moneybin.tables import IMPORT_LOG

        forwarding = AliasForwardResult()
        with self._db.transaction():
            live = self.plan_revert(import_id)
            verify(live)
            if live.revertable:
                from moneybin.investments.dependency_publication import (
                    dependency_publication,
                )
                from moneybin.services.investment_membership_service import (
                    InvestmentMembershipService,
                )

                membership = InvestmentMembershipService(self._db)
                baseline = (
                    membership.removal_baseline()
                    if live.source_type == "manual"
                    else None
                )
                with dependency_publication(self._db):
                    from moneybin.repositories.security_links_repo import (
                        SecurityLinksRepo,
                    )

                    links = SecurityLinksRepo(self._db, audit=self._audit)
                    for link_id in live.security_link_ids:
                        links.reverse(
                            link_id=link_id,
                            reversed_by="system" if actor == "system" else "user",
                            actor=actor,
                            in_outer_txn=True,
                        )
                    for table in REVERT_TABLES[cast(str, live.source_type)]:
                        self._db.execute(
                            f"DELETE FROM {table.full_name} WHERE import_id = ?",
                            [import_id],
                        )
                    self._import_log.mark_reverted(import_id)
                    # After the deletes: the re-key it causes is what the pass reads.
                    forwarding = forward_rekeyed_transaction_ids(
                        self._db, actor=actor, in_outer_txn=True
                    )
                    membership.reconcile_after_removal(baseline, actor=actor)

        if not live.revertable:
            return live.as_result()

        record_committed_alias_forwarding(forwarding)

        # Drop the auto-generated seed view after row deletion
        # succeeds. DDL is autocommit in DuckDB (cannot be inside the transaction),
        # so this runs after commit. IF EXISTS guards against re-reverts or a
        # view that was never created (zero-row import path).
        # Only drop the view if no other completed imports remain for this alias —
        # reverting one import should not hide rows from sibling imports of the
        # same source. Note: with on_conflict='ignore' the first import owns
        # every row of identical content; a sibling import's log entry can be
        # 'complete' while holding zero rows, so the preserved view may be
        # legitimately empty after this revert.
        if live.source_type == "pdf" and live.source_origin:
            other_row = self._db.execute(
                f"SELECT COUNT(*) FROM {IMPORT_LOG.full_name} "
                f"WHERE source_type = 'pdf' AND source_origin = ? "
                f"AND status = 'complete' AND import_id != ?",
                [live.source_origin, import_id],
            ).fetchone()
            if other_row is not None and other_row[0] == 0:
                from sqlglot import exp

                safe_view = exp.to_identifier(
                    seed_view_name(live.source_origin), quoted=True
                ).sql("duckdb")
                # DDL runs post-commit (DuckDB autocommits DDL outside the
                # transaction). The rows are already gone and import_log is
                # already 'reverted', so a catalog error here would orphan
                # the view with no recovery path other than manual SQL.
                # Best-effort log + continue keeps the rest of the revert
                # outcome intact.
                try:
                    self._db.execute(f"DROP VIEW IF EXISTS raw.{safe_view}")
                except Exception:  # DDL best-effort post-commit
                    logger.warning(
                        f"DROP VIEW raw.{safe_view} failed during revert of "
                        f"import_id={import_id[:8]}...; view may be orphaned",
                        exc_info=True,
                    )

        logger.info(
            f"Reverted import {import_id[:8]}...: {live.rows_to_delete} rows deleted"
        )
        # Materialized models read these raw tables and app.security_links, so
        # without a restate the reverted rows and the reversed links stay in
        # every report until the next refresh. Last, so a failed rebuild leaves
        # the revert itself intact; the error names `moneybin refresh`. A
        # revert that changed nothing restates nothing.
        changed: list[TableRef] = []
        if live.rows_to_delete:
            changed.extend(REVERT_TABLES[cast(str, live.source_type)])
        if live.security_link_ids:
            changed.append(SECURITY_LINKS)
        if changed:
            from moneybin.services.restate import restate_after_write

            restate_after_write(self._db, changed, committed_change="import revert")
        return {"status": "reverted", "rows_deleted": live.rows_to_delete}

    # ------------------------------------------------------------------
    # Import labels (spec Req 22–24).
    # ------------------------------------------------------------------

    def list_labels(self, import_id: str) -> list[str]:
        """Return the labels currently attached to ``import_id`` (or empty)."""
        row = self._db.conn.execute(
            f"SELECT labels FROM {IMPORTS.full_name} WHERE import_id = ?",  # TableRef constant
            [import_id],
        ).fetchone()
        if row is None or row[0] is None:
            return []
        return list(row[0])

    def list_distinct_labels(self) -> list[tuple[str, int]]:
        """Return ``(label, usage_count)`` across all import rows, sorted desc."""
        rows = self._db.conn.execute(
            f"""
            SELECT label, COUNT(*) AS n
              FROM (SELECT UNNEST(labels) AS label FROM {IMPORTS.full_name})
             WHERE label IS NOT NULL
             GROUP BY label
             ORDER BY n DESC, label ASC
            """  # IMPORTS is a TableRef constant
        ).fetchall()
        return [(str(r[0]), int(r[1])) for r in rows]

    def add_labels(self, import_id: str, labels: list[str], *, actor: str) -> list[str]:
        """Append ``labels`` to the import's set; return the resulting labels.

        Reads the prior set and writes the union in one transaction via
        ``ImportsRepo.set`` (one paired ``import.set`` audit row, Invariant 10).
        """
        for label in labels:
            validate_slug(label)
        with self._db.transaction():
            prior = self.list_labels(import_id)
            new = _merge_unique(prior, labels)
            # Skip the write (and its audit row) when nothing changed — e.g.
            # re-adding labels the import already has — so a no-op doesn't
            # materialize a spurious app.imports row or audit entry.
            if new != prior:
                self._imports.set(import_id, labels=new, actor=actor, in_outer_txn=True)
        return new

    def remove_labels(
        self, import_id: str, labels: list[str], *, actor: str
    ) -> list[str]:
        """Drop ``labels`` from the import's set; return the resulting labels.

        Reads the prior set and writes the difference in one transaction via
        ``ImportsRepo.set`` (one paired ``import.set`` audit row, Invariant 10).
        """
        for label in labels:
            validate_slug(label)
        drop = set(labels)
        with self._db.transaction():
            prior = self.list_labels(import_id)
            new = [x for x in prior if x not in drop]
            # Skip the write (and its audit row) when nothing was removed — e.g.
            # removing a label the import lacks, or operating on a never-labeled
            # import — so a no-op doesn't materialize a spurious app.imports row
            # or audit entry.
            if new != prior:
                self._imports.set(import_id, labels=new, actor=actor, in_outer_txn=True)
        return new

    def set_labels(self, import_id: str, labels: list[str], *, actor: str) -> list[str]:
        """Replace the import's labels declaratively; return the canonical set.

        Validates every requested label, dedups while preserving order, then
        upserts via ``ImportsRepo.set`` — one ``import.set`` audit row capturing
        the full before/after row (Invariant 10).
        """
        for label in labels:
            validate_slug(label)
        # Dedup while preserving order so the stored list is canonical.
        canonical = _merge_unique([], labels)
        self._imports.set(import_id, labels=canonical, actor=actor)
        return canonical


def _merge_unique(prior: list[str], additions: list[str]) -> list[str]:
    """Return ``prior + additions`` with duplicates dropped, order preserved."""
    seen = set(prior)
    out = list(prior)
    for label in additions:
        if label not in seen:
            seen.add(label)
            out.append(label)
    return out
