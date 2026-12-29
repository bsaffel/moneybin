# src/moneybin/mcp/tools/import_tools.py
"""Import namespace tools — file import, preview, status, revert, format listing.

Tools:
    - import_files — Import files (critical when a PDF bridge proposal is returned)
    - import_preview — Stage a preview, optionally overriding the column mapping
    - import_status — List past import batches (low sensitivity)
    - import_revert — Undo an import batch by import_id (low sensitivity)
    - import_confirm — Ratify one unchanged staged preview and load the file
"""

from __future__ import annotations

import asyncio
import functools
import hashlib
import json
import logging
import re
import shlex
import time
from collections.abc import Awaitable, Callable, Coroutine, Generator, Iterable
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any, Literal, cast

from fastmcp import FastMCP
from pydantic import BaseModel, Field, JsonValue, TypeAdapter

from moneybin import error_codes

if TYPE_CHECKING:
    from collections.abc import Container, Mapping, Sequence

    from moneybin.repositories.import_log_repo import ImportOutcome
    from moneybin.services.import_confirmation import (
        AIAssistanceRequired,
        ConfirmationRequired,
        DisclosureConsent,
    )
    from moneybin.services.import_diagnosis import ImportChoice, ImportDiagnosis
    from moneybin.services.import_service import (
        BridgeApplyResult,
        ImportAttempt,
        ImportResult,
        ImportRevertPlan,
        ReviewedTabularPlan,
        SavedFormatDeletePlan,
    )
    from moneybin.services.inbox_service import FinishedImport

from moneybin.adapters.imports_adapters import (
    created_account_rows,
    pdf_format_row,
    tabular_format_row,
)
from moneybin.adapters.pdf_disclosure_adapters import quoted_name
from moneybin.adapters.refresh_adapters import (
    refresh_investment_hints,
    refresh_rate_gap_hints,
    refresh_step_actions,
    refresh_steps_fields,
)
from moneybin.adapters.rematch_report import retired_transfers_action
from moneybin.config import get_settings
from moneybin.database import (
    Database,
    get_database,
)
from moneybin.errors import RecoveryAction, UserError, classify_file_error
from moneybin.mcp._registration import register
from moneybin.mcp.confirmation import (
    ConfirmationBinding,
    ConfirmationGrant,
    grant_confirmation_or_raise,
)
from moneybin.mcp.decorator import mcp_tool
from moneybin.mcp.direct_input import (
    pending_input_since,
    require_no_pending_input,
    supports_direct_input,
)
from moneybin.mcp.pdf_disclosure import (
    DisclosureConsentPendingError,
    obtain_disclosure_consent,
    require_batch_consent,
    settle_after_error,
    settle_disclosure_consent,
)
from moneybin.mcp.tools.import_inbox import (
    import_inbox_sync,
    read_import_inbox_pending,
)
from moneybin.privacy.classification import classify
from moneybin.privacy.payloads.imports import (
    ImportAIAssistanceRequiredPayload,
    ImportAlreadyImportedPayload,
    ImportChoicePayload,
    ImportConfirmationAIAssistance,
    ImportConfirmationPayload,
    ImportConfirmCoarsePayload,
    ImportConfirmRequiredPayload,
    ImportConsentRequest,
    ImportCreatedAccount,
    ImportFilesPayload,
    ImportFormatEntry,
    ImportFormatInfoPayload,
    ImportLabelsSetPayload,
    ImportPdfBridgeAppliedPayload,
    ImportPdfBridgeInvalidPayload,
    ImportPdfBridgePreviewPayload,
    ImportPdfDirectPreviewPayload,
    ImportPdfSignAppliedPayload,
    ImportPdfSignPreviewPayload,
    ImportPerFileRow,
    ImportPreviewCoarsePayload,
    ImportPreviewPayload,
    ImportRetriedFile,
    ImportRevertPayload,
    ImportSavedFormatDeletePayload,
    ImportStatusCoarsePayload,
    ImportStatusFormatsSection,
    ImportStatusImportsSection,
    ImportStatusInboxSection,
    ImportTabularConfirmCoarsePayload,
    ImportTabularPreviewCoarsePayload,
)
from moneybin.privacy.redaction import redact_typed
from moneybin.privacy.sensitivity import Sensitivity
from moneybin.protocol.envelope import (
    ResponseEnvelope,
    build_envelope,
    build_error_envelope,
)
from moneybin.protocol.pagination import (
    KeysetPosition,
    SortDirection,
    canonical_iso_timestamp,
    encode_keyset_cursor,
    read_cursor,
    reject_inverted_keyset,
    validate_keyset_shape,
)
from moneybin.services.import_confirmation import (
    NumberFormatType,
    SignConventionType,
    account_question_waiting_sentence,
    also_waiting_sentence,
    files_waiting_sentence,
    repeated_sign_questions,
    sign_convention_effect,
    sign_question_card,
)
from moneybin.services.import_request import ImportRequest, ProposalBindings
from moneybin.services.refresh_outcome import RefreshStepOutcome
from moneybin.temporal import format_utc
from moneybin.utils.file import file_sha256

logger = logging.getLogger(__name__)

# Display order of the imports section: `started_at DESC, import_id DESC`. The
# third element is not a sort column but the frozen imports-section total the
# cursor pins; its direction is inert because the pair below must be equal.
_IMPORT_KEY_DIRECTIONS: tuple[SortDirection, ...] = ("desc", "desc", "asc")

# Retries stop starting this long into a call, so the last one and the refresh
# after them (commonly around 40s) still fit the tools' 180s limit.
_RETRY_BUDGET_SECONDS = 60.0
# The approval states the full count; past this many names a prompt is unreadable.
_MAX_WAITING_NAMES = 10

_IMPORT_STATUS_SECTION_ORDER: tuple[Literal["imports", "formats", "inbox"], ...] = (
    "imports",
    "formats",
    "inbox",
)
_IMPORT_REVERT_INPUT_SCHEMA_EXTRA: dict[str, Any] = {
    "allOf": [
        {
            "if": {
                "properties": {"operation": {"const": "delete_saved_format"}},
                "required": ["operation"],
            },
            "then": {
                "properties": {"format_name": {"type": "string", "minLength": 1}},
                "required": ["format_name"],
                "not": {"anyOf": [{"required": ["import_id"]}]},
            },
        },
        {
            "if": {
                "not": {
                    "properties": {
                        "operation": {"const": "delete_saved_format"},
                    },
                    "required": ["operation"],
                }
            },
            "then": {
                "properties": {"import_id": {"type": "string", "minLength": 1}},
                "required": ["import_id"],
                # ``confirmation_token`` stays admissible here: the reversion
                # gate hands non-eliciting clients a token to send back, and a
                # schema-validating client could not make that second call.
                "not": {"anyOf": [{"required": ["format_name"]}]},
            },
        },
    ]
}


def _validate_file_path(file_path: str) -> Path:
    """Validate and resolve a file path, raising UserError if invalid."""
    resolved = Path(file_path).expanduser().resolve()
    if not resolved.is_relative_to(Path.home()):
        raise UserError(
            "file_path must be within the user's home directory. "
            "Path traversal and symlinks that escape the home directory "
            "are not allowed.",
            code=error_codes.IMPORT_INVALID_FILE_PATH,
        )
    return resolved


def _reject_unsupported_pdf_account_signals(
    *,
    new_account: str | None,
) -> None:
    """Refuse account-selection signals the PDF channel cannot honor.

    Delegates to the service's channel table, which is the same one
    ``import_file`` enforces, so this surface and that one cannot disagree about
    what a PDF accepts. The check lives here as well because the bridge branch
    never forwards this argument to a service call at all — there is no
    later point at which the service could see them.
    """
    from moneybin.services.import_service import (
        reject_unhonored_account_signals,
    )

    reject_unhonored_account_signals("pdf", new_account=new_account)


# Points at the field, never quotes the name: actions[] ships unclassified.
_NAME_NEW_ACCOUNT_HINT = (
    "For 'new', show the person that entry's suggested_name and pass the name "
    "they want as account_metadata={'@0': {'account_name': ...}}."
)


_SIGN_APPROVAL_NOT_SAVED = (
    "The sign-inversion approval just given is NOT persisted — it was rolled back "
    "with this attempt. The next import_confirm call will ask the human to approve "
    "the inversion again."
)

# Stands in for the preview's id until it is stored and has one.
_PENDING_ID = "<preview_id>"

_FORCE_ACTION = "Pass force=True only when the person wants a file loaded again."


def _bridge_confirm_action(*, payload_ref: str) -> str:
    """The agent-facing hint for a released PDF bridge confirmation_required.

    `payload_ref` names where the bridge payload sits in *that* envelope —
    top-level `bridge_payload` for the preview envelope.
    """
    return (
        "This PDF needs agent extraction and the person consented to send it. "
        f"Read {payload_ref} (only the account numbers, routing numbers and "
        "SSNs MoneyBin identified are redacted), propose a recipe + rows, then "
        "call import_confirm(preview_id=..., bridge_response={'recipe': ..., "
        "'rows': [...]}) to reconcile and load."
    )


class _PdfAIAssistancePendingError(Exception):
    """The service needs disclosure consent before it releases this PDF."""

    def __init__(self, proposal: AIAssistanceRequired) -> None:
        super().__init__("ai_assistance_required")
        self.proposal = proposal


def sign_assumed_action(sign_assumed: str | None, import_id: str | None) -> str:
    """The action for an import that guessed its sign convention.

    The import has already committed, so "re-import with --sign" alone would
    double-load the file: rows without source ids hash the signed amount into
    their transaction id, and rows with source ids are ignored on re-import.
    Revert first. The CLI's `_sign_assumed_notice` says the same to a person;
    this is the agent's copy, naming the tool it can call.
    """
    revert = (
        f"import_revert(import_id='{import_id}')"
        if import_id
        else "import_revert(import_id=...)"
    )
    return (
        f"Sign convention assumed: {sign_assumed} (all amounts appear positive). "
        "Tell the user; if expense amounts look wrong, revert the import with "
        f"{revert} first — re-importing without reverting double-loads the "
        "file — then re-run via CLI with `moneybin import files <path> "
        "--sign negative_is_income`. MCP import_files does not accept a sign "
        "parameter today."
    )


def accounts_created_action(count: int) -> str | None:
    """Tell the agent an account came into existence, and how to correct it.

    Returns None when nothing was minted. An action emitted on every import is
    one the agent learns to skip on the import that means it — and re-import,
    where every account is adopted, is the common case.

    Names no account: the ids and labels are structured data on the result, and
    ``actions`` is unclassified prose that the redaction pass cannot see.

    The merge recovery is entirely MCP-reachable: ``refresh_run(steps=
    ["identity"])`` and ``accounts_links_run`` both call
    ``AccountLinksService.run()``, and ``reviews`` and ``identity_links_decide``
    carry the rest of the loop. Sending the agent to the CLI for any of it costs
    it the one correction it can perform without the user leaving the chat.

    The sweep alone is not the whole recovery, which is why the named-pair form
    is spelled out here too. ``run()`` proposes only what a signal reaches, and
    the duplicate a user notices on an import is often the one that reaches
    none — a card reissued under another institution name, an export whose
    label and last four both changed. An agent given the sweep alone reads an
    empty review queue as "nothing to merge" and stops one call short.
    """
    if not count:
        return None
    return (
        f"This import created {count} new account(s) — see accounts_created in "
        "the result, and report them to the user: a first-contact account is "
        "bound without asking. Say which currency each one got; a null currency_code "
        "keeps its amounts out of totals. Correct either with "
        "accounts_set(account=..., account_name=..., currency_code=...). If one duplicates an account they already have, "
        "refresh_run(steps=['identity']) proposes the merge, "
        "reviews(kind='account_links') shows it, and identity_links_decide "
        "accepts it. If that sweep proposes nothing, the pair shares no signal "
        "— name it directly with accounts_links_run(account=..., "
        "candidate_account=...), which queues the same reviewable proposal."
    )


def _next_steps(
    stop: ConfirmationRequired,
    file_path: str,
    request: ImportRequest,
    *,
    preview_id: str | None = None,
) -> list[str]:
    """What went wrong and every way to answer it, for ``actions[]``."""
    from moneybin.services.import_next_steps import import_next_steps

    problem = stop.error_message
    if problem and stop.reason != "sign_convention":
        problem = f"Validation failed: {problem}"
    return ([problem] if problem else []) + [
        step.line()
        for step in import_next_steps(
            stop, file_path, request, surface="mcp", preview_id=preview_id
        )
    ]


def _choice_fields(choice: ImportChoice) -> ImportChoicePayload:
    """One choice, with the call that does it, or the command if no tool can."""
    call = command = None
    match choice.step.argv:
        case ():
            pass
        case ("import", "files", path):
            call = f"import_files(paths=[{path!r}])"
        case ("import", "preview", path):
            call = f"import_preview(file_path={path!r})"
        case argv:
            command = shlex.join(("moneybin", *argv))
    return {
        "kind": choice.kind,
        "text": choice.step.text,
        "call": call,
        "command": command,
    }


def explanation(
    diagnosis: ImportDiagnosis | None, choices: Iterable[ImportChoice]
) -> dict[str, Any]:
    """The result fields that explain a file; nothing for one that needs no help."""
    if diagnosis is None:
        return {}
    return {
        "diagnosis": diagnosis.to_dict(),
        "choices": [_choice_fields(choice) for choice in choices],
    }


def _unsaved(
    path: str,
    diagnosis: ImportDiagnosis | None,
    *,
    ai_layout_rejected: bool = False,
) -> tuple[ImportDiagnosis | None, tuple[ImportChoice, ...]]:
    """The diagnosis and choices of a call that saved nothing from the file."""
    from moneybin.services.import_service import needs_help_choices

    if diagnosis is not None:
        diagnosis = replace(diagnosis, nothing_saved=True)
    return diagnosis, needs_help_choices(
        path, diagnosis, ai_layout_rejected=ai_layout_rejected
    )


def _ai_help_calls(
    choices: Iterable[ImportChoicePayload], call: str
) -> list[ImportChoicePayload]:
    """The choices, with ``call`` as the one that gets AI help from here."""
    return [
        {**choice, "call": call} if choice["kind"] == "ai_help" else choice
        for choice in choices
    ]


def choose_action(where: str) -> str:
    """Send the agent to the person with the reason and the choices."""
    return (
        f"Show the person {where}.diagnosis.summary and every entry of "
        f"{where}.choices, in order, and wait for them to pick one. Never pick "
        "for them."
    )


def _explain_error(
    error: UserError,
    diagnosis: ImportDiagnosis | None,
    choices: Sequence[ImportChoice],
) -> None:
    """Add why the file needs help, and the choices, to the error a call returns."""
    if diagnosis is None:
        return
    error.details = {**(error.details or {}), **explanation(diagnosis, choices)}
    if len(choices) > 1:  # leaving the file alone is not worth asking about
        ask = choose_action("error.details")
        error.hint = f"{error.hint} {ask}" if error.hint else ask


@contextmanager
def _explaining_refusals(naming: AbstractContextManager[None]) -> Generator[None]:
    """Explain a ``needs_help`` error raised before MoneyBin may touch the file.

    Nothing here looks at the file: a path the gate refused can be anything, and
    opening a FIFO would hang the server.
    """
    from moneybin.services.import_diagnosis import choices_for, diagnose

    try:
        with naming:
            yield
    except UserError as refused:
        details = refused.details or {}
        if details.get("outcome") == "needs_help" and "diagnosis" not in details:
            diagnosis = diagnose("import_refused")
            # No choice for this reason depends on the path or the file type.
            _explain_error(refused, diagnosis, choices_for(diagnosis, "", "other"))
        raise


@contextmanager
def _explaining_errors(
    path: str,
    naming: AbstractContextManager[None],
    attempt: ImportAttempt | None = None,
) -> Generator[None]:
    """Explain a ``needs_help`` error as import_files explains the same file.

    For a call that saves nothing when it fails: a preview, or a confirm, whose
    writes are rolled back. ``naming`` is the service's context that names the
    error's outcome. An error nothing classifies, but whose raise site diagnosed
    the file, becomes a user error too; any other unclassified error is a bug and
    passes through.
    """
    from moneybin.services.import_diagnosis import attached_diagnosis
    from moneybin.services.import_service import failed_file_result, outcome_fields

    raised: Exception | None = None
    try:
        with naming:
            try:
                yield
            except Exception as exc:
                raised = exc
                raise
    except Exception as named:
        if raised is None:
            raise
        logged = attempt.logged() if attempt else None
        why = failed_file_result(path, raised, logged).diagnosis
        if isinstance(named, UserError):
            if (named.details or {}).get("outcome") == "needs_help":
                _explain_error(named, *_unsaved(path, why))
            raise
        if (diagnosis := attached_diagnosis(raised)) is None:
            raise
        error = UserError(
            diagnosis.summary,
            code=error_codes.IMPORT_PARSE_ERROR,
            details=outcome_fields("needs_help"),
        )
        _explain_error(error, *_unsaved(path, why))
        raise error from raised


def _files_waiting_on(
    proposal: Mapping[str, object],
    path: Path,
    *,
    card: tuple[str, str] | None,
    save_format: bool = True,
) -> tuple[list[str], int]:
    """Inbox files that answering this sign question also retries, by inbox path.

    The number is how many of them print ``card``, this question's own.
    """
    from moneybin.services.inbox_service import InboxService

    key = proposal.get("layout_key")
    inbox = InboxService.for_active_profile_no_db()
    files, same_card = inbox.retried_by_sign_answer(
        path, key if save_format and isinstance(key, str) else None, card=card
    )
    return [str(file.relative_to(inbox.root)) for file in files], same_card


def _finish_pdf_import(
    db: Database,
    path: Path,
    loaded: ImportResult,
    *,
    save_format: bool,
    refresh: bool,
    retry_until: float,
) -> FinishedImport:
    """Archive an imported PDF, retry the files waiting on its layout, refresh once."""
    from moneybin.services.inbox_service import InboxService

    return InboxService(db, get_settings()).finish_confirmed_import(
        path,
        loaded,
        save_format=save_format,
        time_limit=max(0.0, retry_until - time.monotonic()),
        refresh=refresh,
    )


def _retried_fields(finished: FinishedImport | None) -> dict[str, Any]:
    """The retried files as every import payload names them."""
    if finished is None:
        return {}
    return {
        "retried_files": [
            cast(
                ImportRetriedFile,
                {
                    **retried.wire_fields(),
                    **explanation(retried.diagnosis, retried.choices),
                },
            )
            for retried in finished.files
        ],
        "files_still_waiting": finished.still_waiting,
    }


def _retry_actions(finished: FinishedImport | None) -> list[str]:
    """What is left to do about the retried files."""
    if finished is None:
        return []
    return finished.next_steps(
        get_settings().profile_inbox_dir, lambda path: f"import_files(paths=[{path!r}])"
    )


def _retried_account_count(finished: FinishedImport | None) -> int:
    return sum(len(f.accounts_created) for f in finished.files) if finished else 0


def _batch_file_identity(path: Path) -> tuple[int, int] | Path:
    """Catch hard links and case aliases that survive Path.resolve()."""
    try:
        stat = path.stat()
    except OSError:
        # Missing or unreadable files keep the usual per-file failure.
        return path
    return stat.st_dev, stat.st_ino


def _route_account_bindings(
    paths: list[str], validated: list[Path], by_path: dict[str, dict[str, str]]
) -> dict[Path, dict[str, str]]:
    """Reject ambiguous routes before the first file can commit."""
    identities = {_batch_file_identity(path) for path in validated}
    if len(set(validated)) != len(paths) or len(identities) != len(paths):
        raise UserError(
            "List each file only once when using account_bindings_by_path. "
            "Remove duplicate paths and aliases.",
            code=error_codes.INFRA_INVALID_INPUT,
        )
    # Match the caller's spelling or the path returned by the gate. Resolving
    # a bare filename against the server's working directory can pick a twin.
    requested = dict(zip(paths, validated, strict=True))
    requested.update({str(path): path for path in validated})
    routed: dict[Path, dict[str, str]] = {}
    for key, bindings in by_path.items():
        path = requested.get(key)
        if path is None or path in routed:
            raise UserError(
                "Each account_bindings_by_path key must name a different file "
                "in paths. Use the full path from data.files[].path.",
                code=error_codes.INFRA_INVALID_INPUT,
            )
        if any(not re.fullmatch(r"@(?:0|[1-9][0-9]*)", ref) for ref in bindings):
            raise UserError(
                "Key each account_bindings_by_path answer by the file's "
                "proposal_ref (for example, @0).",
                code=error_codes.INFRA_INVALID_INPUT,
            )
        routed[path] = bindings
    return routed


def _import_batch(
    paths: list[str],
    refresh: bool = True,
    force: bool = False,
    account_bindings: dict[str, str] | None = None,
    account_metadata: dict[str, dict[str, str]] | None = None,
    account_bindings_by_path: dict[str, dict[str, str]] | None = None,
) -> ResponseEnvelope[ImportFilesPayload]:
    """Import one or more financial data files into MoneyBin.

    Supported formats (auto-detected by extension):
      - .ofx / .qfx / .qbo -- OFX/Quicken bank statements
      - .csv / .tsv / .xlsx / .parquet / .feather -- tabular transaction exports

    Per-file failures do not abort the batch. The post-load refresh pipeline
    (matching + SQLMesh apply + categorization) runs once at end of batch by
    default; pass refresh=False to defer. A PDF needing AI help stops with an
    ``ai_assistance`` confirmation and releases nothing; ``import_files``
    obtains consent and stages it separately.

    Args:
        paths: One or more absolute file paths to import. Each path must
            be within the user's home directory.
        refresh: Run the refresh pipeline once after the batch completes.
            Defaults to True. Pass False to import without refreshing core
            tables; the transforms_pending signal in system_status will
            indicate the pending state, and a later refresh_run or
            refresh call will catch the data up.
        force: If True, re-import files already in the import log.
        account_bindings: Answer to an account_confirmation this tool
            previously returned, mapping each proposal's proposal_ref (e.g.
            "@0" for the file's first source account) to an existing
            account (its name, handle or id), or the literal "new" to mint a fresh account. The
            proposal's source_account_key works too, but it masks in the
            response — bind by ref. Single-path only. This ratifies an account
            identity on any channel, including a tabular file whose column
            mapping is already settled and which therefore stopped only on the
            account gate. Use import_confirm when the same file also needs a
            column mapping ratified.
        account_metadata: Name and settings for accounts this file creates,
            keyed like account_bindings: {"@0": {"account_name": "..."}}. A
            name given here is settled; without one the account takes the
            proposal's suggested_name and is asked about later. Single-path
            only.
        account_bindings_by_path: Map each pending file's path to its own
            proposal_ref answers. Omitted files receive no answers. Do not
            combine with account_bindings or account_metadata.

    Returns:
        Envelope with data containing imported/failed/total counts,
        transforms state, and a "files" list of per-file results.
        Amounts use accounting convention: negative=expense,
        positive=income; transfers exempt. Display currency is set
        in summary.display_currency.
    """
    from moneybin.protocol.import_envelope import mark_total_failure
    from moneybin.services.import_confirmation import ImportConfirmationRequiredError
    from moneybin.services.import_diagnosis import diagnose
    from moneybin.services.import_service import (
        BatchImportResult,
        ImportAttempt,
        ImportService,
        confirmation_file_result,
        failed_file_result,
        imported_file_result,
        outcome_error,
    )

    # Validate all paths upfront so a bad path fails before any service call.
    validated = [_validate_file_path(p) for p in paths]
    if account_bindings_by_path is not None and (
        account_bindings is not None or account_metadata is not None
    ):
        raise UserError(
            "Use account_bindings_by_path on its own, or use account_bindings "
            "and account_metadata for a single file.",
            code=error_codes.INFRA_INVALID_INPUT,
        )
    if (account_bindings or account_metadata) and len(validated) != 1:
        raise UserError(
            "account_bindings and account_metadata require a single path. "
            "Use account_bindings_by_path for batch answers.",
            code=error_codes.INFRA_INVALID_INPUT,
        )
    routed = (
        _route_account_bindings(paths, validated, account_bindings_by_path)
        if account_bindings_by_path is not None
        else {}
    )
    request = ImportRequest(
        force=force,
        account_bindings=account_bindings,
        account_metadata=account_metadata,
    )

    started = time.monotonic()  # before the preflight, which the budget counts
    pdf_bytes = None
    if supports_direct_input() and any(p.suffix.lower() == ".pdf" for p in validated):
        if len(validated) != 1:
            raise UserError(
                "A PDF approval cannot safely retry a batch. Nothing was imported.",
                code=error_codes.MUTATION_CONFIRMATION_REQUIRED,
                hint="Use import_preview for each PDF separately and import_files for other files.",
            )
        if validated[0].exists():  # a missing path gets its row from the import
            # The batch importer reopens each path and may commit siblings. Pin
            # this single file across the disclosure preflight and the actual load.
            try:
                pdf_bytes = _read_pdf_preview_bytes(validated[0])
            except UserError as exc:  # refused before any file row exists
                named = outcome_error(exc, outcome="needs_help") or exc
                why = failed_file_result(str(validated[0]), exc, None).diagnosis
                _explain_error(named, *_unsaved(str(validated[0]), why))
                raise named from exc
            try:
                _import_preview_pdf(validated[0], source_bytes=pdf_bytes)
            except _PdfAIAssistancePendingError as pending:
                try:
                    require_batch_consent()
                except UserError as exc:
                    named = outcome_error(exc, outcome="needs_help") or exc
                    why = pending.proposal.diagnosis or diagnose("unrecognized")
                    _explain_error(named, *_unsaved(str(validated[0]), why))
                    raise named from exc
            except Exception as e:  # the import below reports it per file
                logger.info(f"PDF preflight raised {type(e).__name__}")

    # For single-path batches, call import_file (not import_files) so
    # ImportConfirmationRequiredError bubbles up — the batch variant catches
    # all per-file exceptions and loses the proposal payload.
    #
    # Refresh is run separately (not via import_file's built-in refresh) so a
    # refresh failure after a successful raw load preserves the import_id —
    # the agent needs it to call import_revert on the orphaned-from-core data.
    # The multi-file path has the same structure (see ImportService.import_files).
    finished: FinishedImport | None = None
    if len(validated) == 1:
        transforms_error: str | None = None
        refresh_steps: RefreshStepOutcome | None = None
        transforms_applied = False
        transfers_retired = 0
        # Hold the result BEFORE refresh so a hard exception from _refresh
        # (anything other than the soft refresh_result.applied=False path)
        # still surfaces the import_id to the failure handler — without
        # this, the agent loses the revert handle for the orphaned raw
        # load. The soft-failure path already preserves it via the else
        # branch's transforms_error wiring.
        loaded: ImportResult | None = None
        logged: tuple[ImportOutcome, int] | None = None
        file_path = str(validated[0])
        transforms_duration: float | None = None
        try:
            with get_database(read_only=False) as db:
                attempt = ImportAttempt(db, validated[0])
                try:
                    one = ImportService(db).import_file(
                        validated[0],
                        replace(
                            request,
                            account_bindings=ProposalBindings(routed[validated[0]]),
                        )
                        if routed
                        else request,
                        source_bytes=pdf_bytes,
                        refresh=False,
                        actor_kind="agent",
                        include_unmaterialized_account_candidates=True,
                    )
                except Exception:
                    logged = attempt.logged()  # read while the database is open
                    raise
                loaded = one
                if one.file_type == "pdf":  # not the suffix: OFX can be named .pdf
                    finished = _finish_pdf_import(
                        db,
                        validated[0],
                        one,
                        save_format=request.save_format,
                        refresh=refresh,
                        retry_until=started + _RETRY_BUDGET_SECONDS,
                    )
                    transforms_applied = one.core_tables_rebuilt
                    transfers_retired = one.transfers_retired
                    refresh_steps = one.refresh_steps
                    transforms_error = one.transforms_error
                    transforms_duration = one.transforms_duration_seconds
                # Gate rationale: see ImportResult.needs_refresh.
                elif refresh and one.needs_refresh:
                    from moneybin.orchestration.refresh import refresh as _refresh
                    from moneybin.orchestration.refresh import step_outcome

                    refresh_result = _refresh(db)
                    transforms_applied = refresh_result.applied
                    transfers_retired = refresh_result.transfers_retired
                    # This branch runs its own refresh rather than going
                    # through ImportService, so it has to read the same
                    # best-effort outcomes the service path reads.
                    refresh_steps = step_outcome(refresh_result)
                    transforms_error = refresh_result.error
                    transforms_duration = refresh_result.duration_seconds
        except ImportConfirmationRequiredError as e:
            # Match the multi-file path's shape: a confirmation-required
            # outcome on a single file lands as one entry in batch.per_file
            # with status="confirmation_required" and the proposal in
            # confirmation_payload. Callers parse data.files[i].status
            # regardless of path count.
            batch = BatchImportResult(
                per_file=[confirmation_file_result(file_path, e)],
                transforms_applied=False,
                transforms_duration_seconds=None,
            )
            # Drop through to the shared envelope assembly below — the
            # `actions[]` builder below picks up the per-file
            # confirmation_payload state and surfaces the same
            # `_confirmation_actions` hints the legacy flat envelope had.
        except Exception as e:  # surface as per-file failure
            # Single-file path bypasses BatchImportResult's per-file catch-
            # all, so non-confirmation exceptions (FileNotFoundError,
            # ValueError, schema mismatches, …) would propagate as a
            # generic MCP error envelope and lose the per-file failure
            # shape callers expect. Synthesize the same batch-style
            # failure record the multi-path branch produces.
            failed = failed_file_result(file_path, e, logged)
            if loaded is not None:
                # The rows landed, so only the refresh after them raised: keep
                # the import_id for import_revert and report what the import
                # log records. status stays "failed" because the operation did
                # not complete end to end. An unclassified error here is a
                # refresh failure, not the parse error `mark_total_failure`
                # would otherwise report.
                landed = imported_file_result(file_path, loaded)
                failed = replace(
                    failed,
                    error=_refresh_failure(e),
                    import_id=loaded.import_id,
                    error_code=failed.error_code or error_codes.REFRESH_MODEL_FAILED,
                    outcome=landed.outcome,
                    row_count=landed.row_count,
                    row_kind=landed.row_kind,
                    diagnosis=landed.diagnosis,
                    choices=landed.choices,
                )
            # Log the class name, never the message: a classified message is
            # user-safe but still names the path, and logs stay PII-free.
            logger.warning(f"Import failed for {validated[0]}: {type(e).__name__}")
            batch = BatchImportResult(
                per_file=[failed],
                transforms_applied=False,
                transforms_duration_seconds=None,
            )
        else:
            # Wrap successful single-file result in BatchImportResult shape
            # so the downstream envelope-builder doesn't branch on path count.
            # transforms_error is populated above when refresh ran but failed;
            # the import_id stays attached so the agent can revert the raw
            # load even though core wasn't refreshed.
            batch = BatchImportResult(
                per_file=[imported_file_result(file_path, one)],
                transforms_applied=transforms_applied,
                transforms_duration_seconds=transforms_duration,
                transforms_error=transforms_error,
                transfers_retired=transfers_retired,
                refresh_steps=refresh_steps,
            )
    else:
        with get_database(read_only=False) as db:
            batch = ImportService(db).import_files(
                [str(p) for p in validated],
                request,
                refresh=refresh,
                actor_kind="agent",
                account_bindings_by_path=routed,
            )

    files = [
        ImportPerFileRow(
            path=r.path,
            status=r.status,
            source_type=r.source_type,
            rows_loaded=r.rows_loaded,
            import_id=r.import_id,
            error=r.error,
            error_code=r.error_code,
            hint=r.hint,
            details=r.details,
            sign_correction_suggested=r.sign_correction_suggested,
            sign_assumed=r.sign_assumed,
            sign_override_replayed=r.sign_override_replayed,
            accounts_created=created_account_rows(r.accounts_created),
            confirmation_payload=cast(
                ImportConfirmationPayload | None, r.confirmation_payload
            ),
            outcome=r.outcome,
            row_count=r.row_count,
            row_kind=r.row_kind,
            **explanation(r.diagnosis, r.choices),
        )
        for r in batch.per_file
    ]

    actions: list[str] = []
    # One sign question gets one block, under the first file that asks it.
    payloads = [r.confirmation_payload for r in batch.per_file]
    repeats = repeated_sign_questions(payloads)
    for index, pending in enumerate(batch.per_file):
        if pending.stop is None:
            continue
        if pending.stop.reason == "account_confirmation":
            # The caller adds the retry itself: one covers every file.
            if len(validated) == 1 and (
                waiting := account_question_waiting_sentence(
                    pending.stop, Path(pending.path), save_format=request.save_format
                )
            ):
                actions.append(waiting)
        elif index not in repeats:
            payload = payloads[index] or {}
            if len(validated) == 1:
                names, same_card = _files_waiting_on(
                    payload,
                    Path(pending.path),
                    card=sign_question_card(pending.stop.proposed),
                    save_format=request.save_format,
                )
                waiting = also_waiting_sentence(len(names), same_card=same_card)
            else:
                waiting = files_waiting_sentence(
                    payload.get("files_waiting"), in_inbox=False
                )
            if waiting:
                actions.append(waiting)
            actions.extend(_next_steps(pending.stop, pending.path, request))
    if any(r.sign_correction_suggested for r in batch.per_file):
        actions.append(
            "Sign convention may be inverted for one or more imports — "
            "re-run via CLI with `moneybin import files <path> "
            "--sign negative_is_income` (or another SignConventionType "
            "value) to override. MCP import_files does not accept a "
            "sign parameter today."
        )
    for assumed in (r for r in batch.per_file if r.sign_assumed):
        actions.append(sign_assumed_action(assumed.sign_assumed, assumed.import_id))
    if any(r.sign_override_replayed for r in batch.per_file):
        actions.append(
            "One or more statements took their sign convention from a saved "
            "`--sign` override on that statement format — the credit-card "
            "detector was not consulted, so amounts follow the human's earlier "
            "decision. Tell the user; change it by re-running via CLI with "
            "`moneybin import files <path> --sign <SignConventionType>`."
        )
    if batch.already_imported_count:
        actions.append(
            f"{batch.already_imported_count} file(s) were already imported, so "
            f"there was nothing to do. {_FORCE_ACTION}"
        )
    if minted := accounts_created_action(
        sum(len(r.accounts_created) for r in batch.per_file)
        + _retried_account_count(finished)
    ):
        actions.append(minted)
    actions.extend(_retry_actions(finished))
    if (
        not batch.transforms_applied
        and (
            batch.imported_count > 0
            or (finished is not None and finished.needs_refresh)
        )
        and batch.refresh_steps is None
    ):
        actions.append("Run refresh_run when ready to refresh derived tables")
    if batch.transforms_error:
        actions.append("Refresh failed after import — call refresh_run to retry")
    # Ahead of the routine status hint: an import that folded a duplicate can
    # reverse a transfer the user accepted, and that is the one outcome here
    # they did not ask for.
    if retired := retired_transfers_action(batch.transfers_retired, operation="import"):
        actions.append(retired)
    actions.extend(refresh_rate_gap_hints(batch.refresh_steps))
    if batch.refresh_steps is not None:
        actions.extend(batch.refresh_steps.withheld.agent_hints)
    actions.extend(refresh_investment_hints(batch.refresh_steps))
    actions.append("Use system_status to confirm refreshed counts")

    envelope = build_envelope(
        data=ImportFilesPayload(
            imported_count=batch.imported_count,
            failed_count=batch.failed_count,
            total_count=batch.total_count,
            already_imported_count=batch.already_imported_count,
            transforms_applied=batch.transforms_applied,
            transforms_duration_seconds=batch.transforms_duration_seconds,
            transforms_error=batch.transforms_error,
            files=files,
            transfers_retired=batch.transfers_retired,
            outcome_counts=batch.outcome_counts,
            **_retried_fields(finished),
            **refresh_steps_fields(batch.refresh_steps),
        ),
        actions=actions,
        # `or None` to omit the key when empty, matching `refresh_envelope`.
        recovery_actions=refresh_step_actions(
            batch.refresh_steps, apply_failed=batch.transforms_error is not None
        )
        or None,
    )
    return mark_total_failure(envelope, batch)


def _import_preview_pdf(
    path: Path,
    *,
    source_bytes: bytes | None = None,
    disclosure_consent: DisclosureConsent | None = None,
) -> ResponseEnvelope[dict[str, Any]]:
    """Preview a PDF via ImportService.pdf_preview (deterministic, bridge, or sign).

    Returns a deterministic preview dict, or a ``confirmation_required`` envelope
    carrying the proposed sign inversion, or — only under ``disclosure_consent``
    — the redacted bridge payload (the release writes its audit row, so a
    writable DB is required). A bridge-eligible PDF without consent raises
    ``_PdfAIAssistancePendingError``.
    """
    from moneybin.services.import_confirmation import (
        AIAssistanceRequired,
        BridgePayload,
        ImportConfirmationRequiredError,
        SignConventionProposal,
        confirmation_payload_dict,
    )
    from moneybin.services.import_service import (
        ImportService,
        outcome_fields,
        stop_outcome,
    )

    try:
        with get_database(read_only=False) as db:
            preview = ImportService(db).pdf_preview(
                path,
                source_bytes=source_bytes,
                disclosure_consent=disclosure_consent,
            )
    except ImportConfirmationRequiredError as e:
        proposed = e.outcome.proposed
        if isinstance(proposed, AIAssistanceRequired):
            raise _PdfAIAssistancePendingError(proposed) from e
        if isinstance(proposed, SignConventionProposal):
            # A credit-card statement: every amount's sign is about to be
            # inverted. Serialize the proposal (evidence + printed-vs-recorded
            # samples) so the agent can show the user what the flip does before
            # ratifying it.
            payload = confirmation_payload_dict(e.outcome)
            return build_envelope(
                sensitivity="medium",
                data={
                    "status": "confirmation_required",
                    "channel": e.outcome.channel,
                    "file": path.name,
                    "tier": e.outcome.confidence.tier,
                    "score": e.outcome.confidence.score,
                    "reason": e.outcome.reason,
                    "error_message": e.outcome.error_message,
                    "sign_convention": payload["sign_convention"],
                    "sign_prior_convention": payload["sign_prior_convention"],
                    "sign_evidence": payload["sign_evidence"],
                    "sign_sample_rows": payload["sign_sample_rows"],
                    "sign_positive_row_count": payload["sign_positive_row_count"],
                    "sign_negative_row_count": payload["sign_negative_row_count"],
                    **outcome_fields(stop_outcome(e.outcome)),
                },
                actions=_next_steps(e.outcome, str(path), ImportRequest()),
            )
        # Otherwise pdf_preview released a BridgePayload under consent. Content
        # without a consent is a contract break: fail closed, never forward it.
        if not isinstance(proposed, BridgePayload) or disclosure_consent is None:
            raise RuntimeError(
                "pdf_preview may release a BridgePayload only under consent, got "
                f"{type(proposed).__name__}"
            ) from e
        bridge_payload = proposed.payload
        return build_envelope(
            sensitivity="medium",
            data={
                "status": "confirmation_required",
                "channel": e.outcome.channel,
                "file": path.name,
                "tier": e.outcome.confidence.tier,
                "score": e.outcome.confidence.score,
                "reason": e.outcome.reason,
                "bridge_payload": bridge_payload,
                **outcome_fields(stop_outcome(e.outcome)),
            },
            actions=[_bridge_confirm_action(payload_ref="bridge_payload")],
        )

    return build_envelope(
        sensitivity="medium",
        data={
            "status": "preview",
            "file": preview.file_path,
            "channel": "pdf",
            "deterministic": preview.deterministic,
            "decision_reason": preview.decision_reason,
            "confidence": preview.confidence,
            "fingerprint": preview.fingerprint,
            **outcome_fields(preview.outcome, preview.row_count),
        },
        actions=(
            ["Use import_files to import this PDF (loads to transactions)."]
            if preview.deterministic
            else [
                "This PDF does not look like a statement; import_files will store "
                "its tables as they are (raw.pdf_<alias>), not as transactions."
            ]
        ),
    )


def _import_preview_tabular(
    path: Path,
    *,
    source_bytes: bytes,
    request: ImportRequest,
) -> tuple[ResponseEnvelope[ImportPreviewPayload], ReviewedTabularPlan]:
    """Preview the import and return the plan that confirming it replays."""
    from moneybin.services.import_confirmation import disputed_row_fields
    from moneybin.services.import_diagnosis import attach_diagnosis, attached_diagnosis
    from moneybin.services.import_next_steps import date_format_step
    from moneybin.services.import_service import (
        outcome_fields,
        preview_tabular_import,
        unloadable_plan_question,
    )

    try:
        previewed = preview_tabular_import(
            path,
            request,
            source_bytes=source_bytes,
            actor_kind="agent",  # as import_files runs it
        )
    except ValueError as e:
        error = _preview_error(e)
        if (known := attached_diagnosis(e)) is not None:
            attach_diagnosis(error, known)
        raise error from e
    stop = previewed.confirmation
    if stop is not None and stop.reason == "validation_failure":
        raise UserError(
            stop.error_message, code=error_codes.IMPORT_PREVIEW_MAPPING_INVALID
        )
    plan = previewed.plan
    result = previewed.read.result
    question = unloadable_plan_question(plan, previewed.proposal)
    if not len(result.df):
        actions = ["No data rows were found; check the file or export it again."]
    elif question is not None:
        # Confirming would only be refused, so name the correction instead.
        actions = _next_steps(question, str(path), request, preview_id=_PENDING_ID)
    elif (
        previewed.diagnosis is not None
        and previewed.diagnosis.reason == "date_format_mismatch"
    ):
        wrong_format = "This date format does not read the date column. Name another"
        actions = [date_format_step(str(path), request, wrong_format).line()]
    else:
        actions = [
            f"Use import_confirm(preview_id={_PENDING_ID!r}) before the preview "
            "expires."
        ]
        if stop is not None and stop.reason == "header_position_ambiguous":
            actions += _next_steps(stop, str(path), request, preview_id=_PENDING_ID)
    if result.other_sheets:
        actions.append(
            "Only data.sheet was read. To import one of data.other_sheets, call "
            "import_preview again with sheet=<name>."
        )
    if previewed.diagnosis is not None:
        actions.append(choose_action("data"))
    response = build_envelope(
        data=ImportPreviewPayload(
            file=path.name,
            format=ImportFormatInfoPayload(
                file_type=plan.file_type,
                delimiter=plan.delimiter,
                encoding=plan.encoding,
                file_size_bytes=plan.file_size,
            ),
            mapping=plan.field_mapping,
            confidence=plan.confidence,
            date_format=plan.date_format,
            number_format=plan.number_format,
            sign_convention=plan.sign_convention,
            is_multi_account=plan.is_multi_account,
            unmapped_columns=sorted(previewed.proposal.unmapped_columns),
            flagged_fields=plan.flagged_fields,
            sample_values=previewed.proposal.samples,
            rows_read=len(result.df),
            rows_skipped_trailing=plan.rows_skipped_trailing,
            skip_rows=plan.skip_rows,
            has_header=plan.has_header,
            rows_in_file=plan.rows_in_file,
            sheet=result.sheet_read,
            other_sheets=result.other_sheets,
            **outcome_fields(previewed.outcome, previewed.importable_rows),
            header_position_ambiguous=plan.header_position_ambiguous,
            # DataClass.DESCRIPTION drives sensitivity-tier classification only
            # (privacy/redaction.py's _TRANSFORMS maps it to _passthrough), not
            # value masking — so this field needs its own selection pass.
            # field_mapping is the FINAL mapping here (the render above
            # already used it), so the disputed row reflects what imports.
            header_position_ambiguous_rows=disputed_row_fields(
                result.header_position_ambiguous_rows,
                result.header_position_ambiguous_header_cells,
                plan.field_mapping,
            ),
            **explanation(*_unsaved(str(path), previewed.diagnosis)),
        ),
        # Consistent with the PDF branches; the @mcp_tool decorator also stamps
        # medium from ImportPreviewPayload (sample_values is row-level content).
        sensitivity="medium",
        actions=actions,
    )
    return response, plan


def _file_identity(path: Path) -> tuple[str, int]:
    """Return the immutable content identity bound into an import preview."""
    return file_sha256(path), path.stat().st_size


def _bytes_identity(source_bytes: bytes) -> tuple[str, int]:
    """Return the exact identity of an already materialized source object."""
    return hashlib.sha256(source_bytes).hexdigest(), len(source_bytes)


def _read_tabular_preview_bytes(path: Path) -> bytes:
    """Enforce the tabular size limit before materializing one exact snapshot."""
    from moneybin.services.tabular_preparation import read_tabular_source

    try:
        return read_tabular_source(path)
    except ValueError as exc:
        raise _preview_error(exc) from exc


def _preview_error(exc: ValueError) -> UserError:
    """A preview's refusal of a file, with no text from it."""
    from moneybin.services.import_service import import_error

    classified = import_error(exc)
    assert classified is not None  # noqa: S101  # every ValueError classifies
    return UserError(classified.message, code=error_codes.IMPORT_PREVIEW_ERROR)


def _read_pdf_preview_bytes(path: Path) -> bytes:
    """Enforce the PDF snapshot limit before materializing one exact object."""
    from moneybin.config import get_settings

    file_size = path.stat().st_size
    limit_mb = get_settings().import_.pdf_preview_size_limit_mb
    if file_size > limit_mb * 1024 * 1024:
        size_mb = file_size / (1024 * 1024)
        raise UserError(
            f"PDF is {size_mb:.1f} MB, exceeding the configured "
            f"{limit_mb} MB preview limit.",
            code=error_codes.IMPORT_PREVIEW_ERROR,
        )

    with path.open("rb") as handle:
        source_bytes = handle.read(file_size + 1)
    if len(source_bytes) != file_size:
        raise UserError(
            "The file changed while MoneyBin was preparing its preview. Retry.",
            code=error_codes.IMPORT_PREVIEW_CHANGED,
        )
    return source_bytes


def _preview_window() -> tuple[datetime, datetime]:
    """Issue time and expiry for a staged preview."""
    issued_at = datetime.now(UTC)
    return issued_at, issued_at + timedelta(
        seconds=get_settings().mcp.confirmation_ttl_seconds
    )


def _persist_staged_preview[P: BaseModel](
    path: Path,
    *,
    source_bytes: bytes,
    payload: P,
    actions: list[str],
    reviewed_plan: dict[str, Any] | None,
    request: ImportRequest,
    issued_at: datetime,
    expires_at: datetime,
) -> tuple[P, str]:
    """Redact and persist a staged preview; return it with its real preview_id."""
    from moneybin.repositories.import_previews_repo import ImportPreviewsRepo

    sha256, size = _bytes_identity(source_bytes)
    redacted_payload: P = redact_typed(payload, None)
    persisted_data = redacted_payload.model_dump(
        mode="json",
        exclude={"preview_id", "expires_at"},
    )
    snapshot: dict[str, Any] = {
        "data": persisted_data,
        "actions": actions,
        "sensitivity": classify(type(payload)).sensitivity,
        "plan": reviewed_plan,
    }
    # Retain explicit intent for fresh-preview recovery, without inferring
    # it from the resolved plan.
    options = {
        "omit_fields": sorted(request.omitted_fields),
        "mapping": request.overrides,
        "sheet": request.sheet,
        "date_format": request.date_format,
        "number_format": request.number_format,
    }
    snapshot.update({name: value for name, value in options.items() if value})
    channel: Literal["tabular", "pdf", "ofx"] = (
        "pdf" if path.suffix.lower() == ".pdf" else "tabular"
    )
    with get_database(read_only=False) as db:
        repo = ImportPreviewsRepo(db)
        repo.purge_expired(now=issued_at, actor="system")
        preview_id = repo.issue(
            file_path=str(path),
            file_sha256=sha256,
            file_size_bytes=size,
            channel=channel,
            source_bytes=source_bytes,
            snapshot=snapshot,
            issued_at=issued_at,
            expires_at=expires_at,
            actor="mcp",
        )
    return redacted_payload.model_copy(update={"preview_id": preview_id}), preview_id


@dataclass(frozen=True)
class _NotStaged:
    """Why a consented PDF released nothing; ``reason`` completes "<path> ..."."""

    reason: str


_CHANGED_AFTER_CONSENT = (
    "changed after the person consented; nothing from it was sent. Call "
    "import_files again to ask about the current file."
)


def _stage_pdf_bridge_preview(
    path: Path, *, consent: DisclosureConsent, file_sha256: str
) -> ImportPdfBridgePreviewPayload | _NotStaged:
    """Release one consented PDF and stage it for import_confirm.

    Reads the bytes once; the service releases them only if the consent covers
    their digest. ``file_sha256`` is the file the import read: a remembered
    consent covers any bytes, but the result explains only that file. Returns
    ``_NotStaged`` when nothing was released.
    """
    try:
        source_bytes = _read_pdf_preview_bytes(path)
        if _bytes_identity(source_bytes)[0] != file_sha256:
            return _NotStaged(_CHANGED_AFTER_CONSENT)
        response = _import_preview_pdf(
            path, source_bytes=source_bytes, disclosure_consent=consent
        )
    except _PdfAIAssistancePendingError:
        # The consent does not cover these bytes.
        return _NotStaged(_CHANGED_AFTER_CONSENT)
    except UserError as err:
        if err.code == error_codes.IMPORT_PREVIEW_CHANGED:
            return _NotStaged(_CHANGED_AFTER_CONSENT)
        hint = f" {err.hint}" if err.hint else ""
        return _NotStaged(
            f"could not be prepared after the person consented ({err.code}: "
            f"{err.message}); nothing from it was sent.{hint}"
        )
    wire = TypeAdapter(dict[str, Any]).validate_json(response.to_json())
    data = TypeAdapter(dict[str, Any]).validate_python(wire["data"])
    if data.get("status") != "confirmation_required" or "bridge_payload" not in data:
        return _NotStaged(
            "no longer needs AI help after the person consented; nothing from it "
            "was sent. Call import_files again to import it."
        )
    issued_at, expires_at = _preview_window()
    payload = ImportPdfBridgePreviewPayload(
        **data, preview_id="pending", expires_at=format_utc(expires_at)
    )
    staged, _preview_id = _persist_staged_preview(
        path,
        source_bytes=source_bytes,
        payload=payload,
        actions=[_bridge_confirm_action(payload_ref="data.bridge_payload")],
        reviewed_plan=None,
        request=ImportRequest(),
        issued_at=issued_at,
        expires_at=expires_at,
    )
    return staged


@mcp_tool(
    read_only=False,
    idempotent=False,
    dynamic_classification=True,
    maximum_sensitivity=Sensitivity.CRITICAL,
)
async def import_preview(
    file_path: str,
    mapping: dict[str, str] | None = None,
    omit_fields: list[str] | None = None,
    confirmation_token: str | None = None,
    sheet: str | None = None,
    date_format: str | None = None,
    number_format: NumberFormatType | None = None,
) -> ResponseEnvelope[ImportPreviewCoarsePayload]:
    """Persist a complete staged-import preview for one exact file snapshot.

    ``mapping`` is a partial field->column override for tabular files —
    supply only the destination fields being corrected; the rest fall back to
    the detected proposal. Unrecognized destination fields or absent source
    columns raise. Staged previews are immutable, so a mapping correction is
    made here, at preview time, never at ``import_confirm``.
    ``omit_fields`` suppresses optional tabular destinations before detection;
    required destinations and conflicts with ``mapping`` are refused.
    ``sheet``, ``date_format`` and ``number_format`` decide how a tabular file
    is read; the stored plan replays them, so ``import_confirm`` takes none.
    A PDF that needs AI help returns a content-free ``ai_assistance_required``
    result first; ``confirmation_token`` carries the person's relayed one-time
    consent back (pdf-disclosure-consent.md).
    """
    from moneybin.services.import_diagnosis import attach_diagnosis, diagnose
    from moneybin.services.import_service import (
        preview_outcome_errors,
        require_previewable,
        would_import,
    )

    with _explaining_refusals(preview_outcome_errors()):
        path = _validate_file_path(file_path)
    with _explaining_errors(str(path), preview_outcome_errors()):
        await asyncio.to_thread(require_previewable, path)
    response: ResponseEnvelope[ImportPreviewPayload] | ResponseEnvelope[dict[str, Any]]
    reviewed_plan: dict[str, Any] | None = None
    disclosure_notice: str | None = None
    request = ImportRequest(
        overrides=mapping,
        omitted_fields=frozenset(omit_fields or ()),
        sheet=sheet,
        date_format=date_format,
        number_format=number_format,
    )
    with _explaining_errors(str(path), preview_outcome_errors()):
        if path.suffix.lower() == ".pdf":
            if request != ImportRequest():
                raise UserError(
                    "mapping, omit_fields, sheet, date_format and number_format are "
                    "valid only for a tabular preview. A PDF has no columns to map "
                    "and no sheets.",
                    code=error_codes.IMPORT_PREVIEW_CHANNEL_CONFLICT,
                )
            source_bytes = await asyncio.to_thread(_read_pdf_preview_bytes, path)
            try:
                response = await asyncio.to_thread(
                    _import_preview_pdf, path, source_bytes=source_bytes
                )
            except _PdfAIAssistancePendingError as pending:
                diagnosis = pending.proposal.diagnosis or diagnose("unrecognized")
                try:
                    obtained = await obtain_disclosure_consent(
                        pending=[replace(pending.proposal, file_path=file_path)],
                        confirmation_token=confirmation_token,
                        tool="import_preview",
                        reasons=diagnosis.summary,
                    )
                except UserError as refused:  # the file still needs help
                    attach_diagnosis(refused, diagnosis)
                    raise
                except DisclosureConsentPendingError as needed:
                    explained = explanation(*_unsaved(str(path), diagnosis))
                    explained["choices"] = _ai_help_calls(
                        explained["choices"], needed.call
                    )
                    return cast(
                        ResponseEnvelope[ImportPreviewCoarsePayload],
                        build_envelope(
                            data=ImportAIAssistanceRequiredPayload(
                                consent_request=cast(
                                    ImportConsentRequest, needed.consent_request
                                ),
                                **explained,
                            ),
                            actions=[
                                *needed.actions,
                                choose_action("data"),
                                would_import("needs_help"),
                            ],
                        ),
                    )
                # Same snapshot bytes as the consented call: content matches the binding.
                try:
                    response = await asyncio.to_thread(
                        _import_preview_pdf,
                        path,
                        source_bytes=source_bytes,
                        disclosure_consent=obtained.consent,
                    )
                except Exception:
                    await settle_after_error(obtained)
                    raise
                # The yes is always audited; remembering waits for a real release.
                released = "bridge_payload" in response.data
                await asyncio.to_thread(
                    settle_disclosure_consent, obtained, released=released
                )
                if released:
                    response.data["diagnosis"] = diagnosis.to_dict()
                disclosure_notice = obtained.notice
        else:
            if confirmation_token is not None:
                raise UserError(
                    "confirmation_token applies only to a PDF that needs AI assistance.",
                    code=error_codes.MUTATION_INVALID_INPUT,
                )
            source_bytes, response, reviewed_plan = await asyncio.to_thread(
                _prepare_tabular_preview_response,
                path,
                request=request,
            )
    require_no_pending_input()
    return await asyncio.to_thread(
        _stage_preview,
        path,
        file_path=file_path,
        response=response,
        source_bytes=source_bytes,
        reviewed_plan=reviewed_plan,
        request=request,
        disclosure_notice=disclosure_notice,
    )


def _prepare_tabular_preview_response(
    path: Path,
    *,
    request: ImportRequest,
) -> tuple[bytes, ResponseEnvelope[ImportPreviewPayload], dict[str, Any]]:
    """Read one tabular snapshot and build its preview; blocking, run off the loop."""
    source_bytes = _read_tabular_preview_bytes(path)
    response, plan = _import_preview_tabular(
        path, source_bytes=source_bytes, request=request
    )
    return source_bytes, response, plan.to_dict()


def _stage_preview(
    path: Path,
    *,
    file_path: str,
    response: ResponseEnvelope[ImportPreviewPayload] | ResponseEnvelope[dict[str, Any]],
    source_bytes: bytes,
    reviewed_plan: dict[str, Any] | None,
    request: ImportRequest,
    disclosure_notice: str | None,
) -> ResponseEnvelope[ImportPreviewCoarsePayload]:
    """Shape and persist the staged preview; blocking, run off the loop."""
    issued_at, expires_at = _preview_window()
    wire = TypeAdapter(dict[str, Any]).validate_json(response.to_json())
    data = TypeAdapter(dict[str, Any]).validate_python(wire["data"])
    pending_id = "pending"
    expires_wire = format_utc(expires_at)
    from moneybin.services.import_service import would_import

    if isinstance(response.data, ImportPreviewPayload):
        payload: ImportPreviewCoarsePayload = ImportTabularPreviewCoarsePayload(
            **data,
            preview_id=pending_id,
            expires_at=expires_wire,
        )
        actions = list(response.actions)
    elif data.get("status") == "confirmation_required" and "bridge_payload" in data:
        payload = ImportPdfBridgePreviewPayload(
            **data,
            preview_id=pending_id,
            expires_at=expires_wire,
        )
        actions = [
            "Use import_confirm(preview_id=..., bridge_response={...}) before "
            "the preview expires.",
        ]
    elif data.get("reason") == "sign_convention":
        payload = ImportPdfSignPreviewPayload(
            **data,
            preview_id=pending_id,
            expires_at=expires_wire,
        )
        actions = [
            "Use import_confirm(preview_id=...) before the preview expires; "
            "MoneyBin prompts the person or asks you to relay their decision.",
        ]
    else:
        payload = ImportPdfDirectPreviewPayload(
            **data,
            kind=(
                "pdf_deterministic" if bool(data.get("deterministic")) else "pdf_seed"
            ),
            preview_id=pending_id,
            expires_at=expires_wire,
        )
        actions = list(response.actions)
    final_payload, preview_id = _persist_staged_preview(
        path,
        source_bytes=source_bytes,
        payload=payload,
        actions=actions,
        reviewed_plan=reviewed_plan,
        request=request,
        issued_at=issued_at,
        expires_at=expires_at,
    )
    if isinstance(final_payload, ImportTabularPreviewCoarsePayload):
        actions = [action.replace(_PENDING_ID, preview_id) for action in actions]
    elif isinstance(final_payload, ImportPdfBridgePreviewPayload):
        actions = [
            *([disclosure_notice] if disclosure_notice else []),
            _bridge_confirm_action(payload_ref="data.bridge_payload"),
            f"Use import_confirm(preview_id='{preview_id}', "
            "bridge_response={...}) before the preview expires.",
        ]
    elif isinstance(final_payload, ImportPdfSignPreviewPayload):
        actions = [
            f"Use import_confirm(preview_id='{preview_id}') before the preview "
            "expires. MoneyBin prompts the person or asks you to relay their decision.",
        ]
    return cast(
        ResponseEnvelope[ImportPreviewCoarsePayload],
        build_envelope(
            data=final_payload,
            actions=[
                *actions,
                would_import(
                    cast("ImportOutcome", data["outcome"]), int(data["row_count"])
                ),
            ],
        ),
    )


# Why a table and not f"revert_{status}": a code built from a runtime value is
# invisible to TestWireCodes (an f-string is an ast.JoinedStr, not a literal),
# so four undeclared codes reached agents unnoticed. An unknown status falls
# back to a declared code rather than minting one.
_REVERT_FAILURE_CODES = {
    "not_found": error_codes.IMPORT_REVERT_NOT_FOUND,
    "already_reverted": error_codes.IMPORT_REVERT_ALREADY_REVERTED,
    "unsupported": error_codes.IMPORT_REVERT_UNSUPPORTED,
    "superseded": error_codes.IMPORT_REVERT_SUPERSEDED,
}


def _revert_failure_envelope(
    result: dict[str, str | int],
) -> ResponseEnvelope[ImportRevertPayload]:
    """Return the error envelope for one non-revertable outcome."""
    status = result.get("status")
    return build_error_envelope(
        error=UserError(
            str(result.get("reason") or f"Cannot revert (status={status})"),
            code=_REVERT_FAILURE_CODES.get(
                str(status), error_codes.IMPORT_REVERT_UNSUPPORTED
            ),
        )
    )


def _import_revert_binding(plan: ImportRevertPlan) -> ConfirmationBinding:
    """Bind reversion approval to one import batch's exact live row counts."""
    return ConfirmationBinding(
        arguments={
            "operation": "revert_import",
            "import_id": plan.import_id,
            "outcome": plan.outcome,
            "source_type": plan.source_type,
            "rows_to_delete": plan.rows_to_delete,
        },
        resolved_ids=(plan.import_id, *plan.security_link_ids),
        actor="mcp",
        profile=get_settings().profile,
        authorization_context="local-profile",
        operation_kind="import_revert",
        blast_radius=plan.blast_radius,
    )


async def _revert_import(
    import_id: str,
    *,
    confirmation_token: str | None,
) -> ResponseEnvelope[ImportRevertPayload]:
    """Undo an import batch by deleting all rows it produced.

    Looks up source_type from app.import_log and deletes rows tagged with
    import_id from the matching raw tables (raw.tabular_* or raw.ofx_*).
    Updates the import_log row's status to 'reverted'.

    The deletion destroys the only copy of those rows and has no audited undo,
    so it is gated on a payload-bound confirmation. Outcomes that would delete
    nothing return their error without prompting — no confirmation is asked for
    a no-op.

    Args:
        import_id: UUID of the import batch to revert. Get it from
            import_files's response or from import_status.
        confirmation_token: Opaque token from a prior
            ``mutation_confirmation_required`` refusal, for clients that cannot
            elicit.
    """
    from moneybin.services.import_service import ImportService

    with get_database(read_only=True) as db:
        plan = ImportService(db).plan_revert(import_id)
    if not plan.revertable:
        return _revert_failure_envelope(plan.as_result())

    grant: ConfirmationGrant = await grant_confirmation_or_raise(
        binding=_import_revert_binding(plan) if confirmation_token is None else None,
        message=(
            f"Permanently delete {plan.rows_to_delete} raw row(s) from import "
            f"{import_id[:8]}...? This destroys the only copy of that data and "
            "cannot be undone — there is no system_audit_undo for a reversion."
        ),
        confirmation_token=confirmation_token,
    )

    with get_database(read_only=False) as db:
        result = ImportService(db).revert_confirmed(
            import_id,
            verify=lambda live: grant.verify(_import_revert_binding(live)),
            actor="mcp",
        )
    if result.get("status") != "reverted":
        return _revert_failure_envelope(result)
    return build_envelope(
        data=ImportRevertPayload(
            import_id=import_id,
            status="reverted",
            rows_deleted=int(result["rows_deleted"])
            if "rows_deleted" in result
            else None,
        ),
        actions=[
            "Use import_status to confirm the batch shows status='reverted'",
            f"Use import_status(sections=['imports'], import_id='{import_id}') "
            "to verify the reverted state.",
        ],
    )


def _saved_format_delete_binding(
    plan: SavedFormatDeletePlan,
) -> ConfirmationBinding:
    """Bind deletion approval to one saved format's exact live row state."""
    return ConfirmationBinding(
        arguments={
            "operation": "delete_saved_format",
            "format_name": plan.format_name,
            "state_sha256": plan.state_sha256,
        },
        resolved_ids=(plan.format_name,),
        actor="mcp",
        profile=get_settings().profile,
        authorization_context="local-profile",
        operation_kind="saved_format_delete",
        blast_radius=plan.blast_radius,
    )


async def _delete_saved_format(
    format_name: str,
    *,
    confirmation_token: str | None,
) -> ResponseEnvelope[ImportSavedFormatDeletePayload]:
    """Confirm and audit-delete one exact user-saved tabular format."""
    from moneybin.services.import_service import ImportService

    with get_database(read_only=True) as db:
        plan = ImportService(db).plan_saved_format_delete(format_name)
    binding = _saved_format_delete_binding(plan)
    grant: ConfirmationGrant = await grant_confirmation_or_raise(
        binding=binding if confirmation_token is None else None,
        message=(
            f"Delete the exact saved import format {format_name!r}? "
            "The audited row can be restored with "
            "system_audit_undo(operation_id)."
        ),
        confirmation_token=confirmation_token,
    )
    with get_database(read_only=False) as db:
        operation_id = ImportService(db).delete_saved_format_confirmed(
            format_name,
            actor="mcp",
            verify=lambda live: grant.verify(_saved_format_delete_binding(live)),
        )
    return build_envelope(
        data=ImportSavedFormatDeletePayload(
            format_name=format_name,
            status="deleted",
            operation_id=operation_id,
        ),
        actions=["Use import_status(sections=['formats']) to verify the format list."],
        recovery_actions=[
            RecoveryAction(
                tool="system_audit",
                arguments={"view": "detail", "operation_id": operation_id},
                rationale="Inspect the exact saved-format deletion and undoability.",
                confidence="suggested",
                idempotent=True,
            ),
            RecoveryAction(
                tool="system_audit_undo",
                arguments={"operation_id": operation_id},
                rationale="Restore the audited saved-format row.",
                confidence="certain",
                idempotent=False,
            ),
        ],
    )


def _import_formats() -> list[ImportFormatEntry]:
    """List all available import formats (tabular + PDF, built-in and user-saved).

    One ``formats`` list carries both kinds, told apart by each row's ``type``
    field: ``tabular`` rows (CSV/Excel/etc.) carry column mappings, sign
    convention, and header signature; ``pdf`` rows (Phase 2a) carry
    auto-derived recipes keyed by layout fingerprint — institution, document
    kind, routing target, and replay statistics. Filter by ``type`` to narrow.
    Use ``import_preview`` to test a tabular format against a specific file.
    """
    from moneybin.migrations import MigrationRestartRequiredError
    from moneybin.services.import_service import ImportService

    pdf_format_rows: list[ImportFormatEntry] = []
    # `list_formats` hands back the built-ins as a mapping; only membership is
    # read, so the widest type that admits both it and the fallback set.
    builtin: Container[str] = frozenset()
    try:
        with get_database(read_only=True) as db:
            formats, builtin, pdf_formats = ImportService(db).list_formats()
            pdf_format_rows = [pdf_format_row(pf) for pf in pdf_formats]
    except MigrationRestartRequiredError:
        # Built-ins alone would hide the restart this server needs.
        raise
    except Exception:
        from moneybin.extractors.tabular.formats import (
            load_builtin_formats,
        )

        formats = load_builtin_formats()
        builtin = set(formats)

    rows: list[ImportFormatEntry] = [
        tabular_format_row(fmt, builtin=builtin)
        for fmt in sorted(formats.values(), key=lambda f: f.name)
    ]
    rows.extend(pdf_format_rows)
    return rows


def _check_import_status_position(position: KeysetPosition) -> KeysetPosition:
    """Validate one imports-view position and canonicalize its timestamps."""
    # Validates arity first, so the indexing below is safe. The third key
    # element is the frozen imports-section total rather than a sort
    # column; a cursor whose two totals disagree is rejected outright
    # below, so it never reaches a page having steered the comparison.
    validate_keyset_shape(position, key_types=(str, str, int))
    if (
        not position.snapshot[1]
        or not position.after[1]
        or position.snapshot[2] != position.after[2]
        or cast(int, position.snapshot[2]) < 0
        or cast(int, position.snapshot[2]) > position.total
    ):
        raise ValueError("invalid import keyset shape")
    # Canonicalize before ordering: two valid ISO spellings of one instant
    # do not sort against each other the way the timestamps do, so a
    # forged pair mixing them would otherwise pass the guard inverted.
    canonical = KeysetPosition(
        snapshot=(
            canonical_iso_timestamp(cast(str, position.snapshot[0])),
            position.snapshot[1],
            position.snapshot[2],
        ),
        after=(
            canonical_iso_timestamp(cast(str, position.after[0])),
            position.after[1],
            position.after[2],
        ),
        total=position.total,
    )
    reject_inverted_keyset(canonical, _IMPORT_KEY_DIRECTIONS)
    return canonical


def _import_status_position(
    cursor: str | None,
    *,
    sections: list[Literal["imports", "formats", "inbox"]],
) -> KeysetPosition | None:
    """Decode and type-check one imports-view keyset before data access."""
    return read_cursor(
        cursor,
        namespace="import_status.imports",
        scope={"import_id": None, "sections": sections, "temporal_contract": 2},
        invalid=UserError(
            "Invalid import pagination cursor. Restart pagination without a cursor.",
            code=error_codes.IMPORT_CURSOR_INVALID,
        ),
        check=_check_import_status_position,
    )


@mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.MEDIUM)
def import_status(
    sections: list[Literal["imports", "formats", "inbox"]] | None = None,
    import_id: str | None = None,
    limit: Annotated[int, Field(strict=True, ge=1, le=200)] = 100,
    cursor: str | None = None,
) -> ResponseEnvelope[ImportStatusCoarsePayload]:
    """Return selected import history, format, and inbox status sections."""
    supplied: list[Literal["imports", "formats", "inbox"]] = (
        ["imports", "formats", "inbox"] if sections is None else sections
    )
    if not supplied:
        raise UserError(
            "At least one import status section is required.",
            code=error_codes.IMPORT_SECTIONS_REQUIRED,
        )
    if len(set(supplied)) != len(supplied):
        raise UserError(
            "Import status sections must not contain duplicates.",
            code=error_codes.IMPORT_SECTIONS_DUPLICATE,
        )
    requested: list[Literal["imports", "formats", "inbox"]] = [
        section for section in _IMPORT_STATUS_SECTION_ORDER if section in supplied
    ]
    if import_id is not None and requested != ["imports"]:
        raise UserError(
            "import_id is valid only when imports is the sole section.",
            code=error_codes.IMPORT_ID_NOT_ALLOWED,
        )
    if import_id is not None and (limit != 100 or cursor is not None):
        raise UserError(
            "A single import lookup does not accept pagination overrides.",
            code=error_codes.IMPORT_PAGINATION_NOT_ALLOWED,
        )
    if "imports" not in requested and (limit != 100 or cursor is not None):
        raise UserError(
            "Pagination is valid only when imports is selected.",
            code=error_codes.IMPORT_PAGINATION_NOT_ALLOWED,
        )

    position = (
        _import_status_position(cursor, sections=requested)
        if import_id is None and "imports" in requested
        else None
    )
    selected: list[
        ImportStatusImportsSection
        | ImportStatusFormatsSection
        | ImportStatusInboxSection
    ] = []
    total_count = 0
    returned_count = 0
    next_cursor: str | None = None
    pending_cursor: tuple[tuple[str, str, int], tuple[str, str, int]] | None = None
    actions: list[str] = []

    for section in requested:
        if section == "imports":
            from moneybin.services.import_service import ImportService

            with get_database(read_only=True) as db:
                import_service = ImportService(db)
                if import_id is not None:
                    records = import_service.get_import_history(
                        limit=1,
                        import_id=import_id,
                    )
                    count = len(records)
                    page = None
                else:
                    page = import_service.get_import_history_page(
                        limit=limit,
                        snapshot_started_at=(
                            cast(str, position.snapshot[0])
                            if position is not None
                            else None
                        ),
                        snapshot_import_id=(
                            cast(str, position.snapshot[1])
                            if position is not None
                            else None
                        ),
                        after_started_at=(
                            cast(str, position.after[0])
                            if position is not None
                            else None
                        ),
                        after_import_id=(
                            cast(str, position.after[1])
                            if position is not None
                            else None
                        ),
                        snapshot_total=(
                            cast(int, position.snapshot[2])
                            if position is not None
                            else None
                        ),
                    )
                    records = page.records
                    count = page.total_count
            selected.append(ImportStatusImportsSection(records=records))
            total_count += count
            returned_count += len(records)
            if import_id is None and page is not None and page.has_more:
                if (
                    not records
                    or page.snapshot_started_at is None
                    or page.snapshot_import_id is None
                ):
                    raise RuntimeError("non-empty import snapshot is missing its head")
                last = records[-1]
                pending_cursor = (
                    (
                        page.snapshot_started_at,
                        page.snapshot_import_id,
                        count,
                    ),
                    (
                        format_utc(cast(datetime, last["started_at"])),
                        str(last["import_id"]),
                        count,
                    ),
                )
        elif section == "formats":
            formats = _import_formats()
            selected.append(ImportStatusFormatsSection(formats=formats))
            total_count += len(formats)
            returned_count += len(formats)
            actions.extend([
                "Use import_preview to test a tabular format against a file",
                "Use import_files to import a file once you have the format name available",
            ])
        else:
            pending = read_import_inbox_pending()
            inbox = ImportStatusInboxSection(
                would_process=pending.would_process,
                ignored=pending.ignored,
            )
            selected.append(inbox)
            count = len(inbox.would_process) + len(inbox.ignored)
            total_count += count
            returned_count += count
            actions.append("Use import_inbox_sync to drain the inbox")

    stable_total = position.total if position is not None else total_count
    if pending_cursor is not None:
        next_cursor = encode_keyset_cursor(
            namespace="import_status.imports",
            scope={"import_id": None, "sections": requested, "temporal_contract": 2},
            snapshot=pending_cursor[0],
            after=pending_cursor[1],
            total=stable_total,
        )
        actions.append(
            f"Continue with import_status(sections={requested!r}, limit={limit}, "
            f"cursor={next_cursor!r})"
        )
    if "imports" in requested:
        actions.append("Use import_files to import a new file")
    payload = ImportStatusCoarsePayload(sections=selected)
    # The payload's type spans every section; declare only the requested ones.
    classification = classify(*(type(section) for section in selected))
    return build_envelope(
        data=payload,
        sensitivity=classification.sensitivity,
        classes_returned=classification.classes_returned,
        total_count=stable_total,
        returned_count=returned_count,
        next_cursor=next_cursor,
        has_more=next_cursor is not None,
        actions=list(dict.fromkeys(actions)),
    )


def _sign_confirmation_message(
    payload: dict[str, Any],
    *,
    source: str,
    save_format: bool,
    waiting: Sequence[str] = (),
    same_card: int = 0,
    relay: bool = False,
) -> str:
    """Describe the exact ledger-wide change a human must ratify.

    `source` is named by the caller rather than derived from `payload["channel"]`:
    the bridge and deterministic-PDF paths both carry channel="pdf", and telling
    a human their deterministic statement is a "bridge recipe" describes a step
    that never ran.

    This is the last thing a human sees before a ledger-wide sign change is
    applied, so it branches on `sign_prior_convention` for the same reason the
    CLI and `actions[]` renderers do — and this is the costliest place to get it
    wrong. A first-contact inference always proposes `negative_is_income`, where
    "is this a credit card?" is the accurate and answerable question. A
    self-healed recipe (Req 9a) can re-derive to the *opposite* polarity, and
    the card wording would then describe the reverse of what approving does.
    """
    prior = payload.get("sign_prior_convention")
    proposed = payload.get("sign_convention")
    if prior:
        lead = (
            f"The saved layout for this {source} stopped reading it correctly "
            f"and was re-derived. It recorded amounts as {prior!r} before "
            f"({sign_convention_effect(str(prior))}); the re-derived version "
            f"records them as {proposed!r} "
            f"({sign_convention_effect(str(proposed))}). Every amount's sign "
            f"flips relative to earlier imports of this format.\n\n"
        )
        question = f"Approve this change from {prior!r} to {proposed!r}?"
    else:
        lead = (
            f"This {source} looks like a credit card export. The proposed "
            f"convention {proposed!r} reverses every amount. Positive charges "
            "become negative expenses and negative payments become credits.\n\n"
        )
        question = "Approve this sign inversion?"
    # First contact with a layout MoneyBin cannot save must not promise a save.
    if payload.get("channel") == "pdf" and not prior and not payload.get("layout_key"):
        save_format = False
    retention = (
        "MoneyBin will try to save this format. Future files recognized as "
        "the same layout can reuse the convention without asking again."
        if save_format
        else "MoneyBin will not save the format."
        if waiting
        else "This approval covers one import. MoneyBin will not save the format."
    )
    if waiting:
        named = [
            "".join(c for c in Path(name).name if c.isprintable())
            for name in waiting[:_MAX_WAITING_NAMES]
        ]
        if extra := len(waiting) - len(named):
            named.append(f"and {extra} more")
        also_waiting = also_waiting_sentence(
            len(waiting), same_card=same_card, names=named
        )
        retention = f"{retention}\n\n{also_waiting}"
    # Error details bypass data masking. Only the native prompt may show rows.
    if relay:
        return f"{lead}{retention}\n\n{question}"
    evidence = ", ".join(str(item) for item in payload["sign_evidence"])
    sample_rows = payload["sign_sample_rows"][:3]
    samples = (
        f"Sample rows (printed amount → MoneyBin amount): {sample_rows}\n\n"
        if sample_rows
        else "\n"
    )
    positive = payload.get("sign_positive_row_count")
    if positive is not None:
        negative = payload.get("sign_negative_row_count")
        samples = (
            f"Statement rows: {positive} printed positive, "
            f"{negative} printed negative.\n{samples}"
        )
    return (
        f"{lead}Evidence from the file: {evidence}.\n{samples}{retention}\n\n{question}"
    )


def _load_import_confirm_preview(
    preview_id: str,
) -> tuple[dict[str, Any], Path, bytes]:
    """Load one persisted preview and its immutable source object."""
    from moneybin.repositories.import_previews_repo import ImportPreviewsRepo

    with get_database(read_only=True) as db:
        repo = ImportPreviewsRepo(db)
        preview = repo.get(preview_id)
        if preview is None:
            raise UserError(
                "Import preview was not found.",
                code=error_codes.IMPORT_PREVIEW_NOT_FOUND,
            )
        path = _validate_file_path(preview["file_path"])
        source_bytes = repo.get_source_bytes(preview_id)
        if source_bytes is None:
            raise UserError(
                "The immutable import preview snapshot is unavailable.",
                code=error_codes.IMPORT_PREVIEW_SNAPSHOT_MISSING,
            )
    return preview, path, source_bytes


def _with_preview_options(
    request: ImportRequest, snapshot: dict[str, Any]
) -> ImportRequest:
    """``request`` with what its preview was asked, for the steps it prints.

    Never for the import itself, which replays the stored plan.
    """
    return replace(
        request,
        overrides=snapshot.get("mapping"),
        omitted_fields=frozenset(snapshot.get("omit_fields", ())),
        sheet=snapshot.get("sheet"),
        date_format=snapshot.get("date_format"),
        number_format=snapshot.get("number_format"),
    )


def _canonical_json_sha256(value: object) -> str:
    """Hash one JSON value using the confirmation broker's canonical form."""
    payload = json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode()
    return hashlib.sha256(payload).hexdigest()


def _import_sign_confirmation_binding(
    *,
    preview_id: str,
    path: Path,
    source_bytes: bytes,
    channel: str,
    proposal: dict[str, object],
    card: tuple[str, str] | None,
    bridge_response: dict[str, Any] | None,
    request: ImportRequest,
) -> ConfirmationBinding:
    """Bind one sign approval to the exact preview, proposal, and request.

    The inbox files it also retries, and how many print the same card, are part
    of it: recomputed before the write, so either changing since the person
    agreed needs a fresh answer.
    """
    source_sha256 = hashlib.sha256(source_bytes).hexdigest()
    waiting, same_card = _files_waiting_on(
        proposal, path, card=card, save_format=request.save_format
    )
    arguments = TypeAdapter(dict[str, JsonValue]).validate_python({
        "preview_id": preview_id,
        "path": str(path),
        "channel": channel,
        "source_sha256": source_sha256,
        "source_size_bytes": len(source_bytes),
        "proposal_sha256": _canonical_json_sha256(proposal),
        "bridge_response_sha256": (
            _canonical_json_sha256(bridge_response)
            if bridge_response is not None
            else None
        ),
        "save_format": request.save_format,
        "account": request.account,
        "new_account": request.new_account,
        "account_bindings": request.account_bindings,
        "account_metadata": request.account_metadata,
        "force": request.force,
        "waiting_files": waiting,
        "files_waiting": len(waiting),
        "files_same_card": same_card,
    })
    return ConfirmationBinding(
        arguments=arguments,
        resolved_ids=(preview_id, source_sha256),
        actor="mcp",
        profile=get_settings().profile,
        authorization_context="local-profile",
        operation_kind="import_sign_confirmation",
        blast_radius={"imports": 1 + len(waiting), "source_snapshots": 1},
    )


class _InvalidBridgeResponseError(Exception):
    """Roll a confirm attempt back after a bridge response failed its checks."""

    def __init__(self, result: BridgeApplyResult) -> None:
        super().__init__("bridge response rejected")
        self.result = result


def _run_import_confirm_attempt(
    *,
    preview_id: str,
    path: Path,
    source_bytes: bytes,
    channel: str,
    pdf_sign: bool,
    bridge_response: dict[str, Any] | None,
    request: ImportRequest,
    refresh: bool,
    approved_sign_proposal: dict[str, object] | None,
    confirmation_grant: ConfirmationGrant | None,
    started: float,
    retry_until: float,
) -> (
    tuple[Any | None, Any | None, str, FinishedImport | None]
    | ResponseEnvelope[ImportConfirmCoarsePayload]
):
    """Run one atomic import attempt off the MCP event loop.

    Once a PDF commits, the inbox files waiting on its layout are retried, each
    in its own transaction; none starts after ``retry_until``.
    """
    from moneybin.metrics.observations import MetricObservations
    from moneybin.metrics.registry import IMPORT_DURATION_SECONDS, IMPORT_RECORDS_TOTAL
    from moneybin.repositories.import_previews_repo import ImportPreviewsRepo
    from moneybin.services.import_confirmation import (
        ImportConfirmationRequiredError,
        confirmation_payload_dict,
    )
    from moneybin.services.import_diagnosis import diagnose
    from moneybin.services.import_service import (
        SUCCESS_OUTCOMES,
        ImportAttempt,
        ImportService,
        confirm_outcome_errors,
        outcome_fields,
    )

    observations = MetricObservations()
    bridge_result: Any | None = None
    result: Any | None = None
    with (
        _explaining_refusals(confirm_outcome_errors()),  # the database may be locked
        get_database(read_only=False) as db,
        _explaining_errors(
            str(path),
            confirm_outcome_errors(attempt := ImportAttempt(db, path)),
            attempt,
        ),
    ):
        repo = ImportPreviewsRepo(db)
        service = ImportService(db)
        live_identity = _file_identity(path)
        try:
            with db.transaction():
                consumed = repo.consume(
                    preview_id,
                    file_sha256=live_identity[0],
                    file_size_bytes=live_identity[1],
                    now=datetime.now(UTC),
                    actor="mcp",
                    in_outer_txn=True,
                )
                reviewed_plan: Any | None = None
                if channel != "pdf":
                    from moneybin.services.import_service import ReviewedTabularPlan

                    plan_value = consumed["snapshot_json"].get("plan")
                    if not isinstance(plan_value, dict):
                        raise UserError(
                            "The persisted preview lacks its normalized import plan.",
                            code=error_codes.IMPORT_PREVIEW_PLAN_MISSING,
                        )
                    reviewed_plan = ReviewedTabularPlan.from_dict(
                        cast(dict[str, Any], plan_value)
                    )

                tabular_read: Any | None = None

                def run_channel(
                    *,
                    confirm_sign: bool,
                    channel_observations: MetricObservations,
                ) -> tuple[Any | None, Any | None, str | None]:
                    """Run the selected channel without crossing the transaction boundary."""
                    if channel == "pdf" and pdf_sign:
                        channel_result = service.import_file(
                            path,
                            replace(request, confirm=confirm_sign),
                            source_bytes=source_bytes,
                            actor_kind="agent",
                            refresh=False,
                            include_unmaterialized_account_candidates=True,
                            in_outer_txn=True,
                            observations=channel_observations,
                        )
                        return None, channel_result, channel_result.import_id
                    if channel == "pdf":
                        channel_bridge_result = service.apply_pdf_bridge_response(
                            path,
                            cast(dict[str, Any], bridge_response),
                            replace(request, confirm=confirm_sign),
                            source_bytes=source_bytes,
                            in_outer_txn=True,
                            observations=channel_observations,
                        )
                        return (
                            channel_bridge_result,
                            None,
                            channel_bridge_result.import_id,
                        )
                    channel_result = service.import_file(
                        path,
                        replace(request, human_sign_confirmation=confirm_sign),
                        source_bytes=source_bytes,
                        reviewed_plan=reviewed_plan,
                        held_read=tabular_read,
                        actor_kind="agent",
                        refresh=False,
                        in_outer_txn=True,
                        observations=channel_observations,
                    )
                    return None, channel_result, channel_result.import_id

                if approved_sign_proposal is not None:
                    if confirmation_grant is None:
                        raise RuntimeError("approved sign proposal lacks a grant")
                    current: ConfirmationRequired | None = None
                    if channel == "pdf":
                        try:
                            run_channel(
                                confirm_sign=False,
                                channel_observations=MetricObservations(),
                            )
                        except ImportConfirmationRequiredError as pending:
                            current = pending.outcome
                    else:
                        prepared = service.prepare_tabular_import(
                            path,
                            request,
                            source_bytes=source_bytes,
                            reviewed_plan=reviewed_plan,
                            actor_kind="agent",
                        )
                        current = prepared.confirmation
                        tabular_read = prepared.read
                    if current is None:
                        raise UserError(
                            "The approved sign proposal is no longer pending; re-run the "
                            "preview before importing.",
                            code=error_codes.IMPORT_SIGN_PROPOSAL_CHANGED,
                        )
                    if (
                        current.reason != "sign_convention"
                        or confirmation_payload_dict(current) != approved_sign_proposal
                    ):
                        raise UserError(
                            "The sign proposal changed after approval; re-run the "
                            "preview and review the current proposal.",
                            code=error_codes.IMPORT_SIGN_PROPOSAL_CHANGED,
                        )
                    confirmation_grant.verify(
                        _import_sign_confirmation_binding(
                            preview_id=preview_id,
                            path=path,
                            source_bytes=source_bytes,
                            channel=channel,
                            proposal=approved_sign_proposal,
                            card=sign_question_card(current.proposed),
                            bridge_response=bridge_response,
                            request=request,
                        )
                    )

                channel_observations = (
                    MetricObservations()
                    if pending_input_since() is not None
                    or (
                        confirmation_grant is not None
                        and approved_sign_proposal is None
                    )
                    else observations
                )
                bridge_result, result, import_id = run_channel(
                    confirm_sign=approved_sign_proposal is not None,
                    channel_observations=channel_observations,
                )
                # A disappeared sign gate must roll back the speculative attempt,
                # including preview consumption and all writes made by the channel.
                require_no_pending_input()
                if confirmation_grant is not None and approved_sign_proposal is None:
                    raise UserError(
                        "The confirmation token does not match a pending sign proposal.",
                        code=error_codes.MUTATION_CONFIRMATION_MISMATCH,
                    )
                if bridge_result is not None and bridge_result.outcome == "invalid":
                    raise _InvalidBridgeResponseError(bridge_result)
                if import_id is None:
                    raise RuntimeError(
                        "confirmed import completed without an import ID"
                    )
                repo.record_result(
                    preview_id,
                    import_id=import_id,
                    actor="mcp",
                    in_outer_txn=True,
                )
        except _InvalidBridgeResponseError as invalid:
            # The rollback also gives back the preview, so the caller can retry it.
            observations.flush("rollback")
            rejected = invalid.result
            diagnosis = rejected.diagnosis or diagnose("unrecognized")
            # Consent already covers this file, so AI help is another try here.
            retry = (
                f"import_confirm(preview_id={preview_id!r}, bridge_response={{...}})"
            )
            explained = explanation(
                *_unsaved(str(path), diagnosis, ai_layout_rejected=True)
            )
            explained["choices"] = _ai_help_calls(explained["choices"], retry)
            return cast(
                ResponseEnvelope[ImportConfirmCoarsePayload],
                build_envelope(
                    data=ImportPdfBridgeInvalidPayload(
                        kind="pdf_bridge_invalid",
                        preview_id=preview_id,
                        **outcome_fields("needs_help"),
                        status="invalid",
                        reject_reason=rejected.reject_reason,
                        expected_row_count=rejected.expected_row_count,
                        actual_row_count=rejected.actual_row_count,
                        rows_diverged=rejected.rows_diverged,
                        **explained,
                    ),
                    actions=[
                        choose_action("data"),
                        "Only if they pick ai_help, revise the bridge recipe or "
                        f"extracted rows and call {retry} before it expires.",
                    ],
                ),
            )
        except BaseException:
            observations.flush("rollback")
            service.log_rolled_back_failure()
            raise
        source_type = "pdf" if channel == "pdf" else "tabular"
        if bridge_result is not None:
            committed_rows = bridge_result.rows_loaded
        elif result is not None:
            committed_rows = result.transactions
        else:
            raise RuntimeError("confirmed import produced no channel result")
        observations.counter(
            IMPORT_RECORDS_TOTAL,
            labels={"source_type": source_type},
            amount=committed_rows,
        )
        observations.observe(
            IMPORT_DURATION_SECONDS,
            time.monotonic() - started,
            labels={"source_type": source_type},
        )
        observations.flush("commit")
        loaded = bridge_result.import_result if bridge_result is not None else result
        if channel == "pdf" and loaded is not None:
            finished = _finish_pdf_import(
                db,
                path,
                loaded,
                save_format=request.save_format,
                refresh=refresh,
                retry_until=retry_until,
            )
            return bridge_result, result, import_id, finished

    from moneybin.services.inbox_service import InboxService

    if result is None or result.outcome in SUCCESS_OUTCOMES:
        InboxService.for_active_profile_no_db().archive_confirmed_file(path)
    if refresh and loaded is not None and loaded.needs_refresh:
        _refresh_confirmed_import(loaded)
    return bridge_result, result, import_id, None


def _refresh_confirmed_import(loaded: ImportResult) -> None:
    """Refresh after a committed confirmation; record a failure, never raise it.

    The rows are already saved, so an exception here would cost the agent the
    ``import_id`` it needs to revert them.
    """
    from moneybin.services.import_service import (
        ImportRefreshError,
        ImportService,
    )

    try:
        with get_database(read_only=False) as db:
            ImportService(db).refresh_import(loaded)
    except ImportRefreshError:
        pass  # refresh_import recorded the outcome on `loaded`
    except Exception as exc:  # the import committed; report, don't lose it
        logger.warning(f"Refresh failed after import: {type(exc).__name__}")
        loaded.transforms_error = _refresh_failure(exc)


def _refresh_failure(exc: Exception) -> str:
    """Why the refresh after a saved import failed, with no text from the data."""
    classified = classify_file_error(exc, instead=type(exc).__name__)
    return type(exc).__name__ if classified is None else classified.message


def _naming_the_outcome[**P, R](
    fn: Callable[P, Awaitable[R]],
) -> Callable[P, Coroutine[Any, Any, R]]:
    """Name the outcome on every error a confirm raises."""

    @functools.wraps(fn)
    async def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
        from moneybin.services.import_service import confirm_outcome_errors

        with confirm_outcome_errors():
            return await fn(*args, **kwargs)

    return wrapper


@mcp_tool(
    read_only=False,
    idempotent=False,
    timeout_seconds=180.0,
    dynamic_classification=True,
    # CRITICAL, matching import_preview: the account-confirmation branch
    # returns account_proposals[].source_account_key (ACCOUNT_IDENTIFIER). It is
    # redacted before it ships, but the declared ceiling names what the tool can
    # classify, not what survives masking.
    maximum_sensitivity=Sensitivity.CRITICAL,
)
@_naming_the_outcome
async def import_confirm(
    preview_id: str,
    *,
    bridge_response: dict[str, Any] | None = None,
    save_format: bool = True,
    account: str | None = None,
    new_account: str | None = None,
    account_bindings: dict[str, str] | None = None,
    account_metadata: dict[str, dict[str, str]] | None = None,
    confirmation_token: str | None = None,
    approved_sign_convention: SignConventionType | None = None,
    refresh: bool = True,
    force: bool = False,
) -> ResponseEnvelope[ImportConfirmCoarsePayload]:
    """Consume one unchanged preview with human approval for sign changes."""
    from moneybin.services.import_confirmation import (
        ConfirmationRequired,
        ImportConfirmationRequiredError,
        confirmation_payload_dict,
    )
    from moneybin.services.import_service import (
        confirm_outcome_errors,
        imported_file_result,
        outcome_fields,
        require_rows_imported,
        stop_outcome,
    )

    if (confirmation_token is None) != (approved_sign_convention is None):
        raise UserError(
            "Relaying a sign decision requires both confirmation_token and "
            "approved_sign_convention.",
            code=error_codes.MUTATION_INVALID_INPUT,
            hint="Omit both to request a new decision. Never infer approval.",
        )
    request = ImportRequest(
        save_format=save_format,
        account=account,
        new_account=new_account,
        account_bindings=account_bindings,
        account_metadata=account_metadata,
        force=force,
    )
    confirmation_grant: ConfirmationGrant | None = None
    if confirmation_token is not None:
        confirmation_grant = await grant_confirmation_or_raise(
            binding=None,
            message="",
            confirmation_token=confirmation_token,
        )
    started = time.monotonic()
    retry_until = started + _RETRY_BUDGET_SECONDS
    finished: FinishedImport | None = None
    with _explaining_refusals(confirm_outcome_errors()):
        preview, path, source_bytes = await asyncio.to_thread(
            _load_import_confirm_preview,
            preview_id,
        )
    snapshot_data = cast(
        dict[str, Any],
        preview["snapshot_json"]["data"],
    )
    channel = preview["channel"]
    if channel == "ofx":
        raise UserError(
            "OFX/QFX/QBO files import directly with import_files.",
            code=error_codes.IMPORT_PREVIEW_DIRECT_IMPORT_REQUIRED,
        )
    pdf_sign = channel == "pdf" and snapshot_data.get("reason") == "sign_convention"
    if channel == "pdf":
        _reject_unsupported_pdf_account_signals(new_account=new_account)
        if pdf_sign:
            if bridge_response is not None:
                raise UserError(
                    "A PDF sign preview does not accept bridge_response.",
                    code=error_codes.IMPORT_PREVIEW_CHANNEL_CONFLICT,
                )
        elif (
            snapshot_data.get("status") != "confirmation_required"
            or "bridge_payload" not in snapshot_data
        ):
            raise UserError(
                "This PDF preview does not require a bridge response; use "
                "import_files to load it.",
                code=error_codes.IMPORT_PREVIEW_DIRECT_IMPORT_REQUIRED,
            )
        elif bridge_response is None:
            raise UserError(
                "A PDF bridge preview requires bridge_response={recipe, rows}.",
                code=error_codes.IMPORT_PREVIEW_BRIDGE_RESPONSE_REQUIRED,
            )
    elif bridge_response is not None:
        raise UserError(
            "bridge_response is valid only for a PDF bridge preview.",
            code=error_codes.IMPORT_PREVIEW_CHANNEL_CONFLICT,
        )

    bridge_result: Any | None = None
    result: Any | None = None
    import_id: str | None = None
    approved_sign_proposal: dict[str, object] | None = None
    while True:
        try:
            attempt = await asyncio.to_thread(
                _run_import_confirm_attempt,
                preview_id=preview_id,
                path=path,
                source_bytes=source_bytes,
                channel=channel,
                pdf_sign=pdf_sign,
                bridge_response=bridge_response,
                request=request,
                refresh=refresh,
                approved_sign_proposal=approved_sign_proposal,
                confirmation_grant=confirmation_grant,
                started=started,
                retry_until=retry_until,
            )
        except ImportConfirmationRequiredError as confirmation:
            raw_outcome = getattr(cast(object, confirmation), "outcome", None)
            if not isinstance(raw_outcome, ConfirmationRequired):
                raise RuntimeError(
                    "confirmation error lacks a typed outcome"
                ) from confirmation
            outcome = raw_outcome
            if outcome.reason != "sign_convention":
                wire = confirmation_payload_dict(outcome)
                # Constant-empty on every non-sign reason; see the payload.
                for sign_key in (
                    "sign_convention",
                    "sign_prior_convention",
                    "sign_evidence",
                    "sign_sample_rows",
                    "sign_positive_row_count",
                    "sign_negative_row_count",
                ):
                    wire.pop(sign_key, None)
                waiting = account_question_waiting_sentence(
                    outcome, path, save_format=request.save_format
                )
                return cast(
                    ResponseEnvelope[ImportConfirmCoarsePayload],
                    build_envelope(
                        data=ImportConfirmRequiredPayload(
                            preview_id=preview_id,
                            **outcome_fields(stop_outcome(outcome)),
                            **cast(Any, wire),
                        ),
                        actions=[
                            # Approval died with the rolled-back transaction, so
                            # say why the person is about to be asked twice.
                            *(
                                [_SIGN_APPROVAL_NOT_SAVED]
                                if approved_sign_proposal is not None
                                else []
                            ),
                            *([waiting] if waiting else []),
                            *_next_steps(
                                outcome,
                                str(path),
                                _with_preview_options(
                                    request, preview["snapshot_json"]
                                ),
                                preview_id=preview_id,
                            ),
                        ],
                    ),
                )
            if approved_sign_proposal is not None:
                raise
        else:
            if isinstance(attempt, ResponseEnvelope):
                return attempt
            bridge_result, result, import_id, finished = attempt
            break
        source = (
            "PDF bridge recipe"
            if bridge_response is not None
            else "PDF statement"
            if channel == "pdf"
            else "tabular import"
        )
        approved_sign_proposal = confirmation_payload_dict(outcome)
        if (
            approved_sign_convention is not None
            and approved_sign_convention != approved_sign_proposal["sign_convention"]
        ):
            raise UserError(
                "The approved sign convention differs from the current proposal.",
                code=error_codes.MUTATION_CONFIRMATION_MISMATCH,
                hint="Request a fresh decision before importing.",
            )
        binding = _import_sign_confirmation_binding(
            preview_id=preview_id,
            path=path,
            source_bytes=source_bytes,
            channel=channel,
            proposal=approved_sign_proposal,
            card=sign_question_card(outcome.proposed),
            bridge_response=bridge_response,
            request=request,
        )
        # The approval states the same files and count the binding holds it to.
        waiting = cast(list[str], binding.arguments["waiting_files"])
        same_card = cast(int, binding.arguments["files_same_card"])
        asked = time.monotonic()
        if confirmation_grant is None:
            try:
                confirmation_grant = await grant_confirmation_or_raise(
                    binding=binding,
                    message=_sign_confirmation_message(
                        approved_sign_proposal,
                        source=source,
                        save_format=save_format,
                        waiting=waiting,
                        same_card=same_card,
                    ),
                    confirmation_token=None,
                )
            except UserError as exc:
                if (
                    exc.code != error_codes.MUTATION_CONFIRMATION_REQUIRED
                    or not exc.details
                ):
                    raise
                raise UserError(
                    "No confirmation form is available. A person must approve "
                    "this sign convention before import.",
                    code=exc.code,
                    hint=(
                        "Show approval_request to the person. Only after an explicit "
                        "yes, repeat the unchanged call with confirmation_token and "
                        "approved_sign_convention set to sign_convention. Never "
                        "infer consent or retry automatically."
                    ),
                    details={
                        **exc.details,
                        "preview_id": preview_id,
                        "sign_convention": approved_sign_proposal["sign_convention"],
                        "sign_prior_convention": approved_sign_proposal[
                            "sign_prior_convention"
                        ],
                        "save_format": save_format,
                        "approval_request": _sign_confirmation_message(
                            approved_sign_proposal,
                            source=source,
                            save_format=save_format,
                            waiting=waiting,
                            same_card=same_card,
                            relay=True,
                        ),
                    },
                ) from exc
        started = time.monotonic()
        # The tool's own time limit is paused for this wait too.
        retry_until += started - asked

    if bridge_result is None and result is None:
        raise RuntimeError("confirmed import produced no channel result")
    if bridge_result is not None:
        rows_loaded = bridge_result.rows_loaded
        merged_mapping: dict[str, str] = {}
        saved = outcome_fields("imported", rows_loaded)
    else:
        if result is None:
            raise RuntimeError("tabular import produced no result")
        try:
            require_rows_imported(result)
        except UserError as empty:
            landed = imported_file_result(str(path), result)
            _explain_error(empty, landed.diagnosis, landed.choices)
            raise
        rows_loaded = result.transactions
        merged_mapping = dict(result.field_mapping or {})
        saved = outcome_fields(result.outcome or "needs_help", result.row_count)
    loaded = bridge_result.import_result if bridge_result is not None else result
    refresh_steps = loaded.refresh_steps if loaded is not None else None
    transforms_applied = loaded is not None and loaded.core_tables_rebuilt
    transforms_error = loaded.transforms_error if loaded is not None else None
    transfers_retired = loaded.transfers_retired if loaded is not None else 0
    refresh_fields: dict[str, Any] = {
        "transforms_applied": transforms_applied,
        "transforms_duration_seconds": (
            loaded.transforms_duration_seconds if loaded is not None else None
        ),
        "transforms_error": transforms_error,
        "transfers_retired": transfers_retired,
        **refresh_steps_fields(refresh_steps),
    }
    payload: Any
    created: list[ImportCreatedAccount] = []
    already_imported = loaded is not None and loaded.already_imported
    refresh_owed = loaded is not None and loaded.refresh_owed
    if already_imported:
        saved = outcome_fields("already_imported")
        payload = ImportAlreadyImportedPayload(
            preview_id=preview_id,
            **saved,
            import_id=import_id,
            **_retried_fields(finished),
            **refresh_fields,
        )
    elif bridge_result is not None:
        created = created_account_rows(bridge_result.accounts_created)
        payload = ImportPdfBridgeAppliedPayload(
            preview_id=preview_id,
            **saved,
            import_id=import_id,
            rows_loaded=rows_loaded,
            merged_mapping=merged_mapping,
            format_name=bridge_result.format_name,
            accounts_created=created,
            **_retried_fields(finished),
            **refresh_fields,
        )
    elif channel == "pdf":
        if result is None:
            raise RuntimeError("PDF sign import produced no result")
        created = created_account_rows(result.accounts_created)
        payload = ImportPdfSignAppliedPayload(
            preview_id=preview_id,
            **saved,
            import_id=import_id,
            rows_loaded=rows_loaded,
            format_name=result.pdf_format_name,
            accounts_created=created,
            **_retried_fields(finished),
            **refresh_fields,
        )
    else:
        created = created_account_rows(result.accounts_created) if result else []
        payload = ImportTabularConfirmCoarsePayload(
            preview_id=preview_id,
            **saved,
            import_id=import_id,
            rows_loaded=rows_loaded,
            merged_mapping=merged_mapping,
            accounts_created=created,
            **refresh_fields,
        )
    actions = [
        f"This file was already imported, so there was nothing to do. {_FORCE_ACTION}"
        if already_imported
        else f"Use import_revert(import_id='{import_id}') to undo this import.",
        "Use import_status(sections=['imports'], "
        f"import_id='{import_id}') to verify it.",
    ]
    actions.extend(_retry_actions(finished))
    if minted := accounts_created_action(
        len(created) + _retried_account_count(finished)
    ):
        actions.insert(0, minted)
    if bridge_result is not None and bridge_result.rows_diverged:
        actions.insert(
            0,
            f"The bridge recipe reproduced {bridge_result.actual_row_count} rows "
            f"instead of the {bridge_result.expected_row_count} returned by the "
            "agent; the reconciled reproduced rows were loaded.",
        )
    if result is not None and result.sign_correction_suggested:
        actions.insert(
            0,
            "Sign convention may be inverted — inspect the imported amounts.",
        )
    if result is not None and result.sign_assumed:
        actions.insert(0, sign_assumed_action(result.sign_assumed, import_id))
    # Same refresh hints, in the same order, as import_files.
    if transforms_error:
        actions.append("Refresh failed after import — call refresh_run to retry")
    elif (
        not transforms_applied
        and refresh_steps is None
        and (
            not already_imported
            or refresh_owed
            or (finished is not None and finished.needs_refresh)
        )
    ):
        actions.append("Run refresh_run when ready to refresh derived tables")
    if retired := retired_transfers_action(transfers_retired, operation="import"):
        actions.append(retired)
    actions.extend(refresh_rate_gap_hints(refresh_steps))
    if refresh_steps is not None:
        actions.extend(refresh_steps.withheld.agent_hints)
    actions.extend(refresh_investment_hints(refresh_steps))
    return cast(
        ResponseEnvelope[ImportConfirmCoarsePayload],
        build_envelope(
            data=payload,
            actions=actions,
            recovery_actions=refresh_step_actions(
                refresh_steps, apply_failed=transforms_error is not None
            )
            or None,
        ),
    )


def _ai_help_request(row: ImportPerFileRow) -> ImportConfirmationAIAssistance | None:
    """The AI help this file is waiting for consent to use, if any."""
    if row.status != "confirmation_required":
        return None
    return (row.confirmation_payload or {}).get("ai_assistance") or None


def _ai_assistance_pending(
    rows: Sequence[ImportPerFileRow], caller_paths: dict[str, str]
) -> list[AIAssistanceRequired]:
    """Collect the files that stopped for disclosure consent, by caller path."""
    from moneybin.services.import_confirmation import AIAssistanceRequired

    pending: list[AIAssistanceRequired] = []
    for row in rows:
        if (ai := _ai_help_request(row)) is None:
            continue
        pending.append(
            AIAssistanceRequired(
                file_path=caller_paths.get(row.path, row.path),
                file_sha256=ai["file_sha256"],
                decision_reason=ai["decision_reason"],
                request_kind=ai["request_kind"],
            )
        )
    return pending


async def _with_disclosure_consent(
    response: ResponseEnvelope[ImportFilesPayload],
    *,
    paths: list[str],
    confirmation_token: str | None,
) -> tuple[ResponseEnvelope[ImportFilesPayload], list[str]]:
    """One consent for every bridge-eligible PDF in the batch, then stage them.

    Deterministic files already imported on the first pass. Each consented PDF
    is staged as a confirmable preview, so ``import_confirm`` finishes it with
    no second consent; the service releases only bytes the consent covers.
    """
    caller_paths = {str(Path(p).expanduser().resolve()): p for p in paths}
    pending = _ai_assistance_pending(response.data.files, caller_paths)
    if not pending:
        return response, []
    try:
        obtained = await obtain_disclosure_consent(
            pending=pending,
            confirmation_token=confirmation_token,
            tool="import_files",
            reasons=" ".join(
                f"{quoted_name(caller_paths.get(row.path, row.path))}: "
                f"{row.diagnosis['summary']}"
                for row in response.data.files
                if row.diagnosis is not None and _ai_help_request(row)
            ),
        )
    except DisclosureConsentPendingError as needed:
        files = list(response.data.files)
        # With several files waiting, the one call sends them all, so a file's
        # own choice keeps the call that sends only that file.
        if len({p.file_path for p in pending}) == 1:
            files = [
                replace(row, choices=_ai_help_calls(row.choices, needed.call))
                if _ai_help_request(row)
                else row
                for row in files
            ]
        data = replace(
            response.data,
            files=files,
            consent_request=cast(ImportConsentRequest, needed.consent_request),
        )
        return replace(response, data=data), needed.actions
    actions: list[str] = []
    staged: dict[str, ImportPdfBridgePreviewPayload | _NotStaged] = {}
    files: list[ImportPerFileRow] = []
    try:
        for row in response.data.files:
            ai = _ai_help_request(row)
            if ai is None:
                files.append(row)
                continue
            if row.path not in staged:
                staged[row.path] = await asyncio.to_thread(
                    _stage_pdf_bridge_preview,
                    Path(row.path),
                    consent=obtained.consent,
                    file_sha256=ai["file_sha256"],
                )
                outcome = staged[row.path]
                if isinstance(outcome, _NotStaged):
                    actions.append(
                        f"{caller_paths.get(row.path, row.path)} {outcome.reason}"
                    )
            preview = staged[row.path]
            if isinstance(preview, _NotStaged):
                files.append(row)
                continue
            files.append(
                replace(
                    row,
                    preview_id=preview.preview_id,
                    confirmation_payload=cast(
                        ImportConfirmationPayload,
                        {
                            "channel": preview.channel,
                            "tier": preview.tier,
                            "score": preview.score,
                            "reason": preview.reason,
                            "bridge_payload": preview.bridge_payload.model_dump(
                                mode="json"
                            ),
                            "ai_assistance": None,
                        },
                    ),
                    choices=[],  # the person chose AI help
                )
            )
    except Exception:
        # The caller receives none of the staged content: settle as unreleased.
        await settle_after_error(obtained)
        raise
    released = any(not isinstance(p, _NotStaged) for p in staged.values())
    if released and obtained.notice:
        actions.insert(0, obtained.notice)
    # The yes is always audited; remembering waits for content the caller gets.
    await asyncio.to_thread(settle_disclosure_consent, obtained, released=released)
    return replace(response, data=replace(response.data, files=files)), actions


@mcp_tool(read_only=False, idempotent=False, timeout_seconds=180.0)
async def import_files(
    paths: list[str],
    refresh: bool = True,
    force: bool = False,
    account_bindings: dict[str, str] | None = None,
    account_metadata: dict[str, dict[str, str]] | None = None,
    confirmation_token: str | None = None,
    account_bindings_by_path: dict[str, dict[str, str]] | None = None,
) -> ResponseEnvelope[ImportFilesPayload]:
    """Import files while keeping actions inside the staged-import cohort."""
    require_no_pending_input()
    if confirmation_token is not None and supports_direct_input():
        raise UserError(
            "This client can prompt directly.",
            code=error_codes.MUTATION_INVALID_INPUT,
            hint="Use import_preview for each PDF without confirmation_token.",
        )
    response = await asyncio.to_thread(
        _import_batch,
        paths=paths,
        refresh=refresh,
        force=force,
        account_bindings=account_bindings,
        account_metadata=account_metadata,
        account_bindings_by_path=account_bindings_by_path,
    )
    response, disclosure_actions = await _with_disclosure_consent(
        response,
        paths=paths,
        confirmation_token=confirmation_token,
    )
    actions = [*disclosure_actions, *response.actions]
    # Leaving the file alone is not worth asking about.
    if unread := sum(1 for row in response.data.files if len(row.choices) > 1):
        ask = choose_action("data.files[]")
        actions.insert(0, f"{unread} file(s) need help. {ask}")
    pending_accounts: dict[str, dict[str, str]] = {}
    for row in response.data.files:
        if row.status == "confirmation_required":
            payload = row.confirmation_payload or {}
            if payload.get("ai_assistance"):
                # The consent request's own actions already name the next call.
                continue
            if row.preview_id is not None:
                actions.append(
                    _bridge_confirm_action(
                        payload_ref="data.files[].confirmation_payload.bridge_payload"
                    )
                )
                actions.append(
                    f"Use import_confirm(preview_id='{row.preview_id}', "
                    "bridge_response={...}) for "
                    f"{Path(row.path).name} before the preview expires."
                )
                continue
            if payload.get("reason") == "account_confirmation":
                # Actions ship unmasked. Only the positional refs can be echoed.
                pending_accounts[row.path] = {
                    ref: "<account or new>"
                    for proposal in payload.get("account_proposals") or []
                    if (ref := proposal.get("proposal_ref"))
                }
        elif row.import_id is not None:
            actions.append(
                "Use import_status(sections=['imports'], "
                f"import_id='{row.import_id}') to verify the result."
            )
    if pending_accounts:
        actions.append(
            "Retry only the pending accounts with "
            f"import_files(paths={list(pending_accounts)!r}, "
            f"account_bindings_by_path={pending_accounts!r}, "
            f"refresh={refresh!r}, force={force!r}). "
            "Replace each placeholder with the person's chosen account name, "
            "handle, id or 'new'. Repeat earlier answers for those files. Each "
            "proposal_ref is local to its file. Never match on last four alone. "
            "To name a new account, show the person the proposal's suggested_name "
            "and use a separate single-file call with account_bindings and "
            "account_metadata keyed by proposal_ref."
        )
    return replace(response, actions=list(dict.fromkeys(actions)))


@mcp_tool(
    read_only=False,
    destructive=True,
    idempotent=False,
    timeout_seconds=180.0,
)
async def import_revert(
    import_id: str | None = None,
    operation: Literal["revert_import", "delete_saved_format"] = "revert_import",
    format_name: str | None = None,
    confirmation_token: str | None = None,
) -> ResponseEnvelope[ImportRevertPayload | ImportSavedFormatDeletePayload]:
    """Revert one import or audit-delete one user-saved format."""
    if operation == "revert_import":
        if not import_id or format_name is not None:
            raise UserError(
                "operation='revert_import' requires exactly import_id, "
                "optionally with confirmation_token.",
                code=error_codes.IMPORT_REVERT_INVALID_TARGET,
            )
    elif import_id is not None or not format_name:
        raise UserError(
            "operation='delete_saved_format' requires exactly format_name.",
            code=error_codes.IMPORT_REVERT_INVALID_TARGET,
        )

    response = (
        await _delete_saved_format(
            cast(str, format_name), confirmation_token=confirmation_token
        )
        if operation == "delete_saved_format"
        else await _revert_import(
            cast(str, import_id), confirmation_token=confirmation_token
        )
    )
    return cast(
        ResponseEnvelope[ImportRevertPayload | ImportSavedFormatDeletePayload], response
    )


@mcp_tool(read_only=False)
def import_labels_set(
    import_id: str,
    labels: list[str],
) -> ResponseEnvelope[ImportLabelsSetPayload]:
    """Replace an import's labels, auditing the full before and after."""
    from moneybin.services.import_service import ImportService

    with get_database(read_only=False) as db:
        final = ImportService(db).set_labels(import_id, labels, actor="mcp")
    return build_envelope(
        data=ImportLabelsSetPayload(import_id=import_id, labels=final),
        actions=[
            "Use import_status(sections=['imports'], "
            f"import_id='{import_id}') to inspect the import."
        ],
    )


def register_import_tools(mcp: FastMCP) -> None:
    """Register the standard seven-boundary staged-import workflow."""
    for callback, name, description in (
        (
            import_files,
            "import_files",
            "Import files. Unresolved accounts pause that file. Retry pending "
            "files with account_bindings_by_path={path: {proposal_ref: name, "
            'handle, id or "new"}}. Use each file\'s own refs (@0 is first), '
            "never last four. For one file use account_bindings={proposal_ref: "
            "choice} instead, optionally with account_metadata={proposal_ref: "
            '{"account_name": ...}} to name a new account. '
            "Refresh can reverse accepted transfers. `transfers_retired` counts "
            "them and system_audit_undo(operation_id=...) restores them. "
            "PDFs needing AI help send nothing until the person consents: "
            "MoneyBin returns one consent_request, or prompts the person "
            "directly. Relay its risk_statement verbatim; only on a yes repeat "
            "with confirmation_token, which covers that request only. "
            "Consented PDFs return a preview_id for import_confirm.",
        ),
        (
            import_preview,
            "import_preview",
            "Persist an exact, expiring staged-import preview. For a tabular "
            "file, mapping={destination_field: source_column} corrects only the "
            "fields it names. Destinations are transaction_date, description, and "
            "either amount or the debit_amount/credit_amount pair (never both "
            "shapes). sheet picks a workbook's sheet (see data.other_sheets), "
            "date_format is a strptime string, and number_format says how amounts "
            "are written. import_confirm ratifies the preview unchanged, so "
            "correct any of these here. A PDF "
            "needing AI help first returns ai_assistance_required: nothing is "
            "sent until the person consents. Show them "
            "consent_request.risk_statement verbatim; only on a yes repeat with "
            "confirmation_token, which covers that request only. Only the account numbers, routing numbers and SSNs MoneyBin "
            "identified are redacted. outcome, row_count and row_kind predict the "
            "import (in error.details on refusal).",
        ),
        (
            import_confirm,
            "import_confirm",
            "Atomically consume an unchanged preview and import its file, then "
            "refresh derived tables (refresh=False defers it). force=True "
            "re-imports a repeated file. "
            "Sign changes require human approval. Omit both approval fields for "
            "a native prompt. Without form support, show approval_request to the "
            "person. Only on explicit approval repeat the same call with "
            "confirmation_token and the matching approved_sign_convention. "
            "Never decide for them. When the "
            "file's accounts are unresolved it imports nothing and returns "
            "account proposals whose source_account_key is masked; name a "
            "new account with new_account, pick an existing one with account "
            "(name, handle or id), or answer any number with "
            'account_bindings={ref: account or "new"}, where ref is a '
            "proposal's proposal_ref (@0 is the file's first source account). "
            "account_metadata takes the same refs to name a new account; offer "
            "the person its suggested_name.",
        ),
        (
            import_status,
            "import_status",
            "Read import history, formats, and inbox state.",
        ),
        (
            import_revert,
            "import_revert",
            "Revert one completed import or delete one user-saved format. Both "
            "branches require exact payload-bound confirmation. Import reversion "
            "deletes that batch's rows from raw.tabular_*/raw.ofx_* and flips "
            "app.import_log to 'reverted': permanent — no revert, and no "
            "system_audit_undo counterpart. Saved-format deletion writes "
            "app.tabular_formats and is recoverable with system_audit_undo.",
        ),
        (
            import_inbox_sync,
            "import_inbox_sync",
            "Synchronize the import inbox. Draining it imports every staged "
            "file and runs the refresh cascade, whose match step can reverse a "
            "transfer the user already accepted: `transfers_retired` counts "
            "those, and system_audit_undo(operation_id=...) restores them.",
        ),
        (
            import_labels_set,
            "import_labels_set",
            "Set labels on one import.",
        ),
    ):
        register(
            mcp,
            callback,
            name,
            description,
            input_schema_extra=(
                _IMPORT_REVERT_INPUT_SCHEMA_EXTRA if name == "import_revert" else None
            ),
        )
