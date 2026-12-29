"""Typed payload dataclasses for the import surface.

Covers: import_files, import_preview, import_confirm, import_status,
import_revert, import_inbox_sync, and import_labels_set.

Each field carries ``Annotated[T, DataClass.X]`` metadata so the Phase 6
middleware can derive sensitivity via ``derive_tier`` without inspecting
tool source code directly.

Tier derivation summary:
  - ``ImportPerFileRow``           → Tier.CRITICAL (a PDF bridge confirmation can
                                     contain raw statement account identifiers)
  - ``ImportFilesPayload``         → Tier.CRITICAL (contains ImportPerFileRow list)
  - ``ImportFormatInfoPayload``    → Tier.LOW (file metadata only)
  - ``ImportPreviewPayload``       → Tier.MEDIUM (sample_values = DESCRIPTION —
                                     raw file content may contain PII)
  - ``ImportStatusPayload``        → Tier.LOW (AGGREGATE wrapper over opaque rows)
  - ``ImportRevertPayload``        → Tier.LOW (RECORD_ID + TXN_TYPE)
  - ``ImportFormatRow``            → Tier.LOW (format metadata only)
  - ``ImportFormatsPayload``       → Tier.LOW (list of ImportFormatRow)
  - ``ImportInboxSyncPayload``     → Tier.CRITICAL (pending[].account_proposals[]
                                     .source_account_key = ACCOUNT_IDENTIFIER;
                                     transforms_error = DESCRIPTION and the
                                     failed list may contain error strings)
  - ``ImportInboxPendingPayload``  → Tier.LOW (filename/account metadata only)
  - ``ImportLabelsSetPayload``     → Tier.MEDIUM (labels = USER_NOTE)
  - ``ImportAIAssistanceRequiredPayload`` → Tier.LOW (content-free consent
                                     request: digests, routing reason, host
                                     and vendor-terms metadata)
  - ``ImportConfirmCoarsePayload`` → Tier.MEDIUM (union max; reject_reason on
                                     ImportPdfBridgeInvalidPayload = DESCRIPTION
                                     and accounts_created[].account_name =
                                     USER_NOTE; every other member field is LOW);
                                     confirmation_required re-surfaces build a
                                     raw dict envelope instead (see
                                     import_tools.py)
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Annotated, Any, Literal, TypedDict

from pydantic import BaseModel, ConfigDict, Field

from moneybin.privacy.payloads.system import RefreshStageRow
from moneybin.privacy.taxonomy import DataClass
from moneybin.protocol.row_set import NO_ROW_SET, row_set

# ---------------------------------------------------------------------------
# import_files — per-file result row
# ---------------------------------------------------------------------------


class ImportDiagnosisRow(TypedDict, total=False):
    """Where a row that could not be placed is, and why; never what it says.

    A PDF row has ``page`` and ``line``; a CSV or Excel row has ``row``.
    """

    page: Annotated[int, DataClass.AGGREGATE]
    line: Annotated[int, DataClass.AGGREGATE]
    row: Annotated[int, DataClass.AGGREGATE]
    cause: Annotated[str, DataClass.TXN_TYPE]


class ImportDiagnosisPayload(TypedDict):
    """Why a file needs help: counts and closed-list values, no file content."""

    reason: Annotated[str, DataClass.TXN_TYPE]
    stage: Annotated[str | None, DataClass.TXN_TYPE]
    summary: Annotated[str, DataClass.TXN_TYPE]
    rows_read: Annotated[int | None, DataClass.AGGREGATE]
    rows_not_placed: Annotated[int | None, DataClass.AGGREGATE]
    balances_found: Annotated[bool | None, DataClass.TXN_TYPE]
    rows: list[ImportDiagnosisRow]


class ImportChoicePayload(TypedDict):
    """One thing the person can do next. ``call`` and ``command`` name how."""

    kind: Annotated[str, DataClass.TXN_TYPE]
    text: Annotated[str, DataClass.TXN_TYPE]
    # Either may repeat the path the caller sent.
    call: Annotated[str | None, DataClass.RECORD_ID]
    command: Annotated[str | None, DataClass.RECORD_ID]


class ImportConfirmationBridgeTable(TypedDict, total=False):
    """One raw bridge table inside an import-files confirmation proposal."""

    page: Annotated[int, DataClass.AGGREGATE]
    header: Annotated[list[str], DataClass.TXN_TYPE]
    rows: list[list[Annotated[str, DataClass.DESCRIPTION]]]


class ImportConfirmationAIAssistance(TypedDict):
    """Content-free notice that a PDF needs AI help; no document content."""

    file_sha256: Annotated[str, DataClass.RECORD_ID]
    decision_reason: Annotated[str, DataClass.TXN_TYPE]
    request_kind: Annotated[str, DataClass.TXN_TYPE]


class ImportConsentRecipient(TypedDict):
    """The AI host as it reported itself; static product metadata."""

    host_name: Annotated[str | None, DataClass.TXN_TYPE]
    host_version: Annotated[str | None, DataClass.TXN_TYPE]
    identified: Annotated[bool, DataClass.TXN_TYPE]
    source: Annotated[str, DataClass.TXN_TYPE]


class ImportConsentVendorTerms(TypedDict):
    """Release-shipped vendor data-terms summary; no user data."""

    vendor: Annotated[str, DataClass.TXN_TYPE]
    retention: Annotated[str, DataClass.TXN_TYPE]
    training_use: Annotated[str, DataClass.TXN_TYPE]
    policy_url: Annotated[str, DataClass.TXN_TYPE]
    plan_caveat: Annotated[str, DataClass.TXN_TYPE]
    terms_version: Annotated[str, DataClass.TXN_TYPE]


class ImportConsentFile(TypedDict):
    """One PDF awaiting consent: caller-supplied path, digest and routing reason."""

    file: Annotated[str, DataClass.RECORD_ID]
    file_sha256: Annotated[str, DataClass.RECORD_ID]
    decision_reason: Annotated[str, DataClass.TXN_TYPE]
    request_kind: Annotated[str, DataClass.TXN_TYPE]


class ImportConsentRequest(TypedDict):
    """Content-free consent request for PDF disclosure (pdf-disclosure-consent.md §1).

    ``risk_statement`` is the shared consent text naming the host and the
    caller's file names; it carries no document content.
    """

    binding_id: Annotated[str, DataClass.RECORD_ID]
    confirmation_token: Annotated[str | None, DataClass.RECORD_ID]
    expires_at: Annotated[str | None, DataClass.TIMESTAMP_OBSERVABILITY]
    risk_statement: Annotated[str, DataClass.TXN_TYPE]
    recipient: ImportConsentRecipient
    vendor_terms: ImportConsentVendorTerms | None
    vendor_terms_unavailable_reason: Annotated[str | None, DataClass.TXN_TYPE]
    what_is_sent: Annotated[list[str], DataClass.TXN_TYPE]
    files: list[ImportConsentFile]
    refusal_reason: Annotated[str | None, DataClass.TXN_TYPE]


class ImportConfirmationBridgePayload(TypedDict, total=False):
    """Typed PDF bridge content shared with the import-preview classification."""

    source_file: Annotated[str, DataClass.RECORD_ID]
    document_text: Annotated[str, DataClass.DESCRIPTION]
    tables_preview: list[ImportConfirmationBridgeTable]
    fingerprint: Annotated[dict[str, Any], DataClass.DESCRIPTION]
    request_kind: Annotated[str, DataClass.TXN_TYPE]
    saved_recipe_for_re_derive: Annotated[
        dict[str, Any] | None,
        DataClass.DESCRIPTION,
    ]


class ImportConfirmationSignSample(TypedDict, total=False):
    """One printed-versus-recorded row inside a sign proposal."""

    description: Annotated[str, DataClass.DESCRIPTION]
    as_printed: Annotated[str, DataClass.TXN_AMOUNT]
    as_recorded: Annotated[str, DataClass.TXN_AMOUNT]


class ImportConfirmationAccountCandidate(TypedDict, total=False):
    """One existing-account candidate inside an import proposal.

    No confidence field, for the same reason as ``LinkCandidateRow``: the
    resolver's number was a per-signal constant no input could move, and a
    reader treating it as this candidate's score was reading a label.
    ``overlap_matched`` / ``overlap_comparable`` are the measurement.
    """

    account_id: Annotated[str, DataClass.RECORD_ID]
    account_name: Annotated[str, DataClass.USER_NOTE]
    signal: Annotated[str, DataClass.TXN_TYPE]
    overlap_matched: Annotated[int, DataClass.AGGREGATE]
    overlap_comparable: Annotated[int, DataClass.AGGREGATE]
    #: Posting-lag tolerance, in days, that ``overlap_matched`` was counted at —
    #: see ``LinkCandidateRow.overlap_window_days``.
    overlap_window_days: Annotated[int, DataClass.AGGREGATE]
    overlap_window_start: Annotated[str | None, DataClass.TXN_DATE]
    overlap_window_end: Annotated[str | None, DataClass.TXN_DATE]


class ImportCreatedAccount(TypedDict, total=False):
    """One canonical account an import minted.

    The first two fields and classes are an existing-account candidate's: a
    minted account is the account a candidate would have been, and USER_NOTE is
    what ``core.dim_accounts.account_name`` carries everywhere else — because
    ``account_name`` here IS that label, derived at mint time from the same seed
    registries the model joins, so this row and ``accounts`` name the account
    identically.

    There is no ``source_account_key`` field, because an OFX ``<ACCTID>`` can be
    an account number and the opaque ``account_id`` already names the row.
    ``account_name`` may still be built from a file's own account column — it is
    the model's top derived rung — but only in the display-safe form the
    importer writes to ``raw.tabular_accounts.account_label``, with embedded
    account numbers masked and a label carrying no letter rejected outright as
    an account number wearing a name's column heading.
    """

    account_id: Annotated[str, DataClass.RECORD_ID]
    account_name: Annotated[str, DataClass.USER_NOTE]
    currency_code: Annotated[str | None, DataClass.CURRENCY]


class ImportBoundAccount(TypedDict):
    """The account one approval put a retried file into.

    The fields and classes of ``ImportCreatedAccount``, for an account that
    already existed when the file loaded.
    """

    account_id: Annotated[str, DataClass.RECORD_ID]
    account_name: Annotated[str, DataClass.USER_NOTE]


class ImportRetriedFile(TypedDict, total=False):
    """One inbox PDF retried because its layout's question was just answered.

    Classed field by field as the inbox drain's entries are. A key with nothing
    to say is omitted.
    """

    filename: Annotated[str, DataClass.RECORD_ID]
    # imported, already_imported, confirmation_required, failed or waiting.
    status: Annotated[str, DataClass.TXN_TYPE]
    # Where the file is now, relative to the inbox root.
    moved_to: Annotated[str, DataClass.RECORD_ID]
    outcome: Annotated[str, DataClass.TXN_TYPE]
    row_count: Annotated[int, DataClass.AGGREGATE]
    sidecar: Annotated[str, DataClass.RECORD_ID]
    # The question it now asks, or why the run stopped before a waiting file:
    # inbox_busy, time_limit or error.
    reason: Annotated[str, DataClass.TXN_TYPE]
    error_code: Annotated[str, DataClass.TXN_TYPE]
    message: Annotated[str, DataClass.DESCRIPTION]
    import_id: Annotated[str, DataClass.RECORD_ID]
    accounts_created: list[ImportCreatedAccount]
    # Present only when the confirmed file's approval also settled this account.
    bound_account: ImportBoundAccount
    sign_correction_suggested: Annotated[bool, DataClass.TXN_TYPE]
    sign_override_replayed: Annotated[bool, DataClass.TXN_TYPE]
    diagnosis: ImportDiagnosisPayload
    choices: list[ImportChoicePayload]


class ImportConfirmationAccountProposal(TypedDict, total=False):
    """One source-account resolution proposal."""

    source_account_key: Annotated[str, DataClass.ACCOUNT_IDENTIFIER]
    # The one key in this proposal a masking surface leaves readable, and
    # deliberately so: source_account_key is CRITICAL, so an agent reading a
    # gated response has no other way to name which account it is answering.
    # A positional referent ("@0") discloses nothing beyond how many accounts
    # the file the caller already holds contains.
    proposal_ref: Annotated[str, DataClass.RECORD_ID]
    proposed_account_id: Annotated[str | None, DataClass.RECORD_ID]
    is_new: Annotated[bool, DataClass.TXN_TYPE]
    adopted_via: Annotated[str | None, DataClass.TXN_TYPE]
    requires_confirm: Annotated[bool, DataClass.TXN_TYPE]
    candidates: list[ImportConfirmationAccountCandidate]
    # What the account is called if it is created and nobody names it.
    suggested_name: Annotated[str, DataClass.USER_NOTE]


class ImportConfirmationPayload(TypedDict, total=False):
    """Typed detector proposal carried by an ``import_files`` result row."""

    channel: Annotated[str, DataClass.TXN_TYPE]
    tier: Annotated[str, DataClass.AGGREGATE]
    score: Annotated[float, DataClass.AGGREGATE]
    reason: Annotated[str, DataClass.TXN_TYPE]
    error_message: Annotated[str, DataClass.DESCRIPTION]
    proposed_mapping: Annotated[dict[str, str], DataClass.TXN_TYPE]
    samples: Annotated[dict[str, list[str]], DataClass.DESCRIPTION]
    flagged: Annotated[list[str], DataClass.TXN_TYPE]
    missing_required: Annotated[list[str], DataClass.TXN_TYPE]
    unmapped_columns: Annotated[list[str], DataClass.TXN_TYPE]
    bridge_payload: ImportConfirmationBridgePayload | None
    ai_assistance: ImportConfirmationAIAssistance | None
    sign_convention: Annotated[str | None, DataClass.TXN_TYPE]
    sign_prior_convention: Annotated[str | None, DataClass.TXN_TYPE]
    sign_evidence: Annotated[list[str], DataClass.DESCRIPTION]
    sign_sample_rows: list[ImportConfirmationSignSample]
    sign_positive_row_count: Annotated[int | None, DataClass.AGGREGATE]
    sign_negative_row_count: Annotated[int | None, DataClass.AGGREGATE]
    layout_key: Annotated[str | None, DataClass.RECORD_ID]
    # How many files in this run wait on the same question as this one.
    files_waiting: Annotated[int, DataClass.AGGREGATE]
    account_proposals: list[ImportConfirmationAccountProposal]
    # The disputed row(s) behind reason='header_position_ambiguous',
    # allowlisted (disputed_row_fields, applied in confirmation_payload_dict)
    # to only the date/amount/description cells that answer "is this a
    # transaction?" — every other cell is OMITTED, not masked (identifiers.md
    # "Account identifiers": no shape-based masker closes the short-key hole).
    # DESCRIPTION like samples above — already filtered, not relying on the
    # tier alone.
    header_position_ambiguous_rows: Annotated[
        list[dict[str, str]], DataClass.DESCRIPTION
    ]


@row_set(NO_ROW_SET)
@dataclass(frozen=True, slots=True)
class CLITabularPreviewPayload:
    """``import preview --output json`` for a CSV or Excel file."""

    status: Annotated[Literal["preview"], DataClass.TXN_TYPE]
    file: Annotated[str, DataClass.RECORD_ID]
    rows_read: Annotated[int, DataClass.AGGREGATE]
    columns: Annotated[list[str], DataClass.TXN_TYPE]
    mapping: Annotated[dict[str, str], DataClass.TXN_TYPE]
    outcome: Annotated[str, DataClass.TXN_TYPE]
    row_count: Annotated[int, DataClass.AGGREGATE]
    row_kind: Annotated[str, DataClass.TXN_TYPE]
    sheet: Annotated[str | None, DataClass.TXN_TYPE] = None
    other_sheets: Annotated[list[str], DataClass.TXN_TYPE] = field(default_factory=list)
    header_position_ambiguous: Annotated[bool, DataClass.AGGREGATE] = False
    header_position_ambiguous_rows: Annotated[
        list[dict[str, str]], DataClass.DESCRIPTION
    ] = field(default_factory=list)


@row_set(NO_ROW_SET)
@dataclass(frozen=True, slots=True)
class CLIConfirmationRequiredPayload:
    """The CLI's ``confirmation_required`` envelope ``data``.

    A dataclass rather than the ``ImportConfirmationPayload`` TypedDict it
    otherwise mirrors, because ``render_or_json`` gates the redaction walk on
    ``type(envelope.data)`` and a TypedDict instance is a bare ``dict`` at
    runtime — it carries no annotation to find, so the walk is skipped and
    ``account_proposals[].source_account_key`` (the institution's own account
    number on the OFX channel) ships in cleartext on the surface built to be
    machine-read.

    Distinct from MCP's ``ImportConfirmRequiredPayload``, which requires a
    ``preview_id`` the CLI never mints — previews are an MCP concept. The nested
    types are shared, so both surfaces mask the same fields by the same
    declarations rather than by two hand-maintained lists.

    Every field is emitted unconditionally, matching the dict this replaced:
    ``confirmation_payload_dict`` returns all keys on every channel, so the
    serialized shape is unchanged.
    """

    status: Annotated[str, DataClass.TXN_TYPE]
    channel: Annotated[str, DataClass.TXN_TYPE]
    tier: Annotated[str, DataClass.AGGREGATE]
    score: Annotated[float, DataClass.AGGREGATE]
    reason: Annotated[str, DataClass.TXN_TYPE]
    # str, not str | None: the only construction path is
    # confirmation_payload_dict(), and ConfirmationRequired.error_message
    # defaults to "". Matches ImportConfirmationPayload, the type this mirrors
    # field for field.
    error_message: Annotated[str, DataClass.DESCRIPTION]
    proposed_mapping: Annotated[dict[str, str], DataClass.TXN_TYPE]
    samples: Annotated[dict[str, list[str]], DataClass.DESCRIPTION]
    flagged: Annotated[list[str], DataClass.TXN_TYPE]
    missing_required: Annotated[list[str], DataClass.TXN_TYPE]
    unmapped_columns: Annotated[list[str], DataClass.TXN_TYPE]
    bridge_payload: ImportConfirmationBridgePayload | None
    ai_assistance: ImportConfirmationAIAssistance | None
    sign_convention: Annotated[str | None, DataClass.TXN_TYPE]
    sign_prior_convention: Annotated[str | None, DataClass.TXN_TYPE]
    sign_evidence: Annotated[list[str], DataClass.DESCRIPTION]
    sign_sample_rows: list[ImportConfirmationSignSample]
    sign_positive_row_count: Annotated[int | None, DataClass.AGGREGATE]
    sign_negative_row_count: Annotated[int | None, DataClass.AGGREGATE]
    layout_key: Annotated[str | None, DataClass.RECORD_ID]
    # How many files in this run wait on the same question as this one.
    files_waiting: Annotated[int, DataClass.AGGREGATE]
    account_proposals: list[ImportConfirmationAccountProposal]
    # Mirrors ImportConfirmationPayload's field of the same name; already
    # allowlisted by confirmation_payload_dict (disputed_row_fields).
    header_position_ambiguous_rows: Annotated[
        list[dict[str, str]], DataClass.DESCRIPTION
    ]
    outcome: Annotated[str, DataClass.TXN_TYPE]
    row_count: Annotated[int, DataClass.AGGREGATE]
    row_kind: Annotated[str, DataClass.TXN_TYPE]


@row_set(NO_ROW_SET)
@dataclass(frozen=True, slots=True)
class ImportPerFileRow:
    """Per-file outcome inside ImportFilesPayload.files."""

    path: Annotated[str, DataClass.RECORD_ID]
    status: Annotated[str, DataClass.TXN_TYPE]
    source_type: Annotated[str | None, DataClass.TXN_TYPE]
    rows_loaded: Annotated[int | None, DataClass.AGGREGATE]
    import_id: Annotated[str | None, DataClass.RECORD_ID]
    error: Annotated[str | None, DataClass.DESCRIPTION]
    # Stable classification of `error` (e.g. infra_permission_denied), or None
    # when the exception was unclassified and `error` is just its class name.
    # A closed vocabulary of codes, never free text → TXN_TYPE (LOW).
    error_code: Annotated[str | None, DataClass.TXN_TYPE] = None
    # Actionable recovery advice paired with `error_code` (e.g. the chmod/chown
    # or macOS Full-Disk-Access instruction). Prose that may name the failing
    # path, exactly like `error` → DESCRIPTION (MEDIUM).
    hint: Annotated[str | None, DataClass.DESCRIPTION] = None
    # Structured facts behind `error_code` — errno, platform, and
    # protected_root on the macOS permission branch — so an agent branches on
    # data instead of matching `hint` prose. DESCRIPTION, not TXN_TYPE:
    # `error_code` is a closed vocabulary, but this is an open-shaped dict
    # mirroring whatever `UserError.details` carries, so it is classified by
    # its worst plausible content rather than today's. It only ever appears
    # alongside `error`, so the row's effective tier is unchanged.
    details: Annotated[dict[str, Any] | None, DataClass.DESCRIPTION] = None
    sign_correction_suggested: Annotated[bool, DataClass.TXN_TYPE] = False
    # The sign convention a tabular import guessed when every amount was
    # positive, or None when the sign was never ambiguous. Mirrors
    # `ImportResult.sign_assumed`; a closed vocabulary of conventions, so
    # TXN_TYPE like the two sign flags beside it.
    sign_assumed: Annotated[str | None, DataClass.TXN_TYPE] = None
    # True when a saved `sign=` override replayed onto this PDF, bypassing the
    # credit-card marker detector for its format.
    sign_override_replayed: Annotated[bool, DataClass.TXN_TYPE] = False
    # Accounts this file minted. A first-contact mint no longer raises a
    # confirmation, so this row is where an agent learns an account came into
    # existence; empty on every re-import, which is the common case.
    accounts_created: list[ImportCreatedAccount] = field(default_factory=list)
    # A staged preview for a PDF released under disclosure consent, ready for
    # import_confirm(preview_id=..., bridge_response=...); None otherwise.
    preview_id: Annotated[str | None, DataClass.RECORD_ID] = None
    # Populated only when status == "confirmation_required": typed detector
    # proposal + samples + flagged + missing_required so nested CRITICAL PDF
    # bridge values receive the same redaction as import_preview.
    confirmation_payload: ImportConfirmationPayload | None = None
    # What the file came to, equal to `app.import_log.outcome` when the attempt
    # wrote a row. Closed vocabulary (`IMPORT_OUTCOMES`, plus `already_imported`
    # for a repeat file, which writes none) → TXN_TYPE.
    outcome: Annotated[str | None, DataClass.TXN_TYPE] = None
    row_count: Annotated[int, DataClass.AGGREGATE] = 0
    # What `row_count` counts: "transactions" or "table_rows".
    row_kind: Annotated[str, DataClass.TXN_TYPE] = "transactions"
    # Why the file needs help and what the person can do, in the order to offer
    # it. Empty for a file that does not, and `choices` once they chose AI help.
    diagnosis: ImportDiagnosisPayload | None = None
    choices: list[ImportChoicePayload] = field(default_factory=list)


# ---------------------------------------------------------------------------
# import_files — top-level payload
# ---------------------------------------------------------------------------


@row_set("files")
@dataclass(frozen=True, slots=True)
class ImportFilesPayload:
    """Payload for ``import_files`` — batch import result."""

    imported_count: Annotated[int, DataClass.AGGREGATE]
    failed_count: Annotated[int, DataClass.AGGREGATE]
    total_count: Annotated[int, DataClass.AGGREGATE]
    transforms_applied: Annotated[bool, DataClass.TXN_TYPE]
    transforms_duration_seconds: Annotated[float | None, DataClass.AGGREGATE]
    transforms_error: Annotated[str | None, DataClass.DESCRIPTION]
    files: list[ImportPerFileRow]
    # Files the import log already held: a success that loaded nothing.
    already_imported_count: Annotated[int, DataClass.AGGREGATE] = 0
    # Accepted transfers this import's refresh reversed (AGGREGATE, Tier.LOW).
    transfers_retired: Annotated[int, DataClass.AGGREGATE] = 0
    # This import's own refresh, step by step. Named exactly as
    # `RefreshRunPayload` names them, and built by the same flattener, so an
    # agent reading import_files and refresh_run learns one vocabulary. See
    # that payload for why each step's counts and error live in `stages` while
    # these lists stay beside it.
    stages: list[RefreshStageRow] = field(default_factory=list)
    identity_errors: Annotated[list[str], DataClass.TXN_TYPE] = field(
        default_factory=list
    )
    rate_pairs_failed: Annotated[list[str], DataClass.CURRENCY] = field(
        default_factory=list
    )
    rate_pairs_unsupported: Annotated[list[str], DataClass.CURRENCY] = field(
        default_factory=list
    )
    rate_pairs_discarded: Annotated[list[str], DataClass.CURRENCY] = field(
        default_factory=list
    )
    # One consent request covering every PDF in this call that needs AI help;
    # None when no file is waiting on disclosure consent.
    consent_request: ImportConsentRequest | None = None
    # Files per outcome; outcomes no file came to are omitted.
    outcome_counts: Annotated[dict[str, int], DataClass.AGGREGATE] = field(
        default_factory=dict
    )
    # Inbox PDFs this call also retried; they are not in `files` or its counts.
    retried_files: list[ImportRetriedFile] = field(default_factory=list)
    files_still_waiting: Annotated[int, DataClass.AGGREGATE] = 0


# ---------------------------------------------------------------------------
# import_preview — nested format info + top-level payload
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class ImportFormatInfoPayload:
    """File format metadata sub-object inside ImportPreviewPayload."""

    file_type: Annotated[str, DataClass.TXN_TYPE]
    delimiter: Annotated[str | None, DataClass.TXN_TYPE]
    encoding: Annotated[str | None, DataClass.TXN_TYPE]
    file_size_bytes: Annotated[int | None, DataClass.AGGREGATE]


@row_set(NO_ROW_SET)
@dataclass(frozen=True, slots=True)
class ImportPreviewPayload:
    """Payload for ``import_preview`` — structure and sample of a file.

    ``sample_values`` carries raw file content that may include PII
    (merchant names, description text); annotated as DESCRIPTION (MEDIUM)
    so the middleware applies the appropriate consent gate.
    ``header_position_ambiguous_rows`` is raw file content the same way —
    the actual disputed row(s) ``header_position_ambiguous`` names, so a
    confirm asking "is this a transaction?" shows the row in question
    instead of just the fact that one exists (design-principles.md, "Magic
    stays visible"). Each row is ``{dest_field: cell}`` for only the
    date/amount/description fields that answer that question
    (``disputed_row_fields``) — every other cell is omitted, never shown.
    """

    file: Annotated[str, DataClass.RECORD_ID]
    format: ImportFormatInfoPayload
    # column mapping fields — all metadata / structure, Tier.LOW
    mapping: Annotated[dict[str, Any], DataClass.TXN_TYPE]
    confidence: Annotated[str | None, DataClass.AGGREGATE]
    date_format: Annotated[str | None, DataClass.TXN_TYPE]
    number_format: Annotated[str | None, DataClass.TXN_TYPE]
    sign_convention: Annotated[str | None, DataClass.TXN_TYPE]
    is_multi_account: Annotated[bool | None, DataClass.TXN_TYPE]
    unmapped_columns: Annotated[list[str], DataClass.TXN_TYPE]
    flagged_fields: Annotated[list[str], DataClass.TXN_TYPE]
    # raw file content — may contain PII → DESCRIPTION (MEDIUM)
    sample_values: Annotated[dict[str, Any], DataClass.DESCRIPTION]
    rows_read: Annotated[int, DataClass.AGGREGATE]
    rows_skipped_trailing: Annotated[int, DataClass.AGGREGATE]
    skip_rows: Annotated[int, DataClass.AGGREGATE]
    has_header: Annotated[bool, DataClass.AGGREGATE]
    rows_in_file: Annotated[int, DataClass.AGGREGATE]
    outcome: Annotated[str, DataClass.TXN_TYPE]
    row_count: Annotated[int, DataClass.AGGREGATE]
    row_kind: Annotated[str, DataClass.TXN_TYPE]
    sheet: Annotated[str | None, DataClass.TXN_TYPE] = None
    other_sheets: Annotated[list[str], DataClass.TXN_TYPE] = field(default_factory=list)
    header_position_ambiguous: Annotated[bool, DataClass.AGGREGATE] = False
    header_position_ambiguous_rows: Annotated[
        list[dict[str, str]], DataClass.DESCRIPTION
    ] = field(default_factory=list)
    diagnosis: ImportDiagnosisPayload | None = None
    choices: list[ImportChoicePayload] = field(default_factory=list)


class _ResultOutcome(BaseModel):
    """What the file came to, or for a preview what importing it would report."""

    outcome: Annotated[str, DataClass.TXN_TYPE]
    row_count: Annotated[int, DataClass.AGGREGATE]
    row_kind: Annotated[str, DataClass.TXN_TYPE]


@row_set(NO_ROW_SET)
class ImportTabularPreviewCoarsePayload(_ResultOutcome):
    """Persisted tabular preview plus its confirmable trust-state handle."""

    model_config = ConfigDict(frozen=True)

    kind: Annotated[Literal["tabular"], DataClass.TXN_TYPE] = "tabular"
    preview_id: Annotated[str, DataClass.RECORD_ID]
    expires_at: Annotated[str, DataClass.TIMESTAMP_OBSERVABILITY]
    file: Annotated[str, DataClass.RECORD_ID]
    format: ImportFormatInfoPayload
    mapping: Annotated[dict[str, Any], DataClass.TXN_TYPE]
    confidence: Annotated[str | None, DataClass.AGGREGATE]
    date_format: Annotated[str | None, DataClass.TXN_TYPE]
    number_format: Annotated[str | None, DataClass.TXN_TYPE]
    sign_convention: Annotated[str | None, DataClass.TXN_TYPE]
    is_multi_account: Annotated[bool | None, DataClass.TXN_TYPE]
    unmapped_columns: Annotated[list[str], DataClass.TXN_TYPE]
    flagged_fields: Annotated[list[str], DataClass.TXN_TYPE]
    sample_values: Annotated[dict[str, Any], DataClass.DESCRIPTION]
    rows_read: Annotated[int, DataClass.AGGREGATE]
    rows_skipped_trailing: Annotated[int, DataClass.AGGREGATE]
    skip_rows: Annotated[int, DataClass.AGGREGATE]
    has_header: Annotated[bool, DataClass.AGGREGATE]
    rows_in_file: Annotated[int, DataClass.AGGREGATE]
    sheet: Annotated[str | None, DataClass.TXN_TYPE] = None
    other_sheets: Annotated[list[str], DataClass.TXN_TYPE] = Field(default_factory=list)
    header_position_ambiguous: Annotated[bool, DataClass.AGGREGATE] = False
    header_position_ambiguous_rows: Annotated[
        list[dict[str, str]], DataClass.DESCRIPTION
    ] = Field(default_factory=list)
    diagnosis: ImportDiagnosisPayload | None = None
    choices: list[ImportChoicePayload] = Field(default_factory=list)


@row_set("rows")
class ImportBridgeTablePreview(BaseModel):
    """One bridge table whose cells remain usable for recipe generation."""

    model_config = ConfigDict(frozen=True)

    page: Annotated[int, DataClass.AGGREGATE]
    header: Annotated[list[str], DataClass.TXN_TYPE]
    rows: list[list[Annotated[str, DataClass.DESCRIPTION]]]


@row_set("tables_preview")
class ImportBridgeStatementPayload(BaseModel):
    """Raw PDF bridge request whose statement content must remain usable."""

    model_config = ConfigDict(frozen=True)

    source_file: Annotated[str, DataClass.RECORD_ID]
    document_text: Annotated[str, DataClass.DESCRIPTION]
    tables_preview: list[ImportBridgeTablePreview]
    fingerprint: Annotated[dict[str, Any], DataClass.DESCRIPTION]
    request_kind: Annotated[str, DataClass.TXN_TYPE]
    saved_recipe_for_re_derive: Annotated[
        dict[str, Any] | None,
        DataClass.DESCRIPTION,
    ] = None


class ImportPdfBridgePreviewPayload(_ResultOutcome):
    """Confirmable PDF bridge preview."""

    model_config = ConfigDict(frozen=True)

    kind: Annotated[Literal["pdf_bridge"], DataClass.TXN_TYPE] = "pdf_bridge"
    preview_id: Annotated[str, DataClass.RECORD_ID]
    expires_at: Annotated[str, DataClass.TIMESTAMP_OBSERVABILITY]
    status: Annotated[str, DataClass.TXN_TYPE]
    channel: Annotated[str, DataClass.TXN_TYPE]
    file: Annotated[str, DataClass.RECORD_ID]
    tier: Annotated[str, DataClass.AGGREGATE]
    score: Annotated[float, DataClass.AGGREGATE]
    reason: Annotated[str, DataClass.TXN_TYPE]
    bridge_payload: ImportBridgeStatementPayload
    # No choices: the person already chose AI help.
    diagnosis: ImportDiagnosisPayload | None = None


class ImportPdfDirectPreviewPayload(_ResultOutcome):
    """Deterministic or seed PDF preview routed directly to import_files."""

    model_config = ConfigDict(frozen=True)

    kind: Annotated[
        Literal["pdf_deterministic", "pdf_seed"],
        DataClass.TXN_TYPE,
    ]
    preview_id: Annotated[str, DataClass.RECORD_ID]
    expires_at: Annotated[str, DataClass.TIMESTAMP_OBSERVABILITY]
    status: Annotated[str, DataClass.TXN_TYPE]
    file: Annotated[str, DataClass.RECORD_ID]
    channel: Annotated[str, DataClass.TXN_TYPE]
    deterministic: Annotated[bool, DataClass.TXN_TYPE]
    decision_reason: Annotated[str, DataClass.TXN_TYPE]
    confidence: Annotated[float, DataClass.AGGREGATE]
    fingerprint: Annotated[dict[str, Any] | None, DataClass.DESCRIPTION]


class ImportPdfSignSample(BaseModel):
    """Printed-versus-recorded sign sample."""

    model_config = ConfigDict(frozen=True)

    description: Annotated[str, DataClass.DESCRIPTION]
    as_printed: Annotated[str, DataClass.TXN_AMOUNT]
    as_recorded: Annotated[str, DataClass.TXN_AMOUNT]


@row_set(NO_ROW_SET)
class ImportPdfSignPreviewPayload(_ResultOutcome):
    """Human-confirmable credit-card sign inversion preview."""

    model_config = ConfigDict(frozen=True)

    kind: Annotated[Literal["pdf_sign"], DataClass.TXN_TYPE] = "pdf_sign"
    preview_id: Annotated[str, DataClass.RECORD_ID]
    expires_at: Annotated[str, DataClass.TIMESTAMP_OBSERVABILITY]
    status: Annotated[str, DataClass.TXN_TYPE]
    channel: Annotated[str, DataClass.TXN_TYPE]
    file: Annotated[str, DataClass.RECORD_ID]
    tier: Annotated[str, DataClass.AGGREGATE]
    score: Annotated[float, DataClass.AGGREGATE]
    reason: Annotated[str, DataClass.TXN_TYPE]
    error_message: Annotated[str, DataClass.DESCRIPTION]
    sign_convention: Annotated[str, DataClass.TXN_TYPE]
    sign_evidence: Annotated[list[str], DataClass.DESCRIPTION]
    sign_sample_rows: list[ImportPdfSignSample]
    sign_positive_row_count: Annotated[int | None, DataClass.AGGREGATE] = None
    sign_negative_row_count: Annotated[int | None, DataClass.AGGREGATE] = None


@row_set(NO_ROW_SET)
class ImportAIAssistanceRequiredPayload(BaseModel):
    """A PDF needs AI help; nothing from the document is in this payload.

    Not staged: there is nothing to confirm until consent releases content.
    """

    model_config = ConfigDict(frozen=True)

    kind: Annotated[Literal["pdf_ai_assistance"], DataClass.TXN_TYPE] = (
        "pdf_ai_assistance"
    )
    status: Annotated[Literal["ai_assistance_required"], DataClass.TXN_TYPE] = (
        "ai_assistance_required"
    )
    channel: Annotated[Literal["pdf"], DataClass.TXN_TYPE] = "pdf"
    consent_request: ImportConsentRequest
    outcome: Annotated[str, DataClass.TXN_TYPE] = "needs_help"
    row_count: Annotated[int, DataClass.AGGREGATE] = 0
    row_kind: Annotated[str, DataClass.TXN_TYPE] = "transactions"
    diagnosis: ImportDiagnosisPayload | None = None
    choices: list[ImportChoicePayload] = Field(default_factory=list)


ImportPreviewCoarsePayload = Annotated[
    ImportTabularPreviewCoarsePayload
    | ImportPdfBridgePreviewPayload
    | ImportPdfDirectPreviewPayload
    | ImportPdfSignPreviewPayload
    | ImportAIAssistanceRequiredPayload,
    Field(discriminator="kind"),
]


# ---------------------------------------------------------------------------
# import_status — top-level payload
# ---------------------------------------------------------------------------


@row_set("records")
@dataclass(frozen=True, slots=True)
class ImportStatusPayload:
    """Payload for ``import_status`` — list of past import log records.

    ``records`` is ``list[dict[str, Any]]`` (opaque DB rows) annotated as
    AGGREGATE so the walker does not recurse into potentially mixed-tier dict
    fields, keeping the payload at Tier.LOW — matching the tool's
    ``sensitivity="low"`` declaration.
    """

    records: Annotated[list[dict[str, Any]], DataClass.AGGREGATE]


# ---------------------------------------------------------------------------
# moneybin import status — per-table row counts and date spans
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class ImportRawTableRow:
    """One ``raw.*`` table's row count and transaction date span."""

    schema: Annotated[str, DataClass.TXN_TYPE]
    table: Annotated[str, DataClass.TXN_TYPE]
    rows: Annotated[int, DataClass.AGGREGATE]
    # The span of a table's transactions, not one transaction's date: it names
    # no record and is the same fact the row count is. TXN_DATE would mask the
    # only two values this view exists to show.
    date_min: Annotated[str | None, DataClass.AGGREGATE]
    date_max: Annotated[str | None, DataClass.AGGREGATE]


@row_set("tables")
@dataclass(frozen=True, slots=True)
class ImportRawSummaryPayload:
    """Payload for ``moneybin import status`` — what has been ingested so far.

    Distinct from ``ImportStatusPayload`` despite the near-collision in the
    command names: that one lists import *batches* (`moneybin import history`,
    MCP ``import_status``); this one counts *rows per raw table*.
    """

    database: Annotated[str, DataClass.RECORD_ID]
    tables: list[ImportRawTableRow]
    exists: Annotated[bool, DataClass.TXN_TYPE]


# ---------------------------------------------------------------------------
# import_revert — top-level payload
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class ImportRevertPayload:
    """Payload for ``import_revert`` — revert confirmation."""

    import_id: Annotated[str, DataClass.RECORD_ID]
    status: Annotated[str, DataClass.TXN_TYPE]
    rows_deleted: Annotated[int | None, DataClass.AGGREGATE]


@dataclass(frozen=True, slots=True)
class ImportSavedFormatDeletePayload:
    """Payload for audited user-saved format deletion via ``import_revert``."""

    format_name: Annotated[str, DataClass.RECORD_ID]
    status: Annotated[Literal["deleted"], DataClass.TXN_TYPE]
    operation_id: Annotated[str, DataClass.RECORD_ID]


# ---------------------------------------------------------------------------
# import formats — per-format row + top-level payload
# ---------------------------------------------------------------------------


@row_set(NO_ROW_SET)
@dataclass(frozen=True, slots=True)
class ImportFormatRow:
    """One tabular format entry in ``ImportFormatsPayload.formats``."""

    name: Annotated[str, DataClass.RECORD_ID]
    institution_name: Annotated[str | None, DataClass.INSTITUTION]
    file_type: Annotated[str, DataClass.TXN_TYPE]
    sign_convention: Annotated[str | None, DataClass.TXN_TYPE]
    date_format: Annotated[str | None, DataClass.TXN_TYPE]
    number_format: Annotated[str | None, DataClass.TXN_TYPE]
    multi_account: Annotated[bool, DataClass.TXN_TYPE]
    header_signature: Annotated[list[str] | None, DataClass.DESCRIPTION]
    source: Annotated[Literal["builtin", "user"], DataClass.TXN_TYPE] = "builtin"
    type: Annotated[Literal["tabular"], DataClass.TXN_TYPE] = "tabular"


@dataclass(frozen=True, slots=True)
class ImportPdfFormatRow:
    """One PDF format entry in ``ImportFormatsPayload.formats`` (Phase 2a)."""

    name: Annotated[str, DataClass.RECORD_ID]
    institution_name: Annotated[str, DataClass.INSTITUTION]
    document_kind: Annotated[str, DataClass.TXN_TYPE]
    routing: Annotated[str, DataClass.TXN_TYPE]
    front_end: Annotated[str, DataClass.TXN_TYPE]
    version: Annotated[int, DataClass.AGGREGATE]
    times_used: Annotated[int, DataClass.AGGREGATE]
    last_used_at: Annotated[str | None, DataClass.TIMESTAMP_OBSERVABILITY]
    type: Annotated[Literal["pdf"], DataClass.TXN_TYPE] = "pdf"


ImportFormatEntry = ImportFormatRow | ImportPdfFormatRow
"""Either kind of format, told apart by its ``type`` field."""


@row_set("formats")
@dataclass(frozen=True, slots=True)
class ImportFormatsPayload:
    """Payload for ``import formats list`` — every available format, tabular and PDF.

    One list with a ``type`` discriminator rather than a list per kind: the
    caller filtering for PDFs writes ``jq '.data.formats | map(select(.type ==
    "pdf"))'`` and the caller wanting all of them writes nothing, where two
    sibling keys make both of those a special case. The `--type` CLI filter
    narrows the same list rather than selecting between keys.
    """

    formats: list[ImportFormatEntry]


# ---------------------------------------------------------------------------
# moneybin import formats show — the detail projection of one format
# ---------------------------------------------------------------------------


@row_set(NO_ROW_SET)
@dataclass(frozen=True, slots=True)
class ImportFormatDetail:
    """Everything stored about one tabular format.

    The list projection above is deliberately not this: a detail view carries
    the full column mapping and the trailing-row patterns, which are noise in a
    catalogue listing.
    """

    name: Annotated[str, DataClass.RECORD_ID]
    institution_name: Annotated[str | None, DataClass.INSTITUTION]
    file_type: Annotated[str, DataClass.TXN_TYPE]
    delimiter: Annotated[str | None, DataClass.TXN_TYPE]
    encoding: Annotated[str | None, DataClass.TXN_TYPE]
    skip_rows: Annotated[int | None, DataClass.AGGREGATE]
    sheet: Annotated[str | None, DataClass.TXN_TYPE]
    sign_convention: Annotated[str | None, DataClass.TXN_TYPE]
    date_format: Annotated[str | None, DataClass.TXN_TYPE]
    number_format: Annotated[str | None, DataClass.TXN_TYPE]
    multi_account: Annotated[bool, DataClass.TXN_TYPE]
    header_signature: Annotated[list[str] | None, DataClass.DESCRIPTION]
    field_mapping: Annotated[dict[str, str], DataClass.DESCRIPTION]
    skip_trailing_patterns: Annotated[list[str] | None, DataClass.DESCRIPTION]
    type: Annotated[Literal["tabular"], DataClass.TXN_TYPE] = "tabular"


@dataclass(frozen=True, slots=True)
class ImportPdfFormatDetail:
    """Everything stored about one PDF format, including its extraction recipe."""

    name: Annotated[str, DataClass.RECORD_ID]
    institution_name: Annotated[str, DataClass.INSTITUTION]
    document_kind: Annotated[str, DataClass.TXN_TYPE]
    routing: Annotated[str, DataClass.TXN_TYPE]
    front_end: Annotated[str, DataClass.TXN_TYPE]
    sign_convention: Annotated[str | None, DataClass.TXN_TYPE]
    date_format: Annotated[str | None, DataClass.TXN_TYPE]
    number_format: Annotated[str | None, DataClass.TXN_TYPE]
    version: Annotated[int, DataClass.AGGREGATE]
    times_used: Annotated[int, DataClass.AGGREGATE]
    last_used_at: Annotated[str | None, DataClass.TIMESTAMP_OBSERVABILITY]
    source: Annotated[str | None, DataClass.TXN_TYPE]
    # Anchors are verbatim statement lines.
    extraction_recipe: Annotated[dict[str, Any] | None, DataClass.PDF_STATEMENT_TEXT]
    type: Annotated[Literal["pdf"], DataClass.TXN_TYPE] = "pdf"


# ---------------------------------------------------------------------------
# import_inbox_sync — top-level payload
# ---------------------------------------------------------------------------


class ImportInboxProcessedEntry(TypedDict, total=False):
    """One file the inbox drain imported successfully.

    Declared rather than opaque for the same reason as
    ``ImportInboxPendingEntry``: ``accounts_created[].account_name`` is the
    resolved label ``core.dim_accounts`` stores for an account it just minted
    (USER_NOTE → MEDIUM), and an opaque ``dict[str, object]`` would have handed
    the whole row one class.
    Key omission is the contract — ``accounts_created`` is absent when the file
    adopted every account, which is the common re-import case.
    """

    filename: Annotated[str, DataClass.RECORD_ID]
    moved_to: Annotated[str, DataClass.RECORD_ID]
    transactions: Annotated[int, DataClass.AGGREGATE]
    file_type: Annotated[str, DataClass.TXN_TYPE]
    sign_correction_suggested: Annotated[bool, DataClass.TXN_TYPE]
    sign_override_replayed: Annotated[bool, DataClass.TXN_TYPE]
    accounts_created: list[ImportCreatedAccount]
    outcome: Annotated[str, DataClass.TXN_TYPE]
    row_count: Annotated[int, DataClass.AGGREGATE]
    row_kind: Annotated[str, DataClass.TXN_TYPE]


class ImportInboxFailedEntry(TypedDict, total=False):
    """One file the inbox drain could not import; keys are omitted, never null."""

    filename: Annotated[str, DataClass.RECORD_ID]
    error_code: Annotated[str, DataClass.TXN_TYPE]
    stage: Annotated[str, DataClass.TXN_TYPE]
    error_class: Annotated[str, DataClass.TXN_TYPE]
    message: Annotated[str, DataClass.DESCRIPTION]
    suggestion: Annotated[str, DataClass.DESCRIPTION]
    route_reason: Annotated[str, DataClass.TXN_TYPE]
    moved_to: Annotated[str, DataClass.RECORD_ID]
    sidecar: Annotated[str, DataClass.RECORD_ID]
    outcome: Annotated[str, DataClass.TXN_TYPE]
    row_count: Annotated[int, DataClass.AGGREGATE]
    row_kind: Annotated[str, DataClass.TXN_TYPE]
    # A balances-only file mints accounts without importing a transaction.
    accounts_created: list[ImportCreatedAccount]
    diagnosis: ImportDiagnosisPayload
    choices: list[ImportChoicePayload]


class ImportInboxPendingEntry(TypedDict, total=False):
    """One file the inbox drain routed to ``pending/`` awaiting confirmation.

    A TypedDict rather than a dataclass because key omission is this entry's
    contract: ``moved_to``, ``sidecar``, and ``account_proposals`` are absent
    when the file never moved or the gate carried no account proposal, and a
    dataclass would start emitting them as ``null`` on every row.

    Declared at all so the redaction walk can descend. The field this exists for
    is ``account_proposals[].source_account_key``, which on the OFX channel is
    the ``<ACCTID>`` the institution issued (ACCOUNT_IDENTIFIER → CRITICAL). An
    opaque ``dict[str, object]`` gives the walk one class for the whole entry,
    so the nested key inherited the entry's tier instead of its own.
    """

    filename: Annotated[str, DataClass.RECORD_ID]
    channel: Annotated[str, DataClass.TXN_TYPE]
    tier: Annotated[str, DataClass.AGGREGATE]
    score: Annotated[float, DataClass.AGGREGATE]
    reason: Annotated[str, DataClass.TXN_TYPE]
    moved_to: Annotated[str, DataClass.RECORD_ID]
    sidecar: Annotated[str, DataClass.RECORD_ID]
    account_proposals: list[ImportConfirmationAccountProposal]
    # The next four are present only for reason='sign_convention'.
    sign_convention: Annotated[str | None, DataClass.TXN_TYPE]
    sign_prior_convention: Annotated[str | None, DataClass.TXN_TYPE]
    layout_key: Annotated[str | None, DataClass.RECORD_ID]
    # How many files in this run wait on the same question as this one.
    files_waiting: Annotated[int, DataClass.AGGREGATE]
    outcome: Annotated[str, DataClass.TXN_TYPE]
    row_count: Annotated[int, DataClass.AGGREGATE]
    row_kind: Annotated[str, DataClass.TXN_TYPE]
    # Present only for reason='header_position_ambiguous'; already allowlisted
    # (disputed_row_fields) where the entry is built, same as
    # ImportConfirmationPayload's field of the same name. This is the live
    # drain summary; the persisted `.pending.yml` sidecar carries the
    # identical projection under the same key so a later
    # `import confirm --accept` also has evidence to show.
    header_position_ambiguous_rows: Annotated[
        list[dict[str, str]], DataClass.DESCRIPTION
    ]


@row_set(NO_ROW_SET)
@dataclass(frozen=True, slots=True)
class ImportInboxSyncPayload:
    """Payload for ``import_inbox_sync`` — drain result.

    ``skipped`` and ``ignored`` are opaque per-file metadata dicts with no PII
    fields; annotated as AGGREGATE (LOW).
    ``failed`` carries error strings and any accounts a balances-only file
    minted, so it is typed per-entry; see ``ImportInboxFailedEntry``.
    ``processed`` names the accounts a drain minted, so it is typed per-entry
    rather than opaque; see ``ImportInboxProcessedEntry``.
    ``pending`` carries the account-confirmation gate's proposals, so it is
    typed per-entry rather than opaque; see ``ImportInboxPendingEntry``.
    ``transforms_error`` is a free-text error string (DESCRIPTION, MEDIUM).
    """

    processed: list[ImportInboxProcessedEntry]
    failed: list[ImportInboxFailedEntry]
    pending: list[ImportInboxPendingEntry]
    skipped: Annotated[list[dict[str, object]], DataClass.AGGREGATE]
    ignored: Annotated[list[dict[str, object]], DataClass.AGGREGATE]
    transforms_applied: Annotated[bool, DataClass.TXN_TYPE]
    transforms_duration_seconds: Annotated[float | None, DataClass.AGGREGATE]
    transforms_error: Annotated[str | None, DataClass.DESCRIPTION]
    # Accepted transfers the drain's refresh reversed (AGGREGATE, Tier.LOW).
    transfers_retired: Annotated[int, DataClass.AGGREGATE] = 0
    # The drain's own refresh, step by step. Named exactly as
    # `RefreshRunPayload` names them, and built by the same flattener — see
    # that payload for why each step's counts and error live in `stages` while
    # these lists stay beside it.
    stages: list[RefreshStageRow] = field(default_factory=list)
    identity_errors: Annotated[list[str], DataClass.TXN_TYPE] = field(
        default_factory=list
    )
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
# import_inbox_pending — top-level payload
# ---------------------------------------------------------------------------


@row_set(NO_ROW_SET)
@dataclass(frozen=True, slots=True)
class ImportInboxPendingPayload:
    """Payload for ``import_inbox_pending`` — preview of pending inbox files.

    Both lists are opaque per-file metadata dicts (filenames, account hints);
    annotated as AGGREGATE (LOW) — no PII fields at this level.
    """

    would_process: Annotated[list[dict[str, object]], DataClass.AGGREGATE]
    ignored: Annotated[list[dict[str, object]], DataClass.AGGREGATE]


# ---------------------------------------------------------------------------
# Dormant consolidated import_status — selected discriminated sections
# ---------------------------------------------------------------------------


@row_set("records")
class ImportStatusImportsSection(BaseModel):
    """Paginated import-log rows inside the dormant consolidated status read."""

    model_config = ConfigDict(frozen=True)

    kind: Annotated[Literal["imports"], DataClass.TXN_TYPE] = "imports"
    records: Annotated[list[dict[str, Any]], DataClass.AGGREGATE]


@row_set("formats")
class ImportStatusFormatsSection(BaseModel):
    """Available tabular and PDF formats inside consolidated import status."""

    model_config = ConfigDict(frozen=True)

    kind: Annotated[Literal["formats"], DataClass.TXN_TYPE] = "formats"
    # One list with a `type` discriminator, matching ``ImportFormatsPayload``.
    formats: list[ImportFormatEntry] = Field(default_factory=list)


@row_set(NO_ROW_SET)
class ImportStatusInboxSection(BaseModel):
    """Pending inbox files inside consolidated import status."""

    model_config = ConfigDict(frozen=True)

    kind: Annotated[Literal["inbox"], DataClass.TXN_TYPE] = "inbox"
    would_process: Annotated[list[dict[str, object]], DataClass.AGGREGATE]
    ignored: Annotated[list[dict[str, object]], DataClass.AGGREGATE]


ImportStatusSection = Annotated[
    ImportStatusImportsSection | ImportStatusFormatsSection | ImportStatusInboxSection,
    Field(discriminator="kind"),
]


@row_set("sections")
class ImportStatusCoarsePayload(BaseModel):
    """Selected import status sections in deterministic request order."""

    model_config = ConfigDict(frozen=True)

    kind: Annotated[Literal["sections"], DataClass.TXN_TYPE] = "sections"
    sections: list[ImportStatusSection]


# ---------------------------------------------------------------------------
# import_labels_set — top-level payload (migrated from batch 4 stopgap)
# ---------------------------------------------------------------------------


@row_set("labels")
@dataclass(frozen=True, slots=True)
class ImportLabelsSetPayload:
    """Payload for ``import_labels_set`` — label update confirmation.

    ``labels`` is the final set of labels after the diff is applied;
    annotated as USER_NOTE (MEDIUM) since labels are user-authored strings
    that can contain arbitrary text.
    """

    import_id: Annotated[str, DataClass.RECORD_ID]
    labels: Annotated[list[str], DataClass.USER_NOTE]


@row_set(NO_ROW_SET)
class _ImportConfirmRefreshFields(_ResultOutcome):
    """The confirmed import's own refresh, named as ``ImportFilesPayload`` names it."""

    model_config = ConfigDict(frozen=True)

    transforms_applied: Annotated[bool, DataClass.TXN_TYPE] = False
    transforms_duration_seconds: Annotated[float | None, DataClass.AGGREGATE] = None
    transforms_error: Annotated[str | None, DataClass.DESCRIPTION] = None
    transfers_retired: Annotated[int, DataClass.AGGREGATE] = 0
    stages: list[RefreshStageRow] = Field(default_factory=list)
    identity_errors: Annotated[list[str], DataClass.TXN_TYPE] = Field(
        default_factory=list
    )
    rate_pairs_failed: Annotated[list[str], DataClass.CURRENCY] = Field(
        default_factory=list
    )
    rate_pairs_unsupported: Annotated[list[str], DataClass.CURRENCY] = Field(
        default_factory=list
    )
    rate_pairs_discarded: Annotated[list[str], DataClass.CURRENCY] = Field(
        default_factory=list
    )


@row_set(NO_ROW_SET)
class _ImportConfirmPdfFields(_ImportConfirmRefreshFields):
    """The other inbox PDFs that one layout answer retried."""

    model_config = ConfigDict(frozen=True)

    retried_files: list[ImportRetriedFile] = Field(default_factory=list)
    files_still_waiting: Annotated[int, DataClass.AGGREGATE] = 0


@row_set("accounts_created")
class ImportTabularConfirmCoarsePayload(_ImportConfirmRefreshFields):
    """Successful tabular preview confirmation."""

    model_config = ConfigDict(frozen=True)

    kind: Annotated[Literal["tabular_complete"], DataClass.TXN_TYPE] = (
        "tabular_complete"
    )
    preview_id: Annotated[str, DataClass.RECORD_ID]
    import_id: Annotated[str, DataClass.RECORD_ID]
    rows_loaded: Annotated[int, DataClass.AGGREGATE]
    merged_mapping: Annotated[dict[str, str], DataClass.TXN_TYPE]
    status: Annotated[Literal["complete"], DataClass.TXN_TYPE] = "complete"
    format_name: Annotated[str | None, DataClass.RECORD_ID] = None
    accounts_created: list[ImportCreatedAccount] = Field(default_factory=list)
    """Accounts this confirmed import minted; empty when it adopted existing ones."""


@row_set("accounts_created")
class ImportPdfBridgeAppliedPayload(_ImportConfirmPdfFields):
    """Successful PDF bridge confirmation."""

    model_config = ConfigDict(frozen=True)

    kind: Annotated[Literal["pdf_bridge_applied"], DataClass.TXN_TYPE] = (
        "pdf_bridge_applied"
    )
    preview_id: Annotated[str, DataClass.RECORD_ID]
    import_id: Annotated[str, DataClass.RECORD_ID]
    rows_loaded: Annotated[int, DataClass.AGGREGATE]
    merged_mapping: Annotated[dict[str, str], DataClass.TXN_TYPE]
    status: Annotated[Literal["applied"], DataClass.TXN_TYPE] = "applied"
    format_name: Annotated[str | None, DataClass.RECORD_ID]
    accounts_created: list[ImportCreatedAccount] = Field(default_factory=list)
    """Accounts this confirmed import minted; empty when it adopted existing ones."""


@row_set("accounts_created")
class ImportPdfSignAppliedPayload(_ImportConfirmPdfFields):
    """Successful human-confirmed PDF sign inversion."""

    model_config = ConfigDict(frozen=True)

    kind: Annotated[Literal["pdf_sign_applied"], DataClass.TXN_TYPE] = (
        "pdf_sign_applied"
    )
    preview_id: Annotated[str, DataClass.RECORD_ID]
    import_id: Annotated[str, DataClass.RECORD_ID]
    rows_loaded: Annotated[int, DataClass.AGGREGATE]
    status: Annotated[Literal["applied"], DataClass.TXN_TYPE] = "applied"
    format_name: Annotated[str | None, DataClass.RECORD_ID]
    accounts_created: list[ImportCreatedAccount] = Field(default_factory=list)
    """Accounts this confirmed import minted; empty when it adopted existing ones."""


@row_set(NO_ROW_SET)
class ImportAlreadyImportedPayload(_ImportConfirmPdfFields):
    """A confirmation of a file the import log already held: nothing loaded."""

    model_config = ConfigDict(frozen=True)

    kind: Annotated[Literal["already_imported"], DataClass.TXN_TYPE] = (
        "already_imported"
    )
    preview_id: Annotated[str, DataClass.RECORD_ID]
    import_id: Annotated[str, DataClass.RECORD_ID]
    """The earlier import that holds the file."""
    status: Annotated[Literal["already_imported"], DataClass.TXN_TYPE] = (
        "already_imported"
    )


@row_set(NO_ROW_SET)
class ImportPdfBridgeInvalidPayload(_ResultOutcome):
    """Retryable invalid PDF bridge response."""

    model_config = ConfigDict(frozen=True)

    kind: Annotated[Literal["pdf_bridge_invalid"], DataClass.TXN_TYPE] = (
        "pdf_bridge_invalid"
    )
    preview_id: Annotated[str, DataClass.RECORD_ID]
    status: Annotated[Literal["invalid"], DataClass.TXN_TYPE] = "invalid"
    reject_reason: Annotated[str | None, DataClass.DESCRIPTION]
    expected_row_count: Annotated[int, DataClass.AGGREGATE]
    actual_row_count: Annotated[int, DataClass.AGGREGATE]
    rows_diverged: Annotated[bool, DataClass.TXN_TYPE]
    diagnosis: ImportDiagnosisPayload
    choices: list[ImportChoicePayload]


@row_set(NO_ROW_SET)
class ImportConfirmRequiredPayload(_ResultOutcome):
    """A non-sign confirmation the confirm call could not resolve on its own.

    Typed rather than a raw dict because ``import_confirm`` is
    ``dynamic_classification=True``: the decorator masks by the payload's own
    type, which is what covers ``account_proposals[].source_account_key``
    (ACCOUNT_IDENTIFIER → CRITICAL), and refuses one that declares no classes.
    """

    model_config = ConfigDict(frozen=True)

    kind: Annotated[Literal["confirmation_required"], DataClass.TXN_TYPE] = (
        "confirmation_required"
    )
    preview_id: Annotated[str, DataClass.RECORD_ID]
    status: Annotated[Literal["confirmation_required"], DataClass.TXN_TYPE] = (
        "confirmation_required"
    )
    channel: Annotated[str, DataClass.TXN_TYPE]
    tier: Annotated[str, DataClass.AGGREGATE]
    score: Annotated[float, DataClass.AGGREGATE]
    reason: Annotated[str, DataClass.TXN_TYPE]
    error_message: Annotated[str | None, DataClass.DESCRIPTION] = None
    proposed_mapping: Annotated[dict[str, str], DataClass.TXN_TYPE] = Field(
        default_factory=dict
    )
    samples: Annotated[dict[str, list[str]], DataClass.DESCRIPTION] = Field(
        default_factory=dict
    )
    flagged: Annotated[list[str], DataClass.TXN_TYPE] = Field(default_factory=list)
    missing_required: Annotated[list[str], DataClass.TXN_TYPE] = Field(
        default_factory=list
    )
    unmapped_columns: Annotated[list[str], DataClass.TXN_TYPE] = Field(
        default_factory=list
    )
    bridge_payload: ImportConfirmationBridgePayload | None = None
    ai_assistance: ImportConfirmationAIAssistance | None = None
    account_proposals: list[ImportConfirmationAccountProposal] = Field(
        default_factory=list
    )
    # The disputed row(s) behind reason='header_position_ambiguous', already
    # allowlisted by confirmation_payload_dict (disputed_row_fields).
    # Declared here because import_next_steps() names this exact field — a
    # Pydantic model silently drops an undeclared kwarg (its default
    # extra='ignore'), so omitting this would let that step point at a field
    # this response never carries.
    header_position_ambiguous_rows: Annotated[
        list[dict[str, str]], DataClass.DESCRIPTION
    ] = Field(default_factory=list)

    # No sign_* fields: this payload is built only where the reason is NOT
    # sign_convention, so the proposal is never a SignConventionProposal and
    # every sign field would be a constant empty. Declaring sign_sample_rows
    # here would also enroll import_confirm in the money surface on TXN_AMOUNT
    # leaves it can never emit.


ImportConfirmCoarsePayload = Annotated[
    ImportTabularConfirmCoarsePayload
    | ImportPdfBridgeAppliedPayload
    | ImportPdfSignAppliedPayload
    | ImportAlreadyImportedPayload
    | ImportPdfBridgeInvalidPayload
    | ImportConfirmRequiredPayload,
    Field(discriminator="kind"),
]
