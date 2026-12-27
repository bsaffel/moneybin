"""Channel-agnostic confirm/confidence primitive.

`resolve_or_confirm` (added in a later task) is the single seam every
smart-import channel calls when it has detected a layout but does NOT
know whether to auto-load. Its inputs and outputs are the types in this
module.

Channel-specific known-layout lookup (saved tabular formats / pdf_formats
/ gsheet connection match) stays in the channel — the primitive is
invoked only when a confirm decision is needed.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Any, Literal

from moneybin.extractors.confidence import Confidence, Tier
from moneybin.extractors.tabular.formats import (
    DATE_TYPED_TABULAR_FIELDS,
    NumberFormatType,
)
from moneybin.extractors.tabular.formats import SignConventionType as SignConventionType
from moneybin.privacy.disclosure import AIHost
from moneybin.services.account_resolution_types import AccountProposalDict

if TYPE_CHECKING:
    from moneybin.services.import_service import TabularRead

Channel = Literal["tabular", "gsheet", "pdf", "ofx"]
ActorKind = Literal["human", "agent"]
ConfirmationReason = Literal[
    "unknown_layout",
    "validation_failure",
    "account_confirmation",
    "sign_convention",
    "unreadable_date",
    "header_row_consumed",
    "header_position_ambiguous",
    "ai_assistance_required",
]
ConfirmationOutcome = Literal["accepted", "overridden", "declined"]


@dataclass(frozen=True)
class ProposedMapping:
    """Detector output for tabular / gsheet channels.

    `field_mapping` is destination_field -> source_column. `sample_values`
    keys match `field_mapping` keys. `unmapped_columns` are source columns
    the detector did not consume (shown so the user can spot a missed dest).
    """

    field_mapping: dict[str, str]
    sample_values: dict[str, list[str]]
    unmapped_columns: tuple[str, ...]


@dataclass(frozen=True)
class BridgePayload:
    """PDF-channel bridge payload. Shape is channel-specific.

    v1 carries an opaque dict (the PDF extractor populates IR + extraction
    request); this gives `import_confirm` a stable signature without
    pulling PDF types into this module.
    """

    payload: dict[str, Any]


DisclosureApproval = Literal[
    "prompt", "agent_relay", "cli_prompt", "cli_flag", "remembered"
]


@dataclass(frozen=True)
class DisclosureConsent:
    """An already-verified consent to release one call's PDF content to ``host``.

    Adapters verify it (prompt, relay token, CLI flag or remembered grant); the
    service only acts on it. ``binding_id`` names a one-time consent,
    ``grant_id`` a remembered one. ``file_sha256s`` are the PDF digests the
    person consented to; ``None`` only for a remembered grant, which is not
    file-bound. A one-time consent releases nothing whose live digest is absent.
    """

    host: AIHost
    approved_via: DisclosureApproval
    grant_id: str | None
    binding_id: str | None
    remembered: bool
    file_sha256s: frozenset[str] | None

    def covers(self, file_sha256: str) -> bool:
        """Whether this consent may release the bytes with ``file_sha256``."""
        if self.file_sha256s is None:
            return self.approved_via == "remembered"
        return file_sha256 in self.file_sha256s


@dataclass(frozen=True)
class AIAssistanceRequired:
    """PDF-channel proposal raised before consent. Carries no document content."""

    file_path: str
    file_sha256: str
    decision_reason: str
    request_kind: str


@dataclass(frozen=True)
class SignConventionProposal:
    """Proposal to invert every amount's sign.

    Carried when a statement names itself a credit card (`evidence`) and the
    detector therefore proposes `negative_is_income`. The convention is not
    recoverable from the amounts — a card and a checking statement have identical
    sign distributions and both reconcile — so this proposal is never applied
    silently: the caller ratifies it, or overrides it with `sign=`.

    `sample_rows`, when the extractor can provide them, show the flip concretely:
    what the source printed vs what MoneyBin would record.
    """

    sign_convention: str
    evidence: tuple[str, ...]
    sample_rows: list[dict[str, str]]
    #: The convention this proposal would REPLACE, when one was already in force
    #: (a self-healed recipe that re-derived to the opposite polarity). None on a
    #: first-contact inference, where there is no prior to keep. Surfaces are
    #: expected to branch on it: with no prior, the proposal is always
    #: negative_is_income and "is this a credit card?" is the honest question;
    #: with one, the flip can run either direction and the question is instead
    #: "keep the old convention or take the new one?".
    prior_sign_convention: str | None = None
    #: Rows printed positive and negative across the whole statement, not just
    #: the sample. None when the channel has no parsed amounts to count.
    positive_row_count: int | None = None
    negative_row_count: int | None = None
    #: ``fingerprint.layout_key`` of a PDF layout that could be saved. None means
    #: the question never groups with another file's.
    layout_key: str | None = None


#: What each sign convention does to the ledger, in the user's terms. Lives here
#: rather than in either surface so the CLI prompt and the MCP ``actions[]`` can't
#: drift into describing the same flip two different ways.
_SIGN_CONVENTION_EFFECT = {
    "negative_is_expense": "records amounts exactly as printed",
    "negative_is_income": "records charges as expenses and payments as credits",
    "split_debit_credit": "reads debit and credit columns separately",
}


def sign_convention_effect(convention: str) -> str:
    """Plain-English effect of ``convention`` on the ledger."""
    return _SIGN_CONVENTION_EFFECT.get(convention, f"records amounts as {convention}")


@dataclass(frozen=True)
class Accept:
    """Caller signal: accept the proposed mapping/recipe as-is."""


@dataclass(frozen=True)
class Override:
    """Caller signal: partial-merge override.

    `mapping` carries ONLY the destination fields the caller is correcting;
    unspecified fields fall back to the proposed mapping.
    """

    mapping: dict[str, str]


@dataclass(frozen=True)
class Resolved:
    """Terminal outcome: the import can load.

    `format_ref` names the saved format (tabular: `app.tabular_formats.name`;
    gsheet: connection_id; PDF: `app.pdf_formats.name`) — None when no
    format was saved (e.g. agent self-accept without persistence, not v1).
    `self_accepted=True` records that an agent accepted at `high` without
    surfacing to the human.
    """

    field_mapping: dict[str, str]
    format_ref: str | None
    self_accepted: bool


@dataclass(frozen=True)
class ConfirmationRequired:
    """Terminal outcome: caller must confirm before data lands.

    `reason='unknown_layout'` surfaces the proposal + samples for first-
    encounter confirm. `reason='validation_failure'` surfaces a known
    layout that failed its replay/validation guard (Req 9) — for tabular
    the proposed mapping carries the failing signal; for PDF this re-
    escalates to the bridge per `smart-import-pdf.md`. `reason=
    'account_confirmation'` surfaces a resolved layout whose *account*
    identity needs ratification — either a detected source account with
    weak merge candidates (the caller picks one or mints new), or a bare
    single-account file with no identity signal at all (no candidates; the
    caller names or binds the account). The column mapping in `proposed` is
    already accepted; the caller ratifies the account binding via
    `account_proposals`.

    `reason='header_row_consumed'` narrows `unknown_layout` to the one cause
    no caller input can answer: the row read as column names parses as a
    transaction, so a real record is already gone. It exists because
    `resolve_or_confirm` honours an `Override` at every tier by design — the
    caller's column correction outranks a low score — and that is right for a
    mapping problem and wrong for this one, which no column correction
    touches. Surfaces route it to re-detecting the layout against this file,
    never to a column retry.

    `reason='header_position_ambiguous'` is `header_row_consumed`'s
    dismissible sibling: auto-detection picked a header-like row that has a
    data-like row somewhere before it (see `ReadResult.header_position_
    ambiguous`'s docstring in readers.py), and nothing is lost yet — unlike
    `header_row_consumed`, no row has been read as column names. Confirming
    (`confirm=True`, or replaying a `reviewed_plan` that showed this in its
    preview) ratifies the detected header position and the import proceeds;
    it exists as its own reason, not folded into `header_row_consumed`,
    precisely so it stays confirmable. Deliberately NOT ratified by a bare
    mapping `Override` — a column correction answers a different question
    than "is this header position right", and treating it as an answer here
    let an unrelated `--mapping` fix self-accept an unshown inference
    (design-principles.md "Magic stays visible").

    `reason='unreadable_date'` narrows `unknown_layout` to one cause: a
    `transaction_date` column is mapped and nothing could read its values.
    It exists so a surface can name the two fixes that work — remap the
    column, or supply `--date-format` — instead of a generic accept hint,
    which returns to this same gate. It is NOT raised when no date column is
    mapped at all; that stays `unknown_layout`, where a mapping override is
    the only recovery and no date format would help.

    `account_proposals` carries the `AccountProposal.to_dict()` payload for
    each detected source account whose resolution needs ratification — weak
    candidates to choose among, or a no-candidate proposal for the bare
    single-account case. Empty for mapping-only confirmations.

    `ratified_bindings` carries the answers the caller has *already* given,
    re-keyed from whatever they sent to the positional `proposal_ref`. A
    multi-account file is answered one at a time and retries persist no partial
    state, so a surface must replay the earlier answers or the gate re-asks and
    never converges — but an answered account is skipped by
    `_gate_account_proposals` and so never appears in `account_proposals`,
    leaving a surface nothing to re-key its key from. On OFX that key is the
    `<ACCTID>`, an account number, so replaying the caller's own key verbatim
    publishes it. The ref is the account's index in the file, which makes this
    the only layer that can still name it once the proposal is gone.
    """

    channel: Channel
    confidence: Confidence
    proposed: (
        ProposedMapping | BridgePayload | SignConventionProposal | AIAssistanceRequired
    )
    reason: ConfirmationReason
    samples: dict[str, list[str]] = field(default_factory=dict)
    error_message: str = ""
    account_proposals: list[AccountProposalDict] = field(default_factory=list)
    # Keys are refs and values are MoneyBin's own account ids (or "new"), so
    # unlike a source-keyed map this is safe on an unredacted surface. It is
    # deliberately absent from confirmation_payload_dict: no transport consumer
    # needs it, and MCP's actions[] never replays a caller's bindings at all.
    ratified_bindings: dict[str, str] = field(default_factory=dict)
    # Populated only for reason='header_position_ambiguous', from the same
    # ReadResult.header_position_ambiguous_rows the preview surfaces — so a
    # caller who never previewed still gets to see the disputed row before
    # deciding whether to ratify. Empty for every other reason.
    header_position_ambiguous_rows: tuple[tuple[str, ...], ...] = ()
    # The header row's own FULL positional cells from the same physical
    # sample — see ReadResult.header_position_ambiguous_header_cells.
    # Position-aligned with header_position_ambiguous_rows; required to
    # resolve a disputed cell's column identity in disputed_row_fields().
    header_position_ambiguous_header_cells: tuple[str, ...] = ()
    # The options a retry must repeat, as the READ that failed actually
    # resolved them — not as the caller spelled them. Populated only for
    # reason='header_row_consumed', whose sole recovery is to re-run without
    # the named format: a format carries a sheet, a delimiter, an encoding, a
    # date format and a number format alongside the skip_rows being escaped,
    # and dropping --format drops all six together. An unset sheet makes the
    # reader auto-select the largest worksheet, so a workbook whose largest
    # sheet has compatible headers imports the WRONG sheet, silently and with
    # no error to notice. A dropped number format is the same failure shape
    # one field over: the retry re-reads under auto-detection instead of the
    # format's declared convention, which can silently reinterpret decimal
    # separators. Carried from the service rather than re-derived by each
    # surface because that re-derivation is the drift resolve_read_settings
    # exists to end. Absent from confirmation_payload_dict, like
    # ratified_bindings above.
    retry_read_options: TabularReadOptions | None = None


# The only destination fields a disputed row may ever show — exactly the
# cells that answer "is this a transaction or a balance summary?" (a date,
# an amount, or the description), never an account/identifier field. Named
# from the same canonical sources map_columns itself uses, not memory:
# DATE_TYPED_TABULAR_FIELDS is raw_tabular_transactions.sql's own date
# columns, and the amount/description names are FIELD_ALIASES's own keys
# (column_mapper.py's _score_column_for_field uses the identical four).
# identifiers.md "Account identifiers" closes the list of surfaces allowed
# to show a short/alphanumeric key the account masker leaves unchanged —
# this PR does not add one, so an unmapped or non-allowed cell is OMITTED
# here, never masked and shown.
_DISPUTED_ROW_ALLOWED_FIELDS: frozenset[str] = frozenset(DATE_TYPED_TABULAR_FIELDS) | {
    "amount",
    "debit_amount",
    "credit_amount",
    "description",
}


def disputed_row_fields(
    rows: Sequence[Sequence[str]],
    header_cells: Sequence[str],
    field_mapping: Mapping[str, str],
) -> list[dict[str, str]]:
    """Project each disputed row onto only the cells that answer the confirm.

    The one builder: every surface that shows a header_position_ambiguous
    disputed row (confirmation_payload_dict, the inbox drain's live
    summary, the MCP preview payload, the CLI's echo_disputed_rows) calls
    this instead of repeating the selection. Pass the PROPOSED mapping when
    only one exists yet (first-contact confirm); the final mapping once
    resolved.

    A cell is shown iff (a) its physical position ``i`` actually exists in
    the row, AND (b) that SAME position in ``header_cells`` names a column
    that appears EXACTLY ONCE there (a blank header cell or a name repeated
    elsewhere in the header means identity can't be established) AND maps
    to an allowed field (``_DISPUTED_ROW_ALLOWED_FIELDS``: the date fields,
    the amount fields including the split debit/credit variants, and
    description). Every other cell is OMITTED, not masked: the account
    masker leaves a short or alphanumeric key unchanged
    (identifiers.md "Account identifiers"), so an account-shaped cell in an
    unmapped or non-allowed column must never reach a surface at all. Row
    length plays no other part in this rule: a row SHORTER than
    ``header_cells`` (a trailing optional column a real transaction just
    omits) simply has no position past its own end to resolve, and a row
    LONGER than ``header_cells`` has trailing positions with no header
    cell to name them — both drop out of (a) on their own, with no
    separate length check. This also matches the real read: ``pl.read_csv``
    is called with ``truncate_ragged_lines=True``, so a longer row's
    leading cells still land in the header's own columns there too. A row
    with nothing resolvable is ``{}`` — a caller renders that as "no
    displayable fields" rather than silently dropping the row, but it is
    never grounds to make the whole plan unconfirmable: that would strand
    a file whose header merely has a blank or duplicated cell.
    """
    if not header_cells:
        return [{} for _ in rows]
    name_counts: dict[str, int] = {}
    for cell in header_cells:
        if cell.strip():
            name_counts[cell] = name_counts.get(cell, 0) + 1
    dest_by_column = {
        column: dest
        for dest, column in field_mapping.items()
        if dest in _DISPUTED_ROW_ALLOWED_FIELDS
    }
    dest_by_position: dict[int, str] = {}
    for i, cell in enumerate(header_cells):
        if not cell.strip() or name_counts.get(cell, 0) > 1:
            continue
        dest = dest_by_column.get(cell)
        if dest is not None:
            dest_by_position[i] = dest

    return [
        {dest: row[i] for i, dest in dest_by_position.items() if i < len(row)}
        for row in rows
    ]


def group_sign_questions(
    payloads: Sequence[Mapping[str, object] | None],
) -> list[list[int]]:
    """Indexes of the sign-convention questions, one list per distinct question.

    Takes confirmation payload dicts, or inbox entries carrying the same keys.
    Files share a question only when the layout and both conventions match; a
    payload with no ``layout_key`` stands alone. Other reasons are left out.
    """
    groups: dict[object, list[int]] = {}
    for index, payload in enumerate(payloads):
        if payload is None or payload.get("reason") != "sign_convention":
            continue
        key = payload.get("layout_key")
        question = (
            index
            if key is None
            else (
                key,
                payload.get("sign_convention"),
                payload.get("sign_prior_convention"),
            )
        )
        groups.setdefault(question, []).append(index)
    return list(groups.values())


def stamp_files_waiting(payloads: Sequence[dict[str, object] | None]) -> None:
    """Record on each sign question how many of these files are waiting on it."""
    for group in group_sign_questions(payloads):
        for index in group:
            payload = payloads[index]
            if payload is not None:
                payload["files_waiting"] = len(group)


def files_waiting_sentence(count: object, *, in_inbox: bool) -> str:
    """The count a grouped question states; empty for a file asking alone.

    ``in_inbox`` says the files came through the inbox, whose waiting files are
    retried after one answer. Files named on a command line are not.
    """
    if not isinstance(count, int) or count < 2:
        return ""
    effect = (
        "Answering for one also retries the others."
        if in_inbox
        else "Answering loads only the file you answer for. Then import the others "
        "again, except any in the inbox's pending folder: those are retried for you."
    )
    return (
        f"{count} files are waiting on this same question (same statement layout). "
        f"{effect}"
    )


def also_waiting_sentence(count: int) -> str:
    """What answering for one file does to the inbox files asking the same thing."""
    if count < 1:
        return ""
    files = "1 other file" if count == 1 else f"{count} other files"
    return (
        f"Also waiting on this question: {files} in the inbox's pending folder. "
        "Answering here retries them too."
    )


def confirmation_payload_dict(outcome: ConfirmationRequired) -> dict[str, object]:
    """Serialize a ConfirmationRequired to the transport-neutral payload dict.

    Single source for the per-file ``confirmation_payload`` carried by both the
    batch service path (``ImportService.import_files``) and the single-file MCP
    path (``import_files`` tool) — they must produce the identical shape, and a
    new channel field (e.g. ``bridge_payload``) should land in one place. The
    tabular fields (``proposed_mapping``, ``unmapped_columns``) are populated
    from a ``ProposedMapping`` proposal; ``bridge_payload`` from a
    ``BridgePayload`` proposal; ``ai_assistance`` (content-free: file digest,
    routing reason, request kind) from an ``AIAssistanceRequired`` proposal;
    ``sign_convention``/``sign_prior_convention``/
    ``sign_evidence``/``sign_sample_rows``/``sign_positive_row_count``/
    ``sign_negative_row_count``/``layout_key`` from a ``SignConventionProposal``;
    the unused fields are empty/None for the channel.

    Every surface that renders a sign decision — the CLI prompt and recovery
    commands, the MCP ``actions[]`` and elicitation prompt, and the inbox
    pending sidecar — must branch on ``sign_prior_convention``. It is what
    distinguishes a first-contact card inference (always toward
    ``negative_is_income``) from a self-healed recipe that re-derived to the
    opposite polarity; describing the latter with the former's wording tells
    the reader the reverse of what confirming does.
    """
    proposed = outcome.proposed
    proposed_mapping: dict[str, str] = {}
    unmapped: list[str] = []
    bridge_payload: dict[str, Any] | None = None
    sign_convention: str | None = None
    sign_prior_convention: str | None = None
    sign_evidence: list[str] = []
    sign_sample_rows: list[dict[str, str]] = []
    sign_positive_row_count: int | None = None
    sign_negative_row_count: int | None = None
    ai_assistance: dict[str, str] | None = None
    layout_key: str | None = None
    if isinstance(proposed, ProposedMapping):
        proposed_mapping = dict(proposed.field_mapping)
        unmapped = list(proposed.unmapped_columns)
    elif isinstance(proposed, SignConventionProposal):
        sign_convention = proposed.sign_convention
        sign_prior_convention = proposed.prior_sign_convention
        sign_evidence = list(proposed.evidence)
        sign_sample_rows = [dict(r) for r in proposed.sample_rows]
        sign_positive_row_count = proposed.positive_row_count
        sign_negative_row_count = proposed.negative_row_count
        layout_key = proposed.layout_key
    elif isinstance(proposed, AIAssistanceRequired):
        ai_assistance = {
            "file_sha256": proposed.file_sha256,
            "decision_reason": proposed.decision_reason,
            "request_kind": proposed.request_kind,
        }
    else:
        bridge_payload = proposed.payload
    return {
        "channel": outcome.channel,
        "tier": outcome.confidence.tier,
        "score": outcome.confidence.score,
        "reason": outcome.reason,
        "error_message": outcome.error_message,
        "proposed_mapping": proposed_mapping,
        "samples": dict(outcome.samples),
        "flagged": list(outcome.confidence.flagged),
        "missing_required": list(outcome.confidence.missing_required),
        "unmapped_columns": unmapped,
        "bridge_payload": bridge_payload,
        "ai_assistance": ai_assistance,
        "sign_convention": sign_convention,
        "sign_prior_convention": sign_prior_convention,
        "sign_evidence": sign_evidence,
        "sign_sample_rows": sign_sample_rows,
        "sign_positive_row_count": sign_positive_row_count,
        "sign_negative_row_count": sign_negative_row_count,
        "layout_key": layout_key,
        # Only a batch knows more; stamp_files_waiting raises it.
        "files_waiting": 1,
        "account_proposals": list(outcome.account_proposals),
        # Allowlisted to date/amount/description cells only: this dict feeds
        # both the CLI recovery renderer and MCP's confirmation_required
        # envelope. proposed_mapping is the PROPOSED mapping — the only one
        # that exists at this first-contact confirm point.
        "header_position_ambiguous_rows": disputed_row_fields(
            outcome.header_position_ambiguous_rows,
            outcome.header_position_ambiguous_header_cells,
            proposed_mapping,
        ),
    }


@dataclass(frozen=True, slots=True)
class TabularReadOptions:
    """The caller's file-reading options, repeated on every printed retry command.

    Every command MoneyBin prints must be the command it would accept back,
    so a retry hint carries the caller's read options as one unit — it cannot
    repeat some of them and drop the rest. "All of them" includes the two
    limit overrides: they are what let an oversized file be read at all, so
    dropping them prints a command that cannot reach the confirmation it
    answers. Lives here, not in the CLI, because the recovery text this module
    builds needs it and the CLI may import from services while the reverse is
    forbidden.
    """

    format_name: str | None = None
    date_format: str | None = None
    number_format: NumberFormatType | None = None
    sheet: str | None = None
    delimiter: str | None = None
    encoding: str | None = None
    no_row_limit: bool = False
    no_size_limit: bool = False
    force: bool = False
    """Not a read option, but every import retry needs it: without it the printed
    command is refused as a repeat. ``import preview`` has no such flag, so its
    hints use ``for_preview``."""

    def for_preview(self) -> TabularReadOptions:
        """These options as ``import preview`` accepts them."""
        return replace(self, force=False)

    def cli_args(self) -> list[str]:
        """Serialize as CLI flag/value pairs.

        One serialization for every command MoneyBin prints: ``import files``,
        ``import confirm`` and ``import preview`` accept the same eight read
        options, so no caller has to remember which of them a given command
        omits. ``--force`` is the exception; see ``for_preview``.

        The two limit overrides belong here rather than beside the size and row
        thresholds they answer, because they shape whether the read happens at
        all: a file only reaches a confirmation *because* the caller supplied
        them, so a retry that omits them dies in ``detect_format`` or
        ``read_file`` before reaching the confirmation it was printed to
        resolve. They serialize as bare flags, so an unset one contributes
        nothing.
        """
        args: list[str] = []
        if self.format_name is not None:
            args.extend(("--format", self.format_name))
        if self.date_format is not None:
            args.extend(("--date-format", self.date_format))
        if self.number_format is not None:
            args.extend(("--number-format", self.number_format))
        if self.sheet is not None:
            args.extend(("--sheet", self.sheet))
        if self.delimiter is not None:
            args.extend(("--delimiter", self.delimiter))
        if self.encoding is not None:
            args.extend(("--encoding", self.encoding))
        if self.no_row_limit:
            args.append("--no-row-limit")
        if self.no_size_limit:
            args.append("--no-size-limit")
        if self.force:
            args.append("--force")
        return args

    def cli_fragment(self) -> str:
        """``cli_args``, shlex-joined with one leading space, or ``""`` when empty."""
        import shlex

        args = self.cli_args()
        return f" {shlex.join(args)}" if args else ""


def tabular_omission_fragment(omitted_fields: frozenset[str]) -> str:
    """Serialize optional omissions on every applicable explicit retry."""
    import shlex

    args = [
        part for field in sorted(omitted_fields) for part in ("--omit-field", field)
    ]
    return f" {shlex.join(args)}" if args else ""


def unreadable_date_recovery(
    file_path: str,
    *,
    read_options: TabularReadOptions | None = None,
    omitted_fields: frozenset[str] = frozenset(),
) -> str:
    """Name both recoveries for a date column nothing could parse.

    Lives here, beside the reason it answers, because four surfaces need the
    identical sentence — the CLI's three confirmation handlers and the inbox
    sidecar. It must name *both*, because `unreadable_date` covers two
    different mistakes. The detector may have read the right column and carry
    no candidate for its format, which only `--date-format` fixes. Or a status
    column ("Pending"/"Cleared") claimed the date alias while the real dates
    sit in an unmapped column — there `map_columns` re-runs detection against
    whatever an override names, so a plain column correction recovers the file
    and `--date-format` aimed at the wrong column would just be refused again.
    Mirrors the MCP hint in import_tools.py; keep the two in step.

    The other five read options ride along on the ``import files`` retry, but
    never the caller-supplied ``date_format`` — that is the value that just
    failed, and the printed command already carries its own ``<strptime>``
    placeholder for it.
    """
    import shlex

    opts = read_options or TabularReadOptions()
    # Quoted like every other suggested command in the CLI: a bank export
    # lands in "Bank Exports/" often enough that an unquoted path makes the
    # prescribed recovery uncopyable exactly when the user needs it.
    quoted = shlex.quote(file_path)
    # Neither printed command repeats the format that just failed — the
    # preview would re-read the file with it, and the retry carries its own
    # <strptime> placeholder in its place.
    retry = replace(opts, date_format=None)
    omission_str = tabular_omission_fragment(omitted_fields)
    read_args_str = retry.cli_fragment() + omission_str
    preview_args_str = retry.for_preview().cli_fragment() + omission_str
    return (
        "No date format could be read from the mapped date column. If the "
        "wrong column is mapped — a status column can claim the date alias "
        "while the real dates sit in an unmapped one — re-run with `--mapping "
        "transaction_date=<source_column>`, which re-runs detection against "
        f"that column; `moneybin import preview {quoted}{preview_args_str}` "
        "names the file's columns. If the mapped column is right and its "
        "format is simply unrecognized, no mapping can change that: re-run "
        f"`moneybin import files {quoted} --confirm --date-format "
        f"<strptime>{read_args_str}`."
    )


def classify_unconfirmable_plan(
    *,
    header_row_looks_like_data: bool,
    date_format: str | None,
    field_mapping: dict[str, str],
    flagged_fields: list[str],
    header_position_ambiguous: bool = False,
) -> ConfirmationReason:
    """Name the cause a caller's next action has to answer.

    One rule, because it was implemented three times and corrected one site
    at a time: the service's reviewed-plan replay, its first-contact branch,
    and the MCP preview action builder all decide which recovery to offer for
    the same staged plan, and every divergence between them shipped a hint
    that could not resolve the refusal it accompanied.

    Precedence is by what the caller can actually do:

    1. A consumed header row — no input touches it, so it outranks everything.
    2. An unconfirmed ambiguous header position — structural, like #1, but
       (unlike #1) the caller CAN clear it, with confirm=True. Ranked above
       the mapping-quality checks below because a wrong header-position guess
       means the mapping was scored against possibly-wrong rows in the first
       place; the mapping question is moot until the header question is
       answered.
    3. A missing required destination — the date recoveries remap a column or
       supply a format, and neither supplies a field that is absent.
    4. An unreadable date on a *mapped* column — remap it or name its format.
    5. Otherwise a plain mapping correction.

    `header_position_ambiguous` MUST already be gated by the caller to
    "present AND not yet ratified" (see `ReadResult.header_position_
    ambiguous`'s docstring in readers.py, and this reason's own docstring on
    `ConfirmationRequired` for what ratifies it) — this function has no
    access to `confirm`/`reviewed_plan` to gate it itself, and a caller that
    passes the raw unconditional flag would reclassify a SECOND, already-
    ratified confirm() call away from its real remaining blocker (e.g. a
    still-missing required field) and back onto a question the caller
    already answered.

    Before this parameter existed, `resolve_or_confirm`'s own
    `ConfirmationRequired` (reason="unknown_layout", the ordinary "first
    contact always confirms" outcome for a human caller with no signal) was
    raised as-is, so a first-contact file with leading transaction-like rows
    showed a generic "pass --confirm" message that never mentioned them.
    Following that advice set confirm=True, which a LATER, separate gate
    then read as ratification of an inference the user was never shown —
    dismissible, but uninformative, which `design-principles.md` "Magic
    stays visible" treats as equivalent to silent. Reclassifying here, as
    part of naming the reason in the first place, removes the ordering
    question entirely: there is no later gate position left to get wrong,
    because the true reason is what gets raised the first time.
    """
    from moneybin.extractors.tabular.column_mapper import score_mapping

    if header_row_looks_like_data:
        return "header_row_consumed"
    if header_position_ambiguous:
        return "header_position_ambiguous"
    _, missing_required = score_mapping(field_mapping, flagged_fields, date_format)
    if missing_required:
        return "unknown_layout"
    if date_format is None and "transaction_date" in field_mapping:
        return "unreadable_date"
    return "unknown_layout"


def header_row_consumed_recovery(
    file_path: str,
    *,
    format_name: str | None,
    read_options: TabularReadOptions | None = None,
    retry_command: str = "import files",
    omitted_fields: frozenset[str] = frozenset(),
) -> str:
    """The consumed-header recovery, for the CLI and the inbox sidecar.

    The guard this answers (``header_row_looks_like_data`` in ``readers.py``)
    is computed only when the caller passed an explicit ``skip_rows`` — auto-
    detection has its own safety net and never selects a data-looking row as
    the header. The only source of an explicit, non-zero ``skip_rows`` is a
    saved format's own field, and nothing in the product currently writes
    one: the single production ``TabularFormat(...)`` construction
    (``import_service.py``'s auto-save) omits the field, so it takes the
    model default of 0; ``resolve_read_settings`` treats a matched format's
    ``skip_rows`` of 0 as "no opinion" and lets detection run regardless;
    there is no ``formats create``/``edit`` surface that could set one; and
    every built-in YAML omits the key (see
    ``test_no_builtin_format_sets_skip_rows``). So this text is unreachable
    today — the guard is defense-in-depth for a future surface that lets a
    caller pin a header position — and that is why it names the condition
    the guard actually tests (the layout being applied puts the header on a
    row this file uses for data) rather than a numeric cause — a
    ``skip_rows`` too large for this file — it has no way to know.

    ``read_options`` is what makes the printed retry carry the same read
    *options* as the read it replaces, minus ``--format`` — not an identical
    read: ``TabularReadOptions`` has no field for a format's
    ``skip_trailing_patterns``, so that one setting cannot survive the drop
    and the retry may trim (or keep) trailing rows differently than the
    failed read did. Dropping ``--format`` is the whole recovery, but a
    format carries more than the ``skip_rows`` being escaped: its sheet,
    delimiter and encoding go with it. The sheet is the one that fails
    silently — unset, the reader auto-selects the largest worksheet, so a
    workbook whose largest sheet happens to carry compatible headers imports
    that sheet instead, with no error and nothing in the output saying a
    different sheet was read. So the caller passes the settings the failed
    read actually resolved, and they are respelled here as explicit flags.
    ``format_name`` is expected to be absent from them; it is the one option
    a retry must not repeat.

    The delete command carries ``--yes`` rather than naming it alongside.
    This text is emitted into ``confirm_actions``, which reaches an agent or a
    script as a JSON actions list, and ``formats delete`` gates on a
    ``typer.confirm`` — so a command printed without the flag is an action a
    machine cannot execute, which is what ``cli.md``'s Non-Interactive Parity
    rule exists to prevent. The parenthetical gives a human at a terminal the
    off-ramp back to the prompt. Embedding it is safe *here* specifically:
    MoneyBin supplies the name, and it names the format it has just refused as
    unusable — so neither thing the confirm guards against (a mistyped name, an
    unrecognized destructive verb) is live on this path. That reasoning does
    not generalize to a delete the user chose themselves.

    ``retry_command`` names the subcommand the printed retry invokes —
    ``import files`` (the default) when this text answers a load-time
    confirmation, or ``import preview`` when ``import preview`` itself is
    what read a transaction as the header. Both name the identical fix
    (re-run without --format); only the verb differs, and a caller already
    inspecting via preview should be told to preview again, not to load.
    """
    import shlex

    quoted_file = shlex.quote(file_path)
    # Belt and braces: the caller builds these with format_name already
    # dropped, but a retry that re-names the format is the one command this
    # text must never print — it reproduces the failure it is answering.
    retry_args = replace(read_options or TabularReadOptions(), format_name=None)
    if retry_command == "import preview":
        retry_args = retry_args.for_preview()
    read_args_str = retry_args.cli_fragment() + tabular_omission_fragment(
        omitted_fields
    )
    if format_name is not None:
        removal = (
            "run `moneybin import formats delete "
            f"{shlex.quote(format_name)} --yes` (drop --yes to be asked first)"
        )
        return (
            "A real transaction was consumed as this file's header row: the "
            "row read as column names parses as a date and an amount. No "
            "--mapping or --override correction recovers it. This file does "
            f"not match the layout saved as {format_name} — that format puts "
            "the header on a row this file uses for data. Re-run `moneybin "
            f"{retry_command} {quoted_file}{read_args_str}` — the same read "
            "options minus --format, so the layout is detected fresh from "
            f"this file. If {format_name} no longer describes this export, "
            f"remove it: {removal}."
        )
    removal = (
        "`moneybin import formats list` shows saved formats; remove the "
        "stale one with `moneybin import formats delete` and its name, "
        "plus `--yes` (drop --yes to be asked first)"
    )
    return (
        "A real transaction was consumed as this file's header row: the row "
        "read as column names parses as a date and an amount. No --mapping "
        "or --override correction recovers it. The header position applied "
        "to this read lands on a row this file uses for data. Re-run "
        f"`moneybin {retry_command} {quoted_file}{read_args_str}` — the same "
        "read options minus --format, so the layout is detected fresh from "
        f"this file. If a saved format supplied that layout, {removal}."
    )


def header_row_consumed_recovery_mcp() -> str:
    """The only honest recovery when a transaction was read as the header.

    Unreachable today: no tabular MCP tool names a format, and a persisted
    preview never carries an explicit ``skip_rows`` — the guard this answers
    is defense-in-depth for a future surface that lets a caller pin a header
    position (see ``header_row_consumed_recovery``'s docstring for the full
    reachability story). Mirrors the CLI recovery for the shared classifier.
    Shared by the preview- and confirm-side action builders — one text per
    state, which stopped the two from drifting.
    """
    return (
        "A real transaction was consumed as this file's header row: the row "
        "read as column names parses as a date and an amount. No column "
        "correction recovers it. The file does not match the layout being "
        "applied — it puts the header on a row this file uses for data. "
        "Import the file again without naming a saved format so the layout "
        "is detected fresh, or remove that format with import_revert("
        "operation='delete_saved_format', format_name=<name>)."
    )


def header_position_ambiguous_recovery(
    file_path: str,
    *,
    read_options: TabularReadOptions | None = None,
    omitted_fields: frozenset[str] = frozenset(),
) -> str:
    """The dismissible recovery for an ambiguous auto-detected header, CLI.

    UNLIKE `header_row_consumed_recovery`'s recoveries — which work around a
    row already gone — this one resolves the gate directly: nothing has been
    consumed yet, so `--confirm` (or `import confirm ... --accept`) ratifies
    the detected header position and the import proceeds. Names the other
    honest option too — if the row above the header is a real transaction,
    not a balance summary, the fix is in the source file, and no flag
    changes that.

    Deliberately row-free: this text can reach the log pipeline
    (`log_to_file` defaults to True), so the disputed row's own content
    never belongs here. A caller showing the evidence renders it separately
    — the CLI via `echo_disputed_rows` (stderr only), MCP via
    `data.header_position_ambiguous_rows`.
    """
    import shlex

    quoted = shlex.quote(file_path)
    read_args_str = (
        read_options or TabularReadOptions()
    ).cli_fragment() + tabular_omission_fragment(omitted_fields)
    return (
        "A row before the detected header also reads as a transaction. If "
        "it is a balance summary or similar preamble, the detected header is "
        "correct — re-run with `moneybin import files "
        f"{quoted} --confirm{read_args_str}` (or `import confirm {quoted} "
        f"--accept{read_args_str}`) to "
        "proceed. If it is a real transaction, correct the source file "
        "before importing — MoneyBin will otherwise treat it as skipped "
        "preamble."
    )


def header_position_ambiguous_recovery_mcp() -> str:
    """The dismissible recovery for an ambiguous auto-detected header, MCP.

    Mirrors the CLI wording; unlike `header_row_consumed_recovery_mcp`'s
    recoveries — which work around a row already gone — confirming the SAME
    preview here ratifies the detected header position directly rather than
    restaging an unconfirmable plan.
    The disputed row's own content lives in `data.header_position_ambiguous_
    rows` rather than inlined here — the same reason `data.sample_
    values` isn't inlined into this text either.
    """
    return (
        "A row before the detected header also reads as a transaction — see "
        "data.header_position_ambiguous_rows for the disputed row(s). If it "
        "is a balance summary or similar preamble, the detected header is "
        "correct — call import_confirm(preview_id=...) to proceed. If it is "
        "a real transaction, correct the source file and preview it again."
    )


def header_position_ambiguous_recovery_sidecar(file_path: str) -> str:
    """The dismissible recovery for header_position_ambiguous, inbox lifecycle.

    UNLIKE `header_position_ambiguous_recovery` (CLI direct import), this
    deliberately omits `import files ... --confirm`: that command never
    calls `archive_confirmed_file`, so recommending it for a file the inbox
    already moved to `pending/` would complete the import while leaving the
    source and its sidecar there — the next inbox sync reprocesses a
    finished item and duplicates every transaction it just loaded. `import
    confirm --accept` both ratifies and archives, and needs no second
    command mentioned. Both `inbox_service.py` (the persisted sidecar) and
    `import_inbox.py` (the drain's own summary) call this one function.

    This returned STRING stays row-free, like the CLI variant — it can reach
    the log pipeline, so it names `import preview` rather than inlining the
    disputed row. The STRUCTURED sidecar YAML is a different surface: it now
    persists the same allowlisted `header_position_ambiguous_rows` projection
    `samples` already carries, so `import confirm --accept` has evidence to
    show even when nobody ran `import preview` first.
    """
    import shlex

    quoted = shlex.quote(file_path)
    return (
        f"moneybin import confirm {quoted} --accept (ratifies the detected "
        "header position and archives this file); "
        f"moneybin import preview {quoted} shows the disputed row first"
    )


def unreadable_date_recovery_mcp(
    file_path: str, *, omitted_fields: frozenset[str] = frozenset()
) -> str:
    """The same two recoveries as above, in MCP's idiom.

    Kept adjacent to the CLI wording on purpose: this claim has drifted three
    times across the surfaces that print it, each time by fixing one copy and
    leaving a sibling asserting the opposite. The *substance* — remap the
    column, or supply a format, and never claim one is impossible — is what
    must stay identical; only the command names differ. MCP exposes no
    date-format parameter, so that branch names the CLI.
    """
    omission_input = (
        f", omit_fields={sorted(omitted_fields)!r}" if omitted_fields else ""
    )
    return (
        "This mapping is not confirmable as staged: no date format could "
        "be read from the mapped date column. If the wrong column is "
        f"mapped, use import_preview(file_path={file_path!r}, "
        "mapping={'transaction_date': '<source_column>'}"
        f"{omission_input}); "
        "data.sample_values and data.unmapped_columns name the file's "
        "columns. If the column is right and its format is simply "
        "unrecognized, no mapping correction can change that — import "
        "it with `moneybin import files <file> --confirm --date-format "
        f"<strptime>{tabular_omission_fragment(omitted_fields)}`."
    )


class ImportConfirmationRequiredError(Exception):
    """Raised when an import cannot proceed without explicit confirmation.

    Carries the ConfirmationRequired outcome so MCP/CLI surfaces can render
    the proposal + actions[]. The data load did NOT happen. ``held_read`` is a
    spreadsheet's parse, so answering here need not parse the file again.
    """

    def __init__(
        self, outcome: ConfirmationRequired, *, held_read: TabularRead | None = None
    ) -> None:
        """Wrap a ConfirmationRequired outcome as an exception."""
        super().__init__(
            f"{outcome.channel} import requires confirmation: {outcome.reason}"
        )
        self.outcome = outcome
        self.held_read = held_read


class MappingValidationError(ValueError):
    """A merged mapping is missing required fields or names unknown columns."""


def resolve_amount_shape(
    *,
    proposed_keys: set[str] | frozenset[str],
    override_keys: set[str] | frozenset[str],
) -> tuple[str, ...]:
    """Resolve which amount-shape destination fields the merged mapping needs.

    Amount shape is mutually exclusive: a row uses either a single ``amount``
    column OR a ``debit_amount`` + ``credit_amount`` pair, never both. This
    returns the winning shape after the override would merge onto the
    proposed mapping, so callers that need to know the *post-merge*
    required-field set (e.g., to pre-validate before ``resolve_or_confirm``)
    do not have to re-derive it.

    The branch rules MUST stay in lockstep with the merge logic in
    ``validate_partial_mapping`` — both call this helper so a future shape
    addition only updates one place.
    """
    override_has_amount = "amount" in override_keys
    override_has_split = (
        "debit_amount" in override_keys or "credit_amount" in override_keys
    )
    if override_has_amount and not override_has_split:
        return ("amount",)
    if override_has_split and not override_has_amount:
        return ("debit_amount", "credit_amount")
    proposed_is_split = (
        "debit_amount" in proposed_keys
        and "credit_amount" in proposed_keys
        and "amount" not in proposed_keys
    )
    return ("debit_amount", "credit_amount") if proposed_is_split else ("amount",)


def tabular_required_fields(
    *,
    proposed_keys: set[str] | frozenset[str],
    override_keys: set[str] | frozenset[str],
) -> tuple[str, ...]:
    """The tabular channel's required destinations for the post-merge amount shape.

    The one place the channel's required set lives, so adding a field (or an
    amount shape) doesn't mean hunting every caller that pre-validates.
    """
    amount_fields = resolve_amount_shape(
        proposed_keys=proposed_keys, override_keys=override_keys
    )
    return ("transaction_date", *amount_fields, "description")


def coerce_sign_convention(
    *,
    field_mapping: dict[str, str],
    detected: SignConventionType,
) -> SignConventionType:
    """Keep sign_convention consistent with the amount shape actually mapped.

    A split rule against a single ``amount`` mapping rejects every row, and a
    single-amount rule against a debit/credit pair does the same — so an
    override that swaps the shape must not carry the detector's convention
    forward. Every path that merges an override onto a detected mapping calls
    this; skipping it produces a plan that parses to zero rows and still
    reports success.
    """
    resolved_is_split = (
        "debit_amount" in field_mapping and "credit_amount" in field_mapping
    )
    detected_is_split = detected == "split_debit_credit"
    if resolved_is_split and not detected_is_split:
        return "split_debit_credit"
    if not resolved_is_split and detected_is_split:
        # The detector's split-only convention no longer applies. Fall back to
        # the default; callers can still pass an explicit sign override.
        return "negative_is_expense"
    return detected


def coerce_number_format(
    *,
    field_mapping: dict[str, str],
    sample_values: dict[str, list[str | None]] | dict[str, list[str]],
    detected: NumberFormatType,
) -> NumberFormatType:
    """Keep number_format consistent with the amount shape actually mapped.

    Sibling of ``coerce_sign_convention`` and called from the same places, for
    the same reason. ``map_columns`` derives the format from ``amount`` and
    only falls back to ``debit_amount``, so an override that swaps a detected
    single-amount layout to a debit/credit pair leaves the format derived from
    the column it just retired. A US-formatted loser beside European survivors
    silently parses ``1.234,56`` as ``1.23456`` — and the wrong format is then
    saved for every later import of that layout.

    Re-derives from the surviving amount column, pooling both halves of a
    split pair. Pooling is not an optimization: ``collect_samples`` takes the
    first rows unfiltered, and each row of a debit/credit layout fills only one
    side, so a sample window that happens to be all credits leaves
    ``debit_amount`` a non-empty list of blanks. Reading the first *present*
    destination would hand that to ``detect_number_format``, which finds
    nothing parseable and returns its own ``us`` default — the wrong answer,
    never having looked at the column holding the values. The two halves are
    the same currency and locale by construction, so pooling them is also
    strictly more signal than either alone.

    Keeps ``detected`` when nothing parseable survives, since a guess from
    blanks is worse than the detector's answer.
    """
    from moneybin.extractors.tabular.date_detection import detect_number_format

    sources = (
        ("amount",) if "amount" in field_mapping else ("debit_amount", "credit_amount")
    )
    usable: list[str | None] = []
    for dest in sources:
        if dest not in field_mapping:
            continue
        for value in sample_values.get(dest) or ():
            if value is not None and str(value).strip():
                usable.append(str(value))
    if not usable:
        return detected
    return detect_number_format(usable)


def coerce_confidence_tier(
    *,
    field_mapping: dict[str, str],
    detected_flagged: list[str],
    override_keys: set[str],
    date_format: str | None,
    structural_red_flag: bool,
    t_high: float,
    t_med: float,
) -> Tier:
    """Re-band a merged mapping instead of asserting a tier for it.

    Third sibling of ``coerce_sign_convention`` / ``coerce_number_format``:
    an override answers only for the fields it names, so the merged plan has
    to be re-scored rather than declared. The predecessor asserted ``high``
    whenever a hand-kept list of exceptions was empty, and that list was
    reported incomplete twice — first missing the structural red flag and the
    unreadable date, then missing a *second* required field still weakly
    matched, which promoted an untouched weak match to the one tier eligible
    for agent self-accept.

    Lives here rather than in the MCP adapter because it is a domain decision,
    and ``test_adapters_dont_bypass_service_layer`` enforces that boundary —
    it failed the moment the scoring call was written into the tool wrapper.
    """
    from moneybin.extractors.confidence import resolve_tier
    from moneybin.extractors.tabular.column_mapper import score_mapping

    # A flag counts only while the destination it names survives into the
    # merged mapping. An amount-shape swap retires `amount` without naming it
    # as an override key, so a flag left on it would otherwise keep scoring
    # against a field the corrected plan no longer has.
    remaining = [
        flag
        for flag in detected_flagged
        if flag not in override_keys and flag in field_mapping
    ]
    score, _ = score_mapping(field_mapping, remaining, date_format)
    return resolve_tier(
        score,
        t_high=t_high,
        t_med=t_med,
        structural_red_flag=structural_red_flag,
    )


def validate_omitted_fields(
    omitted_fields: frozenset[str], overrides: Mapping[str, str] | None = None
) -> frozenset[str]:
    """Validate explicit optional omissions independently of partial overrides."""
    from moneybin.extractors.tabular.field_aliases import FIELD_ALIASES, REQUIRED_FIELDS

    protected = REQUIRED_FIELDS | {"debit_amount", "credit_amount"}
    if omitted_fields.difference(FIELD_ALIASES) or omitted_fields.intersection(
        protected
    ):
        raise ValueError("Only optional destination fields may be omitted.")
    if omitted_fields.intersection(overrides or {}):
        raise ValueError("An omitted destination cannot also have an override.")
    return omitted_fields


def validate_partial_mapping(
    *,
    proposed: dict[str, str],
    override: dict[str, str],
    available_columns: tuple[str, ...] | list[str],
    required_fields: tuple[str, ...],
    valid_destinations: tuple[str, ...] | None = None,
) -> dict[str, str]:
    """Merge override onto proposed, validate, and return the merged mapping.

    Override is partial-merge: it overrides only the destination fields it
    names; unspecified fields fall back to `proposed`. Three failure modes:

    1. After merging, a required destination field is unmapped.
    2. The merged mapping names a source column not present in the file/
       sheet (a transform-time error surfaced early as a user-fixable
       validation error).
    3. The override names a destination field not in `valid_destinations`
       (when supplied) — catches typos like ``--mapping descrption=Memo``
       silently passing because `description` is already proposed.

    Args:
        proposed: Detector-emitted mapping (destination -> source column).
        override: Caller-supplied corrections (same shape; partial).
        available_columns: Source columns actually present in the data.
        required_fields: Destination fields that MUST appear in the merged
            mapping for this channel (tabular and gsheet differ — see the
            spec's "channel scorers feed the contract" note).
        valid_destinations: Optional allowlist of acceptable destination
            field names for this channel. When provided, every override
            key must be in this set; ``None`` skips the check (back-compat
            for callers that don't know the full schema).

    Returns:
        The merged mapping. Callers should pass this to the loader rather
        than recomputing it.
    """
    if valid_destinations is not None:
        valid_set = set(valid_destinations)
        unknown_dests = [k for k in override if k not in valid_set]
        if unknown_dests:
            raise MappingValidationError(
                f"Mapping override names unknown destination field(s): "
                f"{unknown_dests}. Valid destinations: {list(valid_destinations)}."
            )
    merged = {**proposed, **override}
    # Amount shape is mutually exclusive: a row has EITHER a single
    # ``amount`` column OR a ``debit_amount`` + ``credit_amount`` pair, never
    # both. If the override resolves the contention, drop the losing keys
    # so the merged mapping has a single, unambiguous shape.
    # Otherwise transform_dataframe would silently use one shape (driven by
    # sign_convention) and ignore the other, masking the override's intent.
    override_has_amount = "amount" in override
    override_has_debit = "debit_amount" in override
    override_has_credit = "credit_amount" in override
    override_has_split = override_has_debit or override_has_credit
    # An override naming amount AND any split key at the same time is
    # contradictory — amount-single and amount-split are mutually
    # exclusive shapes. Reject up front rather than silently keeping
    # both in merged (downstream would coerce sign_convention to split
    # and silently drop the single amount column).
    if override_has_amount and override_has_split:
        raise MappingValidationError(
            "Mapping override is contradictory: 'amount' and the split "
            "pair ('debit_amount'/'credit_amount') are mutually exclusive — "
            "supply 'amount' alone OR 'debit_amount'+'credit_amount' alone, "
            "never both in the same override."
        )
    if override_has_split and not override_has_amount:
        # Switching FROM a single-amount proposal TO split via override
        # requires BOTH halves of the pair. Catch the partial-switch case
        # here so the user sees the actionable message — otherwise the
        # downstream missing-required check fires "missing amount" after
        # we drop it, which doesn't reveal the real problem.
        if "amount" in proposed and not (override_has_debit and override_has_credit):
            partial = "debit_amount" if override_has_debit else "credit_amount"
            other = "credit_amount" if override_has_debit else "debit_amount"
            raise MappingValidationError(
                f"Override supplies only {partial!r} but the proposed "
                f"mapping uses single-column 'amount'. Switching to split "
                f"debit/credit requires BOTH {partial!r} and {other!r} in "
                f"the same override (they are mutually exclusive with the "
                f"single 'amount' field)."
            )
    shape = resolve_amount_shape(
        proposed_keys=set(proposed.keys()),
        override_keys=set(override.keys()),
    )
    if shape == ("amount",):
        merged.pop("debit_amount", None)
        merged.pop("credit_amount", None)
    else:
        merged.pop("amount", None)
    missing = [f for f in required_fields if f not in merged]
    if missing:
        raise MappingValidationError(
            f"Mapping is missing required dest field(s): {missing}. "
            f"Channel needs {list(required_fields)}."
        )
    available_set = set(available_columns)
    unknown = [src for src in merged.values() if src not in available_set]
    if unknown:
        raise MappingValidationError(
            f"Mapping references source column(s) not in the source: "
            f"{unknown}. Available columns: {list(available_columns)}."
        )
    return merged


def resolve_or_confirm(
    *,
    channel: Channel,
    confidence: Confidence,
    proposed: ProposedMapping,
    available_columns: tuple[str, ...] | list[str],
    required_fields: tuple[str, ...],
    signal: Accept | Override | None,
    self_accept_enabled: bool,
    actor_kind: ActorKind,
    valid_destinations: tuple[str, ...] | None = None,
) -> Resolved | ConfirmationRequired:
    """Decide whether to auto-load, self-accept, or surface for confirmation.

    Invoked by a channel only when a confirm decision is needed (i.e. the
    channel has already failed to match a known layout, or a known layout
    failed its replay/validation guard). Channel-agnostic.

    Decision order (each step short-circuits):

    1. Override signal — partial-merge + validate the user's correction;
       honored at every tier, INCLUDING `low`. An explicit override is the
       spec's first-class recovery path (Req 11); short-circuiting `low`
       before Override would block the documented `import_confirm
       --mapping ...` recovery.
       Pass -> Resolved. Fail -> ConfirmationRequired(reason=validation_failure)
       (carrying the validator's message so callers see why their override
       was rejected).
    2. `low` tier without an Override — never auto-accept (Req 4). Even an
       explicit Accept on `low` surfaces, because Accept ratifies the
       detector's proposal as-is and `low` means the detector could not
       form a complete one.
    3. Accept signal — Resolved with the proposed mapping (validated).
    4. No signal, actor=agent, tier=high, self_accept_enabled=True —
       self-accept (Req 10, behind the calibration gate).
    5. Otherwise — ConfirmationRequired(reason=unknown_layout).
    """
    if isinstance(signal, Override):
        try:
            merged = validate_partial_mapping(
                proposed=proposed.field_mapping,
                override=signal.mapping,
                available_columns=available_columns,
                required_fields=required_fields,
                valid_destinations=valid_destinations,
            )
        except MappingValidationError as e:
            return ConfirmationRequired(
                channel=channel,
                confidence=confidence,
                proposed=proposed,
                reason="validation_failure",
                samples=dict(proposed.sample_values),
                error_message=str(e),
            )
        return Resolved(field_mapping=merged, format_ref=None, self_accepted=False)

    if confidence.tier == "low":
        return ConfirmationRequired(
            channel=channel,
            confidence=confidence,
            proposed=proposed,
            reason="unknown_layout",
            samples=dict(proposed.sample_values),
        )

    if isinstance(signal, Accept):
        # Accept ratifies the detector's proposal as-is. Surface validation
        # failure as ConfirmationRequired(validation_failure) for symmetry
        # with the Override branch — callers see a uniform result type
        # regardless of which signal they sent. A failure here typically
        # means the channel detector produced a malformed proposal (a
        # caller bug), but surfacing it lets the caller render the
        # error_message instead of seeing an unhandled exception.
        try:
            merged = validate_partial_mapping(
                proposed=proposed.field_mapping,
                override={},
                available_columns=available_columns,
                required_fields=required_fields,
                valid_destinations=valid_destinations,
            )
        except MappingValidationError as e:
            return ConfirmationRequired(
                channel=channel,
                confidence=confidence,
                proposed=proposed,
                reason="validation_failure",
                samples=dict(proposed.sample_values),
                error_message=str(e),
            )
        return Resolved(field_mapping=merged, format_ref=None, self_accepted=False)

    if actor_kind == "agent" and confidence.tier == "high" and self_accept_enabled:
        # Self-accept symmetric with Accept: surface validation failure
        # as ConfirmationRequired rather than letting the exception
        # propagate. A malformed proposal at self-accept time is a
        # channel bug, but uniform return-type contract means callers
        # don't branch on signal/actor combinations.
        try:
            merged = validate_partial_mapping(
                proposed=proposed.field_mapping,
                override={},
                available_columns=available_columns,
                required_fields=required_fields,
                valid_destinations=valid_destinations,
            )
        except MappingValidationError as e:
            return ConfirmationRequired(
                channel=channel,
                confidence=confidence,
                proposed=proposed,
                reason="validation_failure",
                samples=dict(proposed.sample_values),
                error_message=str(e),
            )
        return Resolved(field_mapping=merged, format_ref=None, self_accepted=True)

    return ConfirmationRequired(
        channel=channel,
        confidence=confidence,
        proposed=proposed,
        reason="unknown_layout",
        samples=dict(proposed.sample_values),
    )
