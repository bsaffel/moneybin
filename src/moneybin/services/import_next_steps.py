"""What answers an import that stopped to ask, for every surface that says so."""

from __future__ import annotations

import shlex
from collections.abc import Callable, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Literal

from moneybin.services.account_resolution_types import AccountProposalDict
from moneybin.services.import_confirmation import (
    ConfirmationRequired,
    SignConventionProposal,
    sign_convention_effect,
)
from moneybin.services.import_request import ImportRequest, is_proposal_ref

type ImportSurface = Literal["cli", "inbox", "mcp"]


def _shell_command(*argv: str) -> str:
    return shlex.join(("moneybin", *argv))


@dataclass(frozen=True)
class ImportStep:
    """One thing that moves a stopped import on."""

    text: str
    argv: tuple[str, ...] = ()
    """The command that does it, after ``moneybin``."""
    call: str = ""
    """The MCP call that does it."""

    def line(self, command: Callable[..., str] = _shell_command) -> str:
        """The step as one line; the CLI passes its profile-aware ``command``."""
        if self.argv:
            return f"{self.text}: `{command(*self.argv)}`"
        return f"{self.text}: {self.call}" if self.call else f"{self.text}."


def metadata_key(
    proposal: AccountProposalDict, metadata: dict[str, dict[str, str]]
) -> str:
    """The key the caller's metadata already uses for this account, else its ref."""
    source_key = proposal["source_account_key"]
    return source_key if source_key in metadata else proposal["proposal_ref"]


def import_next_steps(
    stop: ConfirmationRequired,
    file_path: str,
    request: ImportRequest,
    *,
    surface: ImportSurface,
    preview_id: str | None = None,
    bridge_response: Path | None = None,
    inspected: bool = False,
) -> list[ImportStep]:
    """Every way to answer ``stop``, as commands that run as printed.

    Commands are always ``import confirm``: it takes every answer, repeats the
    options and answers already given, and moves a finished inbox file out of
    ``pending/``, which ``import files`` does only for a PDF. ``preview_id`` is the
    staged preview an MCP caller is confirming; without one its first step is to
    stage one.
    ``inspected`` drops the step that previews the file, for a preview's own steps.
    """
    request, dropped = _without_account_numbers(request, stop)
    steps = _answers(
        stop,
        file_path,
        # With no columns named, the command has to accept the proposed ones.
        replace(request, confirm=request.confirm or not request.overrides),
        surface=surface,
        preview_id=preview_id,
        bridge_response=bridge_response,
    )
    steps.extend(_dropped_answers(dropped))
    asks_consent = stop.reason == "ai_assistance_required"
    looks_like_columns = stop.channel == "tabular" and stop.reason != "sign_convention"
    if surface != "mcp" and not inspected and (asks_consent or looks_like_columns):
        steps.append(
            ImportStep(
                "To see what MoneyBin could read, and choose whether an AI may help"
                if asks_consent
                else "To see the columns and rows",
                (
                    "import",
                    "preview",
                    file_path,
                    *request.for_preview().cli_args(),
                    *_omit_args(request),
                ),
            )
        )
    return steps


def resume_steps(
    file_path: str,
    request: ImportRequest,
    stop: ConfirmationRequired | None,
    *,
    bridge_response: Path | None = None,
) -> list[ImportStep]:
    """The command that picks up a review its person stopped, answers included.

    ``stop`` is the question left unanswered, or None when there was none.
    """
    dropped = 0
    if stop is not None:
        request, dropped = _without_account_numbers(request, stop)
        # A new account not named yet takes its suggestion, shown for editing:
        # the import would otherwise use it without saying so.
        created = [
            proposal
            for proposal in stop.account_proposals
            if request.bindings_by_key.get(proposal["proposal_ref"]) == "new"
        ]
        request = _suggest_names(created, request)
    return [
        ImportStep(
            "To pick up where you stopped, with every answer you gave",
            tuple(
                request.confirm_command_args(file_path, bridge_response=bridge_response)
            ),
        ),
        *_dropped_answers(dropped),
    ]


def _suggest_names(
    proposals: Sequence[AccountProposalDict],
    request: ImportRequest,
    *,
    placeholder: str | None = None,
) -> ImportRequest:
    """Fill in each account's suggested name where none was given."""
    if request.new_account is not None:
        return request
    metadata = {k: dict(v) for k, v in (request.account_metadata or {}).items()}
    for proposal in proposals:
        metadata.setdefault(metadata_key(proposal, metadata), {}).setdefault(
            "account_name", placeholder or proposal["suggested_name"]
        )
    return replace(request, account_metadata=metadata)


def _dropped_answers(dropped: int) -> list[ImportStep]:
    if not dropped:
        return []
    return [
        ImportStep(
            f"Add your {dropped} account answer(s) again as @N refs, because "
            "the keys you gave can hold account numbers and are left out above"
        )
    ]


def _without_account_numbers(
    request: ImportRequest, stop: ConfirmationRequired
) -> tuple[ImportRequest, int]:
    """Drop answers keyed by an OFX or PDF source key; also how many were dropped.

    That key can be the account number, and these steps are printed where nothing
    masks them. A ``@N`` ref names the same account and says nothing.
    """
    if stop.channel == "tabular":
        return request, 0
    bindings, metadata = request.bindings_by_key, request.account_metadata or {}
    # The account question hands the bindings back keyed by ref, so none is lost.
    lost = [] if stop.reason == "account_confirmation" else list(bindings)
    return (
        replace(
            request,
            account_bindings={k: v for k, v in bindings.items() if is_proposal_ref(k)},
            account_metadata={k: v for k, v in metadata.items() if is_proposal_ref(k)},
        ),
        sum(not is_proposal_ref(key) for key in (*lost, *metadata)),
    )


def _omit_args(request: ImportRequest) -> list[str]:
    return ImportRequest(omitted_fields=request.omitted_fields).answer_args()


def _preview_call(file_path: str, request: ImportRequest) -> str:
    """The ``import_preview`` call that repeats every option already given."""
    options = {
        "mapping": request.overrides,
        "omit_fields": sorted(request.omitted_fields),
        "sheet": request.sheet,
        "date_format": request.date_format,
        "number_format": request.number_format,
    }
    given = "".join(f", {name}={value!r}" for name, value in options.items() if value)
    return f"import_preview(file_path={file_path!r}{given})"


def date_format_step(file_path: str, request: ImportRequest, text: str) -> ImportStep:
    """How an agent names the date format: a staged preview never changes."""
    return ImportStep(
        text,
        call=_preview_call(file_path, replace(request, date_format="<strptime>")),
    )


def _answers(
    stop: ConfirmationRequired,
    file_path: str,
    request: ImportRequest,
    *,
    surface: ImportSurface,
    preview_id: str | None,
    bridge_response: Path | None,
) -> list[ImportStep]:
    """The answers to ``stop.reason``, before any step every reason shares."""
    agent = surface == "mcp"
    # Staging is the MCP way to accept: import_files has no accept of its own.
    accept_call = (
        f"import_confirm(preview_id={preview_id!r})"
        if preview_id
        else f"{_preview_call(file_path, request)}, then import_confirm(preview_id=...)"
    )

    def confirm(text: str, answered: ImportRequest) -> ImportStep:
        return ImportStep(
            text,
            tuple(
                answered.confirm_command_args(
                    file_path, bridge_response=bridge_response
                )
            ),
        )

    def accept(text: str) -> ImportStep:
        if agent:
            return ImportStep(text, call=accept_call)
        return confirm(text, replace(request, confirm=True))

    def correct(text: str, field: str) -> ImportStep:
        # Refused columns are left out, or the same refusal comes back.
        kept = {} if stop.reason == "validation_failure" else request.overrides or {}
        corrected = replace(
            request, confirm=False, overrides={**kept, field: "<source_column>"}
        )
        if agent:
            # A staged preview never changes, so a correction stages another.
            return ImportStep(text, call=_preview_call(file_path, corrected))
        return confirm(text, corrected)

    match stop.reason:
        case "sign_convention":
            return _sign_answers(stop, request, confirm, accept_call if agent else "")
        case "account_confirmation":
            return _account_answers(stop, request, confirm, surface, preview_id)
        case "header_position_ambiguous":
            rows = " (see data.header_position_ambiguous_rows)" if agent else ""
            return [
                accept(
                    "If the row above the header is a balance summary"
                    f"{rows}, accept the detected header"
                ),
                ImportStep(
                    "If that row is a real transaction, correct the file first, "
                    "because the import would skip it"
                ),
            ]
        case "unreadable_date":
            name_format = "If the column is right, name its date format"
            return [
                correct(
                    "No date could be read. If the wrong column is mapped, name the "
                    "one that holds the dates",
                    "transaction_date",
                ),
                date_format_step(file_path, request, name_format)
                if agent
                else confirm(name_format, replace(request, date_format="<strptime>")),
            ]
        case "ai_assistance_required":
            return []  # the preview step asks for the person's consent
        case "unknown_layout" | "validation_failure":
            if agent and preview_id is None:
                return [ImportStep("Review the proposed columns", call=accept_call)]
            steps: list[ImportStep] = []
            # Accepting is refused on a low tier and while a field is missing.
            if (
                not agent
                and stop.confidence.tier != "low"
                and not stop.confidence.missing_required
                and (stop.reason == "unknown_layout" or request.overrides)
            ):
                steps.append(
                    confirm(
                        "Accept the proposed columns",
                        replace(request, confirm=True, overrides=None),
                    )
                )
            steps.append(correct("Correct a column", "<field>"))
            return steps


def _sign_answers(
    stop: ConfirmationRequired,
    request: ImportRequest,
    confirm: Callable[[str, ImportRequest], ImportStep],
    agent_call: str,
) -> list[ImportStep]:
    """Accept the inversion or keep the printed signs; only a person may choose."""
    proposed = stop.proposed
    prior = accepted = None
    if isinstance(proposed, SignConventionProposal):
        prior, accepted = proposed.prior_sign_convention, proposed.sign_convention
    # A first inference is always "this is a card". A re-derived layout can flip
    # either way, so there the card question could name the wrong direction.
    if prior is None:
        invert = (
            "If it is a credit card, record charges as expenses and payments as credits"
        )
        keep = "If it is not a credit card, record amounts exactly as printed"
    else:
        invert = f"Accept the change ({sign_convention_effect(str(accepted))})"
        keep = f"Keep the previous convention ({sign_convention_effect(prior)})"
    tabular = stop.channel == "tabular"
    steps = [
        confirm(
            invert,
            # Only a spreadsheet has --confirm-sign; a PDF names the direction,
            # so --accept alone never flips the amounts.
            replace(request, sign=None, human_sign_confirmation=True)
            if tabular
            else replace(request, sign=accepted),
        ),
        confirm(
            keep,
            replace(
                request,
                sign=prior or "negative_is_expense",
                human_sign_confirmation=False,
            ),
        ),
    ]
    if not agent_call:
        return steps
    evidence = "sign_evidence" if tabular else "sign_sample_rows"
    return [
        ImportStep(
            f"Show the person {evidence} and let them decide, never you",
            call=agent_call,
        ),
        *(replace(step, text=f"In a terminal: {step.text}") for step in steps),
    ]


def _account_answers(
    stop: ConfirmationRequired,
    request: ImportRequest,
    confirm: Callable[[str, ImportRequest], ImportStep],
    surface: ImportSurface,
    preview_id: str | None,
) -> list[ImportStep]:
    """One command that answers every account, keyed by ``@N`` ref only.

    ``ratified_bindings`` holds the answers already given, re-keyed to refs. The
    caller's own keys can be account numbers, so they are never repeated.
    """
    proposals = stop.account_proposals
    bindings = dict(stop.ratified_bindings)
    for proposal in proposals:
        bindings.setdefault(proposal["proposal_ref"], "<account|new>")
    text = "Say which account each one is: an existing account, or 'new'"
    if preview_id is not None:
        return [
            ImportStep(
                f"{text}. For 'new', show the person its suggested_name and add "
                "account_metadata={'@0': {'account_name': ...}}",
                call=f"import_confirm(preview_id={preview_id!r}, "
                f"account_bindings={bindings!r})",
            )
        ]
    named = _suggest_names(
        proposals,
        request,
        # It can hold a last four, which nothing masks in MCP actions.
        placeholder="<suggested_name>" if surface == "mcp" else None,
    )
    steps = [confirm(text, replace(named, account_bindings=bindings))]
    # Only a spreadsheet takes its account's name from its folder.
    if surface != "cli" and stop.channel == "tabular":
        steps.append(
            ImportStep(
                "Or move the file into inbox/<account>/ and sync again, and the "
                "folder names the account"
            )
        )
    return steps
