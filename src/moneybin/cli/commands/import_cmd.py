"""Import commands for MoneyBin CLI.

This module provides the user-facing import workflow: auto-detect file type,
extract, load into DuckDB, and optionally run SQLMesh transforms.
Also provides history, revert, preview, and format management subcommands.
"""

from __future__ import annotations

import errno
import json
import logging
import sys
from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import typer

from moneybin import error_codes
from moneybin.adapters.refresh_adapters import (
    refresh_investment_hints,
    refresh_step_actions,
    refresh_steps_fields,
)
from moneybin.cli.commands import import_inbox, import_labels
from moneybin.cli.output import (
    OutputFormat,
    emit_human_result,
    no_pager_option,
    output_option,
    quiet_option,
    wide_option,
)
from moneybin.cli.prompts import Choice, choose_required
from moneybin.cli.render import (
    build_rows,
    build_summary,
    column_view,
    compose_human_result,
)
from moneybin.cli.utils import (
    format_cli_attention,
    format_cli_failure,
    generated_cli_command,
    get_terminal_policy,
    handle_cli_errors,
    warn_refresh_steps,
    warn_transfers_retired,
)
from moneybin.errors import UserError
from moneybin.extractors.tabular.formats import (
    NumberFormatType,
    SignConventionType,
    resolve_read_settings,
)
from moneybin.matching.reconciliation import RETIRED_SIDES_COLLAPSED
from moneybin.services.refresh_outcome import RefreshStepOutcome

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping, Sequence

    from moneybin.database import Database
    from moneybin.extractors.tabular.formats import TabularFormat
    from moneybin.privacy.payloads.imports import CLIConfirmationRequiredPayload
    from moneybin.repositories.import_log_repo import ImportOutcome
    from moneybin.repositories.pdf_formats_repo import PdfFormat
    from moneybin.services.account_resolution_types import AccountProposalDict
    from moneybin.services.import_confirmation import (
        ConfirmationRequired,
        DisclosureConsent,
        SignConventionProposal,
        TabularReadOptions,
    )
    from moneybin.services.import_service import (
        BatchImportResult,
        BridgeApplyResult,
        CreatedAccount,
        ImportResult,
    )


class _FormatTypeFilter(StrEnum):
    """Projection filter for `import formats list`."""

    tabular = "tabular"
    pdf = "pdf"
    all = "all"


app = typer.Typer(
    help=("Import financial files (OFX/QFX, CSV/TSV/Excel/Parquet) into MoneyBin"),
    no_args_is_help=True,
)
formats_app = typer.Typer(
    help="Manage tabular import format definitions",
    no_args_is_help=True,
)
app.add_typer(formats_app, name="formats")
app.add_typer(import_inbox.app, name="inbox", help="Drain the watched import inbox")
app.add_typer(import_labels.app, name="labels", help="Manage labels on imports")
logger = logging.getLogger(__name__)

# Shown whenever a saved --sign override replays onto a new statement. The
# override disarms the credit-card detector for that format on every future
# import, so the decision is restated at the moment it acts — one message, one
# definition, both the single-file and batch paths echo it.
_SIGN_OVERRIDE_REPLAYED_NOTE = (
    "Sign convention taken from your saved --sign override for this "
    "statement format — the credit-card detector was not consulted. Re-run "
    "with --sign to change it."
)


def _parse_kv(
    values: list[str] | None, *, flag: str, fmt: str
) -> dict[str, str] | None:
    """Parse repeatable ``KEY=VALUE`` CLI options into a stripped dict.

    ``flag`` and ``fmt`` shape only the error message (e.g. ``flag="--override"``,
    ``fmt="field=column"``). Returns ``None`` for empty input.

    Refuses one key given two different values. A dict silently kept the last,
    so the caller's earlier answer vanished with nothing said and no layer below
    ever saw a conflict to refuse — on ``--account-binding`` that settles which
    account a file attaches to by argument order, which is precisely the
    silent-attachment case the gate exists to prevent. Restating the *same*
    value is agreement, not conflict, matching the rule
    ``_apply_account_bindings`` already applies to a re-sent id.
    """
    if not values:
        return None
    result: dict[str, str] = {}
    for raw in values:
        # Stderr, not logger: the value can be a raw source key (an OFX
        # <ACCTID>), and the log handler persists to a file.
        if "=" not in raw:
            typer.echo(
                format_cli_failure(f"Invalid {flag} format (expected {fmt}): {raw!r}"),
                err=True,
            )
            raise typer.Exit(1)
        key, _, value = raw.partition("=")
        key, value = key.strip(), value.strip()
        if key in result and result[key] != value:
            typer.echo(
                format_cli_failure(
                    f"{flag} {key!r} was given twice "
                    f"with different values ({result[key]!r} and {value!r}). Send one."
                ),
                err=True,
            )
            raise typer.Exit(1)
        result[key] = value
    return result


def _parse_overrides(override: list[str] | None) -> dict[str, str] | None:
    """Parse and validate --override field=column values."""
    return _parse_kv(override, flag="--override", fmt="field=column")


def _parse_account_bindings(binding: list[str] | None) -> dict[str, str] | None:
    """Parse --account-binding REF=ACCOUNT|new values (REF is @0 or a source key)."""
    return _parse_kv(binding, flag="--account-binding", fmt="REF=ACCOUNT|new")


def _parse_account_metadata(
    meta: list[str] | None,
) -> dict[str, dict[str, str]] | None:
    """Parse --account-meta source_key:field=value into a nested map."""
    if not meta:
        return None
    result: dict[str, dict[str, str]] = {}
    for raw in meta:
        if ":" not in raw or "=" not in raw.split(":", 1)[1]:
            # Stderr, not logger: the key can be a raw source key.
            typer.echo(
                format_cli_failure(
                    "Invalid --account-meta format "
                    f"(expected source_key:field=value): {raw!r}"
                ),
                err=True,
            )
            raise typer.Exit(1)
        key, _, field_value = raw.partition(":")
        field, _, value = field_value.partition("=")
        result.setdefault(key.strip(), {})[field.strip()] = value.strip()
    return result


def _load_all_formats(
    db: Database | None = None,
) -> tuple[dict[str, TabularFormat], dict[str, TabularFormat]]:
    """Load built-in + user-saved formats, returning (all_formats, builtin).

    Falls back to built-in only if DB is unavailable.
    """
    from moneybin.extractors.tabular.formats import (
        load_builtin_formats,
        load_formats_from_db,
        merge_formats,
    )

    builtin = load_builtin_formats()
    user_formats: dict[str, TabularFormat] = {}
    if db is not None:
        try:
            user_formats = load_formats_from_db(db)
        except Exception:  # DB table may not exist yet
            logger.debug("Could not load user formats from DB, using built-in only")
    all_formats = merge_formats(builtin, user_formats)
    return all_formats, builtin


def _load_pdf_formats(db: Database | None) -> list[PdfFormat]:
    """Load saved PDF format profiles from the DB, or return [] on miss."""
    if db is None:
        return []
    try:
        from moneybin.repositories.pdf_formats_repo import PdfFormatsRepo

        return PdfFormatsRepo(db).list_all()
    except Exception:  # app.pdf_formats may not exist yet
        logger.debug("Could not load PDF formats from DB")
        return []


@app.command("files")
def import_files_command(
    file_paths: list[Path] = typer.Argument(
        ..., help="One or more financial data files to import"
    ),
    refresh: bool = typer.Option(
        True,
        "--refresh/--no-refresh",
        help=(
            "Run the post-load refresh pipeline (matching + transforms + "
            "categorization) once after the batch completes. Pass --no-refresh "
            "to defer; system_status will show transforms_pending and a later "
            "'transform apply' or refresh will catch up."
        ),
    ),
    institution: str | None = typer.Option(
        None,
        "--institution",
        "-i",
        help=(
            "Institution override for OFX/QFX/QBO files. Consulted only when "
            "the file's <FI><ORG>, FID lookup, and filename heuristic all "
            "yield nothing. Ignored for tabular and PDF files, which resolve "
            "their institution from the matched format and filename. "
            "Single-file mode only."
        ),
    ),
    force: bool = typer.Option(
        False,
        "--force",
        "-F",
        help="Re-import a file already in the import log (creates a new batch).",
    ),
    account: str | None = typer.Option(
        None,
        "--account",
        "-a",
        help=(
            "Existing account the file belongs to: name, handle or id. "
            "Single-file mode only. "
            "Not honored for OFX/QFX/QBO, which name their own accounts and can "
            "carry several — use --account-binding there; supplying it is "
            "refused rather than ignored."
        ),
    ),
    new_account: str | None = typer.Option(
        None,
        "--new-account",
        "-n",
        help=(
            "Name for a new account a single-account tabular file belongs to. "
            "Single-file mode only."
        ),
    ),
    account_binding: list[str] = typer.Option(
        None,
        "--account-binding",
        help=(
            "Answer an account confirmation: REF=ACCOUNT|new, repeatable. "
            "REF is the proposal_ref the gate printed (@0 is the file's first "
            "source account) or that proposal's source_account_key. This is how "
            "OFX and PDF imports ratify an account identity; a tabular file "
            "answers through 'import confirm' instead, because its confirmation "
            "also stages a column mapping. For a file already sitting in the "
            "inbox's pending/, answer with 'import confirm' too: only that "
            "command archives the file afterward, so answering here imports the "
            "data but leaves the file pending and the next 'import inbox' "
            "re-offers it. Single-file mode only."
        ),
    ),
    format_name: str | None = typer.Option(
        None,
        "--format",
        "-f",
        help=(
            "Use a specific named format (bypass auto-detection). "
            "Single-file mode only."
        ),
    ),
    override: list[str] = typer.Option(
        None,
        "--override",
        help=(
            "Field→column override, repeatable (e.g. --override date=Date "
            "--override amount=Amount). Single-file mode only."
        ),
    ),
    mapping: list[str] = typer.Option(
        None,
        "--mapping",
        help=(
            "Field→column override, repeatable (alias for --override). "
            "e.g. --mapping description=Memo. Single-file mode only."
        ),
    ),
    confirm: bool = typer.Option(
        False,
        "--confirm/--no-confirm",
        help=(
            "Accept the proposed column mapping without prompting. "
            "Use when a previous import returned confirmation_required. "
            "Single-file mode only."
        ),
    ),
    confirm_sign: bool = typer.Option(
        False,
        "--confirm-sign",
        help=(
            "Explicitly approve an inferred tabular sign inversion. "
            "Single-file mode only."
        ),
    ),
    sign: SignConventionType | None = typer.Option(
        None,
        "--sign",
        help="Sign convention override. Single-file mode only.",
    ),
    date_format: str | None = typer.Option(
        None,
        "--date-format",
        help=(
            "Date format override (strptime format string, e.g. %Y-%m-%d). "
            "Single-file mode only."
        ),
    ),
    number_format: NumberFormatType | None = typer.Option(
        None,
        "--number-format",
        help="Number format override. Single-file mode only.",
    ),
    sheet: str | None = typer.Option(
        None,
        "--sheet",
        help="Excel sheet name (default: auto-select largest). Single-file mode only.",
    ),
    delimiter: str | None = typer.Option(
        None,
        "--delimiter",
        help="Explicit delimiter for text formats. Single-file mode only.",
    ),
    encoding: str | None = typer.Option(
        None,
        "--encoding",
        help=("Explicit file encoding (e.g. utf-8, latin-1). Single-file mode only."),
    ),
    no_row_limit: bool = typer.Option(
        False, "--no-row-limit", help="Override row count limit"
    ),
    no_size_limit: bool = typer.Option(
        False, "--no-size-limit", help="Override file size limit"
    ),
    save_format: bool = typer.Option(
        True,
        "--save-format/--no-save-format",
        help="Auto-save detected format for future imports (default: save)",
    ),
    yes: bool = typer.Option(
        False,
        "--yes",
        "-y",
        help="Do not ask questions; anything that needs an answer stops the import",
    ),
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,
    omit_field: list[str] = typer.Option(
        None,
        "--omit-field",
        help="Omit an optional destination field, repeatable. Tabular files only.",
    ),
) -> None:
    """Import one or more financial data files into MoneyBin.

    Supported file types:
      - OFX/QFX/QBO: Bank and credit card statements
      - CSV/TSV/Excel: Bank transaction exports (Chase, Citi, etc.)
      - Parquet/Feather: Data warehouse exports
      - PDF: Native-text bank statements; other PDFs are stored as tables

    Per-file failures do not abort the batch. The refresh pipeline runs
    once at end of the batch by default; pass --no-refresh to defer.

    Per-file overrides (--institution, --new-account, --format, --override,
    etc.) apply only when a single path is supplied. Pass one file per
    command when per-file overrides are required.

    Examples:
        moneybin import files ~/Downloads/WellsFargo_2025.qfx
        moneybin import files ~/Downloads/*.ofx
        moneybin import files ~/Downloads/chase_activity.csv --new-account "Chase Checking"
        moneybin import files statement.ofx --output json
    """
    from moneybin.cli.output import render_or_json
    from moneybin.cli.utils import handle_cli_errors
    from moneybin.protocol.envelope import build_envelope
    from moneybin.protocol.import_envelope import mark_total_failure
    from moneybin.services.import_confirmation import tabular_omission_fragment
    from moneybin.services.import_service import ImportService

    # --mapping is an alias for --override; merge both into one dict.
    combined_override = list(override or []) + list(mapping or [])
    overrides = _parse_overrides(combined_override or None)
    account_bindings = _parse_account_bindings(list(account_binding or []) or None)
    interactive = not yes and sys.stdin.isatty()

    # Single-file mode (`len(file_paths) == 1`) always uses import_file
    # directly so ImportConfirmationRequiredError can bubble. This variable
    # only drives the warning at line ~289 for multi-file invocations: any
    # per-file flag silently ignored by the batch path warrants a warning.
    # NOTE: ``confirm`` is NOT in this set because the batch path forwards
    # it (see svc.import_files call below). ``overrides`` IS — the batch
    # method doesn't accept it, so multi-file + --mapping silently ignores
    # the override.
    has_single_file_knobs = (
        any(
            v is not None
            for v in (
                institution,
                account,
                new_account,
                format_name,
                sign,
                date_format,
                number_format,
                sheet,
                delimiter,
                encoding,
            )
        )
        or overrides is not None
        or no_row_limit
        or no_size_limit
        or not save_format
    )

    if len(file_paths) > 1 and omit_field:
        raise typer.BadParameter("--omit-field requires one tabular file.")
    if len(file_paths) > 1 and has_single_file_knobs:
        logger.warning(
            format_cli_attention(
                "Per-file flags only apply in single-file mode and will be "
                "ignored. Use one file per command for per-file overrides."
            )
        )
    if len(file_paths) > 1 and account_bindings is not None:
        # Deliberately NOT in has_single_file_knobs above. Everything in that
        # warn-and-drop set is an override; this is an ANSWER to a gate, and a
        # dropped answer returns the identical account_confirmation on every
        # re-run. A source key is also only unambiguous within one file, and the
        # batch path can't route bindings per-file. `import_files` refuses the
        # same input for the same reason.
        raise typer.BadParameter(
            "--account-binding answers one file's account confirmation; run it "
            "with a single file. Each file's source keys are its own.",
            param_hint="'--account-binding'",
        )
    if len(file_paths) > 1 and (confirm or confirm_sign):
        # --confirm with multiple files would silently auto-accept every
        # first-encounter layout in the batch sight-unseen. Each layout is a
        # separate trust decision; refuse the batch and require per-file
        # invocations or use `moneybin import confirm <file>` after the
        # confirmation_required envelopes surface.
        raise typer.BadParameter(
            "--confirm and --confirm-sign cannot be combined with multiple files. Each first-"
            "encounter layout requires its own confirmation. Re-run per-file "
            "or import without --confirm to surface confirmation_required "
            "envelopes, then ratify with `moneybin import confirm <file>`."
        )

    from moneybin.database import get_database

    review_source: bytes | None = None

    files_list: list[dict[str, Any]] = []
    data: dict[str, Any] = {}
    # Declared out here, not in the batch branch, so the total-failure gate
    # after the try block can reach it. The single-file path also sets it, from
    # a synthesized one-file batch, when the file itself fails — that is what
    # gives both paths the same counts, files[] rows, status, and exit code.
    batch_result: BatchImportResult | None = None
    refresh_steps: RefreshStepOutcome | None = None
    try:
        with handle_cli_errors(cli_actor="import_files_command"):
            # Single-file invocations keep fast-fail on missing paths (typo
            # detection), before the database is opened. Multi-file batches
            # defer to ImportService.import_files(), which records a per-file
            # FileNotFoundError as a PerFileResult so the batch contract
            # ("per-file failures do not abort the batch") holds.
            #
            # `Path.exists()` is itself a classified-error site: pathlib only
            # swallows ENOENT/ENOTDIR/EBADF/ELOOP, so a macOS TCC denial
            # (EPERM) propagates out of `.exists()` rather than returning
            # False. That makes THIS the line the headline single-file TCC
            # case reaches — not `svc.import_file` below — so it has to
            # produce the same one-file batch, or the one scenario this
            # affordance exists for is the only one answering `data: []`
            # while every sibling answers `data.files[]`.
            if len(file_paths) == 1:
                try:
                    missing = not file_paths[0].exists()
                except PermissionError as preflight_exc:
                    batch_result = _single_file_failure(file_paths[0], preflight_exc)
                    files_list, data = _batch_payload(batch_result)
                else:
                    if missing:
                        batch_result = _single_file_failure(
                            file_paths[0], _file_not_found(file_paths[0])
                        )
                        files_list, data = _batch_payload(batch_result)

            # Skipped when the preflight already failed: the file was never
            # opened, so there is nothing to import and no reason to take a
            # write connection.
            if batch_result is None:
                with get_database(read_only=False) as db:
                    svc = ImportService(db)
                    # Single-path invocations always use import_file directly
                    # so ImportConfirmationRequiredError can bubble to the CLI
                    # handler. Multi-path stays on import_files (batch
                    # contract).
                    if len(file_paths) == 1:
                        import_kwargs: dict[str, Any] = {
                            "file_path": file_paths[0],
                            "refresh": refresh,
                            "institution": institution,
                            "force": force,
                            "interactive": interactive,
                            "account": account,
                            "new_account": new_account,
                            "format_name": format_name,
                            "overrides": overrides,
                            "sign": sign,
                            "date_format": date_format or None,
                            "number_format": number_format,
                            "save_format": save_format,
                            "sheet": sheet,
                            "delimiter": delimiter,
                            "encoding": encoding,
                            "no_row_limit": no_row_limit,
                            "no_size_limit": no_size_limit,
                            "confirm": confirm,
                            "actor_kind": "human",
                            "account_bindings": account_bindings,
                        }
                        if omit_field:
                            import_kwargs["_omitted_fields"] = frozenset(omit_field)
                        if confirm_sign:
                            import_kwargs["human_sign_confirmation"] = True
                        from moneybin.services.import_service import (
                            ImportAttempt,
                            ImportRefreshError,
                            PDFNeedsExtractionError,
                            PDFNoTablesError,
                            detect_import_file_type,
                            read_tabular_import_source,
                        )

                        attempt = ImportAttempt(db, file_paths[0])
                        refresh_error: str | None = None
                        try:
                            if detect_import_file_type(file_paths[0]) == "tabular":
                                review_source = read_tabular_import_source(
                                    file_paths[0],
                                    db=db,
                                    format_name=format_name,
                                    delimiter=delimiter,
                                    encoding=encoding,
                                    no_size_limit=no_size_limit,
                                )
                                import_kwargs["source_bytes"] = review_source
                            try:
                                result = svc.import_file(**import_kwargs)
                            except ImportRefreshError as refresh_exc:
                                # The rows landed: report the file, then exit 1
                                # on the refresh, as a multi-file import does.
                                if refresh_exc.result is None:
                                    raise
                                result = refresh_exc.result
                                refresh_error = result.transforms_error or str(
                                    refresh_exc
                                )
                        except (
                            UserError,
                            ValueError,
                            PermissionError,
                            PDFNeedsExtractionError,
                            PDFNoTablesError,
                        ) as file_exc:
                            # A failure attributable to THIS FILE is part of the
                            # import contract, not a command-level error: the batch
                            # path and the MCP tool both answer with counts plus a
                            # data.files[] row. Letting handle_cli_errors claim it
                            # answers `data: []` instead, so the per-file error,
                            # code, and hint reach scripted callers on every path
                            # but the single-file one — the most common invocation,
                            # and the one this change's recovery advice targets.
                            #
                            # Deliberately narrow: a locked or uninitialised
                            # database is not a failed file, and reporting it as
                            # `failed_count: 1` would blame a file that was never
                            # read. Those stay with handle_cli_errors, which is
                            # also where anything unclassified still surfaces.
                            batch_result = _single_file_failure(
                                file_paths[0], file_exc, attempt.logged()
                            )
                            files_list, data = _batch_payload(batch_result)
                        else:
                            if result.sign_assumed:
                                typer.echo(
                                    format_cli_attention(
                                        _sign_assumed_notice(
                                            result.sign_assumed, result.import_id
                                        )
                                    ),
                                    err=True,
                                )
                            if result.sign_correction_suggested:
                                typer.echo(
                                    format_cli_attention(
                                        "Sign convention may be inverted (running "
                                        "balance suggests negation). If amounts look "
                                        "wrong, re-run with --sign to override."
                                    ),
                                    err=True,
                                )
                            if result.sign_override_replayed:
                                typer.echo(
                                    format_cli_attention(_SIGN_OVERRIDE_REPLAYED_NOTE),
                                    err=True,
                                )
                            # Through the batch projector rather than an inline
                            # dict: the per-file row is a public contract agents
                            # branch on, and a second copy of it is how
                            # `error`/`hint` once reached the batch path only.
                            batch_result = _single_file_success(
                                file_paths[0], result, refresh, refresh_error
                            )
                            files_list, data = _batch_payload(batch_result)
                            refresh_steps = batch_result.refresh_steps
                    else:
                        batch_result = svc.import_files(
                            [str(p) for p in file_paths],
                            refresh=refresh,
                            force=force,
                            interactive=interactive,
                            confirm=confirm,
                            actor_kind="human",
                        )
                        assumed = [r for r in batch_result.per_file if r.sign_assumed]
                        if assumed:
                            typer.echo(
                                format_cli_attention(
                                    _batch_sign_assumed_notice([
                                        (r.path, r.import_id) for r in assumed
                                    ])
                                ),
                                err=True,
                            )
                        if any(
                            r.sign_correction_suggested for r in batch_result.per_file
                        ):
                            typer.echo(
                                format_cli_attention(
                                    "Sign convention may be inverted for one or "
                                    "more imports (running balance suggests negation). "
                                    "If amounts look wrong, re-run with --sign to "
                                    "override."
                                ),
                                err=True,
                            )
                        if any(r.sign_override_replayed for r in batch_result.per_file):
                            typer.echo(
                                format_cli_attention(_SIGN_OVERRIDE_REPLAYED_NOTE),
                                err=True,
                            )
                        files_list, data = _batch_payload(batch_result)
                        refresh_steps = batch_result.refresh_steps
    except Exception as _exc:  # dispatch on type below
        import shlex

        from moneybin.services.import_confirmation import (
            ImportConfirmationRequiredError,
            TabularReadOptions,
            header_position_ambiguous_recovery,
            header_row_consumed_recovery,
            unreadable_date_recovery,
        )
        from moneybin.services.import_service import (
            ImportRefreshError,
        )

        read_options = TabularReadOptions(
            format_name=format_name,
            date_format=date_format,
            number_format=number_format,
            sheet=sheet,
            delimiter=delimiter,
            encoding=encoding,
            no_row_limit=no_row_limit,
            no_size_limit=no_size_limit,
            force=force,
        )

        # Ahead of every dispatch below, because none of them reach the
        # success-path warning further down: the refresh reconciled inside its
        # match step and committed there, so these reversals outlived the
        # transform failure that raised. A decision the *user* made being undone
        # is disclosed whether or not what followed it succeeded.
        if isinstance(_exc, ImportRefreshError):
            warn_transfers_retired(
                _exc.transfers_retired, cause=RETIRED_SIDES_COLLAPSED
            )

        if isinstance(_exc, ImportConfirmationRequiredError):
            # Surface the confirmation_required envelope.  Non-TTY / --output
            # json callers get JSON directly; interactive callers see a
            # human-readable summary with re-run instructions.
            outcome = _exc.outcome
            file_path_str = str(file_paths[0]) if len(file_paths) == 1 else ""
            quoted_path = shlex.quote(file_path_str)
            envelope_data = _confirmation_envelope_data(outcome)
            confirm_actions: list[str] = []
            if outcome.reason == "sign_convention":
                # A card statement proposes inverting every amount. The agent must
                # NOT blind-accept it, and there's no column mapping to preview —
                # so name the two honest recoveries, not the tabular
                # accept/mapping/preview hints. error_message is self-contained
                # (it already names the commands) and leads instead of the generic
                # "Validation failed" prefix (this is a proposal, not a failure).
                if outcome.error_message:
                    confirm_actions.append(outcome.error_message)
                proposed_sign, prior_sign = _sign_direction(outcome)
                confirm_actions.extend(
                    _sign_recovery_commands(
                        file_path_str,
                        channel=outcome.channel,
                        accept=confirm or overrides is None,
                        mapping=overrides,
                        omitted_fields=frozenset(omit_field or []),
                        save_format=save_format,
                        institution=institution,
                        account=account,
                        new_account=new_account,
                        account_bindings=account_bindings,
                        proposed_sign=proposed_sign,
                        prior_sign=prior_sign,
                        read_options=read_options,
                    )
                )
            else:
                if outcome.error_message:
                    confirm_actions.append(
                        f"Validation failed: {outcome.error_message}"
                    )
                if outcome.reason == "account_confirmation":
                    # The layout is settled; only the account identity needs
                    # ratifying. Replay the current confirmation inputs because
                    # retries persist no partial state, and add the missing binding.
                    # The generic alternate mapping hints below remain irrelevant.
                    # account_bindings rides along: retries persist no partial
                    # state, so a two-account file answered one at a time needs
                    # every binding re-sent together or the printed command
                    # drops the answer already given and never converges.
                    confirm_actions.append(
                        f"Run `{_account_recovery_command(file_path_str, outcome, accept=confirm or overrides is None, mapping=overrides, omitted_fields=frozenset(omit_field or []), save_format=save_format, institution=institution, account=account, new_account=new_account, confirm_sign=confirm_sign, sign=sign, read_options=read_options)}` "
                        "to bind each proposed account (adopt an existing id, or "
                        "'new' to keep distinct)."
                    )
                elif outcome.reason == "header_row_consumed":
                    confirm_actions.append(
                        header_row_consumed_recovery(
                            file_path_str,
                            format_name=format_name,
                            # Prefer what the read actually resolved; fall back
                            # to the caller's own flags when the confirmation
                            # carries none.
                            read_options=outcome.retry_read_options or read_options,
                            omitted_fields=frozenset(omit_field or []),
                        )
                    )
                elif outcome.reason == "header_position_ambiguous":
                    confirm_actions.append(
                        header_position_ambiguous_recovery(
                            file_path_str,
                            read_options=read_options,
                            omitted_fields=frozenset(omit_field or []),
                        )
                    )
                elif outcome.reason == "unreadable_date":
                    confirm_actions.append(
                        unreadable_date_recovery(
                            file_path_str,
                            read_options=read_options,
                            omitted_fields=frozenset(omit_field or []),
                        )
                    )
                else:
                    # resolve_or_confirm refuses Accept on low-tier proposals (the
                    # detector couldn't form a complete one); suggesting --confirm
                    # there would just bounce back with the same outcome. Only
                    # surface the accept hint when the tier permits acceptance.
                    if outcome.confidence.tier != "low":
                        confirm_actions.append(
                            "Re-run with --confirm to accept the proposed mapping "
                            "as-is."
                        )
                    confirm_actions.append(
                        "Re-run with --mapping <field>=<column> to override specific "
                        "fields."
                    )
                    if outcome.confidence.tier != "low":
                        read_args_str = (
                            read_options.cli_fragment()
                            + tabular_omission_fragment(frozenset(omit_field or []))
                        )
                        confirm_actions.append(
                            f"Run `moneybin import confirm {quoted_path} --accept"
                            f"{read_args_str}` as a subcommand."
                        )
                # Same rule as the inbox subfolder recovery: an action is only
                # worth printing on a channel that can run it.
                if _can_preview(outcome):
                    preview_args_str = _preview_read_options(
                        outcome, read_options
                    ).cli_fragment() + tabular_omission_fragment(
                        frozenset(omit_field or [])
                    )
                    confirm_actions.append(
                        f"Run `moneybin import preview {quoted_path}"
                        f"{preview_args_str}` to inspect the proposal."
                    )
            if output == OutputFormat.JSON:
                # JSON always emits the full ResponseEnvelope so CLI --output
                # json matches the MCP envelope shape (same top-level
                # status/summary/data/actions wrapper), even under redirection.
                confirm_envelope = build_envelope(
                    data=envelope_data,
                    sensitivity="medium",
                    actions=confirm_actions,
                )
                render_or_json(
                    confirm_envelope,
                    OutputFormat.JSON,
                    cli_actor="import_files_command",
                )
                raise typer.Exit(1) from _exc
            # Text remains text under redirection. This receipt does not prompt;
            # it records the required confirmation and exits nonzero.
            _render_confirmation_prompt(
                outcome,
                file_path_str,
                accept=confirm or overrides is None,
                mapping=overrides,
                omitted_fields=frozenset(omit_field or []),
                save_format=save_format,
                institution=institution,
                account=account,
                new_account=new_account,
                # Same reason the non-TTY branch above replays them: retries
                # persist no partial state, so a command that omits the answers
                # already given re-raises the gate they satisfied.
                account_bindings=account_bindings,
                confirm_sign=confirm_sign,
                sign=sign,
                read_options=read_options,
            )
            if (
                len(file_paths) == 1
                and not yes
                and get_terminal_policy().interactive
                and outcome.channel == "tabular"
                and outcome.reason in ("unknown_layout", "validation_failure")
            ):
                omitted_fields: set[str] = set(omit_field or [])
                reviewed_mapping = _review_import_mapping(
                    outcome, overrides, omitted_fields
                )
                if reviewed_mapping is not None:
                    with handle_cli_errors(cli_actor="import_files_command"):
                        _complete_import_confirmation(
                            cli_actor="import_files_command",
                            file_path=file_paths[0],
                            accept=True,
                            mapping=[],
                            reviewed_mapping=reviewed_mapping,
                            reviewed_source=review_source,
                            omitted_fields=frozenset(omitted_fields),
                            format_name=format_name,
                            bridge_response=None,
                            confirm=False,
                            confirm_sign=confirm_sign,
                            sign=sign,
                            date_format=date_format,
                            number_format=number_format,
                            sheet=sheet,
                            delimiter=delimiter,
                            encoding=encoding,
                            no_row_limit=no_row_limit,
                            no_size_limit=no_size_limit,
                            institution=institution,
                            account=account,
                            new_account=new_account,
                            account_binding=[
                                f"{k}={v}" for k, v in (account_bindings or {}).items()
                            ],
                            account_meta=[],
                            save_format=save_format,
                            output=output,
                            quiet=quiet,
                            refresh=refresh,
                            force=force,
                        )
                    return
            raise typer.Exit(1) from _exc

        # Everything else belongs to handle_cli_errors: it classifies every
        # exception it recognizes (the Database*Errors, and any ValueError or
        # PermissionError the single-file branch did not already claim as a
        # per-file failure) into a structured error envelope and a typer.Exit,
        # and re-raises what it does not. Only ImportConfirmationRequiredError
        # — unclassified by design, so it can carry its proposal — reaches the
        # branch above.
        raise

    # Bump sensitivity to "medium" when any per-file entry carries a
    # confirmation_payload — those payloads include detector samples
    # (description / merchant cells) and must match the single-file
    # confirmation_required envelope's medium tier so agents apply the
    # same consent gate to batch proposals.
    # `error` and `hint` are DESCRIPTION-tier in `ImportPerFileRow`, which is
    # what the MCP path derives its tier from. They are prose that can name the
    # failing path, so a batch carrying either is medium on this surface too —
    # otherwise the same bytes ship as `low` from the CLI and `medium` from
    # MCP, and the privacy-audit row inherits the under-declaration.
    # `accounts_created` is here for the same reason: its `account_name` is
    # USER_NOTE in `ImportCreatedAccount`, but this path builds a bare dict, so
    # nothing downstream can re-derive that tier from the annotation.
    batch_sensitivity = (
        "medium"
        if any(
            f.get("confirmation_payload")
            or f.get("error")
            or f.get("hint")
            or f.get("accounts_created")
            for f in files_list
        )
        else "low"
    )

    # An account gate outranks all of the above: `source_account_key` is
    # ACCOUNT_IDENTIFIER, and on OFX it is the <ACCTID> the institution issued.
    # A bare dict lets `render_or_json` derive neither the tier nor
    # `classes_returned`, so the stamp and the privacy-audit row would
    # under-declare what MCP's typed payload calls critical. Both values come
    # from `ImportConfirmationPayload` itself, so a change to its declarations
    # moves this surface with it rather than leaving a literal behind.
    def _gates_an_account(row: dict[str, Any]) -> bool:
        payload = row.get("confirmation_payload")
        if not isinstance(payload, dict):
            return False
        return bool(cast("dict[str, Any]", payload).get("account_proposals"))

    classes_returned: list[str] | None = None
    if any(_gates_an_account(f) for f in files_list):
        # defer import to keep CLI cold-start light
        from moneybin.privacy.classified_envelope import (
            classify,
        )

        # defer import to keep CLI cold-start light
        from moneybin.privacy.payloads.imports import (
            ImportConfirmationPayload,
        )

        # The shared classification primitive, not a second inline derivation:
        # one function answers "what tier and classes does this payload carry"
        # on every surface, so a change to the declarations moves them together.
        classification = classify(ImportConfirmationPayload)
        batch_sensitivity = classification.sensitivity
        classes_returned = classification.classes_returned
    envelope = build_envelope(
        data=data,
        sensitivity=batch_sensitivity,
        actions=refresh_investment_hints(refresh_steps),
        recovery_actions=refresh_step_actions(
            refresh_steps, apply_failed=bool(data.get("transforms_error"))
        )
        or None,
    )
    # Same gate the MCP import_files tool applies, from the same function:
    # "every file failed" must read as a failure on both surfaces, or a script
    # checking .status proceeds as though the data landed.
    envelope = mark_total_failure(envelope, batch_result)
    if output == OutputFormat.JSON:
        render_or_json(
            envelope,
            output,
            cli_actor="import_files_command",
            classes_returned=classes_returned,
        )
    else:
        # A receipt is the requested result, not optional chatter.  In
        # particular, --quiet cannot hide a saved file, a failed requested
        # file, or its service-provided recovery.  It is intentionally a
        # finite, unpaged answer even when a shell expands a large glob.
        emit_human_result(
            _batch_receipt(data),
            policy=get_terminal_policy(),
            finite_read=False,
            receipt=True,
        )
        for file_result in files_list:
            # Account display names are user supplied and stay off the logger
            # path.  The compact receipt identifies the file; this direct
            # stderr disclosure preserves the established account correction
            # guidance without putting labels into durable logs.
            echo_accounts_created(file_result.get("accounts_created") or [])

    # The import's refresh runs the matcher, so folding a duplicate can reverse
    # a transfer the user accepted. Same helper and sentence as the matcher
    # commands: the event is identical, only the surface differs. Outside both
    # branches above for the reason `refresh.py` states — this is a decision the
    # *user* made being undone, not a status line, so it survives --quiet and is
    # emitted alongside JSON (where the count is in the payload too).
    warn_transfers_retired(
        int(data.get("transfers_retired") or 0), cause=RETIRED_SIDES_COLLAPSED
    )
    # Outside both branches for the same reason: the import reached the network
    # for exchange rates and ran three other best-effort steps on the user's
    # behalf, and each carries a remedy the count above does not.
    warn_refresh_steps(refresh_steps)

    # Batch import succeeds file-by-file but the post-import SQLMesh apply is
    # a separate failure surface. Exit non-zero so scripts and agents detect
    # that core tables were not refreshed even when every file imported.
    # Mirrors the fail-loud single-file path that raises on refresh() error.
    #
    # The envelope's own status covers the other batch-level failure: an
    # all-failed batch. Reading it (rather than re-deriving the condition)
    # keeps the exit code and the reported status from disagreeing.
    if (
        data.get("transforms_error")
        or envelope.status == "error"
        or (refresh_steps is not None and refresh_steps.transform_blocked)
        or data.get("failed_count")
        or data.get("confirmation_required_count")
    ):
        raise typer.Exit(1)


def _batch_payload(
    batch: BatchImportResult,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Project a batch result into the ``files[]`` rows and ``data`` dict.

    One builder for every path that reports a batch — the multi-file import and
    the synthesized single-file failure — because the per-file row shape is a
    public contract that agents branch on. Two inline copies is how `error` and
    `hint` reached one surface and not the other.

    The rows stay a bare dict rather than becoming the typed payload MCP uses,
    because the omitted keys below are themselves the contract: a dataclass
    emits every field, so `error`, `hint`, `accounts_created`, and
    `confirmation_payload` would start arriving as `null` on every row.
    """
    files_list = [
        {
            "path": r.path,
            "status": r.status,
            "source_type": r.source_type,
            "rows_loaded": r.rows_loaded,
            "import_id": r.import_id,
            "outcome": r.outcome,
            "row_count": r.row_count,
            "row_kind": r.row_kind,
            # Always include sign_correction_suggested so JSON-output agents
            # see a structured signal that amounts may need re-import with
            # --sign — the TTY path already warns to stderr; this closes the
            # gap for scripted callers.
            "sign_correction_suggested": r.sign_correction_suggested,
            # Same reasoning as sign_correction_suggested: the ambiguous-mapping
            # log record that used to be the only notice of this now lands here
            # too, so a scripted caller sees it without scraping the log file.
            "sign_assumed": r.sign_assumed,
            "sign_override_replayed": r.sign_override_replayed,
            # Omitted rather than emitted empty: this key means "an account you
            # have never seen now exists", and a key present on every row stops
            # reading as news. Same reason `error` and `hint` are conditional.
            **(
                {
                    "accounts_created": [
                        {"account_id": a.account_id, "account_name": a.account_name}
                        for a in r.accounts_created
                    ]
                }
                if r.accounts_created
                else {}
            ),
            **({"error": r.error} if r.error else {}),
            # Paired with "error" so scripted/agent callers get the same stable
            # code the MCP files[] rows carry.
            **({"error_code": r.error_code} if r.error_code else {}),
            # The recovery advice travels with the code — a scripted caller
            # hitting a TCC block needs the fix, not just the classification.
            **({"hint": r.hint} if r.hint else {}),
            # The structured facts behind the code (errno, platform,
            # protected_root). `hint` says it in prose; this is what a script
            # branches on without matching that prose.
            **({"details": r.details} if r.details else {}),
            **(
                {"confirmation_payload": r.confirmation_payload}
                if r.confirmation_payload
                else {}
            ),
        }
        for r in batch.per_file
    ]
    data: dict[str, Any] = {
        "imported_count": batch.imported_count,
        "already_imported_count": batch.already_imported_count,
        "failed_count": batch.failed_count,
        "confirmation_required_count": batch.confirmation_required_count,
        "total_count": batch.total_count,
        "outcome_counts": batch.outcome_counts,
        "transforms_applied": batch.transforms_applied,
        "transforms_duration_seconds": batch.transforms_duration_seconds,
        "transfers_retired": batch.transfers_retired,
        "files": files_list,
        # Flat, and named as every other surface names them: the import ran a
        # matcher, a categorizer, an identity pass and a network rate backfill,
        # and `transforms_error` below reports only SQLMesh apply failures.
        **refresh_steps_fields(batch.refresh_steps),
    }
    if batch.transforms_error:
        data["transforms_error"] = batch.transforms_error
    return files_list, data


def _sign_assumed_notice(sign_assumed: str, import_id: str | None) -> str:
    """The attention line for an import that guessed its sign convention.

    The import has already committed, so "rerun with --sign" alone would
    double-load the file: rows without source ids hash the signed amount into
    their transaction id, so a flipped re-import adds negatives beside the
    positives, and rows with source ids are ignored on re-import and keep the
    wrong sign. Revert first; the id is the one `import history` shows.
    """
    revert_cmd = generated_cli_command("import", "revert", import_id or "<import_id>")
    revert = f"revert it with '{revert_cmd}'"
    return (
        f"Sign convention assumed: {sign_assumed} (all amounts appear positive). "
        f"If expense amounts look wrong, {revert} and re-import the file with "
        "--sign negative_is_income."
    )


def _batch_sign_assumed_notice(files: list[tuple[str, str | None]]) -> str:
    """The batch form of :func:`_sign_assumed_notice`.

    `--sign` is ignored in multi-file mode, so each affected file has to be
    reverted and re-imported on its own.
    """
    named = ", ".join(
        f"{Path(file_path).name} (import {import_id or '<import_id>'})"
        for file_path, import_id in files
    )
    revert_cmd = generated_cli_command("import", "revert", "<import_id>")
    return (
        f"Sign convention assumed for {named} (all amounts appear positive). "
        f"If expense amounts look wrong, revert each with '{revert_cmd}' and "
        "re-import that file on its own with --sign negative_is_income; --sign "
        "is ignored when several files import together."
    )


_FORCE_HINT = "Pass --force to load the file again"

# The longest label a successful receipt prints, so a receipt that omits the row
# still lines up with one that has it.
_RECEIPT_LABEL_WIDTH = len("Derived data")


def _batch_receipt(data: Mapping[str, Any]) -> object:
    """Build the complete unpaged text receipt for ``import files``.

    The JSON projection remains `_batch_payload`; this only arranges its known
    facts for people.  Keeping the decision here prevents quiet and redirected
    text from losing a partial batch's saved/failed scope.
    """
    imported = int(data["imported_count"])
    repeats = int(data["already_imported_count"])
    failed = int(data["failed_count"])
    pending = int(data["confirmation_required_count"])
    total = int(data["total_count"])
    transforms_error = data.get("transforms_error")
    from moneybin.services.import_service import outcome_phrase

    symbols = get_terminal_policy().symbols
    done = imported + repeats
    if pending and not failed and not transforms_error and not done:
        title = f"{symbols.attention} Import needs confirmation"
    elif (failed or pending or transforms_error) and done:
        title = f"{symbols.attention} Import partially completed"
    elif failed or pending or transforms_error:
        title = f"{symbols.failure} Import incomplete"
    elif repeats and not imported:
        title = f"{symbols.success} Already imported, nothing to do"
    else:
        title = f"{symbols.success} Import complete"

    details: list[tuple[str, str]] = [
        (
            "Files",
            f"{imported} of {total} imported"
            + (f", {repeats} already imported" if repeats else ""),
        )
    ]
    for file_result in cast("list[dict[str, Any]]", data["files"]):
        path = str(file_result["path"])
        status = str(file_result["status"])
        phrase = outcome_phrase(
            file_result.get("outcome"),
            int(file_result.get("row_count") or 0),
            str(file_result.get("row_kind")),
        )
        if status == "imported":
            # The id `import history` lists and `import revert` takes for this
            # same batch — omitting it left the receipt naming no way to
            # revert what it just reported saving.
            import_id = file_result.get("import_id")
            id_note = f" (import {import_id})" if import_id else ""
            details.append((
                "Saved",
                f"{path} — {file_result.get('rows_loaded') or 0:,} rows loaded{id_note}",
            ))
        elif status == "already_imported":
            details.append((
                "Unchanged",
                f"{path} (import {file_result['import_id']})",
            ))
        elif status == "confirmation_required":
            details.append((
                "Needs confirmation",
                f"{path} — no transactions imported from this file",
            ))
        else:
            details.append((
                "Failed",
                f"{path} — {file_result.get('error') or 'Import failed'}",
            ))
            if hint := file_result.get("hint"):
                details.append(("Recovery", str(hint)))
        details.append(("Outcome", phrase))

    if repeats:
        details.append(("Load again", "Pass --force"))
    if data["transforms_applied"]:
        details.append(("Derived data", "Core tables rebuilt"))
    elif transforms_error:
        details.append((
            "Derived data",
            "Core tables were not rebuilt; reports may remain stale",
        ))
        details.append(("Transform error", str(transforms_error)))
    if counts := cast("dict[str, int]", data.get("outcome_counts") or {}):
        details.append((
            "Outcomes",
            ", ".join(f"{count} {name}" for name, count in counts.items()),
        ))
    return compose_human_result((
        build_summary(details, title=title, min_label_width=_RECEIPT_LABEL_WIDTH),
    ))


def _confirm_receipt(title: str, pairs: Sequence[tuple[str, str | int]]) -> None:
    """Emit one essential, unpaged ``import confirm`` receipt."""
    emit_human_result(
        compose_human_result((build_summary(pairs, title=title),)),
        policy=get_terminal_policy(),
        finite_read=False,
        receipt=True,
    )


def _accounts_created_payload(
    accounts: Sequence[CreatedAccount],
) -> list[dict[str, str]]:
    """Project minted accounts for a JSON envelope."""
    return [
        {"account_id": a.account_id, "account_name": a.account_name} for a in accounts
    ]


def echo_disputed_rows(
    rows: Sequence[Sequence[str]],
    header_cells: Sequence[str],
    field_mapping: Mapping[str, str],
) -> None:
    """Show the row(s) behind a header_position_ambiguous confirm.

    Selects via ``disputed_row_fields`` (date/amount/description cells
    only — every other cell omitted, never printed) then renders via
    ``echo_disputed_row_fields``. Pass the PROPOSED mapping when only one
    exists yet (first-contact confirm). The inbox sidecar replay path
    (``import_inbox.py``) already has the ALLOWLISTED shape persisted — it
    calls ``echo_disputed_row_fields`` directly rather than re-selecting
    from raw rows it no longer has.
    """
    if not rows:
        return
    from moneybin.services.import_confirmation import disputed_row_fields

    echo_disputed_row_fields(disputed_row_fields(rows, header_cells, field_mapping))


def echo_disputed_row_fields(fields_by_row: Sequence[Mapping[str, str]]) -> None:
    """Render an already-allowlisted disputed-row projection.

    Same routing as ``echo_accounts_created``: row content is file data, not
    static text, so it goes through ``typer.echo(err=True)`` rather than the
    log pipeline — ``log_to_file`` defaults to True. Names a row with
    nothing displayable explicitly, rather than printing a blank line.
    """
    if not fields_by_row:
        return
    typer.echo("   Disputed row(s):", err=True)
    for fields in fields_by_row:
        if not fields:
            typer.echo("     (no displayable fields)", err=True)
            continue
        rendered = ", ".join(f"{dest}={value}" for dest, value in fields.items())
        typer.echo(f"     {rendered}", err=True)


def echo_accounts_created(accounts: Sequence[dict[str, str]]) -> None:
    """Name the accounts an import created, and how to correct one.

    This is the visible half of "gate the merge, not the mint": a first-contact
    mint no longer stops the import, so it has to announce itself instead. Both
    recoveries are named because they are different commands — a wrong *name* is
    a rename, a wrong *identity* is a merge — and neither is guessable.

    ``typer.echo``, not ``logger.info``: a account_name is the resolved account
    label ``core.dim_accounts`` stores, which a user override can turn into
    anything they typed — including the holder's name — so it must not reach the
    log pipeline.
    """
    if not accounts:
        return
    for account in accounts:
        typer.echo(
            format_cli_attention(
                f"Created account: {account['account_name']} ({account['account_id']})"
            ),
            err=True,
        )
    typer.echo(
        # --account-name takes a value; ending the hint at the flag prints a
        # command that exits on a missing option value.
        "   Rename with 'moneybin accounts set <account> --account-name <name>'; "
        "if it duplicates an account you already have, "
        "'moneybin accounts links run' proposes the merge — and if that "
        "proposes nothing, the pair shares no signal, so name it yourself with "
        "'moneybin accounts links run <account> <candidate_account>'.",
        err=True,
    )


def _file_not_found(path: Path) -> FileNotFoundError:
    """The error for a path that is not there; it classifies as needs_help."""
    return FileNotFoundError(errno.ENOENT, "File not found", str(path))


def _single_file_success(
    file_path: Path,
    result: ImportResult,
    refresh: bool,
    transforms_error: str | None = None,
) -> BatchImportResult:
    """Wrap a returned single-file import as the one-file batch it really is.

    Twin of ``_single_file_failure``, and for the same reason: both feed
    ``_batch_payload`` so `moneybin import files a.csv` and
    `moneybin import files a.csv b.csv` describe a file identically.
    """
    from moneybin.services.import_service import (
        BatchImportResult,
        imported_file_result,
    )

    return BatchImportResult(
        per_file=[imported_file_result(str(file_path), result)],
        transforms_applied=refresh and result.core_tables_rebuilt,
        transforms_duration_seconds=result.transforms_duration_seconds,
        transforms_error=transforms_error,
        # The single-file refresh reaches the same reconciliation the batch one
        # does, so the count has to ride onto the batch this synthesizes —
        # everything downstream reads it from here, not from ImportResult.
        transfers_retired=result.transfers_retired,
        # And the rest of that refresh, for the same reason.
        refresh_steps=result.refresh_steps,
    )


def _single_file_failure(
    file_path: Path,
    exc: Exception,
    logged: tuple[ImportOutcome, int] | None = None,
) -> BatchImportResult:
    """Wrap a file-attributable failure as the one-file batch it really is.

    Mirrors the MCP ``import_files`` single-file branch, down to sharing
    ``failed_file_result`` — the classified message, code, and hint must be
    identical whichever surface asked. It is also what keeps raw ``str(e)`` off
    the wire for anything it cannot classify. ``logged`` is the attempt's
    ``app.import_log`` row, when it wrote one.
    """
    from moneybin.services.import_service import (
        BatchImportResult,
        failed_file_result,
    )

    # The class name, never the message: a classified message is user-safe but
    # still names the path, and logs stay PII-free.
    logger.warning(f"Import failed for one file: {type(exc).__name__}")
    return BatchImportResult(
        per_file=[failed_file_result(str(file_path), exc, logged)],
        transforms_applied=False,
        transforms_duration_seconds=None,
    )


def _confirmation_envelope_data(
    outcome: ConfirmationRequired,
) -> CLIConfirmationRequiredPayload:
    """Build the ``confirmation_required`` envelope ``data`` from an outcome.

    Shared by ``import files`` and ``import confirm`` so the JSON shape cannot
    drift between the two surfaces. Delegates to the canonical
    ``confirmation_payload_dict`` — the single source MCP and the batch service
    also use — so a new channel field (e.g. ``bridge_payload``) lands in one
    place; this wrapper only prepends the CLI-envelope ``status`` field. The
    per-command ``actions[]`` hints differ (files-level vs confirm-subcommand
    context) and stay in the callers.

    Typed, not a bare dict: ``render_or_json`` derives the envelope's
    sensitivity and the audit log's ``classes_returned`` from
    ``type(envelope.data)``, and a bare dict declares nothing.
    """
    # defer import to keep CLI cold-start light
    from moneybin.privacy.payloads.imports import (
        CLIConfirmationRequiredPayload,
    )

    # defer import to keep CLI cold-start light
    from moneybin.services.import_confirmation import (
        confirmation_payload_dict,
    )

    # defer import to keep CLI cold-start light
    from moneybin.services.import_service import row_kind_for, stop_outcome

    stopped = stop_outcome(outcome)
    return CLIConfirmationRequiredPayload(
        status="confirmation_required",
        outcome=stopped,
        row_count=0,
        row_kind=row_kind_for(stopped),
        **cast(Any, confirmation_payload_dict(outcome)),
    )


def format_account_candidate(candidate: Mapping[str, object]) -> str:
    """Format one account candidate with any available ledger evidence."""
    account_id = str(candidate.get("account_id", ""))
    account_name = str(candidate.get("account_name", ""))
    signal = str(candidate.get("signal", ""))
    rendered = f"{account_id}  ({account_name}, {signal})"

    matched = candidate.get("overlap_matched")
    comparable = candidate.get("overlap_comparable")
    if type(matched) is not int or type(comparable) is not int:
        return rendered
    if comparable == 0:
        return f"{rendered} · ledger overlap: no comparable transactions"

    overlap = f"ledger overlap: {matched}/{comparable} matched"
    # The posting-lag tolerance, when the payload states it: "2/2 matched" reads
    # as exact-date agreement otherwise, which is a stronger claim than the
    # probe makes.
    window_days = candidate.get("overlap_window_days")
    if type(window_days) is int:
        overlap += f" within ±{window_days}d"
    window_start = candidate.get("overlap_window_start")
    window_end = candidate.get("overlap_window_end")
    if isinstance(window_start, str) and isinstance(window_end, str):
        overlap += f" ({window_start} to {window_end})"
    return f"{rendered} · {overlap}"


def _echo_account_proposals(outcome: ConfirmationRequired, *, err: bool) -> None:
    """Print the source keys + candidate accounts for an account_confirmation.

    Shared by the interactive `import files` prompt (stdout) and the `import
    confirm` error path (stderr) so the binding info a user must reference never
    diverges between the two surfaces.

    The key is printed as context, never as an answer — it is a
    disambiguator when one file proposes several accounts, and it is not
    typeable. ``proposal_ref`` is the answer, on every channel.
    """
    if not outcome.account_proposals:
        return
    typer.echo("\n   Account binding required:", err=err)
    for p in outcome.account_proposals:
        # Lead with the ref: it is what --account-binding takes on both
        # surfaces, and the only half of this line an MCP caller can read.
        typer.echo(
            f"     {p['proposal_ref']}  account: {p['source_account_key']}",
            err=err,
        )
        typer.echo(f"       suggested name: {p['suggested_name']}", err=err)
        for c in p["candidates"]:
            typer.echo(
                f"       candidate: {format_account_candidate(c)}",
                err=err,
            )


def _choose_account_bindings(
    outcome: ConfirmationRequired,
    bindings: dict[str, str] | None,
    *,
    policy: Any,
) -> dict[str, str] | None:
    """Ask which account each proposal belongs to; ``None`` when cancelled."""
    selected = dict(bindings or {})
    added = False
    for proposal in outcome.account_proposals:
        choices = tuple(
            Choice(
                str(candidate["account_id"]),
                f"{candidate['account_name']} · {candidate['account_id']}",
            )
            for candidate in proposal["candidates"]
        ) + (
            Choice("new", "Create a separate account"),
            Choice("cancel", "Cancel"),
        )
        answer = choose_required(
            None,
            choices=choices,
            flag="--account-binding",
            policy=policy,
        )
        if answer == "cancel":
            return None
        selected[proposal["proposal_ref"]] = answer
        added = True
    return selected if added else None


def _metadata_key(
    proposal: AccountProposalDict, metadata: dict[str, dict[str, str]]
) -> str:
    """The key the caller's metadata already uses for this account, else its ref."""
    source_key = proposal["source_account_key"]
    return source_key if source_key in metadata else proposal["proposal_ref"]


def _ask_new_account_names(
    outcome: ConfirmationRequired,
    bindings: dict[str, str],
    metadata: dict[str, dict[str, str]] | None,
) -> dict[str, dict[str, str]] | None:
    """Ask for the name of each account being created, offering the suggestion.

    Returns the metadata with the answers added. A name the caller already gave
    is not asked for again.
    """
    from moneybin.database import get_database
    from moneybin.services.account_service import AccountService

    named = {key: dict(fields) for key, fields in (metadata or {}).items()}
    for proposal in outcome.account_proposals:
        if bindings.get(proposal["proposal_ref"]) != "new":
            continue
        fields = named.setdefault(_metadata_key(proposal, named), {})
        siblings = [
            other["account_name"]
            for other in named.values()
            if other is not fields and "account_name" in other
        ]
        while "account_name" not in fields:
            answer = typer.prompt(
                "Name for the new account", default=proposal["suggested_name"]
            )
            try:
                with get_database(read_only=True) as db:
                    fields["account_name"] = AccountService(db).check_new_account_name(
                        answer, siblings=siblings
                    )
            except UserError as exc:
                typer.echo(format_cli_attention(exc.message), err=True)
    return named or None


def _tabular_recovery_args(
    *,
    mapping: dict[str, str] | None,
    account_bindings: dict[str, str] | None,
    account_metadata: dict[str, dict[str, str]] | None,
    omitted_fields: frozenset[str] = frozenset(),
) -> list[str]:
    """Serialize repeatable tabular mapping and account options."""
    args: list[str] = []
    for field in sorted(omitted_fields):
        args.extend(("--omit-field", field))
    for field, source in (mapping or {}).items():
        args.extend(("--mapping", f"{field}={source}"))
    for source_key, account_id in (account_bindings or {}).items():
        args.extend(("--account-binding", f"{source_key}={account_id}"))
    for source_key, metadata in (account_metadata or {}).items():
        for field, value in metadata.items():
            args.extend(("--account-meta", f"{source_key}:{field}={value}"))
    return args


def _import_files_account_args(
    *,
    institution: str | None,
    account: str | None,
    new_account: str | None,
    account_bindings: dict[str, str] | None,
    account_metadata: dict[str, dict[str, str]] | None,
) -> str:
    """Serialize the account-identity options onto an ``import files`` recovery.

    The `import confirm` twin of this lives in ``_import_confirm_command``; this
    one exists because the sign recoveries re-run ``import files`` instead. Both
    gates can fire on one file, and the sign gate goes first on PDF — so a sign
    recovery is routinely the command a caller re-runs while still holding an
    account pin they must not lose.

    Returns a leading-space-prefixed fragment (or ``""``) so callers can splice
    it into a sentence without emitting a double space when nothing is set.
    """
    import shlex

    parts: list[str] = []
    if institution is not None:
        parts.extend(("--institution", institution))
    if account is not None:
        parts.extend(("--account", account))
    if new_account is not None:
        parts.extend(("--new-account", new_account))
    # mapping=None: a mapping override is tabular-only, and this fragment serves
    # the channels that have none. The binding/metadata serialization is shared.
    # Ref-keyed answers only. The account-gate recoveries re-key to @N off the
    # gate's own proposals, but the sign gate fires BEFORE the account gate on
    # PDF, so there are no proposals here to re-key from — and passing the
    # caller's key through would put a raw source_account_key (an OFX <ACCTID>,
    # or an opaque PDF document digest) into `actions[]`, which sits outside the
    # redaction walk. Dropping it is the honest half: a ref answers the same
    # account and discloses nothing, a raw key cannot be printed, and
    # `_sign_recovery_note` tells the caller what to re-supply rather than
    # letting the pin vanish.
    from moneybin.services.import_service import (
        is_proposal_ref,
    )

    ref_bindings = {
        k: v for k, v in (account_bindings or {}).items() if is_proposal_ref(k)
    }
    ref_metadata = {
        k: v for k, v in (account_metadata or {}).items() if is_proposal_ref(k)
    }
    parts.extend(
        _tabular_recovery_args(
            mapping=None,
            account_bindings=ref_bindings,
            account_metadata=ref_metadata,
        )
    )
    return f" {shlex.join(parts)}" if parts else ""


def _sign_recovery_note(
    account_bindings: dict[str, str] | None,
    account_metadata: dict[str, dict[str, str]] | None,
) -> str:
    """Tell the caller about any answer the recovery command could not carry.

    Silence here would be the failure this gate exists to prevent: the caller
    pastes a command that looks complete, the raw-keyed pin is gone, and the
    import binds whatever matching infers.
    """
    from moneybin.services.import_service import (
        is_proposal_ref,
    )

    dropped = sum(1 for k in (account_bindings or {}) if not is_proposal_ref(k)) + sum(
        1 for k in (account_metadata or {}) if not is_proposal_ref(k)
    )
    if not dropped:
        return ""
    return (
        f" (re-supply your {dropped} source-key-keyed account answer(s) — they "
        "are omitted here because this surface masks source keys; @N refs carry "
        "through)"
    )


def _import_confirm_command(
    file_path_str: str,
    *,
    accept: bool,
    confirm_sign: bool,
    sign: SignConventionType | None,
    mapping: dict[str, str] | None,
    save_format: bool,
    institution: str | None,
    account: str | None,
    new_account: str | None,
    account_bindings: dict[str, str] | None,
    account_metadata: dict[str, dict[str, str]] | None,
    bridge_response: Path | None = None,
    read_options: TabularReadOptions | None = None,
    omitted_fields: frozenset[str] = frozenset(),
) -> str:
    """Serialize one public `import confirm` request losslessly.

    Every channel's account and sign recoveries route through here, so the
    command MoneyBin prints is always the command it would accept back.

    ``institution`` is here because a file can need it to reach the gate at
    all: ``resolve_institution`` raises earlier in the import, so an OFX whose
    issuer is underivable arrives at an account confirmation only on a re-run
    that already carries the override. Dropping it printed a command that
    failed the check ahead of the one it was answering.

    ``bridge_response`` is the same argument one step further: the bridge raises
    the account gate like every other channel, but its recipe is agent-authored
    and lives only in that file. Dropping it printed a command that re-ran the
    deterministic path instead — and paired ``--accept`` with a flag this
    command refuses alongside it. The bridge takes ``--confirm``, not
    ``--accept``, so the two are mutually exclusive here as well.

    ``read_options`` shapes how the file is read at all — dropping it re-runs
    header/date detection blind on a retry, which for a headerless file whose
    dates fall outside the built-in formats re-eats row 0 as a header again.
    """
    from moneybin.services.import_confirmation import TabularReadOptions

    parts = ["import", "confirm", file_path_str]
    if bridge_response is not None:
        parts.extend(("--bridge-response", str(bridge_response), "--confirm"))
    elif accept:
        parts.append("--accept")
    if confirm_sign:
        parts.append("--confirm-sign")
    if sign is not None:
        parts.extend(("--sign", sign))
    parts.extend((read_options or TabularReadOptions()).cli_args())
    if institution is not None:
        parts.extend(("--institution", institution))
    if account is not None:
        parts.extend(("--account", account))
    if new_account is not None:
        parts.extend(("--new-account", new_account))
    parts.extend(
        _tabular_recovery_args(
            mapping=mapping,
            omitted_fields=omitted_fields,
            account_bindings=account_bindings,
            account_metadata=account_metadata,
        )
    )
    if not save_format:
        parts.append("--no-save-format")
    return generated_cli_command(*parts)


def _account_recovery_command(
    file_path_str: str,
    outcome: ConfirmationRequired,
    *,
    accept: bool = True,
    mapping: dict[str, str] | None = None,
    save_format: bool = True,
    institution: str | None = None,
    account: str | None = None,
    new_account: str | None = None,
    account_metadata: dict[str, dict[str, str]] | None = None,
    confirm_sign: bool = False,
    sign: SignConventionType | None = None,
    bridge_response: Path | None = None,
    read_options: TabularReadOptions | None = None,
    omitted_fields: frozenset[str] = frozenset(),
) -> str:
    """Name the command that answers this account confirmation — one, for every channel.

    ``import confirm`` on all three. It takes a file path, not a staged preview
    id (that is the MCP tool), so nothing about OFX or PDF makes it bounce, and
    ``InboxService`` has always emitted exactly this form for an account gate
    regardless of channel. ``--accept`` ratifies nothing on a channel with no
    column mapping; it satisfies the command's require-an-action guard, which is
    why the inbox's version carries it too.

    OFX and PDF used to be sent to ``import files`` here — a second vocabulary
    for one question, and worse than cosmetic: only ``import confirm`` calls
    ``archive_confirmed_file``, so a pending inbox file answered through
    ``import files`` stayed in ``pending/`` and was offered again on every sync.
    """
    # Every key this command names is a proposal_ref, never a source key: a
    # ref names the same account and discloses nothing, and `actions[]` reaches
    # MCP responses too.
    #
    # The caller's own `account_bindings` is deliberately NOT read here. The
    # replay exists for the two-account file answered one at a time, and an
    # answered account is skipped by the gate — so it is absent from
    # `account_proposals`, and re-keying against those alone would find no
    # entry and fall back to echoing the caller's raw <ACCTID>. The gate hands
    # the same answers over already keyed by ref (`ratified_bindings`), which
    # is the only layer that still knows each account's position. Nothing is
    # lost by ignoring the caller's dict: a key naming no account in the file
    # raises upstream, so every answer they sent is represented there.
    bindings = dict(outcome.ratified_bindings)
    for proposal in outcome.account_proposals:
        bindings.setdefault(str(proposal["proposal_ref"]), "<account|new>")
    if not bindings:
        bindings["<proposal_ref>"] = "<account|new>"
    # The suggested name rides along, ready to edit; it is ignored for an
    # account bound to an existing one. --new-account already names it.
    if new_account is None:
        account_metadata = {k: dict(v) for k, v in (account_metadata or {}).items()}
        for proposal in outcome.account_proposals:
            account_metadata.setdefault(
                _metadata_key(proposal, account_metadata), {}
            ).setdefault("account_name", proposal["suggested_name"])

    return _import_confirm_command(
        file_path_str,
        # A channel with no mapping has nothing to ratify, but the command
        # requires an action; `accept` is False only where a --mapping override
        # supplies one, which is tabular-only. A bridge answer satisfies that
        # guard with --confirm instead, and _import_confirm_command drops
        # --accept when it sees one.
        accept=accept or outcome.channel in ("ofx", "pdf"),
        confirm_sign=confirm_sign,
        sign=sign,
        mapping=mapping,
        omitted_fields=omitted_fields,
        save_format=save_format,
        institution=institution,
        account=account,
        new_account=new_account,
        account_bindings=bindings,
        account_metadata=account_metadata,
        bridge_response=bridge_response,
        read_options=read_options,
    )


def _sign_recovery_commands(
    file_path_str: str,
    *,
    channel: str,
    accept: bool = True,
    mapping: dict[str, str] | None = None,
    save_format: bool = True,
    institution: str | None = None,
    account: str | None = None,
    new_account: str | None = None,
    account_bindings: dict[str, str] | None = None,
    account_metadata: dict[str, dict[str, str]] | None = None,
    proposed_sign: str | None = None,
    prior_sign: str | None = None,
    read_options: TabularReadOptions | None = None,
    omitted_fields: frozenset[str] = frozenset(),
) -> list[str]:
    """The two honest recoveries for a sign-convention confirmation.

    The user decides by re-running with the convention they intend, never by
    blind-accepting a proposed mapping. Shared by the JSON ``actions[]`` and the
    interactive prompt so the CLI never drifts from the terminal command the
    gate's ``error_message`` already names. Mirrors the MCP
    ``_sign_confirm_actions`` recovery.

    ``prior_sign`` decides the framing, because the two cases pose different
    questions. Without one this is a first-contact card inference: the proposal
    is always ``negative_is_income`` and the alternative always
    ``negative_is_expense``, so "is this a credit card?" is both accurate and the
    only question the user can actually answer. With one, a self-healed recipe
    re-derived to the opposite polarity — which can run *either* direction, so
    the card question may be exactly backwards. There the honest framing names
    both conventions and what each does.
    """
    if channel == "tabular":
        approve_command = _import_confirm_command(
            file_path_str,
            accept=accept,
            confirm_sign=True,
            sign=None,
            mapping=mapping,
            omitted_fields=omitted_fields,
            save_format=save_format,
            institution=institution,
            account=account,
            new_account=new_account,
            account_bindings=account_bindings,
            account_metadata=account_metadata,
            read_options=read_options,
        )
        native_command = _import_confirm_command(
            file_path_str,
            accept=accept,
            confirm_sign=False,
            sign="negative_is_expense",
            mapping=mapping,
            omitted_fields=omitted_fields,
            save_format=save_format,
            institution=institution,
            account=account,
            new_account=new_account,
            account_bindings=account_bindings,
            account_metadata=account_metadata,
            read_options=read_options,
        )
        return [
            f"Approve the inferred credit-card inversion: {approve_command}",
            f"Keep amounts exactly as printed: {native_command}",
        ]

    from moneybin.services.import_confirmation import (
        sign_convention_effect,
    )

    # `--force` rides along with them; the other read options do not apply to a PDF.
    forced = ("--force",) if read_options is not None and read_options.force else ()
    command = generated_cli_command("import", "files", file_path_str, *forced)
    # The account-identity options ride along on every one of these, exactly as
    # the tabular branch above threads them through _import_confirm_command. On
    # PDF the sign gate raises BEFORE the account gate, so this is the command a
    # caller who already passed --account gets handed; without the pin, the
    # command MoneyBin prints re-imports under auto-matching and binds something
    # the caller never chose.
    acct = _import_files_account_args(
        institution=institution,
        account=account,
        new_account=new_account,
        account_bindings=account_bindings,
        account_metadata=account_metadata,
    )
    note = _sign_recovery_note(account_bindings, account_metadata)
    if prior_sign is None:
        return [
            f"If it IS a credit card: {command} "
            f"--confirm{acct} (records charges as expenses, payments as "
            f"credits).{note}",
            f"If it is NOT a credit card: {command} "
            f"--sign negative_is_expense{acct} "
            f"(records amounts exactly as printed).{note}",
        ]

    accepted = proposed_sign or "the re-derived convention"
    # No sentence-ending period: the command runs to the end of the line, so a
    # period would glue onto the final argument and a pasted command would carry
    # it (`--confirm.`, or a metadata value ending in `.`). The branch above
    # closes with a parenthetical instead, which is why it can keep its period.
    return [
        f"Accept the change — {sign_convention_effect(accepted)}: "
        f"{command} --confirm{acct}{note}",
        f"Keep the previous convention — {sign_convention_effect(prior_sign)}: "
        f"{command} --sign {prior_sign}{acct}{note}",
    ]


def _can_preview(outcome: ConfirmationRequired) -> bool:
    """Whether ``moneybin import preview`` can actually inspect this file.

    ``import preview`` runs tabular format detection with one special route for
    PDF; it has no OFX path at all, so offering it there names a command that
    fails instead of inspecting anything.

    A predicate rather than the fourth copy of ``outcome.channel != "ofx"``:
    this hint is printed from four places (the ``import files`` envelope, the
    text-mode prompt, and both of ``import confirm``'s recovery paths), the
    first fix reached only one of them, and a reviewer found each survivor in a
    separate round. One definition is what stops that.
    """
    return outcome.channel != "ofx"


def _preview_read_options(
    outcome: ConfirmationRequired,
    caller_options: TabularReadOptions,
) -> TabularReadOptions:
    """The options the ``import preview`` hint should replay.

    Gated on the reason, not on whether ``retry_read_options`` is present.
    Those are not the same test: ``_import_tabular`` builds that field once,
    before any raise, and attaches it at all four sites that *can* produce
    ``header_row_consumed`` — but three of them take their reason from
    ``classify_unconfirmable_plan``, which also returns
    ``header_position_ambiguous``, ``unreadable_date`` and ``unknown_layout``.
    So a truthiness check reaches outcomes this correction does not describe.

    It matters because ``header_position_ambiguous``'s own recovery *keeps*
    ``--format`` — the format is not what caused that refusal — and this hint
    prints directly beneath it. Dropping the flag here would preview a
    different read than the line above it names.
    """
    if outcome.reason == "header_row_consumed" and outcome.retry_read_options:
        return outcome.retry_read_options.for_preview()
    return caller_options.for_preview()


def _sign_direction(
    outcome: ConfirmationRequired,
) -> tuple[str | None, str | None]:
    """The (proposed, prior) conventions for the recovery renderers.

    ``(None, None)`` when the outcome isn't a sign proposal, which keeps the
    default first-contact framing.
    """
    # module-scope import is TYPE_CHECKING-only (cold-start hygiene)
    from moneybin.services.import_confirmation import (
        SignConventionProposal,
    )

    proposed = outcome.proposed
    if not isinstance(proposed, SignConventionProposal):
        return (None, None)
    return (proposed.sign_convention, proposed.prior_sign_convention)


def _render_sign_convention_prompt(
    proposed: SignConventionProposal,
    file_path_str: str,
    *,
    channel: str,
    accept: bool = True,
    mapping: dict[str, str] | None = None,
    save_format: bool = True,
    institution: str | None = None,
    account: str | None = None,
    new_account: str | None = None,
    account_bindings: dict[str, str] | None = None,
    account_metadata: dict[str, dict[str, str]] | None = None,
    read_options: TabularReadOptions | None = None,
    omitted_fields: frozenset[str] = frozenset(),
) -> None:
    """Print the interactive prompt for a sign-convention confirmation.

    "magic stays visible": a whole-ledger sign inversion the user can't see the
    evidence for must never be applied. Show the matched card disclosures and the
    printed-vs-recorded sample rows so the flip is concrete, then name the two
    honest recoveries — never "Validation failed" (this is a proposal, not a
    failure) or the --mapping hint (a dead-end loop for a PDF).
    """
    symbols = get_terminal_policy().symbols
    typer.echo(f"\n{symbols.attention} Sign convention confirmation required")
    typer.echo(f"   File: {file_path_str}")
    if proposed.prior_sign_convention is None:
        typer.echo(
            "   Recording it with this convention inverts every amount's sign — "
            "negative values become income and positive values become expenses."
        )
    else:
        # A repaired recipe can flip EITHER way, so the fixed sentence above
        # describes the wrong direction half the time. Name both conventions.
        typer.echo(
            f"   This layout recorded amounts as "
            f"{proposed.prior_sign_convention!r} before; the re-derived version "
            f"records them as {proposed.sign_convention!r}. Every amount's sign "
            f"flips relative to earlier imports of this format."
        )
    if proposed.evidence:
        typer.echo(f"\n   Inference evidence: {', '.join(proposed.evidence)}")
    if proposed.sample_rows:
        typer.echo("\n   Printed on statement → recorded by MoneyBin:")
        for row in proposed.sample_rows:
            desc = row.get("description", "")
            printed = row.get("as_printed", "")
            recorded = row.get("as_recorded", "")
            label = f"{desc}: " if desc else ""
            typer.echo(f"     {label}{printed} → {recorded}")
    if proposed.positive_row_count is not None:
        typer.echo(
            f"\n   Rows on statement: {proposed.positive_row_count:,} positive, "
            f"{proposed.negative_row_count:,} negative"
        )
    typer.echo("\n   To proceed:")
    for line in _sign_recovery_commands(
        file_path_str,
        channel=channel,
        accept=accept,
        mapping=mapping,
        omitted_fields=omitted_fields,
        save_format=save_format,
        institution=institution,
        account=account,
        new_account=new_account,
        account_bindings=account_bindings,
        account_metadata=account_metadata,
        proposed_sign=proposed.sign_convention,
        prior_sign=proposed.prior_sign_convention,
        read_options=read_options,
    ):
        typer.echo(f"     {line}")
    typer.echo()


def _review_import_mapping(
    outcome: ConfirmationRequired,
    initial_mapping: dict[str, str] | None = None,
    omitted_fields: set[str] | None = None,
) -> dict[str, str] | None:
    """Review tabular corrections in memory before the authoritative import call."""
    from moneybin.extractors.tabular.field_aliases import FIELD_ALIASES
    from moneybin.services.import_confirmation import (
        MappingValidationError,
        ProposedMapping,
        tabular_required_fields,
        validate_partial_mapping,
    )

    if not isinstance(outcome.proposed, ProposedMapping):
        return None
    proposed = dict(outcome.proposed.field_mapping)
    samples_by_source = {
        column: outcome.samples.get(field, []) for field, column in proposed.items()
    }
    columns = tuple(
        dict.fromkeys([*proposed.values(), *outcome.proposed.unmapped_columns])
    )
    policy = get_terminal_policy()
    cancel = Choice("cancel", "Cancel")
    actions = [Choice("edit", "Edit fields"), cancel]
    if outcome.confidence.tier != "low" and not initial_mapping:
        actions.insert(0, Choice("accept", "Accept proposed mapping"))
    typer.echo("Choices: " + " / ".join(choice.label for choice in actions))
    action = choose_required(
        None, choices=actions, flag="mapping review", policy=policy
    )
    if action == "cancel":
        return None
    if action == "accept" and outcome.confidence.tier != "low" and not initial_mapping:
        return dict(proposed)
    corrections = dict(initial_mapping or {})
    omitted: set[str] = set(omitted_fields or ())
    while True:
        protected = set(
            tabular_required_fields(
                proposed_keys=set(proposed), override_keys=set(corrections)
            )
        ) | {"amount", "debit_amount", "credit_amount"}
        removable_destinations = [
            field
            for field in dict.fromkeys([*proposed, *corrections])
            if field not in protected
        ]
        removal_choices = [
            Choice(
                f"remove:{field}",
                f"Remove {'invalid ' if field not in FIELD_ALIASES else ''}mapping: {field}",
            )
            for field in removable_destinations
        ]
        destinations = list(
            dict.fromkeys([
                *outcome.confidence.missing_required,
                *outcome.confidence.flagged,
                *FIELD_ALIASES,
            ])
        )
        typer.echo(
            "Fields: "
            + ", ".join(destinations)
            + " / "
            + " / ".join([*(choice.label for choice in removal_choices), "Cancel"])
        )
        dest = choose_required(
            None,
            choices=[
                *(
                    Choice(field, field)
                    for field in destinations
                    if field in FIELD_ALIASES
                ),
                *removal_choices,
                cancel,
            ],
            flag="destination field",
            policy=policy,
        )
        if dest == "cancel":
            return None
        if dest.startswith("remove:"):
            removed_field = dest.removeprefix("remove:")
            proposed.pop(removed_field, None)
            corrections.pop(removed_field, None)
            if removed_field in FIELD_ALIASES:
                omitted.add(removed_field)
        else:
            typer.echo(
                "Columns: "
                + " / ".join(f"Column: {column}" for column in columns)
                + " / Cancel"
            )
            source = choose_required(
                None,
                choices=[
                    *(
                        Choice(f"column:{column}", f"Column: {column}")
                        for column in columns
                    ),
                    cancel,
                ],
                flag="source column",
                policy=policy,
            )
            if source == "cancel":
                return None
            source = source.removeprefix("column:")
            replaced_fields = {dest}
            if dest == "amount":
                replaced_fields.update(("debit_amount", "credit_amount"))
            elif dest in ("debit_amount", "credit_amount"):
                replaced_fields.add("amount")
            owners = [
                field
                for field, column in {**proposed, **corrections}.items()
                if field not in replaced_fields and column == source
            ]
            if owners:
                move = Choice(
                    "reassign", f"Move {source!r} from {', '.join(owners)} to {dest}"
                )
                typer.echo(f"Choices: {move.label} / Cancel")
                action = choose_required(
                    None,
                    choices=[move, cancel],
                    flag="source reassignment",
                    policy=policy,
                )
                if action == "cancel":
                    return None
                for owner in owners:
                    proposed.pop(owner, None)
                    corrections.pop(owner, None)
                    if owner in FIELD_ALIASES and owner not in protected:
                        omitted.add(owner)
            if dest == "amount":
                corrections.pop("debit_amount", None)
                corrections.pop("credit_amount", None)
            elif dest in ("debit_amount", "credit_amount"):
                corrections.pop("amount", None)
            corrections[dest] = source
            omitted.discard(dest)
        try:
            merged = validate_partial_mapping(
                proposed=proposed,
                override=corrections,
                available_columns=columns,
                required_fields=tabular_required_fields(
                    proposed_keys=set(proposed),
                    override_keys=set(corrections),
                ),
                valid_destinations=tuple(FIELD_ALIASES),
            )
        except MappingValidationError as exc:
            typer.echo(f"Mapping needs correction: {exc}")
            continue
        typer.echo("\nCorrected column mapping:")
        for field, column in merged.items():
            samples = samples_by_source.get(column, [])[:3]
            suffix = f"  (e.g. {', '.join(samples)})" if samples else ""
            typer.echo(f"  {field} ← {column}{suffix}")
        typer.echo("Choices: Confirm corrected mapping / Edit another field / Cancel")
        action = choose_required(
            None,
            choices=[
                Choice("confirm", "Confirm corrected mapping"),
                Choice("edit", "Edit another field"),
                cancel,
            ],
            flag="mapping confirmation",
            policy=policy,
        )
        if action == "confirm":
            if omitted_fields is not None:
                omitted_fields.clear()
                omitted_fields.update(omitted)
            return merged
        if action == "cancel":
            return None


def _render_confirmation_prompt(
    outcome: ConfirmationRequired,
    file_path_str: str,
    *,
    accept: bool = True,
    mapping: dict[str, str] | None = None,
    save_format: bool = True,
    institution: str | None = None,
    account: str | None = None,
    new_account: str | None = None,
    account_bindings: dict[str, str] | None = None,
    account_metadata: dict[str, dict[str, str]] | None = None,
    confirm_sign: bool = False,
    sign: SignConventionType | None = None,
    read_options: TabularReadOptions | None = None,
    omitted_fields: frozenset[str] = frozenset(),
) -> None:
    """Print the proposal and explicit-flag recovery for a confirmation gate."""
    import shlex

    from moneybin.services.import_confirmation import (
        ProposedMapping,
        SignConventionProposal,
        TabularReadOptions,
        header_row_consumed_recovery,
        tabular_omission_fragment,
        unreadable_date_recovery,
    )

    # defer import to keep CLI cold-start light
    from moneybin.services.import_service import (
        outcome_fields,
        outcome_phrase,
        stop_outcome,
    )

    fields = outcome_fields(stop_outcome(outcome))
    typer.echo(f"Outcome: {outcome_phrase(**fields)}")

    # A card sign-convention proposal is not an unknown-layout / validation
    # encounter — it has its own honest rendering (evidence + printed-vs-recorded
    # rows + --confirm/--sign recovery), so short-circuit before the tabular
    # mapping/validation prose below.
    if outcome.reason == "sign_convention" and isinstance(
        outcome.proposed, SignConventionProposal
    ):
        _render_sign_convention_prompt(
            outcome.proposed,
            file_path_str,
            channel=outcome.channel,
            accept=accept,
            mapping=mapping,
            omitted_fields=omitted_fields,
            save_format=save_format,
            institution=institution,
            account=account,
            new_account=new_account,
            account_bindings=account_bindings,
            account_metadata=account_metadata,
            read_options=read_options,
        )
        return

    quoted_path = shlex.quote(file_path_str)
    opts = read_options or TabularReadOptions()
    # Leading-space fragment, like `_import_files_account_args`: splices into
    # a sentence with no double space when nothing is set.
    read_args_str = opts.cli_fragment() + tabular_omission_fragment(omitted_fields)
    tier = outcome.confidence.tier
    symbols = get_terminal_policy().symbols

    typer.echo()
    # The tier rates the detected mapping. It never makes this a success: the
    # file has not been imported.
    emit_human_result(
        build_summary(
            [("File", file_path_str), ("Reason", outcome.reason)],
            title=f"{symbols.attention} Confirmation required ({tier} confidence)",
            min_label_width=_RECEIPT_LABEL_WIDTH,
        ),
        policy=get_terminal_policy(),
        finite_read=False,
        receipt=True,
    )
    # No-op for every reason but header_position_ambiguous, whose evidence
    # this is: a caller ratifying with --confirm must see the disputed row.
    # Only a ProposedMapping proposal names a field_mapping to resolve
    # column identity against; every other proposal shape omits every cell.
    echo_disputed_rows(
        outcome.header_position_ambiguous_rows,
        outcome.header_position_ambiguous_header_cells,
        outcome.proposed.field_mapping
        if isinstance(outcome.proposed, ProposedMapping)
        else {},
    )
    if outcome.error_message:
        typer.echo(f"   {symbols.failure} Validation failed: {outcome.error_message}")

    if isinstance(outcome.proposed, ProposedMapping):
        typer.echo("\n   Proposed column mapping:")
        for dest, src in outcome.proposed.field_mapping.items():
            samples = outcome.samples.get(dest, [])[:3]
            sample_str = (
                f"  (e.g. {', '.join(str(s) for s in samples)})" if samples else ""
            )
            typer.echo(f"     {dest} ← {src}{sample_str}")

        if outcome.confidence.flagged:
            typer.echo(
                f"\n   {symbols.attention} Flagged fields: {', '.join(outcome.confidence.flagged)}"
            )
        if outcome.confidence.missing_required:
            typer.echo(
                f"   {symbols.failure} Missing required fields: "
                f"{', '.join(outcome.confidence.missing_required)}"
            )
        if outcome.proposed.unmapped_columns:
            typer.echo(
                f"   Unmapped source columns: "
                f"{', '.join(outcome.proposed.unmapped_columns)}"
            )

    # account_confirmation: the layout is settled; show the source keys +
    # candidate accounts the user must reference in --account-binding (without
    # this, an interactive user has no visible path to complete the binding).
    if outcome.reason == "account_confirmation":
        _echo_account_proposals(outcome, err=False)

    typer.echo("\n   To proceed:")
    # Suggested commands shlex-quoted so paths with spaces survive copy-paste.
    if outcome.reason == "account_confirmation":
        # Replay prior confirmation inputs because retries persist no partial state.
        typer.echo(
            "     "
            + _account_recovery_command(
                file_path_str,
                outcome,
                accept=accept,
                mapping=mapping,
                omitted_fields=omitted_fields,
                save_format=save_format,
                institution=institution,
                account=account,
                new_account=new_account,
                account_metadata=account_metadata,
                confirm_sign=confirm_sign,
                sign=sign,
                read_options=read_options,
            )
        )
    elif outcome.reason == "header_row_consumed":
        # The generic --confirm / --mapping / import confirm --accept commands
        # below all replay read_args_str, which still carries --format — the
        # exact input that made the reader eat a real row as the header. Printing
        # any of them here would hand the user a command that re-raises this
        # same refusal, so this reason gets its own recovery text instead.
        typer.echo(
            "     "
            + header_row_consumed_recovery(
                file_path_str,
                format_name=opts.format_name,
                read_options=outcome.retry_read_options or read_options,
                omitted_fields=omitted_fields,
            )
        )
    elif outcome.reason == "unreadable_date":
        # Same shape as header_row_consumed just above: the generic --confirm
        # / import confirm --accept commands below would ratify the same
        # unreadable mapping and re-raise this exact refusal, and the generic
        # --mapping hint names the wrong destination field (description, not
        # transaction_date). unreadable_date_recovery names both recoveries
        # that actually work — remap transaction_date, or supply
        # --date-format — the same text the JSON envelope path already prints
        # for this reason, so the two surfaces agree.
        typer.echo(
            "     "
            + unreadable_date_recovery(
                file_path_str, read_options=read_options, omitted_fields=omitted_fields
            )
        )
    else:
        # Accept hint is gated on tier — resolve_or_confirm refuses Accept at
        # the low-tier gate, so suggesting --confirm there would loop.
        if tier != "low":
            typer.echo(
                f"     moneybin import files {quoted_path} --confirm{read_args_str}"
            )
        typer.echo(
            f"     moneybin import files {quoted_path} --mapping "
            f"description=<column>{read_args_str}"
        )
        if tier != "low":
            typer.echo(
                f"     moneybin import confirm {quoted_path} --accept"
                f"{read_args_str}   (dedicated confirm subcommand)"
            )
    if _can_preview(outcome):
        preview_args_str = _preview_read_options(
            outcome, opts
        ).cli_fragment() + tabular_omission_fragment(omitted_fields)
        typer.echo(
            f"     moneybin import preview {quoted_path}{preview_args_str}   "
            "(inspect proposal in detail)"
        )
    typer.echo()


@app.command("confirm")
def import_confirm_command(
    file_path: Path = typer.Argument(..., help="Path to the file to confirm."),
    accept: bool = typer.Option(
        False,
        "--accept",
        help="Accept the detected mapping as-is.",
    ),
    mapping: list[str] = typer.Option(
        None,
        "--mapping",
        help="Partial-merge override (repeatable): --mapping field=column.",
    ),
    format_name: str | None = typer.Option(
        None,
        "--format",
        "-f",
        help="Use a specific named format (bypass auto-detection).",
    ),
    bridge_response: Path | None = typer.Option(
        None,
        "--bridge-response",
        help="JSON file containing a PDF bridge {recipe, rows} response.",
    ),
    confirm: bool = typer.Option(
        False,
        "--confirm",
        help="Confirm a PDF bridge recipe's ledger-wide sign inversion.",
    ),
    confirm_sign: bool = typer.Option(
        False,
        "--confirm-sign",
        help=(
            "Explicitly approve an inferred tabular sign inversion (pair with "
            "--accept). For a PDF statement use `import files <path> --confirm`; "
            "the MCP equivalent is import_confirm(preview_id=...) on a sign "
            "preview, which asks the human rather than asserting their approval."
        ),
    ),
    sign: SignConventionType | None = typer.Option(
        None,
        "--sign",
        help=(
            "Explicit tabular sign-convention override. Use "
            "negative_is_expense to keep amounts as printed."
        ),
    ),
    date_format: str | None = typer.Option(
        None,
        "--date-format",
        help="Date format override (strptime format string, e.g. %Y-%m-%d).",
    ),
    number_format: NumberFormatType | None = typer.Option(
        None,
        "--number-format",
        help="Number format override.",
    ),
    sheet: str | None = typer.Option(
        None,
        "--sheet",
        help="Excel sheet name (default: auto-select largest).",
    ),
    delimiter: str | None = typer.Option(
        None,
        "--delimiter",
        help="Explicit delimiter for text formats.",
    ),
    encoding: str | None = typer.Option(
        None,
        "--encoding",
        help="Explicit file encoding (e.g. utf-8, latin-1).",
    ),
    no_row_limit: bool = typer.Option(
        False,
        "--no-row-limit",
        help="Override row count limit (carry over from the 'import files' call).",
    ),
    no_size_limit: bool = typer.Option(
        False,
        "--no-size-limit",
        help="Override file size limit (carry over from the 'import files' call).",
    ),
    institution: str | None = typer.Option(
        None,
        "--institution",
        "-i",
        help=(
            "Institution override, carried over from the 'import files' call "
            "that raised this confirmation. Same meaning as on 'import files': "
            "consulted for OFX/QFX/QBO only when the file's <FI><ORG>, FID "
            "lookup, and filename heuristic all yield nothing. Ignored for "
            "tabular and PDF files, which resolve their institution from the "
            "matched format and filename."
        ),
    ),
    account: str | None = typer.Option(
        None,
        "--account",
        help=(
            "Existing account to file the transactions under: name, handle or "
            "id. Not honored for OFX/QFX/QBO, which name their own accounts and can carry "
            "several — use --account-binding there; supplying it is refused "
            "rather than ignored."
        ),
    ),
    new_account: str | None = typer.Option(
        None,
        "--new-account",
        help="Name for a new account to file the transactions under.",
    ),
    account_binding: list[str] = typer.Option(
        None,
        "--account-binding",
        help=(
            "Ratify an account_confirmation (repeatable): "
            "--account-binding REF=ACCOUNT to adopt an existing account, or "
            "REF=new to mint a distinct new account. REF is the proposal_ref "
            "the gate printed (@0 is the file's first source account) or that "
            "proposal's source_account_key; both name the same account and "
            "supplying two different answers for one is an error. On retry, "
            "re-supply ALL bindings — no partial state persists between calls."
        ),
    ),
    account_meta: list[str] = typer.Option(
        None,
        "--account-meta",
        help=(
            "Metadata for a 'new' account (repeatable): "
            "--account-meta REF:field=value, where REF is the @0/@1 ref the "
            "confirmation showed (or the source key), and field is one of "
            "account_name, account_subtype, last_four, currency_code."
        ),
    ),
    save_format: bool = typer.Option(
        True,
        "--save-format/--no-save-format",
        help="Auto-save the confirmed mapping as a named format for future imports.",
    ),
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,
    omit_field: list[str] = typer.Option(
        None,
        "--omit-field",
        help="Omit an optional destination field, repeatable. Tabular files only.",
    ),
    refresh: bool = typer.Option(
        True,
        "--refresh/--no-refresh",
        help=(
            "Run the post-load refresh pipeline (matching + transforms + "
            "categorization) after the import, as 'import files' does. Pass "
            "--no-refresh to defer; a later 'refresh' will catch up."
        ),
    ),
    force: bool = typer.Option(
        False,
        "--force",
        "-F",
        help="Re-import a file already in the import log (creates a new batch).",
    ),
) -> None:
    """Accept or override the proposed mapping for a file awaiting confirmation.

    Use after 'import files' returns confirmation_required.  Pass --accept to
    ratify the detected mapping as-is, or supply --mapping field=column (repeatable)
    to override specific destination fields.

    Examples:
        moneybin import confirm ~/Downloads/statement.csv --accept
        moneybin import confirm ~/Downloads/statement.csv --mapping description=Memo
        moneybin import confirm ~/Downloads/statement.csv --mapping date=Date --mapping amount=Amount
        moneybin import confirm ~/Downloads/statement.csv --accept --output json
        moneybin import confirm ~/Downloads/statement.csv --accept --new-account "Chase Checking"
        moneybin import confirm ~/Downloads/card.csv --accept --confirm-sign
        moneybin import confirm ~/Downloads/card.csv --accept --sign negative_is_expense
        moneybin import confirm ~/Downloads/card.pdf --bridge-response response.json --confirm
    """
    from moneybin.services.import_service import confirm_outcome_errors

    with (
        handle_cli_errors(cli_actor="import_confirm_command"),
        confirm_outcome_errors(),
    ):
        _complete_import_confirmation(
            cli_actor="import_confirm_command",
            file_path=file_path,
            accept=accept,
            mapping=mapping,
            omitted_fields=frozenset(omit_field or []),
            format_name=format_name,
            bridge_response=bridge_response,
            confirm=confirm,
            confirm_sign=confirm_sign,
            sign=sign,
            date_format=date_format,
            number_format=number_format,
            sheet=sheet,
            delimiter=delimiter,
            encoding=encoding,
            no_row_limit=no_row_limit,
            no_size_limit=no_size_limit,
            institution=institution,
            account=account,
            new_account=new_account,
            account_binding=account_binding,
            account_meta=account_meta,
            save_format=save_format,
            output=output,
            quiet=quiet,
            refresh=refresh,
            force=force,
        )


def _outcome_fact(fields: dict[str, Any]) -> tuple[str, str]:
    """The receipt line naming a confirm's outcome."""
    from moneybin.services.import_service import outcome_phrase

    return ("Outcome", outcome_phrase(**fields))


def _complete_import_confirmation(
    *,
    cli_actor: str,
    file_path: Path,
    accept: bool,
    mapping: list[str],
    format_name: str | None,
    bridge_response: Path | None,
    confirm: bool,
    confirm_sign: bool,
    sign: SignConventionType | None,
    date_format: str | None,
    number_format: NumberFormatType | None,
    sheet: str | None,
    delimiter: str | None,
    encoding: str | None,
    no_row_limit: bool,
    no_size_limit: bool,
    institution: str | None,
    account: str | None,
    new_account: str | None,
    account_binding: list[str],
    account_meta: list[str],
    save_format: bool,
    output: OutputFormat,
    quiet: bool,
    refresh: bool = False,
    force: bool = False,
    reviewed_mapping: dict[str, str] | None = None,
    reviewed_source: bytes | None = None,
    omitted_fields: frozenset[str] = frozenset(),
) -> None:
    """Complete one reviewed import through the existing account and inbox lifecycle."""
    from moneybin.cli.output import render_or_json
    from moneybin.database import get_database
    from moneybin.protocol.envelope import build_envelope
    from moneybin.services.import_confirmation import tabular_omission_fragment
    from moneybin.services.import_service import (
        ImportService,
        outcome_fields,
        require_rows_imported,
        stop_outcome,
    )

    if bridge_response is not None:
        if (
            accept
            or mapping
            or omitted_fields
            or confirm_sign
            or sign
            or format_name
            or date_format
            or number_format
            or sheet
            or delimiter
            or encoding
            # The two limit overrides join the refusal on the same ground as
            # the six above: apply_pdf_bridge_response takes neither, so the
            # replay never reaches detect_format or read_file and the flags
            # would be discarded in silence. Refusing them cannot strand a
            # caller the way refusing --account-binding once did — there is no
            # gate on this path they could answer.
            or no_row_limit
            or no_size_limit
        ):
            raise typer.BadParameter(
                "--bridge-response cannot be combined with --accept, --mapping, --omit-field, "
                "--confirm-sign, --sign, --format, --date-format, "
                "--number-format, --sheet, --delimiter, --encoding, "
                "--no-row-limit, or --no-size-limit.",
                param_hint="'--bridge-response'",
            )
        # --account-binding is deliberately absent from this refusal: the bridge
        # raises the same account gate every other channel does, and this is the
        # command a human answers it with. Refusing it made that gate
        # unanswerable — the same re-run raised the same question.
        # --institution joins the refusal rather than the forward list:
        # apply_pdf_bridge_response has no institution parameter (the recipe
        # carries the format), so accepting it would silently discard it.
        if new_account or institution:
            raise typer.BadParameter(
                "--bridge-response supports --account, --account-binding and "
                "--account-meta; PDF rows do not use --new-account or "
                "--institution.",
                param_hint="'--bridge-response'",
            )
        if not confirm:
            raise typer.BadParameter(
                "--bridge-response requires --confirm because its recipe may invert "
                "every amount in the statement.",
                param_hint="'--confirm'",
            )
    elif confirm:
        raise typer.BadParameter(
            "--confirm is only valid with --bridge-response; use --accept for a "
            "tabular mapping.",
            param_hint="'--confirm'",
        )
    elif confirm_sign and sign is not None:
        raise typer.BadParameter(
            "--confirm-sign and --sign are alternate sign decisions; choose one.",
            param_hint="'--confirm-sign' or '--sign'",
        )
    elif not accept and not mapping:
        raise typer.BadParameter(
            "Pass --accept to ratify the proposed mapping, or at least one "
            "--mapping field=column to override specific fields.",
            param_hint="'--accept' or '--mapping'",
        )

    # Third site with this shape, wrapped for the same reason as the `import
    # files` and `import preview` preflights: `Path.exists()` raises under a
    # macOS TCC denial instead of returning False, so an unwrapped check
    # tracebacks rather than classifying.
    if not file_path.exists():
        raise _file_not_found(file_path)

    bridge_response_data: dict[str, Any] | None = None
    if bridge_response is not None:
        try:
            parsed_response = json.loads(bridge_response.read_text(encoding="utf-8"))
        except OSError as e:
            raise typer.BadParameter(
                f"Could not read bridge response: {e}",
                param_hint="'--bridge-response'",
            ) from e
        except json.JSONDecodeError as e:
            raise typer.BadParameter(
                f"Bridge response must be valid JSON: {e.msg}",
                param_hint="'--bridge-response'",
            ) from e
        if not isinstance(parsed_response, dict):
            raise typer.BadParameter(
                "Bridge response JSON must be an object with recipe and rows keys.",
                param_hint="'--bridge-response'",
            )
        bridge_response_data = parsed_response

    parsed_mapping = (
        dict(reviewed_mapping)
        if reviewed_mapping is not None
        else _parse_overrides(list(mapping))
        if mapping
        else None
    )
    parsed_bindings = (
        _parse_account_bindings(list(account_binding)) if account_binding else None
    )
    parsed_metadata = (
        _parse_account_metadata(list(account_meta)) if account_meta else None
    )

    # `import confirm` has no review-only mode of its own (bare invocation
    # with neither --accept nor --mapping is a usage error above), so
    # --accept is the only moment a sidecar-originated ratification is ever
    # about to happen. Render the sidecar's persisted disputed-row evidence
    # here rather than requiring a separate `import preview` first — an old
    # sidecar with no such key (or no sidecar at all) renders nothing, same
    # as today.
    if accept:
        sidecar_path = file_path.with_name(file_path.name + ".pending.yml")
        if sidecar_path.exists():
            import yaml

            sidecar_data: object = None
            try:
                sidecar_data = yaml.safe_load(sidecar_path.read_text(encoding="utf-8"))
            except (OSError, yaml.YAMLError):
                pass
            disputed_raw: object = None
            if isinstance(sidecar_data, dict):
                disputed_raw = cast(dict[str, Any], sidecar_data).get(
                    "header_position_ambiguous_rows"
                )
            disputed_rows: list[dict[str, str]] = []
            if isinstance(disputed_raw, list):
                for candidate_row in cast(list[Any], disputed_raw):
                    if isinstance(candidate_row, dict):
                        typed_row = cast(dict[str, Any], candidate_row)
                        disputed_rows.append({
                            str(k): str(v) for k, v in typed_row.items()
                        })
            echo_disputed_row_fields(disputed_rows)

    import shlex

    from moneybin.services.import_confirmation import (
        ImportConfirmationRequiredError,
        ProposedMapping,
        TabularReadOptions,
        header_position_ambiguous_recovery,
        header_row_consumed_recovery,
        unreadable_date_recovery,
    )

    read_options = TabularReadOptions(
        format_name=format_name,
        date_format=date_format,
        number_format=number_format,
        sheet=sheet,
        delimiter=delimiter,
        encoding=encoding,
        no_row_limit=no_row_limit,
        no_size_limit=no_size_limit,
        force=force,
    )
    quoted_path = shlex.quote(str(file_path))

    prepared_plan = None
    prepared_source = None

    def run_confirmation(
        bindings: dict[str, str] | None,
        metadata: dict[str, dict[str, str]] | None,
    ) -> tuple[ImportResult | None, BridgeApplyResult | None]:
        from moneybin.services.import_service import (
            ImportAttempt,
            ImportRefreshError,
            confirm_outcome_errors,
            per_file_failure,
        )

        with (
            get_database(read_only=False) as db,
            confirm_outcome_errors(ImportAttempt(db, file_path)),
        ):
            if (
                prepared_source is not None
                and file_path.read_bytes() != prepared_source
            ):
                raise UserError(
                    "The file changed after review. Preview and confirm it again.",
                    code=error_codes.IMPORT_PREVIEW_CHANGED,
                )
            service = ImportService(db)
            if bridge_response_data is not None:
                bridge_result = service.apply_pdf_bridge_response(
                    file_path,
                    bridge_response_data,
                    save_format=save_format,
                    account=account,
                    account_bindings=bindings,
                    account_metadata=metadata,
                    confirm=True,
                    force=force,
                )
                loaded = bridge_result.import_result
                if refresh and loaded is not None and loaded.needs_refresh:
                    try:
                        service.refresh_import(loaded)
                    except ImportRefreshError:
                        pass  # refresh_import recorded the outcome on `loaded`
                    except (
                        Exception
                    ) as exc:  # the import committed; report, don't lose it
                        logger.warning(
                            f"Refresh failed after import: {type(exc).__name__}"
                        )
                        loaded.transforms_error = per_file_failure(exc)[0]
                return None, bridge_result
            else:
                confirm_kwargs: dict[str, Any] = {
                    "file_path": file_path,
                    "confirm": accept,
                    "overrides": parsed_mapping,
                    "institution": institution,
                    "account": account,
                    "new_account": new_account,
                    "account_bindings": bindings,
                    "account_metadata": metadata,
                    "save_format": save_format,
                    "sign": sign,
                    "actor_kind": "human",
                    "refresh": refresh,
                    "force": force,
                    "format_name": format_name,
                    "date_format": date_format,
                    "number_format": number_format,
                    "sheet": sheet,
                    "delimiter": delimiter,
                    "encoding": encoding,
                    "no_row_limit": no_row_limit,
                    "no_size_limit": no_size_limit,
                }
                if confirm_sign:
                    confirm_kwargs["human_sign_confirmation"] = True
                if prepared_plan is not None:
                    confirm_kwargs["source_bytes"] = prepared_source
                    confirm_kwargs["reviewed_plan"] = prepared_plan
                    confirm_kwargs["overrides"] = None
                elif omitted_fields:
                    confirm_kwargs["_omitted_fields"] = omitted_fields
                try:
                    return service.import_file(**confirm_kwargs), None
                except ImportRefreshError as exc:
                    if exc.result is None:
                        raise
                    return exc.result, None

    try:
        if reviewed_mapping is not None and get_terminal_policy().interactive:
            from moneybin.services.import_service import PreparedTabularImport

            prepared_source = (
                reviewed_source
                if reviewed_source is not None
                else file_path.read_bytes()
            )
            if file_path.read_bytes() != prepared_source:
                raise UserError(
                    "The file changed after review. Preview and confirm it again.",
                    code=error_codes.IMPORT_PREVIEW_CHANGED,
                )
            preparation_options: dict[str, Any] = {
                "overrides": parsed_mapping,
                "format_name": format_name,
                "account": account,
                "new_account": new_account,
                "account_bindings": parsed_bindings,
                "account_metadata": parsed_metadata,
                "sign": sign,
                "human_sign_confirmation": confirm_sign,
                "confirm": accept,
                "date_format_override": date_format,
                "number_format_override": number_format,
                "sheet": sheet,
                "delimiter": delimiter,
                "encoding": encoding,
                "no_row_limit": no_row_limit,
                "no_size_limit": no_size_limit,
            }
            remaining_omissions: frozenset[str] = omitted_fields
            while True:
                # Close the read connection before every human question.
                with get_database(read_only=True) as preview_db:
                    prepared: PreparedTabularImport = ImportService(
                        preview_db
                    ).prepare_tabular_import(
                        file_path,
                        source_bytes=prepared_source,
                        omitted_fields=remaining_omissions,
                        **preparation_options,
                    )
                prepared_plan = prepared.plan
                remaining_omissions = frozenset()
                preparation_options["reviewed_plan"] = prepared_plan
                preparation_options["overrides"] = None
                pending = prepared.confirmation
                if pending is None:
                    break
                if pending.reason == "sign_convention":
                    _render_confirmation_prompt(
                        pending,
                        str(file_path),
                        mapping=parsed_mapping,
                        omitted_fields=omitted_fields,
                        save_format=save_format,
                        account=account,
                        new_account=new_account,
                        account_bindings=parsed_bindings,
                        read_options=read_options,
                    )
                    selected_sign = choose_required(
                        None,
                        choices=(
                            Choice(
                                "negative_is_income",
                                "Invert the printed signs (credit-card convention)",
                            ),
                            Choice("negative_is_expense", "Keep the printed signs"),
                            Choice("cancel", "Cancel"),
                        ),
                        flag="sign convention",
                        policy=get_terminal_policy(),
                    )
                    if selected_sign == "cancel":
                        raise typer.Exit(1)
                    sign = cast(SignConventionType, selected_sign)
                    preparation_options["sign"] = sign
                elif pending.reason == "account_confirmation":
                    _render_confirmation_prompt(
                        pending,
                        str(file_path),
                        mapping=parsed_mapping,
                        omitted_fields=omitted_fields,
                        save_format=save_format,
                        account=account,
                        new_account=new_account,
                        account_bindings=parsed_bindings,
                        read_options=read_options,
                    )
                    selected_bindings = _choose_account_bindings(
                        pending,
                        parsed_bindings,
                        policy=get_terminal_policy(),
                    )
                    if selected_bindings is None:
                        raise typer.Exit(1)
                    parsed_bindings = selected_bindings
                    preparation_options["account_bindings"] = parsed_bindings
                    if new_account is None:
                        parsed_metadata = _ask_new_account_names(
                            pending, parsed_bindings, parsed_metadata
                        )
                        preparation_options["account_metadata"] = parsed_metadata
                else:
                    raise ImportConfirmationRequiredError(pending)

            review_facts = [
                (f"Mapping: {destination}", source)
                for destination, source in prepared_plan.field_mapping.items()
            ]
            if omitted_fields:
                review_facts.append((
                    "Omitted fields",
                    ", ".join(sorted(omitted_fields)),
                ))
            review_facts.append(("Sign convention", prepared_plan.sign_convention))
            for ref, binding in (parsed_bindings or {}).items():
                review_facts.append((f"Account {ref}", binding))
            for ref, fields in (parsed_metadata or {}).items():
                if name := fields.get("account_name"):
                    review_facts.append((f"Name {ref}", name))
            _confirm_receipt("Prepared import", review_facts)
            answer = choose_required(
                None,
                choices=(
                    Choice("confirm", "Import this prepared file"),
                    Choice("cancel", "Cancel"),
                ),
                flag="import confirmation",
                policy=get_terminal_policy(),
            )
            if answer != "confirm":
                raise typer.Exit(1)
        try:
            result, bridge_result = run_confirmation(parsed_bindings, parsed_metadata)
        except ImportConfirmationRequiredError as initial_error:
            policy = get_terminal_policy()
            if (
                initial_error.outcome.reason != "account_confirmation"
                or not policy.interactive
            ):
                raise
            selected_bindings = _choose_account_bindings(
                initial_error.outcome, parsed_bindings, policy=policy
            )
            if selected_bindings is None:
                raise
            # One explicit answer gets one retry through the same service API.
            # If the target has gone stale or another confirmation remains, its
            # exception reaches the normal recovery renderer below; do not loop.
            if new_account is None:
                parsed_metadata = _ask_new_account_names(
                    initial_error.outcome, selected_bindings, parsed_metadata
                )
            result, bridge_result = run_confirmation(selected_bindings, parsed_metadata)
    except ImportConfirmationRequiredError as e:
        # The confirm attempt itself can re-surface ConfirmationRequired —
        # e.g. an override that names an unknown source column, or a
        # low-tier proposal where the user-supplied mapping still leaves
        # required fields missing. Only an explicit --output json request
        # selects JSON here; redirected text remains human text.
        # emit the same envelope shape import_files uses so agents see
        # a structured payload instead of an unparseable stderr message.
        # Exit code stays 1: the confirm action did not succeed.
        outcome = e.outcome
        envelope_data = _confirmation_envelope_data(outcome)
        confirm_actions: list[str] = []
        if outcome.error_message:
            confirm_actions.append(f"Validation failed: {outcome.error_message}")
        if outcome.reason == "sign_convention":
            proposed_sign, prior_sign = _sign_direction(outcome)
            confirm_actions.extend(
                _sign_recovery_commands(
                    str(file_path),
                    channel=outcome.channel,
                    accept=accept,
                    mapping=parsed_mapping,
                    omitted_fields=omitted_fields,
                    save_format=save_format,
                    institution=institution,
                    account=account,
                    new_account=new_account,
                    account_bindings=parsed_bindings,
                    account_metadata=parsed_metadata,
                    proposed_sign=proposed_sign,
                    prior_sign=prior_sign,
                    read_options=read_options,
                )
            )
        elif outcome.reason == "account_confirmation":
            # The layout is settled; only the account identity needs ratifying.
            # Replay the current confirmation inputs because retries persist no
            # partial state, and add the missing binding. Generic alternate
            # mapping hints remain irrelevant here.
            confirm_actions.append(
                f"Re-run `{_account_recovery_command(str(file_path), outcome, accept=accept, mapping=parsed_mapping, omitted_fields=omitted_fields, save_format=save_format, institution=institution, account=account, new_account=new_account, account_metadata=parsed_metadata, confirm_sign=confirm_sign, sign=sign, bridge_response=bridge_response, read_options=read_options)}` "
                "to bind each proposed account (adopt an existing id, or 'new' "
                "to keep distinct)."
            )
        elif outcome.reason == "header_row_consumed":
            confirm_actions.append(
                header_row_consumed_recovery(
                    str(file_path),
                    format_name=format_name,
                    # Prefer what the read actually resolved; fall back to the
                    # caller's own flags when the confirmation carries none.
                    read_options=outcome.retry_read_options or read_options,
                    omitted_fields=omitted_fields,
                )
            )
        elif outcome.reason == "header_position_ambiguous":
            confirm_actions.append(
                header_position_ambiguous_recovery(
                    str(file_path),
                    read_options=read_options,
                    omitted_fields=omitted_fields,
                )
            )
        elif outcome.reason == "unreadable_date":
            confirm_actions.append(
                unreadable_date_recovery(
                    str(file_path),
                    read_options=read_options,
                    omitted_fields=omitted_fields,
                )
            )
        else:
            confirm_actions.append(
                "Re-run with --mapping <field>=<column> to override specific fields."
            )
            if outcome.confidence.tier != "low":
                read_args_str = read_options.cli_fragment() + tabular_omission_fragment(
                    omitted_fields
                )
                confirm_actions.append(
                    f"Re-run `moneybin import confirm {quoted_path} --accept"
                    f"{read_args_str}` to accept the proposed mapping as-is."
                )
        if _can_preview(outcome):
            preview_args_str = _preview_read_options(
                outcome, read_options
            ).cli_fragment() + tabular_omission_fragment(omitted_fields)
            confirm_actions.append(
                f"Run `moneybin import preview {quoted_path}{preview_args_str}` "
                "to inspect the proposal."
            )
        if output == OutputFormat.JSON:
            envelope = build_envelope(
                data=envelope_data,
                sensitivity="medium",
                actions=confirm_actions,
            )
            render_or_json(envelope, OutputFormat.JSON, cli_actor=cli_actor)
            # JSON confirm is a proposal/confirmation loop: exit 0 delivers the
            # next action. Unlike import files, it has not promised ingestion.
            # Keep this asymmetry; explicit text uses the refusal receipt below.
            return
        # Interactive path: human-readable summary + exit code 1.
        _confirm_receipt(
            f"{get_terminal_policy().symbols.attention} Import needs confirmation",
            [
                ("File", str(file_path)),
                ("Reason", outcome.reason),
                _outcome_fact(outcome_fields(stop_outcome(outcome))),
            ]
            + [("Recovery", action) for action in confirm_actions],
        )
        if outcome.reason == "sign_convention":
            _render_confirmation_prompt(
                outcome,
                str(file_path),
                accept=accept,
                mapping=parsed_mapping,
                omitted_fields=omitted_fields,
                save_format=save_format,
                institution=institution,
                account=account,
                new_account=new_account,
                account_bindings=parsed_bindings,
                account_metadata=parsed_metadata,
                confirm_sign=confirm_sign,
                sign=sign,
                read_options=read_options,
            )
        elif outcome.reason == "account_confirmation":
            # The layout is settled; replay the current inputs and add the
            # bindings still required to finish this independent call.
            _echo_account_proposals(outcome, err=True)
            # Every printed command in this branch goes to stderr rather than
            # through the logger, because each one repeats the caller's read
            # options and two of those are arbitrary user text: a --sheet is a
            # worksheet name out of the user's own workbook, a --format is a
            # name they authored, and either can carry an account label. The
            # log allowlist admits neither. The
            # diagnostic above stays logged; only the parameterized command
            # leaves. Same reason _echo_account_proposals is already err=True.
            typer.echo(
                f"{get_terminal_policy().symbols.action} Re-run `"
                + _account_recovery_command(
                    str(file_path),
                    outcome,
                    accept=accept,
                    mapping=parsed_mapping,
                    omitted_fields=omitted_fields,
                    save_format=save_format,
                    institution=institution,
                    account=account,
                    new_account=new_account,
                    account_metadata=parsed_metadata,
                    confirm_sign=confirm_sign,
                    sign=sign,
                    # Forwarded for the same reason the JSON branch above does:
                    # without it the printed line loses --bridge-response and
                    # --confirm, gains an --accept this command refuses beside a
                    # bridge response, and so cannot finish the agent-authored
                    # import the user was answering the gate for.
                    bridge_response=bridge_response,
                    read_options=read_options,
                )
                + "`.",
                err=True,
            )
        elif outcome.reason == "header_row_consumed":
            logger.error(
                format_cli_failure("A transaction row was consumed as the header.")
            )
            # stderr, not the logger: this text now carries the read options the
            # retry needs, and two of those are arbitrary user text — a --sheet
            # is a worksheet name out of the user's own workbook and a --format
            # is a name they authored. The log allowlist admits neither.
            typer.echo(
                f"{get_terminal_policy().symbols.action} "
                + header_row_consumed_recovery(
                    str(file_path),
                    format_name=format_name,
                    read_options=outcome.retry_read_options or read_options,
                    omitted_fields=omitted_fields,
                ),
                err=True,
            )
        elif outcome.reason == "header_position_ambiguous":
            echo_disputed_rows(
                outcome.header_position_ambiguous_rows,
                outcome.header_position_ambiguous_header_cells,
                outcome.proposed.field_mapping
                if isinstance(outcome.proposed, ProposedMapping)
                else {},
            )
            # stderr, not the logger — see the account branch above.
            typer.echo(
                f"{get_terminal_policy().symbols.action} "
                + header_position_ambiguous_recovery(
                    str(file_path),
                    read_options=read_options,
                    omitted_fields=omitted_fields,
                ),
                err=True,
            )
        elif outcome.reason == "unreadable_date":
            logger.error(
                format_cli_failure("No date format could be read from the date column.")
            )
            # stderr, not the logger — see the account branch above.
            typer.echo(
                f"{get_terminal_policy().symbols.action} "
                + unreadable_date_recovery(
                    str(file_path),
                    read_options=read_options,
                    omitted_fields=omitted_fields,
                ),
                err=True,
            )
        else:
            msg = format_cli_failure(f"Confirmation failed: {outcome.reason}") + (
                f" — {outcome.error_message}" if outcome.error_message else ""
            )
            # Echoed: the error text can quote the file.
            logger.info(f"Import confirmation failed: {outcome.reason}")
            typer.echo(msg, err=True)
            if _can_preview(outcome):
                preview_args_str = read_options.for_preview().cli_fragment() + (
                    tabular_omission_fragment(omitted_fields)
                )
                # stderr, not the logger — see the account branch above.
                typer.echo(
                    f"{get_terminal_policy().symbols.action} Inspect the proposal with `moneybin import preview "
                    f"{quoted_path}{preview_args_str}` and re-run with a "
                    "corrected --mapping.",
                    err=True,
                )
        raise typer.Exit(1) from e

    if bridge_result is not None:
        if bridge_result.outcome == "invalid":
            unread = outcome_fields("needs_help")
            data = {
                **unread,
                "status": "invalid",
                "reject_reason": bridge_result.reject_reason,
                "expected_row_count": bridge_result.expected_row_count,
                "actual_row_count": bridge_result.actual_row_count,
                "rows_diverged": bridge_result.rows_diverged,
            }
            envelope = build_envelope(data=data, sensitivity="medium", actions=[])
            if output == OutputFormat.JSON:
                render_or_json(envelope, output, cli_actor=cli_actor)
            else:
                _confirm_receipt(
                    f"{get_terminal_policy().symbols.failure} Import failed",
                    [
                        ("File", str(file_path)),
                        (
                            "Result",
                            "PDF bridge response did not reconcile; nothing was imported",
                        ),
                        ("Rejection", str(bridge_result.reject_reason)),
                        ("Expected rows", bridge_result.expected_row_count),
                        ("Actual rows", bridge_result.actual_row_count),
                        ("Rows diverged", str(bridge_result.rows_diverged)),
                        _outcome_fact(unread),
                    ],
                )
            raise typer.Exit(1)

        if bridge_result.import_result is None:
            raise RuntimeError("applied PDF bridge import carries no import result")
        loaded = bridge_result.import_result
        rows_loaded = bridge_result.rows_loaded
        data: dict[str, Any] = {
            "status": bridge_result.outcome,
            "import_id": bridge_result.import_id,
            "rows_loaded": rows_loaded,
            "format_name": bridge_result.format_name,
            "expected_row_count": bridge_result.expected_row_count,
            "actual_row_count": bridge_result.actual_row_count,
            "rows_diverged": bridge_result.rows_diverged,
        }
    else:
        loaded = cast("ImportResult", result)
        rows_loaded = loaded.rows_loaded
        data = {
            # Mirror the confirmation_required envelope's top-level status
            # field so scripted propose→review→confirm loops branch on a
            # single discriminant (`data.status`) regardless of outcome.
            "status": loaded.file_status,
            "import_id": loaded.import_id,
            "rows_loaded": rows_loaded,
            "file_type": loaded.file_type,
            "sign_correction_suggested": loaded.sign_correction_suggested,
            "sign_assumed": loaded.sign_assumed,
            # merged_mapping is authoritative (threaded from
            # ImportResult.field_mapping); agents need it to verify which
            # column mapping was actually applied without re-detecting.
            "merged_mapping": dict(loaded.field_mapping or {}),
        }

    # A file that landed no rows is an error here and stays in pending/.
    require_rows_imported(loaded)
    outcome_facts = outcome_fields(loaded.outcome or "needs_help", loaded.row_count)
    data.update(outcome_facts)

    # Confirmed out of the inbox's pending/ bucket → archive to processed/ and
    # drop the .pending.yml sidecar (no-op for a path that never entered the
    # inbox, e.g. a file passed directly to `import files`).
    from moneybin.services.inbox_service import (
        InboxService,
    )

    InboxService.for_active_profile_no_db().archive_confirmed_file(file_path)

    # Named exactly as `import files` names them: the same refresh ran.
    data.update({
        "transforms_applied": loaded.core_tables_rebuilt,
        "transforms_duration_seconds": loaded.transforms_duration_seconds,
        "transfers_retired": loaded.transfers_retired,
        **refresh_steps_fields(loaded.refresh_steps),
    })
    if loaded.transforms_error:
        data["transforms_error"] = loaded.transforms_error
    # Same omit-when-empty rule as the files[] rows: present means news.
    if loaded.accounts_created:
        data["accounts_created"] = _accounts_created_payload(loaded.accounts_created)

    # Outside the output branches: a reversed transfer and a crashed step are
    # not status lines, so they reach stderr beside JSON too.
    warn_transfers_retired(loaded.transfers_retired, cause=RETIRED_SIDES_COLLAPSED)
    warn_refresh_steps(loaded.refresh_steps)

    transform_blocked = bool(
        loaded.refresh_steps is not None and loaded.refresh_steps.transform_blocked
    )
    refresh_failed = bool(loaded.transforms_error) and not transform_blocked
    up_to_date = loaded.already_imported and not loaded.refresh_owed
    recovery_actions = refresh_step_actions(
        loaded.refresh_steps, apply_failed=refresh_failed
    )

    if output == OutputFormat.JSON:
        actions: list[str] = []
        if loaded.sign_assumed:
            actions.append(_sign_assumed_notice(loaded.sign_assumed, loaded.import_id))
        if loaded.sign_correction_suggested:
            actions.append(
                "Sign convention may be inverted — inspect amounts and re-import "
                "with --mapping corrected if needed."
            )
        if loaded.already_imported:
            actions.append(f"Already imported, nothing to do. {_FORCE_HINT}.")
        else:
            actions.append(
                f"Use 'moneybin import revert {loaded.import_id}' to undo this import."
            )
        if refresh_failed:
            actions.append(_REFRESH_RETRY_HINT)
        elif transform_blocked:
            actions.extend(refresh_investment_hints(loaded.refresh_steps))
        elif not loaded.core_tables_rebuilt and not up_to_date:
            actions.append(_REFRESH_DEFERRED_HINT)
        actions.append("Run 'moneybin import status' to confirm imported counts.")
        render_or_json(
            build_envelope(
                data=data,
                sensitivity="medium",
                actions=actions,
                recovery_actions=recovery_actions or None,
            ),
            output,
            cli_actor=cli_actor,
        )
        if refresh_failed or transform_blocked:
            raise typer.Exit(1)
        return

    symbols = get_terminal_policy().symbols
    rows = [
        ("File", str(file_path)),
        (
            ("Load again", "Pass --force")
            if loaded.already_imported
            else ("Saved", f"{rows_loaded:,} rows")
        ),
        _outcome_fact(outcome_facts),
        ("Import", str(loaded.import_id)),
    ]
    saved = "Already imported" if loaded.already_imported else "Import saved"
    if refresh_failed:
        title = f"{symbols.attention} {saved}; refresh failed"
        rows.append(("Recovery", _REFRESH_RETRY_HINT))
    elif transform_blocked:
        title = f"{symbols.attention} {saved}; refresh blocked"
        rows.append((
            "Derived data",
            "Transform skipped because investment matching failed",
        ))
        recovery = refresh_investment_hints(loaded.refresh_steps)
        for action in recovery_actions:
            if action.tool == "refresh_run":
                steps = cast("list[str]", action.arguments["steps"])
                command = generated_cli_command(
                    "refresh", *(part for step in steps for part in ("--step", step))
                )
                recovery.append(f"Run '{command}'; do not repeat the import.")
        rows.extend(("Recovery", hint) for hint in recovery)
    else:
        title = f"{symbols.success} " + (
            "Already imported, nothing to do"
            if loaded.already_imported
            else "Import complete"
        )
        if not up_to_date or loaded.core_tables_rebuilt:
            rows.append((
                "Derived data",
                "Refreshed" if loaded.core_tables_rebuilt else _REFRESH_DEFERRED_HINT,
            ))
    _confirm_receipt(title, rows)
    echo_accounts_created(_accounts_created_payload(loaded.accounts_created))
    if loaded.sign_assumed:
        typer.echo(
            format_cli_attention(
                _sign_assumed_notice(loaded.sign_assumed, loaded.import_id)
            ),
            err=True,
        )
    if loaded.sign_correction_suggested:
        typer.echo(
            format_cli_attention(
                "Sign convention may be inverted (running balance suggests "
                "negation). If amounts look wrong, re-run with --mapping corrected.",
            ),
            err=True,
        )
    if refresh_failed or transform_blocked:
        raise typer.Exit(1)


_REFRESH_RETRY_HINT = "Run 'moneybin refresh'; do not repeat the import"
_REFRESH_DEFERRED_HINT = "Run 'moneybin refresh' to rebuild derived tables"


_HISTORY_COLUMNS: tuple[
    tuple[str, Callable[[dict[str, str | int | None]], object]], ...
] = (
    ("import", lambda rec: str(rec.get("import_id", ""))),
    ("status", lambda rec: str(rec.get("status", ""))),
    ("imported", lambda rec: rec.get("rows_imported") or 0),
    ("rejected", lambda rec: rec.get("rows_rejected") or 0),
    # The whole path, not the basename: `source_file` is part of the dedup key
    # on `raw.tabular_transactions`, so the same name under two directories is
    # two imports and the basename answers which one wrong. `render_rows` folds
    # text rather than truncating it, so width is the renderer's problem here.
    ("source file", lambda rec: str(rec.get("source_file") or "")),
)

_HISTORY_DEFAULT = ("import", "status", "imported", "rejected")
"""The id is what `import revert` takes, so it is never the column dropped.

A full UUID is 36 characters on its own, which leaves room for the outcome and
the two counts and no more; the source file follows under `--wide`.
"""


@app.command("history")
def import_history(
    limit: int = typer.Option(20, "--limit", "-n", help="Max records to show"),
    import_id: str | None = typer.Option(
        None, "--import-id", help="Show details for a specific import"
    ),
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,
    wide: bool = wide_option,
    no_pager: bool = no_pager_option,
) -> None:
    """List recent imports with batch details.

    Shows the import ID — what ``import revert`` takes — plus status and row
    counts for each completed batch. ``--wide`` adds the source file.

    Examples:
        moneybin import history
        moneybin import history --limit 50
        moneybin import history --import-id abc123
    """
    from moneybin.cli.output import render_or_json
    from moneybin.cli.utils import handle_cli_errors
    from moneybin.database import get_database
    from moneybin.protocol.envelope import build_envelope
    from moneybin.services.import_service import ImportService

    with handle_cli_errors():
        with get_database(read_only=True) as db:
            records = ImportService(db).get_import_history(
                limit=limit, import_id=import_id
            )

    from moneybin.privacy.payloads.imports import ImportStatusPayload

    # The same payload the MCP `import_status` tool returns: one query,
    # one shape. `records` keeps the rows opaque by declaration — see that
    # payload's docstring for why.
    render_or_json(
        build_envelope(
            data=ImportStatusPayload(records=records),
            actions=[
                "Use 'moneybin import revert <import_id>' to undo one batch",
            ],
        ),
        output,
        cli_actor="import_history",
    )
    if output == OutputFormat.JSON:
        return

    policy = get_terminal_policy(no_pager=no_pager)
    if not records:
        scope = (
            f"No import found with ID {import_id}."
            if import_id
            else "No import history found."
        )
        action = (
            "Run 'moneybin import history --limit 20' to inspect recent imports."
            if import_id
            else "Run 'moneybin import files <path>' to load a financial file."
        )
        emit_human_result(
            compose_human_result(
                (build_summary((("Result", scope), ("Next", action))),),
            ),
            policy=policy,
            finite_read=True,
            no_pager=no_pager,
        )
        return

    view = column_view(_HISTORY_COLUMNS, records, default=_HISTORY_DEFAULT, wide=wide)
    parts: list[object] = [
        build_rows(
            view.names,
            view.rows,
            numeric=("imported", "rejected"),
            grouped=("imported", "rejected"),
            total_columns=view.total,
            terminal=policy,
        )
    ]
    if import_id:
        parts.append(
            build_summary(
                [
                    (key, str(value))
                    for key, value in records[0].items()
                    if value is not None
                ],
                title="Details",
            )
        )
    else:
        parts.append(
            build_summary([
                (
                    "Scope",
                    f"Latest {len(records):,} import(s); total beyond --limit is unknown",
                ),
                ("Next", "Use 'moneybin import revert <import_id>' to undo one batch."),
            ])
        )
    emit_human_result(
        compose_human_result(parts), policy=policy, finite_read=True, no_pager=no_pager
    )


@app.command("revert")
def import_revert(
    import_id: str = typer.Argument(..., help="Import batch ID to revert"),
    yes: bool = typer.Option(False, "--yes", "-y", help="Skip confirmation"),
) -> None:
    """Revert an import — deletes all rows from that batch.

    Removes all transactions and accounts loaded in the specified import batch,
    and marks the batch as reverted in the import log.

    Examples:
        moneybin import revert abc123-...
        moneybin import revert abc123-... --yes
    """
    from moneybin.cli.utils import handle_cli_errors
    from moneybin.database import get_database
    from moneybin.services.import_service import ImportRevertPlan, ImportService

    with handle_cli_errors():
        with get_database(read_only=True) as db:
            plan = ImportService(db).plan_revert(import_id)

    if plan.revertable and not yes:
        if not get_terminal_policy().interactive:
            with handle_cli_errors():
                raise UserError(
                    "Revert needs explicit confirmation in a noninteractive session; re-run with --yes.",
                    code=error_codes.MUTATION_CONFIRMATION_REQUIRED,
                )
        confirmed = typer.confirm(
            f"Revert import {import_id}? This permanently deletes "
            f"{plan.rows_to_delete:,} row(s) from this batch and cannot be undone."
        )
        if not confirmed:
            _confirm_receipt(
                "Import revert cancelled",
                [("Import", import_id), ("Result", "No rows were deleted")],
            )
            raise typer.Exit(0)

    def _verify(live: ImportRevertPlan) -> None:
        """Refuse if the batch changed between the prompt and the delete."""
        if live != plan:
            raise UserError(
                "Import state changed while the confirmation was pending; "
                "nothing was deleted. Re-run to see the current plan.",
                code=error_codes.MUTATION_CONFIRMATION_MISMATCH,
            )

    with handle_cli_errors():
        with get_database(read_only=False) as db:
            result = ImportService(db).revert_confirmed(
                import_id, verify=_verify, actor="cli"
            )

    status = result.get("status")
    if status == "not_found":
        logger.error(format_cli_failure(result.get("reason", "Import not found")))
        raise typer.Exit(1)
    elif status == "superseded":
        logger.error(format_cli_failure(result.get("reason", "Import was superseded")))
        raise typer.Exit(1)
    elif status == "already_reverted":
        _confirm_receipt(
            "Import already reverted",
            [("Import", import_id), ("Result", "No rows were deleted")],
        )
    else:
        rows_deleted = result.get("rows_deleted", 0)
        _confirm_receipt(
            "Import reverted",
            [("Import", import_id), ("Rows deleted", rows_deleted)],
        )


def _preview_pdf(
    source: Path, *, output: OutputFormat, allow_ai_disclosure: str | None
) -> None:
    """Inspect a PDF statement without importing it.

    PDFs never reach the tabular detector's format/read/column-map stages — a
    statement's structure is derived by the recipe rung, not by column mapping —
    so preview routes them to the same ``ImportService.pdf_preview`` the MCP
    ``import_preview`` tool uses.

    A bridge-eligible PDF releases content only under consent
    (pdf-disclosure-consent.md §3): a remembered grant, the terminal prompt, or
    ``--allow-ai-disclosure`` with the file's request id. Without one it emits
    the content-free result. ``read_only=False``: a consented release writes its
    audit row.
    """
    import os

    from moneybin.cli.output import render_or_json
    from moneybin.privacy.disclosure import host_from_environment
    from moneybin.protocol.envelope import build_envelope
    from moneybin.services.import_confirmation import (
        AIAssistanceRequired,
        BridgePayload,
        ImportConfirmationRequiredError,
        SignConventionProposal,
        confirmation_payload_dict,
    )
    from moneybin.services.import_service import (
        REPEAT_NOT_CHECKED,
        SUCCESS_OUTCOMES,
        PdfPreviewResult,
        outcome_fields,
        outcome_phrase,
        stop_outcome,
        would_import,
    )

    # One read: the consented release must extract the bytes the request id names.
    source_bytes = source.read_bytes()

    def _call(consent: DisclosureConsent | None) -> PdfPreviewResult:
        from moneybin.database import (
            DatabaseKeyError,
            database_key_error_hint,
            get_database,
        )
        from moneybin.services.import_service import ImportService

        try:
            with get_database(read_only=False) as db:
                return ImportService(db).pdf_preview(
                    source, source_bytes=source_bytes, disclosure_consent=consent
                )
        except DatabaseKeyError as e:
            # A PDF cannot degrade to built-in formats like the tabular branch:
            # the recipe rung reads app.pdf_formats. read_only=False never raises
            # DatabaseNotInitializedError, so a fresh install arrives here too;
            # database_key_error_hint() picks init vs unlock.
            logger.error(
                format_cli_failure(
                    f"Can't open the database, so {source.name} wasn't read: {e}"
                )
            )
            typer.echo(database_key_error_hint(), err=True)
            raise typer.Exit(1) from e

    try:
        preview = _call(None)
    except ImportConfirmationRequiredError as e:
        # Preview reports what is pending; a raised proposal is not an error exit.
        outcome = e.outcome
        proposed = outcome.proposed
        if isinstance(proposed, AIAssistanceRequired):
            from moneybin.cli.commands._import_pdf_disclosure import (
                emit_released_bridge,
                obtain_cli_disclosure_consent,
                settle_cli_disclosure,
                settle_cli_unreleased,
            )

            # Detects the calling AI host (an agent shell), not configuration.
            host = host_from_environment(os.environ)
            obtained = obtain_cli_disclosure_consent(
                source,
                proposed,
                host,
                output=output,
                allow_ai_disclosure=allow_ai_disclosure,
            )
            if obtained is None:
                raise typer.Exit(1) from None  # nothing was read: needs_help
            # The person's yes is audited whatever the release does (spec §9).
            settled = False
            try:
                try:
                    _call(obtained.consent)
                except ImportConfirmationRequiredError as released:
                    bridge = released.outcome.proposed
                    # Content without the consent we just verified: fail closed.
                    if not isinstance(bridge, BridgePayload):
                        raise RuntimeError(
                            "pdf_preview did not release under a verified consent"
                        ) from released
                    settled = True
                    notice = settle_cli_disclosure(obtained, released=True)
                    if notice:
                        typer.echo(notice, err=True)
                    emit_released_bridge(
                        source, released.outcome, bridge.payload, output, notice
                    )
                    return
                raise RuntimeError(
                    "pdf_preview returned without a release decision"
                ) from e
            except BaseException:
                if not settled:
                    settle_cli_unreleased(obtained)
                raise
        if isinstance(proposed, SignConventionProposal):
            payload = confirmation_payload_dict(outcome)
            render_or_json(
                build_envelope(
                    sensitivity="medium",
                    data={
                        "status": "confirmation_required",
                        "channel": outcome.channel,
                        "file": source.name,
                        "reason": outcome.reason,
                        "sign_convention": payload["sign_convention"],
                        "sign_prior_convention": payload["sign_prior_convention"],
                        "sign_evidence": payload["sign_evidence"],
                        "sign_sample_rows": payload["sign_sample_rows"],
                        "sign_positive_row_count": payload["sign_positive_row_count"],
                        "sign_negative_row_count": payload["sign_negative_row_count"],
                        **outcome_fields(stop_outcome(outcome)),
                    },
                    actions=_sign_recovery_commands(
                        str(source),
                        channel="pdf",
                        proposed_sign=proposed.sign_convention,
                        prior_sign=proposed.prior_sign_convention,
                    ),
                ),
                output,
                cli_actor="import_preview",
            )
            if output == OutputFormat.JSON:
                return
            # The shared renderer, never the logger: sample rows carry
            # descriptions and bare amounts.
            _render_sign_convention_prompt(proposed, str(source), channel="pdf")
            typer.echo(would_import(stop_outcome(outcome)))
        return

    if allow_ai_disclosure is not None:
        logger.warning(
            format_cli_attention(
                "--allow-ai-disclosure ignored: this PDF needs no AI help, so "
                "nothing was sent."
            )
        )
    render_or_json(
        build_envelope(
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
        ),
        output,
        cli_actor="import_preview",
    )
    if output == OutputFormat.JSON:
        return
    verdict = "deterministic" if preview.deterministic else "NOT deterministic"
    pairs = [
        ("File", source.name),
        ("Extraction", f"{verdict} (reason: {preview.decision_reason})"),
        ("Parsed rows", preview.row_count),
        ("Confidence", f"{preview.confidence:.2f}"),
        (
            "Would import",
            outcome_phrase(**outcome_fields(preview.outcome, preview.row_count)),
        ),
    ]
    if preview.outcome in SUCCESS_OUTCOMES:
        pairs.append(("Repeat check", REPEAT_NOT_CHECKED))
    if preview.fingerprint:
        issuer = preview.fingerprint.get("issuer", "unknown")
        pairs.append(("Layout", f"issuer={issuer}"))
    if not preview.deterministic:
        pairs.append((
            "Next",
            "This PDF does not look like a statement. Importing it would store its "
            "tables as they are, not as transactions.",
        ))
    _confirm_receipt("PDF preview", pairs)


@app.command("preview")
def import_preview(
    file_path: str = typer.Argument(..., help="File to preview"),
    format_name: str | None = typer.Option(
        None,
        "--format",
        "-f",
        help="Use a specific named format (bypass auto-detection)",
    ),
    date_format: str | None = typer.Option(
        None,
        "--date-format",
        help="Date format override (strptime format string, e.g. %Y-%m-%d).",
    ),
    number_format: NumberFormatType | None = typer.Option(
        None,
        "--number-format",
        help="Number format override.",
    ),
    sheet: str | None = typer.Option(
        None, "--sheet", help="Excel sheet name (default: auto-select largest)"
    ),
    delimiter: str | None = typer.Option(
        None, "--delimiter", help="Explicit delimiter for text formats"
    ),
    encoding: str | None = typer.Option(
        None, "--encoding", help="Explicit file encoding (e.g. utf-8, latin-1)"
    ),
    no_row_limit: bool = typer.Option(
        False,
        "--no-row-limit",
        help="Override row count limit (carry over from the 'import files' call).",
    ),
    no_size_limit: bool = typer.Option(
        False,
        "--no-size-limit",
        help="Override file size limit (carry over from the 'import files' call).",
    ),
    override: list[str] = typer.Option(
        None,
        "--override",
        help="Field→column override, repeatable (e.g. --override date=Date)",
    ),
    omit_field: list[str] = typer.Option(
        None,
        "--omit-field",
        help="Omit an optional destination field, repeatable. Tabular files only.",
    ),
    allow_ai_disclosure: str | None = typer.Option(
        None,
        "--allow-ai-disclosure",
        metavar="REQUEST_ID",
        help=(
            "PDF only: consent to send this statement's text to the AI app; only "
            "the account numbers, routing numbers and SSNs MoneyBin identified are "
            "redacted. REQUEST_ID comes from a preview without this flag; pass it only "
            "after the person agrees to that preview's risk statement."
        ),
    ),
    output: OutputFormat = output_option,
) -> None:
    """Preview file structure without importing.

    Tabular files (CSV/Excel/Parquet): runs detection and column-mapping
    stages without loading any data. Shows detected format, column mapping,
    and sample rows.

    PDF statements: runs the deterministic recipe rung and reports whether
    the statement extracts cleanly, how many rows it would yield, and any
    pending sign-convention confirmation. A statement that needs AI help sends
    nothing until the person consents (a terminal prompt, a remembered consent,
    or --allow-ai-disclosure); then it prints the redacted text for the AI app.
    Nothing is imported either way. Every preview names the outcome an import
    would report, and exits 1 when that is needs_help or unsupported. OFX/QFX/QBO
    files have no preview step and are refused with that prediction.

    Examples:
        moneybin import preview ~/Downloads/chase_activity.csv
        moneybin import preview ~/Downloads/transactions.xlsx --sheet Sheet1
        moneybin import preview ~/Downloads/chase_statement.pdf
        moneybin import preview statement.pdf --allow-ai-disclosure 0123456789abcdef -o json
    """
    from moneybin.cli.utils import handle_cli_errors
    from moneybin.extractors.tabular.column_mapper import map_columns
    from moneybin.extractors.tabular.format_detector import detect_format
    from moneybin.extractors.tabular.readers import (
        normalize_excel_date_columns_after_mapping,
        normalize_excel_date_columns_for_detection,
        read_file,
    )
    from moneybin.services.import_confirmation import (
        disputed_row_fields,
        validate_omitted_fields,
    )
    from moneybin.services.import_service import (
        REPEAT_NOT_CHECKED,
        SUCCESS_OUTCOMES,
        ImportService,
        outcome_fields,
        outcome_phrase,
        preview_outcome_errors,
        require_previewable,
        would_import,
    )

    source = Path(file_path)
    try:
        omissions = validate_omitted_fields(
            frozenset(omit_field or []), _parse_overrides(override)
        )
    except ValueError as exc:
        raise typer.BadParameter(str(exc), param_hint="'--omit-field'") from exc

    # Wrapped for the same reason as the `import files` preflight: `Path.exists()`
    # raises rather than returning False under a macOS TCC denial, so an
    # unwrapped check turns the documented `import preview ~/Documents/...`
    # scenario into a traceback instead of the Full Disk Access guidance.
    with handle_cli_errors():
        with preview_outcome_errors():
            if not source.exists():
                raise _file_not_found(source)
        if omissions:
            from moneybin.services.import_service import detect_import_file_type

            if detect_import_file_type(source) != "tabular":
                raise typer.BadParameter("--omit-field requires a tabular file.")
        with preview_outcome_errors():
            require_previewable(source)

    if source.suffix.lower() != ".pdf":
        if allow_ai_disclosure is not None:
            raise typer.BadParameter(
                "--allow-ai-disclosure applies only to a PDF statement.",
                param_hint="'--allow-ai-disclosure'",
            )

    if source.suffix.lower() == ".pdf":
        # Routed before the tabular stages below: none of format detection,
        # read_file, or column mapping apply to a statement PDF.
        ignored = [
            flag
            for flag, value in (
                ("--format", format_name),
                ("--date-format", date_format),
                ("--number-format", number_format),
                ("--sheet", sheet),
                ("--delimiter", delimiter),
                ("--encoding", encoding),
                # The limit overrides are ignored here as completely as the
                # six above: _preview_pdf takes the source and nothing else,
                # so neither can reach a gate on this branch. Their help says
                # they carry over from `import files`, which is exactly the
                # inference this warning has to stop a caller from drawing.
                ("--no-row-limit", no_row_limit),
                ("--no-size-limit", no_size_limit),
                ("--override", override),
            )
            if value
        ]
        if ignored:
            # Say so rather than no-op silently: an agent that passed --format
            # and got a clean report would otherwise conclude the flag was
            # honoured, and repeat it on the import that follows.
            logger.warning(
                format_cli_attention(
                    f"Ignored for a PDF (tabular-only): {', '.join(ignored)}. "
                    "A statement's structure comes from its recipe, not a column "
                    "mapping."
                )
            )
        # Same handler the tabular stages below use, for the same reason: a
        # PermissionError here (statements live under ~/Documents, where macOS
        # TCC denies reads) must reach `permission_advice` so the remedy matches
        # the errno and platform. This branch used to hardcode one macOS pane
        # for every PermissionError, which named the wrong pane for a TCC block
        # and offered the macOS fix on Linux and for mode denials chmod solves.
        with handle_cli_errors(), preview_outcome_errors():
            _preview_pdf(source, output=output, allow_ai_disclosure=allow_ai_disclosure)
        return

    overrides = _parse_overrides(override)

    with handle_cli_errors(), preview_outcome_errors():
        # Load built-in + user-saved formats once, before the read: an
        # explicitly named --format's date_format must reach header
        # detection (read_file), matching how ImportService's own
        # --format/--date-format path already feeds it. matches_headers
        # still needs the read's own columns, so that fallback stays below.
        from moneybin.database import (
            DatabaseKeyError,
            DatabaseNotInitializedError,
            get_database,
        )

        try:
            with get_database(read_only=True) as preview_db:
                all_formats, _ = _load_all_formats(preview_db)
        except (DatabaseNotInitializedError, DatabaseKeyError):
            all_formats, _ = _load_all_formats(None)

        matched_format = None
        if format_name:
            matched_format = all_formats.get(format_name)
            if matched_format is None:
                logger.warning(
                    format_cli_attention(
                        f"Format {format_name!r} not found in available formats"
                    )
                )

        # Every read setting a named format carries, resolved the one way
        # ImportService resolves them — a preview that applied only some of
        # them (auto-selecting an Excel sheet the format names, or skipping
        # its preamble rows) would report a row count and proposal the import
        # it previews never produces.
        read_settings = resolve_read_settings(
            matched_format,
            delimiter=delimiter,
            encoding=encoding,
            sheet=sheet,
            date_format=date_format,
            number_format=number_format,
        )
        declared_date_format = read_settings.date_format

        # Stage 1: Detect format
        format_info = detect_format(
            source,
            format_override=read_settings.format_override,
            delimiter_override=read_settings.delimiter,
            encoding_override=read_settings.encoding,
            no_size_limit=no_size_limit,
        )

        # Stage 2: Read file. The limit overrides carry the same weight here as
        # the settings above: a file large enough to need them reached its
        # confirmation only because `import files` was given them, so a preview
        # that dropped them would refuse the very file it was printed to explain.
        read_result = read_file(
            source,
            format_info,
            sheet=read_settings.sheet,
            skip_rows=read_settings.skip_rows,
            skip_trailing_patterns=read_settings.skip_trailing_patterns,
            declared_date_format=declared_date_format,
            no_row_limit=no_row_limit,
        )
        df = read_result.df

        if len(df) == 0:
            logger.warning(format_cli_attention(f"No data rows found in {source.name}"))
            _emit_tabular_preview(source, df, {}, "needs_help", 0, output=output)
            if output != OutputFormat.JSON:
                typer.echo(would_import("needs_help"))
            raise typer.Exit(1)

        # Stage 3: Column mapping — match by headers only when no --format
        # was named; needs the read's own columns, so this runs after read_file.
        if not format_name:
            headers = list(df.columns)
            for fmt in all_formats.values():
                if fmt.matches_headers(headers):
                    matched_format = fmt
                    break
            # A signature match can only land here, after the read, so the
            # format it carries informs the mapping stages below but never
            # the read above — its other read settings are already spent.
            # An explicit --date-format still wins.
            declared_date_format = resolve_read_settings(
                matched_format, date_format=date_format
            ).date_format

        # detection_df is a throwaway copy — never imported, never shown as
        # a sample — that only exists so map_columns below can recognize a
        # native-typed date column's content; df itself stays untouched
        # until the final render, after the mapping resolves.
        detection_df = normalize_excel_date_columns_for_detection(
            df,
            file_type=format_info.file_type,
            date_format=declared_date_format,
        )

        preview_metadata = [
            ("File", source.name),
            ("Type", str(format_info.file_type)),
            (
                "Delimiter",
                repr(format_info.delimiter) if format_info.delimiter else "not set",
            ),
            ("Encoding", str(format_info.encoding)),
            ("Parsed rows", f"{len(df):,}"),
            ("Trailing rows skipped", read_result.rows_skipped_trailing),
            ("Header row detected", str(read_result.has_header)),
            ("Inspection", f"Header row detected: {read_result.has_header}"),
            (
                "Row reconciliation",
                f"{read_result.rows_in_file:,} in file = {read_result.skip_rows:,} skipped + "
                f"{1 if read_result.has_header else 0} header + {len(df):,} read + "
                f"{read_result.rows_skipped_trailing:,} trailing",
            ),
            ("Columns", ", ".join(df.columns)),
        ]
        if read_result.header_row_looks_like_data:
            # A warning (diagnostic) → stderr via logger, not stdout, per
            # cli.md; the ⚠️ icon is reserved for logger.warning messages.
            # No runnable command belongs on this line — see the split below.
            logger.warning(
                format_cli_attention(
                    "The row consumed as the header also parses as a transaction "
                    "(date + amount) — this may be a headerless file misread as having "
                    "a header."
                )
            )
            # The runnable retry is echoed to stderr and never reaches the log
            # file, same split as header_position_ambiguous just below: it
            # repeats the caller's read options, and a --sheet (a worksheet
            # name from the user's own workbook) or --format (a name they
            # authored) is not log-allowlisted.
            # Reuses header_row_consumed_recovery — the one shared text for
            # "a real row was consumed as the header" — instead of hand-
            # writing a fourth copy that names "a corrected --format" as the
            # fix; no surface creates or edits a format's header position, so
            # a corrected --format would name nothing that exists (see
            # header_row_consumed_recovery's docstring for the full
            # reachability story). retry_command="import preview" because
            # preview has nothing to load — re-previewing without --format is
            # preview's equivalent of import_files_command's "re-run without
            # --format".
            from moneybin.services.import_confirmation import (
                TabularReadOptions,
                header_row_consumed_recovery,
            )

            # Unlike header_position_ambiguous below, this recovery drops
            # --format from the printed retry — so it must read read_settings
            # (the format's resolved contribution), not the caller's raw
            # flags, for the five fields a format can supply. Raw flags would
            # be right only if --format survived the retry, which here it
            # does not.
            typer.echo(
                f"{get_terminal_policy().symbols.action} "
                + header_row_consumed_recovery(
                    str(source),
                    format_name=format_name,
                    read_options=TabularReadOptions(
                        format_name=format_name,
                        date_format=read_settings.date_format,
                        number_format=read_settings.number_format,
                        sheet=read_settings.sheet,
                        delimiter=read_settings.delimiter,
                        encoding=read_settings.encoding,
                        no_row_limit=no_row_limit,
                        no_size_limit=no_size_limit,
                    ),
                    retry_command="import preview",
                ),
                err=True,
            )
        if read_result.header_position_ambiguous:
            # Dismissible, unlike the flag above: ratifying the detected
            # header position unblocks it. `import preview` has no --confirm
            # option of its own — use the shared helper, which names the
            # commands that actually clear this gate (`import files
            # --confirm` / `import confirm --accept`). The diagnostic is
            # logged; the runnable command is echoed to stderr and never
            # reaches a log file, because it repeats the caller's read
            # options and two of those are arbitrary user text — a --sheet is
            # a worksheet name out of the user's own workbook and a --format
            # is a name they authored, either of which can carry an account
            # label. The log allowlist admits neither. The disputed row's own
            # content is stderr-only for the same reason, through
            # echo_disputed_rows further down, once the mapping resolves —
            # it needs a field_mapping to resolve column identity, and
            # neither branch below has committed to one yet.
            from moneybin.services.import_confirmation import (
                TabularReadOptions,
                header_position_ambiguous_recovery,
            )

            logger.warning(
                format_cli_attention(
                    "A row before the detected header looks like a transaction."
                )
            )
            typer.echo(
                f"{get_terminal_policy().symbols.action} "
                + header_position_ambiguous_recovery(
                    str(source),
                    omitted_fields=omissions,
                    read_options=TabularReadOptions(
                        format_name=format_name,
                        date_format=date_format,
                        number_format=number_format,
                        sheet=sheet,
                        delimiter=delimiter,
                        encoding=encoding,
                        no_row_limit=no_row_limit,
                        no_size_limit=no_size_limit,
                    ),
                ),
                err=True,
            )
        if output != OutputFormat.JSON:
            typer.echo(f"Columns ({len(df.columns)}): {', '.join(df.columns)}")

        from moneybin.config import get_settings
        from moneybin.services.import_service import (
            declared_date_format_reads_column,
        )

        # Resolve the mapping and the date format the import would use, render
        # the frame against them, and only then report. The report reads the
        # mapped date column's own text, and on an Excel file that text is
        # still `2026-01-05 00:00:00` until the render below rewrites it into
        # the declared format — so reporting first asked the format question
        # against text no import ever sees.
        final_field_mapping: dict[str, str]
        final_effective_date_format: str | None
        mapping_result = None
        if matched_format:
            mapping_metadata = [
                (
                    "Mapping",
                    f"Matched format {matched_format.name} ({matched_format.institution_name})",
                ),
                ("Sign convention", str(matched_format.sign_convention)),
                ("Date format", str(matched_format.date_format)),
                ("Number format", str(matched_format.number_format)),
            ]
            if omissions:
                raise typer.BadParameter(
                    "--omit-field requires a fresh mapping, not a saved format."
                )
            final_field_mapping = matched_format.field_mapping
            # An explicit flag outranks the saved format's own value, because
            # that is the value the import will use.
            final_effective_date_format = declared_date_format
        else:
            bands = get_settings().import_.confidence
            mapping_result = map_columns(
                detection_df,
                overrides=overrides,
                omitted_fields=omissions,
                t_high=bands.t_high,
                t_med=bands.t_med,
                structural_red_flag=read_result.header_row_looks_like_data,
                declared_date_format=declared_date_format,
            )
            mapping_metadata = [
                (
                    "Mapping",
                    f"Detected mapping (confidence: {mapping_result.confidence})",
                ),
                (
                    "Sign convention",
                    str(mapping_result.sign_convention or "not detected"),
                ),
            ]
            # Say "not detected" rather than dropping the line: a missing row
            # reads as "nothing to report", when it is the one fact that blocks
            # the import. Name both fixes — a status column can claim the date
            # alias while the real dates sit unmapped, and --date-format aimed
            # at that wrong column is refused.
            if mapping_result.date_format:
                mapping_metadata.append((
                    "Date format",
                    str(mapping_result.date_format),
                ))
            else:
                # Name only what THIS command accepts: preview takes
                # --override, not --mapping, and no --date-format at all.
                # The other half of the recovery therefore has to name the
                # command that does carry it.
                mapping_metadata.append((
                    "Date format",
                    "not detected — re-run with `--override transaction_date=<column>` "
                    "if the wrong column matched; if the mapped column is right, "
                    "only `moneybin import files <file> --confirm --date-format "
                    "<strptime>` can read it",
                ))
            if mapping_result.number_format:
                mapping_metadata.append((
                    "Number format",
                    str(mapping_result.number_format),
                ))
            final_field_mapping = mapping_result.field_mapping
            # The caller's flag outranks the detected value, the precedence
            # `import_service.py:2941` applies to the same pair. Order matters
            # because detection *falls back*: a declaration that misses its 90%
            # bar is dropped for the built-in scan, so a wrong --date-format
            # over readable dates leaves a detected format standing here — and
            # taking it would report a format the import never uses, while the
            # one it does use is the one that then refuses the import.
            # Not "the declared format only when it reads the column" either:
            # the import renders with whatever it resolved and validates after,
            # so dropping an unreadable one showed ISO samples for an import
            # that would have shown the caller's own format.
            final_effective_date_format = date_format or mapping_result.date_format

        # The ONLY render of df — exactly once, against the FINAL mapping,
        # whether a column got there via matched_format/--override or
        # map_columns's own alias detection over detection_df above.
        df = normalize_excel_date_columns_after_mapping(
            df,
            file_type=format_info.file_type,
            field_mapping=final_field_mapping,
            date_format=final_effective_date_format,
        )

        # Raw parsed values remain direct CLI output: source fields must never
        # transit logger handlers or durable console logs.
        # One question for both branches, asked the way ImportService asks it
        # (`_validate_date_format_override`, over the rendered frame): does the
        # format the import will use read the column it will read it from? A
        # matched format used to skip the question and print its own value as
        # fact, so a preview exited 0 announcing a format that the very next
        # `import files` refused.
        effective_reads_column = final_effective_date_format is not None and (
            declared_date_format_reads_column(
                df, final_field_mapping, final_effective_date_format
            )
        )

        # Keep the effective import interpretation in the component summary.
        # Preview is diagnostic even when this date format will later refuse an
        # import, so disclose that state instead of silently falling back.
        if matched_format is not None:
            mapping_metadata[2] = (
                "Date format",
                str(declared_date_format)
                if effective_reads_column
                else f"{declared_date_format} does not read the mapped column",
            )
            if not effective_reads_column:
                mapping_metadata.insert(
                    3, ("Import", "would refuse this date format; use --date-format")
                )
            mapping_metadata[4 if not effective_reads_column else 3] = (
                "Number format",
                str(number_format or matched_format.number_format),
            )
        elif mapping_result is not None:
            mapping_metadata = mapping_metadata[:2]
            detected: str | None = None
            if date_format:
                detected = (
                    str(mapping_result.date_format)
                    if mapping_result.date_format and not effective_reads_column
                    else None
                )
                date_value = (
                    f"{date_format} (declared)"
                    if effective_reads_column
                    else f"{date_format} does not read the mapped column"
                )
            elif mapping_result.date_format:
                date_value = str(mapping_result.date_format)
            else:
                date_value = "not detected — use --override transaction_date=<column> or --date-format <strptime>"
            mapping_metadata.append(("Date format", date_value))
            if date_format and not effective_reads_column:
                if detected:
                    mapping_metadata.append(("Detection", detected))
                mapping_metadata.append(("Import", "would refuse this date format"))
            elif date_format and mapping_result.date_format != date_format:
                mapping_metadata.append((
                    "Detection",
                    "did not confirm declared format",
                ))
            if number_format or mapping_result.number_format:
                mapping_metadata.append((
                    "Number format",
                    str(number_format or mapping_result.number_format),
                ))

        # The import's own gates, run read-only, decide what it would report.
        try:
            with get_database(read_only=True) as preview_db:
                predicted, importable = ImportService(
                    preview_db
                ).predict_tabular_outcome(
                    source,
                    source_bytes=source.read_bytes(),
                    omitted_fields=omissions,
                    format_name=format_name,
                    overrides=overrides,
                    sheet=sheet,
                    delimiter=delimiter,
                    encoding=encoding,
                    date_format_override=date_format,
                    number_format_override=number_format,
                    no_row_limit=no_row_limit,
                    no_size_limit=no_size_limit,
                )
        except (DatabaseNotInitializedError, DatabaseKeyError):
            predicted = "needs_decision"  # accounts cannot be checked without one
            importable = 0
        failed = predicted in ("needs_help", "unsupported")

        _emit_tabular_preview(
            source,
            df,
            final_field_mapping,
            predicted,
            importable,
            output=output,
            ambiguous_header=read_result.header_position_ambiguous,
            disputed_rows=disputed_row_fields(
                read_result.header_position_ambiguous_rows,
                read_result.header_position_ambiguous_header_cells,
                final_field_mapping,
            ),
        )
        if output == OutputFormat.JSON:
            if failed:
                raise typer.Exit(1)
            return

        if read_result.header_position_ambiguous:
            echo_disputed_rows(
                read_result.header_position_ambiguous_rows,
                read_result.header_position_ambiguous_header_cells,
                final_field_mapping,
            )

        preview_metadata.append((
            "Would import",
            outcome_phrase(**outcome_fields(predicted, importable)),
        ))
        if predicted in SUCCESS_OUTCOMES:
            preview_metadata.append(("Repeat check", REPEAT_NOT_CHECKED))

        # Show sample rows
        sample_n = min(5, len(df))
        policy = get_terminal_policy()
        emit_human_result(
            compose_human_result((
                build_summary(preview_metadata, title="File preview"),
                build_summary(mapping_metadata, title="Mapping"),
                build_summary([
                    ("Mapping", f"{field} ← {column}")
                    for field, column in final_field_mapping.items()
                ]),
                build_rows(
                    ["field", "source column"],
                    list(final_field_mapping.items()),
                    terminal=policy,
                ),
                build_summary([
                    ("Sample scope", f"first {sample_n:,} of {len(df):,} parsed rows")
                ]),
                build_rows(
                    list(df.columns), df.head(sample_n).iter_rows(), terminal=policy
                ),
            )),
            policy=policy,
            finite_read=False,
            receipt=True,
        )
        if failed:
            raise typer.Exit(1)


def _emit_tabular_preview(
    source: Path,
    df: Any,
    mapping: Mapping[str, str],
    outcome: ImportOutcome,
    row_count: int,
    *,
    output: OutputFormat,
    ambiguous_header: bool = False,
    disputed_rows: Sequence[dict[str, str]] = (),
) -> None:
    """Audit a tabular preview; under ``--output json``, also print it."""
    from moneybin.cli.output import render_or_json
    from moneybin.privacy.payloads.imports import CLITabularPreviewPayload
    from moneybin.protocol.envelope import build_envelope
    from moneybin.services.import_service import outcome_fields

    render_or_json(
        build_envelope(
            data=CLITabularPreviewPayload(
                status="preview",
                file=source.name,
                rows_read=len(df),
                columns=list(df.columns),
                mapping=dict(mapping),
                header_position_ambiguous=ambiguous_header,
                header_position_ambiguous_rows=list(disputed_rows),
                **outcome_fields(outcome, row_count),
            )
        ),
        output,
        cli_actor="import_preview",
    )


_PDF_FORMAT_COLUMNS: tuple[tuple[str, Callable[[PdfFormat], object]], ...] = (
    ("name", lambda pf: pf.name),
    ("institution", lambda pf: pf.institution_name),
    ("routing", lambda pf: pf.routing),
    ("front-end", lambda pf: pf.front_end),
    ("version", lambda pf: pf.version),
    ("used", lambda pf: pf.times_used),
    (
        "last used",
        lambda pf: (
            pf.last_used_at.date().isoformat()
            if pf.last_used_at is not None
            else "\u2014"
        ),
    ),
)

_PDF_FORMAT_DEFAULT = ("name", "institution", "routing", "last used")
"""Which format, whose statements it reads, what it routes to, and whether it
is still in use. The front end, version, and use count are provenance for a
format that misbehaves, and follow under `--wide`."""


@formats_app.command("list")
def formats_list(
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,
    wide: bool = wide_option,
    no_pager: bool = no_pager_option,
    # _type shadows the builtin `type` — Typer CLI name remains --type (A001).
    _type: _FormatTypeFilter = typer.Option(
        _FormatTypeFilter.all,
        "--type",
        help=(
            "Filter by format type: tabular (CSV/Excel/etc.), pdf, or all (default). "
            "JSON output uses a uniform list; each row carries a 'type' field. "
            "Example: --type=pdf"
        ),
    ),
) -> None:
    """List all formats (built-in and user-saved).

    Displays format name, institution, sign convention, date format, and
    source for tabular formats, and name, institution, routing, and last-used
    for PDF formats. ``--wide`` adds the PDF front-end, version, and use count.

    Example:
        moneybin import formats list
        moneybin import formats list --type=pdf
        moneybin import formats list --type=tabular --output json
    """
    from moneybin.database import get_database
    from moneybin.services.import_service import ImportService

    try:
        with get_database(read_only=True) as db:
            all_formats, builtin, pdf_formats = ImportService(db).list_formats()
    except Exception:  # DB may not exist yet; show built-in / empty PDF
        all_formats, builtin = _load_all_formats(None)
        pdf_formats = _load_pdf_formats(None)

    show_tabular = _type in (_FormatTypeFilter.tabular, _FormatTypeFilter.all)
    show_pdf = _type in (_FormatTypeFilter.pdf, _FormatTypeFilter.all)

    from moneybin.adapters.imports_adapters import (
        pdf_format_row,
        tabular_format_row,
    )
    from moneybin.cli.output import render_or_json
    from moneybin.privacy.payloads.imports import (
        ImportFormatEntry,
        ImportFormatsPayload,
    )
    from moneybin.protocol.envelope import build_envelope

    # One list with a 'type' discriminator per row — `--type` narrows it,
    # and an agent filters the unnarrowed answer with
    # jq '.data.formats | map(select(.type == "pdf"))'.
    rows: list[ImportFormatEntry] = []
    if show_tabular:
        rows.extend(
            tabular_format_row(fmt, builtin=builtin)
            for fmt in sorted(all_formats.values(), key=lambda f: f.name)
        )
    if show_pdf:
        rows.extend(pdf_format_row(pf) for pf in pdf_formats)
    render_or_json(
        build_envelope(data=ImportFormatsPayload(formats=rows)),
        output,
        cli_actor="import_formats_list",
    )
    if output == OutputFormat.JSON:
        return

    policy = get_terminal_policy(no_pager=no_pager)
    parts: list[object] = []
    if show_tabular and all_formats:
        tabular_rows = [
            (
                fmt.name,
                fmt.institution_name,
                fmt.sign_convention,
                fmt.date_format,
                "user" if fmt.name not in builtin else "builtin",
            )
            for fmt in sorted(all_formats.values(), key=lambda f: f.name)
        ]
        parts.extend((
            build_summary([("Tabular formats", len(tabular_rows))]),
            build_rows(
                ["name", "institution", "sign convention", "date format", "source"],
                tabular_rows,
                terminal=policy,
            ),
        ))
    if show_pdf and pdf_formats:
        pdf_view = column_view(
            _PDF_FORMAT_COLUMNS, pdf_formats, default=_PDF_FORMAT_DEFAULT, wide=wide
        )
        parts.extend((
            build_summary([("PDF formats", len(pdf_formats))]),
            build_rows(
                pdf_view.names,
                pdf_view.rows,
                numeric=("version", "used"),
                grouped=("used",),
                total_columns=pdf_view.total,
                terminal=policy,
            ),
        ))
    if not parts:
        selected = _type.value
        parts.append(
            build_summary([
                ("Result", f"No {selected} import formats found."),
                (
                    "Next",
                    "Import a file to save a detected format, or use built-in formats.",
                ),
            ])
        )
    else:
        parts.append(
            build_summary([
                (
                    "Next",
                    "Use 'moneybin import formats show <name>' to inspect one format.",
                )
            ])
        )
    emit_human_result(
        compose_human_result(parts), policy=policy, finite_read=True, no_pager=no_pager
    )


@formats_app.command("show")
def formats_show(
    name: str = typer.Argument(..., help="Format name to show"),
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,  # show has no info chatter; only data lines
    no_pager: bool = no_pager_option,
) -> None:
    """Show details for a specific format.

    Displays the full configuration for a built-in or user-saved format,
    including column mappings, detection signature, and format options.
    If the name does not match a tabular format, the command falls through
    to the PDF format namespace before reporting not-found.

    Example:
        moneybin import formats show tiller
        moneybin import formats show chase_a1b2c3d4e5f6
    """
    from moneybin.database import get_database
    from moneybin.privacy.payloads.imports import (
        ImportPdfFormatDetail,
    )
    from moneybin.services.import_service import ImportService

    try:
        with get_database(read_only=True) as db:
            all_formats, _, pdf_formats_list = ImportService(db).list_formats()
    except Exception:  # DB may not exist yet; show built-in / empty PDF
        all_formats, _ = _load_all_formats(None)
        pdf_formats_list = _load_pdf_formats(None)

    fmt = all_formats.get(name)

    # Fall through to PDF namespace if name not in tabular formats.
    pdf_fmt = next((pf for pf in pdf_formats_list if pf.name == name), None)

    if fmt is None and pdf_fmt is None:
        tabular_names = sorted(all_formats.keys())
        pdf_names = sorted(pf.name for pf in pdf_formats_list)
        all_names = tabular_names + pdf_names
        available = ", ".join(all_names) or "(none)"
        # Raised rather than emitted: `handle_cli_errors` owns both the JSON
        # error envelope and the text ❌/💡 pair, so the two branches cannot
        # drift and the JSON failure gets the audit row every other one gets.
        # `ImportPdfFormatDetail` of the two payloads this command can return:
        # it is the stricter tier, so a not-found row that names neither
        # over-declares rather than under-.
        with handle_cli_errors(
            cli_actor="import_formats_show", payload_type=ImportPdfFormatDetail
        ):
            raise UserError(
                f"Format not found: {name!r}",
                code=error_codes.IMPORT_SAVED_FORMAT_NOT_FOUND,
                hint=f"Available formats: {available}",
            )

    # ---- Tabular format ----
    if fmt is not None:
        from moneybin.adapters.imports_adapters import (
            tabular_format_detail,
        )
        from moneybin.cli.output import render_or_json
        from moneybin.protocol.envelope import build_envelope

        render_or_json(
            # One format is one row. Stated rather than inferred: the
            # payload's `header_signature` is a list of column names, and
            # with `skip_trailing_patterns` unset it is the only list on
            # the payload, so the sole-collection rule would count the
            # signature's columns — 9, 8 and 11 for the shipped formats.
            build_envelope(data=tabular_format_detail(fmt), returned_count=1),
            output,
            cli_actor="import_formats_show",
        )
        if output == OutputFormat.JSON:
            return

        pairs = [
            ("Format", fmt.name),
            ("Institution", fmt.institution_name),
            ("File type", str(fmt.file_type)),
            ("Delimiter", repr(fmt.delimiter) if fmt.delimiter else "not set"),
            ("Encoding", str(fmt.encoding)),
            ("Skip rows", fmt.skip_rows),
            ("Sheet", str(fmt.sheet or "not set")),
            ("Sign convention", str(fmt.sign_convention)),
            ("Date format", str(fmt.date_format)),
            ("Number format", str(fmt.number_format)),
            ("Multi-account", str(fmt.multi_account)),
            ("Header signature", ", ".join(fmt.header_signature)),
            ("Skip trailing patterns", ", ".join(fmt.skip_trailing_patterns or ())),
            (
                "Next",
                "Use this name with 'moneybin import files <path> --format <name>'.",
            ),
        ]
        emit_human_result(
            compose_human_result((
                build_summary(pairs, title="Import format"),
                build_summary([("Field mapping", f"{len(fmt.field_mapping)} fields")]),
                build_rows(
                    ["field", "source column"],
                    list(fmt.field_mapping.items()),
                    terminal=get_terminal_policy(no_pager=no_pager),
                ),
            )),
            policy=get_terminal_policy(no_pager=no_pager),
            finite_read=True,
            no_pager=no_pager,
        )
        return

    # ---- PDF format ----
    # pdf_fmt is not None — if both were None we raised above; only PDF path remains.
    if pdf_fmt is None:  # pragma: no cover — defensive; unreachable by logic above
        raise RuntimeError("pdf_fmt is None after not-found guard — logic error")
    last_used = (
        pdf_fmt.last_used_at.date().isoformat()
        if pdf_fmt.last_used_at is not None
        else None
    )
    from moneybin.adapters.imports_adapters import pdf_format_detail
    from moneybin.cli.output import render_or_json
    from moneybin.protocol.envelope import build_envelope

    render_or_json(
        # One format is one row, stated for the same reason as the tabular
        # branch above: this payload carries no list today, so the rule
        # happens to agree, and a field added later must not change it.
        build_envelope(data=pdf_format_detail(pdf_fmt), returned_count=1),
        output,
        cli_actor="import_formats_show",
    )
    if output == OutputFormat.JSON:
        return

    recipe = json.dumps(pdf_fmt.extraction_recipe, indent=2)
    emit_human_result(
        compose_human_result((
            build_summary(
                [
                    ("Format", pdf_fmt.name),
                    ("Type", "pdf"),
                    ("Institution", pdf_fmt.institution_name),
                    ("Document kind", pdf_fmt.document_kind),
                    ("Routing", pdf_fmt.routing),
                    ("Front-end", pdf_fmt.front_end),
                    ("Sign convention", str(pdf_fmt.sign_convention or "not set")),
                    ("Date format", str(pdf_fmt.date_format or "not set")),
                    ("Number format", pdf_fmt.number_format),
                    ("Version", str(pdf_fmt.version)),
                    ("Times used", pdf_fmt.times_used),
                    ("Last used", str(last_used or "never")),
                    ("Source", pdf_fmt.source),
                    (
                        "Next",
                        "Use this name with 'moneybin import files <path> --format <name>'.",
                    ),
                ],
                title="Import format",
            ),
            build_summary([("Extraction recipe", recipe)]),
        )),
        policy=get_terminal_policy(no_pager=no_pager),
        finite_read=True,
        no_pager=no_pager,
    )


@formats_app.command("delete")
def formats_delete(
    name: str = typer.Argument(..., help="Format name to delete"),
    yes: bool = typer.Option(False, "--yes", "-y", help="Skip confirmation"),
) -> None:
    """Delete a user-saved format.

    Removes a user-saved format from the database. Built-in formats cannot
    be deleted.

    Example:
        moneybin import formats delete my_custom_format
        moneybin import formats delete my_custom_format --yes
    """
    from moneybin import error_codes
    from moneybin.cli.utils import handle_cli_errors
    from moneybin.database import get_database
    from moneybin.errors import UserError
    from moneybin.extractors.tabular.formats import load_builtin_formats
    from moneybin.services.import_service import ImportService

    if name in load_builtin_formats():
        logger.error(
            format_cli_failure(f"{name!r} is a built-in format and cannot be deleted")
        )
        raise typer.Exit(1)

    with handle_cli_errors():
        with get_database(read_only=True) as db:
            reviewed_plan = ImportService(db).plan_saved_format_delete(name)

        if not yes:
            if not get_terminal_policy().interactive:
                raise UserError(
                    "Deleting a saved format needs explicit confirmation in a noninteractive session; re-run with --yes.",
                    code=error_codes.MUTATION_CONFIRMATION_REQUIRED,
                )
            confirmed = typer.confirm(f"Delete format {name!r}?")
            if not confirmed:
                _confirm_receipt(
                    "Format deletion cancelled",
                    [("Format", name), ("Result", "No format was deleted")],
                )
                raise typer.Exit(0)

        def verify(live_plan: object) -> None:
            if live_plan != reviewed_plan:
                raise UserError(
                    "Saved format changed after confirmation; review and retry.",
                    code=error_codes.MUTATION_CONFIRMATION_MISMATCH,
                )

        with get_database(read_only=False) as db:
            ImportService(db).delete_saved_format_confirmed(
                name,
                actor="cli",
                verify=verify,
            )

    _confirm_receipt("Format deleted", [("Format", name), ("Result", "Deleted")])


@app.command("status")
def import_status(
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,
    no_pager: bool = no_pager_option,
) -> None:
    """Show a summary of all imported data: row counts, date ranges, and sources.

    Queries raw tables in DuckDB to display what has been imported so far.

    Example:
        moneybin import status
    """
    from moneybin.cli.output import render_or_json
    from moneybin.cli.utils import handle_cli_errors
    from moneybin.config import get_settings
    from moneybin.database import get_database
    from moneybin.privacy.payloads.imports import (
        ImportRawSummaryPayload,
        ImportRawTableRow,
    )
    from moneybin.protocol.envelope import build_envelope
    from moneybin.services.import_service import ImportService

    db_path = get_settings().database.path

    if not db_path.exists():
        # Raised rather than echoed per branch: `handle_cli_errors` owns the ❌
        # line and the hint in text mode and the error envelope in JSON mode,
        # so the two cannot drift and the JSON failure gets the audit row every
        # other one gets. Both modes still exit non-zero, which is how a script
        # detects uninitialized state.
        with handle_cli_errors(
            cli_actor="import_status", payload_type=ImportRawSummaryPayload
        ):
            raise UserError(
                f"No MoneyBin database at {db_path}.",
                code=error_codes.INFRA_DATABASE_NOT_INITIALIZED,
                hint="Run 'moneybin import files <path>' to import data first.",
            )

    try:
        with handle_cli_errors():
            with get_database(read_only=True) as db:
                rows = ImportService(db).raw_data_summary()
    except Exception as e:  # surface connection errors generically
        logger.error(format_cli_failure(f"Could not open database: {e}"))
        raise typer.Exit(1) from e

    render_or_json(
        build_envelope(
            data=ImportRawSummaryPayload(
                database=str(db_path),
                tables=[
                    ImportRawTableRow(
                        schema=row.schema,
                        table=row.table,
                        rows=row.rows,
                        date_min=None if row.date_min is None else str(row.date_min),
                        date_max=None if row.date_max is None else str(row.date_max),
                    )
                    for row in rows
                ],
                exists=True,
            ),
        ),
        output,
        cli_actor="import_status",
    )
    if output == OutputFormat.JSON:
        return

    policy = get_terminal_policy(no_pager=no_pager)
    if not rows:
        parts = [
            build_summary(
                [
                    ("Result", "No imported data found."),
                    ("Next", "Run 'moneybin import files <path>' to import data."),
                ],
                title="Imported data summary",
            )
        ]
    else:
        parts = [
            build_summary(
                [
                    ("Database", str(db_path)),
                    ("Tables", len(rows)),
                    ("Records", f"{sum(row.rows for row in rows):,} rows"),
                ],
                title="Imported data summary",
            ),
            build_rows(
                ["table", "rows", "first date", "last date"],
                [
                    (
                        f"{row.schema}.{row.table}",
                        row.rows,
                        row.date_min or "-",
                        row.date_max or "-",
                    )
                    for row in rows
                ],
                numeric=("rows",),
                grouped=("rows",),
                terminal=policy,
            ),
        ]
    emit_human_result(
        compose_human_result(parts), policy=policy, finite_read=True, no_pager=no_pager
    )
