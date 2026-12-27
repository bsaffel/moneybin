"""`moneybin import inbox` — drain, list, and locate the watched inbox."""

from __future__ import annotations

import dataclasses
import shlex
from pathlib import Path
from typing import Any, cast

import typer

from moneybin import error_codes
from moneybin.cli.output import (
    OutputFormat,
    emit_human_result,
    no_pager_option,
    output_option,
    quiet_option,
)
from moneybin.cli.render import build_rows, build_summary, compose_human_result
from moneybin.services.inbox_service import InboxService, InboxSyncResult

app = typer.Typer(
    help="Drop files into the inbox and drain them into MoneyBin.",
    no_args_is_help=False,
)


def _minted_any(processed: list[dict[str, object]]) -> bool:
    """Whether the drain minted an account on any imported file.

    The rows are service-shaped ``dict[str, object]``, so the list is checked
    rather than assumed: a malformed entry must not raise on the drain's own
    success path.
    """
    for entry in processed:
        created = entry.get("accounts_created")
        if isinstance(created, list) and created:
            return True
    return False


def _created_account_blocks(item: dict[str, object]) -> list[object]:
    """One receipt block per account the drain minted for this file."""
    raw_created: Any = item.get("accounts_created")
    created: list[dict[str, str]] = (
        cast("list[dict[str, str]]", raw_created)
        if isinstance(raw_created, list)
        else []
    )
    return [
        build_summary(
            [
                ("Account", str(account.get("account_name", "-"))),
                ("Account ID", str(account.get("account_id", "-"))),
                (
                    "Recovery",
                    "Rename with moneybin accounts set <account> "
                    "--account-name <name>; inspect identity merges with "
                    "moneybin accounts links run.",
                ),
            ],
            title="Account created",
        )
        for account in created
    ]


def _drain_needs_attention(result: InboxSyncResult) -> bool:
    """Whether requested drain work remains failed, pending, or blocked."""
    return bool(
        result.failed
        or result.pending
        or result.transforms_error is not None
        or (result.refresh_steps is not None and result.refresh_steps.transform_blocked)
        or any(item.get("reason") == "inbox_busy" for item in result.skipped)
    )


def _copyable_recovery() -> object:
    """Direct readers to the complete recovery command below the receipt."""
    return build_summary([("Recovery", "Copy the complete command below.")])


def _recovery_command(path: object, arguments: str) -> str | None:
    """Build a shell command only when its exact path is terminal-safe to print."""
    target = str(path)
    if not target.isprintable():
        return None
    return f"moneybin import confirm {shlex.quote(target)} {arguments}"


def _add_recovery_command(
    parts: list[object],
    recovery_commands: list[str],
    *,
    path: object,
    arguments: str,
) -> None:
    """Append a copyable command or explain why an unsafe path has none."""
    command = _recovery_command(path, arguments)
    if command is not None:
        parts.append(_copyable_recovery())
        recovery_commands.append(command)
        return
    parts.append(_manual_recovery())


def _manual_recovery() -> object:
    """Why a path with control characters gets no printed command."""
    return build_summary(
        [
            (
                "Recovery",
                "The pending path contains terminal control characters, so no "
                "shell command was printed. For scripted drains, use moneybin "
                "import inbox --output json and preserve pending[].moved_to in "
                "tooling that keeps the exact path.",
            )
        ],
        title="Manual recovery required",
    )


def _sync_text_result(
    result: InboxSyncResult, recovery_commands: list[str], inbox_root: Path
) -> object:
    """Build one complete, unpaged receipt for an inbox drain."""
    processed = result.processed
    failed = result.failed
    pending = result.pending
    skipped = result.skipped

    busy = any(item.get("reason") == "inbox_busy" for item in skipped)
    repeats = [i for i in processed if i.get("outcome") == "already_imported"]
    parts: list[object] = [
        build_summary(
            [
                ("Imported", len(processed) - len(repeats)),
                *([("Already imported", len(repeats))] if repeats else []),
                ("Failed", len(failed)),
                ("Pending confirmation", len(pending)),
                ("Skipped", len(skipped)),
                ("Ignored", len(result.ignored)),
            ],
            title="Inbox drain needs attention"
            if _drain_needs_attention(result)
            else "Inbox drain complete",
        )
    ]
    if busy:
        parts.append(
            build_summary(
                [
                    (
                        "Status",
                        "Another sync is in progress; no inbox files were drained.",
                    )
                ],
                title="Blocked",
            )
        )

    # Deferred: import_cmd imports this module at its own module level, so a
    # top-level import here would close the cycle. Reused rather than re-rendered
    # because one wrong-account recovery hint is hard enough to keep correct.
    from moneybin.cli.commands.import_cmd import (
        _sign_recovery_commands,  # pyright: ignore[reportPrivateUsage]  # one sign rendering per surface
        format_account_candidate,
    )
    from moneybin.cli.utils import terminal_safe_line
    from moneybin.services.import_confirmation import (
        files_waiting_sentence,
        group_sign_questions,
    )
    from moneybin.services.import_request import ImportRequest

    for item in processed:
        if item in repeats:
            parts.append(
                build_summary(
                    [
                        ("File", str(item["filename"])),
                        ("Outcome", "Already imported, nothing to do"),
                    ],
                    title="Repeated file",
                )
            )
            continue
        count = item.get("row_count", item.get("transactions", 0))
        parts.append(
            build_summary(
                [
                    ("File", str(item["filename"])),
                    (
                        "Outcome",
                        f"Kept {count} table rows"
                        if item.get("row_kind") == "table_rows"
                        else f"Imported {count} transactions",
                    ),
                ],
                title="Imported file",
            )
        )
        parts.extend(_created_account_blocks(item))
    for item in failed:
        pairs = [
            ("File", str(item["filename"])),
            ("Outcome", f"Failed ({item['error_code']})"),
        ]
        # A balances-only file did load something; say what.
        if item["error_code"] == "no_transactions_balances_loaded":
            pairs.append(("Detail", str(item.get("message", ""))))
        if "sidecar" in item:
            pairs.append(("Recovery", f"Inspect {item['sidecar']}"))
        parts.append(build_summary(pairs, title="Failed file"))
        parts.extend(_created_account_blocks(item))
    # A sign question is asked once, under the first file waiting on it.
    groups = group_sign_questions(pending)
    sign_groups = {group[0]: group for group in groups}
    first_asking = {i: str(pending[g[0]]["filename"]) for g in groups for i in g[1:]}
    for index, item in enumerate(pending):
        moved_to = item.get("moved_to", item["filename"])
        tier = item.get("tier", "unknown")
        reason = item.get("reason", "")
        pairs = [
            ("File", str(item["filename"])),
            ("Outcome", f"Pending confirmation (tier={tier})"),
        ]
        if "sidecar" in item:
            pairs.append(("Pending record", str(item["sidecar"])))
        parts.append(build_summary(pairs, title="Needs confirmation"))
        if reason == "account_confirmation":
            subfolder_hint = (
                "; or move the file into inbox/<account-slug>/ and re-sync"
                if item.get("channel") == "tabular"
                else ""
            )
            parts.extend([
                build_summary(
                    [
                        (
                            "Binding",
                            "@N is the proposal ref below; =<account> adopts an "
                            f"existing account, =new mints one{subfolder_hint}. "
                            "To name a new one, add --account-meta "
                            "'@N:account_name=<name>'.",
                        ),
                    ],
                    title="Account identity needed",
                ),
            ])
            _add_recovery_command(
                parts,
                recovery_commands,
                path=moved_to,
                arguments="--accept --account-binding @N=<account|new>",
            )
            raw_props: Any = item.get("account_proposals")
            proposals: list[Any] = raw_props if isinstance(raw_props, list) else []
            for proposal in proposals:
                parts.append(
                    build_summary(
                        [
                            ("Proposal", str(proposal.get("proposal_ref", ""))),
                            (
                                "Account key",
                                str(proposal.get("source_account_key", "<account>")),
                            ),
                            (
                                "Suggested name",
                                str(proposal.get("suggested_name", "")),
                            ),
                        ],
                        title="Account proposal",
                    )
                )
                raw_cands: Any = proposal.get("candidates")
                candidates: list[Any] = raw_cands if isinstance(raw_cands, list) else []
                for candidate in candidates:
                    parts.append(
                        build_summary(
                            [("Candidate", format_account_candidate(candidate))],
                            title="Candidate account",
                        )
                    )
        elif reason == "sign_convention":
            if (group := sign_groups.get(index)) is None:
                parts.append(
                    build_summary(
                        [
                            (
                                "Question",
                                f"Same as {terminal_safe_line(first_asking[index])}",
                            )
                        ],
                        title="Sign convention needs a decision",
                    )
                )
                continue
            # A file that could not be moved is still under inbox/.
            path = str(inbox_root / str(item.get("moved_to") or f"inbox/{moved_to}"))
            prior = item.get("sign_prior_convention")
            proposed = item.get("sign_convention")
            # A title renders only above at least one pair.
            question = files_waiting_sentence(len(group), in_inbox=True) or (
                "Which sign convention does this statement use?"
            )
            parts.append(
                build_summary(
                    [("Question", question)],
                    title="Sign convention needs a decision",
                )
            )
            if path.isprintable():
                parts.append(_copyable_recovery())
                recovery_commands.extend(
                    _sign_recovery_commands(
                        path,
                        ImportRequest(),
                        channel=str(item.get("channel")),
                        proposed_sign=proposed if isinstance(proposed, str) else None,
                        prior_sign=prior if isinstance(prior, str) else None,
                    )
                )
            else:
                parts.append(_manual_recovery())
        elif reason == "header_position_ambiguous":
            raw_rows: Any = item.get("header_position_ambiguous_rows")
            rows: list[dict[str, str]] = (
                cast("list[dict[str, str]]", raw_rows)
                if isinstance(raw_rows, list)
                else []
            )
            if rows:
                parts.append(
                    build_rows(
                        list(rows[0]),
                        [[row.get(column, "") for column in rows[0]] for row in rows],
                    )
                )
            parts.extend([
                build_summary([], title="Header position needs confirmation"),
            ])
            _add_recovery_command(
                parts, recovery_commands, path=moved_to, arguments="--accept"
            )
        elif tier != "low":
            parts.extend([
                build_summary([], title="Confirm import"),
            ])
            _add_recovery_command(
                parts, recovery_commands, path=moved_to, arguments="--accept"
            )
        else:
            parts.extend([
                build_summary(
                    [("Why", "Low-confidence detection; --accept would be rejected.")],
                    title="Mapping needed",
                ),
            ])
            _add_recovery_command(
                parts,
                recovery_commands,
                path=moved_to,
                arguments="--mapping field=column",
            )

    for entries in (skipped, result.ignored):
        if entries:
            parts.append(
                build_rows(
                    ["File", "Reason"],
                    [
                        (str(item.get("filename", "-")), str(item.get("reason", "-")))
                        for item in entries
                    ],
                )
            )

    if result.transforms_error is not None:
        parts.append(
            build_summary(
                [
                    (
                        "Imported files" if processed else "Loaded data",
                        "were saved before the derived-data refresh failed."
                        if processed
                        else "was saved before the derived-data refresh failed.",
                    ),
                    (
                        "Remaining work",
                        "Run moneybin transform plan to inspect the failure.",
                    ),
                ],
                title="Derived data may be stale",
            )
        )
    return compose_human_result(parts)


@app.callback(invoke_without_command=True)
def inbox_default(
    ctx: typer.Context,
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,  # drain emits only receipt data and disclosures
) -> None:
    """Default action: drain the inbox."""
    if ctx.invoked_subcommand is not None:
        return
    from moneybin.cli.utils import handle_cli_errors
    from moneybin.config import get_settings
    from moneybin.database import get_database

    try:
        with handle_cli_errors(cli_actor="inbox_default"):
            with get_database(read_only=False) as db:
                service = InboxService(db=db, settings=get_settings())
                result = service.sync()
    except KeyboardInterrupt:
        if output == OutputFormat.JSON:
            from moneybin.cli.utils import emit_json_failure
            from moneybin.errors import UserError

            emit_json_failure(
                UserError(
                    "Inbox drain cancelled; saved scope is unknown",
                    code=error_codes.IMPORT_INTERRUPTED,
                    hint="Run 'moneybin import inbox list' to inspect remaining files.",
                    details={"outcome": "cancelled", "saved_scope": "unknown"},
                ),
                cli_actor="inbox_default",
            )
        else:
            from moneybin.cli.utils import get_terminal_policy

            emit_human_result(
                compose_human_result([
                    build_summary(
                        [
                            ("Saved state", "Saved scope is unknown."),
                            ("Next step", "`moneybin import inbox list`"),
                        ],
                        title="Inbox drain cancelled",
                    )
                ]),
                policy=get_terminal_policy(),
                finite_read=False,
                receipt=True,
            )
        raise typer.Exit(130) from None

    # Ahead of both output branches: -q drops informational output and the JSON
    # branch returns before ever reaching the text path, but a reversal of the
    # user's own decision is neither. The drain is the least supervised surface
    # reaching the reconciliation, so this is the one it can least afford to
    # swallow — and --output json is the mode an unattended caller actually uses.
    from moneybin.adapters.refresh_adapters import (
        refresh_investment_hints,
        refresh_step_actions,
        refresh_steps_fields,
    )
    from moneybin.cli.utils import (
        warn_refresh_steps,
        warn_transfers_retired,
    )
    from moneybin.matching.reconciliation import (
        RETIRED_SIDES_COLLAPSED,
    )

    warn_transfers_retired(result.transfers_retired, cause=RETIRED_SIDES_COLLAPSED)
    # Ahead of both branches for the same reason, and with the same argument
    # about supervision: the drain reached the network on the user's behalf.
    warn_refresh_steps(result.refresh_steps)

    if output == OutputFormat.JSON:
        from moneybin.cli.output import render_or_json
        from moneybin.protocol.envelope import build_envelope

        # Pending entries carry detector proposals — account pick-lists whose
        # candidates include account display names (DESCRIPTION/medium). The
        # CLI has no privacy middleware, so the envelope's declared tier is the
        # only sensitivity signal a JSON consumer sees; declare medium when any
        # pending entry exists (mirrors the MCP import_files rule).
        #
        # A drain that minted an account is medium for the same reason, with
        # nothing pending to raise the tier on its behalf: accounts_created[]
        # .account_name is USER_NOTE. It is counted here rather than derived
        # because the payload below is dataclasses.asdict output — a bare dict,
        # so render_or_json's walk never reaches the annotation and the low
        # fallback would stand in the privacy audit record. A failed entry's
        # message and suggestion are declared descriptions (medium) too.
        sensitivity = (
            "medium"
            if result.pending or result.failed or _minted_any(result.processed)
            else "low"
        )
        # An account gate outranks that: account_proposals[].source_account_key
        # is ACCOUNT_IDENTIFIER — on OFX the <ACCTID> the institution issued —
        # so reading this row for its display names alone under-declares it by
        # two tiers. The asdict payload is a bare dict, so nothing downstream
        # can re-derive either the tier or the audited classes; MCP's typed
        # ImportInboxSyncPayload calls the same bytes critical, and the surfaces must agree (cli.md). Derived from the
        # declarations rather than restated, so they move together.
        classes_returned: list[str] | None = None
        if any(p.get("account_proposals") for p in result.pending):
            from moneybin.privacy.classification import classify
            from moneybin.privacy.payloads.imports import ImportConfirmationPayload

            # The shared classification primitive the audit path uses, rather
            # than a second inline derivation beside it.
            classification = classify(ImportConfirmationPayload)
            sensitivity = classification.sensitivity
            classes_returned = classification.classes_returned
        payload = dataclasses.asdict(result)
        # Flattened out of the nested field `asdict` produced, so these read
        # exactly as every other surface spells them. The carrier is internal
        # transport; the envelope is the public contract.
        payload.pop("refresh_steps", None)
        payload.update(refresh_steps_fields(result.refresh_steps))
        render_or_json(
            build_envelope(
                data=payload,
                sensitivity=sensitivity,
                actions=refresh_investment_hints(result.refresh_steps),
                recovery_actions=refresh_step_actions(
                    result.refresh_steps,
                    apply_failed=result.transforms_error is not None,
                )
                or None,
            ),
            output,
            cli_actor="inbox_default",
            classes_returned=classes_returned,
        )
        if _drain_needs_attention(result):
            raise typer.Exit(1)
        return
    from moneybin.cli.utils import get_terminal_policy

    recovery_commands: list[str] = []
    emit_human_result(
        _sync_text_result(result, recovery_commands, service.root),
        policy=get_terminal_policy(),
        finite_read=False,
        receipt=True,
    )
    for command in recovery_commands:
        typer.echo(command)
    if _drain_needs_attention(result):
        raise typer.Exit(1)


@app.command("list")
def inbox_list(
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,  # the requested inventory remains visible
    no_pager: bool = no_pager_option,
) -> None:
    """Show what a sync would do, without moving anything."""
    from moneybin.cli.utils import handle_cli_errors

    with handle_cli_errors(cli_actor="inbox_list"):
        result = InboxService.for_active_profile_no_db().enumerate()

    from moneybin.cli.output import render_or_json
    from moneybin.protocol.envelope import build_envelope

    render_or_json(
        build_envelope(data=dataclasses.asdict(result), sensitivity="low"),
        output,
        cli_actor="inbox_list",
    )
    if output == OutputFormat.JSON:
        return
    from moneybin.cli.utils import get_terminal_policy

    parts: list[object] = [
        build_summary(
            [
                ("Would process", len(result.would_process)),
                ("Ignored", len(result.ignored)),
            ],
            title="Inbox preview",
        )
    ]
    if result.would_process:
        parts.append(
            build_rows(
                ["File", "Account hint"],
                [
                    (str(item["filename"]), str(item.get("account_hint", "-")))
                    for item in result.would_process
                ],
            )
        )
    else:
        parts.append(
            build_summary(
                [("Result", "No files are waiting. Next: moneybin import inbox path")],
                title="Inbox empty",
            )
        )
    if result.ignored:
        parts.append(
            build_rows(
                ["File", "Reason"],
                [
                    (str(item.get("filename", "-")), str(item.get("reason", "-")))
                    for item in result.ignored
                ],
            )
        )
    emit_human_result(
        compose_human_result(parts),
        policy=get_terminal_policy(no_pager=no_pager),
        finite_read=True,
        no_pager=no_pager,
    )


@app.command("path")
def inbox_path(
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,
) -> None:
    """Print the active profile's inbox parent directory."""
    from moneybin.cli.utils import handle_cli_errors

    with handle_cli_errors(cli_actor="inbox_path"):
        service = InboxService.for_active_profile_no_db()
        # Materialize the layout so users can immediately copy files into
        # `$(moneybin import inbox path)/inbox/...` on a fresh profile.
        service.ensure_layout()

    from moneybin.cli.output import render_or_json
    from moneybin.protocol.envelope import build_envelope

    render_or_json(
        build_envelope(
            data={"path": str(service.root), "inbox": str(service.inbox_dir)},
            sensitivity="low",
        ),
        output,
        cli_actor="inbox_path",
    )
    if output == OutputFormat.JSON:
        return
    typer.echo(str(service.root))
