"""Data synchronization commands for MoneyBin CLI."""

import logging
import re
import webbrowser
from collections.abc import Callable, Generator, Sequence
from contextlib import contextmanager
from typing import TYPE_CHECKING

import typer

from moneybin import error_codes
from moneybin.adapters.sync_adapters import (
    sync_account_label,
    sync_link_status_actions,
    sync_repair_actions,
)
from moneybin.cli.output import (
    OutputFormat,
    emit_human_result,
    no_pager_option,
    output_option,
    quiet_option,
    render_or_json,
    wide_option,
)
from moneybin.cli.progress import operation_progress
from moneybin.cli.render import (
    build_rows,
    build_summary,
    column_view,
    compose_human_result,
    render_note,
    render_rows,
    render_summary,
)
from moneybin.cli.terminal import TerminalPolicy
from moneybin.cli.utils import (
    emit_json_failure,
    format_cli_attention,
    get_terminal_policy,
    handle_cli_errors,
    parse_cli_date,
    terminal_safe_text,
    warn_refresh_steps,
    warn_transfers_retired,
)
from moneybin.connectors.sync_models import (
    ConnectedInstitution,
    LinkInitiateResponse,
    PullResult,
)
from moneybin.errors import UserError
from moneybin.matching.reconciliation import RETIRED_SIDES_COLLAPSED
from moneybin.progress import ProgressEvent

from .stubs import _not_implemented

if TYPE_CHECKING:
    from moneybin.connectors.sync_encryption_models import LocalKeyReadiness
    from moneybin.connectors.sync_models import SyncConnectionView
    from moneybin.secrets import ScheduledSecretAddressing
    from moneybin.services.sync_key_service import KeyInteraction, SyncKeyService
    from moneybin.services.sync_schedule import ScheduleResult, SyncScheduleService
    from moneybin.services.sync_service import SyncPurgePlan

app = typer.Typer(
    help="Sync financial data from external services",
    no_args_is_help=True,
)
key_app = typer.Typer(
    help="Manage local sync recipient and recovery keys",
    no_args_is_help=True,
)
app.add_typer(key_app, name="key", hidden=True)
logger = logging.getLogger(__name__)


def _sync_pull_has_incomplete_work(result: PullResult) -> bool:
    """Whether the receipt must not describe the requested pull as complete."""
    return not result.complete


def _render_sync_pull_receipt(
    result: PullResult,
    *,
    terminal: TerminalPolicy,
    title: str | None = None,
) -> None:
    """Render the human result from the service's already-established facts."""
    completed = [inst for inst in result.institutions if inst.status == "completed"]
    failed = [inst for inst in result.institutions if inst.status == "failed"]
    incomplete = _sync_pull_has_incomplete_work(result)
    if title is None:
        if incomplete and completed:
            title = f"{terminal.symbols.attention} Sync partially completed"
        elif incomplete:
            title = f"{terminal.symbols.attention} Sync ingested; work remains"
        else:
            title = f"{terminal.symbols.success} Sync complete"
    typer.echo(title)
    render_summary([
        ("Ingestion", result.ingestion_state),
        ("Acknowledgement", result.ack_state),
        ("Local setup", result.setup_state),
        ("Refresh", result.refresh_state),
    ])
    for action in sync_repair_actions(result, cli=True):
        typer.echo(action)

    institution_word = "institution" if len(completed) == 1 else "institutions"
    render_summary([
        (
            "Loaded",
            f"{result.transactions_loaded:,} transactions loaded from "
            f"{len(completed):,} {institution_word}",
        )
    ])
    render_rows(
        ["Institution", "Transactions", "Status"],
        [
            (
                inst.institution_name or "Unnamed institution",
                inst.transaction_count
                if inst.transaction_count is not None
                else "Unknown",
                inst.status,
            )
            for inst in result.institutions
        ],
        numeric=["Transactions"],
        terminal=terminal,
    )

    changes: list[tuple[str, str]] = []
    if result.transactions_removed:
        changes.append((
            "Removed",
            f"{result.transactions_removed:,} stale transactions",
        ))
    for count, label in (
        (result.securities_loaded, "securities new or updated"),
        (result.investment_transactions_loaded, "investment transactions"),
        (result.holdings_loaded, "holdings added, removed, or revalued"),
        (result.security_prices_loaded, "new price closes"),
    ):
        if count:
            changes.append(("Changed", f"{count:,} {label}"))
    if result.opening_bootstrap_rows:
        changes.append((
            "Opening lots",
            f"{result.opening_bootstrap_rows:,} cumulative lots seeded for "
            "pre-window positions",
        ))
    if changes:
        render_summary(changes, title="Other changes")

    attention: list[tuple[str, str]] = []
    for inst in failed:
        detail = inst.error or inst.error_code or "refresh failed"
        attention.append((inst.institution_name or "Unnamed institution", detail))
        attention.append((
            "Remaining data",
            f"{inst.institution_name or 'This institution'} was not refreshed; "
            "previously available data may be stale",
        ))
    if result.transforms_error:
        attention.append(("Refresh", f"did not finish: {result.transforms_error}"))
        attention.append((
            "Derived data",
            "Core tables and reports may still reflect data before this pull",
        ))
    if result.security_resolution_error:
        attention.append((
            "Investment identity",
            f"did not finish: {result.security_resolution_error}",
        ))
        attention.append((
            "Investment data",
            "Investment transactions from this pull are not attributed to securities; "
            "cost basis may be incomplete",
        ))
    if result.refresh_steps is not None and result.refresh_steps.has_failure:
        attention.append((
            "Post-load refresh",
            "One or more requested stages did not finish",
        ))
        attention.append((
            "Derived results",
            "Derived matching, categorization, identity, or exchange-rate results "
            "may be incomplete",
        ))
    awaiting_identity = result.security_resolution.get(
        "proposed", 0
    ) + result.security_resolution.get("pending", 0)
    if awaiting_identity:
        attention.append((
            "Needs review",
            f"{awaiting_identity:,} securities awaiting identity review",
        ))
    if result.investment_source_overlap_accounts:
        n = len(result.investment_source_overlap_accounts)
        attention.append((
            "Investment sources",
            f"{n:,} account{'s' if n != 1 else ''} {'have' if n != 1 else 'has'} "
            "both manual and Plaid history",
        ))
    if attention:
        render_summary(attention, title="! Needs attention")
    if _sync_pull_has_incomplete_work(result):
        typer.echo("Loaded transactions were saved.")
    if failed:
        typer.echo(f"{terminal.symbols.action} moneybin sync status")
    if result.transforms_error:
        typer.echo(f"{terminal.symbols.action} moneybin transform apply")
    if result.security_resolution_error:
        typer.echo(f"{terminal.symbols.action} moneybin sync pull")
    if awaiting_identity:
        typer.echo(
            f"{terminal.symbols.action} moneybin review list --type security-links"
        )
    if result.investment_source_overlap_accounts:
        typer.echo(f"{terminal.symbols.action} moneybin system doctor")


def _build_sync_client(*, profile_id: str | None = None):
    """Construct a SyncClient from current settings. Extracted for test mocking."""
    from moneybin.services.sync_server_address import build_sync_client

    return (
        build_sync_client(profile_id=profile_id)
        if profile_id is not None
        else build_sync_client()
    )


def _emit_sync_receipt(title: str, pairs: Sequence[tuple[str, str | int]]) -> None:
    """Render an outcome-first, unpaged receipt for one sync mutation."""
    emit_human_result(
        compose_human_result([build_summary(pairs, title=title)]),
        policy=get_terminal_policy(),
        finite_read=False,
        receipt=True,
    )


def _validate_scheduled_pull_binding(
    profile_id: str | None, revision: str | None
) -> "ScheduledSecretAddressing | None":
    if profile_id is None and revision is None:
        return
    from moneybin.services.sync_schedule_native import schedule_error

    if profile_id is None or revision is None:
        raise schedule_error("Scheduled pull binding is incomplete.")
    return _build_schedule_service().validate_pull_binding(
        profile_id=profile_id, revision=revision
    )


@contextmanager
def _build_sync_service(
    *,
    local_only: bool = False,
    scheduled_profile_id: str | None = None,
    scheduled_revision: str | None = None,
):
    """Yield a SyncService with an active Database connection (per ADR-010)."""
    from moneybin.config import get_settings
    from moneybin.database import get_database
    from moneybin.extractors.plaid import PlaidExtractor
    from moneybin.services.sync_service import SyncService
    from moneybin.utils.user_config import get_or_create_profile_id

    def validate() -> None:
        _validate_scheduled_pull_binding(scheduled_profile_id, scheduled_revision)

    validate()
    client = (
        None
        if local_only
        else (
            _build_sync_client(profile_id=scheduled_profile_id)
            if scheduled_profile_id is not None
            else _build_sync_client()
        )
    )
    consumer_id = (
        get_or_create_profile_id(get_settings().profile_dir) if local_only else None
    )
    validate()
    with get_database(read_only=False) as db:
        validate()
        loader = PlaidExtractor(db)
        yield SyncService(client=client, db=db, loader=loader, consumer_id=consumer_id)


@app.command("login")
def sync_login(
    no_browser: bool = typer.Option(
        False, "--no-browser", help="Print URL only; don't try to open a browser."
    ),
    server: str | None = typer.Option(
        None,
        "--server",
        help=(
            "Address of your moneybin-sync server, e.g. https://sync.example.com. "
            "Saved to the active profile once the server answers; needed only "
            "the first time or to change servers."
        ),
    ),
) -> None:
    """Authenticate with moneybin-sync via Device Authorization Flow."""
    pairs = [("Outcome", "Logged in")]
    with handle_cli_errors():
        from moneybin.services import sync_server_address

        client = None
        if server is None:
            try:
                client = _build_sync_client()
            except UserError as e:
                if (
                    e.code != error_codes.SYNC_SERVER_NOT_CONFIGURED
                    or not get_terminal_policy().interactive
                ):
                    raise
                server = typer.prompt(
                    "Sync server address",
                    default=sync_server_address.SUGGESTED_SERVER_URL,
                    err=True,
                )
        if client is not None:
            client.login(open_browser=not no_browser)
        elif server is not None:
            plan = sync_server_address.plan_server_address(server)
            if plan.unencrypted and plan.change != "unchanged":
                render_note(
                    f"The connection to {plan.url} is not encrypted. "
                    "Use https unless the server is on a network you trust.",
                    warn=True,
                )
            start = sync_server_address.start_login(plan)
            start.client.login(open_browser=not no_browser, challenge=start.challenge)
            if start.outcome != "unchanged":
                pairs.append(("Server", f"{plan.url} ({start.outcome})"))
    _emit_sync_receipt("Login complete", pairs)


@app.command("logout")
def sync_logout() -> None:
    """Clear stored JWTs and any in-progress device authorization sessions."""
    from moneybin.connectors.sync_auth import SyncAuthService

    with handle_cli_errors():
        client = _build_sync_client()
        SyncAuthService(client=client).logout()
    _emit_sync_receipt("Logout complete", [("Outcome", "Logged out")])


def _surface_link(initiate: LinkInitiateResponse, *, open_browser: bool) -> None:
    """Print the browser link URL to stderr and optionally open the browser.

    Always prints to stderr so headless users can copy the URL even when
    `webbrowser.open()` falsely reports success (common on Linux without a
    display server). Called by SyncService.link via the on_initiate hook
    before it begins polling.
    """
    typer.echo(
        f"{get_terminal_policy().symbols.action} To complete authentication, open this URL:",
        err=True,
    )
    typer.echo(f"   {initiate.link_url}", err=True)
    if open_browser:
        try:
            webbrowser.open(initiate.link_url)
        except webbrowser.Error:
            pass  # URL already printed; user can copy manually


@app.command("link")
def sync_link(
    institution: str | None = typer.Option(
        None,
        "--institution",
        help="Re-authenticate this connected institution, or a label for a new one.",
    ),
    provider: str | None = typer.Option(None, "--provider", help="plaid or simplefin"),
    connection_id: str | None = typer.Option(
        None, "--connection-id", help="Exact existing connection UUID"
    ),
    no_pull: bool = typer.Option(
        False,
        "--no-pull",
        help="Skip the auto-pull after connecting.",
    ),
    no_browser: bool = typer.Option(
        False,
        "--no-browser",
        help="Print URL only; don't try to open a browser.",
    ),
    yes: bool = typer.Option(
        False,
        "--yes",
        "-y",
        help="Skip re-auth confirmation prompt.",
    ),
    output: OutputFormat = output_option,
) -> None:
    """Link or re-authenticate a bank connection via Plaid or SimpleFIN.

    Use --provider simplefin for SimpleFIN. Enter the one-time setup token
    only in the browser form hosted by moneybin-sync.

    Text mode waits for the link to succeed, then attempts a pull unless you
    pass --no-pull. JSON mode returns the browser link immediately. Check completion
    with `sync link-status --session-id <session-id>` before running `sync pull`.
    """
    try:
        with handle_cli_errors(cli_actor="sync_link"):
            with _build_sync_service() as service:
                if institution is None and provider is None and connection_id is None:
                    connections = service.list_connections()
                    error_state = [c for c in connections if c.status == "error"]
                    if len(error_state) == 1:
                        selected = error_state[0]
                        target = selected.institution_name or selected.id
                        if yes:
                            connection_id = selected.id
                            provider = selected.provider
                        elif (
                            output == OutputFormat.JSON
                            or not get_terminal_policy().interactive
                        ):
                            message = (
                                "A connected institution needs re-authentication. "
                                f"Pass --connection-id {selected.id} with --yes to re-authenticate, "
                                "or pass --institution <new-bank-name> to add a different "
                                "institution."
                            )
                            if output == OutputFormat.JSON:
                                emit_json_failure(
                                    UserError(
                                        "Re-authentication selection is required",
                                        code=error_codes.MUTATION_CONFIRMATION_REQUIRED,
                                        hint=message,
                                    ),
                                    cli_actor="sync_link",
                                )
                            else:
                                typer.echo(message, err=True)
                            raise typer.Exit(2)
                        elif not typer.confirm(
                            f"Re-authenticate {terminal_safe_text(target)} "
                            f"(connection_id={selected.id})?",
                            default=True,
                        ):
                            _emit_sync_receipt(
                                "Link cancelled",
                                [
                                    ("Institution", target or "(no name)"),
                                    ("Outcome", "No link was started"),
                                ],
                            )
                            raise typer.Exit(0)
                        else:
                            connection_id = selected.id
                            provider = selected.provider
                    elif len(error_state) > 1:
                        message = (
                            "Multiple institutions need re-authentication. "
                            "Pass --institution NAME with --yes."
                        )
                        if output == OutputFormat.JSON:
                            emit_json_failure(
                                UserError(
                                    "Re-authentication selection is required",
                                    code=error_codes.MUTATION_CONFIRMATION_REQUIRED,
                                    hint=message,
                                ),
                                cli_actor="sync_link",
                            )
                        else:
                            typer.echo(message, err=True)
                            for c in error_state:
                                typer.echo(f"  {c.institution_name}", err=True)
                        raise typer.Exit(2)
                    # else: no error-state institutions → new connection flow

                if output == OutputFormat.JSON:
                    # Event-driven: emit initiate response and exit. Agent verifies
                    # completion via `sync link-status` after the user finishes
                    # the browser flow out-of-band.
                    from moneybin.adapters.sync_adapters import (
                        sync_link_envelope,
                    )

                    initiate = service.initiate_link(
                        institution=institution,
                        provider=provider,
                        connection_id=connection_id,
                    )
                    render_or_json(
                        sync_link_envelope(
                            initiate,
                            actions=[
                                "Open link_url in a browser to complete the connection",
                                "Then run 'moneybin sync link-status --session-id "
                                "<session_id>' to verify",
                            ],
                        ),
                        output,
                        cli_actor="sync_link",
                    )
                    return

                terminal = get_terminal_policy()
                with operation_progress(terminal) as report:

                    def _on_initiate(init: LinkInitiateResponse) -> None:
                        _surface_link(init, open_browser=not no_browser)
                        report(ProgressEvent("Waiting for link completion"))

                    result = service.link(
                        institution=institution,
                        auto_pull=not no_pull,
                        provider=provider,
                        connection_id=connection_id,
                        on_initiate=_on_initiate,
                    )
    except KeyboardInterrupt:
        if output == OutputFormat.JSON:
            details = {
                "saved_link_state": "unknown",
                "outcome": "cancelled",
            }
            if not no_pull:
                details.update({
                    "auto_pull_data": "unknown",
                    "refresh_freshness": "unconfirmed",
                })
            emit_json_failure(
                UserError(
                    "Link cancelled; saved state is unknown",
                    code=error_codes.SYNC_ERROR,
                    hint="Run 'moneybin sync status' to inspect connection state.",
                    details=details,
                ),
                cli_actor="sync_link",
            )
        else:
            state = (
                "Unknown — link connection may have changed"
                if no_pull
                else "Unknown — link and any auto-pull data may have changed"
            )
            details = [
                ("Saved state", state),
                ("Next action", "moneybin sync status"),
            ]
            if not no_pull:
                details.insert(
                    1,
                    (
                        "Data freshness",
                        "Refresh and report freshness are not confirmed",
                    ),
                )
            _emit_sync_receipt(
                "Link cancelled",
                details,
            )
        raise typer.Exit(130) from None

    if result.status != "linked":
        _emit_sync_receipt(
            "Link requires attention",
            [
                ("Status", result.status),
                (
                    "Next action",
                    "Disable this token directly in SimpleFIN Bridge and start a new link with a fresh token. Do not retry the original claim.",
                ),
            ],
        )
        raise typer.Exit(1)
    if result.pull_result is not None:
        pr = result.pull_result
        incomplete = _sync_pull_has_incomplete_work(pr)
        _render_sync_pull_receipt(
            pr,
            terminal=terminal,
            title=(
                "! Link partially completed"
                if incomplete
                else f"{terminal.symbols.success} Link complete: "
                f"{result.institution_name}"
            ),
        )
        # connect's auto-pull reaches the same reconciliation `sync pull` does.
        warn_transfers_retired(pr.transfers_retired, cause=RETIRED_SIDES_COLLAPSED)
        # And the same best-effort steps, for the same reason.
        warn_refresh_steps(pr.refresh_steps)
        if incomplete:
            raise typer.Exit(1)
    else:
        if no_pull:
            _emit_sync_receipt(
                "Link complete",
                [
                    ("Institution", result.institution_name or "(no name)"),
                    ("Outcome", "Connected"),
                ],
            )
        else:
            _emit_sync_receipt(
                "! Link partially completed",
                [
                    ("Institution", result.institution_name or "(no name)"),
                    ("Outcome", "Connected; auto-pull failed"),
                    (
                        "Data freshness",
                        "Core tables and reports may still reflect data before this pull",
                    ),
                    ("Recovery", "moneybin sync pull"),
                ],
            )
            raise typer.Exit(1)


@app.command("link-status")
def sync_link_status(
    session_id: str = typer.Option(..., "--session-id", help="Session ID from link."),
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,  # result framing remains essential under quiet
    no_pager: bool = no_pager_option,
) -> None:
    """Poll a sync link session for completion (formerly: sync connect-status).

    Check the session once. In MCP, use `sync_status(session_id=...)`.
    """
    with handle_cli_errors(cli_actor="sync_link_status"):
        client = _build_sync_client()
        result = client.get_link_status(session_id)

    from moneybin.adapters.sync_adapters import (
        sync_link_status_envelope,
    )

    render_or_json(
        sync_link_status_envelope(
            result,
            actions=sync_link_status_actions(result, cli=True),
        ),
        output,
        cli_actor="sync_link_status",
    )
    if output == OutputFormat.JSON:
        return
    policy = get_terminal_policy(no_pager=no_pager)
    emit_human_result(
        compose_human_result([
            build_summary(
                [
                    ("Status", result.status),
                    ("Institution", result.institution_name or "(no name)"),
                    ("Connection", result.connection_id or "Unknown"),
                    (
                        "Next action",
                        " ".join(sync_link_status_actions(result, cli=True)),
                    ),
                ],
                title="Link status",
            )
        ]),
        policy=policy,
        finite_read=True,
        no_pager=no_pager,
    )


@app.command("connect", hidden=True)
def sync_connect_alias(  # Typer-registered alias; referenced by decorator
    institution: str | None = typer.Option(
        None,
        "--institution",
        help="Re-authenticate this connected institution, or a label for a new one.",
    ),
    no_pull: bool = typer.Option(
        False,
        "--no-pull",
        help="Skip the auto-pull after connecting.",
    ),
    no_browser: bool = typer.Option(
        False,
        "--no-browser",
        help="Print URL only; don't try to open a browser.",
    ),
    yes: bool = typer.Option(
        False,
        "--yes",
        "-y",
        help="Skip re-auth confirmation prompt.",
    ),
    output: OutputFormat = output_option,
) -> None:
    """Deprecated alias for `sync link`. Will be removed in the next minor release."""
    logger.warning(
        "`moneybin sync connect` is deprecated; use `moneybin sync link`. "
        "The alias will be removed in the next minor release."
    )
    sync_link(
        institution=institution,
        provider=None,
        connection_id=None,
        no_pull=no_pull,
        no_browser=no_browser,
        yes=yes,
        output=output,
    )


@app.command("connect-status", hidden=True)
def sync_connect_status_alias(  # Typer-registered alias; referenced by decorator
    session_id: str = typer.Option(..., "--session-id", help="Session ID from link."),
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,
    no_pager: bool = no_pager_option,
) -> None:
    """Deprecated alias for `sync link-status`. Will be removed in the next minor release."""
    logger.warning(
        "`moneybin sync connect-status` is deprecated; use `moneybin sync link-status`. "
        "The alias will be removed in the next minor release."
    )
    sync_link_status(
        session_id=session_id,
        output=output,
        quiet=quiet,
        no_pager=no_pager,
    )


@app.command("disconnect")
def sync_disconnect(
    institution: str | None = typer.Option(
        None,
        "--institution",
        help=(
            "Institution name to disconnect. Ambiguous when it has more "
            "than one connection (e.g. after a relink) — use "
            "--connection-id instead."
        ),
    ),
    provider_item_id: str | None = typer.Option(
        None,
        "--provider-item-id",
        help=(
            "Exact connection to disconnect, from `moneybin sync status`. "
            "Mutually exclusive with --institution and --connection-id."
        ),
    ),
    connection_id: str | None = typer.Option(
        None, "--connection-id", help="Exact grant UUID from sync status"
    ),
    purge: bool = typer.Option(
        False,
        "--purge",
        help=(
            "Plaid only: delete every locally pulled row of the connection "
            "(raw.plaid_* and its broker-carried prices), reverse its "
            "account links, and withdraw merge proposals only its accounts "
            "describe. Without --purge, local rows are retained. With "
            "--provider-item-id, also works for a connection the server no "
            "longer lists, though the server still has to answer. "
            "Permanent — no revert."
        ),
    ),
    yes: bool = typer.Option(
        False,
        "--yes",
        "-y",
        help="Skip confirmation prompt.",
    ),
    output: OutputFormat = output_option,
) -> None:
    """Remove a bank connection, keeping or purging its local rows."""
    if (
        sum(
            value is not None
            for value in (institution, provider_item_id, connection_id)
        )
        > 1
    ):
        message = (
            "--institution, --provider-item-id, and --connection-id are mutually exclusive — "
            "pass exactly one."
        )
        if output == OutputFormat.JSON:
            emit_json_failure(
                UserError(
                    "institution, provider_item_id, and connection_id are mutually exclusive",
                    code=error_codes.MUTATION_INVALID_INPUT,
                    hint=message,
                ),
                cli_actor="sync_disconnect",
            )
        else:
            typer.echo(message, err=True)
        raise typer.Exit(2)
    if institution is None and provider_item_id is None and connection_id is None:
        message = "One of --institution, --provider-item-id, or --connection-id is required to disconnect."
        if output == OutputFormat.JSON:
            emit_json_failure(
                UserError(
                    "institution, provider_item_id, or connection_id is required",
                    code=error_codes.SYNC_INSTITUTION_REQUIRED,
                    hint=message,
                ),
                cli_actor="sync_disconnect",
            )
        else:
            typer.echo(message, err=True)
        raise typer.Exit(2)
    if not yes and (
        output == OutputFormat.JSON or not get_terminal_policy().interactive
    ):
        message = "Disconnect requires explicit confirmation. Re-run with --yes."
        if output == OutputFormat.JSON:
            emit_json_failure(
                UserError(
                    "Disconnect confirmation is required",
                    code=error_codes.MUTATION_CONFIRMATION_REQUIRED,
                    hint=message,
                ),
                cli_actor="sync_disconnect",
            )
        else:
            typer.echo(message, err=True)
        raise typer.Exit(2)
    if purge:
        _sync_disconnect_purge(
            institution=institution,
            provider_item_id=provider_item_id,
            connection_id=connection_id,
            yes=yes,
            output=output,
        )
        return
    with handle_cli_errors():
        with _build_sync_service() as service:
            if yes:
                # No prompt to diverge from — resolving directly here is safe.
                disconnected = service.disconnect(
                    institution=institution,
                    provider_item_id=provider_item_id,
                    connection_id=connection_id,
                )
            else:
                plan = service.plan_disconnect(
                    institution=institution,
                    provider_item_id=provider_item_id,
                    connection_id=connection_id,
                )
                target = terminal_safe_text(plan.institution_name or plan.id)
                accounts = (
                    ", ".join(
                        terminal_safe_text(sync_account_label(account.name))
                        for account in plan.accounts
                    )
                    or "No discovered accounts"
                )
                if not typer.confirm(
                    f"Disconnect {target} (connection_id={plan.id})? Affected accounts: {accounts}. Previously pulled local rows remain.",
                    default=False,
                ):
                    _emit_sync_receipt(
                        "Disconnect cancelled",
                        [
                            ("Institution", plan.institution_name or "-"),
                            ("Provider item ID", plan.provider_item_id or "-"),
                            ("Outcome", "No connection was removed"),
                        ],
                    )
                    raise typer.Exit(0)

                # Delete exactly the connection the prompt named, not whatever
                # `institution` now resolves to — it may have been removed or
                # relinked while the prompt was open.
                def verify(live: ConnectedInstitution) -> None:
                    if (
                        live.id,
                        live.credential_generation,
                        {account.identity for account in live.accounts},
                    ) != (
                        plan.id,
                        plan.credential_generation,
                        {account.identity for account in plan.accounts},
                    ):
                        raise UserError(
                            "Connection changed after confirmation; inspect status and confirm again",
                            code=error_codes.MUTATION_INVALID_INPUT,
                        )

                disconnected = service.disconnect_confirmed(
                    connection_id=plan.id, verify=verify
                )
    from moneybin.adapters.sync_adapters import sync_disconnect_actions

    revocation_actions = sync_disconnect_actions(
        disconnected.provider, disconnected.remote_revocation
    )
    if output == OutputFormat.JSON:
        from moneybin.adapters.sync_adapters import (
            sync_disconnect_envelope,
        )

        render_or_json(
            sync_disconnect_envelope(
                institution=disconnected.institution_name,
                provider_item_id=disconnected.provider_item_id,
                connection_id=disconnected.id,
                remote_revocation=disconnected.remote_revocation,
                affected_accounts=[
                    sync_account_label(account.name)
                    for account in disconnected.accounts
                ],
                actions=revocation_actions,
            ),
            output,
            cli_actor="sync_disconnect",
        )
    else:
        _emit_sync_receipt(
            "Disconnect complete",
            [
                ("Institution", disconnected.institution_name or "-"),
                ("Provider item ID", disconnected.provider_item_id or "-"),
                ("Outcome", "Disconnected"),
                ("Remote revocation", disconnected.remote_revocation),
                (
                    "Affected accounts",
                    ", ".join(
                        sync_account_label(account.name)
                        for account in disconnected.accounts
                    )
                    or "No discovered accounts",
                ),
                (
                    "Next action",
                    " ".join(revocation_actions),
                ),
            ],
        )


def _sync_disconnect_purge(
    *,
    institution: str | None,
    provider_item_id: str | None,
    connection_id: str | None,
    yes: bool,
    output: OutputFormat,
) -> None:
    """The --purge branch: preview, confirm, then remove server + local state."""
    with handle_cli_errors():
        with _build_sync_service() as service:
            planned = service.plan_purge(
                institution=institution,
                provider_item_id=provider_item_id,
                connection_id=connection_id,
            )
            connection = planned.connection
            target = (
                (connection.institution_name or planned.provider_item_id)
                if connection is not None
                else planned.provider_item_id
            )
            scope = (
                "the server connection and "
                if connection is not None
                else "(no longer on the server) "
            )
            typer.echo(
                f"Purge {target} (provider_item_id={planned.provider_item_id}): "
                f"{scope}{planned.rows_to_delete:,} locally pulled row(s), "
                f"{len(planned.account_link_ids):,} account link(s) reversed, "
                f"{len(planned.decision_ids):,} merge proposal(s) withdrawn.",
                err=True,
            )
            if not yes and not typer.confirm(
                "Apply this purge?", default=False, err=True
            ):
                _emit_sync_receipt(
                    "Purge cancelled",
                    [
                        ("Provider item ID", planned.provider_item_id),
                        ("Outcome", "Nothing was removed"),
                    ],
                )
                raise typer.Exit(0)

            def verify(live: "SyncPurgePlan") -> None:
                # With --yes there is no prompt to diverge from; the live plan
                # is still re-read inside the write transaction either way.
                if not yes and live.binding != planned.binding:
                    raise UserError(
                        "Purge target changed after the preview; nothing was removed.",
                        code=error_codes.MUTATION_CONFIRMATION_MISMATCH,
                        hint="Review the new purge preview and confirm again.",
                    )

            # Purge exactly the item the preview named, not whatever
            # `institution` now resolves to.
            live = service.purge_confirmed(
                provider_item_id=planned.provider_item_id,
                verify=verify,
                actor="cli",
            )
    institution_name = (
        live.connection.institution_name if live.connection is not None else None
    )
    remote = live.remote_result
    remote_revocation = None if remote is None else remote.remote_revocation
    affected_accounts = (
        []
        if remote is None
        else [sync_account_label(account.name) for account in remote.accounts]
    )
    connection_id = str(remote.connection_id) if remote is not None else None
    from moneybin.adapters.sync_adapters import sync_disconnect_actions

    actions = [
        "Use 'moneybin sync link' to reconnect an institution",
    ]
    if remote is not None and live.connection is not None:
        actions.extend(
            sync_disconnect_actions(live.connection.provider, remote.remote_revocation)
        )
    if output == OutputFormat.JSON:
        from moneybin.adapters.sync_adapters import (
            sync_disconnect_envelope,
        )

        render_or_json(
            sync_disconnect_envelope(
                institution=institution_name,
                provider_item_id=live.provider_item_id,
                connection_id=connection_id,
                remote_revocation=remote_revocation,
                affected_accounts=affected_accounts,
                purged=True,
                rows_deleted=live.rows_to_delete,
                account_links_reversed=len(live.account_link_ids),
                actions=actions,
            ),
            output,
            cli_actor="sync_disconnect",
        )
    else:
        _emit_sync_receipt(
            "Purge complete",
            [
                ("Institution", institution_name or "-"),
                ("Provider item ID", live.provider_item_id),
                (
                    "Outcome",
                    "Disconnected and purged"
                    if live.connection is not None
                    else "Purged (the server no longer listed this connection)",
                ),
                ("Connection", connection_id or "Not observed"),
                ("Remote revocation", remote_revocation or "Not observed"),
                ("Affected accounts", ", ".join(affected_accounts) or "None reported"),
                ("Rows deleted", live.rows_to_delete),
                ("Account links reversed", len(live.account_link_ids)),
                ("Proposals withdrawn", len(live.decision_ids)),
                ("Next", " ".join(actions)),
            ],
        )


@contextmanager
def _scheduled_pull_access(
    scheduled: bool,
    profile_id: str | None = None,
    revision: str | None = None,
    *,
    local_only: bool = False,
) -> Generator[None, None, None]:
    """Keep shutdown metrics inside the same policy as the scheduled pull."""
    if not scheduled:
        yield
        return
    from moneybin.database import DatabaseKeyError
    from moneybin.observability import finish_cli_metrics
    from moneybin.secrets import SecretStorageUnavailableError, scheduled_secret_access

    entered = False
    try:
        if local_only:
            from moneybin.services.sync_schedule_native import schedule_error

            raise schedule_error("Scheduled pulls cannot use local-only recovery.")
        addressing = None
        if profile_id is not None or revision is not None:
            from moneybin.cli.utils import get_verbose_flag
            from moneybin.config import get_current_profile
            from moneybin.observability import setup_observability

            addressing = _validate_scheduled_pull_binding(profile_id, revision)
            setup_observability(
                stream="cli",
                verbose=get_verbose_flag(),
                profile=get_current_profile(auto_resolve=False),
            )
        with (
            scheduled_secret_access(addressing)
            if addressing is not None
            else scheduled_secret_access()
        ):
            entered = True
            try:
                yield
            except DatabaseKeyError:
                raise UserError(
                    "Scheduled sync could not read the database key from the OS keychain.",
                    code=error_codes.INFRA_WRONG_KEY,
                    hint="Unlock a supported OS keychain and verify the database key manually before the next scheduled attempt.",
                ) from None
            finally:
                persist = False
                try:
                    _validate_scheduled_pull_binding(profile_id, revision)
                    persist = True
                finally:
                    finish_cli_metrics(persist=persist)
    except SecretStorageUnavailableError as error:
        raise UserError(
            str(error),
            code=error_codes.INFRA_SETUP_REQUIRED,
            hint="Configure an unlocked stock macOS Keychain or Linux Secret Service and verify credentials manually before the next scheduled attempt.",
        ) from None
    finally:
        if not entered:
            finish_cli_metrics(persist=False)


@app.command("pull")
def sync_pull(
    institution: str | None = typer.Option(
        None, "--institution", help="Sync specific institution by name."
    ),
    provider: str | None = typer.Option(
        None, "--provider", help="Select plaid or simplefin."
    ),
    connection_id: str | None = typer.Option(
        None, "--connection-id", help="Select one exact broker connection."
    ),
    history_start: str | None = typer.Option(
        None, "--history-start", help="Request history from this ISO date."
    ),
    job_id: str | None = typer.Option(
        None,
        "--job-id",
        help="Repair an already ingested job without fetching provider data.",
    ),
    local_only: bool = typer.Option(
        False,
        "--local-only",
        help="Repair local setup/reports without broker access; requires --job-id.",
    ),
    force: bool = typer.Option(
        False,
        "--force",
        "-f",
        help="Repeat provider retrieval: Plaid cursor reset; SimpleFIN bounded lookback.",
    ),
    refresh: bool = typer.Option(
        True,
        "--refresh/--no-refresh",
        help=(
            "Run the post-load refresh pipeline (matching + transforms + "
            "categorization) after a successful pull so core.* models "
            "(dim_accounts, etc.) reflect the new data before this command "
            "returns. Default: on. Pass --no-refresh to defer; transforms "
            "dominates pull latency, so high-frequency callers should defer "
            "and run refresh on a separate schedule."
        ),
    ),
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,
    scheduled: bool = typer.Option(False, "--scheduled", hidden=True),
    scheduled_profile_id: str | None = typer.Option(
        None, "--scheduled-profile-id", hidden=True
    ),
    scheduled_revision: str | None = typer.Option(
        None, "--scheduled-revision", hidden=True
    ),
) -> None:
    """Pull data from connected institutions."""
    if not scheduled and (
        scheduled_profile_id is not None or scheduled_revision is not None
    ):
        raise typer.BadParameter(
            "--scheduled-profile-id and --scheduled-revision require --scheduled."
        )
    if scheduled:
        from moneybin.config import CLISettings

        # Before binding validation even presentation must avoid lazy resolution.
        terminal = get_terminal_policy(settings=CLISettings())
    else:
        terminal = get_terminal_policy()
    try:
        with handle_cli_errors():
            with _scheduled_pull_access(
                scheduled,
                scheduled_profile_id,
                scheduled_revision,
                local_only=local_only,
            ):
                if scheduled:
                    terminal = get_terminal_policy()
                from moneybin.services.sync_service import validate_pull_selectors

                if history_start:
                    history_start = parse_cli_date(
                        history_start, "--history-start"
                    ).isoformat()

                history = validate_pull_selectors(
                    institution=institution,
                    provider=provider,
                    connection_id=connection_id,
                    history_start=history_start,
                    job_id=job_id,
                    local_only=local_only,
                    force=force,
                )
                service_context = (
                    _build_sync_service(
                        scheduled_profile_id=scheduled_profile_id,
                        scheduled_revision=scheduled_revision,
                    )
                    if scheduled_profile_id is not None
                    or scheduled_revision is not None
                    else _build_sync_service(local_only=True)
                    if local_only
                    else _build_sync_service()
                )
                with service_context as service:
                    with operation_progress(terminal, quiet=quiet) as report:
                        if job_id is not None:
                            result = service.recover(
                                job_id,
                                local_only=local_only,
                                refresh=refresh,
                                progress=report,
                            )
                        else:
                            result = service.pull(
                                institution=institution,
                                provider=provider,
                                connection_id=connection_id,
                                history_start=history,
                                force=force,
                                refresh=refresh,
                                progress=report,
                            )
    except KeyboardInterrupt:
        if output == OutputFormat.TEXT:
            typer.echo("! Sync cancelled")
            typer.echo("Saved scope is unknown; inspect the current connection state.")
            typer.echo(f"{terminal.symbols.action} moneybin sync status")
        else:
            emit_json_failure(
                UserError(
                    "Sync cancelled; saved scope is unknown",
                    code=error_codes.SYNC_ERROR,
                    hint="Run 'moneybin sync status' to inspect connection state.",
                    details={"saved_scope": "unknown", "outcome": "cancelled"},
                ),
                cli_actor="sync_pull",
            )
        raise typer.Exit(130) from None

    # Ahead of both output branches, like `moneybin refresh` and `gsheet pull`:
    # a pull runs the full refresh, whose match step can reverse a transfer the
    # user accepted. The count rides in the JSON body either way, but only this
    # line names the way back, and an agent driving --output json is the caller
    # least able to notice a reversal on its own.
    warn_transfers_retired(result.transfers_retired, cause=RETIRED_SIDES_COLLAPSED)
    # Ahead of both branches for the same reason as the line above: this pull
    # ran a matcher, a categorizer, an identity pass and a network rate
    # backfill, and only these lines carry each one's remedy.
    warn_refresh_steps(result.refresh_steps)

    if output == OutputFormat.JSON:
        from moneybin.adapters.sync_adapters import (
            sync_pull_envelope,
        )

        render_or_json(
            sync_pull_envelope(
                result,
                actions=sync_repair_actions(result, cli=True)
                or [
                    "Run 'moneybin sync status' to see connection health going forward"
                ],
            ),
            output,
            cli_actor="sync_pull",
        )
        # Fall through to the shared exit-code check so JSON-mode agents
        # gating on process status see the same signal as text-mode users.
    else:
        _render_sync_pull_receipt(result, terminal=terminal)

    # Non-zero exit on refresh failure applies to BOTH output modes — agents
    # gating on process status need the signal whether they parse JSON or
    # scrape text. Mirrors import_cmd.py:406. security_resolution_error joins
    # the same gate — a swallowed resolution failure is exactly as silent a
    # cost-basis corruption as a swallowed transform failure.
    if _sync_pull_has_incomplete_work(result):
        raise typer.Exit(1)


_STATUS_COLUMNS: tuple[tuple[str, Callable[["SyncConnectionView"], object]], ...] = (
    ("Institution", lambda c: c.institution_name),
    ("Status", lambda c: c.status),
    (
        "Last sync",
        lambda c: c.last_sync if c.last_sync else "never",
    ),
    ("Linked", lambda c: c.created_at),
    ("Error", lambda c: c.error_code or "-"),
    ("Item ID", lambda c: c.provider_item_id),
)
_STATUS_DEFAULT = ("Institution", "Status", "Last sync", "Linked", "Error")
"""`created_at` (Linked) tells two identically named items apart by default;
`provider_item_id` — what `sync disconnect --provider-item-id` takes — follows
under `--wide` and in JSON (issue #408)."""


@app.command("status")
def sync_status(
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,  # nothing to suppress yet
    wide: bool = wide_option,
    no_pager: bool = no_pager_option,
    json_fields: str | None = typer.Option(
        None,
        "--json-fields",
        help=(
            "Comma-separated field projection (json output only). Available: "
            "id, provider_item_id, institution_name, provider, status, last_sync, "
            "created_at, error_code, guidance"
        ),
    ),
) -> None:
    """Show connection health, encrypted delivery and local key readiness."""
    from moneybin.services.sync_key_service import read_sync_status

    reporting_timezone: str | None = None
    with handle_cli_errors():
        with _build_sync_service() as service:
            connections, readiness = read_sync_status(service)
            recovery_jobs = service.recovery_jobs()
            if output != OutputFormat.JSON:
                from moneybin.repositories.profile_settings_repo import (
                    ProfileSettingsRepo,
                )

                reporting_timezone = ProfileSettingsRepo(
                    service.db
                ).get_reporting_timezone()

    from moneybin.adapters.sync_adapters import (
        sync_key_actions,
        sync_status_envelope,
    )

    # The projection is `render_or_json`'s now, not this command's: it
    # descends into the payload's single list field and applies the same
    # filter, after the redaction walk rather than instead of it.
    render_or_json(
        sync_status_envelope(
            connections,
            recovery_jobs=recovery_jobs,
            readiness=readiness,
            cli=True,
            actions=["Use 'moneybin sync pull' to fetch new transactions"]
            if readiness is None or readiness.ready
            else [],
        ),
        output,
        json_fields=json_fields,
        cli_actor="sync_status",
    )
    if output == OutputFormat.JSON:
        return

    from moneybin.cli.render import format_instant

    policy = get_terminal_policy(no_pager=no_pager)
    parts: list[object] = [
        build_summary(
            [("Scope", "connected institutions")], title="Connected institutions"
        )
    ]
    if connections is None:
        parts.append(
            build_summary([
                ("Result", "Connection list unavailable for this paired profile.")
            ])
        )
    elif not connections:
        parts.append(
            build_summary([
                (
                    "Result",
                    "No connected institutions. Run `moneybin sync link` to add one.",
                )
            ])
        )
    else:
        view = column_view(
            _STATUS_COLUMNS, connections, default=_STATUS_DEFAULT, wide=wide
        )
        parts.append(
            build_rows(
                view.names,
                view.rows,
                total_columns=view.total,
                terminal=policy,
                reporting_timezone=reporting_timezone,
            )
        )
        for connection in connections:
            if connection.provider != "simplefin":
                continue
            history = connection.safe_history
            history_rows: list[tuple[str, str]] = [
                ("Connection", connection.id),
                (
                    "Acknowledged sync",
                    format_instant(
                        connection.last_sync, reporting_timezone=reporting_timezone
                    )
                    if connection.last_sync
                    else "Unknown",
                ),
                (
                    "Provider balance",
                    format_instant(
                        connection.provider_balance_at,
                        reporting_timezone=reporting_timezone,
                    )
                    if connection.provider_balance_at
                    else "Unknown",
                ),
                ("History", connection.history_phase),
                ("Local setup", connection.setup_state),
                ("Refresh", connection.refresh_state),
            ]
            if history is not None:
                history_rows.extend([
                    (
                        "History observed",
                        format_instant(
                            history.observed_at, reporting_timezone=reporting_timezone
                        ),
                    ),
                    ("Replay required", "Yes" if history.replay_required else "No"),
                    (
                        "Discovery history target",
                        str(history.discovery_history_target)
                        if history.discovery_history_target
                        else "None requested",
                    ),
                ])
                for account in history.accounts:
                    intervals = (
                        "; ".join(
                            f"[{format_instant(window.start, reporting_timezone=reporting_timezone)}, {format_instant(window.end, reporting_timezone=reporting_timezone)})"
                            for window in account.acknowledged_intervals
                        )
                        or "No acknowledged intervals"
                    )
                    history_rows.append((
                        account.account_name,
                        f"{intervals}; older target={account.history_target or 'none requested'}",
                    ))
            parts.append(build_summary(history_rows, title="History and local work"))
        guidance = [
            (c.institution_name or "Institution", c.guidance)
            for c in connections
            if c.guidance
        ]
        if guidance:
            parts.append(build_summary(guidance, title="Needs attention"))
    encryption: list[tuple[str, str]] = [("Local key", "Unavailable")]
    if readiness is not None:
        encryption = [
            ("Local key", "Ready" if readiness.ready else "Not ready"),
            ("Recipient generation", str(readiness.generation or "None")),
            ("Recovery", "Ready" if readiness.recovery_ready else "Not ready"),
            ("Pending delivery", str(readiness.pending_generation or "None")),
        ]
    encryption.extend(("Next action", hint) for hint in sync_key_actions(readiness))
    parts.append(build_summary(encryption, title="Encrypted sync"))
    if recovery_jobs:
        from moneybin.adapters.sync_adapters import sync_job_recovery_actions

        for job in recovery_jobs:
            parts.append(
                build_summary(
                    [
                        ("Job", job.job_id),
                        ("Ingestion", job.ingestion_state),
                        ("Acknowledgement", job.ack_state),
                        ("Local setup", job.setup_state),
                        ("Refresh", job.refresh_state),
                        *(
                            ("Recovery", action)
                            for action in sync_job_recovery_actions(job, cli=True)
                        ),
                    ],
                    title="Local recovery",
                )
            )
    emit_human_result(
        compose_human_result(parts),
        policy=policy,
        finite_read=True,
        no_pager=no_pager,
    )


def _build_sync_key_service() -> "SyncKeyService":
    from moneybin.config import get_settings
    from moneybin.secrets import SecretStore
    from moneybin.services.sync_key_service import SyncKeyService
    from moneybin.utils.user_config import get_or_create_profile_id

    profile_id = get_or_create_profile_id(get_settings().profile_dir)
    return SyncKeyService(
        _build_sync_client(), secrets=SecretStore.for_sync(profile_id)
    )


def _key_interaction(output: OutputFormat) -> "KeyInteraction":
    import getpass
    import warnings

    from pydantic import SecretStr

    from moneybin.connectors.sync_errors import SyncAPIError
    from moneybin.services.sync_key_service import KeyInteraction, LocalKeyApproval

    if output == OutputFormat.JSON or not get_terminal_policy().interactive:
        raise SyncAPIError(
            "Sync key changes require a local interactive text terminal."
        )

    def show(secret: SecretStr) -> None:
        typer.echo("Save this recovery secret offline. It appears only once.", err=True)
        typer.echo(secret.get_secret_value(), err=True)

    def read_secret() -> SecretStr:
        # getpass warns before falling back to a read with terminal echo enabled.
        with warnings.catch_warnings():
            warnings.simplefilter("error", getpass.GetPassWarning)
            try:
                return SecretStr(typer.prompt("Recovery secret", hide_input=True))
            except getpass.GetPassWarning:
                raise SyncAPIError(
                    "Recovery requires a terminal that supports hidden input."
                ) from None

    def authorize(action: str | LocalKeyApproval) -> None:
        if isinstance(action, LocalKeyApproval):
            typer.echo(
                "Verify the profile, device and recipient fingerprint on the "
                f"broker before approving enrollment.\nRecipient fingerprint "
                f"{action.recipient_fingerprint}\nRun on the broker\n"
                f"moneybin-sync approve-key-action {action.action_id} {action.action_digest}",
                err=True,
            )
            typer.confirm("Finished approving on the broker?", abort=True)
            return
        typer.echo(f"Confirm the key action in your browser: {action}", err=True)
        webbrowser.open(action)
        typer.confirm("Finished confirming in the browser?", abort=True)

    return KeyInteraction(
        interactive=True,
        show_secret=show,
        read_secret=read_secret,
        authorize=authorize,
        restart_unfinished=lambda: typer.confirm(
            "Abandon this unfinished setup and generate a new recovery secret? "
            "Existing keys stay on this device. The active server key will stay "
            "the same until you verify a new backup and confirm activation. "
            "Choose No to resume the original setup.",
            default=False,
        ),
    )


def _emit_key_readiness(result: "LocalKeyReadiness") -> None:
    _emit_sync_receipt(
        "Sync key status",
        [
            ("Local key", "Ready" if result.ready else "Unavailable"),
            ("Recovery", "Verified" if result.recovery_ready else "Unavailable"),
            ("Next action", result.action or "None"),
        ],
    )


@key_app.command("setup")
def sync_key_setup(
    restart: bool = typer.Option(
        False,
        "--restart",
        help=(
            "Renew expired or canceled approval for a pending setup. "
            "Keep the staged key and recovery backup."
        ),
    ),
    output: OutputFormat = output_option,
) -> None:
    """Create or resume local sync recipient custody."""
    with handle_cli_errors():
        interaction = _key_interaction(output)
        _emit_key_readiness(
            _build_sync_key_service().setup(interaction, restart=restart)
        )


@key_app.command("recover")
def sync_key_recover(output: OutputFormat = output_option) -> None:
    """Recover the active recipient through hidden local secret entry."""
    with handle_cli_errors():
        interaction = _key_interaction(output)
        _emit_key_readiness(_build_sync_key_service().recover(interaction))


@key_app.command("status")
def sync_key_status() -> None:
    """Show local readiness as text only, without creating an identity pin."""
    with handle_cli_errors():
        _emit_key_readiness(_build_sync_key_service().status())


@key_app.command("rotate", hidden=True)
def sync_key_rotate() -> None:
    """Rotate E2E encryption key pair."""
    _not_implemented("sync key rotation")


# sync schedule subgroup
schedule_app = typer.Typer(help="Manage scheduled sync jobs")
app.add_typer(schedule_app, name="schedule")


def _build_schedule_service() -> "SyncScheduleService":
    from moneybin.config import (
        MoneyBinSettings,
        get_base_dir,
        get_current_profile,
        register_profile_resolver,
        set_current_profile,
    )
    from moneybin.services.sync_schedule import SyncScheduleService
    from moneybin.services.sync_schedule_native import native_adapter, schedule_error
    from moneybin.utils.user_config import get_default_profile

    # Recovery commands must inspect an explicit stale name without the wizard.
    register_profile_resolver(None)
    try:
        profile = get_current_profile(auto_resolve=False)
    except RuntimeError:
        profile = get_default_profile()
        if profile is None:
            raise schedule_error(
                "Select an existing sync profile with --profile."
            ) from None
        set_current_profile(profile)
    try:
        diagnostic_location = MoneyBinSettings(
            profile=profile
        ).logging.log_file_path.parent
    except ValueError:
        # Broken profile configuration must not block removal of its OS job.
        diagnostic_location = None
    return SyncScheduleService(
        home=get_base_dir(),
        profile=profile,
        adapter=native_adapter(),
        diagnostic_location=diagnostic_location,
    )


def _emit_schedule_result(result: "ScheduleResult", output: OutputFormat) -> None:
    from moneybin.privacy.payloads.sync import (
        SyncScheduleAttemptPayload,
        SyncSchedulePayload,
    )
    from moneybin.protocol.envelope import build_envelope

    attempt = result.latest_attempt
    latest = (
        None
        if attempt is None
        else SyncScheduleAttemptPayload(
            state=attempt.state,
            started_at=attempt.started_at.isoformat(),
            ended_at=attempt.ended_at.isoformat() if attempt.ended_at else None,
            exit_status=attempt.exit_status,
            recovery_code=attempt.recovery_code,
        )
    )
    payload = SyncSchedulePayload(
        state=result.state,
        mechanism=result.mechanism,
        time=result.time,
        timezone=result.timezone,
        nominal_next_run=result.nominal_next_run,
        diagnostic_location=result.diagnostic_location,
        latest_attempt=latest,
    )
    if output == OutputFormat.JSON:
        render_or_json(build_envelope(data=payload), output)
    else:
        pairs = [
            ("State", result.state),
            ("Mechanism", result.mechanism),
            ("Daily time", result.time or "not configured"),
            ("Time zone", result.timezone),
            ("Nominal next run", result.nominal_next_run or "unknown"),
            ("Diagnostics", result.diagnostic_location),
        ]
        if attempt is not None:
            pairs.extend([
                ("Latest attempt", attempt.state),
                ("Started", attempt.started_at.isoformat()),
                ("Exit status", str(attempt.exit_status)),
                ("Recovery code", attempt.recovery_code or "none"),
            ])
        _emit_sync_receipt("Sync schedule", pairs)
    if result.terminal_zone_ignored:
        typer.echo(
            format_cli_attention(
                "This terminal's TZ setting is not used. Scheduled times follow "
                f"this computer's time zone, {result.timezone}."
            ),
            err=True,
        )


@schedule_app.command("set")
def sync_schedule_set(
    time: str = typer.Option(
        ..., "--time", help="Daily time on this computer's clock, HH:MM (24-hour)."
    ),
    output: OutputFormat = output_option,
) -> None:
    """Install daily sync schedule."""
    from moneybin.services.sync_schedule_native import schedule_error

    with handle_cli_errors():
        if not re.fullmatch(r"([01]\d|2[0-3]):[0-5]\d", time):
            raise schedule_error("Time must be HH:MM in 24-hour local time.")
        _emit_schedule_result(_build_schedule_service().set(time), output)


@schedule_app.command("show")
def sync_schedule_show(output: OutputFormat = output_option) -> None:
    """Show current schedule details."""
    with handle_cli_errors():
        _emit_schedule_result(_build_schedule_service().show(), output)


@schedule_app.command("remove")
def sync_schedule_remove(output: OutputFormat = output_option) -> None:
    """Uninstall scheduled sync job."""
    with handle_cli_errors():
        _emit_schedule_result(_build_schedule_service().remove(), output)


@schedule_app.command("_run", hidden=True)
def sync_schedule_run(
    revision: str = typer.Option(..., "--revision", hidden=True),
) -> None:
    """Run one native trigger; invoked only by an owned native job."""
    with handle_cli_errors():
        raise typer.Exit(_build_schedule_service().run(revision=revision))
