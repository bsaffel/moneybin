"""Explicit local controls for an already configured remote deployment."""

from __future__ import annotations

import asyncio
import json
import logging
import re
from collections.abc import Coroutine, Generator
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any

import typer
from pydantic import JsonValue

from moneybin import error_codes
from moneybin.cli.commands.mcp_setup import remote_setup
from moneybin.cli.output import (
    OutputFormat,
    emit_human_result,
    json_fields_option,
    no_pager_option,
    output_option,
    quiet_option,
    render_or_json,
)
from moneybin.cli.render import build_summary, compose_human_result
from moneybin.cli.utils import (
    format_cli_failure,
    format_cli_hint,
    get_terminal_policy,
    handle_cli_errors,
    terminal_safe_text,
)
from moneybin.errors import UserError
from moneybin.protocol.envelope import build_envelope

if TYPE_CHECKING:
    from moneybin.config import MoneyBinSettings
    from moneybin.services.remote_access.control_client import RemoteOperatorClient

app = typer.Typer(
    help="Guide local assistant setup or control this profile's remote session.",
    no_args_is_help=True,
)
app.command("setup")(remote_setup)

logger = logging.getLogger(__name__)


@contextmanager
def _control_errors(output: OutputFormat) -> Generator[None, None, None]:
    with handle_cli_errors():
        try:
            yield
        except UserError as error:
            if output == OutputFormat.JSON:
                raise
            # The shared text formatter loads pending profile settings; recovery must not.
            from moneybin.config import CLISettings

            policy = get_terminal_policy(settings=CLISettings())
            logger.error(format_cli_failure(error.message, policy=policy))
            if error.hint:
                typer.echo(format_cli_hint(error.hint, policy=policy), err=True)
            raise typer.Exit(1) from error


def _unavailable() -> UserError:
    return UserError(
        "Local remote control is unavailable.", code=error_codes.INFRA_SETUP_REQUIRED
    )


def _selected_profile() -> str:
    from moneybin.config import get_current_profile
    from moneybin.utils.user_config import get_default_profile, normalize_profile_name

    try:
        profile = get_current_profile(auto_resolve=False)
    except RuntimeError:
        profile = get_default_profile()
    if not profile:
        raise _unavailable()
    return normalize_profile_name(profile)


def _operator() -> tuple[RemoteOperatorClient, MoneyBinSettings]:
    # Optional remote dependencies and deployment configuration load only on execution.
    from moneybin.config import MoneyBinSettings
    from moneybin.services.remote_access.control_client import RemoteOperatorClient
    from moneybin.services.remote_access.models import ProfileDeployment

    try:
        profile = _selected_profile()
        settings = MoneyBinSettings(profile=profile)
        remote = settings.mcp.remote
        if any(
            value is None
            for value in (
                remote.resource_url,
                remote.identity_issuer,
                remote.owner_subject,
                remote.state_dir,
            )
        ):
            raise _unavailable()
        deployment = ProfileDeployment.model_validate({
            "profile_id": profile,
            "resource_url": remote.resource_url,
            "identity_issuer": remote.identity_issuer,
            "owner_subject": remote.owner_subject,
            "state_dir": remote.state_dir,
        })
    except (RuntimeError, ValueError, OSError):
        raise _unavailable() from None
    return RemoteOperatorClient(deployment), settings


def _request[T](request: Coroutine[Any, Any, T]) -> T:
    from moneybin.services.remote_access.control import LocalControlError

    try:
        return asyncio.run(request)
    except LocalControlError:
        raise _unavailable() from None


def _render(
    data: dict[str, JsonValue] | list[dict[str, JsonValue]],
    output: OutputFormat,
    settings: MoneyBinSettings | None,
    *,
    json_fields: str | None = None,
    next_cursor: str | None = None,
    no_pager: bool = True,
) -> None:
    envelope = build_envelope(data=data, next_cursor=next_cursor)
    if settings is None:
        from moneybin.config import CLISettings

        cli_settings = CLISettings()
    else:
        cli_settings = settings.cli
    policy = get_terminal_policy(settings=cli_settings, no_pager=no_pager)

    def human(_: Any) -> None:
        records = data if isinstance(data, list) else [data]
        parts = [
            build_summary(
                [
                    (
                        str(key),
                        terminal_safe_text(
                            json.dumps(value, sort_keys=True, ensure_ascii=False)
                            if isinstance(value, (dict, list))
                            else value
                        ),
                    )
                    for key, value in record.items()
                ],
                terminal=policy,
            )
            for record in records
        ]
        disclosures = (
            [f"Next cursor: {terminal_safe_text(next_cursor)}"] if next_cursor else []
        )
        if not records:
            parts.append(build_summary([("Connections", "None")], terminal=policy))
        emit_human_result(
            compose_human_result(parts, disclosures=disclosures),
            policy=policy,
            finite_read=not no_pager,
            no_pager=no_pager,
        )

    render_or_json(envelope, output, human, json_fields=json_fields)


def _confirm(
    *, prompt: str, yes: bool, output: OutputFormat, settings: MoneyBinSettings
) -> bool:
    if yes:
        return True
    if (
        output == OutputFormat.JSON
        or not get_terminal_policy(settings=settings.cli).interactive
    ):
        raise UserError(
            "Explicit local confirmation is required.",
            code=error_codes.MUTATION_CONFIRMATION_REQUIRED,
        )
    return typer.confirm(prompt, default=False, err=True)


@app.command("serve")
def remote_serve(output: OutputFormat = output_option) -> None:
    """Run this configured profile in the foreground. Unlock separately. Ctrl-C stops serving."""
    reported = False

    def report(url: str) -> None:
        nonlocal reported
        _render({"resource_url": url, "locked": True}, output, None)
        reported = True

    with _control_errors(output):
        try:
            from moneybin.mcp.remote.caller import foreground

            asyncio.run(foreground(_selected_profile(), report))
        except KeyboardInterrupt:
            return
        except (ImportError, OSError, ValueError, RuntimeError):
            if reported:
                typer.echo("Remote session ended unexpectedly.", err=True)
                raise typer.Exit(1) from None
            raise UserError(
                "Remote startup unavailable. Check profile setup and the verified MoneyBin runtime.",
                code=error_codes.INFRA_SETUP_REQUIRED,
            ) from None


@app.command("status")
def remote_status(
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,
    json_fields: str | None = json_fields_option,
    no_pager: bool = no_pager_option,
) -> None:
    """Read safe session status. Quiet preserves results; no optional chatter.

    Scalar status has no row projection; --json-fields does not apply.
    """
    with _control_errors(output):
        client, settings = _operator()
        _render(
            _request(client.status()),
            output,
            settings,
            json_fields=json_fields,
            no_pager=no_pager,
        )


@app.command("connections")
def remote_connections(
    limit: int = typer.Option(
        5, "--limit", min=1, max=5, help="Recipients per page (1–5)"
    ),
    cursor: str | None = typer.Option(
        None, "--cursor", help="Opaque cursor from the previous page"
    ),
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,
    json_fields: str | None = json_fields_option,
    no_pager: bool = no_pager_option,
) -> None:
    """Read one page of complete recipient terms. Quiet preserves all results.

    Available fields: connection, verified_host, approval, grant_id, revoked, expired.
    """
    if cursor is not None and (
        not cursor.strip() or len(cursor) > 256 or not cursor.isprintable()
    ):
        raise typer.BadParameter("Invalid connection cursor.", param_hint="--cursor")
    with _control_errors(output):
        client, settings = _operator()
        page = _request(client.connections(limit=limit, after=cursor))
        _render(
            [item.model_dump(mode="json") for item in page.items],
            output,
            settings,
            json_fields=json_fields,
            next_cursor=page.next_cursor,
            no_pager=no_pager,
        )


@app.command("unlock")
def remote_unlock(
    duration: str | None = typer.Option(
        None,
        "--duration",
        help="Positive integer with s, m, or h (e.g. 1h); bounded by profile maximum",
    ),
    output: OutputFormat = output_option,
) -> None:
    """Resume access for this Mac session or specify a shorter time limit."""
    match = re.fullmatch(r"([1-9][0-9]{0,8})([smh])", duration or "")
    if duration is not None and match is None:
        raise typer.BadParameter("Invalid unlock duration.", param_hint="--duration")
    seconds = (
        None
        if match is None
        else int(match[1]) * {"s": 1, "m": 60, "h": 3600}[match[2]]
    )
    with _control_errors(output):
        client, settings = _operator()
        if seconds is not None and seconds > settings.mcp.remote.unlock_lease_seconds:
            raise typer.BadParameter(
                "Unlock duration exceeds this profile's maximum.",
                param_hint="--duration",
            )
        if not _confirm(
            prompt=(
                f"Resume remote access for {settings.profile} until this Mac locks, sleeps or MoneyBin stops?"
                if seconds is None
                else f"Unlock remote access for {seconds} seconds?"
            ),
            yes=False,
            output=output,
            settings=settings,
        ):
            _render({"cancelled": True}, output, settings)
            return
        _render(
            _request(client.resume() if seconds is None else client.unlock(seconds)),
            output,
            settings,
        )


@app.command("lock")
def remote_lock(output: OutputFormat = output_option) -> None:
    """Withdraw unlock authority and drain admitted work."""
    with _control_errors(output):
        client, settings = _operator()
        _render(_request(client.lock()), output, settings)


@app.command("disable")
def remote_disable(output: OutputFormat = output_option) -> None:
    """Stop this profile's deployment and keep remote access disabled on restart."""
    with _control_errors(output):
        from moneybin.services.remote_access.disable import disable_remote_access

        profile = _selected_profile()
        receipt = _request(disable_remote_access(profile))
        _render(receipt.model_dump(mode="json"), output, None)


@app.command("revoke")
def remote_revoke(
    grant: str | None = typer.Option(None, "--grant", help="Grant ID to withdraw"),
    all_grants: bool = typer.Option(False, "--all", help="Withdraw all profile grants"),
    yes: bool = typer.Option(
        False, "--yes", "-y", help="Explicitly confirm withdrawal"
    ),
    output: OutputFormat = output_option,
) -> None:
    """Withdraw one grant or all grants after explicit confirmation."""
    if (grant is None) == (not all_grants):
        raise typer.BadParameter("Select exactly one of --grant or --all.")
    if grant is not None and (
        not grant.strip() or len(grant) > 256 or not grant.isprintable()
    ):
        raise typer.BadParameter("Invalid grant ID.", param_hint="--grant")
    with _control_errors(output):
        _client, settings = _operator()
        prompt = (
            "Revoke all profile grants?"
            if all_grants
            else f"Revoke grant {terminal_safe_text(grant)}?"
        )
        if not _confirm(prompt=prompt, yes=yes, output=output, settings=settings):
            _render({"cancelled": True}, output, settings)
            return
        from moneybin.services.remote_access.withdrawal import revoke_remote_access

        _render(
            _request(
                revoke_remote_access(
                    settings.profile, settings.mcp.remote, grant_id=grant
                )
            ),
            output,
            settings,
        )
