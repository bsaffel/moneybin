"""gsheet_* MCP tools — Google Sheets connector.

User-controlled-storage `connect-*` family per
`.claude/rules/surface-design.md` verb vocabulary. Mirrors the CLI subgroup
1:1: `gsheet_connect` with no target runs the OAuth installed-app flow inside the local MCP
server process (opens the browser, listens on a 127.0.0.1 callback) so
agents can drive end-to-end onboarding without dropping the user to a
terminal. The MCP server is local-only today (per mcp.md
"Connection Model"); a hosted-MCP variant would need a return-URL shape
instead, but that's outside the launch trigger.

Connections that surface in drift_detected status carry an `actions[]` hint
pointing at `gsheet_connect(connection_id=...)` so an agent inspecting
status sees the recovery path without a second tool call.
"""

from __future__ import annotations

import asyncio
import json
import logging
import shlex
from collections.abc import Callable
from dataclasses import replace
from typing import TYPE_CHECKING, Any, Literal, cast

from fastmcp import FastMCP
from pydantic import JsonValue, StrictBool

from moneybin import error_codes
from moneybin.adapters.gsheet_adapters import (
    gsheet_connect_payload,
    gsheet_connection_row,
    gsheet_pull_rows,
)
from moneybin.config import get_settings
from moneybin.connectors.gsheet.errors import GSheetSignConfirmationRequiredError
from moneybin.connectors.gsheet.service_factory import (
    build_connection_service as _build_connection_service,
)
from moneybin.connectors.gsheet.service_factory import (
    build_oauth_client as _build_oauth_client,
)
from moneybin.connectors.gsheet.service_factory import (
    build_pull_service as _build_pull_service,
)
from moneybin.error_codes import INFRA_NOT_FOUND
from moneybin.errors import UserError
from moneybin.mcp._registration import register
from moneybin.mcp.confirmation import (
    ConfirmationBinding,
    ConfirmationGrant,
    grant_confirmation_or_raise,
)
from moneybin.mcp.decorator import mcp_tool
from moneybin.mcp.tools.import_tools import accounts_created_action
from moneybin.privacy.payloads.gsheet import (
    GsheetCoarsePayload,
    GsheetConnectAuthView,
    GsheetConnectBindingView,
    GsheetConnectCoarsePayload,
    GsheetConnectionsView,
    GsheetDisconnectCoarsePayload,
    GsheetPullPayload,
    GsheetStatusView,
)
from moneybin.privacy.sensitivity import Sensitivity
from moneybin.protocol.envelope import (
    ResponseEnvelope,
    build_envelope,
)

if TYPE_CHECKING:
    from moneybin.connectors.gsheet.connection_service import (
        ConnectionRequest,
        ConnectResult,
    )

logger = logging.getLogger(__name__)


def _reconnect_hint(connection_id: str) -> str:
    """Build the actions[] hint that points an agent at the reconnect path."""
    return (
        f"Use gsheet_connect(connection_id='{connection_id}') to "
        "re-detect and reconnect this binding."
    )


def _connect(req: ConnectionRequest) -> ConnectResult:
    """Run a blocking connect attempt with its service lifetime on one thread."""
    with _build_connection_service() as service:
        return service.connect(req, actor="mcp")


def _reconnect(
    connection_id: str,
    *,
    yes: bool,
    human_sign_confirmation: bool,
) -> ConnectResult:
    """Run a blocking reconnect attempt with its service lifetime on one thread."""
    with _build_connection_service() as service:
        return service.reconnect(
            connection_id,
            yes=yes,
            human_sign_confirmation=human_sign_confirmation,
            actor="mcp",
        )


def _sign_confirmation_message(
    error: GSheetSignConfirmationRequiredError,
) -> str:
    """Explain the exact header evidence and ledger-wide safety consequence."""
    return (
        f"Google Sheets detected amount header {error.evidence_header!r} and inferred "
        f"{error.proposed_convention!r}. This would invert every transaction amount: "
        "charges become expenses and payments become credits. Confirm this "
        "whole-ledger polarity?"
    )


def _connect_cli_equivalent(
    req: ConnectionRequest,
    error: GSheetSignConfirmationRequiredError,
) -> str:
    """Reproduce the public connect request with an explicit human sign choice."""
    parts = ["moneybin", "gsheet", "connect", req.url]
    for flag, value in (
        ("--adapter", req.adapter),
        ("--alias", req.alias),
        ("--account", req.account),
        ("--new-account", req.new_account),
    ):
        if value is not None:
            parts.extend((flag, value))
    if req.column_mapping is not None:
        parts.extend((
            "--column-mapping",
            json.dumps(req.column_mapping, separators=(",", ":"), sort_keys=True),
        ))
    if req.yes:
        parts.append("--yes")
    if req.accept_seed_fallback:
        parts.append("--accept-seed-fallback")
    if req.no_initial_pull:
        parts.append("--no-initial-pull")
    parts.extend(("--sign", error.proposed_convention))
    return shlex.join(parts)


def _reconnect_cli_equivalent(
    connection_id: str,
    *,
    yes: bool,
    error: GSheetSignConfirmationRequiredError,
) -> str:
    """Reproduce the public reconnect request with an explicit human sign choice."""
    parts = ["moneybin", "gsheet", "reconnect", connection_id]
    if yes:
        parts.append("--yes")
    parts.extend(("--sign", error.proposed_convention))
    return shlex.join(parts)


def _authorize(*, force_reauth: bool) -> str:
    """Run the browser consent flow unless a refresh token is already stored."""
    oauth = _build_oauth_client()
    if oauth.is_authorized() and not force_reauth:
        return "already_authorized"
    oauth.authorize()
    return "authorized"


async def _with_sign_confirmation(
    attempt: Callable[[bool], ConnectResult],
    *,
    unchanged: str,
    cli_equivalent: Callable[[GSheetSignConfirmationRequiredError], str],
    details: dict[str, Any] | None = None,
) -> ConnectResult:
    """Run ``attempt``, asking the human before a whole-ledger sign inversion.

    The agent cannot ratify that inference through a tool parameter: only an
    accepted prompt retries, with ``True`` for the human's confirmation.
    """
    try:
        return await asyncio.to_thread(attempt, False)
    except GSheetSignConfirmationRequiredError as error:
        from moneybin.mcp.elicitation import confirm_or_raise

        await confirm_or_raise(
            _sign_confirmation_message(error),
            subject="This Google Sheets sign inversion",
            unchanged=unchanged,
            cli_equivalent=cli_equivalent(error),
            details={
                **(details or {}),
                "evidence_header": error.evidence_header,
                "proposed_convention": error.proposed_convention,
            },
        )
        return await asyncio.to_thread(attempt, True)


def _binding_view(
    kind: Literal["new", "reconnect"], result: ConnectResult
) -> GsheetConnectBindingView:
    """Project a connect or reconnect result."""
    payload = gsheet_connect_payload(result)
    return GsheetConnectBindingView(
        kind=kind,
        connection=payload.connection,
        detection=payload.detection,
        initial_pull=payload.initial_pull,
    )


def _connections_envelope(
    data: GsheetConnectionsView | GsheetStatusView,
) -> ResponseEnvelope[GsheetCoarsePayload]:
    """Build a Google Sheets view with its counts and drift hint."""
    # The hint reads `connection_id` and `status` before the decorator masks the
    # payload, and `actions[]` is never masked. That is safe only while both
    # classes pass through, which
    # `test_connection_drift_hint_reads_only_passthrough_classes` pins.
    return build_envelope(
        data=data,
        total_count=len(data.connections),
        returned_count=len(data.connections),
        actions=[
            _reconnect_hint(row.connection_id)
            for row in data.connections
            if row.status == "drift_detected"
        ],
    )


@mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.MEDIUM)
def gsheet(
    view: Literal["connections", "status"] = "connections",
    connection_id: str | None = None,
) -> ResponseEnvelope[GsheetCoarsePayload]:
    """Read the Google Sheets connection collection or health status."""
    if view == "connections" and connection_id is not None:
        raise UserError(
            "connection_id is valid only for the status view.",
            code=error_codes.GSHEET_CONNECTION_ID_NOT_ALLOWED,
        )

    with _build_connection_service() as service:
        if connection_id is None:
            connections = service.list_connections()
        else:
            single = service.get(connection_id)
            if single is None:
                raise UserError(
                    "No Google Sheets connection found for the supplied ID.",
                    code=INFRA_NOT_FOUND,
                    hint="Use gsheet(view='connections') to list known IDs.",
                )
            connections = [single]
    rows = [gsheet_connection_row(connection) for connection in connections]
    if view == "connections":
        return _connections_envelope(GsheetConnectionsView(connections=rows))
    return _connections_envelope(GsheetStatusView(connections=rows))


@mcp_tool(
    read_only=False,
    idempotent=False,
    open_world=True,
    timeout_seconds=180.0,
    dynamic_classification=True,
    maximum_sensitivity=Sensitivity.MEDIUM,
)
async def gsheet_connect(
    url: str | None = None,
    connection_id: str | None = None,
    force_reauth: StrictBool = False,
    adapter: str | None = None,
    alias: str | None = None,
    account: str | None = None,
    new_account: str | None = None,
    column_mapping: dict[str, str] | None = None,
    confirm_mapping: StrictBool = False,
    accept_seed_fallback: StrictBool = False,
    no_initial_pull: StrictBool = False,
) -> ResponseEnvelope[GsheetConnectCoarsePayload]:
    """Authenticate, connect, or reconnect through one mode-aware workflow.

    account attributes every row to one existing account (name, handle or id);
    new_account names one to create for them. Omit both for a sheet with its own
    account column: each row is attributed to the account it names, and new
    accounts reach the account-link review queue.
    """
    if url is not None and connection_id is not None:
        raise UserError(
            "url and connection_id select different modes and cannot be combined.",
            code=error_codes.GSHEET_CONNECT_MODE_CONFLICT,
        )
    if url is None and connection_id is None:
        auth_only = {
            "adapter": adapter,
            "alias": alias,
            "account": account,
            "new_account": new_account,
            "column_mapping": column_mapping,
            "confirm_mapping": bool(confirm_mapping),
            "accept_seed_fallback": bool(accept_seed_fallback),
            "no_initial_pull": bool(no_initial_pull),
        }
        supplied = sorted(key for key, value in auth_only.items() if value)
        if supplied:
            raise UserError(
                f"Authentication-only mode does not accept: {', '.join(supplied)}.",
                code=error_codes.GSHEET_AUTH_ARGUMENT_CONFLICT,
            )
        return build_envelope(
            data=GsheetConnectAuthView(
                status=await asyncio.to_thread(
                    _authorize, force_reauth=bool(force_reauth)
                )
            ),
            actions=[
                "Use gsheet_connect(url=...) to create a connection when ready.",
            ],
        )
    if force_reauth:
        oauth = _build_oauth_client()
        await asyncio.to_thread(oauth.authorize)
    if url is not None:
        from moneybin.connectors.gsheet.connection_service import ConnectionRequest

        req = ConnectionRequest(
            url=url,
            adapter=adapter,
            alias=alias,
            account=account,
            new_account=new_account,
            column_mapping=column_mapping,
            yes=bool(confirm_mapping),
            no_initial_pull=bool(no_initial_pull),
            accept_seed_fallback=bool(accept_seed_fallback),
        )
        result = await _with_sign_confirmation(
            lambda confirmed: _connect(replace(req, human_sign_confirmation=confirmed)),
            unchanged="the connection was not created and no initial pull ran",
            cli_equivalent=lambda error: _connect_cli_equivalent(req, error),
        )
        actions = [
            f"Run gsheet_pull(connection_id='{result.connection.connection_id}') to refresh.",
            "Use gsheet(view='status') to check connection health going forward.",
        ]
        if result.initial_pull_status not in (None, "complete"):
            actions.insert(
                0,
                f"Initial pull returned status={result.initial_pull_status!r}; "
                "run gsheet(view='status') before assuming data is loaded.",
            )
        view = _binding_view("new", result)
        if view.initial_pull and (
            minted := accounts_created_action(len(view.initial_pull.accounts_created))
        ):
            actions.append(minted)
        return build_envelope(data=view, actions=actions)
    unsupported = {
        "adapter": adapter,
        "alias": alias,
        "account": account,
        "new_account": new_account,
        "column_mapping": column_mapping,
        "accept_seed_fallback": bool(accept_seed_fallback),
        "no_initial_pull": bool(no_initial_pull),
    }
    supplied = sorted(key for key, value in unsupported.items() if value)
    if supplied:
        raise UserError(
            f"Reconnect mode does not accept: {', '.join(supplied)}.",
            code=error_codes.GSHEET_RECONNECT_ARGUMENT_CONFLICT,
        )
    # Validated above: without a url, connection_id selects this mode.
    target = cast(str, connection_id)
    yes = bool(confirm_mapping)
    result = await _with_sign_confirmation(
        lambda confirmed: _reconnect(
            target, yes=yes, human_sign_confirmation=confirmed
        ),
        unchanged=f"connection '{target}' was not re-pinned or pulled",
        cli_equivalent=lambda error: _reconnect_cli_equivalent(
            target, yes=yes, error=error
        ),
        details={"connection_id": target},
    )
    return build_envelope(
        data=_binding_view("reconnect", result),
        actions=[
            "Use gsheet(view='status', connection_id=...) to verify the connection.",
        ],
    )


def _json_value(value: object) -> JsonValue:
    """Convert database scalars and nested rows into canonical JSON values."""
    import json

    return cast(JsonValue, json.loads(json.dumps(value, default=str, sort_keys=True)))


def _purge_binding(plan: Any) -> ConfirmationBinding:
    """Bind a purge to its complete live connection and raw-row before-state."""
    return ConfirmationBinding(
        arguments={
            "connection_id": plan.connection_id,
            "state": "absent",
            "connection_before_state": _json_value(plan.connection_before_state),
            "raw_before_state": _json_value(plan.raw_before_state),
            "account_before_state": _json_value(plan.account_before_state),
        },
        resolved_ids=(plan.connection_id,),
        actor="mcp",
        profile=get_settings().profile,
        authorization_context="local-profile",
        operation_kind="gsheet_disconnect_absent",
        blast_radius=plan.blast_radius,
    )


def _plan_gsheet_purge(connection_id: str) -> Any:
    """Build the purge plan outside the MCP event loop."""
    with _build_connection_service() as service:
        return service.plan_purge(connection_id)


def _disconnect_gsheet(connection_id: str) -> None:
    """Persist a reversible disconnect outside the MCP event loop."""
    with _build_connection_service() as service:
        service.disconnect(connection_id, purge=False, actor="mcp")


def _purge_gsheet_confirmed(
    connection_id: str,
    grant: ConfirmationGrant,
) -> None:
    """Apply an exactly confirmed purge outside the MCP event loop."""
    with _build_connection_service() as service:
        service.purge_confirmed(
            connection_id,
            verify=lambda live: grant.verify(_purge_binding(live)),
            actor="mcp",
        )


@mcp_tool(
    read_only=False,
    idempotent=False,
    destructive=True,
    open_world=True,
    timeout_seconds=180.0,
    dynamic_classification=True,
    maximum_sensitivity=Sensitivity.MEDIUM,
)
async def gsheet_disconnect(
    connection_id: str,
    state: Literal["disconnected", "absent"] = "disconnected",
    confirmation_token: str | None = None,
) -> ResponseEnvelope[GsheetDisconnectCoarsePayload]:
    """Set a reversible disconnected state or exactly confirmed absence."""
    if state == "disconnected":
        if confirmation_token is not None:
            raise UserError(
                "confirmation_token is valid only for state='absent'.",
                code=error_codes.GSHEET_CONFIRMATION_NOT_ALLOWED,
            )
        await asyncio.to_thread(_disconnect_gsheet, connection_id)
        return build_envelope(
            data=GsheetDisconnectCoarsePayload(
                kind="disconnected",
                connection_id=connection_id,
                status="disconnected",
                purged=False,
            ),
            actions=[
                "Use gsheet_connect(connection_id=...) to reconnect this binding.",
            ],
        )

    plan = await asyncio.to_thread(_plan_gsheet_purge, connection_id)
    binding = _purge_binding(plan)
    grant: ConfirmationGrant = await grant_confirmation_or_raise(
        binding=binding if confirmation_token is None else None,
        message=(
            "Permanently remove this exact Google Sheets connection and all "
            f"{plan.rows_to_delete} raw rows?"
        ),
        confirmation_token=confirmation_token,
    )
    await asyncio.to_thread(_purge_gsheet_confirmed, connection_id, grant)
    before = plan.connection_before_state
    return build_envelope(
        data=GsheetDisconnectCoarsePayload(
            kind="absent",
            connection_id=connection_id,
            status="purged",
            purged=True,
            recovery={
                "reversible": False,
                "spreadsheet_id": before["spreadsheet_id"],
                "sheet_gid": before["sheet_gid"],
                "adapter": before["adapter"],
                "alias": before.get("alias"),
                "account_id": before.get("account_id"),
            },
        ),
        actions=[
            "This purge is permanent. Recreate the connection from its Google "
            "Sheets URL to resume future pulls.",
        ],
    )


@mcp_tool(read_only=False, idempotent=False, open_world=True)
def gsheet_pull(
    connection_id: str | None = None,
) -> ResponseEnvelope[GsheetPullPayload]:
    """Pull one Google Sheets connection by ID, or every healthy connection.

    There is no undo: the sheet is the source of truth, and the next pull
    reconciles with it.
    """
    with _build_pull_service() as service:
        results = (
            service.pull_all_healthy()
            if connection_id is None
            else [service.pull_connection(connection_id)]
        )
    actions: list[str] = []
    for result in results:
        if result.status == "drift_detected":
            actions.append(_reconnect_hint(result.connection_id))
        elif result.status == "auth_expired":
            actions.append("Use gsheet_connect(force_reauth=True) to authenticate.")
    pulls = gsheet_pull_rows(results)
    if minted := accounts_created_action(sum(len(p.accounts_created) for p in pulls)):
        actions.append(minted)
    return build_envelope(data=GsheetPullPayload(pulls=pulls), actions=actions)


def register_gsheet_tools(mcp: FastMCP) -> None:
    """Register the standard four-boundary Google Sheets workflow."""
    for callback, name, description in (
        (gsheet, "gsheet", "Read connections or connection health."),
        (
            gsheet_connect,
            "gsheet_connect",
            "Connect a sheet with url, reconnect with connection_id, or omit "
            "both to authenticate only. Passing both is an error. "
            "Naming an account is required only when the sheet has no account "
            "column: pass account (name, handle or id) for an existing one or "
            "new_account to name a new one. Omit both for a sheet that names "
            "its own accounts, and each row is filed under the account it names.",
        ),
        (gsheet_pull, "gsheet_pull", "Pull one or all connections."),
        (
            gsheet_disconnect,
            "gsheet_disconnect",
            "Soft-disconnect or exactly confirm a permanent purge.",
        ),
    ):
        register(mcp, callback, name, description)
