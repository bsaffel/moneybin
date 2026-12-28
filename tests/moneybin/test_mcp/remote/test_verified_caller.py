"""Only a verified callback binding selects a remote sharing grant."""

import asyncio
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock

import pytest

from moneybin.config import RemoteMCPConfig
from moneybin.database import get_database
from moneybin.mcp import sharing_consent
from moneybin.mcp.remote import app
from moneybin.mcp.remote.authority import RemoteAuthority, RemoteRequest
from moneybin.mcp.remote.context import current_remote_context, remote_request_scope
from moneybin.mcp.remote.egress import RequestHolder
from moneybin.mcp.remote.limits import RemoteLimits
from moneybin.mcp.sharing_consent import open_sharing_gate
from moneybin.privacy.disclosure import remote_host_for_recipient_name
from moneybin.services.consent_service import SHARING_CATEGORY, ConsentService
from tests.moneybin.test_mcp.remote.test_context import (
    active_request as _context_request,
)

authorized_request = _context_request


@pytest.mark.parametrize("transport", [None, "stdio"])
async def test_remote_scope_never_inherits_local_exemption(
    authorized_request: tuple[RemoteAuthority, RemoteRequest],
    monkeypatch: pytest.MonkeyPatch,
    transport: str | None,
) -> None:
    authority, request = authorized_request
    ctx = SimpleNamespace(transport=transport) if transport else None
    monkeypatch.setattr(sharing_consent, "_request_context", lambda: ctx)
    assert open_sharing_gate() is None
    with remote_request_scope(authority, request, profile_id="alpha"):
        gate = await asyncio.to_thread(open_sharing_gate)
        assert gate is not None and gate.host is None and not gate.granted()
    assert open_sharing_gate() is None


@pytest.mark.parametrize(
    "claim", ["claude-ai", None, "unknown", "cursor", "chatgpt", "codex", ["claude-ai"]]
)
@pytest.mark.parametrize("signed_client", [False, True])
async def test_admission_uses_only_verified_callback_host_for_consent(
    authorized_request: tuple[RemoteAuthority, RemoteRequest],
    monkeypatch: pytest.MonkeyPatch,
    mcp_db: object,
    claim: object,
    signed_client: bool,
) -> None:
    authority, request = authorized_request
    deployment = authority.deployment
    approval = request.grant.approval
    connection = approval.connection
    recipient = "chatgpt" if signed_client else "claude-ai"
    if signed_client:
        connection = connection.model_copy(
            update={
                "client_id": "https://chatgpt.com/oauth/client.json",
                "connection_id": "signed-connection",
            }
        )
        approval = approval.model_copy(update={"connection": connection})
    await authority.approve(
        approval.model_copy(update={"operations": frozenset({"reports.read"})})
    )
    host = remote_host_for_recipient_name(recipient)
    assert host is not None
    with get_database(read_only=False) as db:
        ConsentService(db).grant_host_consent(
            host=host,
            approved_via="cli_prompt",
            actor="test",
            category=SHARING_CATEGORY,
        )
    token = SimpleNamespace(
        client_id=connection.client_id,
        claims={
            "iss": connection.issuer,
            "sub": connection.subject,
            "resource": connection.resource,
            "connection_id": connection.connection_id,
            "moneybin_verified_host": claim,
        },
    )
    holder = RequestHolder()
    http = SimpleNamespace(scope={app.HOLDER_SCOPE_KEY: holder})
    monkeypatch.setattr(app, "get_http_request", lambda: http)
    monkeypatch.setattr(app, "get_access_token", lambda: token)
    monkeypatch.setattr(
        app, "get_current_profile", Mock(return_value=deployment.profile_id)
    )
    admission = app.RemoteAdmission(
        deployment, authority, RemoteLimits(RemoteMCPConfig())
    )
    context: Any = SimpleNamespace(
        message=SimpleNamespace(name="reports", arguments={})
    )

    async def invoke(context: object) -> None:
        remote = current_remote_context()
        assert remote is not None
        gate = await asyncio.to_thread(open_sharing_gate)
        assert gate is not None
        expected = claim == recipient
        assert gate.recipient_key == (f"remote:{recipient}" if expected else None)
        assert gate.granted(ledger) is expected

    # The minimal MCP fixture lacks production readiness stamps.
    with get_database(read_only=True) as ledger:
        await admission.on_call_tool(context, invoke)
    assert current_remote_context() is None
