"""Native forms through FastMCP and the MCP SDK, replacing only the wire."""

from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, PropertyMock

import pytest
from fastmcp import FastMCP
from fastmcp.server.context import Context
from mcp.server.connection import Connection
from mcp.server.session import ServerSession
from mcp.types import ClientCapabilities

from moneybin import error_codes
from moneybin.errors import UserError
from moneybin.mcp import confirmation, elicitation
from moneybin.mcp.direct_input import DirectInputRequiredError
from moneybin.mcp.tools.exports import (
    RedactionChoice,
    _select_redaction_mode,  # pyright: ignore[reportPrivateUsage]  # exercise the form before any export
)
from moneybin.metrics.registry import MCP_ELICITATIONS_TOTAL
from tests.moneybin.test_mcp.test_confirmation import (
    BINDING,
    _RecordingBroker,  # pyright: ignore[reportPrivateUsage]  # same token issuance guard
)


@pytest.fixture
def wire(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    channel = MagicMock(can_send_request=True)
    channel.send_raw_request = AsyncMock()
    connection = Connection(channel, protocol_version="2025-11-25")
    connection.client_capabilities = ClientCapabilities.model_validate({
        "elicitation": {"form": {}}
    })
    session = ServerSession(channel, connection)
    request = SimpleNamespace(
        session=session, protocol_version=session.protocol_version, request_id="test"
    )
    monkeypatch.setattr(Context, "request_context", PropertyMock(return_value=request))
    ctx = Context(FastMCP("synthetic"), session=session)
    monkeypatch.setattr(confirmation, "_active_context", lambda: ctx)
    monkeypatch.setattr("moneybin.mcp.tools.exports.get_context", lambda: ctx)
    monkeypatch.setattr(elicitation, "get_context", lambda: ctx)
    channel.connection = connection
    channel.request = request
    return channel


async def _confirm(
    broker: confirmation.ConfirmationBroker, token: str | None = None
) -> confirmation.ConfirmationGrant:
    return await confirmation.grant_confirmation_or_raise(
        binding=BINDING if token is None else None,
        message="Synthetic operation?",
        confirmation_token=token,
        broker=broker,
    )


@pytest.mark.parametrize(
    ("capability", "version", "can_send", "supported"),
    [
        ({}, "2025-06-18", True, True),
        ({"form": {}}, "2025-11-25", True, True),
        ({"url": {}, "form": {}}, "2025-11-25", True, True),
        ({"url": {}}, "2025-11-25", True, False),
        (None, "2025-11-25", True, False),
        ({"url": {}}, "2026-07-28", True, False),
        (None, "2026-07-28", False, False),
        ({"form": {}}, "2025-11-25", False, False),
    ],
)
async def test_form_route(
    wire: MagicMock, capability: object, version: str, can_send: bool, supported: bool
) -> None:
    wire.connection.client_capabilities = ClientCapabilities.model_validate({
        "elicitation": capability
    })
    wire.request.protocol_version = wire.connection.protocol_version = version
    wire.can_send_request = can_send
    wire.send_raw_request.return_value = {
        "action": "accept",
        "content": {"value": True},
    }
    broker = _RecordingBroker()
    before = _count("requested" if supported else "unsupported")
    if supported:
        grant = await _confirm(broker)
        grant.verify(BINDING)
        assert _count("requested") == before + 1
        assert not broker.issued
        method, params, _ = wire.send_raw_request.await_args.args
        assert method == "elicitation/create"
        schema = params["requestedSchema"]
        assert set(schema) == {"properties", "required", "type"}
        assert schema["required"] == ["value"]
        field = schema["properties"]["value"]
        assert field["type"] == "boolean" and field["title"] and field["description"]
    else:
        with pytest.raises(UserError) as required:
            await _confirm(broker)
        assert required.value.code == error_codes.MUTATION_CONFIRMATION_REQUIRED
        assert _count("unsupported") == before + 1
        [token] = broker.issued
        (await _confirm(broker, token)).verify(BINDING)
        with pytest.raises(UserError) as replay:
            await _confirm(broker, token)
        assert replay.value.code == error_codes.MUTATION_CONFIRMATION_REPLAYED
        with pytest.raises(UserError) as refused:
            await _select_redaction_mode(None)
        assert refused.value.code == error_codes.MUTATION_REDACTION_CHOICE_REQUIRED
        wire.send_raw_request.assert_not_awaited()


@pytest.mark.parametrize("modes", [{}, {"form": {}}, {"form": {}, "url": {}}])
async def test_modern_form_never_sends_backchannel_or_uses_token(
    wire: MagicMock, modes: dict[str, object]
) -> None:
    wire.connection.client_capabilities = ClientCapabilities.model_validate({
        "elicitation": modes
    })
    wire.request.protocol_version = wire.connection.protocol_version = "2026-07-28"
    wire.can_send_request = False
    broker = _RecordingBroker()
    with pytest.raises(DirectInputRequiredError):
        await _confirm(broker)
    assert not broker.issued
    token = broker.issue(BINDING, now=datetime.now(UTC))
    with pytest.raises(UserError) as refused:
        await _confirm(broker, token)
    assert refused.value.code == error_codes.MUTATION_INVALID_INPUT
    broker.consume(token, now=datetime.now(UTC)).verify(BINDING)
    wire.send_raw_request.assert_not_awaited()


@pytest.mark.parametrize("action", ["connect", "reconnect"])
async def test_direct_gsheet_sign_refusal_explains_unsafe_retry(
    wire: MagicMock, action: str
) -> None:
    wire.request.protocol_version = wire.connection.protocol_version = "2026-07-28"
    cli = f"moneybin gsheet {action} synthetic --sign negative_is_income"
    with pytest.raises(UserError) as refused:
        await elicitation.confirm_or_raise(
            "Invert amounts?",
            subject="This Google Sheets sign inversion",
            unchanged="no pull ran",
            cli_equivalent=cli,
            details={},
        )
    assert refused.value.code == error_codes.MUTATION_CONFIRMATION_REQUIRED
    assert refused.value.details == {"reason": "unsafe_retry"}
    assert "repeat" in refused.value.message and "no pull ran" in refused.value.message
    assert cli in (refused.value.hint or "")
    wire.send_raw_request.assert_not_awaited()


async def test_no_request_context_is_distinct_from_unsupported(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ctx = Context(FastMCP("synthetic"))
    monkeypatch.setattr(confirmation, "_active_context", lambda: ctx)
    before = _count("no_session")
    with pytest.raises(UserError) as required:
        await _confirm(_RecordingBroker())
    assert required.value.code == error_codes.MUTATION_CONFIRMATION_REQUIRED
    assert _count("no_session") == before + 1


async def test_capable_route_refuses_live_token_without_consuming(
    wire: MagicMock,
) -> None:
    broker = _RecordingBroker()
    token = broker.issue(BINDING, now=datetime.now(UTC))
    with pytest.raises(UserError) as refused:
        await _confirm(broker, token)
    assert refused.value.code == error_codes.MUTATION_INVALID_INPUT
    assert "without confirmation_token" in (refused.value.hint or "")
    wire.send_raw_request.assert_not_awaited()
    broker.consume(token, now=datetime.now(UTC)).verify(BINDING)


@pytest.mark.parametrize(
    "content",
    [{"value": "true"}, {"value": 1}, {"value": True, "extra": False}, {}, None],
)
async def test_invalid_confirmation_never_grants_or_issues(
    wire: MagicMock, content: object
) -> None:
    wire.send_raw_request.return_value = {"action": "accept", "content": content}
    broker = _RecordingBroker()
    with pytest.raises(UserError):
        await _confirm(broker)
    assert not broker.issued
    with pytest.raises(UserError):
        await elicitation.confirm_or_raise(
            "Invert?",
            subject="Sign",
            unchanged="pending",
            cli_equivalent="cli",
            details={},
        )


async def test_transport_failure_never_issues_or_reports_payload(
    wire: MagicMock,
) -> None:
    wire.send_raw_request.side_effect = RuntimeError("synthetic-private-payload")
    broker = _RecordingBroker()
    before = _count("error")
    with pytest.raises(UserError) as refused:
        await _confirm(broker)
    assert not broker.issued
    assert "synthetic-private-payload" not in str(refused.value)
    assert _count("error") == before + 1


def _count(outcome: str) -> float:
    count = MCP_ELICITATIONS_TOTAL.labels(site="confirmation_grant", outcome=outcome)
    return count._value.get()  # pyright: ignore[reportPrivateUsage]  # prometheus internals


@pytest.mark.parametrize("mode", ["redacted", "unredacted"])
async def test_export_requests_one_labelled_choice_unless_explicit(
    wire: MagicMock, mode: RedactionChoice
) -> None:
    assert await _select_redaction_mode(mode) == mode
    wire.send_raw_request.assert_not_awaited()
    wire.send_raw_request.return_value = {
        "action": "accept",
        "content": {"value": mode},
    }
    assert await _select_redaction_mode(None) == mode
    field = wire.send_raw_request.await_args.args[1]["requestedSchema"]["properties"][
        "value"
    ]
    assert field["enum"] == ["redacted", "unredacted"]
    assert field["title"] and field["description"]


@pytest.mark.parametrize(
    "content",
    [{"value": "redacted", "extra": True}, {"value": "invalid"}, {"value": []}],
)
async def test_export_refuses_invalid_choice(wire: MagicMock, content: object) -> None:
    wire.send_raw_request.return_value = {"action": "accept", "content": content}
    with pytest.raises(UserError) as refused:
        await _select_redaction_mode(None)
    assert refused.value.code == error_codes.MUTATION_REDACTION_CHOICE_REQUIRED
