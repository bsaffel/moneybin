"""Tests for the consolidated sync MCP workflow."""

from __future__ import annotations

from collections.abc import Generator
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Literal
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastmcp import FastMCP
from fastmcp.server.elicitation import AcceptedElicitation

import moneybin.mcp.tools.sync as sync_module
from moneybin.connectors.sync_auth import SyncAuthResult, SyncLogoutResult
from moneybin.connectors.sync_models import LinkInitiateResponse
from moneybin.errors import UserError
from moneybin.mcp.tools.sync import register_sync_tools
from moneybin.services.sync_server_address import (
    SUGGESTED_SERVER_URL,
    AddressPlan,
    LoginStart,
)

_EXPECTED_TOOLS = {
    "sync_link",
    "sync_disconnect",
    "sync_pull",
    "sync_status",
}


@pytest.mark.unit
async def test_register_sync_tools_registers_expected_tools() -> None:
    """Expected sync tools register; schedule stubs/login/logout/key-rotate excluded."""
    srv = FastMCP("test")
    register_sync_tools(srv)
    names = {t.name for t in await srv._list_tools()}  # pyright: ignore[reportPrivateUsage]
    assert names == _EXPECTED_TOOLS
    assert "sync_login" not in names
    assert "sync_logout" not in names
    assert "sync_key_rotate" not in names
    assert "sync_rotate_key" not in names
    assert "sync_schedule_set" not in names
    assert "sync_schedule_show" not in names
    assert "sync_schedule_remove" not in names


@pytest.mark.unit
async def test_sync_workflow_status_accepts_optional_session_id() -> None:
    srv = FastMCP("test")
    register_sync_tools(srv)
    tool = next(t for t in await srv._list_tools() if t.name == "sync_status")  # pyright: ignore[reportPrivateUsage]

    assert tool.parameters["properties"]["session_id"] == {
        "anyOf": [{"type": "string"}, {"type": "null"}],
        "default": None,
    }
    assert tool.output_schema is None


@pytest.mark.unit
async def test_sync_workflow_renders_explicit_auth_variants() -> None:
    """Existing tools carry strict login/status/logout variants without new names."""
    srv = FastMCP("test")
    register_sync_tools(srv)
    tools = {tool.name: tool for tool in await srv._list_tools()}  # pyright: ignore[reportPrivateUsage]

    assert tools["sync_link"].parameters["properties"]["mode"] == {
        "default": "institution",
        "enum": ["institution", "login"],
        "type": "string",
    }
    assert tools["sync_status"].parameters["properties"]["auth_session_id"] == {
        "anyOf": [{"type": "string"}, {"type": "null"}],
        "default": None,
    }
    assert tools["sync_disconnect"].parameters["properties"]["mode"] == {
        "default": "institution",
        "enum": ["institution", "logout"],
        "type": "string",
    }
    assert tools["sync_disconnect"].parameters["properties"]["confirmation_token"] == {
        "anyOf": [{"type": "string"}, {"type": "null"}],
        "default": None,
    }
    assert tools["sync_disconnect"].parameters["properties"]["provider_item_id"] == {
        "anyOf": [{"type": "string"}, {"type": "null"}],
        "default": None,
    }


@pytest.mark.unit
@pytest.mark.parametrize(
    "expiration", ["2026-07-19T00:15:00+00:00", "2026-07-18T20:15:00-04:00"]
)
@patch("moneybin.mcp.tools.sync._build_sync_auth_service")
async def test_sync_link_login_begins_nonblocking_safe_session(
    mock_build: MagicMock,
    expiration: str,
) -> None:
    mock_build.return_value.begin.return_value = SyncAuthResult(
        auth_session_id="syncauth_abc",
        status="pending",
        user_code="ABCD-EFGH",
        verification_url="https://auth.example/activate?code=ABCD-EFGH",
        expiration=expiration,
    )

    envelope = await sync_module.sync_link(mode="login")

    assert envelope.data.kind == "auth"
    assert envelope.data.status == "pending"
    assert envelope.data.auth_session_id == "syncauth_abc"
    assert "device_code" not in envelope.to_dict()["data"]
    assert any("sync_status" in action for action in envelope.actions)

    assert envelope.data.expiration == "2026-07-19T00:15:00.000000Z"
    assert envelope.to_dict()["data"]["expiration"] == "2026-07-19T00:15:00.000000Z"


@pytest.mark.unit
@patch("moneybin.mcp.tools.sync._build_sync_auth_service")
async def test_local_login_directs_user_to_broker_console(
    mock_build: MagicMock,
) -> None:
    mock_build.return_value.begin.return_value = SyncAuthResult(
        auth_session_id="syncauth_abc",
        status="pending",
        user_code="a" * 32,
        verification_url=None,
        expiration="2026-07-19T00:15:00+00:00",
    )
    result = await sync_module.sync_link(mode="login")
    assert "moneybin-sync approve-device" in result.actions[0]
    assert "profile_id" in result.actions[0]
    assert "moneybin profile show <name>" in result.actions[0]
    assert "sync_status" in result.actions[1]


@pytest.mark.unit
@pytest.mark.parametrize(
    "expiration", ["2026-07-19T00:15:00+00:00", "2026-07-18T20:15:00-04:00"]
)
@patch("moneybin.mcp.tools.sync._build_sync_auth_service")
async def test_sync_status_completes_auth_session_idempotently(
    mock_build: MagicMock,
    expiration: str,
) -> None:
    mock_build.return_value.status.return_value = SyncAuthResult(
        auth_session_id="syncauth_abc",
        status="authenticated",
        user_code="ABCD-EFGH",
        verification_url="https://auth.example/activate?code=ABCD-EFGH",
        expiration=expiration,
        replayed=True,
    )

    envelope = await sync_module.sync_status(auth_session_id="syncauth_abc")

    assert envelope.data.kind == "auth"
    assert envelope.data.status == "authenticated"
    assert envelope.data.replayed is True
    mock_build.return_value.status.assert_called_once_with("syncauth_abc")

    assert envelope.data.expiration == "2026-07-19T00:15:00.000000Z"
    assert envelope.to_dict()["data"]["expiration"] == "2026-07-19T00:15:00.000000Z"


@pytest.mark.unit
@patch("moneybin.mcp.tools.sync._build_sync_auth_service")
async def test_sync_disconnect_logout_clears_scoped_auth(
    mock_build: MagicMock,
) -> None:
    mock_build.return_value.logout.return_value = SyncLogoutResult(
        status="logged_out",
        cleared_auth_sessions=2,
    )

    envelope = await sync_module.sync_disconnect(mode="logout")

    assert envelope.data.kind == "auth"
    assert envelope.data.status == "logged_out"
    assert envelope.data.cleared_auth_sessions == 2
    assert any("sync_link" in action for action in envelope.actions)


@pytest.mark.unit
@patch("moneybin.mcp.tools.sync._build_sync_auth_service")
async def test_sync_disconnect_logout_rejects_confirmation_token(
    mock_build: MagicMock,
) -> None:
    envelope = await sync_module.sync_disconnect(
        mode="logout",
        confirmation_token="institution-only-token",  # noqa: S106  # opaque test token
    )

    assert envelope.error is not None
    assert envelope.error.code == "sync_confirmation_not_allowed"
    mock_build.return_value.logout.assert_not_called()


@pytest.mark.unit
async def test_sync_disconnect_logout_rejects_provider_item_id() -> None:
    envelope = await sync_module.sync_disconnect(
        mode="logout", provider_item_id="item_a"
    )
    assert envelope.error is not None
    assert envelope.error.code == "sync_disconnect_mode_conflict"


@pytest.mark.unit
@patch("moneybin.mcp.tools.sync._build_sync_auth_service")
async def test_sync_disconnect_logout_rejects_absent_state(
    mock_build: MagicMock,
) -> None:
    envelope = await sync_module.sync_disconnect(mode="logout", state="absent")
    assert envelope.error is not None
    assert envelope.error.code == "sync_disconnect_mode_conflict"
    mock_build.return_value.logout.assert_not_called()


@pytest.mark.unit
@pytest.mark.parametrize(
    ("link_type", "warned"), [("token_paste", True), ("widget_flow", False)]
)
@patch("moneybin.mcp.tools.sync._build_sync_service")
async def test_sync_link_warns_against_pasting_a_simplefin_token(
    mock_build: MagicMock,
    link_type: Literal["token_paste", "widget_flow"],
    warned: bool,
) -> None:
    service = mock_build.return_value.__enter__.return_value
    service.initiate_link.return_value = LinkInitiateResponse(
        session_id="sess_abc",
        link_url="https://broker.example/link",
        link_type=link_type,
        expiration=datetime(2026, 7, 19, tzinfo=UTC),
    )

    envelope = await sync_module.sync_link()

    assert any("never paste it into chat" in a for a in envelope.actions) is warned
    assert any("sync_status(session_id='sess_abc')" in a for a in envelope.actions)


# --- sync_link(mode="login", server_url=...) --------------------------------

_SERVER = "https://sync.example.test"


def _plan(change: str, *, unencrypted: bool = False, url: str = _SERVER) -> AddressPlan:
    return AddressPlan(url=url, change=change, unencrypted=unencrypted)  # type: ignore[arg-type]  # test literal


@pytest.fixture
def address() -> Generator[MagicMock, None, None]:
    """The address service, with a login that would succeed if reached."""
    with (
        patch.object(sync_module, "sync_server_address") as service,
        patch.object(sync_module, "SyncAuthService") as auth_service,
        patch.object(sync_module, "get_settings") as settings,
    ):
        settings.return_value.profile = "alice"
        settings.return_value.sync.server_url = None
        service.LOGIN_COMMAND = "moneybin sync login --server <url>"
        service.start_login.return_value = LoginStart(
            client=MagicMock(), challenge=MagicMock(name="challenge"), outcome="saved"
        )
        auth_service.return_value.begin.return_value = SyncAuthResult(
            auth_session_id="syncauth_abc",
            status="pending",
            user_code="ABCD-EFGH",
            verification_url="https://auth.example/activate?code=ABCD-EFGH",
            expiration="2026-07-19T00:15:00+00:00",
        )
        service.auth_service = auth_service
        yield service


@contextmanager
def _prompt(answer: object) -> Generator[AsyncMock, None, None]:
    """A client that shows the confirmation prompt and answers it."""
    ctx = MagicMock()
    ctx.elicit = AsyncMock(return_value=answer)

    def _supports(_ctx: object) -> bool:
        return True

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr("moneybin.mcp.confirmation._active_context", lambda: ctx)
        mp.setattr("moneybin.mcp.confirmation.supports_elicitation", _supports)
        yield ctx.elicit


@pytest.mark.unit
async def test_sync_link_server_url_is_login_only(address: MagicMock) -> None:
    envelope = await sync_module.sync_link(server_url=_SERVER)

    assert envelope.error is not None
    assert envelope.error.code == "sync_link_mode_conflict"
    address.plan_server_address.assert_not_called()


@pytest.mark.unit
@patch("moneybin.mcp.tools.sync._build_sync_service")
async def test_sync_link_async_institution_forwards_provider_and_connection(
    mock_build: MagicMock,
) -> None:
    service = mock_build.return_value.__enter__.return_value
    service.initiate_link.return_value = LinkInitiateResponse(
        session_id="sess_simplefin",
        link_url="https://sync.example.test/link/session",
        link_type="token_paste",
        expiration=datetime(2026, 7, 19, tzinfo=UTC),
    )

    envelope = await sync_module.sync_link(
        institution="Example Bank", provider="simplefin", connection_id="connection-1"
    )

    assert envelope.error is None
    assert envelope.data.session_id == "sess_simplefin"
    assert envelope.data.link_type == "token_paste"
    service.initiate_link.assert_called_once_with(
        institution="Example Bank", provider="simplefin", connection_id="connection-1"
    )


@pytest.mark.unit
@pytest.mark.parametrize("server_url", [None, _SERVER])
@pytest.mark.parametrize(
    ("institution", "provider", "connection_id"),
    [
        ("Example Bank", None, None),
        (None, "simplefin", None),
        (None, None, "connection-1"),
    ],
)
async def test_sync_link_login_refuses_institution_selectors_before_side_effects(
    address: MagicMock,
    institution: str | None,
    provider: Literal["plaid", "simplefin"] | None,
    connection_id: str | None,
    server_url: str | None,
) -> None:
    with patch.object(sync_module, "grant_confirmation_or_raise") as prompt:
        envelope = await sync_module.sync_link(
            mode="login",
            institution=institution,
            provider=provider,
            connection_id=connection_id,
            server_url=server_url,
        )

    assert envelope.error is not None
    assert envelope.error.code == "sync_link_mode_conflict"
    prompt.assert_not_called()
    address.plan_server_address.assert_not_called()
    address.start_login.assert_not_called()
    address.build_sync_client.assert_not_called()
    address.auth_service.assert_not_called()


@pytest.mark.unit
async def test_sync_link_new_server_url_is_saved_after_a_person_confirms(
    address: MagicMock,
) -> None:
    address.plan_server_address.return_value = _plan("first")

    with _prompt(AcceptedElicitation(data=True)) as elicit:
        envelope = await sync_module.sync_link(mode="login", server_url=_SERVER)

    assert envelope.error is None, envelope.error
    assert _SERVER in elicit.call_args.args[0]
    address.start_login.assert_called_once_with(
        address.plan_server_address.return_value
    )
    # The device code that proved the server answers is the one login uses.
    address.auth_service.return_value.begin.assert_called_once_with(
        challenge=address.start_login.return_value.challenge
    )
    assert envelope.data.auth_session_id == "syncauth_abc"


@pytest.mark.unit
async def test_sync_link_prompt_says_when_it_replaces_or_is_unencrypted(
    address: MagicMock,
) -> None:
    address.plan_server_address.return_value = _plan("replace", unencrypted=True)

    with _prompt(AcceptedElicitation(data=True)) as elicit:
        await sync_module.sync_link(mode="login", server_url=_SERVER)

    message = elicit.call_args.args[0]
    assert "replace" in message.lower()
    assert "not encrypted" in message


@pytest.mark.unit
async def test_sync_link_refuses_when_the_address_changed_during_the_prompt(
    address: MagicMock,
) -> None:
    """Approval of a first save must not authorize a replace that appeared since."""
    address.plan_server_address.side_effect = [_plan("first"), _plan("replace")]

    with _prompt(AcceptedElicitation(data=True)):
        envelope = await sync_module.sync_link(mode="login", server_url=_SERVER)

    assert envelope.error is not None
    address.start_login.assert_not_called()


@pytest.mark.unit
async def test_sync_link_declined_server_url_contacts_and_saves_nothing(
    address: MagicMock,
) -> None:
    address.plan_server_address.return_value = _plan("first")

    with _prompt(AcceptedElicitation(data=False)):
        envelope = await sync_module.sync_link(mode="login", server_url=_SERVER)

    assert envelope.error is not None
    address.start_login.assert_not_called()


@pytest.mark.unit
async def test_sync_link_server_url_is_refused_when_the_client_cannot_prompt(
    address: MagicMock,
) -> None:
    """No token is issued: the calling agent could redeem it for its own choice."""
    address.plan_server_address.return_value = _plan("first")

    envelope = await sync_module.sync_link(mode="login", server_url=_SERVER)

    assert envelope.error is not None
    assert envelope.error.code == "mutation_confirmation_required"
    assert "moneybin sync login --server" in (envelope.error.hint or "")
    assert "confirmation_token" not in str(envelope.to_dict())
    address.start_login.assert_not_called()


@pytest.mark.unit
async def test_sync_link_server_url_equal_to_the_current_one_needs_no_prompt(
    address: MagicMock,
) -> None:
    address.plan_server_address.return_value = _plan("unchanged")
    address.start_login.return_value = LoginStart(
        client=MagicMock(), challenge=None, outcome="unchanged"
    )

    envelope = await sync_module.sync_link(mode="login", server_url=_SERVER)

    assert envelope.error is None, envelope.error
    address.auth_service.return_value.begin.assert_called_once_with(challenge=None)


def _not_configured() -> UserError:
    return UserError(
        "No sync server address is configured for this profile.",
        code="sync_server_not_configured",
        hint="Run 'moneybin sync login --server <url>'.",
    )


@pytest.fixture
def unconfigured(address: MagicMock) -> Generator[MagicMock, None, None]:
    """No address saved: a login without server_url must propose the local one."""
    address.SUGGESTED_SERVER_URL = SUGGESTED_SERVER_URL
    with patch.object(
        sync_module, "_build_sync_auth_service", side_effect=_not_configured()
    ):
        yield address


@pytest.mark.unit
@pytest.mark.parametrize("suggested", [True, False])
async def test_direct_login_cannot_skip_disappeared_prompt(
    address: MagicMock,
    suggested: bool,
) -> None:
    from fastmcp import Client, FastMCP
    from mcp.types import ElicitResult, InputRequiredResult

    address.SUGGESTED_SERVER_URL = SUGGESTED_SERVER_URL
    address.plan_server_address.side_effect = [_plan("first"), _plan("unchanged")]
    app = FastMCP("synthetic")
    register_sync_tools(app)
    args = {"mode": "login"} if suggested else {"mode": "login", "server_url": _SERVER}
    with patch.object(
        sync_module, "_build_sync_auth_service", side_effect=_not_configured()
    ) as build:
        async with Client(app, elicitation_handler=AsyncMock()) as client:
            call = client.session.call_tool
            ask = await call("sync_link", args, allow_input_required=True)
            assert isinstance(ask, InputRequiredResult) and ask.input_requests
            [key] = ask.input_requests
            build.side_effect = None
            result = await call(
                "sync_link",
                args,
                request_state=ask.request_state,
                input_responses={
                    key: ElicitResult(action="accept", content={"value": True})
                },
            )
            assert result.structured_content and result.structured_content["error"]
            build.return_value.begin.assert_not_called()
            address.start_login.assert_not_called()


@pytest.mark.unit
async def test_sync_link_unconfigured_login_offers_the_local_server(
    unconfigured: MagicMock,
) -> None:
    unconfigured.plan_server_address.return_value = _plan(
        "first", url=SUGGESTED_SERVER_URL
    )

    with _prompt(AcceptedElicitation(data=True)) as elicit:
        envelope = await sync_module.sync_link(mode="login")

    assert envelope.error is None, envelope.error
    unconfigured.plan_server_address.assert_called_with("http://127.0.0.1:8000")
    message = elicit.call_args.args[0]
    assert "http://127.0.0.1:8000" in message
    assert "this machine" in message
    unconfigured.start_login.assert_called_once()


@pytest.mark.unit
async def test_sync_link_declined_local_server_tells_the_agent_to_ask_the_user(
    unconfigured: MagicMock,
) -> None:
    unconfigured.plan_server_address.return_value = _plan("first")

    with _prompt(AcceptedElicitation(data=False)):
        envelope = await sync_module.sync_link(mode="login")

    assert envelope.error is not None
    assert envelope.error.code == "mutation_confirmation_declined"
    assert "server_url" in (envelope.error.hint or "")
    assert "ask the user" in (envelope.error.hint or "").lower()
    unconfigured.start_login.assert_not_called()


@pytest.mark.unit
async def test_sync_link_unanswered_local_server_prompt_does_not_rule_it_out(
    unconfigured: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Nobody answering is not a no: the agent should re-ask, not hunt elsewhere."""
    unconfigured.plan_server_address.return_value = _plan("first")

    async def _nobody_answers(prompt: object, **_kwargs: object) -> None:
        prompt.close()  # type: ignore[attr-defined]  # the unawaited elicit coroutine

    monkeypatch.setattr("moneybin.mcp.elicitation.elicit_bounded", _nobody_answers)
    with _prompt(AcceptedElicitation(data=True)):
        envelope = await sync_module.sync_link(mode="login")

    assert envelope.error is not None
    assert envelope.error.code == "mutation_confirmation_declined"
    assert "ask the user" not in (envelope.error.hint or "").lower()
    assert "again" in (envelope.error.hint or "")
    unconfigured.start_login.assert_not_called()


@pytest.mark.unit
async def test_sync_link_local_server_is_never_used_unconfirmed(
    unconfigured: MagicMock,
) -> None:
    """A client that cannot prompt is sent to the CLI, which shows the default."""
    unconfigured.plan_server_address.return_value = _plan("first")

    envelope = await sync_module.sync_link(mode="login")

    assert envelope.error is not None
    assert envelope.error.code == "mutation_confirmation_required"
    assert "moneybin sync login" in (envelope.error.hint or "")
    unconfigured.start_login.assert_not_called()


@pytest.mark.unit
async def test_unconfigured_sync_status_points_the_agent_at_sync_link() -> None:
    """An agent cannot act on a hint that names only a terminal command."""
    not_configured = UserError(
        "No sync server address is configured for this profile.",
        code="sync_server_not_configured",
        hint="Run 'moneybin sync login --server <url>'.",
    )
    with patch.object(
        sync_module.sync_server_address,
        "build_sync_client",
        side_effect=not_configured,
    ):
        envelope = await sync_module.sync_status()

    assert envelope.error is not None
    assert envelope.error.code == "sync_server_not_configured"
    assert "sync_link(mode='login', server_url=" in (envelope.error.hint or "")


@pytest.mark.unit
@pytest.mark.parametrize("paired", [False, True])
@patch("moneybin.mcp.tools.sync._build_sync_service")
async def test_mcp_cannot_receive_recovery_secret(
    mock_build: MagicMock, paired: bool
) -> None:
    from uuid import uuid4

    from moneybin.connectors.sync_encryption_models import LocalKeyReadiness
    from moneybin.connectors.sync_errors import SyncAPIError

    srv = FastMCP("test")
    register_sync_tools(srv)
    tool = next(t for t in await srv._list_tools() if t.name == "sync_status")  # pyright: ignore[reportPrivateUsage]  # Inspect registered schema.
    assert set(tool.parameters["properties"]) == {"session_id", "auth_session_id"}
    service = mock_build.return_value.__enter__.return_value
    service.list_connections.return_value = []
    if paired:
        service.list_connections.side_effect = SyncAPIError(
            "Access denied", status_code=403
        )
    service.recovery_jobs.return_value = []
    generation = uuid4()
    status = LocalKeyReadiness(
        False, generation, False, "synthetic-private-value", generation
    )
    with patch(
        "moneybin.services.sync_key_service.read_delivery_status", return_value=status
    ):
        result = await sync_module.sync_status()
    assert result.data.kind == "global" and result.data.encryption
    assert result.data.connections_available is not paired
    assert result.data.encryption.pending_generation == str(generation)
    assert not result.data.encryption.ready
    assert "synthetic-private-value" not in repr(result)
    assert "cannot receive deliveries" in " ".join(result.actions)
    assert "sync key status" not in " ".join(result.actions)
    assert any("local terminal" in action for action in result.actions)


@pytest.mark.unit
@patch("moneybin.mcp.tools.sync._build_sync_service")
async def test_denied_inventory_requires_verified_delivery_status(
    mock_build: MagicMock,
) -> None:
    from moneybin.connectors.sync_errors import SyncAPIError

    service = mock_build.return_value.__enter__.return_value
    service.list_connections.side_effect = SyncAPIError(
        "Access denied", status_code=403
    )
    with patch(
        "moneybin.services.sync_key_service.read_delivery_status", return_value=None
    ):
        result = await sync_module.sync_status()
    assert result.error and result.error.code == "sync_error"
