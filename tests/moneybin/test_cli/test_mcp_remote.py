"""Local operator commands stay bounded, profile-pinned and explicit."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

from moneybin.cli.commands.mcp import app
from moneybin.cli.terminal import TerminalPolicy, TerminalSymbols
from moneybin.config import MCPConfig, MoneyBinSettings, RemoteMCPConfig
from moneybin.services.remote_access.control import ControlReply, LocalControlError
from moneybin.services.remote_access.disable import (
    RemoteDisableError,
    RemoteDisableReceipt,
)
from moneybin.services.remote_access.models import ProfileDeployment
from tests.moneybin.test_mcp.remote import SOCKET_ROOT

runner = CliRunner()


@pytest.fixture
def operator(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> Iterator[dict[str, Any]]:
    home = tmp_path / "home"
    (home / "profiles" / "synthetic").mkdir(parents=True, mode=0o700)
    monkeypatch.setenv("MONEYBIN_HOME", str(home))
    remote = RemoteMCPConfig(
        enabled=False,
        resource_url="https://remote.example/mcp",
        identity_issuer="https://identity.example",
        owner_subject="synthetic-owner",
        state_dir=tmp_path / "remote",
        unlock_lease_seconds=3600,
    )
    settings = MoneyBinSettings.model_construct(
        profile="synthetic", mcp=MCPConfig(remote=remote)
    )
    deployment = ProfileDeployment(
        profile_id="synthetic",
        resource_url="https://remote.example/mcp",
        identity_issuer="https://identity.example",
        owner_subject="synthetic-owner",
        state_dir=tmp_path / "remote",
    )
    state: dict[str, Any] = {
        "settings": settings,
        "requests": [],
        "deployment": deployment,
    }

    def current_profile(*, auto_resolve: bool = True) -> str:
        assert not auto_resolve
        return "synthetic"

    def configured_settings(**kwargs: Any) -> MoneyBinSettings:
        assert kwargs["profile"] == "synthetic"
        return state["settings"]

    def ignore_event(event: Any) -> None:
        pass

    monkeypatch.setattr("moneybin.config.get_current_profile", current_profile)
    monkeypatch.setattr("moneybin.config.get_settings", lambda: state["settings"])
    monkeypatch.setattr("moneybin.config.MoneyBinSettings", configured_settings)
    monkeypatch.setattr("moneybin.privacy.log.write_privacy_event", ignore_event)

    async def exchange(path: Path, payload: bytes) -> ControlReply:
        assert path == deployment.state_dir
        request = json.loads(payload)
        state["requests"].append(request)
        result = state.get("result", {"locked": True, "available": True})
        return ControlReply(
            ok=True, result={**result, "deployment_digest": deployment.identity_digest}
        )

    from moneybin.services.remote_access.control_client import _exchange  # pyright: ignore[reportPrivateUsage]  # retain real IPC for isolated socket coverage

    state["real_exchange"] = _exchange
    monkeypatch.setattr(
        "moneybin.services.remote_access.control_client._exchange", exchange
    )
    yield state


def test_status_uses_disabled_configured_deployment(operator: dict[str, Any]) -> None:
    result = runner.invoke(app, ["remote", "status", "--output", "json"])
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["data"]["locked"] is True
    assert operator["requests"] == [
        {
            "command": "status",
            "deployment_digest": operator["deployment"].identity_digest,
        }
    ]


def test_missing_config_is_fixed_unavailable_without_ipc(
    operator: dict[str, Any],
) -> None:
    operator["settings"] = operator["settings"].model_copy(update={"mcp": MCPConfig()})
    result = runner.invoke(app, ["remote", "status", "-o", "json"])
    assert result.exit_code == 1
    assert json.loads(result.stdout)["status"] == "error"
    assert "unavailable" in result.stdout.lower()
    assert not operator["requests"]


def test_control_error_does_not_echo_private_details(
    operator: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    async def fail(path: Path, payload: bytes) -> ControlReply:
        raise LocalControlError("sensitive backend /private/secret")

    monkeypatch.setattr(
        "moneybin.services.remote_access.control_client._exchange", fail
    )
    result = runner.invoke(app, ["remote", "status", "-o", "json"])
    assert result.exit_code == 1
    assert json.loads(result.stdout)["status"] == "error"
    assert "sensitive" not in result.output
    assert "/private/secret" not in result.output


def test_connections_is_one_bounded_page(operator: dict[str, Any]) -> None:
    operator["result"] = {"items": [], "next_cursor": "next-page"}
    result = runner.invoke(
        app,
        ["remote", "connections", "--limit", "2", "--cursor", "previous", "-o", "json"],
    )
    assert result.exit_code == 0, result.output
    envelope = json.loads(result.stdout)
    assert envelope["data"] == []
    assert envelope["next_cursor"] == "next-page"
    assert envelope["summary"]["has_more"] is True
    assert len(operator["requests"]) == 1
    assert operator["requests"][0]["limit"] == 2
    assert operator["requests"][0]["after"] == "previous"


@pytest.mark.parametrize(
    "args",
    [
        ["connections", "--limit", "6"],
        ["connections", "--cursor", "x" * 257],
        ["revoke", "--grant", "x" * 257, "--yes"],
        ["revoke", "--grant", "   ", "--yes"],
        ["revoke"],
        ["revoke", "--all", "--grant", "g", "--yes"],
    ],
)
def test_invalid_selection_never_reaches_ipc(
    operator: dict[str, Any], args: list[str]
) -> None:
    result = runner.invoke(app, ["remote", *args])
    assert result.exit_code == 2
    assert not operator["requests"]
    assert "x" * 100 not in result.output


@pytest.mark.parametrize("duration", ["0h", "-1h", "1.5h", "1h30m", "NaN", "2h"])
def test_unlock_invalid_or_excessive_duration_never_reaches_ipc(
    operator: dict[str, Any], duration: str
) -> None:
    result = runner.invoke(app, ["remote", "unlock", "--duration", duration])
    assert result.exit_code == 2
    assert not operator["requests"]


def test_unlock_requires_local_interactive_intent(operator: dict[str, Any]) -> None:
    result = runner.invoke(app, ["remote", "unlock", "--duration", "1h", "-o", "json"])
    assert result.exit_code == 1
    assert json.loads(result.stdout)["status"] == "error"
    assert not operator["requests"]


def _interactive(monkeypatch: pytest.MonkeyPatch) -> None:
    from moneybin.cli import utils

    policy = TerminalPolicy(
        output="text",
        interactive=True,
        page=False,
        color=False,
        style=False,
        animate_progress=False,
        stage_chatter=False,
        ascii=True,
        width=120,
        height=40,
        symbols=TerminalSymbols("OK", "!", "X", ">"),
        minus="-",
    )

    def terminal_policy(**kwargs: Any) -> TerminalPolicy:
        return policy

    monkeypatch.setattr(utils, "get_terminal_policy", terminal_policy)
    monkeypatch.setattr(
        "moneybin.cli.commands.mcp_remote.get_terminal_policy", terminal_policy
    )


def test_session_resume_needs_local_confirmation(
    operator: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    _interactive(monkeypatch)
    operator["result"] = {
        "locked": False,
        "available": True,
        "session_bound": True,
        "expires_at": None,
    }
    result = runner.invoke(app, ["remote", "unlock"], input="n\n")
    assert result.exit_code == 0 and not operator["requests"]
    result = runner.invoke(app, ["remote", "unlock"], input="y\n")
    assert result.exit_code == 0, result.output
    assert "Mac locks" in result.output
    assert operator["requests"][0]["command"] == "resume"
    assert "duration_seconds" not in operator["requests"][0]


def test_unlock_confirmation_converts_duration_and_binds_profile(
    operator: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    _interactive(monkeypatch)
    result = runner.invoke(app, ["remote", "unlock", "--duration", "1h"], input="y\n")
    assert result.exit_code == 0, result.output
    assert operator["requests"][0]["duration_seconds"] == 3600
    assert (
        operator["requests"][0]["deployment_digest"]
        == operator["deployment"].identity_digest
    )


def test_declined_unlock_never_reaches_ipc(
    operator: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    _interactive(monkeypatch)
    result = runner.invoke(app, ["remote", "unlock", "--duration", "30m"], input="n\n")
    assert result.exit_code == 0, result.output
    assert not operator["requests"]


@pytest.mark.parametrize(
    "args, grant", [(["--all"], None), (["--grant", "grant-one"], "grant-one")]
)
def test_revoke_explicit_confirmation_selects_exact_grants(
    operator: dict[str, Any], args: list[str], grant: str | None
) -> None:
    operator["result"] = {"withdrawn": True}
    deployment = operator["deployment"]
    deployment.state_dir.mkdir(mode=0o700)
    (deployment.state_dir / "control.sock").write_text("presence selects mocked IPC")
    blocked = runner.invoke(app, ["remote", "revoke", *args, "-o", "json"])
    assert blocked.exit_code == 1
    assert not operator["requests"]
    result = runner.invoke(app, ["remote", "revoke", *args, "--yes", "-o", "json"])
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["data"] == {
        "withdrawn": True,
        "deployment_digest": deployment.identity_digest,
    }
    assert operator["requests"][0]["grant_id"] == grant


def test_offline_cli_revoke_preserves_other_grants_and_exact_json(
    operator: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin.services.remote_access.state import RemoteStateStore
    from moneybin.services.remote_access.supervisor import ProfileOwnership
    from tests.moneybin.test_mcp.remote.test_state import MemorySecrets, make_approval

    deployment = operator["deployment"]
    secrets = MemorySecrets("synthetic")
    first = make_approval(deployment)
    other = first.model_copy(
        update={
            "connection": first.connection.model_copy(update={"connection_id": "other"})
        }
    )

    async def seed() -> str:
        with ProfileOwnership(deployment.state_dir) as owner:
            state = await RemoteStateStore.initialize(
                deployment, secrets, max_size_bytes=67108864, ownership=owner
            )
            try:
                grant = await state.put_grant(first)
                await state.put_grant(other)
                return grant.id
            finally:
                await state.close()

    grant_id = asyncio.run(seed())

    def remote_store(profile: str) -> MemorySecrets:
        assert profile == "synthetic"
        return secrets

    monkeypatch.setattr("moneybin.secrets.SecretStore.for_remote", remote_store)
    blocked = runner.invoke(
        app, ["remote", "revoke", "--grant", grant_id, "-o", "json"]
    )
    assert blocked.exit_code == 1

    async def grants() -> tuple[bool, bool]:
        state = await RemoteStateStore.open(
            deployment, secrets, max_size_bytes=67108864
        )
        try:
            return (
                await state.get_grant(first.connection) is not None,
                await state.get_grant(other.connection) is not None,
            )
        finally:
            await state.close()

    assert asyncio.run(grants()) == (True, True)
    result = runner.invoke(
        app, ["remote", "revoke", "--grant", grant_id, "--yes", "-o", "json"]
    )
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["data"] == {
        "withdrawn": True,
        "deployment_digest": deployment.identity_digest,
    }
    assert asyncio.run(grants()) == (False, True)
    assert not operator["requests"]


def test_lock_needs_no_prompt(operator: dict[str, Any]) -> None:
    result = runner.invoke(app, ["remote", "lock", "-o", "json"])
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["data"]["locked"] is True
    assert operator["requests"][0]["command"] == "lock"


def test_connections_human_output_includes_complete_owner_terms(
    operator: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    connection = {
        "issuer": "https://identity.example",
        "subject": "synthetic-owner",
        "client_id": "synthetic-client",
        "connection_id": "connection-one",
        "resource": "https://remote.example/mcp",
    }
    approval = {
        "connection": connection,
        "operations": ["system_status"],
        "classes": ["balance"],
        "purpose": "Synthetic complete disclosure",
        "expires_at": "2099-01-01T00:00:00Z",
        "policy_version": "remote-disclosure-v1",
    }
    operator["result"] = {
        "items": [
            {
                "connection": connection,
                "approval": approval,
                "grant_id": "grant-one",
                "revoked": False,
                "expired": False,
            }
        ],
        "next_cursor": "next-page",
    }
    monkeypatch.setenv("COLUMNS", "240")
    human = runner.invoke(app, ["remote", "connections", "--quiet", "--no-pager"])
    assert human.exit_code == 0, human.output
    for term in [
        "synthetic-client",
        "Synthetic complete disclosure",
        "balance",
        "system_status",
        "2099-01-01",
        "remote-disclosure-v1",
        "grant-one",
        "next-page",
    ]:
        assert term in human.stdout
    projected = runner.invoke(
        app,
        ["remote", "connections", "-o", "json", "--json-fields", "grant_id,revoked"],
    )
    assert projected.exit_code == 0, projected.output
    assert json.loads(projected.stdout)["data"] == [
        {"grant_id": "grant-one", "revoked": False}
    ]


async def test_status_over_real_private_control_socket(
    operator: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    import asyncio
    import tempfile

    from moneybin.services.remote_access import control_client
    from moneybin.services.remote_access.control import (
        ControlRequest,
        LocalControlServer,
    )
    from moneybin.services.remote_access.supervisor import ProfileOwnership

    monkeypatch.setattr(control_client, "_exchange", operator["real_exchange"])
    with tempfile.TemporaryDirectory(prefix="mb32-cli-", dir=SOCKET_ROOT) as root:
        deployment = operator["deployment"].model_copy(
            update={"state_dir": Path(root) / "state"}
        )
        remote = operator["settings"].mcp.remote.model_copy(
            update={"state_dir": deployment.state_dir}
        )
        operator["settings"] = operator["settings"].model_copy(
            update={"mcp": MCPConfig(remote=remote)}
        )
        seen: list[str | None] = []

        async def handler(request: ControlRequest) -> dict[str, Any]:
            seen.append(request.deployment_digest)
            return {"deployment_digest": deployment.identity_digest, "locked": True}

        with ProfileOwnership(deployment.state_dir) as ownership:
            async with LocalControlServer(
                ownership.backend_path("control.sock"), handler
            ):
                result = await asyncio.to_thread(
                    runner.invoke, app, ["remote", "status", "-o", "json"]
                )
        assert result.exit_code == 0, result.output
        assert json.loads(result.stdout)["data"]["locked"] is True
        assert seen == [deployment.identity_digest]


def test_status_uses_persisted_default_without_profile_wizard(
    operator: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    def no_current_profile(*, auto_resolve: bool = True) -> str:
        assert not auto_resolve
        raise RuntimeError("No current profile")

    def forbidden_settings() -> MoneyBinSettings:
        raise AssertionError("Profile resolver must not run")

    monkeypatch.setattr("moneybin.config.get_settings", forbidden_settings)
    monkeypatch.setattr("moneybin.config.get_current_profile", no_current_profile)
    monkeypatch.setattr(
        "moneybin.utils.user_config.get_default_profile", lambda: "synthetic"
    )
    result = runner.invoke(app, ["remote", "status", "-o", "json"])
    assert result.exit_code == 0, result.output
    assert (
        operator["requests"][0]["deployment_digest"]
        == operator["deployment"].identity_digest
    )


def test_unavailable_text_error_never_calls_profile_resolver(
    operator: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    operator["settings"] = operator["settings"].model_copy(update={"mcp": MCPConfig()})

    def forbidden_settings() -> MoneyBinSettings:
        raise AssertionError("Profile resolver must not run")

    monkeypatch.setattr("moneybin.config.get_settings", forbidden_settings)
    result = runner.invoke(app, ["remote", "status"])
    assert result.exit_code == 1
    assert "unavailable" in caplog.text
    assert not operator["requests"]


def test_disable_text_error_shows_hint_without_resolving_profile(
    operator: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    async def fail(profile: str) -> None:
        raise RemoteDisableError(
            stage="preflight", receipt=RemoteDisableReceipt(profile=profile)
        )

    def forbidden_settings() -> MoneyBinSettings:
        raise AssertionError("Profile resolver must not run")

    monkeypatch.setattr("moneybin.config.get_settings", forbidden_settings)
    monkeypatch.setattr(
        "moneybin.services.remote_access.disable.disable_remote_access", fail
    )
    result = runner.invoke(app, ["remote", "disable"])
    assert result.exit_code == 1
    assert "retry disable before restarting remote access" in result.stderr
    assert not operator["requests"]
