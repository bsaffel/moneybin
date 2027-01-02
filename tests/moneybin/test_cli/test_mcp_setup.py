"""Operator setup only opens for a registered, unambiguous profile."""

import subprocess  # noqa: S404  # inspect the opener boundary without running it
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest
import yaml
from typer.testing import CliRunner

from moneybin.cli.main import app
from moneybin.utils.user_config import generate_profile_config

SETUP = ["mcp", "remote", "setup"]


def test_remote_group_registered_once() -> None:
    from moneybin.cli.commands import mcp, mcp_remote

    groups = [group for group in mcp.app.registered_groups if group.name == "remote"]
    assert len(groups) == 1 and groups[0].typer_instance is mcp_remote.app


@pytest.fixture
def launch(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncMock:
    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    monkeypatch.delenv("MONEYBIN_PROFILE", raising=False)
    launcher = AsyncMock(return_value="completed")
    monkeypatch.setattr("moneybin.setup_http.launch_setup", launcher)
    return launcher


@pytest.mark.parametrize("missing", ["default", "profile", "registration"])
def test_first_run_stays_outside_browser(
    launch: AsyncMock, tmp_path: Path, missing: str
) -> None:
    directory = tmp_path / "profiles" / "example"
    if missing == "registration":
        directory.mkdir(parents=True)
    flags = [] if missing == "default" else ["--profile", "example"]
    result = CliRunner().invoke(app, [*SETUP, *flags])
    assert result.exit_code == 1, result.output
    assert "moneybin profile create" in result.stderr
    assert directory.exists() == (missing == "registration")
    assert not (directory / "config.yaml").exists()
    if directory.exists():
        assert not list(directory.iterdir())
    launch.assert_not_awaited()


def test_registration_read_failure_has_no_profile_details(
    launch: AsyncMock, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    generate_profile_config(tmp_path / "profiles" / "example", "example")
    monkeypatch.setattr(
        "moneybin.services.profile_service.ProfileService.is_registered",
        Mock(side_effect=PermissionError("private-detail")),
    )
    result = CliRunner().invoke(app, ["-p", "example", *SETUP])
    assert result.exit_code == 1
    assert "retry" in result.stderr and "private-detail" not in result.output
    launch.assert_not_awaited()


def test_refuse_conflicting_profiles(launch: AsyncMock) -> None:
    result = CliRunner().invoke(app, ["-p", "other", *SETUP, "--profile", "example"])
    assert result.exit_code == 2
    assert "conflict" in result.stderr.lower()
    launch.assert_not_awaited()


@pytest.mark.parametrize("client", ["chatgpt-desktop", "claude-desktop"])
def test_fallback_preview_uses_selected_profile_over_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, launch: AsyncMock, client: str
) -> None:
    monkeypatch.setenv("MONEYBIN_PROFILE", "other")
    generate_profile_config(tmp_path / "profiles" / "example", "example")
    launch.return_value = "blocked"
    runner = CliRunner()
    setup = runner.invoke(app, [*SETUP, "--profile", "example"])
    (command,) = (line for line in setup.stderr.splitlines() if client in line)
    args = command.split()
    assert args[0] == "moneybin" and "--print" in args
    preview = runner.invoke(app, args[1:])
    assert preview.exit_code == 0, preview.stderr
    assert "example" in preview.stdout
    assert args[1:3] == ["--profile", "example"]
    assert not (tmp_path / "profiles" / "other").exists()


def test_blocked_browser_offers_an_export_preview_without_creating_data(
    tmp_path: Path, launch: AsyncMock
) -> None:
    directory = tmp_path / "profiles" / "example"
    generate_profile_config(directory, "example")
    launch.return_value = "blocked"
    runner = CliRunner()
    result = runner.invoke(app, [*SETUP, "--profile", "example"])
    (command,) = (
        line for line in result.stderr.splitlines() if "export report" in line
    )
    assert command == "moneybin --profile example export report --help"
    preview = runner.invoke(app, command.split()[1:])
    assert preview.exit_code == 0 and "Usage" in preview.stdout
    assert not (directory / "moneybin.duckdb").exists()


@pytest.mark.parametrize(
    ("outcome", "exit_code"),
    [("completed", 0), ("cancelled", 0), ("expired", 1), ("blocked", 1)],
)
def test_selected_profile_and_terminal_recovery(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    launch: AsyncMock,
    outcome: str,
    exit_code: int,
) -> None:
    monkeypatch.setenv("MONEYBIN_PROFILE", "other")
    directory = tmp_path / "profiles" / "test-profile"
    generate_profile_config(directory, "test-profile")
    launch.return_value = outcome
    result = CliRunner().invoke(app, [*SETUP, "-p", "Test Profile"])
    assert result.exit_code == exit_code, result.output
    assert "test-profile" in result.stderr and outcome in result.stderr.lower()
    assert not result.stdout
    assert not (directory / "moneybin.duckdb").exists()
    if exit_code:
        assert "--client claude-desktop" in result.stderr
        assert "--client chatgpt-desktop" in result.stderr
        assert "--print" in result.stderr and "export report --help" in result.stderr
    launch.assert_awaited_once()


@pytest.mark.parametrize("outcome", ["blocked", "expired"])
def test_recovery_explains_home_placement_without_disclosing_path(
    tmp_path: Path, launch: AsyncMock, outcome: str
) -> None:
    home = tmp_path / "private home"
    generate_profile_config(home / "profiles" / "example", "example")
    launch.return_value = outcome
    result = CliRunner().invoke(app, ["--home", str(home), *SETUP, "-p", "example"])
    assert result.exit_code == 1
    assert outcome in result.stderr and str(home) not in result.output
    assert "--home PATH" in result.stderr
    assert "immediately after moneybin" in result.stderr


def test_opener_keeps_authority_out_of_argv_and_output(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from moneybin.cli.commands import mcp_setup

    opener = Mock(return_value=subprocess.CompletedProcess([], 0))
    monkeypatch.setattr(subprocess, "run", opener)
    monkeypatch.setattr("sys.platform", "darwin")
    monkeypatch.setenv("BROWSER", "untrusted")
    url = "http://127.0.0.1:40123/#synthetic"
    assert mcp_setup.open_browser(url)
    opener.assert_called_once()
    argv = opener.call_args.args[0]
    options = opener.call_args.kwargs
    assert argv[0] == "/usr/bin/osascript"
    assert url not in str(argv) and url in options["input"]
    assert options["stdout"] == options["stderr"] == subprocess.DEVNULL


@pytest.mark.parametrize("reason", ["disabled", "no_client"])
def test_live_requires_an_enabled_profile(
    tmp_path: Path, launch: AsyncMock, reason: str
) -> None:
    from tests.moneybin.test_services.test_remote_launch_gate import saved_profile

    profile, _, _, database = saved_profile(
        tmp_path, tmp_path / "state", enabled=reason != "disabled"
    )
    if reason == "no_client":
        path = tmp_path / "profiles" / profile / "config.yaml"
        config = yaml.safe_load(path.read_text())
        del config["mcp"]["remote"]["upstream_client_id"]
        path.write_text(yaml.safe_dump(config))
    result = CliRunner().invoke(app, [*SETUP, "--live", "-p", profile])
    assert result.exit_code == 1, result.output
    assert "already enabled" in result.stderr
    assert "without --live" in result.stderr
    launch.assert_not_awaited()
    assert not database.exists()


@pytest.mark.parametrize("mode", ["local", "snapshot", "live"])
async def test_live_launch_only_contacts_selected_worker_on_explicit_check(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, launch: AsyncMock, mode: str
) -> None:
    import asyncio

    from moneybin.services.remote_access.control_client import RemoteOperatorClient
    from tests.moneybin.test_services.test_remote_launch_gate import saved_profile
    from tests.moneybin.test_setup_http.test_sessions import CHECK, open_tab

    profile, deployment, _, database = saved_profile(tmp_path, tmp_path / "state")
    status = AsyncMock(
        return_value={
            "profile": profile,
            "issuer": deployment.identity_issuer,
            "resource": deployment.resource_url,
            "available": True,
            "ready": True,
            "generation": "synthetic",
            "locked": True,
        }
    )
    monkeypatch.setattr(RemoteOperatorClient, "status", status)
    monkeypatch.setattr(
        RemoteOperatorClient,
        "connections",
        AsyncMock(return_value=Mock(items=[], next_cursor=None)),
    )
    result = await asyncio.to_thread(
        CliRunner().invoke, app, [*SETUP, "--live", "-p", profile]
    )
    assert result.exit_code == 0, result.output
    assert "Nothing installed" not in result.stderr
    assert "status" in result.stderr
    assert launch.await_args
    async with open_tab(launch.await_args.args[0]) as tab:
        assert (await tab.client.get("/context")).json()["guided"]
        path = (await tab.create(mode=mode)).headers["location"]
        status.assert_not_awaited()
        response = await tab.client.post(path + "/checks", headers=CHECK)
        assert response.status_code == 200
        if mode == "live":
            assert response.json()["phase"] == "ready_to_pair"
            assert response.json()["preflight"]["passkey"] is False
            assert status.await_count >= 2
            monkeypatch.setattr(
                "moneybin.services.profile_service.ProfileService.is_registered",
                Mock(return_value=False),
            )
            stale = await tab.client.post(
                path + "/pairings",
                headers={
                    "Idempotency-Key": "pair",
                    "If-Match": response.headers["etag"],
                },
            )
            assert stale.status_code == 412
        else:
            assert response.json()["phase"] == "ready"
            status.assert_not_awaited()
    assert not database.exists()


async def test_live_adapter_binds_review_and_activity_to_the_paired_worker(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, launch: AsyncMock
) -> None:
    from datetime import UTC, datetime, timedelta

    from moneybin.cli.commands.mcp_setup import live_setup
    from moneybin.privacy.authorization import VerifiedConnection
    from moneybin.services.assistant_setup.connection import (
        ConnectionAttempt,
        GuidedStepError,
        ObservedConnection,
    )
    from moneybin.services.remote_access.control_client import RemoteOperatorClient
    from moneybin.services.remote_access.review import ConnectionReview
    from tests.moneybin.test_services.test_remote_launch_gate import saved_profile

    profile, deployment, _, _ = saved_profile(tmp_path, tmp_path / "state")
    review = AsyncMock(return_value=None)
    activity = AsyncMock(return_value=None)
    monkeypatch.setattr(ConnectionReview, "from_pairing", review)
    monkeypatch.setattr(RemoteOperatorClient, "client_activity", activity)
    setup = live_setup(profile)
    binding = ConnectionAttempt(profile, "chatgpt", "cli")
    await setup.inspect(binding)
    with setup.ownership(binding):
        with pytest.raises(GuidedStepError):
            await setup.prepare(binding)
        with pytest.raises(GuidedStepError):
            await setup.publish(binding, deployment.resource_url)
    generation = "a" * 32
    expires_at = datetime.now(UTC) + timedelta(minutes=1)
    await setup.from_pairing(
        attempt=binding.attempt,
        generation=generation,
        expected_host=binding.expected_host,
        expires_at=expires_at,
    )
    review.assert_awaited_once_with(
        deployment=deployment,
        financial_changes=True,
        attempt=binding.attempt,
        generation=generation,
        expected_host="chatgpt",
        expires_at=expires_at,
    )
    recipient = VerifiedConnection(
        issuer=deployment.identity_issuer,
        subject=deployment.owner_subject,
        resource=deployment.resource_url,
        client_id="example",
        connection_id="synthetic",
    )
    current = ObservedConnection(
        binding, generation, recipient.connection_id, recipient=recipient
    )
    assert await setup.verify(current) is None
    assert activity.await_args
    client = activity.await_args.args[0]
    assert isinstance(client, RemoteOperatorClient)
    activity.assert_awaited_once_with(client, recipient, expected_generation=generation)
