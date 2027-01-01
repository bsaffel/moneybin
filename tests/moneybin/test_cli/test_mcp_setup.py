"""Operator setup only opens for a registered, unambiguous profile."""

import subprocess  # noqa: S404  # inspect the opener boundary without running it
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest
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
