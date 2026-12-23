"""Tests for the sync key sub-group shape."""

from __future__ import annotations

import getpass
import warnings
from dataclasses import replace
from pathlib import Path

import pytest
from typer.testing import CliRunner

from moneybin.cli.commands.sync import app as sync_app


class TestSyncKeySubgroup:
    """Verify the sync key sub-group structure."""

    @pytest.mark.unit
    def test_restart_help_distinguishes_approval_from_key_replacement(
        self, runner: CliRunner
    ) -> None:
        result = runner.invoke(sync_app, ["key", "setup", "--help"])
        assert result.exit_code == 0
        assert "--restart" in result.stdout
        assert "approval" in result.stdout
        assert "expired" in result.stdout and "canceled" in result.stdout
        assert "backup" in result.stdout

    @pytest.mark.unit
    def test_sync_key_rotate_is_hidden_but_still_invocable(
        self, runner: CliRunner
    ) -> None:
        """`rotate` is an unimplemented stub: reserved, invocable, unadvertised."""
        listing = runner.invoke(sync_app, ["key", "--help"])
        assert listing.exit_code == 0
        assert "rotate" not in listing.stdout

        invoked = runner.invoke(sync_app, ["key", "rotate"])
        assert invoked.exit_code == 0

    @pytest.mark.unit
    def test_sync_rotate_key_no_longer_exists(self, runner: CliRunner) -> None:
        """The old flat `rotate-key` command should no longer be registered."""
        result = runner.invoke(sync_app, ["rotate-key", "--help"])
        assert result.exit_code != 0


@pytest.mark.unit
@pytest.mark.parametrize("command", ["setup", "recover"])
@pytest.mark.parametrize("flags", [[], ["--output", "json"]])
def test_key_commands_refuse_before_build(
    runner: CliRunner, monkeypatch: pytest.MonkeyPatch, command: str, flags: list[str]
) -> None:
    from moneybin.cli.commands import sync

    def forbidden() -> None:
        pytest.fail("noninteractive command constructed key service")

    monkeypatch.setattr(sync, "_build_sync_key_service", forbidden, raising=False)
    result = runner.invoke(sync_app, ["key", command, *flags])
    assert result.exit_code == 1
    assert "interactive" in result.output


@pytest.mark.unit
@pytest.mark.parametrize("command", ["setup", "recover"])
def test_key_commands_stop_before_echoed_fallback(
    runner: CliRunner, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, command: str
) -> None:
    from moneybin.cli.commands import sync
    from tests.moneybin.test_services.test_sync_key_service import context, terminal

    service, _, broker = context(tmp_path)
    if command == "recover":
        assert service.setup(terminal()).ready
    before = len(broker.stage_bodies)
    policy = replace(sync.get_terminal_policy(), interactive=True)

    def insecure_prompt(_: str, *, hide_input: bool) -> str:
        assert hide_input
        warnings.warn("synthetic echo marker", getpass.GetPassWarning, stacklevel=2)
        pytest.fail("echoed fallback attempted to read a recovery secret")

    monkeypatch.setattr(sync, "get_terminal_policy", lambda: policy)
    monkeypatch.setattr(sync, "_build_sync_key_service", lambda: service)
    monkeypatch.setattr(sync.typer, "prompt", insecure_prompt)
    result = runner.invoke(sync_app, ["key", command])
    assert result.exit_code == 1
    assert "hidden input" in result.output
    assert "synthetic echo marker" not in result.output
    assert len(broker.stage_bodies) == before
