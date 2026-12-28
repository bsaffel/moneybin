"""Tests for the sync key sub-group shape."""

from __future__ import annotations

import getpass
import hashlib
import warnings
from dataclasses import replace
from pathlib import Path
from unittest.mock import Mock

import pytest
from typer.testing import CliRunner

from moneybin.cli.commands.sync import app as sync_app


@pytest.mark.unit
def test_local_setup_and_recovery_need_no_browser(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    from pydantic import SecretStr

    from moneybin.cli.commands import sync
    from moneybin.services.sync_key_service import SyncKeyService
    from tests.moneybin.test_services.test_sync_key_service import MemoryStore, context

    service, store, broker = context(tmp_path)
    broker.local_admin = True
    broker.action_state = "pending"
    policy = replace(sync.get_terminal_policy(), interactive=True)
    monkeypatch.setattr(sync, "get_terminal_policy", lambda: policy)
    monkeypatch.setattr(
        sync.webbrowser, "open", Mock(side_effect=AssertionError("browser"))
    )
    monkeypatch.setattr(sync.typer, "confirm", Mock(return_value=True))
    saved: list[SecretStr] = []
    interaction = replace(
        sync._key_interaction(sync.OutputFormat.TEXT),  # type: ignore[reportPrivateUsage]
        show_secret=saved.append,
        read_secret=lambda: saved[-1],
        restart_unfinished=lambda: False,
    )
    assert not service.setup(interaction).ready
    shown = capsys.readouterr().err
    assert (
        f"moneybin-sync approve-key-action {broker.action_id} {broker.action_digest}"
        in shown
    )
    assert broker.registration is not None
    fingerprint = hashlib.sha256(broker.registration["recipient"].encode()).hexdigest()
    assert fingerprint in shown and broker.registration["recipient"] not in shown
    first = broker.action_id
    broker.action_state = "expired"
    assert not service.setup(interaction, restart=True).ready
    shown = capsys.readouterr().err
    assert first not in shown and broker.action_id != first
    assert fingerprint in shown
    assert (
        f"moneybin-sync approve-key-action {broker.action_id} {broker.action_digest}"
        in shown
    )
    assert not broker.activation_bodies
    broker.action_state = "confirmed"
    resumed = SyncKeyService(
        service._client, secrets=store, lock_path=tmp_path / "keys.lock"
    )
    assert resumed.setup(interaction).ready
    assert "approve-key-action" not in capsys.readouterr().err
    recovered = SyncKeyService(
        service._client, secrets=MemoryStore(), lock_path=tmp_path / "other.lock"
    )
    assert recovered.recover(interaction).ready
    assert len(saved) == len(broker.stage_bodies) == len(broker.activation_bodies) == 1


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
        assert invoked.exit_code == 1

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
