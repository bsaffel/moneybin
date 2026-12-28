"""Local disable remains available before a remote deployment is configured."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml
from typer.testing import CliRunner

from moneybin.cli.commands.mcp import app


def _synthetic_profile(*, auto_resolve: bool = True) -> str:
    assert not auto_resolve
    return "synthetic"


def test_disable_unconfigured_profile_uses_selected_profile_without_control(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    profile = home / "profiles" / "synthetic"
    profile.mkdir(parents=True, mode=0o700)
    config = profile / "config.yaml"
    config.write_text("cli:\n  animations: false\n")
    monkeypatch.setenv("MONEYBIN_HOME", str(home))
    monkeypatch.setattr("moneybin.config.get_current_profile", _synthetic_profile)

    result = CliRunner().invoke(app, ["remote", "disable", "--output", "json"])

    assert result.exit_code == 0, result.output
    data = json.loads(result.stdout)["data"]
    assert data["profile"] == "synthetic"
    assert data["stopped_verified"] is True
    assert data["persisted_disabled_verified"] is True
    assert data["effective_disabled_verified"] is True
    assert yaml.safe_load(config.read_text())["mcp"]["remote"]["enabled"] is False


def test_disable_renders_verified_service_receipt_without_requiring_deployment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin.services.remote_access.disable import RemoteDisableReceipt

    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    monkeypatch.setattr("moneybin.config.get_current_profile", _synthetic_profile)

    async def disable(profile: str) -> RemoteDisableReceipt:
        assert profile == "synthetic"
        return RemoteDisableReceipt(
            profile=profile,
            stopped_verified=True,
            persisted_disabled_verified=True,
            effective_disabled_verified=True,
        )

    monkeypatch.setattr(
        "moneybin.services.remote_access.disable.disable_remote_access", disable
    )

    result = CliRunner().invoke(app, ["remote", "disable", "-o", "json"])

    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["data"] == {
        "profile": "synthetic",
        "stopped_verified": True,
        "persisted_disabled_verified": True,
        "effective_disabled_verified": True,
    }


def test_disable_partial_failure_uses_error_envelope_and_never_claims_success(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin.services.remote_access.disable import (
        RemoteDisableError,
        RemoteDisableReceipt,
    )

    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    monkeypatch.setattr("moneybin.config.get_current_profile", _synthetic_profile)

    async def fail(profile: str) -> RemoteDisableReceipt:
        raise RemoteDisableError(
            stage="persistence",
            receipt=RemoteDisableReceipt(profile=profile, stopped_verified=True),
        )

    monkeypatch.setattr(
        "moneybin.services.remote_access.disable.disable_remote_access", fail
    )

    result = CliRunner().invoke(app, ["remote", "disable", "-o", "json"])

    assert result.exit_code == 1, result.output
    envelope = json.loads(result.stdout)
    assert envelope["status"] == "error"
    assert not envelope["data"]
    assert envelope["error"]["details"] == {
        "stage": "persistence",
        "profile": "synthetic",
        "stopped_verified": True,
        "persisted_disabled_verified": False,
        "effective_disabled_verified": False,
    }


def test_disable_invalid_yaml_reports_preflight_without_echoing_contents(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    profile = tmp_path / "profiles" / "synthetic"
    profile.mkdir(parents=True, mode=0o700)
    document = "mcp: [synthetic-private-value\n"
    (profile / "config.yaml").write_text(document)
    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    monkeypatch.setattr("moneybin.config.get_current_profile", _synthetic_profile)

    result = CliRunner().invoke(app, ["remote", "disable", "-o", "json"])

    assert result.exit_code == 1, result.output
    envelope = json.loads(result.stdout)
    assert envelope["error"]["details"]["stage"] == "preflight"
    assert "synthetic-private-value" not in result.output
    assert (profile / "config.yaml").read_text() == document
