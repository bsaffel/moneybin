"""Candidate YAML occupies only the real profile YAML source slot."""

from pathlib import Path

import pytest
import yaml

from moneybin import config


def _remote(enabled: bool) -> dict[str, object]:
    return {
        "enabled": enabled,
        "resource_url": "https://mcp.example.com/mcp",
        "identity_issuer": "https://id.example.com",
        "owner_subject": "synthetic-owner",
        "state_dir": "/synthetic/remote",
    }


def test_candidate_applies_to_normalized_explicit_profile_without_disk_or_cache_changes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    profile = tmp_path / "profiles" / "alice-work"
    profile.mkdir(parents=True)
    path = profile / "config.yaml"
    path.write_text(yaml.safe_dump({"mcp": {"remote": _remote(True)}}))
    before = path.read_bytes()
    candidate = config.profile_settings_with_yaml(
        "Alice Work", {"mcp": {"remote": _remote(False)}}
    )
    assert candidate.profile == "alice-work"
    assert candidate.mcp.remote.enabled is False
    assert config.MoneyBinSettings(profile="alice-work").mcp.remote.enabled is True
    assert path.read_bytes() == before


@pytest.mark.parametrize("source", ["environment", "dotenv", "file_secret"])
def test_operator_sources_outrank_candidate_yaml(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, source: str
) -> None:
    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    monkeypatch.delenv("MONEYBIN_MCP__REMOTE__ENABLED", raising=False)
    if source == "environment":
        monkeypatch.setenv("MONEYBIN_MCP__REMOTE__ENABLED", "true")
    elif source == "dotenv":
        (tmp_path / ".env.alice").write_text("MONEYBIN_MCP__REMOTE__ENABLED=true\n")
    else:
        secrets = tmp_path / "secrets"
        secrets.mkdir()
        (secrets / "MONEYBIN_MCP").write_text('{"remote":{"enabled":true}}')
        monkeypatch.setitem(
            config.MoneyBinSettings.model_config, "secrets_dir", secrets
        )
    candidate = config.profile_settings_with_yaml(
        "alice", {"mcp": {"remote": _remote(False)}}
    )
    assert candidate.mcp.remote.enabled is True


def test_candidate_validation_failure_does_not_leak_override(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    profile = tmp_path / "profiles" / "alice"
    profile.mkdir(parents=True)
    (profile / "config.yaml").write_text(
        yaml.safe_dump({"mcp": {"remote": _remote(True)}})
    )
    with pytest.raises(ValueError):
        config.profile_settings_with_yaml(
            "alice", {"mcp": {"remote": {"grant_seconds": 0}}}
        )
    assert config.MoneyBinSettings(profile="alice").mcp.remote.enabled is True
    assert config.MoneyBinSettings(profile="bob").mcp.remote.enabled is False
