"""Held startup admission binds fresh selected-profile settings to ownership."""

from __future__ import annotations

import os
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path
from typing import TYPE_CHECKING
from unittest.mock import patch
from weakref import WeakKeyDictionary

import pytest
import yaml

from moneybin.config import RemoteMCPConfig
from moneybin.services.remote_access.models import ProfileDeployment
from moneybin.services.remote_access.supervisor import ProfileOwnership

if TYPE_CHECKING:
    from moneybin.services.remote_access.launch_gate import ProfileLaunch

pytestmark = pytest.mark.unit
_PERMITS: WeakKeyDictionary[ProfileOwnership, ProfileLaunch] = WeakKeyDictionary()


def saved_profile(
    home: Path, state: Path, *, enabled: bool | None = True
) -> tuple[str, ProfileDeployment, RemoteMCPConfig, Path]:
    profile = "synthetic-launch"
    directory = home / "profiles" / profile
    directory.mkdir(parents=True, exist_ok=True)
    deployment = ProfileDeployment(
        profile_id=profile,
        resource_url="https://mcp.example.test/mcp",
        identity_issuer="https://id.example.test",
        owner_subject="synthetic-owner",
        state_dir=state,
    )
    config = RemoteMCPConfig(
        enabled=True,
        resource_url=deployment.resource_url,
        identity_issuer=deployment.identity_issuer,
        owner_subject=deployment.owner_subject,
        state_dir=state,
        upstream_client_id="synthetic-client",
    )
    remote = config.model_dump(mode="json")
    if enabled is None:
        remote.pop("enabled")
    else:
        remote["enabled"] = enabled
    database = home / "never-opened.duckdb"
    (directory / "config.yaml").write_text(
        yaml.safe_dump({"mcp": {"remote": remote}, "database": {"path": str(database)}})
    )
    return profile, deployment, config, database


@contextmanager
def launch_owner(state: Path) -> Generator[ProfileOwnership]:
    """Existing supervision tests use real startup admission and isolated settings."""
    from moneybin.services.remote_access.launch_gate import profile_launch

    home = state.parent / (state.name + "-home")
    profile, deployment, config, database = saved_profile(home, state)
    with patch.dict(os.environ, {"MONEYBIN_HOME": str(home)}):
        with profile_launch(profile, deployment, config, database) as launch:
            _PERMITS[launch.owner] = launch
            yield launch.owner


def permit_for(owner: ProfileOwnership) -> ProfileLaunch:
    return _PERMITS[owner]


def test_launch_rejects_saved_disable_even_with_positive_process_override(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin.services.remote_access.launch_gate import (
        ProfileLaunchError,
        profile_launch,
    )

    home = tmp_path / "home"
    profile, deployment, config, database = saved_profile(
        home, tmp_path / "remote", enabled=False
    )
    monkeypatch.setenv("MONEYBIN_HOME", str(home))
    monkeypatch.setenv("MONEYBIN_MCP__REMOTE__ENABLED", "true")
    with pytest.raises(ProfileLaunchError):
        with profile_launch(profile, deployment, config, database):
            pytest.fail("Saved disable admitted remote startup")
    assert not deployment.state_dir.exists()
    assert not database.exists()


def test_launch_rejects_stale_database_binding_before_claiming_runtime(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin.services.remote_access.launch_gate import (
        ProfileLaunchError,
        profile_launch,
    )

    home = tmp_path / "home"
    profile, deployment, config, _ = saved_profile(home, tmp_path / "remote")
    monkeypatch.setenv("MONEYBIN_HOME", str(home))
    with pytest.raises(ProfileLaunchError):
        with profile_launch(profile, deployment, config, home / "wrong.duckdb"):
            pytest.fail("Stale worker admitted")
    assert not deployment.state_dir.exists()


@pytest.mark.parametrize(
    "source,positive",
    [("yaml", False), ("dotenv", False), ("nested", True), ("json", True)],
)
def test_launch_records_only_actual_positive_process_enable_source(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, source: str, positive: bool
) -> None:
    from moneybin.services.remote_access.launch_gate import (
        ProfileLaunchError,
        profile_launch,
    )

    home = tmp_path / "home"
    profile, deployment, config, database = saved_profile(
        home, tmp_path / "remote", enabled=True if source == "yaml" else None
    )
    monkeypatch.setenv("MONEYBIN_HOME", str(home))
    monkeypatch.setenv("UNRELATED_SECRET", "never-propagate")
    if source == "dotenv":
        (home / f".env.{profile}").write_text("MONEYBIN_MCP__REMOTE__ENABLED=true\n")
    elif source == "nested":
        monkeypatch.setenv("MONEYBIN_MCP__REMOTE__ENABLED", "true")
    elif source == "json":
        monkeypatch.setenv("MONEYBIN_MCP", '{"remote":{"enabled":true}}')
    with profile_launch(profile, deployment, config, database) as launch:
        assert launch.moneybin_home == home.resolve()
        assert launch.enabled_from_process_env is positive
        launch.require(launch.owner, deployment, config, database)
        held = launch
    with pytest.raises(ProfileLaunchError):
        held.require(held.owner, deployment, config, database)


def test_live_profile_cannot_start_again_after_state_directory_redirect(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from contextlib import ExitStack

    from moneybin.services.profile_config import profile_config_transaction
    from moneybin.services.remote_access.launch_gate import (
        ProfileLaunchError,
        admit_profile_launch,
        profile_launch,
    )

    home = tmp_path / "home"
    profile, deployment, config, database = saved_profile(home, tmp_path / "remote-a")
    monkeypatch.setenv("MONEYBIN_HOME", str(home))
    profile_dir = home / "profiles" / profile
    with ExitStack() as lifetimes:
        with profile_config_transaction(profile_dir) as transaction:
            live = lifetimes.enter_context(
                admit_profile_launch(
                    profile, deployment, config, database, transaction=transaction
                )
            )
            live.end_startup()
        new_state = tmp_path / "remote-b"
        redirected = deployment.model_copy(update={"state_dir": new_state})
        redirected_config = config.model_copy(update={"state_dir": new_state})
        with profile_config_transaction(profile_dir) as transaction:
            document = transaction.read()
            mcp = document["mcp"]
            assert isinstance(mcp, dict)
            mcp["remote"]["state_dir"] = str(new_state)
            transaction.replace(document)
        with pytest.raises(ProfileLaunchError):
            with profile_launch(profile, redirected, redirected_config, database):
                pytest.fail("Same profile admitted a second live deployment")
        assert not new_state.exists()


def test_mismatched_profile_refuses_before_creating_config_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin.services.remote_access.launch_gate import (
        ProfileLaunchError,
        profile_launch,
    )

    home = tmp_path / "home"
    _, deployment, config, database = saved_profile(home, tmp_path / "remote")
    monkeypatch.setenv("MONEYBIN_HOME", str(home))
    wrong = home / "profiles" / "other-profile"
    wrong.mkdir()
    with pytest.raises(ProfileLaunchError):
        with profile_launch("other-profile", deployment, config, database):
            pytest.fail("Mismatched profile admitted")
    assert list(wrong.iterdir()) == []
    assert not deployment.state_dir.exists()
