"""Profile deletion retains remote exclusion through all destructive cleanup."""

from collections.abc import Callable
from pathlib import Path

import pytest
import yaml

from moneybin.services.profile_service import ProfileService
from moneybin.services.remote_access.quiescence import RemoteQuiescenceError
from moneybin.services.remote_access.supervisor import (
    ProfileLifetimeFence,
    ProfileOwnership,
    ProfileOwnershipError,
)


def _profile(home: Path) -> Path:
    profile = home / "profiles" / "alice"
    profile.mkdir(parents=True)
    (profile / "config.yaml").write_text(
        "mcp:\n  remote:\n    stop_grace_seconds: 0.03\n"
    )
    (profile / "profile_id").write_text("synthetic-id")
    (profile / "data").write_text("synthetic-data")
    return profile


def _fake_cleanup(
    monkeypatch: pytest.MonkeyPatch,
    check: Callable[[], None] = lambda: None,
) -> list[str]:
    calls: list[str] = []

    class Store:
        def __init__(self, *, profile: str) -> None:
            check()
            calls.append(f"store:{profile}")

        def delete_key(self, name: str) -> None:
            check()
            calls.append(f"key:{name}")

    def clear_tokens(profile_id: str) -> None:
        check()
        calls.append(f"tokens:{profile_id}")

    monkeypatch.setattr("moneybin.secrets.SecretStore", Store)
    monkeypatch.setattr(
        "moneybin.connectors.sync_client.SyncClient.clear_tokens_for_profile",
        clear_tokens,
    )
    return calls


def test_delete_refuses_cleared_config_with_running_old_owner(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    profile = _profile(tmp_path)
    service = ProfileService()
    calls = _fake_cleanup(monkeypatch)
    before = {p.name: p.read_bytes() for p in profile.iterdir()}
    with ProfileOwnership(tmp_path / "old-a", profile_dir=profile):
        with pytest.raises(RemoteQuiescenceError):
            service.delete("alice")
    assert {p.name: p.read_bytes() for p in profile.iterdir()} == before
    assert calls == []


def test_local_delete_keeps_fence_through_token_key_and_directory_cleanup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    profile = _profile(tmp_path)

    def require_fence() -> None:
        with pytest.raises(ProfileOwnershipError):
            with ProfileLifetimeFence(profile):
                pass

    calls = _fake_cleanup(monkeypatch, require_fence)
    original_rmdir = Path.rmdir

    def checked_rmdir(path: Path) -> None:
        if path == profile:
            require_fence()
        original_rmdir(path)
        if path == profile:
            require_fence()

    monkeypatch.setattr(Path, "rmdir", checked_rmdir)
    ProfileService().delete("alice")
    assert not profile.exists()
    assert calls[0] == "tokens:synthetic-id"
    assert len(calls) == 3
    with ProfileLifetimeFence(profile):
        pass


def test_delete_rechecks_remote_setup_after_acquiring_fence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    profile = _profile(tmp_path)
    calls = _fake_cleanup(monkeypatch)
    document = {
        "mcp": {
            "remote": {
                "enabled": False,
                "resource_url": "https://mcp.example.com/mcp",
                "identity_issuer": "https://id.example.com",
                "owner_subject": "synthetic-owner",
                "state_dir": str(tmp_path / "new-setup"),
            }
        }
    }

    def setup_during_acquisition(path: Path) -> ProfileLifetimeFence:
        (profile / "config.yaml").write_text(yaml.safe_dump(document))
        return ProfileLifetimeFence(path)

    monkeypatch.setattr(
        "moneybin.services.remote_access.supervisor.ProfileLifetimeFence",
        setup_during_acquisition,
    )
    with pytest.raises(RemoteQuiescenceError):
        ProfileService().delete("alice")
    assert yaml.safe_load((profile / "config.yaml").read_text()) == document
    assert (profile / "data").read_text() == "synthetic-data"
    assert (profile / "profile_id").read_text() == "synthetic-id"
    assert calls == []


@pytest.mark.parametrize("drift", ["before", "acquisition"])
def test_delete_refuses_home_drift_from_cached_target(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, drift: str
) -> None:
    home_a, home_b = tmp_path / "a", tmp_path / "b"
    profile_a, profile_b = _profile(home_a), _profile(home_b)
    monkeypatch.setenv("MONEYBIN_HOME", str(home_a))
    service = ProfileService()
    calls = _fake_cleanup(monkeypatch)
    if drift == "before":
        monkeypatch.setenv("MONEYBIN_HOME", str(home_b))
    else:

        def drift_during_acquisition(path: Path) -> ProfileLifetimeFence:
            fence = ProfileLifetimeFence(path)
            monkeypatch.setenv("MONEYBIN_HOME", str(home_b))
            return fence

        monkeypatch.setattr(
            "moneybin.services.remote_access.supervisor.ProfileLifetimeFence",
            drift_during_acquisition,
        )
    with pytest.raises((ValueError, RemoteQuiescenceError)):
        service.delete("alice")
    for profile in (profile_a, profile_b):
        assert (profile / "data").read_text() == "synthetic-data"
        assert (profile / "profile_id").read_text() == "synthetic-id"
    assert calls == []


def test_delete_pins_canonical_target_when_profiles_parent_alias_changes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    initial = _profile(tmp_path / "initial")
    other = _profile(tmp_path / "other")
    (other / "marker").write_text("other-namespace")
    home = tmp_path / "home"
    home.mkdir()
    alias = home / "profiles"
    alias.symlink_to(initial.parent, target_is_directory=True)
    monkeypatch.setenv("MONEYBIN_HOME", str(home))

    def redirect_alias() -> None:
        if alias.resolve() == initial.parent:
            alias.unlink()
            alias.symlink_to(other.parent, target_is_directory=True)

    calls = _fake_cleanup(monkeypatch, redirect_alias)
    ProfileService().delete("alice")
    assert (other / "marker").read_text() == "other-namespace"
    assert (other / "data").read_text() == "synthetic-data"
    assert (other / "profile_id").read_text() == "synthetic-id"
    assert not initial.exists()
    assert calls[0] == "tokens:synthetic-id"
