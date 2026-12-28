"""Durable, serialized profile configuration writes on synthetic profiles."""

import fcntl
import os
import stat
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event

import pytest
import yaml


def test_transaction_round_trip_is_private_and_keeps_lock_inode(tmp_path: Path) -> None:
    from moneybin.services.profile_config import profile_config_transaction

    tmp_path.chmod(0o755)
    with profile_config_transaction(tmp_path) as transaction:
        assert transaction.read() == {}
        transaction.replace({"mcp": {"remote": {"enabled": False}}})
    lock_inode = (tmp_path / "config.yaml.lock").stat().st_ino
    with profile_config_transaction(tmp_path) as transaction:
        assert transaction.read() == {"mcp": {"remote": {"enabled": False}}}
    assert stat.S_IMODE((tmp_path / "config.yaml").stat().st_mode) == 0o600
    assert (tmp_path / "config.yaml.lock").stat().st_ino == lock_inode


@pytest.mark.parametrize("raw", ["42\n", "[]\n", "false\n", "[broken"])
def test_transaction_refuses_invalid_document(tmp_path: Path, raw: str) -> None:
    from moneybin.services.profile_config import profile_config_transaction

    path = tmp_path / "config.yaml"
    path.write_text(raw)
    with profile_config_transaction(tmp_path) as transaction:
        with pytest.raises(ValueError):
            transaction.read()
    assert path.read_text() == raw


@pytest.mark.parametrize("name", ["config.yaml", "config.yaml.lock"])
@pytest.mark.parametrize("kind", ["symlink", "hardlink", "directory", "writable"])
def test_transaction_refuses_unsafe_files_without_changing_them(
    tmp_path: Path, name: str, kind: str
) -> None:
    from moneybin.services.profile_config import profile_config_transaction

    target = tmp_path / "target"
    target.write_text("retained: true\n")
    path = tmp_path / name
    if kind == "symlink":
        path.symlink_to(target)
    elif kind == "hardlink":
        os.link(target, path)
    elif kind == "directory":
        path.mkdir()
    else:
        path.write_text("retained: true\n")
        path.chmod(0o666)
    before = path.lstat()
    with pytest.raises((ValueError, OSError)):
        with profile_config_transaction(tmp_path) as transaction:
            transaction.read()
    assert path.lstat().st_ino == before.st_ino
    assert path.lstat().st_mode == before.st_mode
    assert target.read_text() == "retained: true\n"


def test_transaction_refuses_unsafe_parent_and_nested_entry(tmp_path: Path) -> None:
    from moneybin.services.profile_config import profile_config_transaction

    tmp_path.chmod(0o777)
    with pytest.raises(ValueError):
        with profile_config_transaction(tmp_path):
            pytest.fail("unsafe parent accepted")
    tmp_path.chmod(0o700)
    with profile_config_transaction(tmp_path):
        with pytest.raises(ValueError):
            with profile_config_transaction(tmp_path):
                pytest.fail("nested acquisition accepted")


def test_transaction_accepts_parent_alias_and_existing_readable_config(
    tmp_path: Path,
) -> None:
    from moneybin.services.profile_config import profile_config_transaction

    parent = tmp_path / "profiles"
    parent.mkdir()
    profile = parent / "alice"
    profile.mkdir(mode=0o755)
    alias = tmp_path / "alias"
    alias.symlink_to(parent, target_is_directory=True)
    path = profile / "config.yaml"
    path.write_text("retained: true\n")
    path.chmod(0o644)
    with profile_config_transaction(alias / "alice") as transaction:
        transaction.require_profile(alias / "alice")
        assert transaction.read() == {"retained": True}
        transaction.replace({"retained": True, "new": False})
    assert yaml.safe_load(path.read_text()) == {"retained": True, "new": False}


def test_atomic_replace_failure_retains_original_and_cleans_temporary(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin.services.profile_config import profile_config_transaction

    path = tmp_path / "config.yaml"
    path.write_text("retained: true\n")

    def fail_replace(*_args: object, **_kwargs: object) -> None:
        raise OSError("synthetic replace failure")

    monkeypatch.setattr(os, "replace", fail_replace)
    with profile_config_transaction(tmp_path) as transaction:
        with pytest.raises(OSError, match="synthetic replace"):
            transaction.replace({"retained": False})
    assert path.read_text() == "retained: true\n"
    assert {p.name for p in tmp_path.iterdir()} == {"config.yaml", "config.yaml.lock"}


def test_settings_set_waits_for_transaction_and_preserves_current_siblings(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin.services.profile_config import profile_config_transaction
    from moneybin.services.profile_service import ProfileService

    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    profile = tmp_path / "profiles" / "alice"
    profile.mkdir(parents=True)
    contended = Event()
    flock = fcntl.flock

    def observe_contention(fd: int, operation: int) -> None:
        try:
            flock(fd, operation)
        except BlockingIOError:
            if os.path.samestat(os.fstat(fd), (profile / "config.yaml.lock").stat()):
                contended.set()
            raise

    monkeypatch.setattr(fcntl, "flock", observe_contention)

    with ThreadPoolExecutor(max_workers=1) as executor:
        with profile_config_transaction(profile) as transaction:
            future = executor.submit(
                ProfileService().set, "alice", "logging.level", "DEBUG"
            )
            assert contended.wait(3)
            assert not future.done()
            transaction.replace({"unknown": {"retained": True}})
        future.result(timeout=3)
    assert yaml.safe_load((profile / "config.yaml").read_text()) == {
        "unknown": {"retained": True},
        "logging": {"level": "DEBUG"},
    }


def test_generator_does_not_overwrite_existing_profile(tmp_path: Path) -> None:
    from moneybin.utils.user_config import generate_profile_config

    path = tmp_path / "config.yaml"
    path.write_text("mcp:\n  remote:\n    enabled: false\n")
    generate_profile_config(tmp_path, "alice")
    assert path.read_text() == "mcp:\n  remote:\n    enabled: false\n"


def test_nested_enable_setting_preserves_siblings_and_validates_boolean(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin.services.profile_service import ProfileService

    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    profile = tmp_path / "profiles" / "alice"
    profile.mkdir(parents=True)
    path = profile / "config.yaml"
    path.write_text(
        "unknown: retained\nmcp:\n  server_name: preserved\n  remote:\n    grant_seconds: 90\n    enabled: true\n"
    )
    ProfileService().set("alice", "mcp.remote.enabled", "false")
    assert yaml.safe_load(path.read_text()) == {
        "unknown": "retained",
        "mcp": {
            "server_name": "preserved",
            "remote": {"grant_seconds": 90, "enabled": False},
        },
    }
    before = path.read_bytes()
    with pytest.raises(ValueError):
        ProfileService().set("alice", "mcp.remote.enabled", "invalid")
    assert path.read_bytes() == before


def test_whole_remote_string_is_refused_preserving_explicit_disable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin.services.profile_service import ProfileService

    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    profile = tmp_path / "profiles" / "alice"
    profile.mkdir(parents=True)
    path = profile / "config.yaml"
    document = {
        "unknown": "retained",
        "mcp": {
            "server_name": "preserved",
            "remote": {
                "enabled": False,
                "grant_seconds": 90,
                "resource_url": "https://mcp.example.com/mcp",
                "identity_issuer": "https://id.example.com",
                "owner_subject": "synthetic-owner",
                "upstream_client_id": "synthetic-client",
                "state_dir": "/synthetic/remote",
            },
        },
    }
    path.write_text(yaml.safe_dump(document))
    before = path.read_bytes()
    with pytest.raises(ValueError):
        ProfileService().set("alice", "mcp.remote", '{"grant_seconds": 91}')
    assert path.read_bytes() == before
    assert yaml.safe_load(path.read_text()) == document


def test_transaction_capability_requires_active_matching_profile(
    tmp_path: Path,
) -> None:
    from moneybin.services.profile_config import profile_config_transaction

    other = tmp_path / "other"
    other.mkdir()
    with profile_config_transaction(tmp_path) as transaction:
        transaction.require_profile(tmp_path)
        with pytest.raises(ValueError):
            transaction.require_profile(other)
    with pytest.raises(ValueError):
        transaction.require_profile(tmp_path)


@pytest.mark.asyncio
async def test_async_waiter_yields_and_can_acquire_with_inherited_context(
    tmp_path: Path,
) -> None:
    import asyncio

    from moneybin.services.profile_config import async_profile_config_transaction

    acquired = asyncio.Event()

    async def waiter() -> None:
        async with async_profile_config_transaction(tmp_path):
            acquired.set()

    async with async_profile_config_transaction(tmp_path):
        task = asyncio.create_task(waiter())
        await asyncio.sleep(0.06)
        assert not acquired.is_set()
    await asyncio.wait_for(task, timeout=1)
    assert acquired.is_set()


@pytest.mark.asyncio
async def test_async_wait_cancellation_leaves_no_lock(tmp_path: Path) -> None:
    import asyncio

    from moneybin.services.profile_config import async_profile_config_transaction

    async def waiter() -> None:
        async with async_profile_config_transaction(tmp_path):
            pytest.fail("cancelled waiter acquired lock")

    async with async_profile_config_transaction(tmp_path):
        task = asyncio.create_task(waiter())
        await asyncio.sleep(0.02)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    async with async_profile_config_transaction(tmp_path) as transaction:
        transaction.replace({"available": True})


@pytest.mark.asyncio
async def test_async_owner_cancellation_releases_lock(tmp_path: Path) -> None:
    import asyncio

    from moneybin.services.profile_config import async_profile_config_transaction

    acquired = asyncio.Event()

    async def owner() -> None:
        async with async_profile_config_transaction(tmp_path):
            acquired.set()
            await asyncio.Event().wait()

    task = asyncio.create_task(owner())
    await asyncio.wait_for(acquired.wait(), timeout=1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    async with async_profile_config_transaction(tmp_path) as transaction:
        assert transaction.read() == {}


@pytest.mark.asyncio
async def test_async_transaction_does_not_retry_timeout_from_body(
    tmp_path: Path,
) -> None:
    from filelock import Timeout

    from moneybin.services.profile_config import async_profile_config_transaction

    with pytest.raises(Timeout):
        async with async_profile_config_transaction(tmp_path):
            raise Timeout("synthetic operation timeout")


def test_unserialized_reader_uses_safe_yaml_without_acquiring_lock(
    tmp_path: Path,
) -> None:
    from moneybin.services.profile_config import (
        profile_config_transaction,
        read_profile_config,
    )

    assert read_profile_config(tmp_path) == {}
    assert not (tmp_path / "config.yaml.lock").exists()
    with profile_config_transaction(tmp_path) as transaction:
        transaction.replace({"mcp": {"remote": {"enabled": False}}})
        assert read_profile_config(tmp_path) == {"mcp": {"remote": {"enabled": False}}}


@pytest.mark.parametrize("raw", ["42\n", "[]\n", "false\n", "[broken"])
def test_unserialized_reader_refuses_invalid_yaml(tmp_path: Path, raw: str) -> None:
    from moneybin.services.profile_config import read_profile_config

    (tmp_path / "config.yaml").write_text(raw)
    with pytest.raises(ValueError):
        read_profile_config(tmp_path)


@pytest.mark.parametrize("kind", ["symlink", "hardlink", "directory", "writable"])
def test_unserialized_reader_refuses_unsafe_file(tmp_path: Path, kind: str) -> None:
    from moneybin.services.profile_config import read_profile_config

    target = tmp_path / "retained"
    target.write_text("retained: true\n")
    path = tmp_path / "config.yaml"
    if kind == "symlink":
        path.symlink_to(target)
    elif kind == "hardlink":
        os.link(target, path)
    elif kind == "directory":
        path.mkdir()
    else:
        path.write_text("retained: true\n")
        path.chmod(0o666)
    with pytest.raises((ValueError, OSError)):
        read_profile_config(tmp_path)
    assert target.read_text() == "retained: true\n"


@pytest.mark.parametrize("operation", ["transaction", "reader", "capability", "setter"])
def test_final_profile_symlink_refuses_cross_profile_access(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, operation: str
) -> None:
    from moneybin.services.profile_config import (
        profile_config_transaction,
        read_profile_config,
    )
    from moneybin.services.profile_service import ProfileService

    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    profiles = tmp_path / "profiles"
    beta = profiles / "beta"
    beta.mkdir(parents=True)
    alpha = profiles / "alpha"
    alpha.symlink_to(beta, target_is_directory=True)
    path = beta / "config.yaml"
    path.write_text("mcp:\n  remote:\n    enabled: false\n")
    before = path.read_bytes()
    with pytest.raises((ValueError, OSError)):
        if operation == "transaction":
            with profile_config_transaction(alpha) as transaction:
                transaction.replace({"incorrect": "profile"})
        elif operation == "reader":
            read_profile_config(alpha)
        elif operation == "capability":
            with profile_config_transaction(beta) as transaction:
                transaction.require_profile(alpha)
        else:
            ProfileService().set("alpha", "logging.level", "DEBUG")
    assert path.read_bytes() == before
    assert alpha.is_symlink()


@pytest.mark.parametrize("raw", ["", "# Existing profile comment\n", "null\n"])
def test_empty_yaml_remains_supported_for_settings_writes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, raw: str
) -> None:
    from moneybin.config import MoneyBinSettings
    from moneybin.services.profile_config import read_profile_config
    from moneybin.services.profile_service import ProfileService

    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    profile = tmp_path / "profiles" / "alice"
    profile.mkdir(parents=True)
    path = profile / "config.yaml"
    path.write_text(raw)
    assert yaml.safe_load(path.read_text()) is None
    assert MoneyBinSettings(profile="alice").mcp.remote.enabled is False
    assert read_profile_config(profile) == {}
    ProfileService().set("alice", "logging.level", "DEBUG")
    assert MoneyBinSettings(profile="alice").logging.level == "DEBUG"
    assert yaml.safe_load(path.read_text()) == {"logging": {"level": "DEBUG"}}


@pytest.mark.asyncio
@pytest.mark.parametrize("raw", ["", "# Existing profile comment\n", "null\n"])
async def test_empty_yaml_remains_supported_for_remote_disable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, raw: str
) -> None:
    from moneybin.config import MoneyBinSettings
    from moneybin.services.remote_access.disable import disable_remote_access

    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    profile = tmp_path / "profiles" / "alice"
    profile.mkdir(parents=True)
    path = profile / "config.yaml"
    path.write_text(raw)
    receipt = await disable_remote_access("alice")
    assert receipt.stopped_verified is True
    assert receipt.persisted_disabled_verified is True
    assert receipt.effective_disabled_verified is True
    assert MoneyBinSettings(profile="alice").mcp.remote.enabled is False
    assert yaml.safe_load(path.read_text())["mcp"]["remote"]["enabled"] is False
