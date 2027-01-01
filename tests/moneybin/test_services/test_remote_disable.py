"""Durable disable preserves profile data and requires exclusive process proof."""

from pathlib import Path
from typing import Any

import pytest
import yaml

from moneybin.config import MoneyBinSettings
from moneybin.services.remote_access.control_client import RemoteOperatorClient
from moneybin.services.remote_access.supervisor import ProfileOwnership


def _write_profile(home: Path, *, configured: bool = True) -> Path:
    directory = home / "profiles" / "alpha"
    directory.mkdir(parents=True, mode=0o700)
    remote: dict[str, Any] = {"enabled": configured, "stop_grace_seconds": 0.05}
    if configured:
        remote.update(
            resource_url="https://remote.example.test/mcp",
            identity_issuer="https://identity.example.test",
            owner_subject="synthetic-owner",
            upstream_client_id="synthetic-client",
            state_dir=str(directory / "remote"),
        )
    (directory / "config.yaml").write_text(
        yaml.safe_dump({"mcp": {"remote": remote}, "reporting": {"timezone": "UTC"}})
    )
    return directory


@pytest.fixture
def profile(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    return _write_profile(tmp_path)


@pytest.mark.asyncio
async def test_unconfigured_registered_profile_persists_disable_without_runtime(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin.services.remote_access.disable import disable_remote_access

    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    directory = _write_profile(tmp_path, configured=False)
    receipt = await disable_remote_access("Alpha")
    assert receipt.profile == "alpha"
    assert receipt.stopped_verified
    assert receipt.persisted_disabled_verified
    assert receipt.effective_disabled_verified
    assert MoneyBinSettings(profile="alpha").mcp.remote.enabled is False
    assert not (directory / "remote").exists()


@pytest.mark.asyncio
async def test_never_launched_profile_disables_and_preserves_identity_and_data(
    profile: Path,
) -> None:
    from moneybin.services.remote_access.disable import disable_remote_access

    before = yaml.safe_load((profile / "config.yaml").read_text())
    (profile / "moneybin.duckdb").write_bytes(b"synthetic-financial-data")
    (profile / "profile_id").write_text("synthetic-retained-id")
    receipt = await disable_remote_access("alpha")
    before["mcp"]["remote"]["enabled"] = False
    assert yaml.safe_load((profile / "config.yaml").read_text()) == before
    assert (profile / "moneybin.duckdb").read_bytes() == b"synthetic-financial-data"
    assert (profile / "profile_id").read_text() == "synthetic-retained-id"
    assert not (profile / "remote" / "authority").exists()
    assert receipt.stopped_verified
    assert receipt.persisted_disabled_verified
    assert receipt.effective_disabled_verified


@pytest.mark.asyncio
async def test_ack_without_owner_release_cannot_persist_disable(
    profile: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin.services.remote_access.disable import (
        RemoteDisableError,
        disable_remote_access,
    )

    async def acknowledge(self: RemoteOperatorClient) -> dict[str, bool]:
        return {"stopping": True}

    monkeypatch.setattr(RemoteOperatorClient, "stop", acknowledge)
    before = (profile / "config.yaml").read_bytes()
    with ProfileOwnership(profile / "remote"):
        with pytest.raises(RemoteDisableError) as failure:
            await disable_remote_access("alpha")
    assert failure.value.stage == "shutdown"
    assert not failure.value.receipt.stopped_verified
    assert (profile / "config.yaml").read_bytes() == before


@pytest.mark.asyncio
@pytest.mark.parametrize("source", ["environment", "dotenv"])
async def test_forced_enablement_refuses_before_stopping(
    profile: Path, monkeypatch: pytest.MonkeyPatch, source: str
) -> None:
    from moneybin.services.remote_access.disable import (
        RemoteDisableError,
        disable_remote_access,
    )

    if source == "environment":
        monkeypatch.setenv("MONEYBIN_MCP__REMOTE__ENABLED", "true")
    else:
        (profile.parent.parent / ".env.alpha").write_text(
            "MONEYBIN_MCP__REMOTE__ENABLED=true\n"
        )
    before = (profile / "config.yaml").read_bytes()
    with pytest.raises(RemoteDisableError) as failure:
        await disable_remote_access("alpha")
    assert failure.value.stage == "preflight"
    assert not failure.value.receipt.stopped_verified
    assert not (profile / "remote").exists()
    assert (profile / "config.yaml").read_bytes() == before


@pytest.mark.asyncio
async def test_partial_deployment_refuses_before_remote_activity(profile: Path) -> None:
    from moneybin.services.remote_access.disable import (
        RemoteDisableError,
        disable_remote_access,
    )

    document = {"mcp": {"remote": {"state_dir": str(profile / "remote")}}}
    (profile / "config.yaml").write_text(yaml.safe_dump(document))
    before = (profile / "config.yaml").read_bytes()
    with pytest.raises(RemoteDisableError) as failure:
        await disable_remote_access("alpha")
    assert failure.value.stage == "preflight"
    assert not (profile / "remote").exists()
    assert (profile / "config.yaml").read_bytes() == before


@pytest.mark.asyncio
async def test_unregistered_profile_does_not_create_configuration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin.services.remote_access.disable import (
        RemoteDisableError,
        disable_remote_access,
    )

    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    directory = tmp_path / "profiles" / "alpha"
    directory.mkdir(parents=True, mode=0o700)
    with pytest.raises(RemoteDisableError) as failure:
        await disable_remote_access("alpha")
    assert failure.value.stage == "preflight"
    assert not (directory / "config.yaml").exists()
    assert not (directory / "remote").exists()


@pytest.mark.asyncio
async def test_replace_failure_reports_stopped_without_rollback(
    profile: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin.services.profile_config import ProfileConfigTransaction
    from moneybin.services.remote_access.disable import (
        RemoteDisableError,
        disable_remote_access,
    )

    def fail_replace(
        self: ProfileConfigTransaction, document: dict[str, object], *, header: str = ""
    ) -> None:
        raise OSError("synthetic storage failure")

    monkeypatch.setattr(ProfileConfigTransaction, "replace", fail_replace)
    before = (profile / "config.yaml").read_bytes()
    with pytest.raises(RemoteDisableError) as failure:
        await disable_remote_access("alpha")
    assert failure.value.stage == "persistence"
    assert failure.value.receipt.stopped_verified
    assert not failure.value.receipt.persisted_disabled_verified
    assert not failure.value.receipt.effective_disabled_verified
    assert (profile / "config.yaml").read_bytes() == before
    with ProfileOwnership(profile / "remote"):
        pass


@pytest.mark.asyncio
async def test_fsync_failure_reports_proven_readback_facts_but_not_success(
    profile: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import os
    import stat

    from moneybin.services.remote_access.disable import (
        RemoteDisableError,
        disable_remote_access,
    )

    original_fsync = os.fsync

    def fail_directory_fsync(fd: int) -> None:
        if stat.S_ISDIR(os.fstat(fd).st_mode):
            raise OSError("synthetic directory fsync failure")
        original_fsync(fd)

    monkeypatch.setattr(os, "fsync", fail_directory_fsync)
    with pytest.raises(RemoteDisableError) as failure:
        await disable_remote_access("alpha")
    assert failure.value.stage == "persistence"
    assert failure.value.receipt.stopped_verified
    assert not failure.value.receipt.persisted_disabled_verified
    assert failure.value.receipt.effective_disabled_verified
    assert MoneyBinSettings(profile="alpha").mcp.remote.enabled is False


@pytest.mark.asyncio
async def test_postwrite_readback_failure_leaves_disable_in_place(
    profile: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin.services.profile_config import ProfileConfigTransaction
    from moneybin.services.remote_access.disable import (
        RemoteDisableError,
        disable_remote_access,
    )

    read = ProfileConfigTransaction.read
    reads = 0

    def fail_readback(self: ProfileConfigTransaction) -> dict[str, object]:
        nonlocal reads
        reads += 1
        if reads > 1:
            raise OSError("synthetic readback failure")
        return read(self)

    monkeypatch.setattr(ProfileConfigTransaction, "read", fail_readback)
    with pytest.raises(RemoteDisableError) as failure:
        await disable_remote_access("alpha")
    assert failure.value.stage == "persistence"
    assert failure.value.receipt.stopped_verified
    assert not failure.value.receipt.persisted_disabled_verified
    assert MoneyBinSettings(profile="alpha").mcp.remote.enabled is False


@pytest.mark.asyncio
async def test_effective_readback_failure_reports_persisted_disable(
    profile: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin.services.remote_access import disable

    real_settings = disable.MoneyBinSettings
    reads = 0

    def fail_fresh_settings(**kwargs: Any) -> MoneyBinSettings:
        nonlocal reads
        reads += 1
        if reads > 1:
            raise ValueError("synthetic fresh settings failure")
        return real_settings(**kwargs)

    monkeypatch.setattr(disable, "MoneyBinSettings", fail_fresh_settings)
    with pytest.raises(disable.RemoteDisableError) as failure:
        await disable.disable_remote_access("alpha")
    assert failure.value.stage == "persistence"
    assert failure.value.receipt.stopped_verified
    assert failure.value.receipt.persisted_disabled_verified
    assert not failure.value.receipt.effective_disabled_verified
    assert MoneyBinSettings(profile="alpha").mcp.remote.enabled is False


@pytest.mark.asyncio
async def test_concurrent_disable_calls_let_stop_progress_on_the_same_loop(
    profile: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import asyncio

    from moneybin.services.remote_access.disable import disable_remote_access

    async def acknowledge(self: RemoteOperatorClient) -> dict[str, bool]:
        await asyncio.sleep(0.025)
        return {"stopping": True}

    monkeypatch.setattr(RemoteOperatorClient, "stop", acknowledge)
    results = await asyncio.wait_for(
        asyncio.gather(disable_remote_access("alpha"), disable_remote_access("alpha")),
        timeout=1,
    )
    assert all(receipt.stopped_verified for receipt in results)
    assert all(receipt.persisted_disabled_verified for receipt in results)
    assert MoneyBinSettings(profile="alpha").mcp.remote.enabled is False


@pytest.mark.asyncio
@pytest.mark.parametrize("slash", [False, True])
async def test_stop_is_pinned_and_ownership_spans_persistence_and_verification(
    profile: Path, monkeypatch: pytest.MonkeyPatch, slash: bool
) -> None:
    import json

    from moneybin.services.profile_config import ProfileConfigTransaction
    from moneybin.services.remote_access import control_client
    from moneybin.services.remote_access.control import ControlReply
    from moneybin.services.remote_access.disable import disable_remote_access
    from moneybin.services.remote_access.models import ProfileDeployment
    from moneybin.services.remote_access.supervisor import ProfileOwnershipError

    deployment = ProfileDeployment(
        profile_id="alpha",
        resource_url="https://remote.example.test/mcp",
        identity_issuer="https://identity.example.test",
        owner_subject="synthetic-owner",
        state_dir=profile / "remote",
    )
    saved = profile / "config.yaml"
    if slash:
        saved.write_text(
            saved.read_text().replace(
                deployment.identity_issuer, deployment.identity_issuer + "/"
            )
        )
    owner = ProfileOwnership(profile / "remote")
    original_replace = ProfileConfigTransaction.replace
    original_read = ProfileConfigTransaction.read
    reads = 0

    async def exchange(directory: Path, payload: bytes) -> ControlReply:
        assert directory == profile / "remote"
        assert json.loads(payload) == {
            "command": "stop",
            "deployment_digest": deployment.identity_digest,
        }
        owner.close()
        return ControlReply(
            ok=True,
            result={"stopping": True, "deployment_digest": deployment.identity_digest},
        )

    def replace_under_owner(
        self: ProfileConfigTransaction, document: dict[str, object], *, header: str = ""
    ) -> None:
        with pytest.raises(ProfileOwnershipError):
            ProfileOwnership(profile / "remote")
        original_replace(self, document, header=header)

    def read_under_owner(self: ProfileConfigTransaction) -> dict[str, object]:
        nonlocal reads
        reads += 1
        if reads > 1:
            with pytest.raises(ProfileOwnershipError):
                ProfileOwnership(profile / "remote")
        return original_read(self)

    monkeypatch.setattr(control_client, "_exchange", exchange)
    monkeypatch.setattr(ProfileConfigTransaction, "replace", replace_under_owner)
    monkeypatch.setattr(ProfileConfigTransaction, "read", read_under_owner)
    try:
        receipt = await disable_remote_access("alpha")
    finally:
        owner.close()
    assert receipt.stopped_verified
    assert receipt.persisted_disabled_verified
    assert receipt.effective_disabled_verified
    assert yaml.safe_load(saved.read_text())["mcp"]["remote"]["identity_issuer"] == (
        deployment.identity_issuer + ("/" if slash else "")
    )


@pytest.mark.asyncio
async def test_cancelled_stop_releases_configuration_without_persisting_disable(
    profile: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import asyncio

    from moneybin.services.profile_config import async_profile_config_transaction
    from moneybin.services.remote_access.disable import disable_remote_access

    stopping = asyncio.Event()

    async def pause_stop(self: RemoteOperatorClient) -> dict[str, bool]:
        stopping.set()
        await asyncio.Event().wait()
        return {"stopping": True}

    monkeypatch.setattr(RemoteOperatorClient, "stop", pause_stop)
    before = (profile / "config.yaml").read_bytes()
    task = asyncio.create_task(disable_remote_access("alpha"))
    await asyncio.wait_for(stopping.wait(), timeout=1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    async with async_profile_config_transaction(profile):
        pass
    assert (profile / "config.yaml").read_bytes() == before
    assert not (profile / "remote").exists()


@pytest.mark.asyncio
async def test_explicit_profile_does_not_use_cached_settings_or_other_profile(
    profile: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin import config
    from moneybin.services.remote_access.disable import disable_remote_access

    other = profile.with_name("beta")
    other.mkdir(mode=0o700)
    (other / "config.yaml").write_text("mcp:\n  remote:\n    enabled: false\n")
    before = (other / "config.yaml").read_bytes()

    def unexpected_cached_settings() -> MoneyBinSettings:
        raise AssertionError("cached settings used")

    monkeypatch.setattr(config, "get_settings", unexpected_cached_settings)
    receipt = await disable_remote_access("Alpha")
    assert receipt.profile == "alpha"
    assert receipt.persisted_disabled_verified
    assert (other / "config.yaml").read_bytes() == before
    assert not (other / "remote").exists()


@pytest.mark.asyncio
async def test_fresh_readback_must_still_belong_to_the_locked_profile_home(
    profile: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from moneybin.services.remote_access.disable import (
        RemoteDisableError,
        disable_remote_access,
    )

    alternate_home = tmp_path / "alternate-home"
    alternate_profile = alternate_home / "profiles" / "alpha"
    alternate_profile.mkdir(parents=True, mode=0o700)
    document = yaml.safe_load((profile / "config.yaml").read_text())
    document["mcp"]["remote"]["enabled"] = False
    (alternate_profile / "config.yaml").write_text(yaml.safe_dump(document))

    async def change_home(self: RemoteOperatorClient) -> dict[str, bool]:
        monkeypatch.setenv("MONEYBIN_HOME", str(alternate_home))
        return {"stopping": True}

    monkeypatch.setattr(RemoteOperatorClient, "stop", change_home)
    with pytest.raises(RemoteDisableError) as failure:
        await disable_remote_access("alpha")
    assert failure.value.stage == "persistence"
    assert failure.value.receipt.stopped_verified
    assert failure.value.receipt.persisted_disabled_verified
    assert not failure.value.receipt.effective_disabled_verified


@pytest.mark.asyncio
async def test_effective_false_does_not_replace_explicit_persisted_false(
    profile: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin.services.profile_config import ProfileConfigTransaction
    from moneybin.services.remote_access.disable import (
        RemoteDisableError,
        disable_remote_access,
    )

    def incomplete_replace(
        self: ProfileConfigTransaction, document: dict[str, object], *, header: str = ""
    ) -> None:
        return

    monkeypatch.setenv("MONEYBIN_MCP__REMOTE__ENABLED", "false")
    monkeypatch.setattr(ProfileConfigTransaction, "replace", incomplete_replace)
    with pytest.raises(RemoteDisableError) as failure:
        await disable_remote_access("alpha")
    assert failure.value.stage == "persistence"
    assert failure.value.receipt.stopped_verified
    assert not failure.value.receipt.persisted_disabled_verified
    assert failure.value.receipt.effective_disabled_verified
    assert (
        yaml.safe_load((profile / "config.yaml").read_text())["mcp"]["remote"][
            "enabled"
        ]
        is True
    )


@pytest.mark.asyncio
async def test_unsafe_remote_alias_cannot_prove_shutdown_or_touch_target(
    profile: Path, tmp_path: Path
) -> None:
    from moneybin.services.remote_access.disable import (
        RemoteDisableError,
        disable_remote_access,
    )

    target = tmp_path / "target"
    target.mkdir(mode=0o700)
    (target / "retained").write_bytes(b"synthetic-grants")
    (profile / "remote").symlink_to(target, target_is_directory=True)
    before = (profile / "config.yaml").read_bytes()
    with pytest.raises(RemoteDisableError) as failure:
        await disable_remote_access("alpha")
    assert failure.value.stage == "shutdown"
    assert not failure.value.receipt.stopped_verified
    assert (profile / "config.yaml").read_bytes() == before
    assert list(target.iterdir()) == [target / "retained"]
    assert (target / "retained").read_bytes() == b"synthetic-grants"


@pytest.mark.asyncio
async def test_existing_grants_and_local_mcp_settings_survive_disable(
    profile: Path,
) -> None:
    from moneybin.services.remote_access.disable import disable_remote_access

    document = yaml.safe_load((profile / "config.yaml").read_text())
    document["mcp"]["max_rows"] = 17
    (profile / "config.yaml").write_text(yaml.safe_dump(document))
    authority = profile / "remote" / "authority"
    authority.mkdir(parents=True, mode=0o700)
    (profile / "remote").chmod(0o700)
    (authority / "state.db").write_bytes(b"synthetic-retained-grants")
    receipt = await disable_remote_access("alpha")
    assert receipt.stopped_verified
    assert (authority / "state.db").read_bytes() == b"synthetic-retained-grants"
    assert MoneyBinSettings(profile="alpha").mcp.max_rows == 17


@pytest.mark.asyncio
@pytest.mark.parametrize("cleared", [False, True])
async def test_old_profile_owner_blocks_disable_after_binding_changes(
    profile: Path, monkeypatch: pytest.MonkeyPatch, cleared: bool
) -> None:
    from moneybin.services.remote_access.disable import (
        RemoteDisableError,
        disable_remote_access,
    )

    async def acknowledge(self: RemoteOperatorClient) -> dict[str, bool]:
        return {"stopping": True}

    monkeypatch.setattr(RemoteOperatorClient, "stop", acknowledge)
    with ProfileOwnership(profile / "remote", profile_dir=profile):
        if cleared:
            (profile / "config.yaml").write_text(
                "mcp:\n  remote:\n    stop_grace_seconds: 0.05\n"
            )
        else:
            monkeypatch.setenv(
                "MONEYBIN_MCP__REMOTE__STATE_DIR", str(profile / "new-state")
            )
        before = (profile / "config.yaml").read_bytes()
        with pytest.raises(RemoteDisableError) as failure:
            await disable_remote_access("alpha")
        # The raise is `from None`, so name the hidden cause for a CI-only failure.
        assert failure.value.stage == "shutdown", repr(failure.value.__context__)
        assert not failure.value.receipt.stopped_verified
        assert (profile / "config.yaml").read_bytes() == before
