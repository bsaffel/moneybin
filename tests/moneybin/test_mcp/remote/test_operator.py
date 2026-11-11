"""Profile-wide remote withdrawal needs neither a financial DB nor a live server."""

from __future__ import annotations

import importlib
import os
import tempfile
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest

from moneybin.config import RemoteMCPConfig
from moneybin.mcp.remote.authority import RemoteAuthority
from moneybin.mcp.remote.operator import make_withdrawal_handler
from moneybin.services.remote_access.control import (
    LocalControlServer,
)
from moneybin.services.remote_access.state import RemoteStateStore
from moneybin.services.remote_access.supervisor import ProfileOwnership
from tests.moneybin.test_mcp.remote.test_state import (
    MemorySecrets,
    make_approval,
    make_deployment,
)

pytestmark = pytest.mark.unit


def operator():
    """Import inside each test so a missing implementation is an explicit RED."""
    return importlib.import_module("moneybin.services.remote_access.withdrawal")


async def test_unconfigured_remote_is_noop_without_secrets_or_db() -> None:
    receipt = await operator().withdraw_remote_access("alpha", RemoteMCPConfig())
    assert receipt.profile == "alpha"
    assert receipt.withdrawn is False


async def test_partial_deployment_refuses_without_false_success(tmp_path: Path) -> None:
    module = operator()
    with pytest.raises(module.RemoteWithdrawalError):
        await module.withdraw_remote_access(
            "alpha", RemoteMCPConfig(state_dir=tmp_path / "alpha")
        )


async def test_offline_withdrawal_revokes_every_backend_and_survives_reopen(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    module = operator()
    deployment = make_deployment(tmp_path)
    secrets = MemorySecrets()
    with ProfileOwnership(deployment.state_dir) as ownership:
        store = await RemoteStateStore.initialize(
            deployment, secrets, max_size_bytes=67108864, ownership=ownership
        )
        await store.close()
    store = await RemoteStateStore.open(deployment, secrets, max_size_bytes=67108864)
    approval = make_approval(deployment)
    other = approval.model_copy(
        update={
            "connection": approval.connection.model_copy(
                update={
                    "client_id": "other-client",
                    "connection_id": "other-connection",
                }
            )
        }
    )
    await store.put_grant(approval)
    await store.put_grant(other)
    await store.close()
    monkeypatch.setattr(module.SecretStore, "for_remote", Mock(return_value=secrets))
    config = RemoteMCPConfig(**deployment.model_dump(exclude={"profile_id"}))
    receipt = await module.withdraw_remote_access("alpha", config)
    assert receipt.withdrawn is True
    assert receipt.profile == "alpha"
    reopened = await RemoteStateStore.open(
        deployment, secrets, max_size_bytes=config.max_auth_storage_bytes
    )
    try:
        assert await reopened.get_grant(approval.connection) is None
        assert await reopened.get_grant(other.connection) is None
    finally:
        await reopened.close()


async def test_busy_owner_never_opens_authority_concurrently(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    module = operator()
    deployment = make_deployment(tmp_path)
    opened = AsyncMock()
    monkeypatch.setattr(module.RemoteStateStore, "open", opened)
    with ProfileOwnership(deployment.state_dir):
        with pytest.raises(module.RemoteWithdrawalError):
            await module.withdraw_remote_access(
                "alpha",
                RemoteMCPConfig(**deployment.model_dump(exclude={"profile_id"})),
            )
    opened.assert_not_awaited()


async def test_missing_authority_does_not_create_new_keys(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    module = operator()
    deployment = make_deployment(tmp_path)
    secrets = MemorySecrets()
    monkeypatch.setattr(module.SecretStore, "for_remote", Mock(return_value=secrets))
    with pytest.raises(module.RemoteWithdrawalError):
        await module.withdraw_remote_access(
            "alpha", RemoteMCPConfig(**deployment.model_dump(exclude={"profile_id"}))
        )
    assert not secrets.values


async def test_live_withdrawal_requires_explicit_success_ack(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    module = operator()
    deployment = make_deployment(tmp_path)
    monkeypatch.setattr(module, "_has_control_socket", Mock(return_value=True))
    live = AsyncMock(return_value=False)
    monkeypatch.setattr(module, "_withdraw_live", live)
    with pytest.raises(module.RemoteWithdrawalError):
        await module.withdraw_remote_access(
            "alpha", RemoteMCPConfig(**deployment.model_dump(exclude={"profile_id"}))
        )
    live.return_value = True
    assert (
        await module.withdraw_remote_access(
            "alpha", RemoteMCPConfig(**deployment.model_dump(exclude={"profile_id"}))
        )
    ).withdrawn is True


async def test_noncanonical_profile_never_selects_ambient_profile() -> None:
    module = operator()
    with pytest.raises(module.RemoteWithdrawalError):
        await module.withdraw_remote_access("../alpha", RemoteMCPConfig())


@pytest.mark.parametrize("binding", ["match", "profile", "resource", "owner"])
async def test_live_withdrawal_uses_real_private_ipc_and_durable_authority(
    binding: str,
) -> None:
    """The helper verifies Darwin/Linux peer credentials and acknowledges persistence."""
    module = operator()
    original_cwd = Path.cwd()
    with tempfile.TemporaryDirectory(
        prefix="mb32-withdraw-", dir="/private/tmp"
    ) as temporary:
        deployment = make_deployment(Path(temporary))
        config = RemoteMCPConfig(**deployment.model_dump(exclude={"profile_id"}))
        secrets = MemorySecrets()
        with ProfileOwnership(deployment.state_dir) as ownership:
            store = await RemoteStateStore.initialize(
                deployment, secrets, max_size_bytes=67108864, ownership=ownership
            )
            approval = make_approval(deployment)
            await store.put_grant(approval)
            authority = RemoteAuthority(store, config)

            server = LocalControlServer(
                ownership.backend_path("control.sock"),
                make_withdrawal_handler(deployment, authority),
            )
            try:
                await server.start()
                ownership.record_socket(deployment.state_dir / "control.sock")
                if binding == "match":
                    receipt = await module.withdraw_remote_access("alpha", config)
                    assert receipt.withdrawn is True
                    assert await store.get_grant(approval.connection) is None
                else:
                    selected = deployment.model_copy(
                        update={
                            "profile_id": "beta" if binding == "profile" else "alpha",
                            "resource_url": "https://other.example.test/mcp"
                            if binding == "resource"
                            else deployment.resource_url,
                            "owner_subject": "other-owner"
                            if binding == "owner"
                            else deployment.owner_subject,
                        }
                    )
                    with pytest.raises(module.RemoteWithdrawalError):
                        await module.withdraw_remote_access(
                            selected.profile_id,
                            RemoteMCPConfig(
                                **selected.model_dump(exclude={"profile_id"})
                            ),
                        )
                    assert await store.get_grant(approval.connection) is not None
                assert Path.cwd() == original_cwd
            finally:
                await server.close()
                await store.close()


@pytest.mark.parametrize("kind", ["regular", "symlink", "permissive"])
async def test_untrusted_control_path_never_falls_back_to_disk(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    import socket

    module = operator()
    deployment = make_deployment(tmp_path)
    deployment.state_dir.mkdir(mode=0o700)
    path = deployment.state_dir / "control.sock"
    endpoint = None
    try:
        if kind == "regular":
            path.write_text("not a socket")
        elif kind == "symlink":
            path.symlink_to(tmp_path / "elsewhere")
        else:
            # Keep the synthetic bind path short on Darwin; the path checks do
            # not need a listening server.
            with tempfile.TemporaryDirectory(
                prefix="mb32-mode-", dir="/private/tmp"
            ) as temporary:
                short = make_deployment(Path(temporary))
                short.state_dir.mkdir(mode=0o700)
                endpoint = socket.socket(socket.AF_UNIX)
                endpoint.bind(str(short.state_dir / "control.sock"))
                os.chmod(short.state_dir / "control.sock", 0o666)  # noqa: S103 # Deliberately unsafe synthetic socket.
                opened = AsyncMock()
                monkeypatch.setattr(module.RemoteStateStore, "open", opened)
                with pytest.raises(module.RemoteWithdrawalError):
                    await module.withdraw_remote_access(
                        "alpha",
                        RemoteMCPConfig(**short.model_dump(exclude={"profile_id"})),
                    )
                opened.assert_not_awaited()
                return
        opened = AsyncMock()
        monkeypatch.setattr(module.RemoteStateStore, "open", opened)
        with pytest.raises(module.RemoteWithdrawalError):
            await module.withdraw_remote_access(
                "alpha",
                RemoteMCPConfig(**deployment.model_dump(exclude={"profile_id"})),
            )
        opened.assert_not_awaited()
    finally:
        if endpoint is not None:
            endpoint.close()
