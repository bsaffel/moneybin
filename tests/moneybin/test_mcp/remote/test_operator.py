"""Profile-wide remote withdrawal needs neither a financial DB nor a live server."""

from __future__ import annotations

import importlib
import json
import os
import tempfile
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, Mock

import pytest

from moneybin.config import RemoteMCPConfig
from moneybin.mcp.remote.authority import RemoteAuthority
from moneybin.mcp.remote.operator import make_withdrawal_handler
from moneybin.services.remote_access.control import (
    ControlReply,
    LocalControlError,
    LocalControlServer,
)
from moneybin.services.remote_access.state import RemoteStateStore
from moneybin.services.remote_access.supervisor import ProfileOwnership
from tests.moneybin.test_mcp.remote import SOCKET_ROOT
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
        prefix="mb32-withdraw-", dir=SOCKET_ROOT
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
                prefix="mb32-mode-", dir=SOCKET_ROOT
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


async def _seed(tmp_path: Path, profile: str = "alpha") -> tuple[Any, ...]:
    deployment = make_deployment(tmp_path, profile=profile)
    secrets = MemorySecrets(profile)
    first = make_approval(deployment)
    second = first.model_copy(
        update={
            "connection": first.connection.model_copy(update={"connection_id": "other"})
        }
    )
    with ProfileOwnership(deployment.state_dir) as ownership:
        state = await RemoteStateStore.initialize(
            deployment, secrets, max_size_bytes=67108864, ownership=ownership
        )
        try:
            first_grant = await state.put_grant(first)
            second_grant = await state.put_grant(second)
        finally:
            await state.close()
    config = RemoteMCPConfig(**deployment.model_dump(exclude={"profile_id"}))
    return deployment, secrets, config, first, second, first_grant, second_grant


@pytest.mark.parametrize("slash", [False, True])
@pytest.mark.parametrize("selection", ["one", "all", "unknown"])
async def test_explicit_offline_revocation_is_exact_and_durable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, selection: str, slash: bool
) -> None:
    from moneybin.config import MCPConfig, MoneyBinSettings

    module = operator()
    deployment, secrets, config, first, second, first_grant, second_grant = await _seed(
        tmp_path
    )
    beta, beta_secrets, _, beta_first, _, beta_grant, _ = await _seed(tmp_path, "beta")
    selected: list[str] = []

    def remote_store(profile: str) -> MemorySecrets:
        selected.append(profile)
        assert profile == "alpha"
        return secrets

    monkeypatch.setattr(module.SecretStore, "for_remote", remote_store)
    grant_id = {"one": first_grant.id, "all": None, "unknown": "unknown-valid-grant"}[
        selection
    ]
    assert not config.enabled
    if slash:
        supplied = config.model_copy(
            update={"identity_issuer": deployment.identity_issuer + "/"}
        )
        config = MoneyBinSettings(
            profile="alpha", mcp=MCPConfig(remote=supplied)
        ).mcp.remote
    receipt = await module.revoke_remote_access("alpha", config, grant_id=grant_id)
    assert (
        await module.revoke_remote_access("alpha", config, grant_id=grant_id) == receipt
    )
    assert receipt == {
        "withdrawn": True,
        "deployment_digest": deployment.identity_digest,
    }
    assert receipt["withdrawn"] is True
    assert selected == ["alpha", "alpha"]
    reopened = await RemoteStateStore.open(deployment, secrets, max_size_bytes=67108864)
    try:
        assert await reopened.get_grant(first.connection) == (
            first_grant if selection == "unknown" else None
        )
        assert await reopened.get_grant(second.connection) == (
            None if selection == "all" else second_grant
        )
    finally:
        await reopened.close()
    other = await RemoteStateStore.open(beta, beta_secrets, max_size_bytes=67108864)
    try:
        assert await other.get_grant(beta_first.connection) == beta_grant
    finally:
        await other.close()


@pytest.mark.parametrize(
    "grant_id", ["", "   ", "\n", "grant\x1b", "x" * 257, 1, True, []]
)
async def test_invalid_explicit_grant_refuses_before_any_io(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, grant_id: Any
) -> None:
    module = operator()
    config = RemoteMCPConfig(
        **make_deployment(tmp_path).model_dump(exclude={"profile_id"})
    )

    def forbidden(*args: Any, **kwargs: Any) -> Any:
        pytest.fail("Malformed grant reached filesystem, credentials or IPC")

    monkeypatch.setattr(module, "_has_control_socket", forbidden)
    monkeypatch.setattr(module, "ProfileOwnership", forbidden)
    monkeypatch.setattr(module, "RemoteOperatorClient", forbidden)
    monkeypatch.setattr(module.SecretStore, "for_remote", forbidden)
    with pytest.raises(LocalControlError) as caught:
        await module.revoke_remote_access("alpha", config, grant_id=grant_id)
    assert "ledger" not in str(caught.value)
    assert config.state_dir is not None
    assert not config.state_dir.exists()


async def test_explicit_revocation_missing_root_creates_no_state_or_keys(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    module = operator()
    deployment = make_deployment(tmp_path)
    config = RemoteMCPConfig(**deployment.model_dump(exclude={"profile_id"}))
    secrets = Mock(side_effect=AssertionError("Missing root accessed credentials"))
    monkeypatch.setattr(module.SecretStore, "for_remote", secrets)
    with pytest.raises(LocalControlError):
        await module.revoke_remote_access("alpha", config)
    assert not deployment.state_dir.exists()
    secrets.assert_not_called()


async def test_explicit_revocation_busy_owner_never_opens_state_or_keys(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    module = operator()
    deployment = make_deployment(tmp_path)
    config = RemoteMCPConfig(**deployment.model_dump(exclude={"profile_id"}))
    opened = AsyncMock()
    secret_store = Mock()
    monkeypatch.setattr(module.RemoteStateStore, "open", opened)
    monkeypatch.setattr(module.SecretStore, "for_remote", secret_store)
    with ProfileOwnership(deployment.state_dir):
        with pytest.raises(LocalControlError):
            await module.revoke_remote_access("alpha", config, grant_id="grant-one")
    opened.assert_not_awaited()
    secret_store.assert_not_called()


@pytest.mark.parametrize("kind", ["regular", "dangling", "directory"])
async def test_explicit_untrusted_control_entry_never_selects_offline_storage(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    module = operator()
    deployment = make_deployment(tmp_path)
    config = RemoteMCPConfig(**deployment.model_dump(exclude={"profile_id"}))
    deployment.state_dir.mkdir(mode=0o700)
    endpoint = deployment.state_dir / "control.sock"
    if kind == "regular":
        endpoint.write_text("preserve")
    elif kind == "dangling":
        endpoint.symlink_to(tmp_path / "missing")
    else:
        endpoint.mkdir()
    opened = AsyncMock()
    secret_store = Mock()
    monkeypatch.setattr(module.RemoteStateStore, "open", opened)
    monkeypatch.setattr(module.SecretStore, "for_remote", secret_store)
    with pytest.raises(LocalControlError):
        await module.revoke_remote_access("alpha", config, grant_id="grant-one")
    opened.assert_not_awaited()
    secret_store.assert_not_called()
    assert endpoint.lstat()


async def test_late_control_entry_prevents_offline_authority_open(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    module = operator()
    deployment = make_deployment(tmp_path)
    config = RemoteMCPConfig(**deployment.model_dump(exclude={"profile_id"}))
    deployment.state_dir.mkdir(mode=0o700)

    class LateControlOwnership(ProfileOwnership):
        def __enter__(self) -> ProfileOwnership:
            result = super().__enter__()
            (deployment.state_dir / "control.sock").symlink_to(tmp_path / "missing")
            return result

    opened = AsyncMock()
    secret_store = Mock()
    monkeypatch.setattr(module, "ProfileOwnership", LateControlOwnership)
    monkeypatch.setattr(module.RemoteStateStore, "open", opened)
    monkeypatch.setattr(module.SecretStore, "for_remote", secret_store)
    with pytest.raises(LocalControlError):
        await module.revoke_remote_access("alpha", config)
    opened.assert_not_awaited()
    secret_store.assert_not_called()


@pytest.mark.parametrize(
    "ack", ["numeric", "false", "stale", "extra", "missing", "error"]
)
async def test_explicit_ipc_ack_is_exact_and_never_falls_back(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, ack: str
) -> None:
    module = operator()
    deployment = make_deployment(tmp_path)
    config = RemoteMCPConfig(**deployment.model_dump(exclude={"profile_id"}))
    deployment.state_dir.mkdir(mode=0o700)
    (deployment.state_dir / "control.sock").write_text("presence selects IPC only")
    result: dict[str, Any] = {
        "withdrawn": True,
        "deployment_digest": deployment.identity_digest,
    }
    if ack == "numeric":
        result["withdrawn"] = 1
    elif ack == "false":
        result["withdrawn"] = False
    elif ack == "stale":
        result["deployment_digest"] = "0" * 64
    elif ack == "extra":
        result["unexpected"] = True
    elif ack == "missing":
        result.pop("withdrawn")
    sent: list[dict[str, Any]] = []

    async def exchange(path: Path, payload: bytes) -> ControlReply:
        sent.append(json.loads(payload))
        return ControlReply(ok=ack != "error", result=result)

    opened = AsyncMock()
    secret_store = Mock()
    monkeypatch.setattr(
        "moneybin.services.remote_access.control_client._exchange", exchange
    )
    monkeypatch.setattr(module.RemoteStateStore, "open", opened)
    monkeypatch.setattr(module.SecretStore, "for_remote", secret_store)
    with pytest.raises(LocalControlError) as caught:
        await module.revoke_remote_access("alpha", config, grant_id="grant-one")
    assert "ledger" not in str(caught.value)
    assert sent == [
        {
            "command": "revoke",
            "grant_id": "grant-one",
            "deployment_digest": deployment.identity_digest,
        }
    ]
    opened.assert_not_awaited()
    secret_store.assert_not_called()


async def test_offline_state_closes_before_profile_ownership_releases(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    module = operator()
    deployment, secrets, config, _, _, first, _ = await _seed(tmp_path)
    monkeypatch.setattr(module.SecretStore, "for_remote", Mock(return_value=secrets))
    original_close = RemoteStateStore.close
    closed: list[bool] = []

    async def close_while_owned(state: RemoteStateStore) -> None:
        from moneybin.services.remote_access.supervisor import ProfileOwnershipError

        with pytest.raises(ProfileOwnershipError):
            ProfileOwnership(deployment.state_dir, create=False)
        await original_close(state)
        closed.append(True)

    monkeypatch.setattr(RemoteStateStore, "close", close_while_owned)
    await module.revoke_remote_access("alpha", config, grant_id=first.id)
    assert closed == [True]
    with ProfileOwnership(deployment.state_dir, create=False):
        pass


@pytest.mark.parametrize("selection", ["one", "all", "unknown"])
async def test_explicit_live_revocation_uses_real_bound_ipc(
    monkeypatch: pytest.MonkeyPatch, selection: str
) -> None:
    module = operator()
    with tempfile.TemporaryDirectory(prefix="mb-revoke-", dir=SOCKET_ROOT) as root:
        (
            deployment,
            secrets,
            config,
            first,
            second,
            first_grant,
            second_grant,
        ) = await _seed(Path(root))
        secret_store = Mock(
            side_effect=AssertionError("Live IPC opened offline credentials")
        )
        monkeypatch.setattr(module.SecretStore, "for_remote", secret_store)
        with ProfileOwnership(deployment.state_dir) as ownership:
            state = await RemoteStateStore.open(
                deployment, secrets, max_size_bytes=67108864
            )
            authority = RemoteAuthority(state, config)
            server = LocalControlServer(
                ownership.backend_path("control.sock"),
                make_withdrawal_handler(deployment, authority),
            )
            try:
                await server.start()
                ownership.record_socket(deployment.state_dir / "control.sock")
                grant_id = {
                    "one": first_grant.id,
                    "all": None,
                    "unknown": "unknown-grant",
                }[selection]
                receipt = await module.revoke_remote_access(
                    "alpha", config, grant_id=grant_id
                )
                assert receipt == {
                    "withdrawn": True,
                    "deployment_digest": deployment.identity_digest,
                }
                assert await state.get_grant(first.connection) == (
                    first_grant if selection == "unknown" else None
                )
                assert await state.get_grant(second.connection) == (
                    None if selection == "all" else second_grant
                )
                secret_store.assert_not_called()
            finally:
                await server.close()
                await state.close()


@pytest.fixture(autouse=True)
def _isolated_lifetime_profile(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    (tmp_path / "profiles").mkdir(parents=True, mode=0o700, exist_ok=True)
