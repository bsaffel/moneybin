"""Private owner setup with synthetic node state and a disposable provider."""

from pathlib import Path
from typing import Any

import pytest
import yaml
from pydantic import SecretStr

from moneybin.config import MoneyBinSettings
from moneybin.mcp.remote import native_session
from moneybin.secrets import SecretUnavailableError
from moneybin.services.remote_access.identity_setup import IdentitySetupError
from moneybin.services.remote_access.models import ProfileBootstrap
from moneybin.services.remote_access.pocket import PocketOwnerSpec
from moneybin.services.remote_access.state import RemoteStateStore
from moneybin.services.remote_access.supervisor import ProfileOwnership
from tests.moneybin.test_mcp.remote.test_identity_setup import MemorySecrets
from tests.moneybin.test_mcp.remote.test_node_state import (
    _metadata,  # pyright: ignore[reportPrivateUsage]  # synthetic FileStore
    _wire,  # pyright: ignore[reportPrivateUsage]  # synthetic FileStore
    _write_state,  # pyright: ignore[reportPrivateUsage]  # synthetic FileStore
)
from tests.moneybin.test_mcp.remote.test_pocket import CLIENT, OWNER, VALUE
from tests.moneybin.test_mcp.remote.test_private_identity_setup import (
    assert_reaped,
    recipe_for,
)
from tests.moneybin.test_mcp.remote.test_private_identity_setup import (
    isolated as _isolated,
)

isolated = _isolated
pytestmark = pytest.mark.unit


@pytest.fixture
def plan(
    isolated: tuple[ProfileBootstrap, Path], monkeypatch: pytest.MonkeyPatch
) -> Any:
    from moneybin.mcp.remote.private_setup import PrivateSetup

    bootstrap, executable = isolated
    with ProfileOwnership(bootstrap.state_dir) as owner:
        ingress = recipe_for(bootstrap, owner, executable).ingress
        _write_state(
            owner, _wire(_metadata(config=ingress.expected_private_bootstrap_config()))
        )

    def companion(name: str) -> Path:
        assert name in native_session.COMPANION_NAMES
        return executable

    monkeypatch.setattr(native_session, "verified_companion", companion)
    monkeypatch.setattr(
        native_session, "POCKET_ASSETS", ("/_app/immutable/synthetic.js",)
    )
    config = bootstrap.state_dir.parent / "home/profiles/synthetic/config.yaml"
    config.write_text(
        "reporting:\n  timezone: UTC\nmcp:\n  remote:\n    grant_seconds: 300\n"
    )
    store = MemorySecrets()
    setup = PrivateSetup.inspect(
        bootstrap=bootstrap,
        owner_spec=PocketOwnerSpec(owner_id=OWNER, username="synthetic-owner"),
        client_id=CLIENT,
        store=store,
    )
    return setup, bootstrap, config, store


async def test_private_setup_resumes_and_releases_disabled_profile(plan: Any) -> None:
    setup, bootstrap, config, store = plan
    before = config.read_bytes()
    await setup.provision(new_node_id="node-a")
    assert_reaped(bootstrap.state_dir)
    assert before == config.read_bytes()
    assert not (bootstrap.state_dir / "authority").exists()
    saved = store.values.copy()
    await setup.provision()
    assert store.values == saved
    missing = bootstrap.state_dir.parent / "diagnostics/no-passkey"
    missing.touch()

    async def register(link: SecretStr) -> None:
        assert link.get_secret_value().startswith(bootstrap.identity_issuer + "/lc/")
        missing.unlink()

    await setup.enroll_first_passkey(register)
    assert before == config.read_bytes()
    assert not (bootstrap.state_dir / "authority").exists()
    proof = await setup.finish()
    assert proof.credential_count == 1
    assert OWNER not in repr(proof) and CLIENT not in repr(proof)
    assert not (bootstrap.state_dir / "pocket.sock").exists()
    assert_reaped(bootstrap.state_dir)
    assert VALUE not in config.read_text()
    assert yaml.safe_load(config.read_text())["reporting"] == {"timezone": "UTC"}
    remote = MoneyBinSettings(profile="synthetic").mcp.remote
    assert remote.enabled is False and remote.grant_seconds == 300
    assert remote.owner_subject == OWNER and remote.upstream_client_id == CLIENT
    with ProfileOwnership(bootstrap.state_dir, profile_dir=config.parent):
        state = await RemoteStateStore.open(
            bootstrap.finalize(owner_subject=OWNER),
            store,
            max_size_bytes=remote.max_auth_storage_bytes,
        )
        await state.close()


@pytest.mark.parametrize(
    "case", ["first", "registered", "cancel", "skipped", "launcher-error", "changed"]
)
async def test_private_first_passkey_handoff(
    plan: Any, case: str, capfd: pytest.CaptureFixture[str]
) -> None:
    import asyncio

    setup, bootstrap, config, store = plan
    await setup.provision(new_node_id="node-a")
    diagnostics = bootstrap.state_dir.parent / "diagnostics"
    missing = diagnostics / "no-passkey"
    if case != "registered":
        missing.touch()
    before = config.read_bytes()
    saved = store.values.copy()
    calls: list[str] = []

    async def launch(link: SecretStr) -> None:
        assert (bootstrap.state_dir / "pocket.sock").is_socket()
        assert "synthetic-one-time-token" not in repr(link)
        calls.append(link.get_secret_value())
        if case == "cancel":
            raise asyncio.CancelledError
        if case == "launcher-error":
            raise RuntimeError(link.get_secret_value())
        if case == "first":
            missing.unlink()
        if case == "changed":
            missing.unlink()
            config.write_text("reporting:\n  timezone: UTC\n")

    if case in {"cancel", "launcher-error", "skipped", "changed"}:
        with pytest.raises(
            asyncio.CancelledError if case == "cancel" else IdentitySetupError
        ) as error:
            await setup.enroll_first_passkey(launch)
        assert "synthetic-one-time-token" not in str(error.value)
    else:
        result = await setup.enroll_first_passkey(launch)
        assert result.credential_count == 1
    assert calls == (
        []
        if case == "registered"
        else [bootstrap.identity_issuer + "/lc/synthetic-one-time-token"]
    )
    assert (diagnostics / "requests.jsonl").read_text().count(
        "one-time-access-token"
    ) == len(calls)
    assert_reaped(bootstrap.state_dir)
    assert not (bootstrap.state_dir / "pocket.sock").exists()
    if case == "changed":
        assert config.read_text() == "reporting:\n  timezone: UTC\n"
    else:
        assert before == config.read_bytes()
    assert saved == store.values
    assert not (bootstrap.state_dir / "authority").exists()
    captured = capfd.readouterr()
    assert "synthetic-one-time-token" not in captured.out + captured.err


@pytest.mark.parametrize(
    "case", ["changed", "public", "override", "missing-helper", "locked-store"]
)
async def test_preflight_precedes_durable_intentions(
    plan: Any, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    setup, bootstrap, config, store = plan
    if case == "changed":
        config.write_text("mcp:\n  remote:\n    enabled: false\n")
    elif case == "override":
        monkeypatch.setenv("MONEYBIN_MCP__REMOTE__OWNER_SUBJECT", "different")
    elif case == "missing-helper":
        monkeypatch.setattr(native_session, "POCKET_ASSETS", ())
    elif case == "locked-store":
        store.read_error = SecretUnavailableError("synthetic locked store")
    else:
        with ProfileOwnership(bootstrap.state_dir) as owner:
            _write_state(owner, _wire())
    before = config.read_bytes()
    with pytest.raises(IdentitySetupError):
        await setup.provision(new_node_id="node-a")
    assert not store.values
    assert before == config.read_bytes()
    assert not (bootstrap.state_dir / "identity-data").exists()


async def test_verification_and_authority_initialization_share_ownership(
    plan: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    setup, bootstrap, _, _ = plan
    await setup.provision(new_node_id="node-a")
    generations: list[str] = []
    close = ProfileOwnership.close

    def record_close(owner: ProfileOwnership) -> None:
        generations.append(owner.generation)
        close(owner)

    monkeypatch.setattr(ProfileOwnership, "close", record_close)
    await setup.finish()
    assert not (bootstrap.state_dir / "pocket.sock").exists()
    assert len(set(generations)) == 1


async def test_no_passkey_or_stale_profile_cannot_finish(plan: Any) -> None:
    setup, bootstrap, config, store = plan
    await setup.provision(new_node_id="node-a")
    saved = store.values.copy()
    before = config.read_bytes()
    marker = bootstrap.state_dir.parent / "diagnostics/no-passkey"
    marker.touch()
    with pytest.raises(IdentitySetupError):
        await setup.finish()
    assert before == config.read_bytes()
    assert_reaped(bootstrap.state_dir)
    marker.unlink()
    config.write_text("reporting:\n  timezone: UTC\n")
    with pytest.raises(IdentitySetupError):
        await setup.finish()
    assert saved == store.values
    assert not (bootstrap.state_dir / "authority").exists()
