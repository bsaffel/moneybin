"""Encrypted delegation state remains unusable after loss or rollback."""

from __future__ import annotations

import hashlib
import json
import shutil
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest
from cryptography.fernet import Fernet
from key_value.aio.stores.disk import DiskStore
from key_value.aio.wrappers.encryption.fernet import FernetEncryptionWrapper

from moneybin.privacy.authorization import VerifiedConnection
from moneybin.privacy.taxonomy import DataClass
from moneybin.secrets import SecretNotFoundError, SecretStore
from moneybin.services.remote_access.models import GrantApproval, ProfileDeployment
from moneybin.services.remote_access.state import RemoteStateError, RemoteStateStore

pytestmark = pytest.mark.unit
_LIMIT = 64 * 1024 * 1024


async def test_initialization_under_exclusive_profile_ownership(tmp_path: Path) -> None:
    """The lock must precede storage initialization without blocking bootstrap."""
    from moneybin.services.remote_access.supervisor import ProfileOwnership

    deployment = make_deployment(tmp_path)
    with ProfileOwnership(deployment.state_dir) as ownership:
        store = await RemoteStateStore.initialize(
            deployment,
            MemorySecrets(),
            max_size_bytes=_LIMIT,
            ownership=ownership,
        )
        try:
            assert store.is_available
        finally:
            await store.close()


async def test_owned_initialization_refuses_existing_unknown_data(
    tmp_path: Path,
) -> None:
    """Ownership is not permission to overwrite interrupted or foreign state."""
    from moneybin.services.remote_access.supervisor import ProfileOwnership

    deployment = make_deployment(tmp_path)
    secrets = MemorySecrets()
    with ProfileOwnership(deployment.state_dir) as ownership:
        (deployment.state_dir / "unexpected").write_text("preserve")
        with pytest.raises(RemoteStateError):
            await RemoteStateStore.initialize(
                deployment, secrets, max_size_bytes=_LIMIT, ownership=ownership
            )
        assert not secrets.values
        assert (deployment.state_dir / "unexpected").read_text() == "preserve"


async def test_revoke_connection_covers_expired_grants_without_other_connections(
    tmp_path: Path,
) -> None:
    deployment = make_deployment(tmp_path)
    secrets = MemorySecrets()
    store = await RemoteStateStore.initialize(
        deployment, secrets, max_size_bytes=_LIMIT
    )
    first = make_approval(deployment)
    other_connection = first.connection.model_copy(
        update={"connection_id": "other-connection"}
    )
    other = first.model_copy(
        update={
            "connection": other_connection,
            "expires_at": first.expires_at + timedelta(hours=1),
        }
    )
    await store.put_grant(first)
    other_grant = await store.put_grant(other)
    with patch("moneybin.services.remote_access.state.datetime") as clock:
        clock.now.return_value = first.expires_at
        assert await store.get_grant(first.connection) is None
        assert await store.revoke_connection(first.connection) == 1
        assert await store.get_grant(other_connection) == other_grant
    assert await store.get_grant(first.connection) is None
    await store.close()


class MemorySecrets(SecretStore):
    """Synthetic secure-store boundary; never calls an OS backend."""

    def __init__(self, profile: str = "alpha") -> None:
        """Create an explicitly pinned synthetic remote namespace."""
        self._profile = profile
        self._service = f"moneybin-{profile}"
        self._username_prefix = ""
        self._allow_env_fallback = False
        self.values: dict[str, str] = {}

    def get_key(self, name: str) -> str:
        try:
            return self.values[name]
        except KeyError:
            raise SecretNotFoundError("Synthetic secret missing") from None

    def set_key(self, name: str, value: str) -> None:
        self.values[name] = value


def make_deployment(tmp_path: Path, profile: str = "alpha") -> ProfileDeployment:
    return ProfileDeployment(
        profile_id=profile,
        resource_url=f"https://mcp-{profile}.example.test/mcp",
        identity_issuer=f"https://id-{profile}.example.test",
        owner_subject="owner-subject",
        state_dir=tmp_path / profile,
    )


def make_connection(deployment: ProfileDeployment) -> VerifiedConnection:
    return VerifiedConnection(
        issuer=deployment.identity_issuer,
        subject=deployment.owner_subject,
        client_id="verified-client",
        connection_id="server-connection",
        resource=deployment.resource_url,
    )


def make_approval(deployment: ProfileDeployment) -> GrantApproval:
    return GrantApproval(
        connection=make_connection(deployment),
        operations=frozenset({"reports_get"}),
        classes=frozenset({DataClass.AGGREGATE}),
        purpose="Synthetic analysis",
        expires_at=datetime.now(UTC) + timedelta(hours=1),
        policy_version="policy-1",
    )


async def test_encrypted_roundtrip_survives_restart(tmp_path: Path) -> None:
    deployment = make_deployment(tmp_path)
    secrets = MemorySecrets()
    store = await RemoteStateStore.initialize(
        deployment, secrets, max_size_bytes=_LIMIT
    )
    grant = await store.put_grant(make_approval(deployment))
    await store.close()
    reopened = await RemoteStateStore.open(deployment, secrets, max_size_bytes=_LIMIT)
    assert await reopened.get_grant(make_connection(deployment)) == grant
    raw = DiskStore(
        directory=deployment.authority_dir, max_size=_LIMIT, auto_create=False
    )
    payload = await raw.get("authority")
    assert payload is not None
    assert "__encrypted_data__" in payload
    assert "Synthetic analysis" not in str(payload)
    upstream = FernetEncryptionWrapper(
        raw, fernet=Fernet(secrets.values["remote-mcp:storage"].encode("ascii"))
    )
    document = await upstream.get("authority")
    assert document is not None
    assert "lease" not in str(document)
    await raw.close()
    await reopened.close()


async def test_open_never_bootstraps_missing_secrets(tmp_path: Path) -> None:
    secrets = MemorySecrets()
    with pytest.raises(RemoteStateError):
        await RemoteStateStore.open(
            make_deployment(tmp_path), secrets, max_size_bytes=_LIMIT
        )
    assert secrets.values == {}


@pytest.mark.parametrize("damage", ["missing", "plaintext", "corrupt"])
async def test_missing_plaintext_or_corrupt_authority_denies(
    tmp_path: Path, damage: str
) -> None:
    deployment = make_deployment(tmp_path)
    secrets = MemorySecrets()
    store = await RemoteStateStore.initialize(
        deployment, secrets, max_size_bytes=_LIMIT
    )
    await store.put_grant(make_approval(deployment))
    raw = DiskStore(
        directory=deployment.authority_dir, max_size=_LIMIT, auto_create=False
    )
    if damage == "missing":
        await raw.delete("authority")
    elif damage == "plaintext":
        upstream = FernetEncryptionWrapper(
            raw, fernet=Fernet(secrets.values["remote-mcp:storage"].encode("ascii"))
        )
        plaintext = await upstream.get("authority")
        assert plaintext is not None
        await raw.put("authority", plaintext)
    else:
        await raw.put(
            "authority",
            {"__encrypted_data__": "bad", "__encryption_version__": 1},
        )
    with pytest.raises(RemoteStateError):
        await store.get_grant(make_connection(deployment))
    await raw.close()
    await store.close()


async def test_revocation_persists_without_financial_database(tmp_path: Path) -> None:
    deployment = make_deployment(tmp_path)
    secrets = MemorySecrets()
    store = await RemoteStateStore.initialize(
        deployment, secrets, max_size_bytes=_LIMIT
    )
    grant = await store.put_grant(make_approval(deployment))
    with patch("moneybin.database.get_database", side_effect=RuntimeError("locked")):
        assert await store.revoke(grant.id) == 1
    await store.close()
    reopened = await RemoteStateStore.open(deployment, secrets, max_size_bytes=_LIMIT)
    assert await reopened.get_grant(make_connection(deployment)) is None
    assert await reopened.revoke(grant.id) == 0
    await reopened.close()


async def test_restored_pre_revocation_document_cannot_restore_authority(
    tmp_path: Path,
) -> None:
    deployment = make_deployment(tmp_path)
    secrets = MemorySecrets()
    store = await RemoteStateStore.initialize(
        deployment, secrets, max_size_bytes=_LIMIT
    )
    grant = await store.put_grant(make_approval(deployment))
    raw = DiskStore(
        directory=deployment.authority_dir, max_size=_LIMIT, auto_create=False
    )
    snapshot = await raw.get("authority")
    assert snapshot is not None
    await store.revoke(grant.id)
    await raw.put("authority", snapshot)
    with pytest.raises(RemoteStateError):
        await store.get_grant(make_connection(deployment))
    with pytest.raises(RemoteStateError):
        await RemoteStateStore.open(deployment, secrets, max_size_bytes=_LIMIT)
    await store.rotate_epoch()
    assert await store.get_grant(make_connection(deployment)) is None
    replacement = await store.put_grant(make_approval(deployment))
    assert replacement.epoch != grant.epoch
    await raw.close()
    await store.close()


async def test_silent_disk_write_failure_invalidates_previous_document(
    tmp_path: Path,
) -> None:
    deployment = make_deployment(tmp_path)
    secrets = MemorySecrets()
    store = await RemoteStateStore.initialize(
        deployment, secrets, max_size_bytes=_LIMIT
    )
    grant = await store.put_grant(make_approval(deployment))
    # DiskStore 0.4.6 ignores a false set result: anchor/readback must catch it.
    with patch("key_value.aio.stores.disk.store._disk_cache_set", return_value=False):
        with pytest.raises(RemoteStateError):
            await store.revoke(grant.id)
    with pytest.raises(RemoteStateError):
        await store.get_grant(make_connection(deployment))
    with pytest.raises(RemoteStateError):
        await RemoteStateStore.open(deployment, secrets, max_size_bytes=_LIMIT)
    await store.rotate_epoch()
    assert await store.get_grant(make_connection(deployment)) is None
    await store.close()


async def test_disk_error_is_sanitized_and_old_grant_not_used(tmp_path: Path) -> None:
    deployment = make_deployment(tmp_path)
    secrets = MemorySecrets()
    store = await RemoteStateStore.initialize(
        deployment, secrets, max_size_bytes=_LIMIT
    )
    grant = await store.put_grant(make_approval(deployment))
    with patch.object(DiskStore, "put", AsyncMock(side_effect=OSError("PRIVATE"))):
        with pytest.raises(RemoteStateError) as caught:
            await store.revoke(grant.id)
    assert "PRIVATE" not in str(caught.value)
    assert caught.value.__cause__ is None
    with pytest.raises(RemoteStateError):
        await store.get_grant(make_connection(deployment))
    await store.close()


@pytest.mark.parametrize(
    "field", ["issuer", "subject", "resource", "client_id", "connection_id"]
)
async def test_only_exact_verified_connection_receives_grant(
    tmp_path: Path, field: str
) -> None:
    deployment = make_deployment(tmp_path)
    store = await RemoteStateStore.initialize(
        deployment, MemorySecrets(), max_size_bytes=_LIMIT
    )
    await store.put_grant(make_approval(deployment))
    connection = make_connection(deployment).model_copy(update={field: "different"})
    assert await store.get_grant(connection) is None
    await store.close()


async def test_wrong_deployment_cannot_open_authentication_state(
    tmp_path: Path,
) -> None:
    deployment = make_deployment(tmp_path)
    secrets = MemorySecrets()
    store = await RemoteStateStore.initialize(
        deployment, secrets, max_size_bytes=_LIMIT
    )
    other = deployment.model_copy(update={"owner_subject": "other-owner"})
    with pytest.raises(RemoteStateError):
        await RemoteStateStore.open(other, secrets, max_size_bytes=_LIMIT)
    await store.close()


async def test_revoke_all_covers_each_current_connection(tmp_path: Path) -> None:
    deployment = make_deployment(tmp_path)
    store = await RemoteStateStore.initialize(
        deployment, MemorySecrets(), max_size_bytes=_LIMIT
    )
    approval = make_approval(deployment)
    await store.put_grant(approval)
    other = approval.model_copy(
        update={
            "connection": approval.connection.model_copy(
                update={"connection_id": "other"}
            )
        }
    )
    await store.put_grant(other)
    assert await store.revoke(None) == 2
    assert await store.get_grant(approval.connection) is None
    assert await store.get_grant(other.connection) is None
    await store.close()


async def test_initialization_cannot_overwrite_existing_authority(
    tmp_path: Path,
) -> None:
    deployment = make_deployment(tmp_path)
    secrets = MemorySecrets()
    store = await RemoteStateStore.initialize(
        deployment, secrets, max_size_bytes=_LIMIT
    )
    grant = await store.put_grant(make_approval(deployment))
    with pytest.raises(RemoteStateError):
        await RemoteStateStore.initialize(deployment, secrets, max_size_bytes=_LIMIT)
    assert await store.get_grant(make_connection(deployment)) == grant
    await store.close()


async def test_expired_grant_is_denied_at_lookup(tmp_path: Path) -> None:
    deployment = make_deployment(tmp_path)
    store = await RemoteStateStore.initialize(
        deployment, MemorySecrets(), max_size_bytes=_LIMIT
    )
    approval = make_approval(deployment)
    await store.put_grant(approval)
    with patch("moneybin.services.remote_access.state.datetime") as clock:
        clock.now.return_value = approval.expires_at
        assert await store.get_grant(approval.connection) is None
    await store.close()


@pytest.mark.parametrize("field", ["issuer", "subject", "resource"])
async def test_approval_for_another_owner_or_resource_is_rejected(
    tmp_path: Path, field: str
) -> None:
    deployment = make_deployment(tmp_path)
    store = await RemoteStateStore.initialize(
        deployment, MemorySecrets(), max_size_bytes=_LIMIT
    )
    approval = make_approval(deployment)
    wrong = approval.model_copy(
        update={"connection": approval.connection.model_copy(update={field: "wrong"})}
    )
    with pytest.raises(RemoteStateError):
        await store.put_grant(wrong)
    await store.close()


@pytest.mark.parametrize("limit", [1, 16384])
async def test_document_limit_or_backend_eviction_never_admits_authority(
    tmp_path: Path, limit: int
) -> None:
    with pytest.raises(RemoteStateError):
        await RemoteStateStore.initialize(
            make_deployment(tmp_path), MemorySecrets(), max_size_bytes=limit
        )


async def test_failed_readback_poisoned_until_explicit_recovery(tmp_path: Path) -> None:
    deployment = make_deployment(tmp_path)
    store = await RemoteStateStore.initialize(
        deployment, MemorySecrets(), max_size_bytes=_LIMIT
    )
    # First get loads existing state; the second is the persistence readback.
    original = DiskStore.get
    reads = 0

    async def failed_readback(self: DiskStore, key: str, **kwargs: object) -> object:
        nonlocal reads
        reads += 1
        if reads == 2:
            raise OSError("PRIVATE")
        return await original(self, key)

    with patch.object(DiskStore, "get", failed_readback):
        with pytest.raises(RemoteStateError):
            await store.put_grant(make_approval(deployment))
    with pytest.raises(RemoteStateError):
        await store.get_grant(make_connection(deployment))
    await store.rotate_epoch()
    assert await store.get_grant(make_connection(deployment)) is None
    await store.close()


@pytest.mark.parametrize("name", ["remote-mcp:storage", "remote-mcp:signing"])
async def test_removed_secure_key_blocks_already_open_store(
    tmp_path: Path, name: str
) -> None:
    deployment = make_deployment(tmp_path)
    secrets = MemorySecrets()
    store = await RemoteStateStore.initialize(
        deployment, secrets, max_size_bytes=_LIMIT
    )
    await store.put_grant(make_approval(deployment))
    del secrets.values[name]
    with pytest.raises(RemoteStateError):
        await store.get_grant(make_connection(deployment))
    await store.close()


async def test_denied_secure_store_is_not_treated_as_uninitialized(
    tmp_path: Path,
) -> None:
    from moneybin.secrets import SecretUnavailableError

    secrets = MemorySecrets()
    with patch.object(secrets, "get_key", side_effect=SecretUnavailableError("denied")):
        with pytest.raises(RemoteStateError):
            await RemoteStateStore.initialize(
                make_deployment(tmp_path), secrets, max_size_bytes=_LIMIT
            )
    assert secrets.values == {}


async def test_crash_between_recovery_key_rotation_and_disk_write_denies_restart(
    tmp_path: Path,
) -> None:
    deployment = make_deployment(tmp_path)
    secrets = MemorySecrets()
    store = await RemoteStateStore.initialize(
        deployment, secrets, max_size_bytes=_LIMIT
    )
    await store.put_grant(make_approval(deployment))
    original_set = secrets.set_key

    def fail_signing_rotation(name: str, value: str) -> None:
        if name == "remote-mcp:signing":
            raise OSError("Synthetic secure-store interruption")
        original_set(name, value)

    with patch.object(secrets, "set_key", fail_signing_rotation):
        with pytest.raises(RemoteStateError):
            await store.rotate_epoch()
    with pytest.raises(RemoteStateError):
        await RemoteStateStore.open(deployment, secrets, max_size_bytes=_LIMIT)
    with pytest.raises(RemoteStateError):
        await store.get_grant(make_connection(deployment))
    await store.rotate_epoch()
    assert await store.get_grant(make_connection(deployment)) is None
    await store.close()


@pytest.mark.parametrize(
    ("seconds", "admitted"), [(0, False), (1, True), (604800, True), (604801, False)]
)
async def test_persistence_enforces_bounded_approval_lifetime(
    tmp_path: Path, seconds: int, admitted: bool
) -> None:
    deployment = make_deployment(tmp_path)
    store = await RemoteStateStore.initialize(
        deployment, MemorySecrets(), max_size_bytes=_LIMIT
    )
    now = datetime.now(UTC)
    approval = make_approval(deployment).model_copy(
        update={"expires_at": now + timedelta(seconds=seconds)}
    )
    with patch("moneybin.services.remote_access.state.datetime") as clock:
        clock.now.return_value = now
        if admitted:
            grant = await store.put_grant(approval)
            assert await store.get_grant(approval.connection) == grant
        else:
            with pytest.raises(RemoteStateError):
                await store.put_grant(approval)
            assert await store.get_grant(approval.connection) is None
    await store.close()


async def test_observed_corrupt_state_marks_store_unavailable(tmp_path: Path) -> None:
    deployment = make_deployment(tmp_path)
    store = await RemoteStateStore.initialize(
        deployment, MemorySecrets(), max_size_bytes=_LIMIT
    )
    raw = DiskStore(
        directory=deployment.authority_dir, max_size=_LIMIT, auto_create=False
    )
    await raw.delete("authority")
    with pytest.raises(RemoteStateError):
        await store.get_grant(make_connection(deployment))
    assert store.is_available is False
    await raw.close()
    await store.close()


async def test_closed_store_is_unavailable(tmp_path: Path) -> None:
    store = await RemoteStateStore.initialize(
        make_deployment(tmp_path), MemorySecrets(), max_size_bytes=_LIMIT
    )
    assert store.is_available is True
    await store.close()
    assert store.is_available is False


async def test_authority_namespace_preserves_bootstrapped_provider_state(
    tmp_path: Path,
) -> None:
    from moneybin.services.remote_access.supervisor import ProfileOwnership

    deployment = make_deployment(tmp_path)
    secrets = MemorySecrets()
    with ProfileOwnership(deployment.state_dir) as ownership:
        for name in ("tailscale", "identity-data"):
            provider = deployment.state_dir / name
            provider.mkdir(mode=0o700)
            (provider / "provider-state").write_bytes(b"synthetic-provider-state")
        store = await RemoteStateStore.initialize(
            deployment, secrets, max_size_bytes=_LIMIT, ownership=ownership
        )
        await store.put_grant(make_approval(deployment))
        await store.close()
        assert (deployment.state_dir / "authority" / "cache.db").is_file()
        assert not (deployment.state_dir / "cache.db").exists()
        for name in ("tailscale", "identity-data"):
            assert (deployment.state_dir / name / "provider-state").read_bytes() == (
                b"synthetic-provider-state"
            )
        reopened = await RemoteStateStore.open(
            deployment, secrets, max_size_bytes=_LIMIT
        )
        assert await reopened.get_grant(make_connection(deployment)) is not None
        await reopened.close()


@pytest.mark.parametrize("damage", ["occupied", "symlink", "file", "wrong-mode"])
async def test_initialization_rejects_unsafe_authority_without_rotating_keys(
    tmp_path: Path, damage: str
) -> None:
    from moneybin.services.remote_access.supervisor import ProfileOwnership

    deployment = make_deployment(tmp_path)
    secrets = MemorySecrets()
    target = tmp_path / "outside"
    target.mkdir(mode=0o700)
    marker = target / "preserve"
    marker.write_bytes(b"untouched")
    with ProfileOwnership(deployment.state_dir) as ownership:
        authority = deployment.state_dir / "authority"
        if damage == "symlink":
            authority.symlink_to(target, target_is_directory=True)
        elif damage == "file":
            authority.write_bytes(b"untouched")
        else:
            authority.mkdir(mode=0o700 if damage == "occupied" else 0o755)
            if damage == "occupied":
                (authority / "preserve").write_bytes(b"untouched")
        with pytest.raises(RemoteStateError):
            await RemoteStateStore.initialize(
                deployment, secrets, max_size_bytes=_LIMIT, ownership=ownership
            )
        assert secrets.values == {}
        assert marker.read_bytes() == b"untouched"
        if damage == "occupied":
            assert (authority / "preserve").read_bytes() == b"untouched"
        elif damage == "file":
            assert authority.read_bytes() == b"untouched"
        elif damage == "symlink":
            assert authority.is_symlink()
        else:
            assert authority.stat().st_mode & 0o777 == 0o755


@pytest.mark.parametrize("damage", ["missing", "symlink", "file", "wrong-mode"])
async def test_open_rejects_unsafe_namespace_without_creating_or_rotating_keys(
    tmp_path: Path, damage: str
) -> None:
    deployment = make_deployment(tmp_path)
    secrets = MemorySecrets()
    store = await RemoteStateStore.initialize(
        deployment, secrets, max_size_bytes=_LIMIT
    )
    await store.close()
    authority = deployment.state_dir / "authority"
    authority.rename(tmp_path / "preserved-authority")
    if damage == "symlink":
        authority.symlink_to(tmp_path / "preserved-authority", target_is_directory=True)
    elif damage == "file":
        authority.write_bytes(b"untouched")
    elif damage == "wrong-mode":
        authority.mkdir(mode=0o755)
    before = secrets.values.copy()
    with pytest.raises(RemoteStateError):
        await RemoteStateStore.open(deployment, secrets, max_size_bytes=_LIMIT)
    with pytest.raises(RemoteStateError):
        await RemoteStateStore.initialize(deployment, secrets, max_size_bytes=_LIMIT)
    assert secrets.values == before
    assert (tmp_path / "preserved-authority" / "cache.db").is_file()
    if damage == "missing":
        assert not authority.exists()
    elif damage == "file":
        assert authority.read_bytes() == b"untouched"
    elif damage == "symlink":
        assert authority.is_symlink()
    else:
        assert list(authority.iterdir()) == []
        assert authority.stat().st_mode & 0o777 == 0o755


async def test_legacy_flat_authority_is_refused_without_migration(
    tmp_path: Path,
) -> None:
    deployment = make_deployment(tmp_path)
    secrets = MemorySecrets()
    store = await RemoteStateStore.initialize(
        deployment, secrets, max_size_bytes=_LIMIT
    )
    await store.close()
    authority = deployment.state_dir / "authority"
    for child in authority.iterdir():
        shutil.move(child, deployment.state_dir / child.name)
    authority.rmdir()
    before_files = {p.name: p.read_bytes() for p in deployment.state_dir.iterdir()}
    before_keys = secrets.values.copy()
    with pytest.raises(RemoteStateError):
        await RemoteStateStore.open(deployment, secrets, max_size_bytes=_LIMIT)
    with pytest.raises(RemoteStateError):
        await RemoteStateStore.initialize(deployment, secrets, max_size_bytes=_LIMIT)
    assert secrets.values == before_keys
    assert {
        p.name: p.read_bytes() for p in deployment.state_dir.iterdir()
    } == before_files
    assert not authority.exists()


def test_authority_path_does_not_change_deployment_serialization_or_digest(
    tmp_path: Path,
) -> None:
    deployment = make_deployment(tmp_path)
    expected = {
        "profile_id": "alpha",
        "resource_url": "https://mcp-alpha.example.test/mcp",
        "identity_issuer": "https://id-alpha.example.test",
        "owner_subject": "owner-subject",
        "state_dir": str(tmp_path / "alpha"),
    }
    assert deployment.authority_dir == tmp_path / "alpha" / "authority"
    assert deployment.model_dump(mode="json") == expected
    assert (
        deployment.identity_digest
        == hashlib.sha256(
            json.dumps(expected, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
    )


async def test_unowned_helper_preserves_unknown_root_files(tmp_path: Path) -> None:
    deployment = make_deployment(tmp_path)
    deployment.state_dir.mkdir(mode=0o700)
    marker = deployment.state_dir / "cache.db"
    marker.write_bytes(b"unrecognized-flat-authority")
    secrets = MemorySecrets()
    with pytest.raises(RemoteStateError):
        await RemoteStateStore.initialize(deployment, secrets, max_size_bytes=_LIMIT)
    assert marker.read_bytes() == b"unrecognized-flat-authority"
    assert list(deployment.state_dir.iterdir()) == [marker]
    assert secrets.values == {}


async def test_open_does_not_create_cache_in_empty_namespace(tmp_path: Path) -> None:
    deployment = make_deployment(tmp_path)
    secrets = MemorySecrets()
    store = await RemoteStateStore.initialize(
        deployment, secrets, max_size_bytes=_LIMIT
    )
    await store.close()
    deployment.authority_dir.rename(tmp_path / "preserved-authority")
    deployment.authority_dir.mkdir(mode=0o700)
    before = secrets.values.copy()
    with pytest.raises(RemoteStateError):
        await RemoteStateStore.open(deployment, secrets, max_size_bytes=_LIMIT)
    assert list(deployment.authority_dir.iterdir()) == []
    assert secrets.values == before


async def test_initialization_accepts_existing_empty_private_namespace(
    tmp_path: Path,
) -> None:
    deployment = make_deployment(tmp_path)
    deployment.state_dir.mkdir(mode=0o700)
    deployment.authority_dir.mkdir(mode=0o700)
    store = await RemoteStateStore.initialize(
        deployment, MemorySecrets(), max_size_bytes=_LIMIT
    )
    assert store.is_available
    assert deployment.state_dir.stat().st_mode & 0o777 == 0o700
    assert deployment.authority_dir.stat().st_mode & 0o777 == 0o700
    await store.close()
