"""FastMCP records share encrypted, rollback-checked profile authority storage."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import pytest
import time_machine
from cryptography.fernet import Fernet
from key_value.aio.protocols.key_value import AsyncKeyValue
from key_value.aio.stores.disk import DiskStore
from key_value.aio.wrappers.encryption.fernet import FernetEncryptionWrapper

from moneybin.services.remote_access.state import RemoteStateError, RemoteStateStore
from tests.moneybin.test_mcp.remote.test_state import (
    MemorySecrets,
    make_approval,
    make_connection,
    make_deployment,
)

pytestmark = pytest.mark.unit
_LIMIT = 64 * 1024 * 1024


async def test_oauth_records_survive_restart_inside_encrypted_authority(
    tmp_path: Path,
) -> None:
    deployment = make_deployment(tmp_path)
    secrets = MemorySecrets()
    state = await RemoteStateStore.initialize(
        deployment, secrets, max_size_bytes=_LIMIT
    )
    storage: AsyncKeyValue = state.oauth_storage()
    await storage.put(
        "synthetic-refresh", {"token": "synthetic-token"}, collection="refresh"
    )
    await state.close()
    reopened = await RemoteStateStore.open(deployment, secrets, max_size_bytes=_LIMIT)
    assert await reopened.oauth_storage().get(
        "synthetic-refresh", collection="refresh"
    ) == {"token": "synthetic-token"}
    raw = DiskStore(
        directory=deployment.authority_dir, max_size=_LIMIT, auto_create=False
    )
    payload = await raw.get("authority")
    assert payload is not None
    assert "synthetic-refresh" not in str(payload)
    assert "synthetic-token" not in str(payload)
    assert await raw.get("synthetic-refresh", collection="refresh") is None
    await raw.close()
    await reopened.close()


async def test_oauth_updates_and_grants_preserve_each_other(tmp_path: Path) -> None:
    deployment = make_deployment(tmp_path)
    state = await RemoteStateStore.initialize(
        deployment, MemorySecrets(), max_size_bytes=_LIMIT
    )
    storage = state.oauth_storage()
    await storage.put("client", {"name": "before"}, collection="clients")
    grant = await state.put_grant(make_approval(deployment))
    assert await storage.get("client", collection="clients") == {"name": "before"}
    await storage.put("client", {"name": "after"}, collection="clients")
    assert await state.get_grant(make_connection(deployment)) == grant
    assert await state.revoke(grant.id) == 1
    assert await storage.get("client", collection="clients") == {"name": "after"}
    assert await storage.delete("client", collection="clients") is True
    assert await state.get_grant(make_connection(deployment)) is None
    await state.close()


async def test_collection_and_key_namespaces_remain_distinct(tmp_path: Path) -> None:
    state = await RemoteStateStore.initialize(
        make_deployment(tmp_path), MemorySecrets(), max_size_bytes=_LIMIT
    )
    storage = state.oauth_storage()
    for collection, key, value in (
        ("a:b", "c", {"which": 1}),
        ("a", "b:c", {"which": 2}),
        ("clients", "same", {"which": 3}),
        ("refresh", "same", {"which": 4}),
    ):
        await storage.put(key, value, collection=collection)
    assert await storage.get("c", collection="a:b") == {"which": 1}
    assert await storage.get("b:c", collection="a") == {"which": 2}
    assert await storage.delete("same", collection="clients") is True
    assert await storage.get("same", collection="refresh") == {"which": 4}
    assert await storage.delete("same", collection="clients") is False
    await state.close()


async def test_bulk_and_ttl_survive_restart_and_expire(tmp_path: Path) -> None:
    deployment = make_deployment(tmp_path)
    secrets = MemorySecrets()
    now = datetime.now(UTC)
    with time_machine.travel(now, tick=False):
        state = await RemoteStateStore.initialize(
            deployment, secrets, max_size_bytes=_LIMIT
        )
        storage = state.oauth_storage()
        await storage.put_many(
            ["one", "two"], [{"n": 1}, {"n": 2}], collection="transactions", ttl=60
        )
        await storage.put("lasting", {"n": 3}, collection="transactions")
        await state.close()
    with time_machine.travel(now + timedelta(seconds=15), tick=False):
        state = await RemoteStateStore.open(deployment, secrets, max_size_bytes=_LIMIT)
        storage = state.oauth_storage()
        assert await storage.get_many(
            ["one", "missing", "two"], collection="transactions"
        ) == [{"n": 1}, None, {"n": 2}]
        assert await storage.ttl_many(
            ["one", "missing"], collection="transactions"
        ) == [({"n": 1}, 45.0), (None, None)]
        assert await storage.ttl("lasting", collection="transactions") == (
            {"n": 3},
            None,
        )
    with time_machine.travel(now + timedelta(seconds=60), tick=False):
        assert await storage.get("one", collection="transactions") is None
        assert await storage.ttl("two", collection="transactions") == (None, None)
        assert (
            await storage.delete_many(["lasting", "missing"], collection="transactions")
            == 1
        )
        await state.close()


async def test_grant_write_purges_expired_oauth_records(tmp_path: Path) -> None:
    deployment = make_deployment(tmp_path)
    secrets = MemorySecrets()
    now = datetime.now(UTC)
    with time_machine.travel(now, tick=False):
        state = await RemoteStateStore.initialize(
            deployment, secrets, max_size_bytes=_LIMIT
        )
        await state.oauth_storage().put("expired-marker", {"v": 1}, ttl=1)
    with time_machine.travel(now + timedelta(seconds=1), tick=False):
        await state.put_grant(make_approval(deployment))
        raw = DiskStore(
            directory=deployment.authority_dir, max_size=_LIMIT, auto_create=False
        )
        decrypted = FernetEncryptionWrapper(
            raw, fernet=Fernet(secrets.values["remote-mcp:storage"].encode("ascii"))
        )
        document = await decrypted.get("authority")
        assert document is not None
        assert "expired-marker" not in str(document)
        await raw.close()
        await state.close()


@pytest.mark.parametrize("operation", ["put", "delete", "clear"])
async def test_failed_oauth_mutation_poisons_store_and_restart(
    tmp_path: Path, operation: str
) -> None:
    deployment = make_deployment(tmp_path)
    secrets = MemorySecrets()
    state = await RemoteStateStore.initialize(
        deployment, secrets, max_size_bytes=_LIMIT
    )
    storage = state.oauth_storage()
    await storage.put("existing", {"value": "before"}, collection="transactions")
    with patch("key_value.aio.stores.disk.store._disk_cache_set", return_value=False):
        with pytest.raises(RemoteStateError):
            if operation == "put":
                await storage.put(
                    "existing", {"value": "after"}, collection="transactions"
                )
            elif operation == "delete":
                await storage.delete("existing", collection="transactions")
            else:
                await state.clear_collections(("transactions",))
    assert state.is_available is False
    with pytest.raises(RemoteStateError):
        await storage.get("existing", collection="transactions")
    with pytest.raises(RemoteStateError):
        await RemoteStateStore.open(deployment, secrets, max_size_bytes=_LIMIT)
    await state.close()


async def test_readback_failure_denies_oauth_authority(tmp_path: Path) -> None:
    deployment = make_deployment(tmp_path)
    state = await RemoteStateStore.initialize(
        deployment, MemorySecrets(), max_size_bytes=_LIMIT
    )
    original_get = DiskStore.get
    reads = 0

    async def fail_readback(self: DiskStore, key: str, **kwargs: object) -> object:
        nonlocal reads
        reads += 1
        if reads == 2:
            raise OSError("PRIVATE")
        return await original_get(self, key)

    with patch.object(DiskStore, "get", fail_readback):
        with pytest.raises(RemoteStateError) as caught:
            await state.oauth_storage().put("client", {"v": 1}, collection="clients")
    assert "PRIVATE" not in str(caught.value)
    assert state.is_available is False
    await state.close()


async def test_restoring_older_oauth_document_cannot_restore_a_deleted_token(
    tmp_path: Path,
) -> None:
    deployment = make_deployment(tmp_path)
    secrets = MemorySecrets()
    state = await RemoteStateStore.initialize(
        deployment, secrets, max_size_bytes=_LIMIT
    )
    storage = state.oauth_storage()
    await storage.put("token", {"active": True}, collection="refresh")
    raw = DiskStore(
        directory=deployment.authority_dir, max_size=_LIMIT, auto_create=False
    )
    snapshot = await raw.get("authority")
    assert snapshot is not None
    await storage.delete("token", collection="refresh")
    await raw.put("authority", snapshot)
    with pytest.raises(RemoteStateError):
        await storage.get("token", collection="refresh")
    assert state.is_available is False
    await raw.close()
    await state.close()


@pytest.mark.parametrize("damage", ["missing", "corrupt"])
async def test_oauth_read_does_not_treat_damaged_authority_as_empty(
    tmp_path: Path, damage: str
) -> None:
    deployment = make_deployment(tmp_path)
    state = await RemoteStateStore.initialize(
        deployment, MemorySecrets(), max_size_bytes=_LIMIT
    )
    raw = DiskStore(
        directory=deployment.authority_dir, max_size=_LIMIT, auto_create=False
    )
    if damage == "missing":
        await raw.delete("authority")
    else:
        await raw.put(
            "authority", {"__encrypted_data__": "bad", "__encryption_version__": 1}
        )
    with pytest.raises(RemoteStateError):
        await state.oauth_storage().get("unknown")
    assert state.is_available is False
    await raw.close()
    await state.close()


async def test_clear_only_requested_volatile_collections(tmp_path: Path) -> None:
    deployment = make_deployment(tmp_path)
    secrets = MemorySecrets()
    state = await RemoteStateStore.initialize(
        deployment, secrets, max_size_bytes=_LIMIT
    )
    grant = await state.put_grant(make_approval(deployment))
    storage = state.oauth_storage()
    for collection in ("transactions", "codes", "refresh", "clients", "codes:other"):
        await storage.put("same", {"collection": collection}, collection=collection)
    assert await state.clear_collections(("transactions", "codes")) == 2
    assert await storage.get("same", collection="transactions") is None
    assert await storage.get("same", collection="codes") is None
    for collection in ("refresh", "clients", "codes:other"):
        assert await storage.get("same", collection=collection) == {
            "collection": collection
        }
    assert await state.get_grant(make_connection(deployment)) == grant
    await state.close()
    reopened = await RemoteStateStore.open(deployment, secrets, max_size_bytes=_LIMIT)
    assert await reopened.oauth_storage().get("same", collection="codes") is None
    assert await reopened.oauth_storage().get("same", collection="refresh") == {
        "collection": "refresh"
    }
    assert await reopened.clear_collections(("codes",)) == 0
    await reopened.close()


async def test_oversized_oauth_update_never_falls_back_to_memory(
    tmp_path: Path,
) -> None:
    state = await RemoteStateStore.initialize(
        make_deployment(tmp_path), MemorySecrets(), max_size_bytes=65536
    )
    storage = state.oauth_storage()
    await storage.put("small", {"value": 1})
    with pytest.raises(RemoteStateError):
        await storage.put("large", {"value": "x" * 65536})
    assert state.is_available is False
    with pytest.raises(RemoteStateError):
        await storage.get("small")
    await state.close()


async def test_oauth_read_checks_secure_keys_each_time(tmp_path: Path) -> None:
    deployment = make_deployment(tmp_path)
    secrets = MemorySecrets()
    state = await RemoteStateStore.initialize(
        deployment, secrets, max_size_bytes=_LIMIT
    )
    storage = state.oauth_storage()
    await storage.put("client", {"value": 1})
    del secrets.values["remote-mcp:storage"]
    with pytest.raises(RemoteStateError):
        await storage.get("client")
    assert state.is_available is False
    await state.close()


async def test_epoch_rotation_removes_oauth_and_grants(tmp_path: Path) -> None:
    deployment = make_deployment(tmp_path)
    state = await RemoteStateStore.initialize(
        deployment, MemorySecrets(), max_size_bytes=_LIMIT
    )
    await state.put_grant(make_approval(deployment))
    storage = state.oauth_storage()
    await storage.put("refresh", {"token": "synthetic"})
    await state.rotate_epoch()
    assert await storage.get("refresh") is None
    assert await state.get_grant(make_connection(deployment)) is None
    await state.close()


async def test_oauth_records_are_isolated_between_profile_deployments(
    tmp_path: Path,
) -> None:
    alpha = make_deployment(tmp_path)
    beta = make_deployment(tmp_path, "beta")
    alpha_secrets = MemorySecrets()
    beta_secrets = MemorySecrets("beta")
    first = await RemoteStateStore.initialize(
        alpha, alpha_secrets, max_size_bytes=_LIMIT
    )
    second = await RemoteStateStore.initialize(
        beta, beta_secrets, max_size_bytes=_LIMIT
    )
    await first.oauth_storage().put("same", {"owner": "alpha"}, collection="clients")
    await second.oauth_storage().put("same", {"owner": "beta"}, collection="clients")
    assert await first.oauth_storage().get("same", collection="clients") == {
        "owner": "alpha"
    }
    assert await second.oauth_storage().get("same", collection="clients") == {
        "owner": "beta"
    }
    # Copying valid encrypted state and its keys still cannot rebind a profile.
    alpha_raw = DiskStore(
        directory=alpha.authority_dir, max_size=_LIMIT, auto_create=False
    )
    beta_raw = DiskStore(
        directory=beta.authority_dir, max_size=_LIMIT, auto_create=False
    )
    snapshot = await alpha_raw.get("authority")
    assert snapshot is not None
    await beta_raw.put("authority", snapshot)
    beta_secrets.values = dict(alpha_secrets.values)
    with pytest.raises(RemoteStateError):
        await second.oauth_storage().get("same", collection="clients")
    assert second.is_available is False
    assert await first.oauth_storage().get("same", collection="clients") == {
        "owner": "alpha"
    }
    await alpha_raw.close()
    await beta_raw.close()
    await first.close()
    await second.close()
