"""Encrypted delegation authority; the profile owner must hold its process lock."""

from __future__ import annotations

import asyncio
import os
import secrets as random_secrets
import stat
from collections.abc import Callable, Generator
from contextlib import contextmanager, suppress
from datetime import UTC, datetime
from typing import Any, Literal
from uuid import uuid4

from cryptography.fernet import Fernet
from key_value.aio._utils.managed_entry import ManagedEntry
from key_value.aio.protocols.key_value import AsyncKeyValue
from key_value.aio.stores.base import BaseStore
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from moneybin.config import MAX_REMOTE_GRANT_SECONDS
from moneybin.privacy.authorization import VerifiedConnection
from moneybin.secrets import (
    REMOTE_MCP_AUTHORITY_ANCHOR_KEY,
    REMOTE_MCP_SIGNING_KEY,
    REMOTE_MCP_STORAGE_KEY,
    SecretNotFoundError,
    SecretStore,
    SecretUnavailableError,
)
from moneybin.services.remote_access.models import GrantApproval, ProfileDeployment
from moneybin.services.remote_access.supervisor import (
    ProfileOwnership,
    open_state_directory,
)

_FILE = "authority.fernet"
_ERROR = "Remote authority is unavailable; explicit local recovery is required."


class RemoteStateError(Exception):
    """Authority storage cannot safely admit a connection."""


class RemoteGrant(BaseModel):
    """Immutable delegation revision, independent of any database unlock lease."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    id: str
    approval: GrantApproval
    revision: int = Field(ge=1)
    revoked: bool
    epoch: str


class _Anchor(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    epoch: str = Field(min_length=1)
    revision: int = Field(ge=0)
    status: Literal["pending", "ready"]


class _OAuthRecord(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    collection: str
    key: str
    value: dict[str, Any]
    created_at: AwareDatetime | None = None
    expires_at: AwareDatetime | None = None

    def managed_entry(self) -> ManagedEntry:
        """Restore the maintained store metadata and expiry behavior."""
        return ManagedEntry(
            value=self.value, created_at=self.created_at, expires_at=self.expires_at
        )


class _AuthorityDocument(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    deployment: ProfileDeployment
    epoch: str
    revision: int = Field(ge=0)
    grants: tuple[RemoteGrant, ...] = ()
    oauth_records: tuple[_OAuthRecord, ...] = ()


def _validate_file(info: os.stat_result, limit: int) -> None:
    if (
        not stat.S_ISREG(info.st_mode)
        or info.st_uid != os.geteuid()
        or stat.S_IMODE(info.st_mode) != 0o600
        or info.st_nlink != 1
        or not 0 < info.st_size <= limit
    ):
        raise RemoteStateError(_ERROR)


class RemoteStateStore:
    """One profile's authority document with a secure-store rollback anchor.

    The owner serializes writes here; its supervisor must exclude other processes.
    The size limit applies to the encrypted file. An atomic update temporarily
    requires space for both the previous and the new document.
    Unlock leases are never persisted. Provider refresh lifecycle is owned by OAuth.
    """

    def __init__(
        self,
        deployment: ProfileDeployment,
        secrets: SecretStore,
        *,
        max_size_bytes: int,
        encryption: Fernet,
    ) -> None:
        """Bind owned disk resources to one explicit deployment."""
        self.deployment = deployment
        self._secrets = secrets
        self._max_size_bytes = max_size_bytes
        self._encryption = encryption
        self._lock = asyncio.Lock()
        self._failed = False
        self._closed = False

    @property
    def is_available(self) -> bool:
        """Whether this store has observed no failure and remains open."""
        return not (self._failed or self._closed)

    @classmethod
    async def initialize(
        cls,
        deployment: ProfileDeployment,
        secrets: SecretStore,
        *,
        max_size_bytes: int,
        ownership: ProfileOwnership | None = None,
    ) -> RemoteStateStore:
        """Initialize only explicitly provisioned, previously unused storage."""
        try:
            for name in (
                REMOTE_MCP_AUTHORITY_ANCHOR_KEY,
                REMOTE_MCP_STORAGE_KEY,
                REMOTE_MCP_SIGNING_KEY,
            ):
                try:
                    deployment.get_secret(secrets, name)
                except SecretUnavailableError:
                    raise
                except SecretNotFoundError:
                    continue
                raise RemoteStateError(_ERROR)
            if ownership is not None:
                if ownership.state_dir != deployment.state_dir:
                    raise RemoteStateError(_ERROR)
                ownership.assert_authority_bootstrap()
            with cls._directory(
                deployment, initialize=True, owned=ownership is not None
            ):
                pass
            key = Fernet.generate_key().decode("ascii")
            secrets.set_key(REMOTE_MCP_STORAGE_KEY, key)
            secrets.set_key(REMOTE_MCP_SIGNING_KEY, random_secrets.token_urlsafe(32))
            store = cls._build(deployment, secrets, max_size_bytes, key)
            try:
                await store._commit(
                    _AuthorityDocument(
                        deployment=deployment, epoch=uuid4().hex, revision=0
                    ),
                    initialize=True,
                )
            except Exception:
                await store.close()
                raise
            return store
        except Exception:  # secure store and disk backends vary
            raise RemoteStateError(_ERROR) from None

    @classmethod
    async def open(
        cls,
        deployment: ProfileDeployment,
        secrets: SecretStore,
        *,
        max_size_bytes: int,
    ) -> RemoteStateStore:
        """Read existing authority without creating keys or restoring a lease."""
        try:
            key = deployment.get_secret(secrets, REMOTE_MCP_STORAGE_KEY)
            deployment.get_secret(secrets, REMOTE_MCP_SIGNING_KEY)
            deployment.get_secret(secrets, REMOTE_MCP_AUTHORITY_ANCHOR_KEY)
            store = cls._build(deployment, secrets, max_size_bytes, key)
            try:
                await store._load()
            except Exception:
                await store.close()
                raise
            return store
        except Exception:  # secure store and disk backends vary
            raise RemoteStateError(_ERROR) from None

    @staticmethod
    @contextmanager
    def _directory(
        deployment: ProfileDeployment, *, initialize: bool, owned: bool = False
    ) -> Generator[int]:
        root = open_state_directory(deployment.state_dir, create=initialize)
        try:
            if initialize and not owned and set(os.listdir(root)) - {"authority"}:
                raise RemoteStateError(_ERROR)
            if initialize:
                try:
                    os.mkdir("authority", mode=0o700, dir_fd=root)
                    os.fsync(root)
                except FileExistsError:
                    pass
            descriptor = os.open(
                "authority",
                os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC,
                dir_fd=root,
            )
            try:
                info = os.fstat(descriptor)
                named = os.stat("authority", dir_fd=root, follow_symlinks=False)
                if (
                    info.st_uid != os.geteuid()
                    or stat.S_IMODE(info.st_mode) != 0o700
                    or (info.st_dev, info.st_ino) != (named.st_dev, named.st_ino)
                    or os.listdir(descriptor) != ([] if initialize else [_FILE])
                ):
                    # Never open, migrate or remove a legacy cache or an unknown file.
                    raise RemoteStateError(_ERROR)
                yield descriptor
            finally:
                os.close(descriptor)
        finally:
            os.close(root)

    @classmethod
    def _build(
        cls,
        deployment: ProfileDeployment,
        secrets: SecretStore,
        limit: int,
        key: str,
    ) -> RemoteStateStore:
        # Preserve the prior refusal of unusably small authority budgets.
        if isinstance(limit, bool) or limit <= 16384:
            raise RemoteStateError(_ERROR)
        return cls(
            deployment,
            secrets,
            max_size_bytes=limit,
            encryption=Fernet(key.encode("ascii")),
        )

    def _read(self) -> bytes:
        with self._directory(self.deployment, initialize=False) as directory:
            named = os.stat(_FILE, dir_fd=directory, follow_symlinks=False)
            _validate_file(named, self._max_size_bytes)
            fd = os.open(
                _FILE,
                os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC,
                dir_fd=directory,
            )
            with os.fdopen(fd, "rb") as stream:
                opened = os.fstat(fd)
                _validate_file(opened, self._max_size_bytes)
                if not os.path.samestat(opened, named):
                    raise RemoteStateError(_ERROR)
                data = stream.read(opened.st_size + 1)
                if len(data) != opened.st_size:
                    raise RemoteStateError(_ERROR)
        return self._encryption.decrypt(data)

    def _replace(self, ciphertext: bytes, *, initialize: bool) -> None:
        with self._directory(
            self.deployment, initialize=initialize, owned=True
        ) as directory:
            if not initialize:
                _validate_file(
                    os.stat(_FILE, dir_fd=directory, follow_symlinks=False),
                    self._max_size_bytes,
                )
            temporary = ".authority-" + random_secrets.token_hex(16)
            fd = os.open(
                temporary,
                os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC,
                0o600,
                dir_fd=directory,
            )
            try:
                with os.fdopen(fd, "wb") as stream:
                    os.fchmod(stream.fileno(), 0o600)
                    stream.write(ciphertext)
                    stream.flush()
                    os.fsync(stream.fileno())
                os.replace(temporary, _FILE, src_dir_fd=directory, dst_dir_fd=directory)
                os.fsync(directory)
            finally:
                with suppress(FileNotFoundError):
                    os.unlink(temporary, dir_fd=directory)

    def _anchor(self) -> _Anchor:
        return _Anchor.model_validate_json(
            self.deployment.get_secret(self._secrets, REMOTE_MCP_AUTHORITY_ANCHOR_KEY)
        )

    async def _load(self) -> _AuthorityDocument:
        try:
            if self._failed or self._closed:
                raise RemoteStateError(_ERROR)
            anchor = self._anchor()
            if anchor.status != "ready":
                raise RemoteStateError(_ERROR)
            key = self.deployment.get_secret(self._secrets, REMOTE_MCP_STORAGE_KEY)
            self.deployment.get_secret(self._secrets, REMOTE_MCP_SIGNING_KEY)
            self._encryption = Fernet(key.encode("ascii"))
            document = _AuthorityDocument.model_validate_json(self._read())
            if (
                document.deployment != self.deployment
                or document.epoch != anchor.epoch
                or document.revision != anchor.revision
                or self._anchor() != anchor
                or any(
                    grant.epoch != document.epoch
                    or grant.revision > document.revision
                    or not self._matches_deployment(grant.approval.connection)
                    for grant in document.grants
                )
            ):
                raise RemoteStateError(_ERROR)
            return document
        except Exception:  # persistence/validation must fail closed
            self._failed = True
            raise RemoteStateError(_ERROR) from None

    def _matches_deployment(self, connection: VerifiedConnection) -> bool:
        return (
            connection.issuer == self.deployment.identity_issuer
            and connection.subject == self.deployment.owner_subject
            and connection.resource == self.deployment.resource_url
        )

    async def _commit(
        self, document: _AuthorityDocument, *, initialize: bool = False
    ) -> None:
        try:
            if self._closed:
                raise RemoteStateError(_ERROR)
            document = document.model_copy(
                update={
                    "oauth_records": tuple(
                        record
                        for record in document.oauth_records
                        if not record.managed_entry().is_expired
                    )
                }
            )
            payload = document.model_dump_json().encode("utf-8")
            if len(payload) > self._max_size_bytes:
                raise RemoteStateError(_ERROR)
            ciphertext = self._encryption.encrypt(payload)
            if len(ciphertext) > self._max_size_bytes:
                raise RemoteStateError(_ERROR)
            pending = _Anchor(
                epoch=document.epoch, revision=document.revision, status="pending"
            )
            # Write-ahead anchor is outside disk backups; never roll it back.
            self._secrets.set_key(
                REMOTE_MCP_AUTHORITY_ANCHOR_KEY, pending.model_dump_json()
            )
            if self._anchor() != pending:
                raise RemoteStateError(_ERROR)
            self._replace(ciphertext, initialize=initialize)
            if self._read() != payload or self._anchor() != pending:
                raise RemoteStateError(_ERROR)
            ready = pending.model_copy(update={"status": "ready"})
            self._secrets.set_key(
                REMOTE_MCP_AUTHORITY_ANCHOR_KEY, ready.model_dump_json()
            )
            if self._anchor() != ready:
                raise RemoteStateError(_ERROR)
        except Exception:  # backend writes can fail after partial save
            self._failed = True
            raise RemoteStateError(_ERROR) from None

    async def get_grant(self, connection: VerifiedConnection) -> RemoteGrant | None:
        """Read current delegation for this exact verified recipient."""
        async with self._lock:
            document = await self._load()
            return next(
                (
                    grant
                    for grant in reversed(document.grants)
                    if grant.approval.connection == connection
                    and not grant.revoked
                    and not grant.approval.is_expired_at(datetime.now(UTC))
                ),
                None,
            )

    async def get_grant_record(
        self, connection: VerifiedConnection
    ) -> RemoteGrant | None:
        """Inspect the latest record including inactive terms; never auth admission."""
        async with self._lock:
            document = await self._load()
            return next(
                (
                    grant
                    for grant in reversed(document.grants)
                    if grant.approval.connection == connection
                ),
                None,
            )

    async def _connection_entries(
        self, *, limit: int, after: str | None
    ) -> tuple[tuple[str, ManagedEntry], ...]:
        """Read a bounded internal slice of verified OAuth bindings only."""
        if not 1 <= limit <= 6:
            raise RemoteStateError(_ERROR)
        async with self._lock:
            document = await self._load()
            records = sorted(
                (
                    record
                    for record in document.oauth_records
                    if record.collection == "moneybin-remote-connections"
                    and not record.managed_entry().is_expired
                ),
                key=lambda record: record.key,
            )
            if after is not None and not any(record.key == after for record in records):
                raise RemoteStateError(_ERROR)
            return tuple(
                (record.key, record.managed_entry())
                for record in records
                if after is None or record.key > after
            )[:limit]

    async def put_grant(self, approval: GrantApproval) -> RemoteGrant:
        """Persist one current approval only after durable encrypted readback."""
        async with self._lock:
            document = await self._load()
            if not self._matches_deployment(approval.connection):
                raise RemoteStateError(_ERROR)
            if approval.expires_at is None:
                if approval.remembered is not True or any(
                    old.approval.connection == approval.connection
                    for old in document.grants
                ):
                    raise RemoteStateError(_ERROR)
            else:
                remaining = (approval.expires_at - datetime.now(UTC)).total_seconds()
                if not 0 < remaining <= MAX_REMOTE_GRANT_SECONDS:
                    raise RemoteStateError(_ERROR)
            revision = document.revision + 1
            grant = RemoteGrant(
                id=uuid4().hex,
                approval=approval,
                revision=revision,
                revoked=False,
                epoch=document.epoch,
            )
            grants = tuple(
                old
                for old in document.grants
                if old.approval.connection != approval.connection
            ) + (grant,)
            await self._commit(
                document.model_copy(update={"revision": revision, "grants": grants})
            )
            return grant

    async def revoke(self, grant_id: str | None) -> int:
        """Revoke one or every live grant without accessing financial data."""
        return await self._revoke_matching(
            lambda grant: grant_id is None or grant.id == grant_id
        )

    async def revoke_connection(self, connection: VerifiedConnection) -> int:
        """Revoke this recipient's stored grants, including expired delegations."""
        if not self._matches_deployment(connection):
            raise RemoteStateError(_ERROR)
        return await self._revoke_matching(
            lambda grant: grant.approval.connection == connection
        )

    async def _revoke_matching(self, matches: Callable[[RemoteGrant], bool]) -> int:
        async with self._lock:
            document = await self._load()
            affected = tuple(
                grant
                for grant in document.grants
                if not grant.revoked and matches(grant)
            )
            if not affected:
                return 0
            revision = document.revision + 1
            ids = {grant.id for grant in affected}
            grants = tuple(
                grant.model_copy(update={"revoked": True, "revision": revision})
                if grant.id in ids
                else grant
                for grant in document.grants
            )
            await self._commit(
                document.model_copy(update={"revision": revision, "grants": grants})
            )
            return len(affected)

    def oauth_storage(self) -> AsyncKeyValue:
        """Expose FastMCP records through the same encrypted authority boundary."""
        return _OAuthStorage(self)

    async def get_oauth_entry(self, collection: str, key: str) -> ManagedEntry | None:
        """Read maintained metadata for the OAuth storage adapter."""
        async with self._lock:
            document = await self._load()
            return next(
                (
                    record.managed_entry()
                    for record in document.oauth_records
                    if (record.collection, record.key) == (collection, key)
                ),
                None,
            )

    async def put_oauth_entry(
        self, collection: str, key: str, entry: ManagedEntry
    ) -> None:
        """Persist one managed record for the OAuth storage adapter."""
        async with self._lock:
            document = await self._load()
            record = _OAuthRecord(
                collection=collection,
                key=key,
                value=entry.value_as_dict,
                created_at=entry.created_at,
                expires_at=entry.expires_at,
            )
            records = tuple(
                old
                for old in document.oauth_records
                if (old.collection, old.key) != (collection, key)
            ) + (record,)
            await self._commit(
                document.model_copy(
                    update={"revision": document.revision + 1, "oauth_records": records}
                )
            )

    async def delete_oauth_entry(self, collection: str, key: str) -> bool:
        """Delete one managed record for the OAuth storage adapter."""
        async with self._lock:
            document = await self._load()
            records = tuple(
                record
                for record in document.oauth_records
                if (record.collection, record.key) != (collection, key)
            )
            if len(records) == len(document.oauth_records):
                return False
            await self._commit(
                document.model_copy(
                    update={"revision": document.revision + 1, "oauth_records": records}
                )
            )
            return True

    async def clear_collections(self, collections: tuple[str, ...]) -> int:
        """Owner-held startup invalidation of explicitly named OAuth collections."""
        async with self._lock:
            document = await self._load()
            records = tuple(
                record
                for record in document.oauth_records
                if record.collection not in collections
            )
            removed = len(document.oauth_records) - len(records)
            if removed:
                await self._commit(
                    document.model_copy(
                        update={
                            "revision": document.revision + 1,
                            "oauth_records": records,
                        }
                    )
                )
            return removed

    async def rotate_epoch(self) -> None:
        """Explicit local recovery invalidates grants and rotates purpose keys."""
        async with self._lock:
            try:
                key = Fernet.generate_key().decode("ascii")
                self._secrets.set_key(REMOTE_MCP_STORAGE_KEY, key)
                self._secrets.set_key(
                    REMOTE_MCP_SIGNING_KEY, random_secrets.token_urlsafe(32)
                )
                self._encryption = Fernet(key.encode("ascii"))
                await self._commit(
                    _AuthorityDocument(
                        deployment=self.deployment, epoch=uuid4().hex, revision=0
                    )
                )
                self._failed = False
            except Exception:  # recovery may stop between secure writes
                self._failed = True
                raise RemoteStateError(_ERROR) from None

    async def close(self) -> None:
        """Close owned disk resources without preserving process authority."""
        async with self._lock:
            self._closed = True


class _OAuthStorage(BaseStore):
    """Use maintained bulk and TTL behavior over anchored profile authority."""

    def __init__(self, state: RemoteStateStore) -> None:
        """Borrow authority without taking ownership of its lifecycle."""
        self._state = state
        super().__init__(stable_api=True)

    async def _get_managed_entry(
        self, *, collection: str, key: str
    ) -> ManagedEntry | None:
        return await self._state.get_oauth_entry(collection, key)

    async def _put_managed_entry(
        self, *, collection: str, key: str, managed_entry: ManagedEntry
    ) -> None:
        await self._state.put_oauth_entry(collection, key, managed_entry)

    async def _delete_managed_entry(self, *, collection: str, key: str) -> bool:
        return await self._state.delete_oauth_entry(collection, key)
