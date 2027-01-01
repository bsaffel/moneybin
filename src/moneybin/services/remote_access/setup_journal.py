"""Immutable local setup intentions; never enrollment proof or remote authority."""

from __future__ import annotations

import json
import os
import secrets
import stat
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from moneybin.services.remote_access.models import ProfileBootstrap
from moneybin.services.remote_access.supervisor import (
    ProfileOwnership,
    ProfileOwnershipError,
    open_state_directory,
)

_NAME = "setup-journal.json"
_DIRECTORY = "identity-data"
_MAX_BYTES = 16384
_ERROR = "Local setup journal is unavailable; explicit recovery is required."
_DIRECTORY_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC


class SetupJournalError(RuntimeError):
    """Setup intentions cannot safely be created or resumed."""


def _uuid(value: Any) -> str:
    if not isinstance(value, str):
        raise SetupJournalError(_ERROR)
    parsed = UUID(value)
    if not parsed.int or str(parsed) != value:
        raise SetupJournalError(_ERROR)
    return value


def _document(value: Any) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise SetupJournalError(_ERROR)
    return value


def _object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise SetupJournalError(_ERROR)
        result[key] = value
    return result


def _constant(value: str) -> Any:
    raise SetupJournalError(_ERROR)


def _identity(info: os.stat_result) -> tuple[int, int]:
    return info.st_dev, info.st_ino


def _private(info: os.stat_result, *, directory: bool) -> bool:
    return (
        (stat.S_ISDIR(info.st_mode) if directory else stat.S_ISREG(info.st_mode))
        and info.st_uid == os.geteuid()
        and stat.S_IMODE(info.st_mode) == (0o700 if directory else 0o600)
        and (directory or info.st_nlink == 1)
    )


@contextmanager
def _directory(
    bootstrap: ProfileBootstrap,
    ownership: ProfileOwnership,
    *,
    create: bool,
    existing_authority: bool = False,
) -> Generator[tuple[int, int]]:
    if bootstrap.state_dir != ownership.state_dir:
        raise SetupJournalError(_ERROR)
    ownership.require_setup_namespace(existing_authority=existing_authority)
    state = open_state_directory(ownership.state_dir, create=False)
    directory: int | None = None
    try:
        if create:
            try:
                os.mkdir(_DIRECTORY, mode=0o700, dir_fd=state)
            except FileExistsError:
                pass
            os.fsync(state)
        directory = os.open(_DIRECTORY, _DIRECTORY_FLAGS, dir_fd=state)
        _check_directory(state, directory, ownership, existing_authority)
        yield state, directory
        _check_directory(state, directory, ownership, existing_authority)
    finally:
        if directory is not None:
            os.close(directory)
        os.close(state)


def _check_directory(
    state: int,
    directory: int,
    ownership: ProfileOwnership,
    existing_authority: bool = False,
) -> None:
    ownership.require_setup_namespace(existing_authority=existing_authority)
    opened = os.fstat(directory)
    named = os.stat(_DIRECTORY, dir_fd=state, follow_symlinks=False)
    if not _private(opened, directory=True) or _identity(opened) != _identity(named):
        raise SetupJournalError(_ERROR)


def _sync_state_parent(state: int, ownership: ProfileOwnership) -> None:
    parent = os.open("..", _DIRECTORY_FLAGS, dir_fd=state)
    try:
        named = os.stat(ownership.state_dir.name, dir_fd=parent, follow_symlinks=False)
        if not _private(named, directory=True) or _identity(named) != _identity(
            os.fstat(state)
        ):
            raise SetupJournalError(_ERROR)
        os.fsync(parent)
    finally:
        os.close(parent)


@dataclass(frozen=True)
class SetupJournal:
    """Exact durable provider IDs, excluding credentials and activation state."""

    bootstrap: ProfileBootstrap
    owner_id: str
    client_id: str

    @classmethod
    def create(
        cls,
        *,
        bootstrap: ProfileBootstrap,
        ownership: ProfileOwnership,
        owner_id: str,
        client_id: str,
    ) -> SetupJournal:
        """Persist exact caller intentions before any provider mutation."""
        try:
            _uuid(owner_id)
            _uuid(client_id)
            document = json.dumps(
                {
                    "version": 1,
                    "bootstrap": bootstrap.model_dump(mode="json"),
                    "owner_id": owner_id,
                    "client_id": client_id,
                },
                allow_nan=False,
                separators=(",", ":"),
            ).encode("utf-8")
            if len(document) > _MAX_BYTES:
                raise SetupJournalError(_ERROR)
            with _directory(bootstrap, ownership, create=True) as (state, directory):
                # Existing provider data without this journal is never ours to adopt.
                if os.listdir(directory):
                    raise SetupJournalError(_ERROR)
                temporary = f".setup-journal-{secrets.token_hex(16)}"
                descriptor = os.open(
                    temporary,
                    os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC,
                    0o600,
                    dir_fd=directory,
                )
                temporary_identity: tuple[int, int] | None = None
                try:
                    temporary_identity = _identity(os.fstat(descriptor))
                    with os.fdopen(descriptor, "wb", closefd=False) as stream:
                        stream.write(document)
                        stream.flush()
                        if not _private(os.fstat(stream.fileno()), directory=False):
                            raise SetupJournalError(_ERROR)
                        os.fsync(stream.fileno())
                    _check_directory(state, directory, ownership)
                    named = os.stat(temporary, dir_fd=directory, follow_symlinks=False)
                    if _identity(named) != temporary_identity or not _private(
                        named, directory=False
                    ):
                        raise SetupJournalError(_ERROR)
                    # link publishes atomically without replacing even an unknown name.
                    os.link(
                        temporary,
                        _NAME,
                        src_dir_fd=directory,
                        dst_dir_fd=directory,
                        follow_symlinks=False,
                    )
                finally:
                    try:
                        if temporary_identity is not None:
                            try:
                                named = os.stat(
                                    temporary, dir_fd=directory, follow_symlinks=False
                                )
                            except FileNotFoundError:
                                pass
                            else:
                                if _identity(named) == temporary_identity:
                                    os.unlink(temporary, dir_fd=directory)
                    finally:
                        os.close(descriptor)
                os.fsync(directory)
                _sync_state_parent(state, ownership)
            return cls(bootstrap, owner_id, client_id)
        except (OSError, ValueError, TypeError, ProfileOwnershipError):
            raise SetupJournalError(_ERROR) from None

    def require_unprovisioned(self, ownership: ProfileOwnership) -> None:
        """A new encryption key must never be assigned to an existing provider."""
        with _directory(self.bootstrap, ownership, create=False) as (_, directory):
            if os.listdir(directory) != [_NAME]:
                raise SetupJournalError(_ERROR)
        if self.open(bootstrap=self.bootstrap, ownership=ownership) != self:
            raise SetupJournalError(_ERROR)

    @classmethod
    def open(
        cls,
        *,
        bootstrap: ProfileBootstrap,
        ownership: ProfileOwnership,
        existing_authority: bool = False,
    ) -> SetupJournal:
        """Recover only the journaled IDs bound to the exact immutable bootstrap."""
        try:
            with _directory(
                bootstrap,
                ownership,
                create=False,
                existing_authority=existing_authority,
            ) as (state, directory):
                descriptor = os.open(
                    _NAME,
                    os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC,
                    dir_fd=directory,
                )
                try:
                    before = os.fstat(descriptor)
                    if (
                        not _private(before, directory=False)
                        or before.st_size > _MAX_BYTES
                    ):
                        raise SetupJournalError(_ERROR)
                    contents = bytearray()
                    while len(contents) <= _MAX_BYTES:
                        chunk = os.read(descriptor, _MAX_BYTES + 1 - len(contents))
                        if not chunk:
                            break
                        contents.extend(chunk)
                    after = os.fstat(descriptor)
                    named = os.stat(_NAME, dir_fd=directory, follow_symlinks=False)
                    if (
                        len(contents) > _MAX_BYTES
                        or _identity(before) != _identity(after)
                        or before.st_size != after.st_size
                        or before.st_mtime_ns != after.st_mtime_ns
                        or before.st_ctime_ns != after.st_ctime_ns
                        or not _private(after, directory=False)
                        or _identity(named) != _identity(after)
                        or not _private(named, directory=False)
                    ):
                        raise SetupJournalError(_ERROR)
                    document = _document(
                        json.loads(
                            contents.decode("utf-8"),
                            object_pairs_hook=_object,
                            parse_constant=_constant,
                        )
                    )
                    if (
                        set(document)
                        != {"version", "bootstrap", "owner_id", "client_id"}
                        or type(document["version"]) is not int
                        or document["version"] != 1
                        or document["bootstrap"] != bootstrap.model_dump(mode="json")
                    ):
                        raise SetupJournalError(_ERROR)
                    owner_id = _uuid(document["owner_id"])
                    client_id = _uuid(document["client_id"])
                    # A failed publication fsync can leave a complete but uncertain record.
                    os.fsync(descriptor)
                    os.fsync(directory)
                    os.fsync(state)
                    _sync_state_parent(state, ownership)
                    return cls(bootstrap, owner_id, client_id)
                finally:
                    os.close(descriptor)
        except (OSError, ValueError, TypeError, RecursionError, ProfileOwnershipError):
            raise SetupJournalError(_ERROR) from None
