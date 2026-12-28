"""Serialized, atomic writes to one owned profile's YAML configuration."""

import asyncio
import os
import stat
import threading
import uuid
from collections.abc import AsyncGenerator, Generator
from contextlib import ExitStack, asynccontextmanager, contextmanager
from contextvars import ContextVar
from pathlib import Path
from typing import cast

import yaml
from filelock import FileLock, Timeout

_CONFIG_LOCK_TIMEOUT = 5.0
_held_profiles: ContextVar[tuple["ProfileConfigTransaction", ...]] = ContextVar(
    "profile_config_transactions", default=()
)


def _current_owner() -> object:
    try:
        return asyncio.current_task() or threading.current_thread()
    except RuntimeError:
        return threading.current_thread()


def _validate_metadata(
    metadata: os.stat_result, *, directory: bool = False, private: bool = False
) -> None:
    expected = stat.S_ISDIR if directory else stat.S_ISREG
    if (
        not expected(metadata.st_mode)
        or metadata.st_uid != os.getuid()
        or metadata.st_mode & (0o077 if private else 0o022)
        or (not directory and metadata.st_nlink != 1)
    ):
        raise ValueError("Unsafe profile configuration path")


def canonical_profile_directory(profile_dir: Path) -> Path:
    """Resolve parent aliases while refusing unsafe or redirected profile leaves."""
    canonical = profile_dir.parent.resolve(strict=True) / profile_dir.name
    _validate_metadata(canonical.lstat(), directory=True)
    return canonical


def _validate_named(path: Path, *, private: bool = False) -> os.stat_result | None:
    try:
        metadata = path.lstat()
    except FileNotFoundError:
        return None
    _validate_metadata(metadata, private=private)
    return metadata


def _document_mapping(document: object) -> dict[str, object]:
    if not isinstance(document, dict) or not all(
        isinstance(key, str) for key in document
    ):
        raise ValueError("Profile configuration must be a YAML mapping")
    return cast(dict[str, object], document)


def _validate_parent(profile_dir: Path, directory_fd: int) -> None:
    named = profile_dir.lstat()
    opened = os.fstat(directory_fd)
    _validate_metadata(named, directory=True)
    if (named.st_dev, named.st_ino) != (opened.st_dev, opened.st_ino):
        raise ValueError("Profile configuration directory changed")


def _read_profile_mapping(profile_dir: Path, directory_fd: int) -> dict[str, object]:
    _validate_parent(profile_dir, directory_fd)
    path = profile_dir / "config.yaml"
    if _validate_named(path) is None:
        return {}
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, encoding="utf-8") as stream:
        opened = os.fstat(stream.fileno())
        _validate_metadata(opened)
        named = path.lstat()
        if (named.st_dev, named.st_ino) != (opened.st_dev, opened.st_ino):
            raise ValueError("Profile configuration file changed")
        try:
            document = yaml.safe_load(stream)
        except yaml.YAMLError as exc:
            raise ValueError("Profile configuration is not valid YAML") from exc
    return {} if document is None else _document_mapping(document)


class ProfileConfigTransaction:
    """A configuration transaction valid only while its native lock is held."""

    def __init__(self, profile_dir: Path, directory_fd: int) -> None:
        """Bind the transaction to its held directory descriptor."""
        self._profile_dir = profile_dir
        self._directory_fd = directory_fd
        self._active = True
        self._owner = _current_owner()

    def _check_parent(self) -> None:
        if not self._active:
            raise ValueError("Profile configuration transaction is closed")
        _validate_parent(self._profile_dir, self._directory_fd)

    def owned_by_current_context(self, profile_dir: Path) -> bool:
        """Identify active reentry without rejecting inherited child contexts."""
        return (
            self._active
            and self._profile_dir == profile_dir
            and self._owner is _current_owner()
        )

    def close(self) -> None:
        """Invalidate the held capability and release its directory descriptor."""
        if self._active:
            self._active = False
            os.close(self._directory_fd)

    def require_profile(self, profile_dir: Path) -> None:
        """Require the held capability to belong to this exact canonical profile."""
        self._check_parent()
        if canonical_profile_directory(profile_dir) != self._profile_dir:
            raise ValueError(
                "Profile configuration transaction belongs to another profile"
            )

    def read(self) -> dict[str, object]:
        """Read a current safe YAML mapping, or an absent file as empty."""
        self._check_parent()
        return _read_profile_mapping(self._profile_dir, self._directory_fd)

    def replace(self, document: dict[str, object], *, header: str = "") -> None:
        """Replace a document durably; an fsync error leaves persistence unverified."""
        self._check_parent()
        document = _document_mapping(document)
        text = header + yaml.safe_dump(
            document, default_flow_style=False, sort_keys=False
        )
        destination = self._profile_dir / "config.yaml"
        _validate_named(destination)
        temporary = self._profile_dir / f".config-{uuid.uuid4().hex}.tmp"
        try:
            fd = os.open(
                temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600
            )
            with os.fdopen(fd, "w", encoding="utf-8") as stream:
                os.fchmod(stream.fileno(), 0o600)
                stream.write(text)
                stream.flush()
                os.fsync(stream.fileno())
            self._check_parent()
            _validate_named(destination)
            os.replace(temporary, destination)
            os.fsync(self._directory_fd)
        finally:
            temporary.unlink(missing_ok=True)


def read_profile_config(profile_dir: Path) -> dict[str, object]:
    """Read safe YAML without serialization; this grants no held capability.

    Borrowed workers use this while their parent retains startup admission.
    Writers and admission owners must use the serialized transaction instead.
    """
    canonical = canonical_profile_directory(profile_dir)
    directory_fd = os.open(canonical, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        return _read_profile_mapping(canonical, directory_fd)
    finally:
        os.close(directory_fd)


@contextmanager
def profile_config_transaction(
    profile_dir: Path,
    *,
    blocking: bool = True,
) -> Generator[ProfileConfigTransaction, None, None]:
    """Hold the stable native config lock for a complete read-modify-write."""
    canonical = canonical_profile_directory(profile_dir)
    if any(tx.owned_by_current_context(canonical) for tx in _held_profiles.get()):
        raise ValueError("Profile configuration transactions cannot be nested")
    directory_fd = os.open(canonical, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    transaction = ProfileConfigTransaction(canonical, directory_fd)
    token = _held_profiles.set((*_held_profiles.get(), transaction))
    try:
        transaction.require_profile(canonical)
        lock_path = canonical / "config.yaml.lock"
        _validate_named(lock_path, private=True)
        _validate_named(canonical / "config.yaml")

        def validate_lock(fd: int) -> None:
            transaction.require_profile(canonical)
            opened = os.fstat(fd)
            _validate_metadata(opened, private=True)
            named = lock_path.lstat()
            if (named.st_dev, named.st_ino) != (opened.st_dev, opened.st_ino):
                raise ValueError("Profile configuration lock changed")

        with FileLock(
            lock_path,
            timeout=_CONFIG_LOCK_TIMEOUT,
            blocking=blocking,
            mode=0o600,
            preserve_lock_file=True,
            fallback_to_soft=False,
            on_acquired=validate_lock,
        ):
            transaction.require_profile(canonical)
            yield transaction
    finally:
        transaction.close()
        _held_profiles.reset(token)


@asynccontextmanager
async def async_profile_config_transaction(
    profile_dir: Path,
) -> AsyncGenerator[ProfileConfigTransaction, None]:
    """Acquire the same native transaction without blocking the event loop."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + _CONFIG_LOCK_TIMEOUT
    with ExitStack() as stack:
        while True:
            try:
                transaction = stack.enter_context(
                    profile_config_transaction(profile_dir, blocking=False)
                )
            except Timeout:
                remaining = deadline - loop.time()
                if remaining <= 0:
                    raise
                await asyncio.sleep(min(0.05, remaining))
            else:
                break
        yield transaction
