"""Exclusive profile ownership, before remote state or endpoint initialization."""

from __future__ import annotations

import fcntl
import os
import re
import secrets
import stat
from pathlib import Path
from types import TracebackType
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import subprocess

_DIRECTORY_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
_LOCK_NAME = "ownership.lock"
_BACKEND_NAMES = frozenset({"mcp.sock", "identity.sock", "pocket.sock", "control.sock"})
_ENDPOINT_NAME = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}\Z")


class ProfileOwnershipError(RuntimeError):
    """Profile ownership or its private runtime cannot be established safely."""


def _identity(info: os.stat_result) -> tuple[int, int]:
    return info.st_dev, info.st_ino


def _private_directory(info: os.stat_result) -> bool:
    return (
        stat.S_ISDIR(info.st_mode)
        and info.st_uid == os.geteuid()
        and stat.S_IMODE(info.st_mode) == 0o700
    )


def _open_state_directory(path: Path, *, create: bool) -> int:
    """Walk directory descriptors so no path component follows a symlink."""
    if not path.is_absolute() or ".." in path.parts or path == Path("/"):
        raise ProfileOwnershipError("An explicit absolute state directory is required.")
    descriptor = os.open("/", _DIRECTORY_FLAGS)
    try:
        for index, component in enumerate(path.parts[1:]):
            final = index == len(path.parts) - 2
            if final and create:
                try:
                    os.mkdir(component, mode=0o700, dir_fd=descriptor)
                except FileExistsError:
                    pass
            child = os.open(component, _DIRECTORY_FLAGS, dir_fd=descriptor)
            try:
                info = os.fstat(child)
                # Root-owned sticky temporary directories prevent another user
                # replacing the next, privately owned directory component.
                sticky_root = info.st_uid == 0 and bool(info.st_mode & stat.S_ISVTX)
                if final:
                    safe = _private_directory(info)
                else:
                    safe = info.st_uid in (0, os.geteuid()) and (
                        not info.st_mode & 0o022 or sticky_root
                    )
                if not safe:
                    raise ProfileOwnershipError(
                        "Remote state directory is not private."
                    )
            except BaseException:
                os.close(child)
                raise
            os.close(descriptor)
            descriptor = child
        return descriptor
    except BaseException:
        os.close(descriptor)
        raise


def validate_state_directory(state_dir: Path) -> None:
    """Verify an existing private state directory without claiming or creating it."""
    try:
        descriptor = _open_state_directory(state_dir, create=False)
    except OSError:
        raise ProfileOwnershipError("Remote state directory is unavailable.") from None
    os.close(descriptor)


def validate_control_socket(state_dir: Path) -> Path:
    """Validate private operator socket ownership without claiming the profile."""
    descriptor: int | None = None
    try:
        descriptor = _open_state_directory(state_dir, create=False)
        info = os.stat("control.sock", dir_fd=descriptor, follow_symlinks=False)
        if not stat.S_ISSOCK(info.st_mode) or info.st_uid != os.geteuid():
            raise ProfileOwnershipError("Remote operator socket is unavailable.")
        return state_dir / "control.sock"
    except OSError:
        raise ProfileOwnershipError("Remote operator socket is unavailable.") from None
    finally:
        if descriptor is not None:
            os.close(descriptor)


class ProfileOwnership:
    """Hold flock ownership; callers stop and reap every registered child.

    This guard does not launch, stop, or monitor children. Register each Popen
    handle before sharing the private runtime with it. Live children prevent
    release, so a caller must finish shutdown before leaving the context.
    """

    def __init__(self, state_dir: Path) -> None:
        """Acquire a profile's private state directory and new runtime generation."""
        self._state_dir = state_dir
        self._state_fd: int | None = None
        self._lock_fd: int | None = None
        self._runtime_fd: int | None = None
        self._runtime_identity: tuple[int, int] | None = None
        self._children: list[subprocess.Popen[str] | subprocess.Popen[bytes]] = []
        self._sockets: dict[Path, tuple[int, int]] = {}
        self._generation = secrets.token_hex(16)
        self._runtime_name = f"runtime-{self._generation}"
        self._closed = False
        try:
            self._state_fd = _open_state_directory(state_dir, create=True)
            self._lock_fd = os.open(
                _LOCK_NAME,
                os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK,
                mode=0o600,
                dir_fd=self._state_fd,
            )
            info = os.fstat(self._lock_fd)
            if (
                not stat.S_ISREG(info.st_mode)
                or info.st_uid != os.geteuid()
                or info.st_nlink != 1
                or stat.S_IMODE(info.st_mode) != 0o600
            ):
                raise ProfileOwnershipError("Remote ownership lock is not private.")
            fcntl.flock(self._lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            named = os.stat(_LOCK_NAME, dir_fd=self._state_fd, follow_symlinks=False)
            if _identity(named) != _identity(info):
                raise ProfileOwnershipError("Remote ownership lock changed.")
            for name in _BACKEND_NAMES:
                self._require_absent(self._state_fd, name)
            os.mkdir(self._runtime_name, mode=0o700, dir_fd=self._state_fd)
            self._runtime_fd = os.open(
                self._runtime_name, _DIRECTORY_FLAGS, dir_fd=self._state_fd
            )
            runtime = os.fstat(self._runtime_fd)
            if not _private_directory(runtime):
                raise ProfileOwnershipError("Remote runtime directory is not private.")
            self._runtime_identity = _identity(runtime)
        except (OSError, ProfileOwnershipError):
            self._close_descriptors()
            raise ProfileOwnershipError(
                "Remote profile ownership is unavailable."
            ) from None

    @property
    def state_dir(self) -> Path:
        """Private directory for all profile-owned child working directories."""
        return self._state_dir

    @property
    def generation(self) -> str:
        """Random process generation, never a PID or authority record."""
        return self._generation

    @property
    def runtime_dir(self) -> Path:
        """Directory reserved exclusively for this ownership generation."""
        return self._state_dir / self._runtime_name

    def endpoint_path(self, name: str) -> Path:
        """Return a fresh endpoint path inside the still-owned runtime directory."""
        if (
            not _ENDPOINT_NAME.fullmatch(name)
            or not self._runtime_matches()
            or self._runtime_fd is None
        ):
            raise ProfileOwnershipError("Remote endpoint path is unavailable.")
        try:
            os.stat(name, dir_fd=self._runtime_fd, follow_symlinks=False)
        except FileNotFoundError:
            return self.runtime_dir / name
        raise ProfileOwnershipError("Remote endpoint path is already occupied.")

    @staticmethod
    def _require_absent(directory_fd: int, name: str) -> None:
        try:
            os.stat(name, dir_fd=directory_fd, follow_symlinks=False)
        except FileNotFoundError:
            return
        raise ProfileOwnershipError("Remote endpoint path is already occupied.")

    def backend_path(self, name: str) -> Path:
        """Reserve a stable backend name without unlinking an unknown endpoint."""
        if (
            name not in _BACKEND_NAMES
            or not self._runtime_matches()
            or self._state_fd is None
        ):
            raise ProfileOwnershipError("Remote backend path is unavailable.")
        self._require_absent(self._state_fd, name)
        return self._state_dir / name

    def record_socket(self, path: Path) -> None:
        """Record the bound socket inode; cleanup never follows a replacement."""
        if not self._runtime_matches():
            raise ProfileOwnershipError("Remote socket ownership is unavailable.")
        if path.parent == self._state_dir and path.name in _BACKEND_NAMES:
            descriptor = self._state_fd
        elif path.parent == self.runtime_dir and _ENDPOINT_NAME.fullmatch(path.name):
            descriptor = self._runtime_fd
        else:
            raise ProfileOwnershipError("Remote socket is outside owned endpoints.")
        if descriptor is None:
            raise ProfileOwnershipError("Remote socket ownership is unavailable.")
        info = os.stat(path.name, dir_fd=descriptor, follow_symlinks=False)
        if not stat.S_ISSOCK(info.st_mode) or info.st_uid != os.geteuid():
            raise ProfileOwnershipError("Remote endpoint is not an owned socket.")
        previous = self._sockets.get(path)
        if previous is not None and previous != _identity(info):
            raise ProfileOwnershipError("Remote socket changed after registration.")
        self._sockets[path] = _identity(info)

    def duplicate_lock_fd(self) -> int:
        """Return a caller-owned descriptor to pass explicitly to a native child."""
        if self._lock_fd is None or not self._runtime_matches():
            raise ProfileOwnershipError("Remote profile ownership has ended.")
        return os.dup(self._lock_fd)

    def assert_bootstrap_empty(self) -> None:
        """Permit new authentication state only beside our own empty runtime."""
        if (
            not self._runtime_matches()
            or self._state_fd is None
            or self._runtime_fd is None
            or set(os.listdir(self._state_fd)) != {_LOCK_NAME, self._runtime_name}
            or os.listdir(self._runtime_fd)
        ):
            raise ProfileOwnershipError(
                "Remote bootstrap state is not empty and owned."
            )

    def register_child(
        self, child: subprocess.Popen[str] | subprocess.Popen[bytes]
    ) -> None:
        """Retain the launched child handle until the caller has stopped and reaped it."""
        if self._closed:
            raise ProfileOwnershipError("Remote profile ownership has ended.")
        self._children.append(child)

    def _runtime_matches(self) -> bool:
        if self._closed or self._state_fd is None or self._lock_fd is None:
            return False
        try:
            current_state = _open_state_directory(self._state_dir, create=False)
            try:
                if _identity(os.fstat(current_state)) != _identity(
                    os.fstat(self._state_fd)
                ):
                    return False
            finally:
                os.close(current_state)
            named = os.stat(
                self._runtime_name, dir_fd=self._state_fd, follow_symlinks=False
            )
            named_lock = os.stat(
                _LOCK_NAME, dir_fd=self._state_fd, follow_symlinks=False
            )
            lock = os.fstat(self._lock_fd)
            if _identity(named_lock) != _identity(lock):
                return False
        except (OSError, ProfileOwnershipError):
            return False
        return _private_directory(named) and _identity(named) == self._runtime_identity

    def close(self) -> None:
        """Clean only this generation, after all registered child handles are reaped."""
        if self._closed:
            return
        if any(child.poll() is None for child in self._children):
            raise ProfileOwnershipError(
                "Owned children must be stopped and reaped first."
            )
        try:
            if (
                self._runtime_matches()
                and self._runtime_fd is not None
                and self._state_fd is not None
            ):
                for path, identity in self._sockets.items():
                    descriptor = (
                        self._state_fd
                        if path.parent == self._state_dir
                        else self._runtime_fd
                    )
                    try:
                        current = os.stat(
                            path.name, dir_fd=descriptor, follow_symlinks=False
                        )
                    except FileNotFoundError:
                        continue
                    if (
                        stat.S_ISSOCK(current.st_mode)
                        and _identity(current) == identity
                    ):
                        os.unlink(path.name, dir_fd=descriptor)
                if self._runtime_matches() and not os.listdir(self._runtime_fd):
                    os.rmdir(self._runtime_name, dir_fd=self._state_fd)
        except OSError:
            raise ProfileOwnershipError(
                "Remote runtime cleanup did not complete."
            ) from None
        finally:
            self._close_descriptors()

    def _close_descriptors(self) -> None:
        for attribute in ("_runtime_fd", "_state_fd", "_lock_fd"):
            descriptor = getattr(self, attribute)
            if descriptor is not None:
                os.close(descriptor)
                setattr(self, attribute, None)
        self._closed = True

    def __enter__(self) -> ProfileOwnership:
        """Use ownership as a guard around state and child lifetimes."""
        if self._closed:
            raise ProfileOwnershipError("Remote profile ownership has ended.")
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Release only after the caller has completed owned child shutdown."""
        self.close()
