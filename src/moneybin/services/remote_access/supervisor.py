"""Exclusive profile ownership, before remote state or endpoint initialization."""

from __future__ import annotations

import errno
import fcntl
import hashlib
import os
import re
import secrets
import stat
from pathlib import Path
from types import TracebackType
from typing import TYPE_CHECKING

from moneybin.utils.user_config import normalize_profile_name

if TYPE_CHECKING:
    import subprocess

_DIRECTORY_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
_LOCK_NAME = "ownership.lock"
_BACKEND_NAMES = frozenset({"mcp.sock", "identity.sock", "pocket.sock", "control.sock"})
_ENDPOINT_NAME = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}\Z")
_GENERATION = re.compile(r"[a-f0-9]{32}\Z")


class ProfileOwnershipError(RuntimeError):
    """Profile ownership or its private runtime cannot be established safely."""


class UnsafeDirectoryError(ProfileOwnershipError):
    """Directory ownership or permissions cannot protect the profile lock."""


def _identity(info: os.stat_result) -> tuple[int, int]:
    return info.st_dev, info.st_ino


def _private_directory(info: os.stat_result) -> bool:
    return (
        stat.S_ISDIR(info.st_mode)
        and info.st_uid == os.geteuid()
        and stat.S_IMODE(info.st_mode) == 0o700
    )


def _open_owned_directory(path: Path, *, create: bool, private: bool) -> int:
    """Open an owned directory through safe, non-symlink path components."""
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
                    safe = (
                        _private_directory(info)
                        if private
                        else info.st_uid == os.geteuid() and not info.st_mode & 0o022
                    )
                else:
                    safe = info.st_uid in (0, os.geteuid()) and (
                        not info.st_mode & 0o022 or sticky_root
                    )
                if not safe:
                    raise UnsafeDirectoryError("Remote state directory is not private.")
            except BaseException:
                os.close(child)
                raise
            os.close(descriptor)
            descriptor = child
        return descriptor
    except BaseException:
        os.close(descriptor)
        raise


def open_state_directory(path: Path, *, create: bool) -> int:
    """Return a caller-owned private fd without following any path symlink."""
    return _open_owned_directory(path, create=create, private=True)


def _private_lock(info: os.stat_result) -> bool:
    return (
        stat.S_ISREG(info.st_mode)
        and info.st_uid == os.geteuid()
        and info.st_nlink == 1
        and stat.S_IMODE(info.st_mode) == 0o600
    )


class ProfileLifetimeFence:
    """Hold a fixed sibling flock until the last inherited descriptor closes."""

    def __init__(self, profile_dir: Path) -> None:
        """Acquire exclusion independent of the profile's configurable state root."""
        self._parent_fd: int | None = None
        self._fd: int | None = None
        try:
            self._open_parent(profile_dir)
            self._fd = os.open(
                self._name,
                os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK,
                0o600,
                dir_fd=self._parent_fd,
            )
            self._validate_lock()
            fcntl.flock(self._fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self._validate_lock()
        except BaseException as exc:
            self.close()
            if isinstance(exc, OSError):
                raise ProfileOwnershipError(
                    "Profile lifetime ownership is unavailable."
                ) from None
            raise

    def _open_parent(self, profile_dir: Path) -> None:
        try:
            if (
                not profile_dir.is_absolute()
                or ".." in profile_dir.parts
                or normalize_profile_name(profile_dir.name) != profile_dir.name
            ):
                raise ProfileOwnershipError(
                    "An explicit normalized profile is required."
                )
            parent = profile_dir.parent.resolve(strict=True)
            self._profile_dir = parent / profile_dir.name
            profile_digest = hashlib.sha256(
                profile_dir.name.encode("ascii")
            ).hexdigest()
            self._name = f".remote-{profile_digest}.lock"
            self._parent_fd = _open_owned_directory(parent, create=False, private=False)
            self._validate_profile()
        except (OSError, ValueError):
            raise ProfileOwnershipError(
                "Profile lifetime directory is unavailable."
            ) from None

    def _validate_profile(self) -> None:
        if self._parent_fd is None:
            raise ProfileOwnershipError("Profile lifetime ownership has ended.")
        current_parent = _open_owned_directory(
            self._profile_dir.parent, create=False, private=False
        )
        try:
            if _identity(os.fstat(current_parent)) != _identity(
                os.fstat(self._parent_fd)
            ):
                raise ProfileOwnershipError("Profile lifetime directory changed.")
        finally:
            os.close(current_parent)
        try:
            info = os.stat(
                self._profile_dir.name, dir_fd=self._parent_fd, follow_symlinks=False
            )
        except FileNotFoundError:
            # Deleting a profile never moves the sibling lifetime authority.
            return
        if (
            not stat.S_ISDIR(info.st_mode)
            or info.st_uid != os.geteuid()
            or info.st_mode & 0o022
        ):
            raise ProfileOwnershipError("Profile lifetime directory changed.")

    def _validate_lock(self) -> None:
        if self._fd is None:
            raise ProfileOwnershipError("Profile lifetime ownership has ended.")
        self._validate_profile()
        info = os.fstat(self._fd)
        named = os.stat(self._name, dir_fd=self._parent_fd, follow_symlinks=False)
        if not _private_lock(info) or _identity(info) != _identity(named):
            raise ProfileOwnershipError("Profile lifetime lock is unavailable.")

    @classmethod
    def borrow(cls, profile_dir: Path, *, fd: int) -> ProfileLifetimeFence:
        """Consume a duplicate of an already held fence, never a reopened inode."""
        fence = cls.__new__(cls)
        fence._parent_fd = None
        fence._fd = None
        try:
            os.fstat(fd)
            fence._fd = fd
            fence._open_parent(profile_dir)
            fence._validate_lock()
            probe = os.open(
                fence._name,
                os.O_RDWR | os.O_NOFOLLOW | os.O_CLOEXEC,
                dir_fd=fence._parent_fd,
            )
            try:
                if _identity(os.fstat(probe)) != _identity(os.fstat(fd)):
                    raise ProfileOwnershipError("Inherited lifetime lock changed.")
                try:
                    fcntl.flock(probe, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    pass
                else:
                    raise ProfileOwnershipError(
                        "Inherited lifetime lock is not locked."
                    )
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                fence._validate_lock()
            finally:
                os.close(probe)
            return fence
        except BaseException as exc:
            fence.close()
            if isinstance(exc, OSError):
                raise ProfileOwnershipError(
                    "Inherited profile lifetime is unavailable."
                ) from None
            raise

    @property
    def profile_dir(self) -> Path:
        """Canonical profile identity bound to this fence."""
        return self._profile_dir

    def require_profile(self, profile_dir: Path) -> None:
        """Require a live fence for this exact normalized, non-symlink profile."""
        try:
            self._validate_lock()
            if (
                profile_dir.is_symlink()
                or profile_dir.parent.resolve(strict=True) / profile_dir.name
                != self._profile_dir
            ):
                raise ProfileOwnershipError(
                    "Lifetime fence belongs to another profile."
                )
        except OSError:
            raise ProfileOwnershipError(
                "Profile lifetime ownership is unavailable."
            ) from None

    def duplicate_fd(self) -> int:
        """Return a caller-owned duplicate; closing it never explicitly unlocks."""
        self.require_profile(self._profile_dir)
        if self._fd is None:
            raise ProfileOwnershipError("Profile lifetime ownership has ended.")
        return os.dup(self._fd)

    def close(self) -> None:
        """Release only our descriptors; inherited duplicates retain the flock."""
        for attribute in ("_fd", "_parent_fd"):
            descriptor = getattr(self, attribute)
            if descriptor is not None:
                os.close(descriptor)
                setattr(self, attribute, None)

    def __enter__(self) -> ProfileLifetimeFence:
        """Close our references if entry revalidation cannot admit the guard."""
        try:
            self.require_profile(self._profile_dir)
        except BaseException:
            self.close()
            raise
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Close this reference without releasing inherited process ownership."""
        self.close()


def validate_state_directory(state_dir: Path) -> None:
    """Verify an existing private state directory without claiming or creating it."""
    try:
        descriptor = open_state_directory(state_dir, create=False)
    except OSError:
        raise ProfileOwnershipError("Remote state directory is unavailable.") from None
    os.close(descriptor)


def validate_control_socket(state_dir: Path) -> Path:
    """Validate private operator socket ownership without claiming the profile."""
    descriptor: int | None = None
    try:
        descriptor = open_state_directory(state_dir, create=False)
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

    def __init__(
        self, state_dir: Path, *, create: bool = True, profile_dir: Path | None = None
    ) -> None:
        """Acquire a profile's private state directory and new runtime generation."""
        self._state_dir = state_dir
        self._lifetime: ProfileLifetimeFence | None = None
        self._state_fd: int | None = None
        self._lock_fd: int | None = None
        self._runtime_fd: int | None = None
        self._runtime_identity: tuple[int, int] | None = None
        self._children: list[subprocess.Popen[str] | subprocess.Popen[bytes]] = []
        self._sockets: dict[Path, tuple[int, int]] = {}
        self._generation = secrets.token_hex(16)
        self._runtime_name = f"runtime-{self._generation}"
        self._closed = False
        self._borrowed = False
        try:
            if profile_dir is not None:
                self._lifetime = ProfileLifetimeFence(profile_dir)
            self._state_fd = open_state_directory(state_dir, create=create)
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
            # Metadata binds this held lock to a runtime; it never replaces flock
            # as the ownership authority or supports orphaned-session recovery.
            record = self._generation.encode("ascii") + b"\n"
            if os.pwrite(self._lock_fd, record, 0) != len(record):
                raise ProfileOwnershipError("Remote generation write did not complete.")
            os.ftruncate(self._lock_fd, len(record))
            os.fsync(self._lock_fd)
            os.mkdir(self._runtime_name, mode=0o700, dir_fd=self._state_fd)
            self._runtime_fd = os.open(
                self._runtime_name, _DIRECTORY_FLAGS, dir_fd=self._state_fd
            )
            runtime = os.fstat(self._runtime_fd)
            if not _private_directory(runtime):
                raise ProfileOwnershipError("Remote runtime directory is not private.")
            self._runtime_identity = _identity(runtime)
        except BaseException as exc:
            self._close_descriptors()
            if isinstance(exc, (OSError, ProfileOwnershipError)):
                raise ProfileOwnershipError(
                    "Remote profile ownership is unavailable."
                ) from None
            raise

    @classmethod
    def borrow(
        cls,
        state_dir: Path,
        *,
        generation: str,
        lock_fd: int,
        profile_dir: Path | None = None,
        lifetime_fd: int | None = None,
    ) -> ProfileOwnership:
        """Consume an inherited flock descriptor without acquiring cleanup ownership.

        The descriptor must share the primary owner's locked open-file description.
        A separately opened descriptor to the same inode is not a capability.
        Closing this view never unlinks endpoints, removes runtime, or unlocks the
        shared descriptor explicitly; inherited workers retain lock continuity.
        """
        owner = cls.__new__(cls)
        owner._state_dir = state_dir
        owner._lifetime = None
        owner._state_fd = None
        owner._runtime_fd = None
        owner._lock_fd = None
        owner._runtime_identity = None
        owner._children = []
        owner._sockets = {}
        owner._generation = generation
        owner._runtime_name = f"runtime-{generation}"
        owner._closed = False
        owner._borrowed = True
        pending_lifetime = lifetime_fd if lifetime_fd != lock_fd else None
        try:
            # Validate before opening anything: a closed fd must not be reused
            # for one of the directory descriptors we are about to open.
            info = os.fstat(lock_fd)
            owner._lock_fd = lock_fd
            if lifetime_fd == lock_fd:
                raise ProfileOwnershipError(
                    "Inherited ownership descriptors must differ."
                )
            if (profile_dir is None) != (lifetime_fd is None):
                raise ProfileOwnershipError("Inherited lifetime requires a profile.")
            if profile_dir is not None and lifetime_fd is not None:
                pending_lifetime = None
                owner._lifetime = ProfileLifetimeFence.borrow(
                    profile_dir, fd=lifetime_fd
                )
            if (
                not _GENERATION.fullmatch(generation)
                or not stat.S_ISREG(info.st_mode)
                or info.st_uid != os.geteuid()
                or info.st_nlink != 1
                or stat.S_IMODE(info.st_mode) != 0o600
                or os.pread(lock_fd, len(generation) + 2, 0)
                != generation.encode("ascii") + b"\n"
            ):
                raise ProfileOwnershipError("Inherited ownership is unavailable.")
            owner._state_fd = open_state_directory(state_dir, create=False)
            probe = os.open(
                _LOCK_NAME,
                os.O_RDWR | os.O_NOFOLLOW | os.O_CLOEXEC,
                dir_fd=owner._state_fd,
            )
            try:
                if _identity(os.fstat(probe)) != _identity(info):
                    raise ProfileOwnershipError("Inherited ownership changed.")
                try:
                    fcntl.flock(probe, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    pass
                else:
                    raise ProfileOwnershipError("Inherited ownership is not locked.")
                # Reopened fds conflict, whereas dup/pass_fds retain the held lock.
                fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            finally:
                os.close(probe)
            owner._runtime_fd = os.open(
                owner._runtime_name, _DIRECTORY_FLAGS, dir_fd=owner._state_fd
            )
            owner._runtime_identity = _identity(os.fstat(owner._runtime_fd))
            if not owner._runtime_matches():
                raise ProfileOwnershipError("Inherited runtime is unavailable.")
            return owner
        except BaseException as exc:
            owner._close_descriptors()
            if pending_lifetime is not None:
                try:
                    os.close(pending_lifetime)
                except OSError as close_error:
                    if close_error.errno != errno.EBADF:
                        raise
            if isinstance(exc, (OSError, ProfileOwnershipError)):
                raise ProfileOwnershipError(
                    "Inherited profile ownership is unavailable."
                ) from None
            raise

    @property
    def profile_dir(self) -> Path | None:
        """Canonical profile identity, when lifetime ownership was required."""
        return None if self._lifetime is None else self._lifetime.profile_dir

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

    def record_socket(
        self, path: Path, *, expected_identity: tuple[int, int] | None = None
    ) -> None:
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
        if expected_identity is not None and expected_identity != _identity(info):
            raise ProfileOwnershipError("Remote socket changed before registration.")
        previous = self._sockets.get(path)
        if previous is not None and previous != _identity(info):
            raise ProfileOwnershipError("Remote socket changed after registration.")
        self._sockets[path] = _identity(info)

    def duplicate_lock_fd(self) -> int:
        """Return a caller-owned descriptor to pass explicitly to a native child."""
        if self._lock_fd is None or not self._runtime_matches():
            raise ProfileOwnershipError("Remote profile ownership has ended.")
        return os.dup(self._lock_fd)

    def duplicate_lifetime_fd(self) -> int | None:
        """Return a child-owned reference to stable profile lifetime exclusion."""
        if self._closed:
            raise ProfileOwnershipError("Remote profile ownership has ended.")
        return None if self._lifetime is None else self._lifetime.duplicate_fd()

    def require_cleanup_ownership(self) -> None:
        """Require the live primary owner responsible for endpoint cleanup."""
        if self._borrowed or not self._runtime_matches():
            raise ProfileOwnershipError("Remote cleanup ownership is unavailable.")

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

    def retire_provider_socket(self) -> None:
        """Retire recorded setup sockets together once all children are reaped."""
        self._retire_socket(self._state_dir / "pocket.sock", self._state_fd)
        if self.runtime_dir / "tailscale.sock" in self._sockets:
            self.retire_setup_node_socket()

    def retire_setup_node_socket(self) -> None:
        """Release the stopped setup daemon's recorded socket before recovery."""
        self._retire_socket(self.runtime_dir / "tailscale.sock", self._runtime_fd)

    def _retire_socket(self, path: Path, directory: int | None) -> None:
        self.require_cleanup_ownership()
        if (
            path not in self._sockets
            or directory is None
            or any(child.poll() is None for child in self._children)
        ):
            raise ProfileOwnershipError("Private provider cleanup is unavailable.")
        try:
            info = os.stat(path.name, dir_fd=directory, follow_symlinks=False)
        except FileNotFoundError:
            pass
        else:
            if (
                not stat.S_ISSOCK(info.st_mode)
                or _identity(info) != self._sockets[path]
            ):
                raise ProfileOwnershipError("Private provider endpoint changed.")
            os.unlink(path.name, dir_fd=directory)
        del self._sockets[path]

    def assert_authority_bootstrap(self) -> None:
        """Admit empty authority beside only explicitly known private provider state."""
        self.require_setup_namespace(existing_authority=False)

    def require_setup_namespace(self, *, existing_authority: bool) -> None:
        """Check the exact quiescent namespace before initial setup or readback."""
        error = "Remote authority bootstrap state is not empty and owned."
        providers = {"tailscale", "identity-data", "authority"}
        if (
            not self._runtime_matches()
            or self._state_fd is None
            or self._runtime_fd is None
            or any(child.poll() is None for child in self._children)
        ):
            raise ProfileOwnershipError(error)
        try:
            entries = set(os.listdir(self._state_fd))
            if not entries <= {
                _LOCK_NAME,
                self._runtime_name,
                *providers,
            } or os.listdir(self._runtime_fd):
                raise ProfileOwnershipError(error)
            for name in providers & entries:
                descriptor = os.open(name, _DIRECTORY_FLAGS, dir_fd=self._state_fd)
                try:
                    info = os.fstat(descriptor)
                    named = os.stat(name, dir_fd=self._state_fd, follow_symlinks=False)
                    if (
                        not _private_directory(info)
                        or _identity(info) != _identity(named)
                        or (
                            name == "authority"
                            and os.listdir(descriptor)
                            != (["authority.fernet"] if existing_authority else [])
                        )
                    ):
                        raise ProfileOwnershipError(error)
                finally:
                    os.close(descriptor)
        except OSError:
            raise ProfileOwnershipError(error) from None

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
            if self._lifetime is not None:
                self._lifetime.require_profile(self._lifetime.profile_dir)
            current_state = open_state_directory(self._state_dir, create=False)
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
        if self._borrowed:
            self._close_descriptors()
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
        if self._lifetime is not None:
            self._lifetime.close()
            self._lifetime = None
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
