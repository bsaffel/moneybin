"""Exact native child handles with profile lock continuity and bounded shutdown."""

from __future__ import annotations

import math
import os
import subprocess  # noqa: S404  # explicit executables and argv, never a shell
from collections.abc import Mapping, Sequence
from pathlib import Path

from moneybin.services.remote_access.supervisor import ProfileOwnership


class OwnedProcessError(RuntimeError):
    """An owned native child could not start, remain live, or stop safely."""


def _working_directory(owner: ProfileOwnership, cwd: Path | None) -> Path:
    selected = owner.state_dir if cwd is None else cwd
    if not selected.is_absolute():
        selected = owner.state_dir / selected
    if ".." in selected.parts or not selected.is_relative_to(owner.state_dir):
        raise OwnedProcessError("Child working directory must remain in its profile.")
    # Validate each component before Popen, including a relative cwd target.
    current = Path("/")
    for component in selected.parts[1:]:
        current = current / component
        if current.is_symlink() or not current.is_dir():
            raise OwnedProcessError("Child working directory is unavailable.")
    return selected


class OwnedProcess:
    """Own one Popen handle; never signal a PID discovered from persisted state."""

    def __init__(self, process: subprocess.Popen[bytes]) -> None:
        """Retain the exact child handle supplied by the launcher."""
        self.process = process

    @classmethod
    def launch(
        cls,
        owner: ProfileOwnership,
        executable: Path,
        arguments: Sequence[str],
        *,
        cwd: Path | None = None,
        pass_fds: tuple[int, ...] = (),
        environment: Mapping[str, str] | None = None,
    ) -> OwnedProcess:
        """Launch ordinary-user code with only explicit descriptors inherited."""
        if not executable.is_absolute() or ".." in executable.parts:
            raise OwnedProcessError(
                "An explicit absolute child executable is required."
            )
        working_directory = _working_directory(owner, cwd)
        child_environment = {} if environment is None else dict(environment)
        if any(
            type(key) is not str
            or not key
            or "=" in key
            or "\x00" in key
            or type(value) is not str
            or "\x00" in value
            for key, value in child_environment.items()
        ):
            raise OwnedProcessError("An explicit valid child environment is required.")
        descriptor = owner.duplicate_lock_fd()
        lifetime_descriptor: int | None = None
        try:
            lifetime_descriptor = owner.duplicate_lifetime_fd()
            inherited = (*pass_fds, descriptor)
            if lifetime_descriptor is not None:
                inherited = (*inherited, lifetime_descriptor)
            child = subprocess.Popen(  # noqa: S603  # validated executable and argv
                [str(executable), *arguments],
                cwd=working_directory,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                close_fds=True,
                pass_fds=inherited,
                env=child_environment,
            )
            try:
                owner.register_child(child)
            except BaseException:
                child.kill()
                child.wait(timeout=5)
                raise
        except OSError:
            raise OwnedProcessError("Owned child could not start.") from None
        finally:
            if lifetime_descriptor is not None:
                os.close(lifetime_descriptor)
            os.close(descriptor)
        return cls(child)

    def check_running(self) -> None:
        """Treat every unrequested exit as deployment failure, including exit zero."""
        if self.process.poll() is not None:
            raise OwnedProcessError("Owned child exited unexpectedly.")

    def stop(self, *, timeout: float = 5.0) -> None:
        """Terminate, then kill and reap the same child with two finite waits."""
        if not math.isfinite(timeout) or timeout <= 0:
            raise OwnedProcessError("A finite positive shutdown timeout is required.")
        if self.process.poll() is not None:
            return
        try:
            self.process.terminate()
            self.process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            self.process.kill()
            try:
                self.process.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                raise OwnedProcessError(
                    "Owned child did not stop within its bound."
                ) from None
