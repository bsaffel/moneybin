"""Pure per-profile Tailscale commands, including the pre-identity setup phase."""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path

_GENERATION = re.compile(r"[a-f0-9]{32}\Z")
_HOSTNAME = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\Z")


@dataclass(frozen=True, kw_only=True)
class TailscaleNode:
    """Plan only; the caller owns the private directory and every process.

    All commands require ``cwd``. Enrollment is an explicit operator action,
    before the assigned DNS name, identity issuer, or owner subject exists.
    Runtime may inspect status but must never invoke enrollment to repair it.
    """

    state_dir: Path
    generation: str
    cli_path: Path
    daemon_path: Path

    def __post_init__(self) -> None:
        """Reject ambiguous paths and generations before producing any command."""
        if not _GENERATION.fullmatch(self.generation):
            raise ValueError("An explicit session generation is required.")
        for path in (self.cli_path, self.daemon_path, self.state_dir):
            if (
                not path.is_absolute()
                or ".." in path.parts
                or "\x00" in str(path)
                or not path.name
            ):
                raise ValueError("Explicit absolute command and state paths required.")

    @property
    def cwd(self) -> Path:
        """Directory the caller must own exclusively before launching."""
        return self.state_dir

    @property
    def local_api_socket(self) -> Path:
        """Control socket inside the session's exclusively owned generation."""
        return self.cwd / f"runtime-{self.generation}" / "tailscale.sock"

    @property
    def cli_prefix(self) -> tuple[str, ...]:
        """Explicit executable and private socket for every CLI operation."""
        return (
            str(self.cli_path),
            f"--socket={self.local_api_socket.relative_to(self.cwd)}",
        )

    @property
    def daemon_argv(self) -> tuple[str, ...]:
        """Plan this profile's userspace daemon without touching system Tailscale."""
        state_dir = self.cwd / "tailscale"
        return (
            str(self.daemon_path),
            "--tun=userspace-networking",
            "--port=0",
            "--no-logs-no-support",
            f"--statedir={state_dir}",
            f"--state={state_dir / 'tailscaled.state'}",
            f"--socket={self.local_api_socket.relative_to(self.cwd)}",
        )

    @property
    def status_argv(self) -> tuple[str, ...]:
        """Inspect actual node identity without authentication or enablement."""
        return (*self.cli_prefix, "status", "--json")

    @property
    def serve_status_argv(self) -> tuple[str, ...]:
        """Inspect all persisted routes and permissions without changing them."""
        return (*self.cli_prefix, "serve", "status", "--json")

    def enrollment_argv(self, requested_hostname: str) -> tuple[str, ...]:
        """Operator-only browser enrollment with no host DNS, routes, or SSH."""
        if not _HOSTNAME.fullmatch(requested_hostname):
            raise ValueError("An opaque lowercase node DNS label is required.")
        return (
            *self.cli_prefix,
            "up",
            f"--hostname={requested_hostname}",
            "--accept-dns=false",
            "--accept-routes=false",
            "--advertise-routes=",
            "--advertise-exit-node=false",
            "--exit-node=",
            "--ssh=false",
        )
