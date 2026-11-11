"""Pure command plans and readback checks for one profile's Tailscale node."""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast
from urllib.parse import urlsplit

from moneybin.mcp.remote.models import ProfileDeployment

_GENERATION = re.compile(r"[a-f0-9]{32}\Z")
_DNS_LABEL = r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?"
_NODE_DNS = re.compile(rf"{_DNS_LABEL}\.{_DNS_LABEL}\.ts\.net\Z")
_FUNNEL_PORTS = frozenset({443, 8443, 10000})
_CONFIG_ERROR = "Persisted Tailscale ingress does not match this profile."


@dataclass(frozen=True, kw_only=True)
class TailscaleIngress:
    """Plan only; the session supervisor owns every process and private path.

    Run all argv tuples with ``cwd``. Relative Unix paths avoid Darwin's socket
    pathname limit and remain pinned to the exclusively owned profile directory.
    Setup requires an administrator against this explicit user-owned daemon;
    ordinary launches only inspect the saved background configuration.
    """

    deployment: ProfileDeployment
    generation: str
    cli_path: Path
    daemon_path: Path

    def __post_init__(self) -> None:
        """Reject unsupported layouts before producing any command."""
        if not _GENERATION.fullmatch(self.generation):
            raise ValueError("An explicit session generation is required.")
        for path in (self.cli_path, self.daemon_path, self.cwd):
            if (
                not path.is_absolute()
                or ".." in path.parts
                or "\x00" in str(path)
                or not path.name
            ):
                raise ValueError("Explicit absolute command and state paths required.")
        resource = urlsplit(self.deployment.resource_url)
        issuer = urlsplit(self.deployment.identity_issuer)
        if (
            resource.scheme != "https"
            or issuer.scheme != "https"
            or not _NODE_DNS.fullmatch(resource.hostname or "")
            or resource.hostname != issuer.hostname
            or resource.path != "/mcp"
            or issuer.path
            or self.resource_port not in _FUNNEL_PORTS
            or self.identity_port not in _FUNNEL_PORTS
            or self.resource_port == self.identity_port
        ):
            raise ValueError(
                "One Tailscale node with distinct Funnel origins required."
            )

    @property
    def cwd(self) -> Path:
        """Directory the supervisor must hold exclusively before launching."""
        return self.deployment.state_dir

    @property
    def hostname(self) -> str:
        """Canonical configured node DNS name, never a CLI display alias."""
        return urlsplit(self.deployment.resource_url).hostname or ""

    @property
    def resource_port(self) -> int:
        """Public HTTPS port of the MCP and OAuth backend."""
        return urlsplit(self.deployment.resource_url).port or 443

    @property
    def identity_port(self) -> int:
        """Public HTTPS port of the filtered identity backend."""
        return urlsplit(self.deployment.identity_issuer).port or 443

    @property
    def local_api_socket(self) -> Path:
        """Generation-specific LocalAPI path inside the owned profile."""
        return self.cwd / f"tailscale-{self.generation}.sock"

    @property
    def daemon_argv(self) -> tuple[str, ...]:
        """Start only this profile's userspace daemon after backend validation."""
        state_dir = self.cwd / "tailscale"
        return (
            str(self.daemon_path),
            "--tun=userspace-networking",
            "--port=0",
            "--no-logs-no-support",
            f"--statedir={state_dir}",
            f"--state={state_dir / 'tailscaled.state'}",
            f"--socket={self.local_api_socket.name}",
        )

    def _cli(self, *args: str) -> tuple[str, ...]:
        return (str(self.cli_path), f"--socket={self.local_api_socket.name}", *args)

    @property
    def status_argv(self) -> tuple[str, ...]:
        """Read actual daemon identity without a login or enablement flow."""
        return self._cli("status", "--json")

    @property
    def serve_status_argv(self) -> tuple[str, ...]:
        """Read the whole persisted ServeConfig, including Funnel permission."""
        return self._cli("serve", "status", "--json")

    @property
    def privileged_setup_argvs(self) -> tuple[tuple[str, ...], ...]:
        """Administrator-only setup plans; no sudo invocation or execution."""
        return tuple(
            self._cli("funnel", "--bg", f"--https={port}", target)
            for port, target in self._backends()
        )

    def _backends(self) -> tuple[tuple[int, str], ...]:
        return (
            (self.resource_port, "unix:mcp.sock"),
            (self.identity_port, "unix:identity.sock"),
        )

    def expected_serve_config(self) -> dict[str, Any]:
        """Exact upstream ServeConfig shape for these two background backends."""
        return {
            "TCP": {str(port): {"HTTPS": True} for port, _ in self._backends()},
            "Web": {
                f"{self.hostname}:{port}": {"Handlers": {"/": {"Proxy": target}}}
                for port, target in self._backends()
            },
            "AllowFunnel": {
                f"{self.hostname}:{port}": True for port, _ in self._backends()
            },
        }

    def validate_status(
        self, status: Mapping[str, Any], *, expected_node_id: str
    ) -> None:
        """Reject renamed, switched, logged-out, or unpinned Tailscale nodes."""
        raw_self = status.get("Self")
        if not isinstance(raw_self, Mapping):
            raise ValueError("Tailscale node identity requires explicit setup repair.")
        own = cast(Mapping[str, Any], raw_self)
        if (
            not expected_node_id
            or expected_node_id.strip() != expected_node_id
            or status.get("BackendState") != "Running"
            or own.get("ID") != expected_node_id
            or own.get("DNSName") != f"{self.hostname}."
        ):
            raise ValueError("Tailscale node identity requires explicit setup repair.")

    def validate_serve_config(self, config: Mapping[str, Any]) -> None:
        """Refuse extra routes or changed targets; never repair configuration."""
        actual = dict(config)
        for key in ("Services", "Foreground"):
            if key in actual and type(actual[key]) is dict and not actual[key]:
                del actual[key]
        try:
            # JSON comparison keeps boolean permissions distinct from numeric 1.
            encoded = json.dumps(actual, sort_keys=True, allow_nan=False)
            expected = json.dumps(
                self.expected_serve_config(), sort_keys=True, allow_nan=False
            )
        except (TypeError, ValueError):
            raise ValueError(_CONFIG_ERROR) from None
        if encoded != expected:
            raise ValueError(_CONFIG_ERROR)
