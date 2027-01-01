"""Pure command plans and readback checks for one profile's Tailscale node."""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast
from urllib.parse import urlsplit

from moneybin.mcp.remote.node import TailscaleNode
from moneybin.services.remote_access.models import ProfileBootstrap, ProfileDeployment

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

    deployment: ProfileBootstrap | ProfileDeployment
    generation: str
    cli_path: Path
    daemon_path: Path

    def __post_init__(self) -> None:
        """Reject unsupported layouts before producing any command."""
        _ = self.node
        resource = urlsplit(self.deployment.resource_url)
        issuer = urlsplit(self.deployment.identity_issuer)
        if (
            resource.scheme != "https"
            or issuer.scheme != "https"
            or not _NODE_DNS.fullmatch(resource.hostname or "")
            or resource.hostname != issuer.hostname
            or resource.path != "/mcp"
            or issuer.path not in ("", "/")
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
    def node(self) -> TailscaleNode:
        """Share the same node plan with setup before deployment identity exists."""
        return TailscaleNode(
            state_dir=self.cwd,
            generation=self.generation,
            cli_path=self.cli_path,
            daemon_path=self.daemon_path,
        )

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
        return self.node.local_api_socket

    @property
    def daemon_argv(self) -> tuple[str, ...]:
        """Start only this profile's userspace daemon after backend validation."""
        return self.node.daemon_argv

    def _cli(self, *args: str) -> tuple[str, ...]:
        return (*self.node.cli_prefix, *args)

    @property
    def status_argv(self) -> tuple[str, ...]:
        """Read actual daemon identity without a login or enablement flow."""
        return self.node.status_argv

    @property
    def serve_status_argv(self) -> tuple[str, ...]:
        """Read the whole persisted ServeConfig, including Funnel permission."""
        return self.node.serve_status_argv

    @property
    def privileged_setup_argvs(self) -> tuple[tuple[str, ...], ...]:
        """Administrator-only setup plans; no sudo invocation or execution."""
        if not isinstance(self.deployment, ProfileDeployment):
            raise ValueError("Public ingress requires a finalized owner deployment.")
        return tuple(
            self._cli("funnel", "--bg", f"--https={port}", target)
            for port, target in self._backends()
        )

    @property
    def private_bootstrap_argvs(self) -> tuple[tuple[str, ...], ...]:
        """Explicit setup phase: clear old routes before private owner enrollment.

        Reset requires the ordinary profile owner; installing Unix forwarding
        requires its administrator. Runtime launches never execute these plans.
        """
        return (
            self._cli("serve", "reset"),
            self._cli(
                "serve", "--bg", f"--https={self.identity_port}", "unix:pocket.sock"
            ),
        )

    def expected_private_bootstrap_config(self) -> dict[str, Any]:
        """Private final-origin forwarding, without any Funnel permission."""
        return {
            "TCP": {str(self.identity_port): {"HTTPS": True}},
            "Web": {
                f"{self.hostname}:{self.identity_port}": {
                    "Handlers": {"/": {"Proxy": "unix:pocket.sock"}}
                }
            },
        }

    def validate_private_bootstrap_config(self, config: Mapping[str, Any]) -> None:
        """Refuse public permission or any extra bootstrap route."""
        self._validate_config(config, self.expected_private_bootstrap_config())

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
        self._validate_config(config, self.expected_serve_config())

    @staticmethod
    def _validate_config(
        config: Mapping[str, Any], expected_config: Mapping[str, Any]
    ) -> None:
        actual = dict(config)
        for key in ("Services", "Foreground", "AllowFunnel"):
            if key in actual and type(actual[key]) is dict and not actual[key]:
                del actual[key]
        try:
            # JSON comparison keeps boolean permissions distinct from numeric 1.
            encoded = json.dumps(actual, sort_keys=True, allow_nan=False)
            expected = json.dumps(expected_config, sort_keys=True, allow_nan=False)
        except (TypeError, ValueError):
            raise ValueError(_CONFIG_ERROR) from None
        if encoded != expected:
            raise ValueError(_CONFIG_ERROR)
