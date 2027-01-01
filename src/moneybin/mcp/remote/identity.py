"""Pure Pocket ID environment and Caddy 2.11.9 plans for private backends."""

from __future__ import annotations

import json
import re
import subprocess  # noqa: S404  # DEVNULL only; this module executes no processes.
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from pydantic import SecretStr

from moneybin.mcp.remote.ingress import TailscaleIngress
from moneybin.services.remote_access.identity_setup import pocket_bootstrap
from moneybin.services.remote_access.models import ProfileBootstrap
from moneybin.services.remote_access.pocket import (
    POCKET_APPEARANCE,
    POCKET_BRANDING_FILES,
)

_UUID = r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}"
_ASSET = re.compile(r"/_app/immutable/[A-Za-z0-9._/-]{1,480}\Z")
_GET = frozenset({
    "/",
    "/login",
    "/logout",
    "/authorize",
    "/interaction",
    "/interaction/error",
    "/.well-known/openid-configuration",
    "/.well-known/oauth-authorization-server",
    "/.well-known/jwks.json",
    "/api/application-configuration",
    "/api/users/me",
    "/api/webauthn/login/start",
    "/api/application-images/background",
    "/api/application-assets/logo",
    "/api/application-assets/favicon",
    "/fonts/Gloock-Regular.woff",
    "/app.webmanifest",
    "/img/static-logo-512.png",
    "/img/static-logo-rounded-512.png",
    "/img/static-logo.svg",
})
_POST = frozenset({
    "/authorize",
    "/api/oidc/token",
    "/api/webauthn/login/finish",
    "/api/webauthn/reauthenticate",
    "/api/webauthn/logout",
})
_OVERRIDES = (
    "X-Http-Method-Override",
    "X-Method-Override",
    "X-Http-Method",
    "X-Original-Url",
    "X-Rewrite-Url",
)
_STRIP = (
    "Forwarded",
    "X-Forwarded-*",
    "X-Real-IP",
    "CF-Connecting-IP",
    "Fly-Client-IP",
    "X-Appengine-Remote-Addr",
    "Tailscale-*",
    "X-API-Key",
)


@dataclass(frozen=True, kw_only=True)
class NativeIdentityRecipe:
    """Build plans only; the supervisor owns paths, processes, and bootstrap.

    The caller supplies the verified release's finite immutable asset inventory,
    an allocated actor port, and exclusively owned private ``cwd``. Both native
    processes must use ``output_stdio``; error logs can contain OAuth secrets.
    Environment mappings replace ambient provider configuration rather than
    being merged with arbitrary inherited Pocket ID or telemetry settings.
    """

    ingress: TailscaleIngress
    pocket_path: Path
    caddy_path: Path
    actor_port: int
    static_assets: tuple[str, ...]

    def __post_init__(self) -> None:
        """Validate native paths and the exact admitted static asset inventory."""
        deployment = self.ingress.deployment
        if isinstance(deployment, ProfileBootstrap):
            object.__setattr__(
                self,
                "ingress",
                replace(self.ingress, deployment=pocket_bootstrap(deployment)),
            )
        elif deployment.identity_issuer.endswith("/"):
            raise ValueError("This Pocket ID connection requires fresh setup.")
        for path in (self.pocket_path, self.caddy_path):
            if (
                not path.is_absolute()
                or ".." in path.parts
                or "\x00" in str(path)
                or not path.name
            ):
                raise ValueError("Explicit absolute identity binaries required.")
        if type(self.actor_port) is not int or not 1024 <= self.actor_port <= 65535:
            raise ValueError("An allocated private actor port is required.")
        self.validate_assets(self.static_assets)

    @staticmethod
    def validate_assets(assets: tuple[str, ...]) -> None:
        """Require a finite, unambiguous list of static release paths."""
        if type(assets) is not tuple or not assets or len(assets) > 1500:
            raise ValueError("The admitted release asset inventory is required.")
        seen: set[str] = set()
        for asset in assets:
            if (
                type(asset) is not str
                or asset in seen
                or not _ASSET.fullmatch(asset)
                or any(part in ("", ".", "..") for part in asset.split("/")[1:])
            ):
                raise ValueError("Only canonical release asset names are allowed.")
            seen.add(asset)

    @property
    def cwd(self) -> Path:
        """Private profile directory shared by these short Unix socket paths."""
        return self.ingress.cwd

    @property
    def pocket_argv(self) -> tuple[str, ...]:
        """Launch the admitted native provider without command-line secrets."""
        return (str(self.pocket_path),)

    @property
    def output_stdio(self) -> tuple[int, int]:
        """Discard third-party stdout and stderr instead of forwarding auth data."""
        return subprocess.DEVNULL, subprocess.DEVNULL

    @staticmethod
    def _secret(value: SecretStr) -> str:
        plaintext = value.get_secret_value()
        if len(plaintext.encode()) < 16 or "\x00" in plaintext:
            raise ValueError("A valid native identity secret is required.")
        return plaintext

    def pocket_environment(self, encryption_key: SecretStr) -> dict[str, str]:
        """Pocket ID 3.2.0 environment; no ordinary provisioning API credential."""
        branding = Path(__file__).with_name("branding")
        return {
            "APP_ENV": "production",
            "APP_NAME": "MoneyBin",
            "APPEARANCE": json.dumps(POCKET_APPEARANCE),
            **{
                key: str(branding / name) for key, name in POCKET_BRANDING_FILES.items()
            },
            "APP_URL": self.ingress.deployment.identity_issuer,
            "ENCRYPTION_KEY": self._secret(encryption_key),
            "UNIX_SOCKET": "pocket.sock",
            "UNIX_SOCKET_MODE": "0600",
            "DB_CONNECTION_STRING": "identity-data",
            "CACHE_PATH": "identity-data/cache",
            "UPLOAD_PATH": "identity-data/uploads",
            "HOST": "127.0.0.1",
            "CLUSTER_ADDRESS": "127.0.0.1",
            "CLUSTER_PORT": str(self.actor_port),
            "FRANCIS_RUNTIME_ADDRESS": "embedded",
            "HA_ENABLED": "false",
            # Gin only supports IP/CIDR proxy trust; the UDS peer has no IP.
            "TRUST_PROXY": "false",
            "ANALYTICS_DISABLED": "true",
            "VERSION_CHECK_DISABLED": "true",
            "ICON_LIBRARY_URL": "disabled",
            "UI_CONFIG_DISABLED": "true",
            "ALLOW_USER_SIGNUPS": "disabled",
            "WEBAUTHN_USER_VERIFICATION": "required",
            "ALLOW_INSECURE_CALLBACK_URLS": "false",
            "LOG_LEVEL": "error",
            "LOG_JSON": "true",
        }

    def private_bootstrap_environment(
        self, encryption_key: SecretStr, bootstrap_api_key: SecretStr
    ) -> dict[str, str]:
        """Explicit private provisioning mode; public routes remain unchanged."""
        return {
            **self.pocket_environment(encryption_key),
            "STATIC_API_KEY": self._secret(bootstrap_api_key),
        }

    @property
    def caddy_environment(self) -> dict[str, str]:
        """Keep native proxy state inside the explicitly owned profile."""
        return {
            "XDG_DATA_HOME": str(self.cwd / "identity-data" / "caddy-data"),
            "XDG_CONFIG_HOME": str(self.cwd / "identity-data" / "caddy-config"),
        }

    def caddy_argv(self, config_path: Path) -> tuple[str, ...]:
        """Run only a profile-local JSON config with Caddy's admin API disabled."""
        if (
            not config_path.is_absolute()
            or ".." in config_path.parts
            or config_path.parent != self.cwd
            or "\x00" in str(config_path)
        ):
            raise ValueError("A private profile-local Caddy configuration is required.")
        return (str(self.caddy_path), "run", "--config", str(config_path))

    def caddy_config(self) -> dict[str, Any]:
        """Default-deny raw method/URI policy in maintained Caddy JSON format."""
        authority = urlsplit(self.ingress.deployment.identity_issuer).netloc

        def deny(code: int, matcher: dict[str, Any] | None = None) -> dict[str, Any]:
            route: dict[str, Any] = {
                "handle": [
                    {
                        "handler": "static_response",
                        "status_code": code,
                        "body": "Denied",
                    }
                ],
                "terminal": True,
            }
            if matcher is not None:
                route["match"] = [matcher]
            return route

        routes = [
            deny(
                421,
                {"expression": f"{{http.request.hostport}} != '{authority}'"},
            ),
            deny(
                400,
                {
                    "expression": "!{http.request.header.Connection}.matches(r'(?i)^(|close|keep-alive)$')"
                },
            ),
            *(deny(405, {"header": {header: ["*"]}}) for header in _OVERRIDES),
            {"handle": [{"handler": "headers", "request": {"delete": list(_STRIP)}}]},
        ]
        for method, paths, family in (
            (
                "GET",
                _GET | frozenset(self.static_assets),
                f"/api/oidc/interactions/{_UUID}",
            ),
            ("POST", _POST, f"/api/oidc/interactions/{_UUID}/complete"),
            ("HEAD", frozenset({"/api/application-images/background"}), None),
        ):
            alternatives = [re.escape(path) for path in sorted(paths)]
            if family is not None:
                alternatives.append(family)
            pattern = "^(" + "|".join(alternatives) + r")(\?.*)?$"
            expression = (
                f"{{http.request.orig_method}} == '{method}' && "
                f"{{http.request.orig_uri}}.matches(r'{pattern}')"
            )
            routes.append({
                "match": [{"expression": expression}],
                "handle": [
                    {
                        "handler": "reverse_proxy",
                        "upstreams": [{"dial": "unix/pocket.sock"}],
                        "headers": {
                            "request": {
                                "set": {
                                    "Host": [authority],
                                    "X-Forwarded-Host": [authority],
                                    "X-Forwarded-Proto": ["https"],
                                }
                            },
                            "response": {"set": {"Referrer-Policy": ["no-referrer"]}},
                        },
                    }
                ],
                "terminal": True,
            })
        routes.append(deny(404))
        return {
            "admin": {"disabled": True, "config": {"persist": False}},
            "logging": {"logs": {"default": {"writer": {"output": "discard"}}}},
            "apps": {
                "http": {
                    "servers": {
                        "identity": {
                            "listen": ["unix/identity.sock|0600"],
                            "automatic_https": {"disable": True},
                            "routes": routes,
                        }
                    }
                }
            },
        }
