"""Pinned public identity requests over this profile's private Pocket ID socket."""

from __future__ import annotations

import asyncio
import os
import stat
from collections.abc import Callable
from pathlib import Path

import httpx2

from moneybin.config import RemoteMCPConfig
from moneybin.services.remote_access.models import ProfileDeployment
from moneybin.services.remote_access.supervisor import (
    ProfileOwnership,
    ProfileOwnershipError,
)

_ENDPOINTS = frozenset({
    ("GET", b"/.well-known/openid-configuration"),
    ("GET", b"/.well-known/oauth-authorization-server"),
    ("GET", b"/.well-known/jwks.json"),
    ("POST", b"/api/oidc/token"),
})
_STRIP_HEADERS = frozenset({
    "forwarded",
    "x-real-ip",
    "cf-connecting-ip",
    "fly-client-ip",
    "x-appengine-remote-addr",
    "proxy-authorization",
    "proxy-connection",
    "x-api-key",
    "x-http-method-override",
    "x-method-override",
    "x-http-method",
    "x-original-url",
    "x-rewrite-url",
})


class PrivateIdentityTransport(httpx2.AsyncBaseTransport):
    """Own one HTTPX transport without owning the profile or its backend process.

    The HTTP worker runs with its profile as cwd, allowing a short relative UDS
    path on Darwin. Construction never changes the caller's working directory.
    Each HTTP client must receive its own transport and close it before releasing
    profile ownership. The factory seam changes IO only, never validation.
    """

    def __init__(
        self,
        *,
        deployment: ProfileDeployment,
        ownership: ProfileOwnership,
        config: RemoteMCPConfig,
        _transport_factory: Callable[[str], httpx2.AsyncBaseTransport] | None = None,
    ) -> None:
        """Bind the fixed endpoint to an already exclusively owned deployment."""
        if deployment.state_dir != ownership.state_dir:
            raise ProfileOwnershipError("Identity transport profile does not match.")
        self._ownership = ownership
        self._socket = deployment.state_dir / "pocket.sock"
        self._issuer = httpx2.URL(deployment.identity_issuer)
        self._close_timeout = config.metadata_timeout_seconds
        self._closed = False
        self._relative = Path.cwd() == ownership.state_dir
        self._validate_socket()
        socket_path = "pocket.sock" if self._relative else str(self._socket)
        # Darwin's sockaddr_un permits 103 pathname bytes plus the terminator.
        if len(os.fsencode(socket_path)) > 103:
            raise ProfileOwnershipError("Identity worker must run in its profile cwd.")
        self._inner = (
            _transport_factory(socket_path)
            if _transport_factory is not None
            else httpx2.AsyncHTTPTransport(
                uds=socket_path,
                trust_env=False,
                retries=0,
                limits=httpx2.Limits(max_connections=2, max_keepalive_connections=2),
            )
        )

    def _validate_socket(self) -> None:
        if self._relative and Path.cwd() != self._ownership.state_dir:
            raise ProfileOwnershipError("Identity worker cwd changed.")
        # This also verifies live ownership, every directory component, and the
        # previously registered inode; a replacement socket cannot be adopted.
        try:
            self._ownership.record_socket(self._socket)
            info = self._socket.lstat()
        except OSError:
            raise ProfileOwnershipError(
                "Private identity socket is unavailable."
            ) from None
        if (
            not stat.S_ISSOCK(info.st_mode)
            or info.st_uid != os.geteuid()
            or stat.S_IMODE(info.st_mode) != 0o600
        ):
            raise ProfileOwnershipError("Private identity socket is not private.")

    async def handle_async_request(self, request: httpx2.Request) -> httpx2.Response:
        """Admit only fixed issuer routes and retain public response metadata."""
        if self._closed:
            raise httpx2.TransportError("Private identity transport is closed.")
        if (
            request.url.scheme != "https"
            or request.url.netloc != self._issuer.netloc
            or request.url.userinfo
            or request.url.fragment
            or (request.method, request.url.raw_path) not in _ENDPOINTS
        ):
            raise httpx2.TransportError("Private identity request is not approved.")
        self._validate_socket()
        headers = httpx2.Headers([
            (name, value)
            for name, value in request.headers.raw
            if name.decode("ascii").lower() not in _STRIP_HEADERS
            and not name.lower().startswith((b"x-forwarded-", b"tailscale-"))
        ])
        headers["host"] = self._issuer.netloc.decode("ascii")
        private_request = httpx2.Request(
            request.method,
            request.url.copy_with(scheme="http"),
            headers=headers,
            stream=request.stream,
            extensions=request.extensions,
        )
        response = await self._inner.handle_async_request(private_request)
        response.request = request
        if response.is_redirect:
            try:
                async with asyncio.timeout(self._close_timeout):
                    await response.aclose()
            except TimeoutError:
                raise httpx2.TransportError(
                    "Private identity cleanup deadline exceeded."
                ) from None
            raise httpx2.TransportError("Private identity redirects are not approved.")
        return response

    async def aclose(self) -> None:
        """Close only this transport under the configured finite cleanup bound."""
        if self._closed:
            return
        self._closed = True
        try:
            async with asyncio.timeout(self._close_timeout):
                await self._inner.aclose()
        except TimeoutError:
            raise httpx2.TransportError(
                "Private identity cleanup deadline exceeded."
            ) from None
