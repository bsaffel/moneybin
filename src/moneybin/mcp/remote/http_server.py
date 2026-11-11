"""Unserved, owned Uvicorn configuration for the private MCP backend socket."""

from __future__ import annotations

import os
import socket
from collections.abc import Callable
from pathlib import Path
from types import FrameType

import uvicorn
from starlette.types import ASGIApp

from moneybin.config import RemoteMCPConfig
from moneybin.services.remote_access.models import ProfileDeployment
from moneybin.services.remote_access.supervisor import (
    ProfileOwnership,
    ProfileOwnershipError,
)


class _OwnedHTTPServer(uvicorn.Server):
    def __init__(
        self,
        config: uvicorn.Config,
        ownership: ProfileOwnership,
        on_exit: Callable[[], None] | None,
    ) -> None:
        super().__init__(config)
        self._ownership = ownership
        self._on_exit = on_exit

    def handle_exit(self, sig: int, frame: FrameType | None) -> None:
        """Withdraw authority synchronously before Uvicorn drains any response."""
        try:
            if self._on_exit is not None:
                self._on_exit()
        finally:
            super().handle_exit(sig, frame)

    async def startup(self, sockets: list[socket.socket] | None = None) -> None:
        """Bind only in the owned child cwd; never change the stdio parent's cwd."""
        if Path.cwd() != self._ownership.state_dir:
            raise ProfileOwnershipError(
                "HTTP child requires its owned state working directory."
            )
        if sockets is not None or self.config.uds != "mcp.sock":
            raise ProfileOwnershipError("HTTP requires the private MCP socket.")
        path = self._ownership.backend_path("mcp.sock")
        await super().startup()
        try:
            os.chmod(path, 0o600)
            self._ownership.record_socket(path)
        except BaseException:
            await self.shutdown()
            raise


def create_http_server(
    app: ASGIApp,
    deployment: ProfileDeployment,
    config: RemoteMCPConfig,
    ownership: ProfileOwnership,
    *,
    on_exit: Callable[[], None] | None = None,
) -> uvicorn.Server:
    """Construct without serving; its owned child explicitly awaits ``serve``."""
    if (
        type(ownership) is not ProfileOwnership
        or ownership.state_dir != deployment.state_dir
    ):
        raise ProfileOwnershipError("HTTP ownership does not match its deployment.")
    ownership.backend_path("mcp.sock")
    # Uvicorn bounds admitted work after headers, not pre-header connections or
    # the number of its own 503 tasks. RemoteApp separately bounds body/auth work.
    settings = uvicorn.Config(
        app,
        host=None,  # pyright: ignore[reportArgumentType]  # UDS only; no TCP address
        port=0,
        uds="mcp.sock",  # relative child cwd avoids Darwin's 104-byte UDS limit
        loop="asyncio",
        http="h11",
        ws="none",
        lifespan="on",
        interface="asgi3",
        workers=1,
        proxy_headers=False,
        forwarded_allow_ips="",
        access_log=False,
        log_config=None,
        log_level="critical",
        server_header=False,
        date_header=False,
        # Uvicorn 0.53 counts the current connection in its >= threshold.
        # RemoteApp retains the exact configured ASGI body/auth admission cap.
        limit_concurrency=config.max_http_concurrency + 1,
        backlog=8,
        timeout_keep_alive=5,
        timeout_graceful_shutdown=config.stop_grace_seconds,  # pyright: ignore[reportArgumentType]  # Uvicorn accepts finite float seconds at runtime
        h11_max_incomplete_event_size=16384,
    )
    return _OwnedHTTPServer(settings, ownership, on_exit)
