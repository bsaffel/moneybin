"""Only an owned child may serve synthetic HTTP on the private MCP socket."""

from __future__ import annotations

import subprocess  # noqa: S404  # synthetic child isolates its working directory
import sys
from pathlib import Path

import pytest
from starlette.types import Receive, Scope, Send

from moneybin.config import RemoteMCPConfig
from moneybin.services.remote_access.supervisor import (
    ProfileOwnership,
    ProfileOwnershipError,
)
from tests.moneybin.test_mcp.remote.test_state import make_deployment


async def unused_app(scope: Scope, receive: Receive, send: Send) -> None:
    raise AssertionError("Constructor must not run the app")


def test_http_server_factory_requires_matching_live_ownership(tmp_path: Path) -> None:
    from moneybin.mcp.remote.http_server import create_http_server

    deployment = make_deployment(tmp_path)
    with ProfileOwnership(deployment.state_dir) as owner:
        server = create_http_server(unused_app, deployment, RemoteMCPConfig(), owner)
        assert not server.started
        assert not (deployment.state_dir / "mcp.sock").exists()
        settings = server.config
        assert settings.uds == "mcp.sock"
        assert settings.host is None and settings.port == 0 and settings.fd is None
        assert settings.limit_concurrency == 9 and settings.backlog == 8
        assert settings.timeout_keep_alive == 5
        assert settings.timeout_graceful_shutdown == 5
        assert settings.h11_max_incomplete_event_size == 16384
        assert settings.http == "h11" and settings.ws == "none"
        assert not settings.proxy_headers and not settings.forwarded_allow_ips
        assert not settings.access_log and settings.log_config is None
        with ProfileOwnership(tmp_path / "other") as wrong:
            with pytest.raises(ProfileOwnershipError):
                create_http_server(unused_app, deployment, RemoteMCPConfig(), wrong)
    with pytest.raises(ProfileOwnershipError):
        create_http_server(unused_app, deployment, RemoteMCPConfig(), owner)


async def test_http_server_refuses_parent_cwd_without_changing_it(
    tmp_path: Path,
) -> None:
    from moneybin.mcp.remote.http_server import create_http_server

    deployment = make_deployment(tmp_path)
    cwd = Path.cwd()
    with ProfileOwnership(deployment.state_dir) as owner:
        server = create_http_server(unused_app, deployment, RemoteMCPConfig(), owner)
        with pytest.raises(ProfileOwnershipError, match="working directory"):
            await server.serve()
        assert Path.cwd() == cwd
        assert not (deployment.state_dir / "mcp.sock").exists()


_SYNTHETIC_UDS = r"""
import asyncio
import stat
import sys
from pathlib import Path
from typing import cast
import httpx2
from fastmcp import FastMCP
from moneybin.config import RemoteMCPConfig
from moneybin.mcp.remote.app import RemoteApp
from moneybin.mcp.remote.authority import RemoteAuthority
from moneybin.mcp.remote.http_server import create_http_server
from moneybin.mcp.remote.limits import RemoteLimits
from moneybin.services.remote_access.models import ProfileDeployment
from moneybin.services.remote_access.supervisor import ProfileOwnership

async def main():
    deployment = ProfileDeployment(profile_id="synthetic", resource_url="https://mcp.example.test/mcp", identity_issuer="https://id.example.test", owner_subject="synthetic", state_dir=Path.cwd())
    maximum = int(sys.argv[1])
    config = RemoteMCPConfig(max_http_concurrency=maximum)
    app = RemoteApp(FastMCP("synthetic"), config, cast(RemoteAuthority, object()), deployment, RemoteLimits(config))
    original = app._app
    entered = asyncio.Queue()
    release = asyncio.Event()
    calls = 0
    peak = 0
    current = 0
    async def expensive_auth(scope, receive, send):
        nonlocal calls, peak, current
        if scope["type"] != "http":
            return await original(scope, receive, send)
        calls += 1
        current += 1
        peak = max(peak, current)
        entered.put_nowait(None)
        try:
            await release.wait()
            assert scope["scheme"] == "http"
            await send({"type":"http.response.start", "status":200, "headers":[]})
            await send({"type":"http.response.body", "body":b"synthetic"})
        finally:
            current -= 1
    app._app = expensive_auth
    with ProfileOwnership(deployment.state_dir) as owner:
        server = create_http_server(app, deployment, config, owner)
        running = asyncio.create_task(server.serve())
        requests = []
        try:
            async with asyncio.timeout(5):
                while not server.started:
                    if running.done():
                        await running
                    await asyncio.sleep(.005)
            assert stat.S_IMODE(Path("mcp.sock").stat().st_mode) == 0o600
            async with httpx2.AsyncClient(transport=httpx2.AsyncHTTPTransport(uds="mcp.sock"), base_url="http://synthetic", timeout=3) as client:
                release.set()
                healthy = await client.get("/verify")
                assert healthy.status_code == 200
                await asyncio.wait_for(entered.get(), 2)
                release.clear()
                calls = peak = 0
                for _ in range(maximum):
                    requests.append(asyncio.create_task(client.get("/verify", headers={"x-forwarded-proto":"https"})))
                    await asyncio.wait_for(entered.get(), 2)
                denied = await client.get("/verify")
                assert denied.status_code == 503
                assert calls == maximum and peak == maximum
                release.set()
                assert all(response.status_code == 200 for response in await asyncio.gather(*requests))
        finally:
            release.set()
            await asyncio.gather(*requests, return_exceptions=True)
            server.should_exit = True
            await asyncio.wait_for(running, 6)
    assert not Path("mcp.sock").exists()

asyncio.run(main())
"""


@pytest.mark.parametrize("maximum", [1, 8])
def test_real_uds_limits_work_before_expensive_auth_and_cleans_owned_socket(
    tmp_path: Path,
    maximum: int,
) -> None:
    result = subprocess.run(  # noqa: S603  # fixed synthetic program; no native/profile data
        [sys.executable, "-c", _SYNTHETIC_UDS, str(maximum)],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=20,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout == ""


def test_signal_hook_denies_before_uvicorn_starts_graceful_exit(tmp_path: Path) -> None:
    import signal

    from moneybin.mcp.remote.http_server import create_http_server

    deployment = make_deployment(tmp_path)
    observations: list[bool] = []
    with ProfileOwnership(deployment.state_dir) as owner:
        server = create_http_server(
            unused_app,
            deployment,
            RemoteMCPConfig(),
            owner,
            on_exit=lambda: observations.append(server.should_exit),
        )
        server.handle_exit(signal.SIGTERM, None)
        assert observations == [False]
        assert server.should_exit
