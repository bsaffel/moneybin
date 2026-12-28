"""Private identity requests preserve public identity over an owned Unix socket."""

from __future__ import annotations

import asyncio
import os
import socket
import subprocess  # noqa: S404  # Isolated synthetic UDS fixture only.
import sys
import tempfile
from collections.abc import Generator
from pathlib import Path

import httpx2
import pytest
import uvicorn
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route

from moneybin.config import RemoteMCPConfig
from moneybin.services.remote_access.models import ProfileDeployment
from moneybin.services.remote_access.supervisor import (
    ProfileOwnership,
    ProfileOwnershipError,
)

# This module also runs by path in a child without the tests package.
SOCKET_ROOT = Path("/tmp").resolve()  # noqa: S108  # private TemporaryDirectory parent

ISSUER = "https://node-a.tail123.ts.net:8443"
DISCOVERY = ISSUER + "/.well-known/openid-configuration"
JWKS = ISSUER + "/.well-known/jwks.json"
TOKEN = ISSUER + "/api/oidc/token"
pytestmark = pytest.mark.unit


def _deployment(path: Path) -> ProfileDeployment:
    return ProfileDeployment(
        profile_id="synthetic-a",
        resource_url="https://node-a.tail123.ts.net/mcp",
        identity_issuer=ISSUER,
        owner_subject="synthetic-owner",
        state_dir=path,
    )


@pytest.fixture
def owned_socket() -> Generator[tuple[ProfileDeployment, ProfileOwnership], None, None]:
    with tempfile.TemporaryDirectory(prefix="mb32-id-", dir=SOCKET_ROOT) as root:
        deployment = _deployment(Path(root) / "a")
        with ProfileOwnership(deployment.state_dir) as owner:
            with socket.socket(socket.AF_UNIX) as listener:
                listener.bind(str(deployment.state_dir / "pocket.sock"))
                (deployment.state_dir / "pocket.sock").chmod(0o600)
                yield deployment, owner


async def test_public_identity_and_token_body_survive_private_routing(
    owned_socket: tuple[ProfileDeployment, ProfileOwnership],
) -> None:
    from moneybin.mcp.remote.identity_transport import PrivateIdentityTransport

    deployment, owner = owned_socket
    requests: list[httpx2.Request] = []

    async def backend(request: httpx2.Request) -> httpx2.Response:
        requests.append(request)
        return httpx2.Response(200, json={"issuer": ISSUER})

    transport = PrivateIdentityTransport(
        deployment=deployment,
        ownership=owner,
        config=RemoteMCPConfig(),
        _transport_factory=lambda _: httpx2.MockTransport(backend),
    )
    original_cwd = Path.cwd()
    async with httpx2.AsyncClient(transport=transport, trust_env=False) as client:
        response = await client.post(
            TOKEN,
            content=b"grant_type=authorization_code&code=synthetic",
            headers={
                "Host": "foreign.test",
                "Authorization": "Basic synthetic-credential",
                "Forwarded": "host=foreign.test;proto=http",
                "X-Forwarded-Host": "foreign.test",
                "X-Forwarded-Proto": "http",
                "X-Real-IP": "198.51.100.1",
                "Tailscale-User-Login": "synthetic",
                "Proxy-Authorization": "Basic ambient-proxy",
                "X-Original-URL": "/api/users",
                "X-HTTP-Method-Override": "DELETE",
                "X-API-Key": "ambient-bootstrap-key",
            },
        )
        assert str(response.request.url) == TOKEN
        assert response.json() == {"issuer": ISSUER}
    assert Path.cwd() == original_cwd
    assert len(requests) == 1
    request = requests[0]
    assert str(request.url) == "http://node-a.tail123.ts.net:8443/api/oidc/token"
    assert request.headers["host"] == "node-a.tail123.ts.net:8443"
    assert request.headers["authorization"] == "Basic synthetic-credential"
    assert await request.aread() == b"grant_type=authorization_code&code=synthetic"
    assert not any(
        name in request.headers
        for name in (
            "forwarded",
            "x-forwarded-host",
            "x-forwarded-proto",
            "x-real-ip",
            "tailscale-user-login",
            "proxy-authorization",
            "x-original-url",
            "x-http-method-override",
            "x-api-key",
        )
    )


@pytest.mark.parametrize(
    ("method", "url"),
    [
        ("GET", "https://foreign.test/.well-known/jwks.json"),
        ("GET", "http://node-a.tail123.ts.net:8443/.well-known/jwks.json"),
        ("GET", "https://node-a.tail123.ts.net/.well-known/jwks.json"),
        ("GET", ISSUER + "/api/users"),
        ("GET", JWKS + "?target=other"),
        ("GET", JWKS + "#fragment"),
        ("GET", ISSUER + "/.well-known/%6awks.json"),
        ("GET", TOKEN),
        ("POST", JWKS),
        ("DELETE", TOKEN),
        (
            "GET",
            "https://user:password@node-a.tail123.ts.net:8443/.well-known/jwks.json",
        ),
        ("GET", ISSUER + "/https://foreign.test/.well-known/jwks.json"),
    ],
)
async def test_unapproved_identity_requests_never_reach_backend(
    owned_socket: tuple[ProfileDeployment, ProfileOwnership], method: str, url: str
) -> None:
    from moneybin.mcp.remote.identity_transport import PrivateIdentityTransport

    deployment, owner = owned_socket

    def forbidden(_: httpx2.Request) -> httpx2.Response:
        pytest.fail("Unapproved request reached private identity backend")

    transport = PrivateIdentityTransport(
        deployment=deployment,
        ownership=owner,
        config=RemoteMCPConfig(),
        _transport_factory=lambda _: httpx2.MockTransport(forbidden),
    )
    async with httpx2.AsyncClient(transport=transport, trust_env=False) as client:
        with pytest.raises(httpx2.HTTPError):
            await client.request(method, url)


@pytest.mark.parametrize("replacement", ["file", "symlink", "public", "missing"])
def test_socket_validation_cannot_be_disabled_by_test_factory(
    owned_socket: tuple[ProfileDeployment, ProfileOwnership], replacement: str
) -> None:
    from moneybin.mcp.remote.identity_transport import PrivateIdentityTransport

    deployment, owner = owned_socket
    path = deployment.state_dir / "pocket.sock"
    if replacement == "public":
        path.chmod(0o666)
    else:
        path.unlink()
        if replacement == "file":
            path.touch(mode=0o600)
        elif replacement == "symlink":
            path.symlink_to(deployment.state_dir / "foreign.sock")
    with pytest.raises(ProfileOwnershipError):
        PrivateIdentityTransport(
            deployment=deployment,
            ownership=owner,
            config=RemoteMCPConfig(),
            _transport_factory=lambda _: pytest.fail("Invalid socket reached factory"),
        )


def test_foreign_profile_ownership_is_rejected(
    owned_socket: tuple[ProfileDeployment, ProfileOwnership],
) -> None:
    from moneybin.mcp.remote.identity_transport import PrivateIdentityTransport

    deployment, owner = owned_socket
    foreign = deployment.model_copy(
        update={"state_dir": deployment.state_dir / "other"}
    )
    with pytest.raises(ProfileOwnershipError):
        PrivateIdentityTransport(
            deployment=foreign,
            ownership=owner,
            config=RemoteMCPConfig(),
        )


@pytest.mark.parametrize("change", ["socket", "directory", "owner-close"])
async def test_ownership_is_revalidated_before_each_request(
    owned_socket: tuple[ProfileDeployment, ProfileOwnership], change: str
) -> None:
    from moneybin.mcp.remote.identity_transport import PrivateIdentityTransport

    deployment, owner = owned_socket
    transport = PrivateIdentityTransport(
        deployment=deployment,
        ownership=owner,
        config=RemoteMCPConfig(),
        _transport_factory=lambda _: httpx2.MockTransport(
            lambda _: pytest.fail("Changed ownership reached backend")
        ),
    )
    replacement: socket.socket | None = None
    moved = deployment.state_dir.with_name("moved")
    try:
        if change == "socket":
            path = deployment.state_dir / "pocket.sock"
            path.unlink()
            replacement = socket.socket(socket.AF_UNIX)
            replacement.bind(str(path))
            path.chmod(0o600)
        elif change == "directory":
            deployment.state_dir.rename(moved)
            deployment.state_dir.symlink_to(moved, target_is_directory=True)
        else:
            owner.close()
        async with httpx2.AsyncClient(transport=transport, trust_env=False) as client:
            with pytest.raises(ProfileOwnershipError):
                await client.get(JWKS)
    finally:
        if replacement is not None:
            replacement.close()
        if change == "directory":
            deployment.state_dir.unlink()
            moved.rename(deployment.state_dir)


async def test_redirect_is_rejected_even_with_client_redirects_enabled(
    owned_socket: tuple[ProfileDeployment, ProfileOwnership],
) -> None:
    from moneybin.mcp.remote.identity_transport import PrivateIdentityTransport

    deployment, owner = owned_socket
    calls: list[str] = []

    def redirect(request: httpx2.Request) -> httpx2.Response:
        calls.append(str(request.url))
        return httpx2.Response(302, headers={"location": JWKS})

    transport = PrivateIdentityTransport(
        deployment=deployment,
        ownership=owner,
        config=RemoteMCPConfig(),
        _transport_factory=lambda _: httpx2.MockTransport(redirect),
    )
    async with httpx2.AsyncClient(transport=transport, follow_redirects=True) as client:
        with pytest.raises(httpx2.HTTPError):
            await client.get(DISCOVERY)
    assert calls == [
        "http://node-a.tail123.ts.net:8443/.well-known/openid-configuration"
    ]


async def test_owned_close_is_bounded_and_transport_cannot_be_reused(
    owned_socket: tuple[ProfileDeployment, ProfileOwnership],
) -> None:
    from moneybin.mcp.remote.identity_transport import PrivateIdentityTransport

    deployment, owner = owned_socket
    closed = asyncio.Event()

    class HangingClose(httpx2.MockTransport):
        async def aclose(self) -> None:
            closed.set()
            await asyncio.Event().wait()

    transport = PrivateIdentityTransport(
        deployment=deployment,
        ownership=owner,
        config=RemoteMCPConfig(metadata_timeout_seconds=0.02),
        _transport_factory=lambda _: HangingClose(lambda _: httpx2.Response(200)),
    )
    before = asyncio.all_tasks()
    async with asyncio.timeout(0.3):
        with pytest.raises(httpx2.HTTPError):
            await transport.aclose()
        await transport.aclose()
    assert closed.is_set()
    assert asyncio.all_tasks() == before
    with pytest.raises(httpx2.HTTPError):
        await transport.handle_async_request(httpx2.Request("GET", JWKS))


async def _real_socket_roundtrip(state_dir: Path) -> None:
    from moneybin.mcp.remote.identity_transport import PrivateIdentityTransport
    from moneybin.mcp.remote.metadata import BoundedMetadataClient

    async def identity(request: Request) -> JSONResponse:
        if request.url.path == "/api/oidc/token":
            return JSONResponse({
                "host": request.headers["host"],
                "body": (await request.body()).decode(),
            })
        return JSONResponse({"issuer": ISSUER, "host": request.headers["host"]})

    app = Starlette(
        routes=[
            Route("/.well-known/openid-configuration", identity),
            Route("/api/oidc/token", identity, methods=["POST"]),
        ]
    )
    deployment = _deployment(state_dir)
    original_cwd = Path.cwd()
    with (
        ProfileOwnership(state_dir) as owner,
        socket.socket(socket.AF_UNIX) as listener,
    ):
        # Relative bind mirrors Pocket ID's child cwd without touching parent cwd.
        path = (
            "pocket.sock"
            if original_cwd == state_dir
            else str(state_dir / "pocket.sock")
        )
        listener.bind(path)
        (state_dir / "pocket.sock").chmod(0o600)
        server = uvicorn.Server(
            uvicorn.Config(
                app,
                lifespan="off",
                log_config=None,
                access_log=False,
            )
        )
        running = asyncio.create_task(server.serve(sockets=[listener]))
        try:
            async with asyncio.timeout(3):
                while not server.started:
                    if running.done():
                        await running
                        pytest.fail("Synthetic UDS server did not start")
                    await asyncio.sleep(0.005)
            async with BoundedMetadataClient(
                allowed_urls=[DISCOVERY],
                config=RemoteMCPConfig(),
                transport=PrivateIdentityTransport(
                    deployment=deployment,
                    ownership=owner,
                    config=RemoteMCPConfig(),
                ),
            ) as client:
                response = await client.get(DISCOVERY)
                assert response.json() == {
                    "issuer": ISSUER,
                    "host": "node-a.tail123.ts.net:8443",
                }
                assert str(response.request.url) == DISCOVERY
            async with httpx2.AsyncClient(
                transport=PrivateIdentityTransport(
                    deployment=deployment,
                    ownership=owner,
                    config=RemoteMCPConfig(),
                ),
                trust_env=False,
            ) as client:
                response = await client.post(TOKEN, content=b"code=synthetic")
                assert response.json() == {
                    "host": "node-a.tail123.ts.net:8443",
                    "body": "code=synthetic",
                }
                assert str(response.request.url) == TOKEN
            assert Path.cwd() == original_cwd
        finally:
            server.should_exit = True
            async with asyncio.timeout(3):
                await running


async def test_real_httpx_unix_transport_keeps_public_metadata_identity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("HTTPS_PROXY", "http://unreachable.invalid:1")
    monkeypatch.setenv("ALL_PROXY", "http://unreachable.invalid:1")
    with tempfile.TemporaryDirectory(prefix="mb32-id-real-", dir=SOCKET_ROOT) as root:
        await _real_socket_roundtrip(Path(root) / "a")


def test_child_cwd_supports_darwin_long_profile_paths_without_parent_chdir() -> None:
    original_cwd = Path.cwd()
    with tempfile.TemporaryDirectory(prefix="mb32-id-long-", dir=SOCKET_ROOT) as root:
        state = Path(root) / ("profile-" + "a" * 100)
        state.mkdir(mode=0o700)
        assert len(os.fsencode(state / "pocket.sock")) > 103
        code = (
            "import asyncio,pathlib,runpy,sys; "
            "suite=runpy.run_path(sys.argv[1]); "
            "asyncio.run(suite['_real_socket_roundtrip'](pathlib.Path.cwd()))"
        )
        result = subprocess.run(  # noqa: S603  # Literal code, owned cwd and test path.
            [sys.executable, "-c", code, str(Path(__file__).resolve())],
            cwd=state,
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        assert result.returncode == 0, result.stderr
    assert Path.cwd() == original_cwd
