"""A concrete worker composes private identity, authority and HTTP without DB IO."""

from __future__ import annotations

import asyncio
import os
import time
from pathlib import Path

import pytest
from pydantic import ValidationError

from moneybin.config import DatabaseConfig, MCPConfig, MoneyBinSettings, RemoteMCPConfig
from moneybin.services.remote_access.models import ProfileDeployment
from moneybin.services.remote_access.supervisor import ProfileOwnership
from tests.moneybin.test_mcp.remote.test_state import MemorySecrets


def make_spec(tmp_path: Path) -> object:
    from moneybin.mcp.remote.worker import WorkerSpec

    deployment = ProfileDeployment(
        profile_id="synthetic-worker",
        resource_url="https://mcp.example.test/mcp",
        identity_issuer="https://id.example.test",
        owner_subject="synthetic-owner",
        state_dir=tmp_path / "remote",
    )
    config = RemoteMCPConfig(
        enabled=True,
        resource_url=deployment.resource_url,
        identity_issuer=deployment.identity_issuer,
        owner_subject=deployment.owner_subject,
        state_dir=deployment.state_dir,
        upstream_client_id="synthetic-client",
    )
    return WorkerSpec(
        deployment=deployment,
        config=config,
        database_path=tmp_path / "finance.duckdb",
        approved_redirect_uris=("https://client.example.test/callback",),
    )


def test_worker_spec_requires_complete_matching_pinned_config(tmp_path: Path) -> None:
    from moneybin.mcp.remote.worker import WorkerSpec

    spec = make_spec(tmp_path)
    assert isinstance(spec, WorkerSpec)
    assert WorkerSpec.model_validate_json(spec.model_dump_json(), strict=True) == spec
    with pytest.raises(ValidationError):
        spec.database_path = tmp_path / "other.duckdb"
    values = spec.model_dump()
    for update in (
        {"config": spec.config.model_copy(update={"enabled": False})},
        {"config": spec.config.model_copy(update={"owner_subject": "other"})},
        {"config": spec.config.model_copy(update={"upstream_client_id": None})},
        {"database_path": Path("relative.duckdb")},
        {"approved_redirect_uris": ()},
        {"approved_redirect_uris": ("https://localhost/callback",)},
        {"approved_redirect_uris": ("https://client.example.test/callback",) * 2},
        {"test_factory": "untrusted.module"},
    ):
        with pytest.raises(ValidationError):
            WorkerSpec.model_validate(values | update, strict=True)
    assert not spec.database_path.exists()
    assert not spec.deployment.state_dir.exists()


async def test_worker_waits_for_owner_before_opening_authority(tmp_path: Path) -> None:
    from moneybin.mcp.remote.worker import (
        WorkerSpec,
        WorkerUnavailableError,
        run_worker,
    )

    spec = make_spec(tmp_path)
    assert isinstance(spec, WorkerSpec)
    # model_construct bypasses BaseSettings' filesystem/environment sources.
    settings = MoneyBinSettings.model_construct(
        profile=spec.deployment.profile_id,
        database=DatabaseConfig(path=spec.database_path),
        mcp=MCPConfig(remote=spec.config),
    )
    secrets = MemorySecrets(spec.deployment.profile_id)
    with ProfileOwnership(spec.deployment.state_dir) as owner:
        reader, writer = os.pipe()
        running = asyncio.create_task(
            run_worker(
                spec,
                generation=owner.generation,
                lock_fd=owner.duplicate_lock_fd(),
                owner_fd=reader,
                settings=settings,
                secret_store=secrets,
            )
        )
        await asyncio.sleep(0.05)
        assert not running.done()
        assert not spec.deployment.authority_dir.exists()
        os.close(writer)
        with pytest.raises(
            WorkerUnavailableError, match="^Remote worker is unavailable.$"
        ):
            await running
        assert not secrets.values
        assert not spec.database_path.exists()
        assert not spec.deployment.authority_dir.exists()
        assert not (spec.deployment.state_dir / "mcp.sock").exists()


async def test_control_server_closes_when_socket_registration_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from unittest.mock import AsyncMock, Mock

    from moneybin.mcp.remote import worker

    spec = make_spec(tmp_path)
    assert isinstance(spec, worker.WorkerSpec)
    settings = MoneyBinSettings.model_construct(
        profile=spec.deployment.profile_id,
        database=DatabaseConfig(path=spec.database_path),
        mcp=MCPConfig(remote=spec.config),
    )
    spec.deployment.state_dir.mkdir(mode=0o700)
    monkeypatch.chdir(spec.deployment.state_dir)
    ownership = Mock(state_dir=spec.deployment.state_dir)
    ownership.record_socket.side_effect = OSError("synthetic registration failure")
    monkeypatch.setattr(ProfileOwnership, "borrow", Mock(return_value=ownership))
    monkeypatch.setattr(
        worker, "OwnerLiveness", Mock(return_value=Mock(spec=worker.OwnerLiveness))
    )
    monkeypatch.setattr(worker.RemoteStateStore, "open", AsyncMock())
    monkeypatch.setattr(
        worker,
        "LifecycleMonitor",
        Mock(return_value=Mock(spec=worker.LifecycleMonitor, healthy=True)),
    )
    monkeypatch.setattr(worker, "PrivateIdentityTransport", Mock())
    monkeypatch.setattr(worker, "BoundedMetadataClient", Mock(return_value=AsyncMock()))
    create_auth = AsyncMock()
    monkeypatch.setattr(worker, "create_remote_auth", create_auth)
    monkeypatch.setattr(worker, "LocalOperator", Mock())
    monkeypatch.setattr(worker, "create_remote_app", Mock())
    http = Mock()
    monkeypatch.setattr(worker, "create_http_server", Mock(return_value=http))
    control = Mock(spec=worker.LocalControlServer)
    monkeypatch.setattr(worker, "LocalControlServer", Mock(return_value=control))

    with pytest.raises(worker.WorkerUnavailableError):
        await worker.run_worker(
            spec,
            generation="synthetic",
            lock_fd=-1,
            owner_fd=-1,
            settings=settings,
            secret_store=MemorySecrets(spec.deployment.profile_id),
        )
    control.start.assert_awaited_once()
    assert create_auth.await_args is not None
    assert create_auth.await_args.kwargs["signed_chatgpt"] is True
    ownership.record_socket.assert_called_once_with(
        spec.deployment.state_dir / "control.sock"
    )
    control.close.assert_awaited_once()
    http.serve.assert_not_called()


_SYNTHETIC_WORKER = r'''
import asyncio
import json
import logging
import os
import signal
import socket
import stat
import sys
import time
from pathlib import Path

import httpx2
from fastmcp import FastMCP
from joserfc.jwk import RSAKey
from moneybin.config import DatabaseConfig, MCPConfig, MoneyBinSettings, RemoteMCPConfig
from moneybin.services.remote_access.control import StatusRequest, StopRequest, UnlockRequest, request_control
from moneybin.services.remote_access.models import ProfileDeployment
from moneybin.mcp.remote.owner_liveness import OwnerHeartbeatWriter
from pydantic import SecretStr
from moneybin.services.remote_access.credentials import RemoteOIDCCredential, save_remote_oidc_credential
from moneybin.services.remote_access.state import RemoteStateStore
from moneybin.services.remote_access.supervisor import ProfileOwnership
from moneybin.mcp.remote.worker import WorkerSpec, run_worker
from moneybin.mcp.remote import worker as worker_module
from moneybin.mcp.server import register_core_tools
from moneybin.secrets import SecretStore, SecretNotFoundError, REMOTE_MCP_OIDC_CLIENT_SECRET

logging.disable(logging.CRITICAL)
# First registration imports every tool on the worker's event loop. On a busy
# machine that outlasts the owner limit, so load them before any heartbeat.
register_core_tools(FastMCP("preload"))
SERVERS = []
original_http_factory = worker_module.create_http_server
def capture_http_server(*args, **kwargs):
    server = original_http_factory(*args, **kwargs)
    SERVERS.append(server)
    return server
worker_module.create_http_server = capture_http_server

class MemorySecrets(SecretStore):
    def __init__(self, profile):
        self._profile = profile
        self._service = f"moneybin-{profile}"
        self._username_prefix = ""
        self._allow_env_fallback = False
        self.values = {}
    def get_key(self, name):
        if name not in self.values:
            raise SecretNotFoundError("Synthetic secret missing")
        return self.values[name]
    def set_key(self, name, value):
        self.values[name] = value

OBSERVER = r"""
import json, select, sys, time
for event in ("ready", "heartbeat"):
    print(json.dumps({"event":event,"monotonic":time.monotonic()}), flush=True)
while not select.select([sys.stdin], [], [], .05)[0]:
    print(json.dumps({"event":"heartbeat","monotonic":time.monotonic()}), flush=True)
"""

OBSERVERS = []

async def observer(config):
    process = await asyncio.create_subprocess_exec(
        sys.executable, "-I", "-c", OBSERVER,
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL, env={},
    )
    OBSERVERS.append(process)
    return process

async def main():
    profile = sys.argv[2] if len(sys.argv) > 2 else "synthetic-worker"
    resource = f"https://mcp-{profile}.example.test"
    deployment = ProfileDeployment(
        profile_id=profile, resource_url=resource+"/mcp",
        identity_issuer=f"https://id-{profile}.example.test" + ("/" if profile == "slash-issuer" else ""), owner_subject="synthetic-owner",
        state_dir=Path.cwd(),
    )
    config = RemoteMCPConfig(
        enabled=True, resource_url=deployment.resource_url,
        identity_issuer=deployment.identity_issuer, owner_subject=deployment.owner_subject,
        state_dir=deployment.state_dir, upstream_client_id="synthetic-client",
        heartbeat_seconds=.05, heartbeat_max_age_seconds=3,
    )
    spec = WorkerSpec(deployment=deployment, config=config,
        database_path=Path.cwd()/"finance.duckdb",
        approved_redirect_uris=("https://client.example.test/callback",))
    settings = MoneyBinSettings.model_construct(
        profile=profile, database=DatabaseConfig(path=spec.database_path),
        mcp=MCPConfig(remote=config),
    )
    secrets = MemorySecrets(profile)
    save_remote_oidc_credential(
        secrets, profile=profile, credential=RemoteOIDCCredential(
            client_id="synthetic-client", secret_id="11111111-1111-4111-8111-111111111111",
            secret=SecretStr("synthetic-secret-seed"),
        ),
    )
    verify_calls = []
    def verify(path, secret_store):
        assert path == spec.database_path and secret_store is secrets
        verify_calls.append(True)
    key = RSAKey.generate_key(2048, parameters={"kid":"synthetic-key"})
    metadata_calls = []
    issuer = deployment.identity_issuer.rstrip("/")
    document = {
        "issuer":deployment.identity_issuer,"authorization_endpoint":issuer+"/authorize",
        "token_endpoint":issuer+"/api/oidc/token",
        "jwks_uri":issuer+"/.well-known/jwks.json",
        "response_types_supported":["code"],"subject_types_supported":["public"],
        "id_token_signing_alg_values_supported":["RS256"],"scopes_supported":["openid"],
    }
    async def pocket(reader, writer):
        try:
            head = await reader.readuntil(b"\r\n\r\n")
            route = head.split(b" ")[1]
            metadata_calls.append(route)
            body = json.dumps({"keys":[key.as_dict(private=False)]} if route.endswith(b"jwks.json") else document).encode()
            writer.write(b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: "+str(len(body)).encode()+b"\r\nconnection: close\r\n\r\n"+body)
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    for iteration in range(2):
        with ProfileOwnership(deployment.state_dir) as primary:
            if iteration == 0:
                initialized = await RemoteStateStore.initialize(
                    deployment,secrets,max_size_bytes=config.max_auth_storage_bytes,ownership=primary)
                await initialized.close()
            endpoint = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            endpoint.bind("pocket.sock")
            os.chmod("pocket.sock", 0o600)
            endpoint.listen(8)
            endpoint.setblocking(False)
            primary.record_socket(Path.cwd()/"pocket.sock")
            provider = await asyncio.start_unix_server(pocket, sock=endpoint)
            reader, writer = os.pipe()
            heartbeat = OwnerHeartbeatWriter(writer)
            heartbeat.write()
            async def send_heartbeats():
                while True:
                    await asyncio.sleep(.05)
                    heartbeat.write()
            beats = asyncio.create_task(send_heartbeats())
            worker = asyncio.create_task(run_worker(
                spec,generation=primary.generation,lock_fd=primary.duplicate_lock_fd(),owner_fd=reader,
                secret_store=secrets,settings=settings,observer_factory=observer,verify_key=verify))
            try:
                status_request = StatusRequest(deployment_digest=deployment.identity_digest)
                async with asyncio.timeout(15):
                    while True:
                        if worker.done():
                            await worker
                            raise AssertionError("worker ended before ready")
                        if Path("control.sock").exists():
                            reply = await request_control(Path.cwd()/"control.sock",status_request)
                            if reply.ok and reply.result["ready"]:
                                break
                        await asyncio.sleep(.01)
                assert reply.result["generation"] == primary.generation
                assert reply.result["locked"] is True
                assert stat.S_IMODE(Path("mcp.sock").stat().st_mode) == 0o600
                primary.record_socket(Path.cwd()/"mcp.sock")
                assert not spec.database_path.exists() and verify_calls == ([] if iteration == 0 else [True])
                async with httpx2.AsyncClient(
                    transport=httpx2.AsyncHTTPTransport(uds="mcp.sock"),base_url=resource.replace("https:","http:"),trust_env=False,
                ) as client:
                    response = await client.post("/mcp",json={"jsonrpc":"2.0","id":1,"method":"tools/list"},headers={"accept":"application/json, text/event-stream"})
                    assert response.status_code == 401
                if iteration == 0:
                    unlocked = await request_control(Path.cwd()/"control.sock",UnlockRequest(
                        deployment_digest=deployment.identity_digest,duration_seconds=60.))
                    assert unlocked.ok and unlocked.result["locked"] is False
                    assert verify_calls == [True]
                    # Owner EOF must stop even though the independent native observer is fresh.
                    beats.cancel()
                    await asyncio.gather(beats,return_exceptions=True)
                    heartbeat.close()
                else:
                    mode = sys.argv[1]
                    if mode == "external":
                        print("ready", flush=True)
                        instruction = await asyncio.to_thread(sys.stdin.readline)
                        if instruction.strip() == "fail":
                            beats.cancel()
                            await asyncio.gather(beats,return_exceptions=True)
                            heartbeat.close()
                        else:
                            healthy = await request_control(Path.cwd()/"control.sock",status_request)
                            assert healthy.ok and healthy.result["ready"] and healthy.result["locked"]
                            unlocked = await request_control(Path.cwd()/"control.sock",UnlockRequest(
                                deployment_digest=deployment.identity_digest,duration_seconds=60.))
                            assert unlocked.ok and unlocked.result["locked"] is False
                            stopped = await request_control(Path.cwd()/"control.sock",StopRequest(deployment_digest=deployment.identity_digest))
                            assert stopped.ok and stopped.result["stopping"] is True
                    elif mode == "interrupt":
                        os.kill(os.getpid(),signal.SIGINT)
                    elif mode == "observer":
                        OBSERVERS[-1].kill()
                    elif mode == "signal":
                        # Install a pre-Uvicorn handler so its captured-signal replay stays in this fixture.
                        os.kill(os.getpid(),signal.SIGTERM)
                    else:
                        stopped = await request_control(Path.cwd()/"control.sock",StopRequest(deployment_digest=deployment.identity_digest))
                        assert stopped.ok and stopped.result["stopping"] is True
                await asyncio.wait_for(worker,8)
                assert not SERVERS[-1].force_exit, "First interrupt must allow graceful shutdown"
                assert not Path("control.sock").exists()
                # Borrowed worker never removes the primary generation or provider socket.
                assert primary.runtime_dir.exists() and Path("pocket.sock").exists()
                assert not spec.database_path.exists()
            finally:
                beats.cancel()
                await asyncio.gather(beats,return_exceptions=True)
                heartbeat.close()
                if not worker.done():
                    worker.cancel()
                await asyncio.gather(worker,return_exceptions=True)
                provider.close()
                await provider.wait_closed()
        assert not Path("mcp.sock").exists() and not Path("pocket.sock").exists()
    assert metadata_calls.count(b"/.well-known/openid-configuration") == 2
    assert metadata_calls.count(b"/.well-known/jwks.json") == 2

# Uvicorn restores then replays its intercepted signals after serve().
signal.signal(signal.SIGTERM, lambda *_: None)
signal.signal(signal.SIGINT, lambda *_: None)
asyncio.run(main())
'''


@pytest.mark.parametrize(
    "stop_mode", ["control", "signal", "interrupt", "observer", "slash-issuer"]
)
def test_real_worker_private_identity_http_owner_loss_restart_and_stop(
    tmp_path: Path, stop_mode: str
) -> None:
    import subprocess  # noqa: S404  # synthetic process owns all settings and sockets
    import sys

    # Darwin UDS paths are short even when pytest's temporary root is long.
    import tempfile

    with tempfile.TemporaryDirectory(prefix="mb-worker-", dir="/tmp") as directory:
        result = subprocess.run(  # noqa: S603  # fixed synthetic isolated script
            [
                sys.executable,
                "-I",
                "-c",
                _SYNTHETIC_WORKER,
                *(
                    ["control", "slash-issuer"]
                    if stop_mode == "slash-issuer"
                    else [stop_mode]
                ),
            ],
            cwd=directory,
            capture_output=True,
            text=True,
            timeout=45,
            check=False,
            env={},
        )
    assert result.returncode == 0, result.stderr
    assert result.stdout == ""


def test_private_spec_descriptor_rejects_duplicate_json_and_oversize(
    tmp_path: Path,
) -> None:
    from moneybin.mcp.remote.worker import (
        WorkerSpec,
        WorkerUnavailableError,
        _read_launch,  # pyright: ignore[reportPrivateUsage]  # private FD parser boundary
    )

    spec = make_spec(tmp_path)
    assert isinstance(spec, WorkerSpec)
    from moneybin.mcp.remote.worker import _WorkerLaunch  # pyright: ignore[reportPrivateUsage]  # private descriptor schema test

    launch = _WorkerLaunch(spec=spec, moneybin_home=tmp_path)
    payload = launch.model_dump_json().encode()
    path = tmp_path / "private-spec.json"
    for document in (
        payload[:-1] + b',"moneybin_home":"/tmp/other"}',
        b" " * 32769,
    ):
        path.write_bytes(document)
        path.chmod(0o600)
        descriptor = os.open(path, os.O_RDONLY)
        try:
            with pytest.raises(WorkerUnavailableError):
                _read_launch(descriptor)
        finally:
            os.close(descriptor)
    path.write_bytes(payload)
    path.chmod(0o600)
    descriptor = os.open(path, os.O_RDONLY)
    try:
        assert _read_launch(descriptor) == launch
    finally:
        os.close(descriptor)


def test_one_profile_owner_failure_leaves_other_worker_healthy_and_unlockable() -> None:
    import select
    import subprocess  # noqa: S404  # synthetic independent profile processes
    import sys
    import tempfile

    with tempfile.TemporaryDirectory(prefix="mb-workers-", dir="/tmp") as root:
        children: list[subprocess.Popen[str]] = []
        try:
            for profile in ("synthetic-alpha", "synthetic-beta"):
                directory = Path(root) / profile
                directory.mkdir(mode=0o700)
                children.append(
                    subprocess.Popen(  # noqa: S603  # fixed isolated synthetic script
                        [
                            sys.executable,
                            "-I",
                            "-c",
                            _SYNTHETIC_WORKER,
                            "external",
                            profile,
                        ],
                        cwd=directory,
                        stdin=subprocess.PIPE,
                        stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE,
                        text=True,
                        env={},
                    )
                )
            for child in children:
                assert child.stdout is not None
                assert select.select([child.stdout], [], [], 25)[0], "Worker not ready"
                line = child.stdout.readline()
                if line != "ready\n":
                    _, errors = child.communicate(timeout=5)
                    pytest.fail(f"Synthetic worker did not become ready: {errors}")
            alpha, beta = children
            assert alpha.stdin is not None and beta.stdin is not None
            output, errors = alpha.communicate("fail\n", timeout=12)
            assert alpha.returncode == 0, errors
            assert output == ""
            assert beta.poll() is None
            # Beta rechecks generation/ready/locked, explicitly unlocks, then stops.
            output, errors = beta.communicate("continue\n", timeout=12)
            assert beta.returncode == 0, errors
            assert output == ""
        finally:
            for child in children:
                if child.poll() is None:
                    child.kill()
                child.communicate(timeout=5)


@pytest.mark.parametrize("mismatch", ["profile", "database", "config"])
async def test_injected_settings_are_validated_before_any_profile_settings_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mismatch: str
) -> None:
    from moneybin import config as application_config
    from moneybin.mcp.remote.worker import (
        WorkerSpec,
        WorkerUnavailableError,
        run_worker,
    )

    spec = make_spec(tmp_path)
    assert isinstance(spec, WorkerSpec)
    settings = MoneyBinSettings.model_construct(
        profile="other" if mismatch == "profile" else spec.deployment.profile_id,
        database=DatabaseConfig(
            path=tmp_path / "other.duckdb"
            if mismatch == "database"
            else spec.database_path
        ),
        mcp=MCPConfig(
            remote=RemoteMCPConfig() if mismatch == "config" else spec.config
        ),
    )

    def unexpected_settings() -> MoneyBinSettings:
        pytest.fail("Mismatched injected settings must fail before loading any profile")

    monkeypatch.setattr(application_config, "get_settings", unexpected_settings)
    with ProfileOwnership(spec.deployment.state_dir) as owner:
        monkeypatch.chdir(spec.deployment.state_dir)
        reader, writer = os.pipe()
        os.write(writer, f"heartbeat {time.monotonic()}\n".encode())
        try:
            with pytest.raises(WorkerUnavailableError):
                await run_worker(
                    spec,
                    generation=owner.generation,
                    lock_fd=owner.duplicate_lock_fd(),
                    owner_fd=reader,
                    settings=settings,
                    secret_store=MemorySecrets(spec.deployment.profile_id),
                )
            assert not spec.deployment.authority_dir.exists()
            assert not spec.database_path.exists()
        finally:
            os.close(writer)


def test_isolated_module_entry_rejects_serialized_hooks_without_output(
    tmp_path: Path,
) -> None:
    import subprocess  # noqa: S404  # fixed private module rejection fixture
    import sys

    from moneybin.mcp.remote.worker import (
        WorkerSpec,
        WorkerUnavailableError,
        _read_launch,  # pyright: ignore[reportPrivateUsage]  # verify rejection before worker setup
        _WorkerLaunch,  # pyright: ignore[reportPrivateUsage]  # private launch descriptor
    )

    spec = make_spec(tmp_path)
    assert isinstance(spec, WorkerSpec)
    launch = _WorkerLaunch(spec=spec, moneybin_home=tmp_path)
    payload = launch.model_dump_json()
    path = tmp_path / "spec.json"
    path.write_text(payload)
    path.chmod(0o600)
    with path.open("rb") as baseline:
        assert _read_launch(baseline.fileno()) == launch
    path.write_text(payload[:-1] + ',"observer_factory":"seeded-private-value"}')
    with path.open("rb") as altered, pytest.raises(WorkerUnavailableError):
        _read_launch(altered.fileno())
    descriptor = os.open(path, os.O_RDONLY)
    reader, writer = os.pipe()
    lock_fd = os.open(path, os.O_RDONLY)
    lifetime_fd = os.open(path, os.O_RDONLY)
    try:
        result = subprocess.run(  # noqa: S603  # fixed isolated module and synthetic FDs
            [
                sys.executable,
                "-I",
                "-m",
                "moneybin.mcp.remote.worker",
                "--spec-fd",
                str(descriptor),
                "--lock-fd",
                str(lock_fd),
                "--owner-fd",
                str(reader),
                "--lifetime-fd",
                str(lifetime_fd),
                "--generation",
                "synthetic",
            ],
            pass_fds=(descriptor, lock_fd, reader, lifetime_fd),
            capture_output=True,
            text=True,
            env={},
            timeout=10,
            check=False,
        )
        assert result.returncode == 1
        assert result.stdout == result.stderr == ""
    finally:
        for fd in (descriptor, lock_fd, reader, writer, lifetime_fd):
            os.close(fd)


@pytest.mark.parametrize("source", ["yaml", "dotenv", "env", "saved-false"])
def test_worker_selects_fresh_pinned_home_and_refuses_saved_false_over_env(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, source: str
) -> None:
    from moneybin import config as application_config
    from moneybin.mcp.remote.worker import (
        WorkerSpec,
        WorkerUnavailableError,
        _settings_for_launch,  # pyright: ignore[reportPrivateUsage]  # real worker fresh-source validation
        _WorkerLaunch,  # pyright: ignore[reportPrivateUsage]  # private worker transport boundary
    )
    from tests.moneybin.test_services.test_remote_launch_gate import saved_profile

    home = tmp_path / "selected-home"
    profile, deployment, config, database = saved_profile(
        home,
        tmp_path / "remote",
        enabled=False
        if source == "saved-false"
        else (True if source == "yaml" else None),
    )
    wrong = tmp_path / "wrong-home"
    saved_profile(wrong, tmp_path / "wrong-remote", enabled=False)
    monkeypatch.setenv("MONEYBIN_HOME", str(wrong))
    monkeypatch.setenv("MONEYBIN_MCP__REMOTE__ENABLED", "false")
    spec = WorkerSpec(
        launch_fields=("enabled",) if source in {"env", "saved-false"} else (),
        deployment=deployment,
        config=config,
        database_path=database,
        approved_redirect_uris=("https://client.example.test/callback",),
    )
    if source == "dotenv":
        (home / f".env.{profile}").write_text("MONEYBIN_MCP__REMOTE__ENABLED=true\n")
    stale = MoneyBinSettings.model_construct(
        profile=profile,
        database=DatabaseConfig(path=database),
        mcp=MCPConfig(remote=config),
    )
    monkeypatch.setattr(application_config, "_current_settings", stale)
    launch = _WorkerLaunch(
        spec=spec,
        moneybin_home=home,
    )
    if source == "saved-false":
        with pytest.raises(WorkerUnavailableError):
            _settings_for_launch(launch)
    else:
        fresh = _settings_for_launch(launch)
        assert fresh is not stale
        assert fresh.profile_dir == home / "profiles" / profile
        assert fresh.database.path == database
        assert fresh.mcp.remote == config
    assert not deployment.state_dir.exists()
    assert not database.exists()


async def test_failed_borrow_does_not_reclose_reused_state_and_lifetime_descriptors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from contextlib import suppress

    from moneybin.mcp.remote.worker import (
        WorkerSpec,
        WorkerUnavailableError,
        _WorkerLaunch,  # pyright: ignore[reportPrivateUsage]  # private worker handoff regression
        run_worker,
    )
    from moneybin.services.remote_access.supervisor import ProfileOwnershipError
    from tests.moneybin.test_services.test_remote_launch_gate import (
        launch_owner,
        permit_for,
    )

    sentinel = tmp_path / "unrelated-open-file"
    sentinel.write_text("synthetic unrelated descriptor")
    original_borrow = ProfileOwnership.borrow
    reopened: list[int] = []

    def failed_then_reused(
        state_dir: Path,
        *,
        generation: str,
        lock_fd: int,
        profile_dir: Path | None = None,
        lifetime_fd: int | None = None,
    ) -> ProfileOwnership:
        try:
            return original_borrow(
                state_dir,
                generation=generation,
                lock_fd=lock_fd,
                profile_dir=profile_dir,
                lifetime_fd=lifetime_fd,
            )
        except ProfileOwnershipError:
            assert lifetime_fd is not None
            source = os.open(sentinel, os.O_RDONLY)
            try:
                for descriptor in (lock_fd, lifetime_fd):
                    os.dup2(source, descriptor)
                    reopened.append(descriptor)
            finally:
                if source not in reopened:
                    os.close(source)
            raise

    monkeypatch.setattr(ProfileOwnership, "borrow", failed_then_reused)
    with launch_owner(tmp_path / "remote") as owner:
        permit = permit_for(owner)
        spec = WorkerSpec(
            deployment=permit.deployment,
            config=permit.settings.mcp.remote,
            database_path=permit.settings.database.path,
            approved_redirect_uris=("https://client.example.test/callback",),
        )
        launch = _WorkerLaunch(
            spec=spec,
            moneybin_home=permit.moneybin_home,
        )
        reader, writer = os.pipe()
        lock_fd = owner.duplicate_lock_fd()
        lifetime_fd = owner.duplicate_lifetime_fd()
        assert lifetime_fd is not None
        try:
            with pytest.raises(WorkerUnavailableError):
                await run_worker(
                    spec,
                    generation="invalid-generation",
                    lock_fd=lock_fd,
                    owner_fd=reader,
                    lifetime_fd=lifetime_fd,
                    launch=launch,
                )
            assert reopened == [lock_fd, lifetime_fd]
            expected = sentinel.stat()
            for descriptor in reopened:
                actual = os.fstat(descriptor)
                assert (actual.st_dev, actual.st_ino) == (
                    expected.st_dev,
                    expected.st_ino,
                )
        finally:
            os.close(writer)
            for descriptor in reopened:
                with suppress(OSError):
                    os.close(descriptor)


def test_gated_worker_load_accepts_safe_owned_profiles_parent_alias(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin.mcp.remote.worker import (
        WorkerSpec,
        _settings_for_launch,  # pyright: ignore[reportPrivateUsage]  # real worker source loading under held admission
        _WorkerLaunch,  # pyright: ignore[reportPrivateUsage]  # private worker handoff source binding
    )
    from moneybin.services.profile_config import canonical_profile_directory
    from moneybin.services.remote_access.launch_gate import profile_launch
    from tests.moneybin.test_services.test_remote_launch_gate import saved_profile

    home = tmp_path / "home"
    home.mkdir()
    profiles = tmp_path / "owned-profiles"
    profiles.mkdir()
    (home / "profiles").symlink_to(profiles, target_is_directory=True)
    profile, deployment, config, database = saved_profile(home, tmp_path / "remote")
    monkeypatch.setenv("MONEYBIN_HOME", str(home))
    spec = WorkerSpec(
        deployment=deployment,
        config=config,
        database_path=database,
        approved_redirect_uris=("https://client.example.test/callback",),
    )
    with profile_launch(profile, deployment, config, database) as permit:
        permit.require(permit.owner, deployment, config, database)
        launch = _WorkerLaunch(
            spec=spec,
            moneybin_home=permit.moneybin_home,
        )
        selected = _settings_for_launch(launch)
        assert canonical_profile_directory(selected.profile_dir) == profiles / profile
        assert permit.owner.profile_dir == profiles / profile
        assert selected.mcp.remote == config
        assert selected.database.path == database
    assert not database.exists()


async def test_spec_refusal_before_borrow_closes_untransferred_descriptors(
    tmp_path: Path,
) -> None:
    from moneybin.mcp.remote.worker import (
        WorkerSpec,
        WorkerUnavailableError,
        run_worker,
    )

    spec = make_spec(tmp_path)
    assert isinstance(spec, WorkerSpec)
    invalid = spec.model_copy(
        update={"config": spec.config.model_copy(update={"enabled": False})}
    )
    reader, writer = os.pipe()
    lock_fd = os.open(os.devnull, os.O_RDONLY)
    lifetime_fd = os.open(os.devnull, os.O_RDONLY)
    try:
        with pytest.raises(WorkerUnavailableError):
            await run_worker(
                invalid,
                generation="invalid",
                lock_fd=lock_fd,
                owner_fd=reader,
                lifetime_fd=lifetime_fd,
            )
        for descriptor in (reader, lock_fd, lifetime_fd):
            with pytest.raises(OSError):
                os.fstat(descriptor)
        os.fstat(writer)
    finally:
        os.close(writer)
