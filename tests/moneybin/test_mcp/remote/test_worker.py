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
from moneybin.secrets import SecretStore, SecretNotFoundError, REMOTE_MCP_OIDC_CLIENT_SECRET

logging.disable(logging.CRITICAL)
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
        identity_issuer=f"https://id-{profile}.example.test", owner_subject="synthetic-owner",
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
    issuer = deployment.identity_issuer
    document = {
        "issuer":issuer,"authorization_endpoint":issuer+"/authorize",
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


@pytest.mark.parametrize("stop_mode", ["control", "signal", "interrupt", "observer"])
def test_real_worker_private_identity_http_owner_loss_restart_and_stop(
    tmp_path: Path, stop_mode: str
) -> None:
    import subprocess  # noqa: S404  # synthetic process owns all settings and sockets
    import sys

    # Darwin UDS paths are short even when pytest's temporary root is long.
    import tempfile

    with tempfile.TemporaryDirectory(prefix="mb-worker-", dir="/tmp") as directory:
        result = subprocess.run(  # noqa: S603  # fixed synthetic isolated script
            [sys.executable, "-I", "-c", _SYNTHETIC_WORKER, stop_mode],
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
        _read_spec,  # pyright: ignore[reportPrivateUsage]  # private FD parser boundary
    )

    spec = make_spec(tmp_path)
    assert isinstance(spec, WorkerSpec)
    payload = spec.model_dump_json().encode()
    path = tmp_path / "private-spec.json"
    for document in (
        payload[:-1] + b',"database_path":"/tmp/other.duckdb"}',
        b" " * 32769,
    ):
        path.write_bytes(document)
        path.chmod(0o600)
        descriptor = os.open(path, os.O_RDONLY)
        try:
            with pytest.raises(WorkerUnavailableError):
                _read_spec(descriptor)
        finally:
            os.close(descriptor)
    path.write_bytes(payload)
    path.chmod(0o600)
    descriptor = os.open(path, os.O_RDONLY)
    try:
        assert _read_spec(descriptor) == spec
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

    from moneybin.mcp.remote.worker import WorkerSpec

    spec = make_spec(tmp_path)
    assert isinstance(spec, WorkerSpec)
    payload = (
        spec.model_dump_json()[:-1] + ',"observer_factory":"seeded-private-value"}'
    )
    path = tmp_path / "spec.json"
    path.write_text(payload)
    path.chmod(0o600)
    descriptor = os.open(path, os.O_RDONLY)
    reader, writer = os.pipe()
    lock_fd = os.open(path, os.O_RDONLY)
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
                "--generation",
                "synthetic",
            ],
            pass_fds=(descriptor, lock_fd, reader),
            capture_output=True,
            text=True,
            env={},
            timeout=10,
            check=False,
        )
        assert result.returncode == 1
        assert result.stdout == result.stderr == ""
    finally:
        for fd in (descriptor, lock_fd, reader, writer):
            os.close(fd)
