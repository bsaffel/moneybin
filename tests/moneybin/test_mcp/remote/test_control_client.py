"""A bounded helper binds private operator IPC to an exact deployment."""

import asyncio
import importlib
import os
import signal
import sys
import tempfile
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from pydantic import JsonValue

from moneybin.services.remote_access.control import (
    ControlRequest,
    LocalControlError,
    LocalControlServer,
    StatusRequest,
)
from moneybin.services.remote_access.models import ProfileDeployment
from moneybin.services.remote_access.supervisor import ProfileOwnership
from tests.moneybin.test_mcp.remote import SOCKET_ROOT
from tests.moneybin.test_mcp.remote.test_state import make_deployment

pytestmark = pytest.mark.unit


def client(deployment: ProfileDeployment):
    module = importlib.import_module("moneybin.services.remote_access.control_client")
    return module.RemoteOperatorClient(deployment)


@pytest.fixture
def deployment() -> Iterator[ProfileDeployment]:
    with tempfile.TemporaryDirectory(prefix="mb32-client-", dir=SOCKET_ROOT) as root:
        yield make_deployment(Path(root))


async def test_real_helper_binds_digest_and_never_changes_caller_cwd(
    deployment: ProfileDeployment,
) -> None:
    original = Path.cwd()
    seen: list[str | None] = []

    async def handler(request: ControlRequest) -> dict[str, JsonValue]:
        seen.append(request.deployment_digest)
        return {"deployment_digest": deployment.identity_digest, "locked": True}

    with ProfileOwnership(deployment.state_dir) as ownership:
        async with LocalControlServer(ownership.backend_path("control.sock"), handler):
            reply = await client(deployment).status()
            assert reply == {
                "deployment_digest": deployment.identity_digest,
                "locked": True,
            }
            assert Path.cwd() == original
            assert seen == [deployment.identity_digest]


async def test_conflicting_request_digest_is_rejected_before_ipc(
    deployment: ProfileDeployment,
) -> None:
    with pytest.raises(LocalControlError, match="identity"):
        await client(deployment).request(StatusRequest(deployment_digest="0" * 64))


@pytest.mark.parametrize("digest", [None, "0" * 64])
async def test_reply_must_acknowledge_exact_deployment(
    deployment: ProfileDeployment,
    digest: str | None,
) -> None:
    async def handler(request: ControlRequest) -> dict[str, JsonValue]:
        return {} if digest is None else {"deployment_digest": digest}

    with ProfileOwnership(deployment.state_dir) as ownership:
        async with LocalControlServer(ownership.backend_path("control.sock"), handler):
            with pytest.raises(LocalControlError, match="unavailable"):
                await client(deployment).status()


@pytest.mark.parametrize("kind", ["regular", "symlink", "permissive"])
async def test_unsafe_endpoint_is_rejected(
    deployment: ProfileDeployment,
    kind: str,
) -> None:
    with ProfileOwnership(deployment.state_dir) as ownership:
        path = deployment.state_dir / "control.sock"
        if kind == "regular":
            path.write_text("synthetic")
        elif kind == "symlink":
            path.symlink_to(deployment.state_dir / "absent")
        else:

            async def handler(request: ControlRequest) -> dict[str, JsonValue]:
                return {"deployment_digest": deployment.identity_digest}

            async with LocalControlServer(
                ownership.backend_path("control.sock"), handler
            ):
                os.chmod(path, 0o666)  # noqa: S103  # deliberately unsafe synthetic socket
                with pytest.raises(LocalControlError):
                    await client(deployment).status()
            return
        with pytest.raises(LocalControlError):
            await client(deployment).status()


async def test_long_state_directory_uses_relative_socket(tmp_path: Path) -> None:
    deployment = make_deployment(tmp_path / ("long" * 35))
    deployment.state_dir.parent.mkdir(parents=True, mode=0o700)

    # Bind from a disposable server cwd; the caller never changes directory.
    script = """
import asyncio, json
from pathlib import Path
from moneybin.services.remote_access.control import LocalControlServer
async def main():
    async def handler(request):
        return {"deployment_digest": request.deployment_digest}
    async with LocalControlServer(Path("control.sock"), handler):
        print("ready", flush=True)
        await asyncio.Event().wait()
asyncio.run(main())
"""
    with ProfileOwnership(deployment.state_dir):
        server = await asyncio.create_subprocess_exec(
            sys.executable,
            "-I",
            "-c",
            script,
            cwd=deployment.state_dir,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
        )
        try:
            assert server.stdout is not None
            assert await asyncio.wait_for(server.stdout.readline(), 5) == b"ready\n"
            assert await client(deployment).status() == {
                "deployment_digest": deployment.identity_digest
            }
        finally:
            if server.returncode is None:
                server.kill()
            await server.wait()


async def test_cancellation_kills_and_reaps_exact_helper(
    deployment: ProfileDeployment,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = importlib.import_module("moneybin.services.remote_access.control_client")
    create = asyncio.create_subprocess_exec
    children: list[asyncio.subprocess.Process] = []
    entered = asyncio.Event()

    async def tracked(*args: str, **kwargs: Any) -> asyncio.subprocess.Process:
        process = await create(*args, **kwargs)
        children.append(process)
        assert args == (
            sys.executable,
            "-I",
            "-m",
            "moneybin.services.remote_access.control_client",
        )
        assert kwargs["env"] == {}
        assert kwargs["stderr"] == asyncio.subprocess.DEVNULL
        return process

    async def handler(request: ControlRequest) -> dict[str, JsonValue]:
        entered.set()
        await asyncio.Event().wait()
        return {}

    monkeypatch.setattr(module.asyncio, "create_subprocess_exec", tracked)
    with ProfileOwnership(deployment.state_dir) as ownership:
        async with LocalControlServer(ownership.backend_path("control.sock"), handler):
            task = asyncio.create_task(client(deployment).status())
            await asyncio.wait_for(entered.wait(), 5)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert len(children) == 1
            assert children[0].returncode is not None


async def test_total_deadline_includes_process_startup(
    deployment: ProfileDeployment,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = importlib.import_module("moneybin.services.remote_access.control_client")
    cancelled = asyncio.Event()

    async def delayed(*args: str, **kwargs: Any) -> asyncio.subprocess.Process:
        try:
            await asyncio.sleep(1)
        finally:
            cancelled.set()
        raise RuntimeError("synthetic private startup detail")

    monkeypatch.setattr(module.asyncio, "create_subprocess_exec", delayed)
    monkeypatch.setattr(module, "CONTROL_DEADLINE_SECONDS", 0.05)

    async def handler(request: ControlRequest) -> dict[str, JsonValue]:
        return {}

    with ProfileOwnership(deployment.state_dir) as ownership:
        async with LocalControlServer(ownership.backend_path("control.sock"), handler):
            began = asyncio.get_running_loop().time()
            with pytest.raises(
                LocalControlError, match="^Local control is unavailable.$"
            ):
                await client(deployment).status()
            assert asyncio.get_running_loop().time() - began < 0.3
            assert cancelled.is_set()


@pytest.mark.parametrize(
    "payload",
    [
        b"private detail\n",
        b'{"ok":true,"result":{},"error":null} trailing\n',
        b'{"ok":true,"ok":false,"result":{},"error":null}\n',
        b"x" * 16385,
    ],
)
async def test_malformed_or_oversized_helper_output_is_bounded_and_reaped(
    deployment: ProfileDeployment,
    monkeypatch: pytest.MonkeyPatch,
    payload: bytes,
) -> None:
    module = importlib.import_module("moneybin.services.remote_access.control_client")
    create = asyncio.create_subprocess_exec
    children: list[asyncio.subprocess.Process] = []

    async def malicious(*args: str, **kwargs: Any) -> asyncio.subprocess.Process:
        script = f"import sys,time;sys.stdout.buffer.write({payload!r});sys.stdout.buffer.flush()"
        if len(payload) > 16384:
            script += ";time.sleep(30)"
        process = await create(sys.executable, "-I", "-c", script, **kwargs)
        children.append(process)
        return process

    async def handler(request: ControlRequest) -> dict[str, JsonValue]:
        return {}

    monkeypatch.setattr(module.asyncio, "create_subprocess_exec", malicious)
    with ProfileOwnership(deployment.state_dir) as ownership:
        async with LocalControlServer(ownership.backend_path("control.sock"), handler):
            with pytest.raises(
                LocalControlError, match="^Local control is unavailable.$"
            ):
                await client(deployment).status()
            assert len(children) == 1
            assert children[0].returncode is not None


@pytest.mark.parametrize(
    ("generation", "require_unapproved"),
    [(None, True), ("a" * 32, False), ("", True), ("a" * 31, True), ("G" * 32, True)],
)
async def test_review_approval_rejects_incomplete_or_invalid_guard_before_ipc(
    deployment: ProfileDeployment, generation: str | None, require_unapproved: bool
) -> None:
    from pydantic import ValidationError

    from tests.moneybin.test_mcp.remote.test_state import make_approval

    with pytest.raises(ValidationError):
        await client(deployment).approve(
            make_approval(deployment),
            expected_generation=generation,
            require_unapproved=require_unapproved,
        )


async def test_review_approval_serializes_both_guards_for_the_deployment(
    deployment: ProfileDeployment, monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin.services.remote_access.control import ApproveRequest, ControlReply
    from tests.moneybin.test_mcp.remote.test_state import make_approval

    async def exchange(state_dir: Path, payload: bytes) -> ControlReply:
        assert state_dir == deployment.state_dir
        request = ApproveRequest.model_validate_json(payload)
        assert request.deployment_digest == deployment.identity_digest
        assert request.expected_generation == "a" * 32
        assert request.require_unapproved is True
        return ControlReply(
            ok=True, result={"deployment_digest": deployment.identity_digest}
        )

    monkeypatch.setattr(
        "moneybin.services.remote_access.control_client._exchange", exchange
    )
    await client(deployment).approve(
        make_approval(deployment),
        expected_generation="a" * 32,
        require_unapproved=True,
    )


@pytest.mark.parametrize(
    "field", ["session_bound", "locked", "available", "expires_at", "generation"]
)
async def test_resume_rejects_partial_acknowledgement(
    deployment: ProfileDeployment, field: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    owner = client(deployment)

    async def partial(request: ControlRequest) -> dict[str, JsonValue]:
        assert request.command == "resume"
        assert request.expected_generation == "a" * 32
        reply: dict[str, JsonValue] = {
            "session_bound": True,
            "locked": False,
            "available": True,
            "expires_at": None,
            "generation": "a" * 32,
        }
        del reply[field]
        return reply

    monkeypatch.setattr(owner, "request", partial)
    with pytest.raises(LocalControlError):
        await owner.resume(expected_generation="a" * 32)


async def test_every_typed_method_uses_the_same_bound_channel(
    deployment: ProfileDeployment,
) -> None:
    from tests.moneybin.test_mcp.remote.test_state import make_approval

    seen: list[str] = []

    async def handler(request: ControlRequest) -> dict[str, JsonValue]:
        assert request.deployment_digest == deployment.identity_digest
        seen.append(request.command)
        if request.command == "resume":
            return {
                "deployment_digest": deployment.identity_digest,
                "session_bound": True,
                "locked": False,
                "available": True,
                "expires_at": None,
            }
        return {"deployment_digest": deployment.identity_digest}

    with ProfileOwnership(deployment.state_dir) as ownership:
        async with LocalControlServer(ownership.backend_path("control.sock"), handler):
            owner = client(deployment)
            await owner.lock()
            await owner.unlock(60)
            await owner.resume()
            await owner.revoke("synthetic-grant")
            await owner.approve(make_approval(deployment))
            await owner.stop()
    assert seen == ["lock", "unlock", "resume", "revoke", "approve", "stop"]


async def test_connections_client_validates_bound_page_without_financial_database(
    deployment: ProfileDeployment,
) -> None:
    from moneybin.services.remote_access.control import ConnectionsRequest
    from moneybin.services.remote_access.models import ConnectionPage, ConnectionSummary
    from tests.moneybin.test_mcp.remote.test_state import make_connection

    connection = make_connection(deployment)

    async def handler(request: ControlRequest) -> dict[str, JsonValue]:
        assert isinstance(request, ConnectionsRequest)
        assert request.limit == 2 and request.after is None
        return {
            **ConnectionPage(
                items=(ConnectionSummary(connection=connection),)
            ).model_dump(mode="json"),
            "deployment_digest": deployment.identity_digest,
        }

    with ProfileOwnership(deployment.state_dir) as ownership:
        async with LocalControlServer(ownership.backend_path("control.sock"), handler):
            page = await client(deployment).connections(limit=2)
    assert page.items[0].connection == connection and page.next_cursor is None


@pytest.mark.parametrize("descendant", [False, True])
@pytest.mark.parametrize("cancel_cleanup", [False, True])
async def test_large_helper_output_cannot_block_reap_or_repeated_cancellation(
    deployment: ProfileDeployment,
    monkeypatch: pytest.MonkeyPatch,
    descendant: bool,
    cancel_cleanup: bool,
) -> None:
    module = importlib.import_module("moneybin.services.remote_access.control_client")
    create = asyncio.create_subprocess_exec
    reap = module._reap  # pyright: ignore[reportPrivateUsage]  # exercise cleanup cancellation
    children: list[asyncio.subprocess.Process] = []
    reaping, release = asyncio.Event(), asyncio.Event()
    gate: int | None = None

    async def malicious(*args: str, **kwargs: Any) -> asyncio.subprocess.Process:
        nonlocal gate
        script = "import os,sys,time\n"
        reader = None
        if descendant:
            reader, gate = os.pipe()
            kwargs["pass_fds"] = (reader,)
            script += f"pid=os.fork()\nif pid==0:\n os.read({reader},1);os._exit(0)\n"
        script += "sys.stdout.buffer.write(b'x'*(1024*1024));sys.stdout.buffer.flush();time.sleep(30)"
        try:
            process = await create(sys.executable, "-I", "-c", script, **kwargs)
        finally:
            if reader is not None:
                os.close(reader)
        children.append(process)
        return process

    async def paused_reap(process: asyncio.subprocess.Process, *args: Any) -> None:
        reaping.set()
        await release.wait()
        await reap(process, *args)

    async def handler(request: ControlRequest) -> dict[str, JsonValue]:
        return {}

    monkeypatch.setattr(module.asyncio, "create_subprocess_exec", malicious)
    monkeypatch.setattr(module, "CONTROL_DEADLINE_SECONDS", 0.2)
    if cancel_cleanup:
        monkeypatch.setattr(module, "_reap", paused_reap)
    else:
        release.set()
    task: asyncio.Task[dict[str, JsonValue]] | None = None
    completed = False
    with ProfileOwnership(deployment.state_dir) as ownership:
        async with LocalControlServer(ownership.backend_path("control.sock"), handler):
            try:
                task = asyncio.create_task(client(deployment).status())
                if cancel_cleanup:
                    await asyncio.wait_for(reaping.wait(), 0.7)
                    task.cancel()
                    await asyncio.sleep(0)
                    task.cancel()
                    release.set()
                done, _ = await asyncio.wait({task}, timeout=0.7)
                completed = task in done
                if completed:
                    if cancel_cleanup:
                        with pytest.raises(asyncio.CancelledError):
                            await task
                    else:
                        with pytest.raises(LocalControlError, match="unavailable"):
                            await task
                    assert len(children) == 1
                    assert children[0].returncode == -signal.SIGKILL
                    assert (
                        await asyncio.wait_for(children[0].wait(), 0.2)
                        == -signal.SIGKILL
                    )
            finally:
                # Keep RED bounded even if a killed helper's paused stdout blocks wait().
                release.set()
                if gate is not None:
                    os.close(gate)
                for process in children:
                    if process.returncode is None:
                        process.kill()
                    if process.stdout is not None:
                        while await asyncio.wait_for(process.stdout.read(65536), 1):
                            pass
                    await asyncio.wait_for(process.wait(), 1)
                if task is not None:
                    try:
                        await asyncio.wait_for(asyncio.shield(task), 1)
                    except (LocalControlError, asyncio.CancelledError):
                        pass
    assert completed, (
        "Killed helper cleanup exceeded bounded observation with paused stdout"
    )
