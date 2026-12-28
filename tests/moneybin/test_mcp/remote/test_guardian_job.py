"""One-shot guardian handoff with real kernel descriptors and no launchd jobs."""

from __future__ import annotations

import os
import plistlib
import socket
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Never

import pytest

from moneybin.mcp.remote import guardian_job as job
from moneybin.mcp.remote.worker import WorkerSpec
from moneybin.services.remote_access import control
from tests.moneybin.test_services.test_remote_launch_gate import saved_profile


@pytest.fixture
def request_data(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> job.GuardianRequest:
    home = tmp_path.resolve() / "home"
    monkeypatch.setenv("MONEYBIN_HOME", str(home))
    _, deployment, config, database = saved_profile(home, home / "state")
    return job.GuardianRequest(
        home=home,
        spec=WorkerSpec(
            deployment=deployment,
            config=config,
            database_path=database,
            approved_redirect_uris=("https://client.example.test/callback",),
        ),
    )


@pytest.fixture
def pipe() -> Iterator[tuple[int, int]]:
    reader, writer = os.pipe()
    try:
        yield reader, writer
    finally:
        os.close(reader)
        os.close(writer)


def test_job_is_unique_and_never_restarts(request_data: job.GuardianRequest) -> None:
    path = Path("/synthetic/guardian")
    endpoint = Path("/private/tmp/synthetic/session.sock")
    data = plistlib.loads(request_data.plist(path, endpoint))
    assert data == {
        "Label": f"org.moneybin.guardian.{request_data.session}",
        "ProgramArguments": [str(path), str(endpoint), request_data.binding()],
        "EnvironmentVariables": {"MONEYBIN_HOME": str(request_data.home)},
        "RunAtLoad": True,
        "KeepAlive": False,
        "AbandonProcessGroup": False,
        "Umask": 0o077,
    }
    assert (
        request_data.session
        != job.GuardianRequest(home=request_data.home, spec=request_data.spec).session
    )
    with pytest.raises(ValueError):
        request_data.plist(Path("guardian"), endpoint)


def test_transfer_once(
    request_data: job.GuardianRequest, pipe: tuple[int, int]
) -> None:
    left, right = socket.socketpair()
    job.send_request(left, request_data, pipe[0])
    assert left.fileno() == -1
    with job.receive_request(right, request_data.binding()) as (received, reader):
        assert received == request_data
        assert not os.get_inheritable(reader)
        os.write(pipe[1], b"x")
        assert os.read(reader, 1) == b"x"
    assert right.fileno() == -1
    with pytest.raises(OSError):
        os.fstat(reader)


@pytest.mark.parametrize(
    "case",
    [
        "missing",
        "double",
        "many",
        "writer",
        "file",
        "other-session",
        "other-home",
        "other-spec",
        "junk",
        "oversize",
        "no-eof",
        "uid",
    ],
)
def test_refusal_closes_received_rights(
    case: str,
    request_data: job.GuardianRequest,
    pipe: tuple[int, int],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    left, right = socket.socketpair()
    with left, right, open(os.devnull, "rb") as null:
        rights = {
            "missing": [],
            "double": [pipe[0]] * 2,
            "many": [pipe[0]] * 8,
            "writer": [pipe[1]],
            "file": [null.fileno()],
        }.get(case, [pipe[0]])
        expected = request_data.binding()
        data = request_data.model_dump_json().encode()
        if case == "other-session":
            expected = job.GuardianRequest(
                home=request_data.home, spec=request_data.spec
            ).binding()
        if case == "other-home":
            data = data.replace(b"/home", b"/else")
        if case == "other-spec":
            data = data.replace(b"client.example", b"other.example")
        if case == "junk":
            data += b"junk"
        if case == "oversize":
            monkeypatch.setattr(job, "WORKER_SPEC_MAX_BYTES", len(data) - 1)
        if case == "uid":

            def foreign(_peer: socket.socket) -> int:
                return os.geteuid() + 1

            monkeypatch.setattr(control, "_peer_uid", foreign)
        socket.send_fds(left, [data], rights) if rights else left.sendall(data)
        if case != "no-eof":
            left.shutdown(socket.SHUT_WR)
        with (
            pytest.raises(job.HandoffError),
            job.receive_request(right, expected, timeout=0.1),
        ):
            pytest.fail("Invalid request admitted")
        assert right.fileno() == -1
    # Only the original reader may remain.
    with open(os.devnull, "rb") as replacement:
        os.dup2(replacement.fileno(), pipe[0])
    with pytest.raises(BrokenPipeError):
        os.write(pipe[1], b"x")


def test_large_request(
    request_data: job.GuardianRequest,
    pipe: tuple[int, int],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    spec = request_data.spec.model_copy(
        update={
            "approved_redirect_uris": tuple(
                f"https://client.example.test/{i}/" + "x" * 1024 for i in range(16)
            )
        }
    )
    request = job.GuardianRequest(home=request_data.home, spec=spec)
    left, right = socket.socketpair()
    original = socket.send_fds

    def short_write(sock: socket.socket, buffers: list[bytes], fds: list[int]) -> int:
        return original(sock, [buffers[0][:1]], fds)

    monkeypatch.setattr(socket, "send_fds", short_write)
    with ThreadPoolExecutor(1) as pool:
        sent = pool.submit(job.send_request, left, request, pipe[0])
        with job.receive_request(right, request.binding()) as (received, _):
            assert received == request
        sent.result()


async def test_job_owns_until_caller_loss(
    request_data: job.GuardianRequest, pipe: tuple[int, int]
) -> None:
    import asyncio
    import time

    from moneybin.mcp.remote.session import SessionGuardian
    from moneybin.services.remote_access.launch_gate import ProfileLaunch
    from tests.moneybin.test_mcp.remote.test_session import _plan  # pyright: ignore[reportPrivateUsage]

    async def noop() -> None:
        pass

    def build(launch: ProfileLaunch, spec: WorkerSpec, reader: int) -> SessionGuardian:
        assert (
            launch.owner.profile_dir
            == request_data.home / "profiles" / spec.deployment.profile_id
        )
        return SessionGuardian(
            owner=launch.owner,
            spec=spec,
            owner_fd=reader,
            companions=(),
            backend=_plan(launch.owner, "backend"),
            ingress=_plan(launch.owner, "ingress"),
            invalidate=noop,
            ingress_probe=noop,
        )

    left, right = socket.socketpair()
    job.send_request(left, request_data, pipe[0])
    os.write(pipe[1], f"heartbeat {time.monotonic()}\n".encode())
    async with job.guardian_session(
        right, request_data.binding(), build, startup_timeout=2
    ) as guardian:
        assert guardian.running
        assert len(guardian.children) == 2
        with open(os.devnull, "wb") as replacement:
            os.dup2(replacement.fileno(), pipe[1])
        await asyncio.wait_for(guardian.wait_closed(), 3)
        assert not guardian.running


@pytest.mark.parametrize("case", ["home", "disabled", "builder"])
async def test_admission_failure(
    request_data: job.GuardianRequest,
    pipe: tuple[int, int],
    case: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from moneybin.services.remote_access.launch_gate import ProfileLaunchError

    left, right = socket.socketpair()
    job.send_request(left, request_data, pipe[0])
    if case == "home":
        monkeypatch.setenv("MONEYBIN_HOME", str(request_data.home / "else"))
    if case == "disabled":
        (
            request_data.home
            / "profiles"
            / request_data.spec.deployment.profile_id
            / "config.yaml"
        ).write_text("mcp: {remote: {enabled: false}}")

    def refuse(*_args: object) -> Never:
        assert case == "builder"
        raise RuntimeError("Builder refused")

    with pytest.raises(
        {
            "home": job.HandoffError,
            "disabled": ProfileLaunchError,
            "builder": RuntimeError,
        }[case]
    ):
        async with job.guardian_session(
            right, request_data.binding(), refuse, startup_timeout=1
        ):
            pytest.fail("Unexpected startup")
    with open(os.devnull, "rb") as replacement:
        os.dup2(replacement.fileno(), pipe[0])
    with pytest.raises(BrokenPipeError):
        os.write(pipe[1], b"x")


def test_single_connection(
    request_data: job.GuardianRequest, pipe: tuple[int, int]
) -> None:
    with job.rendezvous() as (endpoint, accept):
        assert endpoint.parent.stat().st_mode & 0o777 == 0o700
        with socket.socket(socket.AF_UNIX) as client:
            client.connect(str(endpoint))
            job.send_request(accept(), request_data, pipe[0])
            with job.receive_request(client, request_data.binding()) as (received, _):
                assert received == request_data
        with pytest.raises(OSError):
            accept()
        with socket.socket(socket.AF_UNIX) as late, pytest.raises(OSError):
            late.connect(str(endpoint))
    assert not endpoint.parent.exists()


def test_rendezvous_timeout() -> None:
    with (
        pytest.raises(TimeoutError),
        job.rendezvous(timeout=0.02) as (endpoint, accept),
    ):
        accept()
    assert not endpoint.parent.exists()


def test_replaced_endpoint_preserved() -> None:
    with pytest.raises(job.HandoffError), job.rendezvous() as (endpoint, _):
        replacement = endpoint.with_name("new")
        replacement.write_text("replacement")
        replacement.replace(endpoint)
    assert endpoint.read_text() == "replacement"
    endpoint.unlink()
    endpoint.parent.rmdir()


@pytest.mark.parametrize("case", ["success", "late", "replaced", "missing"])
def test_listener_lifecycle(monkeypatch: pytest.MonkeyPatch, case: str) -> None:
    from contextlib import nullcontext
    from unittest.mock import MagicMock

    listener = MagicMock()
    listener.__enter__.return_value = listener

    def bind(name: str) -> None:
        Path(name).touch()

    listener.bind.side_effect = bind
    monkeypatch.setattr(socket, "socket", MagicMock(return_value=listener))
    ticks = iter([10.0, 15.0 if case == "late" else 10.1])
    monkeypatch.setattr(job, "time", MagicMock(monotonic=lambda: next(ticks)))
    with (
        pytest.raises(job.HandoffError)
        if case in ("missing", "replaced")
        else nullcontext()
    ):
        with job.rendezvous() as (path, accept):
            if case == "late":
                with pytest.raises(TimeoutError):
                    accept()
                listener.accept.assert_not_called()
            else:
                assert accept() is listener.accept.return_value[0]
                if case == "replaced":
                    replacement = path.with_name("new")
                    replacement.write_text("new")
                    replacement.replace(path)
                if case == "missing":
                    path.unlink()
            listener.close.assert_called_once()
    if case == "replaced":
        assert path.read_text() == "new"
        path.unlink()
    if case in ("missing", "replaced"):
        path.parent.rmdir()
    assert not path.parent.exists()


@pytest.mark.parametrize("case", ["normal", "cancel", "error", "guardian-exit"])
async def test_caller_session_owns_heartbeat_until_exit(
    request_data: job.GuardianRequest, case: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    import asyncio

    from moneybin.mcp.remote.owner_liveness import OwnerLiveness

    monkeypatch.setattr(job, "HEARTBEAT_INTERVAL_SECONDS", 0.04)
    left, right = socket.socketpair()
    entered = asyncio.Event()
    stop = asyncio.Event()
    failed = asyncio.Event()

    async def run() -> None:
        async with job.caller_session(left, request_data) as lost:
            entered.set()
            if case == "guardian-exit":
                await lost.wait()
                failed.set()
            else:
                await stop.wait()
                if case == "error":
                    raise RuntimeError("synthetic caller error")
                assert not lost.is_set()

    task = asyncio.create_task(run())
    try:
        await asyncio.wait_for(entered.wait(), 1)
        assert left.fileno() == -1
        with job.receive_request(right, request_data.binding()) as (received, fd):
            assert received == request_data
            live = OwnerLiveness(os.dup(fd), max_age=0.3)
            try:
                assert live.alive
                for _ in range(5):
                    await asyncio.sleep(0.08)
                    assert live.alive
                if case == "cancel":
                    task.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await task
                elif case == "error":
                    stop.set()
                    with pytest.raises(RuntimeError, match="synthetic caller error"):
                        await task
                elif case == "normal":
                    stop.set()
                    await task
                if case != "guardian-exit":
                    assert not failed.is_set()
                    assert not live.alive
            finally:
                live.close()
        if case == "guardian-exit":
            await asyncio.wait_for(task, 1)
            assert failed.is_set()
    finally:
        left.close()
        right.close()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def test_caller_handoff_failure_consumes_descriptors(
    request_data: job.GuardianRequest, monkeypatch: pytest.MonkeyPatch
) -> None:
    left, right = socket.socketpair()
    right.close()
    pipe = os.pipe()
    monkeypatch.setattr(job.os, "pipe", lambda: pipe)
    with pytest.raises(job.HandoffError):
        async with job.caller_session(left, request_data):
            pytest.fail("Broken handoff admitted")
    assert left.fileno() == -1
    for fd in pipe:
        with pytest.raises(OSError):
            os.fstat(fd)


async def test_caller_exit_drains_and_releases_the_exact_session(
    request_data: job.GuardianRequest,
) -> None:
    import asyncio

    from moneybin.mcp.remote.session import SessionGuardian
    from moneybin.services.remote_access.launch_gate import ProfileLaunch
    from tests.moneybin.test_mcp.remote.test_session import _plan  # pyright: ignore[reportPrivateUsage]

    left, right = socket.socketpair()
    sent = asyncio.Event()
    eof = asyncio.Event()
    invalidated = asyncio.Event()

    async def caller() -> None:
        async with job.caller_session(left, request_data) as lost:
            sent.set()
            await eof.wait()
            assert not lost.is_set()

    async def invalidate() -> None:
        invalidated.set()

    async def ready() -> None:
        assert not invalidated.is_set()

    def build(launch: ProfileLaunch, spec: WorkerSpec, reader: int) -> SessionGuardian:
        return SessionGuardian(
            owner=launch.owner,
            spec=spec,
            owner_fd=reader,
            companions=(),
            backend=_plan(launch.owner, "backend"),
            ingress=_plan(launch.owner, "ingress"),
            invalidate=invalidate,
            ingress_probe=ready,
        )

    task = asyncio.create_task(caller())
    try:
        await asyncio.wait_for(sent.wait(), 2)
        async with job.guardian_session(
            right, request_data.binding(), build, startup_timeout=3
        ) as guardian:
            assert guardian.running
            children = guardian.children
            assert len(children) == 2
            eof.set()
            await task
            await asyncio.wait_for(guardian.wait_closed(), 3)
            assert invalidated.is_set()
            assert not guardian.running
            assert all(child.process.poll() is not None for child in children)
        deployment = request_data.spec.deployment
        from moneybin.services.remote_access.supervisor import ProfileOwnership

        with ProfileOwnership(deployment.state_dir) as replacement:
            assert replacement.runtime_dir.exists()
    finally:
        right.close()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.parametrize(
    "case",
    ["ok", "empty", "truncated", "extra", "foreign", "invalid", "timeout", "cancel"],
)
async def test_wait_for_exact_guardian_readiness(
    request_data: job.GuardianRequest, case: str
) -> None:
    import asyncio

    from moneybin.mcp.remote.owner_liveness import OwnerLiveness

    left, right = socket.socketpair()
    generation = "a" * 32
    ready = asyncio.Event()
    release = asyncio.Event()

    async def caller() -> None:
        async with job.ready_session(
            left, request_data, startup_timeout=0.15 if case == "timeout" else 3
        ) as (actual, lost):
            assert actual == generation and not lost.is_set()
            ready.set()
            await release.wait()

    task = asyncio.create_task(caller())
    try:
        await asyncio.sleep(0)
        assert not ready.is_set()
        with (
            right.dup() as reply,
            job.receive_request(right, request_data.binding()) as (_, reader),
        ):
            live = OwnerLiveness(os.dup(reader))
            try:
                assert live.alive
                payload = f"{request_data.binding()} {generation}\n".encode()
                if case == "cancel":
                    task.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await task
                elif case == "timeout":
                    with pytest.raises(job.HandoffError):
                        await asyncio.wait_for(task, 1)
                else:
                    response = {
                        "empty": b"",
                        "truncated": payload[:-1],
                        "extra": payload + b"x",
                        "foreign": b"f" * 64 + payload[64:],
                        "invalid": payload[:65] + b"G" * 32 + b"\n",
                    }.get(case, payload)
                    reply.sendall(response[:10])
                    await asyncio.sleep(0)
                    assert not ready.is_set()
                    reply.sendall(response[10:])
                    reply.shutdown(socket.SHUT_WR)
                    if case == "ok":
                        await asyncio.wait_for(ready.wait(), 1)
                        release.set()
                        await task
                    else:
                        with pytest.raises(job.HandoffError):
                            await task
                        assert not ready.is_set()
                assert not live.alive
            finally:
                live.close()
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        left.close()
        right.close()


async def test_ready_reply_after_guardian_dropped_reader_is_refused(
    request_data: job.GuardianRequest,
) -> None:
    import asyncio

    left, right = socket.socketpair()

    async def caller() -> None:
        async with job.ready_session(left, request_data, startup_timeout=2):
            pytest.fail("A stale reply cannot establish a live guardian")

    task = asyncio.create_task(caller())
    await asyncio.sleep(0)
    with right.dup() as reply:
        with job.receive_request(right, request_data.binding()):
            pass
        reply.sendall(job.readiness_record(request_data.binding(), "a" * 32))
    with pytest.raises(job.HandoffError):
        await task
