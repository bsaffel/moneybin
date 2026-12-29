"""Real synthetic children exercise one profile's bounded session guardian."""

from __future__ import annotations

import asyncio
import importlib
import math
import os
import subprocess  # noqa: S404  # synthetic local owner only
import sys
import time
from collections.abc import Awaitable, Callable, Generator, Iterator
from contextlib import ExitStack, contextmanager, suppress
from dataclasses import replace
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from moneybin.mcp.remote.owner_liveness import MAX_OWNER_AGE_SECONDS
from moneybin.mcp.remote.processes import OwnedProcess
from moneybin.services.remote_access.supervisor import ProfileOwnership
from tests.moneybin.test_services.test_remote_launch_gate import (
    launch_owner,
    permit_for,
)

if TYPE_CHECKING:
    from moneybin.mcp.remote.session import ChildPlan, SessionGuardian
    from moneybin.mcp.remote.worker import WorkerSpec
    from moneybin.services.remote_access.launch_gate import ProfileLaunch

pytestmark = pytest.mark.unit

# Fails a hung test. No test asserts on it, so a busy machine cannot trip it.
_HANG_SECONDS = 10

_CHILD = """
import os,pathlib,signal,sys,time
name=sys.argv[1]
def record(event):
    with open('events','a') as stream:
        stream.write(event+'\\n')
def stop(*_):
    record('stop-'+name)
    sys.exit(0)
signal.signal(signal.SIGTERM,stop)
record('start-'+name)
pathlib.Path(name+'.ready').write_text(str(os.getpid()))
while True:
    time.sleep(.02)
"""


@pytest.fixture(scope="module", autouse=True)
def _load_worker_modules() -> None:
    """Spend the slow first import before any test starts an owner heartbeat."""
    importlib.import_module("moneybin.mcp.remote.session")
    importlib.import_module("moneybin.mcp.remote.worker")


@pytest.fixture
def owner_pipe() -> Iterator[tuple[int, int]]:
    with _owner_pipe() as pipe:
        yield pipe


@contextmanager
def _owner_pipe() -> Generator[tuple[int, int], None, None]:
    reader, writer = os.pipe()
    try:
        os.write(writer, f"heartbeat {time.monotonic()}\n".encode())
        yield reader, writer
    finally:
        for descriptor in (reader, writer):
            with suppress(OSError):
                os.close(descriptor)


def _age_owner(guardian: SessionGuardian, seconds: float) -> None:
    """Move the guardian's owner clock forward without waiting for real time."""
    liveness = guardian._owner_liveness  # pyright: ignore[reportPrivateUsage]  # deterministic expiry
    current = liveness._monotonic  # pyright: ignore[reportPrivateUsage]  # deterministic expiry
    liveness._monotonic = lambda: current() + seconds  # pyright: ignore[reportPrivateUsage]  # deterministic expiry


def _record(owner: ProfileOwnership, event: str) -> None:
    with (owner.state_dir / "events").open("a") as stream:
        stream.write(event + "\n")


def _events(owner: ProfileOwnership) -> list[str]:
    return (owner.state_dir / "events").read_text().splitlines()


def _plan(owner: ProfileOwnership, name: str) -> ChildPlan:
    from moneybin.mcp.remote.session import ChildPlan

    async def healthy(child: OwnedProcess) -> None:
        while not (owner.state_dir / f"{name}.ready").exists():
            child.check_running()
            await asyncio.sleep(0.005)
        _record(owner, f"healthy-{name}")

    return ChildPlan(
        executable=Path(sys.executable),
        arguments=("-c", _CHILD, name),
        healthy=healthy,
    )


def _spec_for(owner: ProfileOwnership) -> WorkerSpec:
    from moneybin.mcp.remote.worker import WorkerSpec

    launch = permit_for(owner)
    return WorkerSpec(
        deployment=launch.deployment,
        config=launch.settings.mcp.remote,
        database_path=launch.settings.database.path,
        approved_redirect_uris=("https://client.example.test/callback",),
    )


def _guardian(
    owner: ProfileOwnership,
    reader: int,
    *,
    timeout: float = MAX_OWNER_AGE_SECONDS,
    probe_timeout: float = _HANG_SECONDS,
    failing: str | None = None,
    readback: Callable[[], Awaitable[None]] | None = None,
) -> SessionGuardian:
    from moneybin.mcp.remote.session import ChildPlan, SessionGuardian

    async def invalidate() -> None:
        _record(owner, "invalidate")

    async def ingress_probe() -> None:
        _record(owner, "ingress-probe")
        if failing == "ingress-probe":
            raise ValueError("synthetic saved configuration mismatch")
        if readback is not None:
            await readback()

    def plan(name: str) -> ChildPlan:
        child = _plan(owner, name)
        if failing == f"launch-{name}":
            return ChildPlan(
                executable=owner.state_dir / "missing",
                arguments=(),
                healthy=child.healthy,
            )
        if failing == f"health-{name}":

            async def fail(child: OwnedProcess) -> None:
                await _plan(owner, name).healthy(child)
                raise ValueError("synthetic unhealthy backend")

            return ChildPlan(
                executable=child.executable,
                arguments=child.arguments,
                healthy=fail,
            )
        return child

    return SessionGuardian(
        owner=owner,
        spec=_spec_for(owner),
        companions=(plan("identity"),),
        backend=plan("backend"),
        ingress=plan("ingress"),
        invalidate=invalidate,
        ingress_probe=ingress_probe,
        owner_fd=reader,
        heartbeat_timeout=timeout,
        probe_timeout=probe_timeout,
    )


async def test_backends_are_healthy_before_ingress_and_close_invalidates_first(
    tmp_path: Path, owner_pipe: tuple[int, int]
) -> None:
    with launch_owner(tmp_path / "alpha") as owner:
        guardian = _guardian(owner, owner_pipe[0])
        try:
            await guardian.start(permit_for(owner))
            assert guardian.running
            assert _events(owner) == [
                "start-identity",
                "healthy-identity",
                "start-backend",
                "healthy-backend",
                "start-ingress",
                "healthy-ingress",
                "ingress-probe",
            ]
        finally:
            await guardian.close()
        assert not guardian.running
        assert _events(owner)[-4:] == [
            "invalidate",
            "stop-ingress",
            "stop-backend",
            "stop-identity",
        ]
        assert all(child.process.returncode is not None for child in guardian.children)
        await guardian.close()
        assert _events(owner).count("invalidate") == 1


async def test_child_plan_snapshots_and_passes_private_environment(
    tmp_path: Path,
) -> None:
    from moneybin.mcp.remote.session import ChildPlan, SessionGuardian

    with launch_owner(tmp_path / "alpha") as owner:
        environment = {"IDENTITY_SECRET": "synthetic-private-value"}

        async def healthy(child: OwnedProcess) -> None:
            while not (owner.state_dir / "environment").exists():
                child.check_running()
                await asyncio.sleep(0.005)

        plan = ChildPlan(
            executable=Path(sys.executable),
            arguments=(
                "-c",
                "import os,pathlib,time; pathlib.Path('environment').write_text(os.environ['IDENTITY_SECRET']); time.sleep(60)",
            ),
            healthy=healthy,
            environment=environment,
        )
        environment.clear()
        assert "synthetic-private-value" not in repr(plan)
        assert "environment=" not in repr(plan)
        reader, writer = os.pipe()

        async def no_op() -> None:
            return

        guardian = SessionGuardian(
            owner=owner,
            spec=_spec_for(owner),
            companions=(),
            backend=plan,
            ingress=_plan(owner, "ingress"),
            invalidate=no_op,
            ingress_probe=no_op,
            owner_fd=reader,
        )
        try:
            os.write(writer, f"heartbeat {time.monotonic()}\n".encode())
            await guardian.start(permit_for(owner))
            assert (
                owner.state_dir / "environment"
            ).read_text() == "synthetic-private-value"
        finally:
            await guardian.close()
            os.close(writer)


@pytest.mark.parametrize(
    "failure",
    [
        "launch-identity",
        "health-identity",
        "launch-backend",
        "health-backend",
        "launch-ingress",
        "health-ingress",
        "ingress-probe",
    ],
)
async def test_any_startup_failure_rolls_back_all_started_children(
    tmp_path: Path, owner_pipe: tuple[int, int], failure: str
) -> None:
    from moneybin.mcp.remote.session import SessionGuardianError

    with launch_owner(tmp_path / "alpha") as owner:
        guardian = _guardian(owner, owner_pipe[0], failing=failure)
        with pytest.raises(SessionGuardianError):
            await guardian.start(permit_for(owner))
        assert not guardian.running
        assert "invalidate" in _events(owner)
        assert all(child.process.returncode is not None for child in guardian.children)
        if failure in {
            "launch-identity",
            "health-identity",
            "launch-backend",
            "health-backend",
        }:
            assert "start-ingress" not in _events(owner)


async def test_child_death_denies_and_reaps_only_its_own_profile(
    tmp_path: Path, owner_pipe: tuple[int, int]
) -> None:
    with launch_owner(tmp_path / "beta") as beta:
        other = OwnedProcess.launch(
            beta, Path(sys.executable), ("-c", "import time; time.sleep(60)")
        )
        try:
            with launch_owner(tmp_path / "alpha") as owner:
                guardian = _guardian(owner, owner_pipe[0])
                await guardian.start(permit_for(owner))
                guardian.children[0].process.kill()
                await asyncio.wait_for(guardian.wait_closed(), _HANG_SECONDS)
                assert guardian.failure is not None
                events = _events(owner)
                assert events.index("invalidate") < events.index("stop-ingress")
                assert all(c.process.returncode is not None for c in guardian.children)
                other.check_running()
        finally:
            other.stop(timeout=_HANG_SECONDS)


@pytest.mark.parametrize(
    "record", [b"", b"garbage\n", b"heartbeat nan\n", b"heartbeat -1\n", b"x" * 129]
)
async def test_owner_eof_or_malformed_record_invalidates_before_teardown(
    tmp_path: Path, owner_pipe: tuple[int, int], record: bytes
) -> None:
    with launch_owner(tmp_path / "alpha") as owner:
        guardian = _guardian(owner, owner_pipe[0])
        await guardian.start(permit_for(owner))
        if record:
            os.write(owner_pipe[1], record)
        else:
            os.close(owner_pipe[1])
        await asyncio.wait_for(guardian.wait_closed(), _HANG_SECONDS)
        assert guardian.failure is not None
        assert _events(owner)[-4:] == [
            "invalidate",
            "stop-ingress",
            "stop-backend",
            "stop-identity",
        ]
        assert all(c.process.returncode is not None for c in guardian.children)


async def test_suspended_owner_expires_without_a_record_and_never_restarts(
    tmp_path: Path, owner_pipe: tuple[int, int]
) -> None:
    with launch_owner(tmp_path / "alpha") as owner:
        guardian = _guardian(owner, owner_pipe[0])
        await guardian.start(permit_for(owner))
        assert guardian.running
        _age_owner(guardian, MAX_OWNER_AGE_SECONDS)
        await asyncio.wait_for(guardian.wait_closed(), _HANG_SECONDS)
        assert guardian.failure is not None
        assert _events(owner).count("start-ingress") == 1
        assert all(c.process.returncode is not None for c in guardian.children)


async def test_owner_eof_interrupts_a_hung_startup_health_probe(
    tmp_path: Path, owner_pipe: tuple[int, int]
) -> None:
    from moneybin.mcp.remote.session import (
        ChildPlan,
        SessionGuardian,
        SessionGuardianError,
    )

    with launch_owner(tmp_path / "alpha") as owner:
        ready = asyncio.Event()

        async def hung(child: OwnedProcess) -> None:
            await _plan(owner, "identity").healthy(child)
            ready.set()
            await asyncio.Event().wait()

        async def invalidate() -> None:
            _record(owner, "invalidate")

        async def probe() -> None:
            raise AssertionError("Ingress must not start")

        plan = _plan(owner, "identity")
        guardian = SessionGuardian(
            owner=owner,
            spec=_spec_for(owner),
            companions=(
                ChildPlan(
                    executable=plan.executable, arguments=plan.arguments, healthy=hung
                ),
            ),
            backend=_plan(owner, "backend"),
            ingress=_plan(owner, "ingress"),
            invalidate=invalidate,
            ingress_probe=probe,
            owner_fd=owner_pipe[0],
            probe_timeout=2 * _HANG_SECONDS,
        )
        task = asyncio.create_task(guardian.start(permit_for(owner)))
        await asyncio.wait_for(ready.wait(), _HANG_SECONDS)
        os.close(owner_pipe[1])
        with pytest.raises(SessionGuardianError):
            await asyncio.wait_for(task, _HANG_SECONDS)
        assert "start-backend" not in _events(owner)
        assert guardian.children[0].process.returncode is not None


@pytest.mark.parametrize("timeout", [0, -1, math.inf, math.nan, 3.01])
def test_owner_liveness_bound_must_be_finite_and_at_most_three_seconds(
    tmp_path: Path, owner_pipe: tuple[int, int], timeout: float
) -> None:
    with launch_owner(tmp_path / "alpha") as owner:
        with pytest.raises(ValueError):
            _guardian(owner, owner_pipe[0], timeout=timeout)


async def test_sigkill_of_owner_process_causes_real_pipe_eof_and_cleanup(
    tmp_path: Path,
) -> None:
    reader, writer = os.pipe()
    script = (
        "import os,sys,time; "
        "os.write(int(sys.argv[1]),f'heartbeat {time.monotonic()}\\n'.encode()); "
        "time.sleep(60)"
    )
    parent = subprocess.Popen(  # noqa: S603  # fixed synthetic owner program
        [sys.executable, "-c", script, str(writer)],
        pass_fds=(writer,),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    os.close(writer)
    try:
        with launch_owner(tmp_path / "alpha") as owner:
            guardian = _guardian(owner, reader)
            try:
                await guardian.start(permit_for(owner))
                parent.kill()
                parent.wait(timeout=_HANG_SECONDS)
                await asyncio.wait_for(guardian.wait_closed(), _HANG_SECONDS)
                assert _events(owner)[-4:] == [
                    "invalidate",
                    "stop-ingress",
                    "stop-backend",
                    "stop-identity",
                ]
                assert all(c.process.returncode is not None for c in guardian.children)
            finally:
                await guardian.close()
    finally:
        if parent.poll() is None:
            parent.kill()
        parent.wait(timeout=_HANG_SECONDS)
        with suppress(OSError):
            os.close(reader)


async def test_fresh_heartbeats_keep_children_running_but_cannot_restart_closed_session(
    tmp_path: Path, owner_pipe: tuple[int, int]
) -> None:
    from moneybin.mcp.remote.session import SessionGuardianError

    with launch_owner(tmp_path / "alpha") as owner:
        guardian = _guardian(owner, owner_pipe[0])
        try:
            await guardian.start(permit_for(owner))
            step = MAX_OWNER_AGE_SECONDS / 2
            for beat in range(1, 5):
                stamp = time.monotonic() + beat * step
                os.write(owner_pipe[1], f"heartbeat {stamp}\n".encode())
                _age_owner(guardian, step)
                assert guardian.running
            assert "invalidate" not in _events(owner)
        finally:
            await guardian.close()
        with pytest.raises(SessionGuardianError):
            await guardian.start(permit_for(owner))
        assert _events(owner).count("start-ingress") == 1


async def test_buffered_old_heartbeat_cannot_extend_owner_liveness(
    tmp_path: Path, owner_pipe: tuple[int, int]
) -> None:
    with launch_owner(tmp_path / "alpha") as owner:
        guardian = _guardian(owner, owner_pipe[0])
        await guardian.start(permit_for(owner))
        os.write(owner_pipe[1], f"heartbeat {time.monotonic() - 10}\n".encode())
        await asyncio.wait_for(guardian.wait_closed(), _HANG_SECONDS)
        assert guardian.failure is not None
        assert all(c.process.returncode is not None for c in guardian.children)


@pytest.mark.parametrize("change", ["none", "node", "routes", "hang"])
async def test_saved_ingress_validation_is_bounded_and_mismatch_rolls_back(
    tmp_path: Path, owner_pipe: tuple[int, int], change: str
) -> None:
    from moneybin.mcp.remote.ingress import TailscaleIngress
    from moneybin.mcp.remote.session import SessionGuardianError
    from moneybin.services.remote_access.models import ProfileDeployment

    with launch_owner(tmp_path / "alpha") as owner:
        plan = TailscaleIngress(
            deployment=ProfileDeployment(
                profile_id="synthetic-a",
                resource_url="https://node-a.tail123.ts.net/mcp",
                identity_issuer="https://node-a.tail123.ts.net:8443",
                owner_subject="synthetic-owner",
                state_dir=owner.state_dir,
            ),
            generation=owner.generation,
            cli_path=Path("/synthetic/tailscale"),
            daemon_path=Path("/synthetic/tailscaled"),
        )

        async def readback() -> None:
            if change == "hang":
                await asyncio.Event().wait()
            plan.validate_status(
                {
                    "BackendState": "Running",
                    "Self": {
                        "ID": "other-node" if change == "node" else "synthetic-node",
                        "DNSName": "node-a.tail123.ts.net.",
                    },
                },
                expected_node_id="synthetic-node",
            )
            config = {
                "TCP": {"443": {"HTTPS": True}, "8443": {"HTTPS": True}},
                "Web": {
                    "node-a.tail123.ts.net:443": {
                        "Handlers": {"/": {"Proxy": "unix:mcp.sock"}}
                    },
                    "node-a.tail123.ts.net:8443": {
                        "Handlers": {"/": {"Proxy": "unix:identity.sock"}}
                    },
                },
                "AllowFunnel": {
                    "node-a.tail123.ts.net:443": change != "routes",
                    "node-a.tail123.ts.net:8443": True,
                },
            }
            plan.validate_serve_config(config)

        guardian = _guardian(
            owner,
            owner_pipe[0],
            readback=readback,
            probe_timeout=1 if change == "hang" else _HANG_SECONDS,
        )
        try:
            if change == "none":
                await guardian.start(permit_for(owner))
                assert guardian.running
            else:
                with pytest.raises(SessionGuardianError):
                    await guardian.start(permit_for(owner))
                assert all(c.process.returncode is not None for c in guardian.children)
        finally:
            await guardian.close()


async def test_fresh_owner_record_cannot_revive_session_after_blocked_startup(
    tmp_path: Path, owner_pipe: tuple[int, int]
) -> None:
    from moneybin.mcp.remote.session import SessionGuardianError

    async def blocked_readback() -> None:
        _age_owner(guardian, MAX_OWNER_AGE_SECONDS)
        stamp = time.monotonic() + MAX_OWNER_AGE_SECONDS
        os.write(owner_pipe[1], f"heartbeat {stamp}\n".encode())

    with launch_owner(tmp_path / "alpha") as owner:
        guardian = _guardian(owner, owner_pipe[0], readback=blocked_readback)
        try:
            with pytest.raises(SessionGuardianError):
                await guardian.start(permit_for(owner))
            assert not guardian.running
            assert "ingress-probe" in _events(owner)
            assert "invalidate" in _events(owner)
            assert all(
                child.process.returncode is not None for child in guardian.children
            )
        finally:
            await guardian.close()


@pytest.mark.parametrize(
    "descriptors", [(True,), (-1,), (0,), (1,), (2,), (3, 3), (3.1,)]
)
def test_child_plan_rejects_ambiguous_or_duplicate_inheritance(
    tmp_path: Path, descriptors: tuple[int, ...]
) -> None:
    from moneybin.mcp.remote.session import ChildPlan

    async def healthy(child: OwnedProcess) -> None:
        return

    with pytest.raises(ValueError):
        ChildPlan(
            executable=Path(sys.executable),
            arguments=(),
            healthy=healthy,
            pass_fds=descriptors,
        )


async def test_worker_heartbeat_starts_before_backend_health_and_only_worker_inherits(
    tmp_path: Path, owner_pipe: tuple[int, int]
) -> None:
    from moneybin.mcp.remote.owner_liveness import OwnerHeartbeatWriter
    from moneybin.mcp.remote.session import ChildPlan, SessionGuardian

    worker_reader, worker_writer = os.pipe()
    writer = OwnerHeartbeatWriter(worker_writer)
    with launch_owner(tmp_path / "alpha") as owner:

        def plan(name: str, *, worker: bool) -> ChildPlan:
            script = """
import os,pathlib,sys,time
name=sys.argv[1]
fds=[int(value) for value in sys.argv[2:]]
opened=[]
for fd in fds:
    try:
        os.fstat(fd)
        opened.append(fd)
    except OSError:
        pass
pathlib.Path(name+'.fds').write_text(','.join(str(fd) for fd in opened))
if name=='backend':
    record=os.read(fds[0],128)
    assert record.startswith(b'heartbeat ') and record.endswith(b'\\n')
pathlib.Path(name+'.ready').touch()
while True:
    time.sleep(.02)
"""

            async def healthy(child: OwnedProcess) -> None:
                while not (owner.state_dir / f"{name}.ready").exists():
                    child.check_running()
                    await asyncio.sleep(0.005)
                assert not guardian.running

            return ChildPlan(
                executable=Path(sys.executable),
                arguments=(
                    "-c",
                    script,
                    name,
                    str(worker_reader),
                    str(worker_writer),
                    str(owner_pipe[0]),
                    str(owner_pipe[1]),
                ),
                healthy=healthy,
                pass_fds=(worker_reader,) if worker else (),
            )

        async def no_op() -> None:
            return

        guardian = SessionGuardian(
            owner=owner,
            spec=_spec_for(owner),
            companions=(),
            backend=plan("backend", worker=True),
            ingress=plan("ingress", worker=False),
            invalidate=no_op,
            ingress_probe=no_op,
            owner_fd=owner_pipe[0],
            worker_heartbeat=writer,
        )
        try:
            await guardian.start(permit_for(owner))
            assert guardian.running
            assert (owner.state_dir / "backend.fds").read_text() == str(worker_reader)
            assert (owner.state_dir / "ingress.fds").read_text() == ""
        finally:
            await guardian.close()
            os.close(worker_reader)
        with pytest.raises(OSError):
            os.fstat(worker_writer)


@pytest.mark.parametrize("root_failure", ["eof", "stale", "malformed"])
async def test_root_failure_closes_worker_pipe_before_invalidation(
    tmp_path: Path, owner_pipe: tuple[int, int], root_failure: str
) -> None:
    from moneybin.mcp.remote.owner_liveness import (
        OwnerHeartbeatWriter,
        OwnerLiveness,
        OwnerLivenessError,
    )
    from moneybin.mcp.remote.session import SessionGuardian

    reader, writer_fd = os.pipe()
    worker = OwnerLiveness(reader)
    writer = OwnerHeartbeatWriter(writer_fd)
    with launch_owner(tmp_path / "alpha") as owner:
        invalidated = asyncio.Event()

        async def invalidate() -> None:
            with pytest.raises(OSError):
                os.fstat(writer_fd)
            with pytest.raises(OwnerLivenessError):
                worker.check()
            invalidated.set()

        async def no_op() -> None:
            return

        guardian = SessionGuardian(
            owner=owner,
            spec=_spec_for(owner),
            companions=(),
            backend=_plan(owner, "backend"),
            ingress=_plan(owner, "ingress"),
            invalidate=invalidate,
            ingress_probe=no_op,
            owner_fd=owner_pipe[0],
            worker_heartbeat=writer,
        )
        try:
            await guardian.start(permit_for(owner))
            assert worker.alive
            if root_failure == "eof":
                os.close(owner_pipe[1])
            elif root_failure == "malformed":
                os.write(owner_pipe[1], b"malformed\n")
            else:
                _age_owner(guardian, MAX_OWNER_AGE_SECONDS)
            await asyncio.wait_for(guardian.wait_closed(), _HANG_SECONDS)
            assert invalidated.is_set()
            assert guardian.failure is not None
            assert not worker.alive
            assert all(
                child.process.returncode is not None for child in guardian.children
            )
        finally:
            await guardian.close()
            worker.close()


async def test_cancelled_startup_closes_worker_writer_before_invalidation(
    tmp_path: Path,
) -> None:
    from moneybin.mcp.remote.owner_liveness import OwnerHeartbeatWriter, OwnerLiveness
    from moneybin.mcp.remote.session import ChildPlan, SessionGuardian

    with launch_owner(tmp_path / "alpha") as owner, ExitStack() as stack:
        # Cold worker imports can outlast the single synthetic owner heartbeat.
        spec = _spec_for(owner)
        owner_fd, _ = stack.enter_context(_owner_pipe())
        reader, writer_fd = os.pipe()
        worker = OwnerLiveness(reader)
        writer = OwnerHeartbeatWriter(writer_fd)
        stack.callback(worker.close)
        stack.callback(writer.close)
        entered = asyncio.Event()
        invalidated = asyncio.Event()

        async def hung(child: OwnedProcess) -> None:
            await _plan(owner, "backend").healthy(child)
            assert worker.alive
            entered.set()
            await asyncio.Event().wait()

        async def invalidate() -> None:
            with pytest.raises(OSError):
                os.fstat(writer_fd)
            invalidated.set()

        async def no_op() -> None:
            return

        backend = _plan(owner, "backend")
        guardian = SessionGuardian(
            owner=owner,
            spec=spec,
            companions=(),
            backend=ChildPlan(
                executable=backend.executable, arguments=backend.arguments, healthy=hung
            ),
            ingress=_plan(owner, "ingress"),
            invalidate=invalidate,
            ingress_probe=no_op,
            owner_fd=owner_fd,
            worker_heartbeat=writer,
        )
        task = asyncio.create_task(guardian.start(permit_for(owner)))
        try:
            await asyncio.wait_for(entered.wait(), _HANG_SECONDS)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(task, _HANG_SECONDS)
            assert invalidated.is_set()
            assert not worker.alive
            assert not (owner.state_dir / "ingress.ready").exists()
        finally:
            await guardian.close()


async def test_worker_writer_waits_for_root_and_renews_only_while_root_is_live(
    tmp_path: Path,
) -> None:
    from moneybin.mcp.remote.owner_liveness import OwnerHeartbeatWriter
    from moneybin.mcp.remote.session import SessionGuardian

    root_reader, root_writer = os.pipe()
    worker_reader, worker_writer = os.pipe()
    os.set_blocking(worker_reader, False)
    writer = OwnerHeartbeatWriter(worker_writer)
    with launch_owner(tmp_path / "alpha") as owner:

        async def no_op() -> None:
            return

        guardian = SessionGuardian(
            owner=owner,
            spec=_spec_for(owner),
            companions=(),
            backend=_plan(owner, "backend"),
            ingress=_plan(owner, "ingress"),
            invalidate=no_op,
            ingress_probe=no_op,
            owner_fd=root_reader,
            worker_heartbeat=writer,
        )
        start = asyncio.create_task(guardian.start(permit_for(owner)))

        async def root_heartbeats() -> None:
            while True:
                os.write(root_writer, f"heartbeat {time.monotonic()}\n".encode())
                await asyncio.sleep(0.1)

        producer: asyncio.Task[None] | None = None
        try:
            await asyncio.sleep(0.04)
            with pytest.raises(BlockingIOError):
                os.read(worker_reader, 4096)
            assert not guardian.children
            producer = asyncio.create_task(root_heartbeats())
            await asyncio.wait_for(start, _HANG_SECONDS)
            initial = os.read(worker_reader, 4096).splitlines()
            assert len(initial) == 1
            async with asyncio.timeout(_HANG_SECONDS):
                while True:
                    try:
                        renewal = os.read(worker_reader, 4096).splitlines()
                        break
                    except BlockingIOError:
                        await asyncio.sleep(0.01)
            assert len(renewal) == 1
            assert float(renewal[0].split()[1]) > float(initial[0].split()[1])
            await guardian.close()
            assert os.read(worker_reader, 4096) == b""
        finally:
            if producer is not None:
                producer.cancel()
                with suppress(asyncio.CancelledError):
                    await producer
            await guardian.close()
            os.close(root_writer)
            os.close(worker_reader)


async def test_slow_child_check_cannot_emit_heartbeat_after_root_expiry(
    tmp_path: Path, owner_pipe: tuple[int, int], monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin.mcp.remote.owner_liveness import OwnerHeartbeatWriter
    from moneybin.mcp.remote.session import SessionGuardian, SessionGuardianError

    worker_reader, worker_writer = os.pipe()
    os.set_blocking(worker_reader, False)
    writer = OwnerHeartbeatWriter(worker_writer)
    with launch_owner(tmp_path / "alpha") as owner:
        observed: list[bytes] = []

        async def invalidate() -> None:
            observed.append(os.read(worker_reader, 4096))

        async def no_op() -> None:
            return

        guardian = SessionGuardian(
            owner=owner,
            spec=_spec_for(owner),
            companions=(),
            backend=_plan(owner, "backend"),
            ingress=_plan(owner, "ingress"),
            invalidate=invalidate,
            ingress_probe=no_op,
            owner_fd=owner_pipe[0],
            worker_heartbeat=writer,
        )
        # Stall the real monitor boundary without replacing its child checks.
        actual_check = guardian._check_children  # pyright: ignore[reportPrivateUsage]
        delayed = False

        def delayed_check() -> None:
            nonlocal delayed
            actual_check()
            if not delayed:
                delayed = True
                _age_owner(guardian, MAX_OWNER_AGE_SECONDS)

        monkeypatch.setattr(guardian, "_check_children", delayed_check)
        try:
            with pytest.raises(SessionGuardianError):
                await asyncio.wait_for(guardian.start(permit_for(owner)), _HANG_SECONDS)
            assert observed == [b""]
        finally:
            await guardian.close()
            os.close(worker_reader)


@pytest.mark.parametrize("owner_failure", ["expired", "eof"])
async def test_owner_loss_during_backend_health_never_launches_ingress(
    tmp_path: Path,
    owner_pipe: tuple[int, int],
    owner_failure: str,
) -> None:
    from moneybin.mcp.remote.session import (
        ChildPlan,
        SessionGuardian,
        SessionGuardianError,
    )

    with launch_owner(tmp_path / "alpha") as owner:
        backend = _plan(owner, "backend")

        async def healthy(child: OwnedProcess) -> None:
            await backend.healthy(child)
            # The watchdog cannot run between this health callback and the
            # next child launch, so the launch itself must notice.
            if owner_failure == "expired":
                _age_owner(guardian, MAX_OWNER_AGE_SECONDS)
            else:
                os.close(owner_pipe[1])

        async def invalidate() -> None:
            _record(owner, "invalidate")

        async def ingress_probe() -> None:
            return None

        guardian = SessionGuardian(
            owner=owner,
            spec=_spec_for(owner),
            companions=(),
            backend=ChildPlan(
                executable=backend.executable,
                arguments=backend.arguments,
                healthy=healthy,
            ),
            ingress=_plan(owner, "ingress"),
            invalidate=invalidate,
            ingress_probe=ingress_probe,
            owner_fd=owner_pipe[0],
            probe_timeout=_HANG_SECONDS,
        )
        try:
            with pytest.raises(SessionGuardianError):
                await guardian.start(permit_for(owner))
            assert len(guardian.children) == 1
            assert all(
                child.process.returncode is not None for child in guardian.children
            )
        finally:
            await guardian.close()


async def test_start_requires_bound_active_launch_before_any_child(
    tmp_path: Path, owner_pipe: tuple[int, int]
) -> None:
    from moneybin.services.remote_access.launch_gate import ProfileLaunchError
    from tests.moneybin.test_services.test_remote_launch_gate import (
        launch_owner,
        permit_for,
    )

    with launch_owner(tmp_path / "fenced") as owner:
        guardian = _guardian(owner, owner_pipe[0])
        launch = permit_for(owner)
        try:
            with pytest.raises(TypeError):
                await guardian.start()  # pyright: ignore[reportCallIssue]  # intentional missing mandatory startup permit
            assert guardian.children == ()
            with launch_owner(tmp_path / "other-fenced") as other:
                with pytest.raises(ProfileLaunchError):
                    await guardian.start(permit_for(other))
            assert guardian.children == ()
            launch.end_startup()
            with pytest.raises(ProfileLaunchError):
                await guardian.start(launch)
            assert guardian.children == ()
        finally:
            await guardian.close()


async def test_profile_session_releases_config_after_readiness_but_owns_children_until_exit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, owner_pipe: tuple[int, int]
) -> None:
    from moneybin.mcp.remote.session import SessionGuardian, profile_session
    from moneybin.mcp.remote.worker import WorkerSpec
    from moneybin.services.profile_config import profile_config_transaction
    from moneybin.services.remote_access.supervisor import ProfileOwnershipError
    from tests.moneybin.test_services.test_remote_launch_gate import saved_profile

    home = tmp_path / "home"
    profile, deployment, config, database = saved_profile(home, tmp_path / "session")
    monkeypatch.setenv("MONEYBIN_HOME", str(home))
    spec = WorkerSpec(
        deployment=deployment,
        config=config,
        database_path=database,
        approved_redirect_uris=("https://client.example.test/callback",),
    )

    async def noop() -> None:
        pass

    def build(launch: ProfileLaunch) -> SessionGuardian:
        return SessionGuardian(
            owner=launch.owner,
            spec=spec,
            companions=(),
            backend=_plan(launch.owner, "backend"),
            ingress=_plan(launch.owner, "ingress"),
            invalidate=noop,
            ingress_probe=noop,
            owner_fd=owner_pipe[0],
        )

    async with profile_session(
        profile, spec, build, startup_timeout=_HANG_SECONDS
    ) as guardian:
        assert guardian.running
        with profile_config_transaction(
            home / "profiles" / profile, blocking=False
        ) as tx:
            assert tx.read()["mcp"]
        with pytest.raises(ProfileOwnershipError):
            ProfileOwnership(deployment.state_dir)
    assert all(child.process.poll() is not None for child in guardian.children)
    with ProfileOwnership(deployment.state_dir):
        pass
    assert not database.exists()


async def test_cancelled_profile_startup_reaps_children_before_releasing_both_locks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, owner_pipe: tuple[int, int]
) -> None:
    from moneybin.mcp.remote.session import SessionGuardian, profile_session
    from moneybin.mcp.remote.worker import WorkerSpec
    from moneybin.services.profile_config import profile_config_transaction
    from tests.moneybin.test_services.test_remote_launch_gate import saved_profile

    home = tmp_path / "home"
    profile, deployment, config, database = saved_profile(home, tmp_path / "cancelled")
    monkeypatch.setenv("MONEYBIN_HOME", str(home))
    spec = WorkerSpec(
        deployment=deployment,
        config=config,
        database_path=database,
        approved_redirect_uris=("https://client.example.test/callback",),
    )
    guardians: list[SessionGuardian] = []
    ready = asyncio.Event()

    async def noop() -> None:
        pass

    def build(launch: ProfileLaunch) -> SessionGuardian:
        plan = _plan(launch.owner, "backend")

        async def blocked(child: OwnedProcess) -> None:
            await plan.healthy(child)
            ready.set()
            await asyncio.Event().wait()

        guardian = SessionGuardian(
            owner=launch.owner,
            spec=spec,
            companions=(),
            backend=replace(plan, healthy=blocked),
            ingress=_plan(launch.owner, "ingress"),
            invalidate=noop,
            ingress_probe=noop,
            owner_fd=owner_pipe[0],
        )
        guardians.append(guardian)
        return guardian

    async def startup() -> None:
        async with profile_session(profile, spec, build, startup_timeout=_HANG_SECONDS):
            pytest.fail("Blocked startup yielded a session")

    task = asyncio.create_task(startup())
    await asyncio.wait_for(ready.wait(), _HANG_SECONDS)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert len(guardians[0].children) == 1
    assert all(child.process.poll() is not None for child in guardians[0].children)
    with profile_config_transaction(home / "profiles" / profile, blocking=False):
        with ProfileOwnership(deployment.state_dir):
            pass


async def test_same_loop_disable_finishes_while_startup_waits_then_refuses_before_children(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin.mcp.remote.session import profile_session
    from moneybin.mcp.remote.worker import WorkerSpec
    from moneybin.services.remote_access.disable import disable_remote_access
    from moneybin.services.remote_access.launch_gate import ProfileLaunchError
    from tests.moneybin.test_services.test_remote_launch_gate import saved_profile

    home = tmp_path / "home"
    profile, deployment, config, database = saved_profile(home, tmp_path / "remote")
    monkeypatch.setenv("MONEYBIN_HOME", str(home))
    spec = WorkerSpec(
        deployment=deployment,
        config=config,
        database_path=database,
        approved_redirect_uris=("https://client.example.test/callback",),
    )
    stopping = asyncio.Event()
    finish_stop = asyncio.Event()

    async def stop(_self: object) -> None:
        stopping.set()
        await finish_stop.wait()
        raise OSError("Synthetic unavailable worker")

    monkeypatch.setattr(
        "moneybin.services.remote_access.disable.RemoteOperatorClient.stop", stop
    )
    disabled = asyncio.create_task(disable_remote_access(profile))
    await asyncio.wait_for(stopping.wait(), _HANG_SECONDS)

    def unexpected_build(_launch: ProfileLaunch) -> SessionGuardian:
        pytest.fail("Disabled startup built child plans")

    async def start() -> None:
        async with profile_session(
            profile, spec, unexpected_build, startup_timeout=_HANG_SECONDS
        ):
            pytest.fail("Disabled startup admitted")

    started = asyncio.create_task(start())
    try:
        for _ in range(5):
            await asyncio.sleep(0.02)
            assert not started.done()
        finish_stop.set()
        receipt = await asyncio.wait_for(disabled, _HANG_SECONDS)
        assert receipt.persisted_disabled_verified
        with pytest.raises(ProfileLaunchError):
            await asyncio.wait_for(started, _HANG_SECONDS)
        assert not database.exists()
        assert not (deployment.state_dir / "control.sock").exists()
    finally:
        finish_stop.set()
        for task in (disabled, started):
            task.cancel()
        await asyncio.gather(disabled, started, return_exceptions=True)


async def test_session_profile_mismatch_refuses_before_config_io(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin.mcp.remote.session import profile_session
    from moneybin.mcp.remote.worker import WorkerSpec
    from moneybin.services.remote_access.launch_gate import ProfileLaunchError
    from tests.moneybin.test_services.test_remote_launch_gate import saved_profile

    home = tmp_path / "home"
    _, deployment, config, database = saved_profile(home, tmp_path / "remote")
    monkeypatch.setenv("MONEYBIN_HOME", str(home))
    wrong = home / "profiles" / "other-profile"
    wrong.mkdir()
    spec = WorkerSpec(
        deployment=deployment,
        config=config,
        database_path=database,
        approved_redirect_uris=("https://client.example.test/callback",),
    )

    def unexpected_build(_launch: ProfileLaunch) -> SessionGuardian:
        pytest.fail("Mismatched profile built child plans")

    with pytest.raises(ProfileLaunchError):
        async with profile_session(
            "other-profile", spec, unexpected_build, startup_timeout=_HANG_SECONDS
        ):
            pytest.fail("Mismatched profile admitted")
    assert list(wrong.iterdir()) == []
    assert not deployment.state_dir.exists()
