"""Real synthetic children exercise one profile's bounded session guardian."""

from __future__ import annotations

import asyncio
import math
import os
import subprocess  # noqa: S404  # synthetic local owner only
import sys
import time
from collections.abc import Awaitable, Callable, Iterator
from contextlib import suppress
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from moneybin.mcp.remote.processes import OwnedProcess
from moneybin.mcp.remote.supervisor import ProfileOwnership

if TYPE_CHECKING:
    from moneybin.mcp.remote.session import ChildPlan, SessionGuardian

pytestmark = pytest.mark.unit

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


@pytest.fixture
def owner_pipe() -> Iterator[tuple[int, int]]:
    reader, writer = os.pipe()
    try:
        os.write(writer, f"heartbeat {time.monotonic()}\n".encode())
        yield reader, writer
    finally:
        for descriptor in (reader, writer):
            with suppress(OSError):
                os.close(descriptor)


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


def _guardian(
    owner: ProfileOwnership,
    reader: int,
    *,
    timeout: float = 1.0,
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
        companions=(plan("identity"),),
        backend=plan("backend"),
        ingress=plan("ingress"),
        invalidate=invalidate,
        ingress_probe=ingress_probe,
        owner_fd=reader,
        heartbeat_timeout=timeout,
        probe_timeout=0.3,
        stop_timeout=0.1,
    )


async def test_backends_are_healthy_before_ingress_and_close_invalidates_first(
    tmp_path: Path, owner_pipe: tuple[int, int]
) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        guardian = _guardian(owner, owner_pipe[0])
        try:
            await guardian.start()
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

    with ProfileOwnership(tmp_path / "alpha") as owner:
        guardian = _guardian(owner, owner_pipe[0], failing=failure)
        with pytest.raises(SessionGuardianError):
            await guardian.start()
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
    with ProfileOwnership(tmp_path / "beta") as beta:
        other = OwnedProcess.launch(
            beta, Path(sys.executable), ("-c", "import time; time.sleep(60)")
        )
        try:
            with ProfileOwnership(tmp_path / "alpha") as owner:
                guardian = _guardian(owner, owner_pipe[0])
                await guardian.start()
                guardian.children[0].process.kill()
                await asyncio.wait_for(guardian.wait_closed(), 2)
                assert guardian.failure is not None
                events = _events(owner)
                assert events.index("invalidate") < events.index("stop-ingress")
                assert all(c.process.returncode is not None for c in guardian.children)
                other.check_running()
        finally:
            other.stop(timeout=0.1)


@pytest.mark.parametrize(
    "record", [b"", b"garbage\n", b"heartbeat nan\n", b"heartbeat -1\n", b"x" * 129]
)
async def test_owner_eof_or_malformed_record_invalidates_before_teardown(
    tmp_path: Path, owner_pipe: tuple[int, int], record: bytes
) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        guardian = _guardian(owner, owner_pipe[0])
        await guardian.start()
        if record:
            os.write(owner_pipe[1], record)
        else:
            os.close(owner_pipe[1])
        await asyncio.wait_for(guardian.wait_closed(), 2)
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
    with ProfileOwnership(tmp_path / "alpha") as owner:
        guardian = _guardian(owner, owner_pipe[0], timeout=0.5)
        start = time.monotonic()
        await guardian.start()
        await asyncio.wait_for(guardian.wait_closed(), 2)
        assert time.monotonic() - start < 1.5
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

    with ProfileOwnership(tmp_path / "alpha") as owner:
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
            heartbeat_timeout=1,
            probe_timeout=1,
            stop_timeout=0.1,
        )
        task = asyncio.create_task(guardian.start())
        await asyncio.wait_for(ready.wait(), 1)
        os.close(owner_pipe[1])
        with pytest.raises(SessionGuardianError):
            await asyncio.wait_for(task, 1)
        assert "start-backend" not in _events(owner)
        assert guardian.children[0].process.returncode is not None


@pytest.mark.parametrize("timeout", [0, -1, math.inf, math.nan, 3.01])
def test_owner_liveness_bound_must_be_finite_and_at_most_three_seconds(
    tmp_path: Path, owner_pipe: tuple[int, int], timeout: float
) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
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
        with ProfileOwnership(tmp_path / "alpha") as owner:
            guardian = _guardian(owner, reader)
            try:
                await guardian.start()
                parent.kill()
                parent.wait(timeout=1)
                await asyncio.wait_for(guardian.wait_closed(), 1)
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
        parent.wait(timeout=1)
        with suppress(OSError):
            os.close(reader)


async def test_fresh_heartbeats_keep_children_running_but_cannot_restart_closed_session(
    tmp_path: Path, owner_pipe: tuple[int, int]
) -> None:
    from moneybin.mcp.remote.session import SessionGuardianError

    with ProfileOwnership(tmp_path / "alpha") as owner:
        guardian = _guardian(owner, owner_pipe[0], timeout=0.5)
        try:
            await guardian.start()
            for _ in range(4):
                await asyncio.sleep(0.15)
                os.write(owner_pipe[1], f"heartbeat {time.monotonic()}\n".encode())
            assert guardian.running
            assert "invalidate" not in _events(owner)
        finally:
            await guardian.close()
        with pytest.raises(SessionGuardianError):
            await guardian.start()
        assert _events(owner).count("start-ingress") == 1


async def test_buffered_old_heartbeat_cannot_extend_owner_liveness(
    tmp_path: Path, owner_pipe: tuple[int, int]
) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        guardian = _guardian(owner, owner_pipe[0])
        await guardian.start()
        os.write(owner_pipe[1], f"heartbeat {time.monotonic() - 10}\n".encode())
        await asyncio.wait_for(guardian.wait_closed(), 1)
        assert guardian.failure is not None
        assert all(c.process.returncode is not None for c in guardian.children)


@pytest.mark.parametrize("change", ["none", "node", "routes", "hang"])
async def test_saved_ingress_validation_is_bounded_and_mismatch_rolls_back(
    tmp_path: Path, owner_pipe: tuple[int, int], change: str
) -> None:
    from moneybin.mcp.remote.ingress import TailscaleIngress
    from moneybin.mcp.remote.models import ProfileDeployment
    from moneybin.mcp.remote.session import SessionGuardianError

    with ProfileOwnership(tmp_path / "alpha") as owner:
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

        guardian = _guardian(owner, owner_pipe[0], readback=readback)
        try:
            if change == "none":
                await guardian.start()
                assert guardian.running
            else:
                with pytest.raises(SessionGuardianError):
                    await guardian.start()
                assert all(c.process.returncode is not None for c in guardian.children)
        finally:
            await guardian.close()
