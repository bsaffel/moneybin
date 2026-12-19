"""Synthetic descriptor handoffs compose with the existing session guardian."""

from __future__ import annotations

import asyncio
import fcntl
import json
import os
import select
import stat
import sys
import time
from collections.abc import Iterator
from contextlib import suppress
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from moneybin.config import RemoteMCPConfig
from moneybin.mcp.remote.processes import OwnedProcess, OwnedProcessError
from moneybin.mcp.remote.session import ChildPlan, SessionGuardian, SessionGuardianError
from moneybin.mcp.remote.worker import WorkerSpec
from moneybin.mcp.remote.worker_launch import (
    WorkerLaunchError,
    prepare_worker_backend,
)
from moneybin.services.remote_access.models import ProfileDeployment
from moneybin.services.remote_access.supervisor import ProfileOwnership


@pytest.fixture
def owner_pipe() -> Iterator[tuple[int, int]]:
    reader, writer = os.pipe()
    try:
        yield reader, writer
    finally:
        for descriptor in (reader, writer):
            with suppress(OSError):
                os.close(descriptor)


def spec_for(owner: ProfileOwnership, *, redirects: int = 1) -> WorkerSpec:
    deployment = ProfileDeployment(
        profile_id="synthetic-worker-launch",
        resource_url="https://mcp.example.test/mcp",
        identity_issuer="https://id.example.test",
        owner_subject="synthetic-owner",
        state_dir=owner.state_dir,
    )
    return WorkerSpec(
        deployment=deployment,
        config=RemoteMCPConfig(
            enabled=True,
            resource_url=deployment.resource_url,
            identity_issuer=deployment.identity_issuer,
            owner_subject=deployment.owner_subject,
            state_dir=deployment.state_dir,
            upstream_client_id="synthetic-client",
        ),
        database_path=owner.state_dir / "never-opened.duckdb",
        approved_redirect_uris=tuple(
            f"https://client.example.test/{index}/" + "x" * 1700
            for index in range(redirects)
        ),
    )


async def healthy_noop(child: OwnedProcess) -> None:
    child.check_running()


def assert_closed(descriptors: tuple[int, ...]) -> None:
    for descriptor in descriptors:
        with pytest.raises(OSError):
            os.fstat(descriptor)


def test_plan_uses_isolated_worker_exact_descriptors_and_no_prefill(
    tmp_path: Path, owner_pipe: tuple[int, int]
) -> None:
    with ProfileOwnership(tmp_path / "remote") as owner:
        with prepare_worker_backend(
            owner, spec_for(owner), owner_fd=owner_pipe[0], healthy=healthy_noop
        ) as plan:
            assert plan.executable == Path(sys.executable)
            assert plan.arguments[:3] == ("-I", "-m", "moneybin.mcp.remote.worker")
            options = dict(zip(plan.arguments[3::2], plan.arguments[4::2], strict=True))
            assert set(options) == {
                "--spec-fd",
                "--lock-fd",
                "--owner-fd",
                "--generation",
            }
            assert options["--generation"] == owner.generation
            descriptors = tuple(
                int(options[name]) for name in ("--spec-fd", "--lock-fd", "--owner-fd")
            )
            assert plan.pass_fds == descriptors
            assert len(set(descriptors)) == 3
            assert all(descriptor >= 3 for descriptor in descriptors)
            assert owner_pipe[0] not in descriptors
            assert stat.S_ISFIFO(os.fstat(descriptors[0]).st_mode)
            assert stat.S_ISFIFO(os.fstat(descriptors[2]).st_mode)
            assert (
                fcntl.fcntl(descriptors[0], fcntl.F_GETFL) & os.O_ACCMODE == os.O_RDONLY
            )
            assert (
                fcntl.fcntl(descriptors[2], fcntl.F_GETFL) & os.O_ACCMODE == os.O_RDONLY
            )
            assert select.select([descriptors[0]], [], [], 0)[0] == []
            assert plan.cwd == owner.state_dir
            assert dict(plan.environment) == {}
            assert list(owner.runtime_dir.iterdir()) == []
        assert_closed(descriptors)
        os.fstat(owner_pipe[0])
        assert not spec_for(owner).database_path.exists()


@pytest.mark.parametrize(
    "invalid", ["wrong-owner", "overlimit", "bad-type", "writer", "not-pipe"]
)
def test_invalid_handoff_refuses_before_allocating_pipe(
    tmp_path: Path,
    owner_pipe: tuple[int, int],
    monkeypatch: pytest.MonkeyPatch,
    invalid: str,
) -> None:
    with ProfileOwnership(tmp_path / "remote") as owner:
        spec = spec_for(owner, redirects=20 if invalid == "overlimit" else 1)
        if invalid == "wrong-owner":
            spec = spec.model_copy(
                update={
                    "deployment": spec.deployment.model_copy(
                        update={"state_dir": tmp_path / "other"}
                    )
                }
            )
        elif invalid == "bad-type":
            spec = spec.model_copy(
                update={"approved_redirect_uris": ["https://client.example.test"]}
            )
        descriptor = owner_pipe[1] if invalid == "writer" else owner_pipe[0]
        if invalid == "not-pipe":
            descriptor = os.open(os.devnull, os.O_RDONLY)

        def unexpected_pipe() -> tuple[int, int]:
            raise AssertionError("Invalid handoff allocated descriptors")

        monkeypatch.setattr(os, "pipe", unexpected_pipe)
        try:
            with pytest.raises(WorkerLaunchError):
                with prepare_worker_backend(
                    owner, spec, owner_fd=descriptor, healthy=healthy_noop
                ):
                    pytest.fail("Invalid handoff accepted")
        finally:
            if invalid == "not-pipe":
                os.close(descriptor)
        assert list(owner.runtime_dir.iterdir()) == []


_READER = r"""
import argparse,json,os,stat,time
from pathlib import Path
from moneybin.mcp.remote.worker import _read_spec
from moneybin.mcp.remote.owner_liveness import OwnerLiveness,OwnerLivenessError
from moneybin.services.remote_access.supervisor import ProfileOwnership
parser=argparse.ArgumentParser()
for name in ('spec-fd','lock-fd','owner-fd'): parser.add_argument('--'+name,type=int)
parser.add_argument('--generation')
args=parser.parse_args()
time.sleep(.1)
spec=_read_spec(args.spec_fd)
os.close(args.spec_fd)
owner=ProfileOwnership.borrow(spec.deployment.state_dir,generation=args.generation,lock_fd=args.lock_fd)
lock=os.fstat(args.lock_fd)
copies=0
for fd in range(3,128):
    try:
        info=os.fstat(fd)
        copies += stat.S_ISREG(info.st_mode) and (info.st_dev,info.st_ino)==(lock.st_dev,lock.st_ino)
    except OSError: pass
liveness=OwnerLiveness(args.owner_fd)
Path('ready.json').write_text(json.dumps({'spec':spec.model_dump(mode='json'),'lock_copies':copies,'ambient':os.environ.get('MONEYBIN_SYNTHETIC_AMBIENT')}))
try:
    while True:
        if liveness.poll(): Path('owner-heartbeat').touch()
        time.sleep(.01)
except OwnerLivenessError:
    Path('owner-eof').touch()
finally:
    liveness.close()
    owner.close()
"""


def synthetic_plan(plan: ChildPlan, *, script: str = _READER) -> ChildPlan:
    return replace(plan, arguments=("-I", "-c", script, *plan.arguments[3:]))


async def wait_ready(owner: ProfileOwnership, child: OwnedProcess) -> None:
    async with asyncio.timeout(5):
        while not (owner.state_dir / "ready.json").exists():
            child.check_running()
            await asyncio.sleep(0.005)


async def test_large_spec_reaches_synthetic_child_with_eof_and_lock_continuity(
    tmp_path: Path, owner_pipe: tuple[int, int], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MONEYBIN_SYNTHETIC_AMBIENT", "must-not-inherit")
    original_write = os.write
    writes: list[int] = []

    def partial_write(descriptor: int, payload: Any) -> int:
        writes.append(len(payload))
        if len(writes) == 1:
            raise BlockingIOError
        return original_write(descriptor, payload[:511])

    monkeypatch.setattr(os, "write", partial_write)
    with ProfileOwnership(tmp_path / "remote") as owner:
        spec = spec_for(owner, redirects=16)
        assert len(spec.model_dump_json().encode()) > 27000

        async def healthy(child: OwnedProcess) -> None:
            await wait_ready(owner, child)

        with prepare_worker_backend(
            owner, spec, owner_fd=owner_pipe[0], healthy=healthy
        ) as plan:
            selected = synthetic_plan(plan)
            child = OwnedProcess.launch(
                owner,
                selected.executable,
                selected.arguments,
                environment=selected.environment,
                pass_fds=selected.pass_fds,
            )
            try:
                await selected.healthy(child)
                report = json.loads((owner.state_dir / "ready.json").read_text())
                assert report["spec"] == spec.model_dump(mode="json")
                assert report["lock_copies"] == 2
                assert report["ambient"] is None
                assert len(writes) > 2
                assert_closed(plan.pass_fds)
                os.fstat(owner_pipe[0])
                os.write(owner_pipe[1], f"heartbeat {time.monotonic()}\n".encode())
                async with asyncio.timeout(2):
                    while not (owner.state_dir / "owner-heartbeat").exists():
                        child.check_running()
                        await asyncio.sleep(0.005)
                os.close(owner_pipe[1])
                assert await asyncio.to_thread(child.process.wait, 5) == 0
                assert (owner.state_dir / "owner-eof").exists()
                assert not spec.database_path.exists()
            finally:
                child.stop(timeout=0.2)


def test_pipe_allocation_failure_closes_partial_duplicate_set(
    tmp_path: Path, owner_pipe: tuple[int, int], monkeypatch: pytest.MonkeyPatch
) -> None:
    with ProfileOwnership(tmp_path / "remote") as owner:
        duplicates: list[int] = []
        original_dup = os.dup

        def duplicate(descriptor: int) -> int:
            result = original_dup(descriptor)
            duplicates.append(result)
            return result

        def unavailable_pipe() -> tuple[int, int]:
            raise OSError("Synthetic descriptor exhaustion")

        monkeypatch.setattr(os, "dup", duplicate)
        monkeypatch.setattr(os, "pipe", unavailable_pipe)
        with pytest.raises(WorkerLaunchError):
            with prepare_worker_backend(
                owner, spec_for(owner), owner_fd=owner_pipe[0], healthy=healthy_noop
            ):
                pytest.fail("Allocation failure accepted")
        assert len(duplicates) == 2
        assert_closed(tuple(duplicates))
        os.fstat(owner_pipe[0])


async def test_existing_guardian_failure_reaps_child_and_adapter_does_not_reclose_fds(
    tmp_path: Path, owner_pipe: tuple[int, int]
) -> None:
    owner = ProfileOwnership(tmp_path / "remote")
    root_reader, root_writer = os.pipe()
    from moneybin.mcp.remote.owner_liveness import OwnerHeartbeatWriter

    root_heartbeat = OwnerHeartbeatWriter(root_writer)
    root_heartbeat.write()

    async def fail(child: OwnedProcess) -> None:
        await wait_ready(owner, child)
        raise ValueError("Synthetic readiness failure")

    async def noop() -> None:
        pass

    reused: list[int] = []
    try:
        with prepare_worker_backend(
            owner, spec_for(owner), owner_fd=owner_pipe[0], healthy=fail
        ) as plan:
            guardian = SessionGuardian(
                owner=owner,
                companions=(),
                backend=synthetic_plan(plan),
                ingress=synthetic_plan(plan),
                invalidate=noop,
                ingress_probe=noop,
                owner_fd=root_reader,
                probe_timeout=5,
            )
            with pytest.raises(SessionGuardianError):
                await guardian.start()
            assert all(child.process.poll() is not None for child in guardian.children)
            assert not owner.runtime_dir.exists()
            assert_closed(plan.pass_fds)
            reused = [os.open(os.devnull, os.O_RDONLY) for _ in range(8)]
        for descriptor in reused:
            os.fstat(descriptor)
    finally:
        for descriptor in reused:
            os.close(descriptor)
        root_heartbeat.close()
        owner.close()


def test_exec_failure_leaves_only_caller_owned_pipe(
    tmp_path: Path, owner_pipe: tuple[int, int]
) -> None:
    with ProfileOwnership(tmp_path / "remote") as owner:
        inherited: tuple[int, ...] = ()
        with pytest.raises(OwnedProcessError):
            with prepare_worker_backend(
                owner, spec_for(owner), owner_fd=owner_pipe[0], healthy=healthy_noop
            ) as plan:
                inherited = plan.pass_fds
                OwnedProcess.launch(
                    owner,
                    owner.state_dir / "missing",
                    plan.arguments,
                    pass_fds=plan.pass_fds,
                )
        assert inherited
        assert_closed(inherited)
        os.fstat(owner_pipe[0])
        os.fstat(owner_pipe[1])


async def test_cancelled_feed_closes_pipe_and_unregisters_writer(
    tmp_path: Path, owner_pipe: tuple[int, int], monkeypatch: pytest.MonkeyPatch
) -> None:
    with ProfileOwnership(tmp_path / "remote") as owner:
        writes: list[int] = []

        def blocked_write(descriptor: int, payload: Any) -> int:
            writes.append(descriptor)
            raise BlockingIOError

        with prepare_worker_backend(
            owner, spec_for(owner), owner_fd=owner_pipe[0], healthy=healthy_noop
        ) as plan:
            selected = synthetic_plan(plan, script="import time; time.sleep(30)")
            child = OwnedProcess.launch(
                owner,
                selected.executable,
                selected.arguments,
                pass_fds=selected.pass_fds,
            )
            monkeypatch.setattr(os, "write", blocked_write)

            async def check() -> None:
                await selected.healthy(child)

            running = asyncio.create_task(check())
            try:
                async with asyncio.timeout(2):
                    while not writes:
                        await asyncio.sleep(0.001)
                running.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await running
                count = len(writes)
                await asyncio.sleep(0.02)
                assert len(writes) == count
                assert_closed(plan.pass_fds)
                with pytest.raises(OSError):
                    os.fstat(writes[0])
            finally:
                running.cancel()
                await asyncio.gather(running, return_exceptions=True)
                child.stop(timeout=0.2)
