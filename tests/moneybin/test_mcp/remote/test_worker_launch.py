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

from moneybin.mcp.remote.processes import OwnedProcess, OwnedProcessError
from moneybin.mcp.remote.session import ChildPlan, SessionGuardian, SessionGuardianError
from moneybin.mcp.remote.worker import WorkerSpec
from moneybin.mcp.remote.worker_launch import (
    WorkerLaunchError,
    prepare_worker_backend,
)
from moneybin.services.remote_access.supervisor import ProfileOwnership
from tests.moneybin.test_services.test_remote_launch_gate import (
    launch_owner,
    permit_for,
)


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
    launch = permit_for(owner)
    return WorkerSpec(
        deployment=launch.deployment,
        config=launch.settings.mcp.remote,
        database_path=launch.settings.database.path,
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
    with launch_owner(tmp_path / "remote") as owner:
        with prepare_worker_backend(
            owner,
            spec_for(owner),
            launch=permit_for(owner),
            owner_fd=owner_pipe[0],
            healthy=healthy_noop,
        ) as plan:
            assert plan.executable == Path(sys.executable)
            assert plan.arguments[:3] == ("-I", "-m", "moneybin.mcp.remote.worker")
            options = dict(zip(plan.arguments[3::2], plan.arguments[4::2], strict=True))
            assert set(options) == {
                "--spec-fd",
                "--lock-fd",
                "--owner-fd",
                "--lifetime-fd",
                "--generation",
            }
            assert options["--generation"] == owner.generation
            descriptors = tuple(
                int(options[name])
                for name in ("--spec-fd", "--lock-fd", "--owner-fd", "--lifetime-fd")
            )
            assert plan.pass_fds == descriptors
            assert len(set(descriptors)) == 4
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
    with launch_owner(tmp_path / "remote") as owner:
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
                    owner,
                    spec,
                    launch=permit_for(owner),
                    owner_fd=descriptor,
                    healthy=healthy_noop,
                ):
                    pytest.fail("Invalid handoff accepted")
        finally:
            if invalid == "not-pipe":
                os.close(descriptor)
        assert list(owner.runtime_dir.iterdir()) == []


_READER = r"""
import argparse,json,os,stat,time
from pathlib import Path
from moneybin.mcp.remote.worker import _read_launch
from moneybin.mcp.remote.owner_liveness import OwnerLiveness,OwnerLivenessError
from moneybin.services.remote_access.supervisor import ProfileOwnership
parser=argparse.ArgumentParser()
for name in ('spec-fd','lock-fd','owner-fd','lifetime-fd'): parser.add_argument('--'+name,type=int)
parser.add_argument('--generation')
args=parser.parse_args()
time.sleep(.1)
launch=_read_launch(args.spec_fd)
spec=launch.spec
os.close(args.spec_fd)
owner=ProfileOwnership.borrow(spec.deployment.state_dir,generation=args.generation,lock_fd=args.lock_fd,profile_dir=launch.moneybin_home/"profiles"/spec.deployment.profile_id,lifetime_fd=args.lifetime_fd)
lock=os.fstat(args.lock_fd)
copies=0
for fd in range(3,128):
    try:
        info=os.fstat(fd)
        copies += stat.S_ISREG(info.st_mode) and (info.st_dev,info.st_ino)==(lock.st_dev,lock.st_ino)
    except OSError: pass
liveness=OwnerLiveness(args.owner_fd)
Path('ready.tmp').write_text(json.dumps({'spec':spec.model_dump(mode='json'),'lock_copies':copies,'ambient':os.environ.get('MONEYBIN_SYNTHETIC_AMBIENT')}))
Path('ready.tmp').replace('ready.json')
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
    with launch_owner(tmp_path / "remote") as owner:
        spec = spec_for(owner, redirects=16)
        assert len(spec.model_dump_json().encode()) > 27000

        async def healthy(child: OwnedProcess) -> None:
            await wait_ready(owner, child)

        with prepare_worker_backend(
            owner,
            spec,
            launch=permit_for(owner),
            owner_fd=owner_pipe[0],
            healthy=healthy,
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
    with launch_owner(tmp_path / "remote") as owner:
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
                owner,
                spec_for(owner),
                launch=permit_for(owner),
                owner_fd=owner_pipe[0],
                healthy=healthy_noop,
            ):
                pytest.fail("Allocation failure accepted")
        assert len(duplicates) == 5
        assert_closed(tuple(duplicates))
        os.fstat(owner_pipe[0])


async def test_existing_guardian_failure_reaps_child_and_adapter_does_not_reclose_fds(
    tmp_path: Path, owner_pipe: tuple[int, int]
) -> None:
    owner_context = launch_owner(tmp_path / "remote")
    owner = owner_context.__enter__()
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
            owner,
            spec_for(owner),
            launch=permit_for(owner),
            owner_fd=owner_pipe[0],
            healthy=fail,
        ) as plan:
            guardian = SessionGuardian(
                owner=owner,
                spec=spec_for(owner),
                companions=(),
                backend=synthetic_plan(plan),
                ingress=synthetic_plan(plan),
                invalidate=noop,
                ingress_probe=noop,
                owner_fd=root_reader,
                probe_timeout=5,
            )
            with pytest.raises(SessionGuardianError):
                await guardian.start(permit_for(owner))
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
        owner_context.__exit__(None, None, None)


def test_exec_failure_leaves_only_caller_owned_pipe(
    tmp_path: Path, owner_pipe: tuple[int, int]
) -> None:
    with launch_owner(tmp_path / "remote") as owner:
        inherited: tuple[int, ...] = ()
        with pytest.raises(OwnedProcessError):
            with prepare_worker_backend(
                owner,
                spec_for(owner),
                launch=permit_for(owner),
                owner_fd=owner_pipe[0],
                healthy=healthy_noop,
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
    with launch_owner(tmp_path / "remote") as owner:
        writes: list[int] = []

        def blocked_write(descriptor: int, payload: Any) -> int:
            writes.append(descriptor)
            raise BlockingIOError

        with prepare_worker_backend(
            owner,
            spec_for(owner),
            launch=permit_for(owner),
            owner_fd=owner_pipe[0],
            healthy=healthy_noop,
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


def test_worker_handoff_requires_same_active_permit_before_descriptors(
    tmp_path: Path, owner_pipe: tuple[int, int]
) -> None:
    from moneybin.services.remote_access.launch_gate import ProfileLaunchError
    from tests.moneybin.test_services.test_remote_launch_gate import (
        launch_owner,
        permit_for,
    )

    with launch_owner(tmp_path / "fenced") as owner:
        spec = spec_for(owner)
        with pytest.raises(TypeError):
            with prepare_worker_backend(
                owner, spec, owner_fd=owner_pipe[0], healthy=healthy_noop
            ):  # pyright: ignore[reportCallIssue]  # intentional omitted startup permit
                pytest.fail("Unguarded handoff admitted")
        launch = permit_for(owner)
        launch.end_startup()
        with pytest.raises(ProfileLaunchError):
            with prepare_worker_backend(
                owner, spec, launch=launch, owner_fd=owner_pipe[0], healthy=healthy_noop
            ):
                pytest.fail("Expired handoff admitted")


@pytest.mark.parametrize("source", ["yaml", "dotenv", "nested", "json"])
async def test_private_worker_handoff_pins_selected_home_and_positive_env_without_secrets(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    owner_pipe: tuple[int, int],
    source: str,
) -> None:
    from moneybin.services.remote_access.launch_gate import profile_launch
    from tests.moneybin.test_services.test_remote_launch_gate import saved_profile

    home = tmp_path / "selected-home"
    profile, deployment, config, database = saved_profile(
        home, tmp_path / "remote", enabled=True if source == "yaml" else None
    )
    saved_profile(
        tmp_path / "wrong-default-home", tmp_path / "wrong-remote", enabled=False
    )
    monkeypatch.setenv("MONEYBIN_HOME", str(home))
    monkeypatch.setenv("UNRELATED_SECRET", "never-propagate")
    if source == "nested":
        monkeypatch.setenv("MONEYBIN_MCP__REMOTE__ENABLED", "true")
    elif source == "json":
        monkeypatch.setenv("MONEYBIN_MCP", '{"remote":{"enabled":true}}')
    elif source == "dotenv":
        (home / f".env.{profile}").write_text("MONEYBIN_MCP__REMOTE__ENABLED=true\n")
    spec = WorkerSpec(
        launch_fields=("enabled",) if source in {"nested", "json"} else (),
        deployment=deployment,
        config=config,
        database_path=database,
        approved_redirect_uris=("https://client.example.test/callback",),
    )
    script = """import json,os,time
from pathlib import Path
from moneybin.mcp.remote.worker import _read_launch
launch=_read_launch(int(__import__('sys').argv[2]))
Path('ready.tmp').write_text(json.dumps({'home':str(launch.moneybin_home),'positive':'enabled' in launch.spec.launch_fields,'payload':launch.model_dump_json(),'secret':os.environ.get('UNRELATED_SECRET')}))
Path('ready.tmp').replace('ready.json')
time.sleep(30)
"""
    with profile_launch(profile, deployment, config, database) as launch:

        async def healthy(child: OwnedProcess) -> None:
            await wait_ready(launch.owner, child)

        with prepare_worker_backend(
            launch.owner, spec, launch=launch, owner_fd=owner_pipe[0], healthy=healthy
        ) as plan:
            selected = synthetic_plan(plan, script=script)
            assert dict(plan.environment) == {}
            child = OwnedProcess.launch(
                launch.owner,
                selected.executable,
                selected.arguments,
                environment=selected.environment,
                pass_fds=selected.pass_fds,
            )
            try:
                await selected.healthy(child)
                report = json.loads((deployment.state_dir / "ready.json").read_text())
                assert report["home"] == str(home.resolve())
                assert report["positive"] is (source in {"nested", "json"})
                assert report["secret"] is None
                assert "never-propagate" not in report["payload"]
            finally:
                child.stop(timeout=0.1)


@pytest.mark.parametrize("fail_health", [True, False])
async def test_guardian_prepares_isolated_worker_and_closes_pipe_before_invalidation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fail_health: bool
) -> None:
    from moneybin.mcp.remote.owner_liveness import OwnerHeartbeatWriter
    from tests.moneybin.test_mcp.remote.test_session import _plan  # pyright: ignore[reportPrivateUsage]

    with launch_owner(tmp_path / "remote") as owner:
        reader, writer = os.pipe()
        heartbeat = OwnerHeartbeatWriter(writer)
        heartbeat.write()
        invalidated: list[bool] = []
        original = OwnedProcess.launch

        def launch_child(
            owner: ProfileOwnership,
            executable: Path,
            arguments: tuple[str, ...],
            **kwargs: Any,
        ) -> OwnedProcess:
            if arguments[:3] == ("-I", "-m", "moneybin.mcp.remote.worker"):
                arguments = ("-I", "-c", _READER, *arguments[3:])
            return original(owner, executable, arguments, **kwargs)

        monkeypatch.setattr(OwnedProcess, "launch", staticmethod(launch_child))

        async def healthy(child: OwnedProcess) -> None:
            await wait_ready(owner, child)
            while not (owner.state_dir / "owner-heartbeat").exists():
                child.check_running()
                await asyncio.sleep(0.01)
            if fail_health:
                raise RuntimeError("Synthetic rejection")

        async def invalidate() -> None:
            async with asyncio.timeout(1):
                while not (owner.state_dir / "owner-eof").exists():
                    await asyncio.sleep(0.01)
            invalidated.append(True)

        async def probe() -> None:
            assert (owner.state_dir / "owner-heartbeat").exists()

        guardian = SessionGuardian(
            owner=owner,
            spec=spec_for(owner),
            companions=(),
            worker_health=healthy,
            ingress=_plan(owner, "ingress"),
            invalidate=invalidate,
            ingress_probe=probe,
            owner_fd=reader,
        )
        try:
            if fail_health:
                with pytest.raises(SessionGuardianError):
                    await guardian.start(permit_for(owner))
                assert len(guardian.children) == 1
            else:
                await guardian.start(permit_for(owner))
                assert len(guardian.children) == 2
                heartbeat.close()
                await asyncio.wait_for(guardian.wait_closed(), 4)
            assert invalidated == [True]
            assert all(child.process.poll() is not None for child in guardian.children)
            assert not owner.runtime_dir.exists()
        finally:
            heartbeat.close()
            await guardian.close()


@pytest.mark.parametrize(
    "override",
    [
        {},
        {"generation": "foreign"},
        {"profile": "foreign"},
        {"deployment_digest": "foreign"},
        {"ready": 1},
        {"locked": False},
        {"locked": 1},
        {"available": False},
    ],
)
async def test_worker_guardian_requires_matching_locked_readiness_before_ingress(
    tmp_path: Path, override: dict[str, object]
) -> None:
    from contextlib import ExitStack
    from unittest.mock import Mock, patch

    from moneybin.mcp.remote.owner_liveness import OwnerHeartbeatWriter
    from moneybin.mcp.remote.worker_launch import worker_guardian_factory
    from moneybin.services.remote_access.control import LocalControlError

    with launch_owner(tmp_path / "remote") as owner, ExitStack() as stack:
        spec = spec_for(owner)
        events: list[str] = []
        status = {
            "generation": owner.generation,
            "profile": spec.deployment.profile_id,
            "deployment_digest": spec.deployment.identity_digest,
            "locked": True,
            "available": True,
            "ready": True,
        }
        replies = iter([
            LocalControlError("Not listening"),
            {**status, "ready": False},
            {**status, **override},
        ])

        async def probe_status() -> object:
            events.append("status")
            reply = next(replies)
            if isinstance(reply, LocalControlError):
                raise reply
            return reply

        def child(
            owner: ProfileOwnership,
            executable: Path,
            arguments: tuple[str, ...],
            *,
            pass_fds: tuple[int, ...],
            **kwargs: Any,
        ) -> OwnedProcess:
            if pass_fds:
                assert arguments[:3] == ("-I", "-m", "moneybin.mcp.remote.worker")
                # Hold the worker's private pipe readers through the real handoff.
                for fd in (pass_fds[0], pass_fds[2]):
                    stack.callback(os.close, os.dup(fd))
                events.append("worker")
            else:
                events.append(arguments[0])
            return Mock(spec=OwnedProcess)

        def plan(name: str) -> ChildPlan:
            return ChildPlan(
                executable=Path(sys.executable), arguments=(name,), healthy=healthy_noop
            )

        async def probe() -> None:
            events.append("ingress-probe")

        async def invalidate() -> None:
            events.append("invalidate")

        stack.enter_context(patch.object(OwnedProcess, "launch", side_effect=child))
        client = stack.enter_context(
            patch(
                "moneybin.mcp.remote.worker_launch.RemoteOperatorClient", autospec=True
            )
        )
        client.return_value.status.side_effect = probe_status
        build = worker_guardian_factory(
            companions=(plan("identity"),),
            ingress=plan("ingress"),
            ingress_probe=probe,
            invalidate=invalidate,
        )
        reader, writer = os.pipe()
        heartbeat = OwnerHeartbeatWriter(writer)
        stack.callback(heartbeat.close)
        heartbeat.write()
        launch = permit_for(owner)
        guardian = build(launch, spec, reader)
        try:
            if override:
                with pytest.raises(SessionGuardianError):
                    await guardian.start(launch)
            else:
                await guardian.start(launch)
                assert guardian.running
        finally:
            await guardian.close()

        client.assert_called_once_with(spec.deployment)
        client.return_value.unlock.assert_not_called()
        client.return_value.stop.assert_not_called()
        expected = ["identity", "worker", "status", "status", "status"]
        if not override:
            expected.extend(["ingress", "ingress-probe"])
        assert events == [*expected, "invalidate"]
        assert_closed((reader,))
