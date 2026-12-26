"""Bounded private descriptor handoff to the existing remote worker."""

import asyncio
import fcntl
import os
import stat
import sys
from collections.abc import Awaitable, Callable, Generator
from contextlib import contextmanager
from pathlib import Path

from moneybin.mcp.remote.processes import OwnedProcess
from moneybin.mcp.remote.session import ChildPlan, SessionGuardian
from moneybin.mcp.remote.worker import (
    WORKER_SPEC_MAX_BYTES,
    WorkerSpec,
    _WorkerLaunch,  # pyright: ignore[reportPrivateUsage]  # private descriptor transport shared only with worker launch
)
from moneybin.services.remote_access.control import LocalControlError
from moneybin.services.remote_access.control_client import RemoteOperatorClient
from moneybin.services.remote_access.launch_gate import ProfileLaunch
from moneybin.services.remote_access.supervisor import ProfileOwnership


class WorkerLaunchError(RuntimeError):
    """Worker handoff cannot safely be prepared or completed."""


_ERROR = "Remote worker handoff is unavailable."
_STATUS_RETRY_SECONDS = 0.05


async def _feed_spec(descriptor: int, payload: bytes) -> None:
    loop = asyncio.get_running_loop()
    completed: asyncio.Future[None] = loop.create_future()
    offset = 0

    def progress() -> None:
        nonlocal offset
        if completed.done():
            return
        try:
            written = os.write(descriptor, payload[offset:])
            if written <= 0:
                raise OSError
            offset += written
            if offset == len(payload):
                completed.set_result(None)
        except BlockingIOError:
            return
        except OSError:
            completed.set_exception(WorkerLaunchError(_ERROR))

    loop.add_writer(descriptor, progress)
    try:
        await completed
    finally:
        loop.remove_writer(descriptor)


@contextmanager
def prepare_worker_backend(
    owner: ProfileOwnership,
    spec: WorkerSpec,
    *,
    owner_fd: int,
    launch: ProfileLaunch,
    healthy: Callable[[OwnedProcess], Awaitable[None]],
) -> Generator[ChildPlan]:
    """Yield one guardian backend; retain no caller descriptor ownership.

    Keep this context around guardian startup/readiness. The caller closes its
    original owner read FD after launch. The wrapped health callback closes our
    parent copies, feeds the private spec pipe without blocking, closes its writer
    for EOF, then checks actual readiness. The guardian still owns child cleanup.
    """
    try:
        if (
            type(owner_fd) is not int
            or owner_fd < 3
            or not stat.S_ISFIFO(os.fstat(owner_fd).st_mode)
            or fcntl.fcntl(owner_fd, fcntl.F_GETFL) & os.O_ACCMODE != os.O_RDONLY
            or type(spec) is not WorkerSpec
            or vars(spec).keys() != WorkerSpec.model_fields.keys()
        ):
            raise ValueError
        envelope = _WorkerLaunch(
            spec=spec,
            moneybin_home=launch.moneybin_home,
            enabled_from_process_env=launch.enabled_from_process_env,
        )
        payload = envelope.model_dump_json(warnings="error").encode("utf-8")
        if not payload or len(payload) > WORKER_SPEC_MAX_BYTES:
            raise ValueError
        checked = _WorkerLaunch.model_validate_json(payload, strict=True).spec
        if checked != spec or checked.deployment.state_dir != owner.state_dir:
            raise ValueError
    except (OSError, ValueError, TypeError):
        raise WorkerLaunchError(_ERROR) from None

    launch.require(owner, spec.deployment, spec.config, spec.database_path)
    descriptors: dict[str, int] = {}

    def close(name: str) -> None:
        descriptor = descriptors.pop(name, None)
        if descriptor is not None:
            os.close(descriptor)

    try:
        try:
            descriptors["lock"] = owner.duplicate_lock_fd()
            lifetime = owner.duplicate_lifetime_fd()
            if lifetime is None:
                raise ValueError
            descriptors["lifetime"] = lifetime
            descriptors["owner"] = os.dup(owner_fd)
            descriptors["spec"], descriptors["writer"] = os.pipe()
            os.set_blocking(descriptors["writer"], False)
        except (OSError, ValueError):
            raise WorkerLaunchError(_ERROR) from None
        inherited = tuple(
            descriptors[name] for name in ("spec", "lock", "owner", "lifetime")
        )
        started = False

        async def ready(child: OwnedProcess) -> None:
            nonlocal started
            if started:
                raise WorkerLaunchError(_ERROR)
            started = True
            for name in ("spec", "lock", "owner", "lifetime"):
                close(name)
            try:
                await _feed_spec(descriptors["writer"], payload)
            finally:
                close("writer")
            await healthy(child)

        yield ChildPlan(
            executable=Path(sys.executable),
            arguments=(
                "-I",
                "-m",
                "moneybin.mcp.remote.worker",
                "--spec-fd",
                str(inherited[0]),
                "--lock-fd",
                str(inherited[1]),
                "--owner-fd",
                str(inherited[2]),
                "--lifetime-fd",
                str(inherited[3]),
                "--generation",
                owner.generation,
            ),
            healthy=ready,
            cwd=owner.state_dir,
            environment={},
            pass_fds=inherited,
        )
    finally:
        for name in tuple(descriptors):
            close(name)


async def locked_worker_ready(
    client: RemoteOperatorClient, owner: ProfileOwnership, spec: WorkerSpec
) -> bool:
    """Require the same locked worker before and after ingress comes online."""
    status = await client.status()
    if (
        status.get("generation") != owner.generation
        or status.get("profile") != spec.deployment.profile_id
        or status.get("deployment_digest") != spec.deployment.identity_digest
        or status.get("locked") is not True
        or type(status.get("ready")) is not bool
        or (status["ready"] is True and status.get("available") is not True)
    ):
        raise WorkerLaunchError(_ERROR)
    return status["ready"] is True


def worker_guardian_factory(
    *,
    companions: tuple[ChildPlan, ...],
    ingress: ChildPlan,
    ingress_probe: Callable[[], Awaitable[None]],
    invalidate: Callable[[], Awaitable[None]],
) -> Callable[[ProfileLaunch, WorkerSpec, int], SessionGuardian]:
    """Bind a guardian job to its admitted deployment and owned child plans."""

    def build(
        launch: ProfileLaunch, spec: WorkerSpec, owner_fd: int
    ) -> SessionGuardian:
        owner = launch.owner
        deployment = spec.deployment
        launch.require(owner, deployment, spec.config, spec.database_path)
        client = RemoteOperatorClient(deployment)

        async def healthy(child: OwnedProcess) -> None:
            # SessionGuardian bounds the entire probe, including IPC and retries.
            while True:
                child.check_running()
                try:
                    if await locked_worker_ready(client, owner, spec):
                        return
                except LocalControlError:
                    pass  # The private socket may not be listening yet.
                await asyncio.sleep(_STATUS_RETRY_SECONDS)

        return SessionGuardian(
            owner=owner,
            spec=spec,
            owner_fd=owner_fd,
            companions=companions,
            worker_health=healthy,
            ingress=ingress,
            ingress_probe=ingress_probe,
            invalidate=invalidate,
            stop_timeout=spec.config.stop_grace_seconds,
        )

    return build
