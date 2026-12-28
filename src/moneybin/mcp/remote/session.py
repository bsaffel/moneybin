"""One profile's staged child startup and fail-closed owner-pipe supervision."""

from __future__ import annotations

import asyncio
import math
import os
import time
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping
from contextlib import AsyncExitStack, ExitStack, asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING

from moneybin.config import get_base_dir
from moneybin.mcp.remote.owner_liveness import (
    HEARTBEAT_INTERVAL_SECONDS,
    MAX_OWNER_AGE_SECONDS,
    OwnerHeartbeatWriter,
    OwnerLiveness,
)
from moneybin.mcp.remote.processes import OwnedProcess
from moneybin.services.profile_config import async_profile_config_transaction
from moneybin.services.remote_access.launch_gate import (
    ProfileLaunch,
    ProfileLaunchError,
    admit_profile_launch,
)
from moneybin.services.remote_access.supervisor import ProfileOwnership

if TYPE_CHECKING:
    from moneybin.mcp.remote.worker import WorkerSpec

_POLL_SECONDS = 0.02


class SessionGuardianError(RuntimeError):
    """This deployment cannot safely start or continue serving."""


@dataclass(frozen=True, kw_only=True)
class ChildPlan:
    """Explicit executable and bounded private health probe for one owned child."""

    executable: Path
    arguments: tuple[str, ...]
    healthy: Callable[[OwnedProcess], Awaitable[None]]
    cwd: Path | None = None
    environment: Mapping[str, str] = field(default_factory=dict, repr=False)
    pass_fds: tuple[int, ...] = ()
    before_start: Callable[[], None] | None = None

    def __post_init__(self) -> None:
        """Retain a private immutable snapshot until the native child starts."""
        object.__setattr__(
            self, "environment", MappingProxyType(dict(self.environment))
        )
        descriptors = tuple(self.pass_fds)
        if any(type(fd) is not int or fd < 3 for fd in descriptors) or len(
            set(descriptors)
        ) != len(descriptors):
            raise ValueError("Explicit distinct child descriptors are required.")
        object.__setattr__(self, "pass_fds", descriptors)


class SessionGuardian:
    r"""Supervise exact handles; never repair ingress, unlock, or restart children.

    The owner transfers its ordinary pipe's read descriptor to this guardian.
    It must write ASCII ``heartbeat <time.monotonic()>\n`` records with strictly
    increasing timestamps, at intervals shorter than ``heartbeat_timeout``.
    Only this guardian inherits the root read end; children inherit only their
    explicit descriptors. An optional separate worker writer follows root health.
    EOF, incomplete/stale records, or any child death permanently close the
    deployment. This is intended to run separately from the stdio owner; launching
    that guardian and recovering after the guardian itself dies are separate work.

    ``invalidate`` must revoke live authority, leases, and confirmations before
    returning. ``ingress_probe`` reads saved node/configuration state and uses
    TailscaleIngress validators; it must never enroll or repair configuration.
    """

    def __init__(
        self,
        *,
        owner: ProfileOwnership,
        spec: WorkerSpec,
        companions: tuple[ChildPlan, ...],
        backend: ChildPlan | None = None,
        worker_health: Callable[[OwnedProcess], Awaitable[None]] | None = None,
        ingress: ChildPlan,
        invalidate: Callable[[], Awaitable[None]],
        ingress_probe: Callable[[], Awaitable[None]],
        owner_fd: int,
        worker_heartbeat: OwnerHeartbeatWriter | None = None,
        heartbeat_timeout: float = MAX_OWNER_AGE_SECONDS,
        probe_timeout: float = MAX_OWNER_AGE_SECONDS,
        stop_timeout: float = 5.0,
    ) -> None:
        """Use an already acquired private profile; consume the validated pipe."""
        for bound in (heartbeat_timeout, probe_timeout, stop_timeout):
            if not math.isfinite(bound) or bound <= 0:
                raise ValueError("Finite positive supervision bounds required.")
        if (backend is None) == (worker_health is None) or (
            worker_health is not None and worker_heartbeat is not None
        ):
            raise ValueError("Provide either a child plan or an isolated worker probe.")
        self._owner_liveness = OwnerLiveness(owner_fd, max_age=heartbeat_timeout)
        self._worker_heartbeat = worker_heartbeat
        self._owner = owner
        self._spec = spec
        self._launch_permit: ProfileLaunch | None = None
        self._companions = companions
        self._backend = backend
        self._worker_health = worker_health
        self._ingress = ingress
        self._invalidate = invalidate
        self._ingress_probe = ingress_probe
        self._heartbeat_timeout = heartbeat_timeout
        self._probe_timeout = probe_timeout
        self._stop_timeout = stop_timeout
        self._children: list[OwnedProcess] = []
        self._watchdog: asyncio.Task[None] | None = None
        self._startup: asyncio.Task[object] | None = None
        self._shutdown: asyncio.Task[None] | None = None
        self._ready = asyncio.Event()
        self._closed = asyncio.Event()
        self._running = False
        self._failure: SessionGuardianError | None = None

    @property
    def children(self) -> tuple[OwnedProcess, ...]:
        """Exact handles retained even after exit for inspection and reaping."""
        return tuple(self._children)

    @property
    def generation(self) -> str:
        """The exact profile ownership generation for this session."""
        return self._owner.generation

    @property
    def running(self) -> bool:
        """True only after all private and ingress checks pass."""
        return self._running and self._shutdown is None and self._owner_liveness.alive

    @property
    def failure(self) -> SessionGuardianError | None:
        """Sanitized terminal failure, without child/probe output."""
        return self._failure

    def _check_children(self) -> None:
        for child in self._children:
            child.check_running()

    async def _launch(self, plan: ChildPlan) -> None:
        if self._shutdown is not None:
            raise SessionGuardianError("Remote session has ended.")
        self._check_children()
        self._read_owner()
        if self._launch_permit is None:
            raise SessionGuardianError("Remote startup admission is unavailable.")
        self._launch_permit.require(
            self._owner,
            self._spec.deployment,
            self._spec.config,
            self._spec.database_path,
        )
        if plan.before_start is not None:
            plan.before_start()
        child = OwnedProcess.launch(
            self._owner,
            plan.executable,
            plan.arguments,
            cwd=plan.cwd,
            environment=plan.environment,
            pass_fds=plan.pass_fds,
        )
        self._children.append(child)
        async with asyncio.timeout(self._probe_timeout):
            await plan.healthy(child)
        self._check_children()
        self._read_owner()

    async def _launch_worker(self, launch: ProfileLaunch) -> None:
        """Give the worker its own liveness pipe, never the caller's read end."""
        from moneybin.mcp.remote.worker_launch import prepare_worker_backend

        if self._worker_health is None:
            raise SessionGuardianError("Remote worker health check is missing.")
        reader, writer = os.pipe()
        try:
            try:
                self._worker_heartbeat = OwnerHeartbeatWriter(writer)
            except BaseException:
                os.close(writer)
                raise
            with prepare_worker_backend(
                self._owner,
                self._spec,
                owner_fd=reader,
                launch=launch,
                healthy=self._worker_health,
            ) as backend:
                await self._launch(backend)
        finally:
            os.close(reader)

    async def start(self, launch: ProfileLaunch) -> None:
        """Prove owner and private backend health before starting public ingress."""
        if self._watchdog is not None or self._shutdown is not None:
            raise SessionGuardianError("Remote session cannot be restarted.")
        launch.require(
            self._owner,
            self._spec.deployment,
            self._spec.config,
            self._spec.database_path,
        )
        self._launch_permit = launch
        self._startup = asyncio.current_task()
        self._watchdog = asyncio.create_task(self._watch())
        try:
            await self._ready.wait()
            for plan in self._companions:
                await self._launch(plan)
            if self._backend is not None:
                await self._launch(self._backend)
            else:
                await self._launch_worker(launch)
            await self._launch(self._ingress)
            async with asyncio.timeout(self._probe_timeout):
                await self._ingress_probe()
            self._check_children()
            self._read_owner()
            self._running = True
        except (Exception, asyncio.CancelledError) as error:
            cancelled = isinstance(error, asyncio.CancelledError)
            if not cancelled or self._failure is not None:
                self._failure = SessionGuardianError("Remote session startup failed.")
            await self.close()
            if cancelled and self._failure is None:
                raise
            raise SessionGuardianError("Remote session startup failed.") from None
        finally:
            self._startup = None

    def _read_owner(self) -> bool:
        ready = self._owner_liveness.poll()
        if ready:
            self._ready.set()
        return ready

    async def _watch(self) -> None:
        next_heartbeat = 0.0
        try:
            while True:
                ready = self._read_owner()
                self._check_children()
                now = time.monotonic()
                if (
                    ready
                    and self._worker_heartbeat is not None
                    and now >= next_heartbeat
                ):
                    self._owner_liveness.check()
                    self._worker_heartbeat.write()
                    # Leave scheduling room below the one-second emission bound.
                    next_heartbeat = now + HEARTBEAT_INTERVAL_SECONDS / 2
                await asyncio.sleep(_POLL_SECONDS)
        except asyncio.CancelledError:
            await self.close()
            return
        except Exception:
            self._failure = SessionGuardianError("Remote session supervision failed.")
            await self.close()

    async def close(self) -> None:
        """Stop worker heartbeats, invalidate, then stop and reap private children."""
        if self._shutdown is None:
            if self._worker_heartbeat is not None:
                self._worker_heartbeat.close()
            current = asyncio.current_task()
            for task in (self._startup, self._watchdog):
                if task is not None and task is not current and not task.done():
                    task.cancel()
            self._running = False
            self._shutdown = asyncio.create_task(self._stop())
        await asyncio.shield(self._shutdown)

    async def _stop(self) -> None:
        try:
            try:
                async with asyncio.timeout(self._heartbeat_timeout):
                    await self._invalidate()
            except Exception:
                self._failure = SessionGuardianError(
                    "Remote authority invalidation failed."
                )
            for child in reversed(self._children):
                try:
                    await asyncio.to_thread(child.stop, timeout=self._stop_timeout)
                except Exception:
                    self._failure = SessionGuardianError("Remote child cleanup failed.")
            self._owner.close()
        finally:
            self._owner_liveness.close()
            self._closed.set()

    async def wait_closed(self) -> None:
        """Wait for terminal supervision and attempted cleanup, without restarting."""
        await self._closed.wait()
        if self._shutdown is not None:
            await asyncio.shield(self._shutdown)


@asynccontextmanager
async def profile_session(
    profile: str,
    spec: WorkerSpec,
    build: Callable[[ProfileLaunch], SessionGuardian],
    *,
    startup_timeout: float,
) -> AsyncGenerator[SessionGuardian]:
    """Hold configuration through readiness and ownership through child reaping."""
    if profile != spec.deployment.profile_id:
        raise ProfileLaunchError("Remote startup admission is unavailable.")
    if not math.isfinite(startup_timeout) or startup_timeout <= 0:
        raise ValueError("Finite positive startup bound required.")
    with ExitStack() as ownership:
        async with AsyncExitStack() as configuration:
            transaction = await configuration.enter_async_context(
                async_profile_config_transaction(get_base_dir() / "profiles" / profile)
            )
            launch = ownership.enter_context(
                admit_profile_launch(
                    profile,
                    spec.deployment,
                    spec.config,
                    spec.database_path,
                    transaction=transaction,
                    launch_fields=spec.launch_fields,
                )
            )
            guardian = build(launch)
            try:
                async with asyncio.timeout(startup_timeout):
                    await guardian.start(launch)
                launch.end_startup()
                await configuration.aclose()
                yield guardian
            finally:
                await guardian.close()
