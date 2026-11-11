"""One profile's staged child startup and fail-closed owner-pipe supervision."""

from __future__ import annotations

import asyncio
import math
import os
import select
import stat
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path

from moneybin.mcp.remote.processes import OwnedProcess
from moneybin.mcp.remote.supervisor import ProfileOwnership

_MAX_RECORD_BYTES = 128
_POLL_SECONDS = 0.02
_MAX_OWNER_AGE_SECONDS = 3.0


class SessionGuardianError(RuntimeError):
    """This deployment cannot safely start or continue serving."""


@dataclass(frozen=True, kw_only=True)
class ChildPlan:
    """Explicit executable and bounded private health probe for one owned child."""

    executable: Path
    arguments: tuple[str, ...]
    healthy: Callable[[OwnedProcess], Awaitable[None]]
    cwd: Path | None = None


class SessionGuardian:
    r"""Supervise exact handles; never repair ingress, unlock, or restart children.

    The owner transfers its ordinary pipe's read descriptor to this guardian.
    It must write ASCII ``heartbeat <time.monotonic()>\n`` records with strictly
    increasing timestamps, at intervals shorter than ``heartbeat_timeout``.
    Only this guardian inherits the read end; children never inherit either end.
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
        companions: tuple[ChildPlan, ...],
        backend: ChildPlan,
        ingress: ChildPlan,
        invalidate: Callable[[], Awaitable[None]],
        ingress_probe: Callable[[], Awaitable[None]],
        owner_fd: int,
        heartbeat_timeout: float = _MAX_OWNER_AGE_SECONDS,
        probe_timeout: float = _MAX_OWNER_AGE_SECONDS,
        stop_timeout: float = 5.0,
    ) -> None:
        """Use an already acquired private profile; consume the validated pipe."""
        for bound in (heartbeat_timeout, probe_timeout, stop_timeout):
            if not math.isfinite(bound) or bound <= 0:
                raise ValueError("Finite positive supervision bounds required.")
        if heartbeat_timeout > _MAX_OWNER_AGE_SECONDS:
            raise ValueError("Owner liveness must expire within three seconds.")
        if not stat.S_ISFIFO(os.fstat(owner_fd).st_mode):
            raise ValueError("An ordinary owner-liveness pipe is required.")
        os.set_blocking(owner_fd, False)
        self._owner = owner
        self._private_plans = (*companions, backend)
        self._ingress = ingress
        self._invalidate = invalidate
        self._ingress_probe = ingress_probe
        self._owner_fd = owner_fd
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
        self._buffer = b""
        self._last_stamp: float | None = None

    @property
    def children(self) -> tuple[OwnedProcess, ...]:
        """Exact handles retained even after exit for inspection and reaping."""
        return tuple(self._children)

    @property
    def running(self) -> bool:
        """True only after all private and ingress checks pass."""
        return self._running and self._shutdown is None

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
        child = OwnedProcess.launch(
            self._owner, plan.executable, plan.arguments, cwd=plan.cwd
        )
        self._children.append(child)
        async with asyncio.timeout(self._probe_timeout):
            await plan.healthy(child)
        self._check_children()

    async def start(self) -> None:
        """Prove owner and private backend health before starting public ingress."""
        if self._watchdog is not None or self._shutdown is not None:
            raise SessionGuardianError("Remote session cannot be restarted.")
        self._startup = asyncio.current_task()
        self._watchdog = asyncio.create_task(self._watch())
        try:
            await self._ready.wait()
            for plan in self._private_plans:
                await self._launch(plan)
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

    def _read_owner(self) -> None:
        if select.select([self._owner_fd], [], [], 0)[0]:
            record = os.read(self._owner_fd, _MAX_RECORD_BYTES + 1)
            if not record:
                raise SessionGuardianError("Remote session owner disconnected.")
            self._buffer += record
            while b"\n" in self._buffer:
                line, self._buffer = self._buffer.split(b"\n", 1)
                if len(line) + 1 > _MAX_RECORD_BYTES:
                    raise ValueError
                kind, raw_stamp = line.split(b" ")
                stamp = float(raw_stamp)
                if (
                    kind != b"heartbeat"
                    or raw_stamp.strip() != raw_stamp
                    or not math.isfinite(stamp)
                    or not 0 <= time.monotonic() - stamp < self._heartbeat_timeout
                    or (self._last_stamp is not None and stamp <= self._last_stamp)
                ):
                    raise ValueError
                self._last_stamp = stamp
                self._ready.set()
            if len(self._buffer) >= _MAX_RECORD_BYTES:
                raise ValueError
        if (
            self._last_stamp is not None
            and time.monotonic() - self._last_stamp >= self._heartbeat_timeout
        ):
            raise SessionGuardianError("Remote session owner heartbeat expired.")

    async def _watch(self) -> None:
        initial_deadline = time.monotonic() + self._heartbeat_timeout
        try:
            while True:
                self._read_owner()
                self._check_children()
                if self._last_stamp is None and time.monotonic() >= initial_deadline:
                    raise SessionGuardianError("Remote session owner is unavailable.")
                await asyncio.sleep(_POLL_SECONDS)
        except asyncio.CancelledError:
            return
        except Exception:
            self._failure = SessionGuardianError("Remote session supervision failed.")
            await self.close()

    async def close(self) -> None:
        """Invalidate first, stop ingress then private children, and release ownership."""
        if self._shutdown is None:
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
            os.close(self._owner_fd)
            self._closed.set()

    async def wait_closed(self) -> None:
        """Wait for terminal supervision and attempted cleanup, without restarting."""
        await self._closed.wait()
        if self._shutdown is not None:
            await asyncio.shield(self._shutdown)
