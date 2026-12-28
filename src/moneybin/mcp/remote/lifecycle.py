"""Bounded observer IPC invalidates the existing live authority on every failure."""

from __future__ import annotations

import asyncio
import json
import logging
import math
import sys
import time
from collections.abc import Awaitable, Callable
from contextlib import suppress
from pathlib import Path
from typing import Any, cast

from moneybin.config import RemoteMCPConfig
from moneybin.mcp.remote.authority import RemoteAuthority
from moneybin.mcp.remote.native_observer import INVALIDATION_REASONS, MAX_RECORD_BYTES

logger = logging.getLogger(__name__)


class LifecycleMonitorUnavailableError(RuntimeError):
    """Native lifecycle liveness cannot safely admit a local unlock."""


def _closed_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate lifecycle field")
        result[key] = value
    return result


async def _spawn_observer(config: RemoteMCPConfig) -> asyncio.subprocess.Process:
    return await asyncio.create_subprocess_exec(
        sys.executable,
        str(Path(__file__).with_name("native_observer.py")),
        "--heartbeat-seconds",
        str(config.heartbeat_seconds),
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
        close_fds=True,
        env={},
        limit=MAX_RECORD_BYTES + 1,
    )


class LifecycleMonitor:
    """Own one observer handle; no record creates a lease or restores a prior one."""

    def __init__(
        self,
        authority: RemoteAuthority,
        config: RemoteMCPConfig,
        *,
        process_factory: Callable[
            [RemoteMCPConfig], Awaitable[asyncio.subprocess.Process]
        ] = _spawn_observer,
    ) -> None:
        """Bind one session authority to an explicitly owned observer process."""
        self._authority, self._config = authority, config
        self._factory = process_factory
        self._process: asyncio.subprocess.Process | None = None
        self._task: asyncio.Task[None] | None = None
        self._ready = asyncio.Event()
        self._reaping = asyncio.Lock()
        self._seen_ready = False
        self._failed = False
        self._last_stamp: float | None = None
        self.healthy = False

    def _fail(self) -> None:
        self._authority.monitor_failed()
        self.healthy = False
        self._failed = True
        self._ready.set()

    def observe(self, line: bytes) -> None:
        """Accept only timely fixed records; untrusted child text is never echoed."""
        try:
            if self._failed or not line.endswith(b"\n") or len(line) > MAX_RECORD_BYTES:
                raise ValueError
            record: Any = json.loads(line, object_pairs_hook=_closed_object)
            if not isinstance(record, dict):
                raise ValueError
            record = cast(dict[str, Any], record)
            event, stamp = record.get("event"), record.get("monotonic")
            if (
                event not in {"ready", "heartbeat", "invalidate", "stopped"}
                or set(record)
                != (
                    {"event", "monotonic", "reason"}
                    if event == "invalidate"
                    else {"event", "monotonic"}
                )
                or isinstance(stamp, bool)
                or not isinstance(stamp, int | float)
                or not math.isfinite(stamp)
                or not 0
                <= time.monotonic() - stamp
                < self._config.heartbeat_max_age_seconds
                or (self._last_stamp is not None and stamp < self._last_stamp)
            ):
                raise ValueError
            self._last_stamp = stamp
            if event == "ready":
                if self._seen_ready:
                    raise ValueError
                self._seen_ready = True
                self._authority.monitor_failed()
            elif event == "heartbeat":
                if not self._seen_ready:
                    raise ValueError
                self._authority.heartbeat()
                self.healthy = True
                self._ready.set()
            elif event == "invalidate":
                if record["reason"] not in INVALIDATION_REASONS:
                    raise ValueError
                self._authority.monitor_failed()
                self.healthy = False
            else:
                raise ValueError
        except (ValueError, TypeError, UnicodeError, OverflowError):
            self._fail()
            raise LifecycleMonitorUnavailableError(
                "Native lifecycle monitor is unavailable."
            ) from None

    async def start(self) -> None:
        """Remain locked until a registered observer emits ready then heartbeat."""
        if self._task is not None or self._failed:
            raise LifecycleMonitorUnavailableError(
                "Native lifecycle monitor is unavailable."
            )
        self._authority.monitor_failed()
        try:
            self._process = await self._factory(self._config)
            if self._process.stdin is None or self._process.stdout is None:
                raise LifecycleMonitorUnavailableError(
                    "Native lifecycle monitor is unavailable."
                )
            self._task = asyncio.create_task(self._read())
            async with asyncio.timeout(self._config.heartbeat_max_age_seconds):
                await self._ready.wait()
            if not self.healthy or self._process.returncode is not None:
                raise LifecycleMonitorUnavailableError(
                    "Native lifecycle monitor is unavailable."
                )
        except (Exception, asyncio.CancelledError) as error:
            await self.stop()
            if isinstance(error, asyncio.CancelledError):
                raise
            raise LifecycleMonitorUnavailableError(
                "Native lifecycle monitor is unavailable."
            ) from None

    async def _read(self) -> None:
        try:
            process = self._process
            if process is None or process.stdout is None:
                raise LifecycleMonitorUnavailableError
            while process.returncode is None:
                async with asyncio.timeout(self._config.heartbeat_max_age_seconds):
                    line = await process.stdout.readline()
                if not line:
                    raise LifecycleMonitorUnavailableError
                self.observe(line)
        except (Exception, asyncio.CancelledError):
            logger.warning(
                "Native lifecycle observation stopped; remote authority denied."
            )
        finally:
            self._fail()
            await self._reap()

    async def _reap(self) -> None:
        async with self._reaping:
            process = self._process
            if process is None:
                return
            if process.stdin is not None:
                process.stdin.close()
            try:
                async with asyncio.timeout(self._config.stop_grace_seconds):
                    await process.wait()
            except TimeoutError:
                with suppress(ProcessLookupError):
                    process.kill()
                async with asyncio.timeout(self._config.stop_grace_seconds):
                    await process.wait()

    async def stop(self) -> None:
        """Invalidate immediately, close the owned pipe and reap only its handle."""
        self._fail()
        if self._process is not None and self._process.stdin is not None:
            self._process.stdin.close()
        if self._task is not None and not self._task.done():
            self._task.cancel()
        if self._task is not None:
            with suppress(asyncio.CancelledError):
                await self._task
        await self._reap()

    async def wait_closed(self) -> None:
        """Await terminal denial and owned-child cleanup after a monitor failure."""
        if self._task is not None:
            await asyncio.shield(self._task)
