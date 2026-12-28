"""Bounded ordinary-pipe heartbeats prove liveness, never grant authority."""

from __future__ import annotations

import asyncio
import fcntl
import math
import os
import re
import select
import stat
import threading
import time
from collections.abc import Callable

MAX_OWNER_AGE_SECONDS = 3.0
HEARTBEAT_INTERVAL_SECONDS = 1.0
_MAX_RECORD_BYTES = 128
_READ_BYTES = 4096
_POLL_SECONDS = 0.02
_RECORD = re.compile(rb"heartbeat ([0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?)")
_UNAVAILABLE = "Remote session owner is unavailable."


class OwnerLivenessError(RuntimeError):
    """The owner cannot safely authorize further session activity."""


def _validate_pipe(descriptor: int, mode: int) -> None:
    if (
        not stat.S_ISFIFO(os.fstat(descriptor).st_mode)
        or fcntl.fcntl(descriptor, fcntl.F_GETFL) & os.O_ACCMODE != mode
    ):
        raise ValueError("An ordinary owner-liveness pipe is required.")
    os.set_blocking(descriptor, False)


class OwnerLiveness:
    """Consume one read descriptor; each poll performs at most one bounded read.

    Check the previous deadline before reading: a newly queued fresh timestamp
    must never revive an owner after a stalled event loop missed its deadline.
    No monitor is started implicitly. Callers check at each authority boundary.
    """

    def __init__(
        self,
        read_fd: int,
        *,
        max_age: float = MAX_OWNER_AGE_SECONDS,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        """Validate and take ownership of the explicit nonblocking read pipe."""
        if not math.isfinite(max_age) or not 0 < max_age <= MAX_OWNER_AGE_SECONDS:
            raise ValueError("Owner liveness must expire within three seconds.")
        _validate_pipe(read_fd, os.O_RDONLY)
        self._hangup = select.poll()
        self._hangup.register(read_fd, select.POLLIN)
        self._fd: int | None = read_fd
        self._max_age = max_age
        self._monotonic = monotonic
        self._initial_stamp = monotonic()
        self._last_stamp: float | None = None
        self._buffer = b""
        self._failed = False
        self._mutex = threading.Lock()

    def poll(self) -> bool:
        """Return readiness or raise a sanitized, permanently latched failure."""
        with self._mutex:
            if self._failed or self._fd is None:
                raise OwnerLivenessError(_UNAVAILABLE)
            try:
                now = self._monotonic()
                previous = (
                    self._initial_stamp
                    if self._last_stamp is None
                    else self._last_stamp
                )
                if not math.isfinite(now) or not 0 <= now - previous < self._max_age:
                    raise ValueError
                try:
                    chunk = os.read(self._fd, _READ_BYTES)
                except BlockingIOError:
                    chunk = None
                if chunk == b"":
                    raise ValueError
                if chunk is not None:
                    self._buffer += chunk
                    while b"\n" in self._buffer:
                        line, self._buffer = self._buffer.split(b"\n", 1)
                        match = _RECORD.fullmatch(line)
                        if len(line) + 1 > _MAX_RECORD_BYTES or match is None:
                            raise ValueError
                        stamp = float(match[1])
                        if (
                            not math.isfinite(stamp)
                            or not 0 <= now - stamp < self._max_age
                            or (
                                self._last_stamp is not None
                                and stamp <= self._last_stamp
                            )
                        ):
                            raise ValueError
                        self._last_stamp = stamp
                    if len(self._buffer) >= _MAX_RECORD_BYTES:
                        raise ValueError
                # A final heartbeat can remain readable after owner death.
                # Darwin requires POLLIN interest to report pipe hangup.
                if any(
                    mask & (select.POLLHUP | select.POLLERR | select.POLLNVAL)
                    for _, mask in self._hangup.poll(0)
                ):
                    raise ValueError
                finished = self._monotonic()
                latest = (
                    self._initial_stamp
                    if self._last_stamp is None
                    else self._last_stamp
                )
                if (
                    not math.isfinite(finished)
                    or not 0 <= finished - latest < self._max_age
                ):
                    raise ValueError
                return self._last_stamp is not None
            except (OSError, ValueError, OverflowError):
                self._failed = True
                raise OwnerLivenessError(_UNAVAILABLE) from None

    def check(self) -> None:
        """Deny synchronously before readiness and after any terminal failure."""
        if not self.poll():
            raise OwnerLivenessError(_UNAVAILABLE)

    @property
    def alive(self) -> bool:
        """Refresh the pipe and fail closed for synchronous authority callbacks."""
        try:
            return self.poll()
        except OwnerLivenessError:
            return False

    async def wait_ready(self) -> None:
        """Yield between bounded polls until the first valid owner record."""
        while not self.poll():
            await asyncio.sleep(_POLL_SECONDS)

    def close(self) -> None:
        """Permanently deny and consume the transferred descriptor exactly once."""
        with self._mutex:
            self._failed = True
            descriptor, self._fd = self._fd, None
            if descriptor is not None:
                os.close(descriptor)


class OwnerHeartbeatWriter:
    """Consume a write descriptor; emit atomic timestamps without renewing grants."""

    def __init__(
        self,
        write_fd: int,
        *,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        """Validate and take ownership of the explicit nonblocking write pipe."""
        _validate_pipe(write_fd, os.O_WRONLY)
        self._fd: int | None = write_fd
        self._monotonic = monotonic
        self._last_stamp: float | None = None
        self._failed = False
        self._mutex = threading.Lock()

    def write(self) -> None:
        """Write once without blocking; overflow, short writes, and EOF are terminal."""
        with self._mutex:
            if self._failed or self._fd is None:
                raise OwnerLivenessError(_UNAVAILABLE)
            try:
                stamp = self._monotonic()
                if (
                    not math.isfinite(stamp)
                    or stamp < 0
                    or (self._last_stamp is not None and stamp <= self._last_stamp)
                ):
                    raise ValueError
                record = f"heartbeat {stamp}\n".encode("ascii")
                if (
                    len(record) > _MAX_RECORD_BYTES
                    or len(record) > os.fpathconf(self._fd, "PC_PIPE_BUF")
                    or os.write(self._fd, record) != len(record)
                ):
                    raise ValueError
                self._last_stamp = stamp
            except (OSError, ValueError, OverflowError):
                self._failed = True
                raise OwnerLivenessError(_UNAVAILABLE) from None

    def close(self) -> None:
        """Permanently stop heartbeats and consume the descriptor exactly once."""
        with self._mutex:
            self._failed = True
            descriptor, self._fd = self._fd, None
            if descriptor is not None:
                os.close(descriptor)
