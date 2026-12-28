"""Real pipes pin synchronous, bounded, sticky owner-liveness decisions."""

from __future__ import annotations

import math
import os
import socket
import subprocess  # noqa: S404  # fixed synthetic pipe owner only
import sys
import time
from collections.abc import Iterator
from contextlib import suppress

import pytest

pytestmark = pytest.mark.unit


@pytest.fixture
def pipe() -> Iterator[tuple[int, int]]:
    reader, writer = os.pipe()
    try:
        yield reader, writer
    finally:
        for fd in (reader, writer):
            with suppress(OSError):
                os.close(fd)


class Clock:
    """Control owner deadlines without sleeps or wall-clock dependencies."""

    def __init__(self) -> None:
        """Start from a literal positive monotonic timestamp."""
        self.now = 100.0

    def __call__(self) -> float:
        return self.now


def test_empty_pipe_is_nonblocking_and_first_record_enables_checks(
    pipe: tuple[int, int],
) -> None:
    from moneybin.mcp.remote.owner_liveness import OwnerLiveness, OwnerLivenessError

    clock = Clock()
    owner = OwnerLiveness(pipe[0], monotonic=clock)
    try:
        assert not owner.poll()
        assert not owner.alive
        with pytest.raises(OwnerLivenessError):
            owner.check()
        os.write(pipe[1], b"heartbeat 100\n")
        assert owner.poll()
        owner.check()
        assert owner.alive
    finally:
        owner.close()


@pytest.mark.parametrize("age", [0, -1, math.inf, math.nan, 3.01])
def test_invalid_liveness_bounds_preserve_caller_descriptor(
    pipe: tuple[int, int], age: float
) -> None:
    from moneybin.mcp.remote.owner_liveness import OwnerLiveness

    with pytest.raises(ValueError):
        OwnerLiveness(pipe[0], max_age=age)
    os.fstat(pipe[0])


def test_socket_is_not_an_owner_pipe() -> None:
    from moneybin.mcp.remote.owner_liveness import OwnerLiveness

    left, right = socket.socketpair()
    try:
        with pytest.raises(ValueError):
            OwnerLiveness(left.fileno())
        assert left.fileno() >= 0
    finally:
        left.close()
        right.close()


@pytest.mark.parametrize(
    "record",
    [
        b"garbage\n",
        b"heartbeat nan\n",
        b"heartbeat inf\n",
        b"heartbeat -1\n",
        b"heartbeat 101\n",
        b"heartbeat 97\n",
        b"heartbeat 100 \n",
        b"heartbeat 1_00\n",
        b"heartbeat \xff\n",
        b"heartbeat 100\r\n",
        b"heartbeat 100 extra\n",
        b"x" * 129,
    ],
)
def test_bad_record_is_sanitized_and_permanently_denies(
    pipe: tuple[int, int], record: bytes
) -> None:
    from moneybin.mcp.remote.owner_liveness import OwnerLiveness, OwnerLivenessError

    owner = OwnerLiveness(pipe[0], monotonic=Clock())
    try:
        os.write(pipe[1], record)
        with pytest.raises(OwnerLivenessError) as failure:
            owner.poll()
        assert str(failure.value) == "Remote session owner is unavailable."
        os.write(pipe[1], b"heartbeat 100\n")
        assert not owner.alive
        with pytest.raises(OwnerLivenessError):
            owner.check()
    finally:
        owner.close()


@pytest.mark.parametrize("first", [False, True])
def test_fresh_record_cannot_revive_lease_after_unobserved_stall(
    pipe: tuple[int, int], first: bool
) -> None:
    from moneybin.mcp.remote.owner_liveness import OwnerLiveness, OwnerLivenessError

    clock = Clock()
    owner = OwnerLiveness(pipe[0], monotonic=clock)
    try:
        if first:
            os.write(pipe[1], b"heartbeat 100\n")
            assert owner.poll()
        clock.now = 103.0
        os.write(pipe[1], b"heartbeat 103\n")
        with pytest.raises(OwnerLivenessError):
            owner.poll()
        clock.now = 103.1
        os.write(pipe[1], b"heartbeat 103.1\n")
        assert not owner.alive
    finally:
        owner.close()


@pytest.mark.parametrize("stamp", ["100", "99.9"])
def test_duplicate_and_replayed_records_deny(pipe: tuple[int, int], stamp: str) -> None:
    from moneybin.mcp.remote.owner_liveness import OwnerLiveness, OwnerLivenessError

    clock = Clock()
    owner = OwnerLiveness(pipe[0], monotonic=clock)
    try:
        os.write(pipe[1], b"heartbeat 100\n")
        assert owner.poll()
        clock.now = 100.1
        os.write(pipe[1], f"heartbeat {stamp}\n".encode("ascii"))
        with pytest.raises(OwnerLivenessError):
            owner.poll()
    finally:
        owner.close()


def test_partial_record_does_not_renew_and_eof_denies(pipe: tuple[int, int]) -> None:
    from moneybin.mcp.remote.owner_liveness import OwnerLiveness, OwnerLivenessError

    clock = Clock()
    owner = OwnerLiveness(pipe[0], monotonic=clock)
    try:
        os.write(pipe[1], b"heartbeat 10")
        assert not owner.poll()
        os.write(pipe[1], b"0\n")
        assert owner.poll()
        os.write(pipe[1], b"heartbeat 100.1")
        owner.poll()
        os.close(pipe[1])
        with pytest.raises(OwnerLivenessError):
            owner.poll()
    finally:
        owner.close()


def test_partial_record_cannot_postpone_expiry(pipe: tuple[int, int]) -> None:
    from moneybin.mcp.remote.owner_liveness import OwnerLiveness, OwnerLivenessError

    clock = Clock()
    owner = OwnerLiveness(pipe[0], monotonic=clock)
    try:
        os.write(pipe[1], b"heartbeat 100\n")
        assert owner.poll()
        clock.now = 102.9
        os.write(pipe[1], b"heartbeat 102.9")
        owner.poll()
        clock.now = 103
        os.write(pipe[1], b"\n")
        with pytest.raises(OwnerLivenessError):
            owner.poll()
    finally:
        owner.close()


def test_close_consumes_descriptor_once_even_after_number_is_reused(
    pipe: tuple[int, int],
) -> None:
    from moneybin.mcp.remote.owner_liveness import OwnerLiveness

    owner = OwnerLiveness(pipe[0], monotonic=Clock())
    owner.close()
    replacement = os.open(os.devnull, os.O_RDONLY)
    try:
        assert replacement == pipe[0]
        owner.close()
        os.fstat(replacement)
        assert not owner.alive
    finally:
        os.close(replacement)


def test_one_poll_reads_only_one_bounded_chunk(pipe: tuple[int, int]) -> None:
    from moneybin.mcp.remote.owner_liveness import OwnerLiveness, OwnerLivenessError

    clock = Clock()
    owner = OwnerLiveness(pipe[0], monotonic=clock)
    try:
        records = b"".join(f"heartbeat {99 + i / 10000}\n".encode() for i in range(300))
        assert len(records) > 4096
        os.write(pipe[1], records + b"malformed\n")
        assert owner.poll()
        with pytest.raises(OwnerLivenessError):
            owner.poll()
    finally:
        owner.close()


async def test_wait_ready_yields_until_a_real_record(pipe: tuple[int, int]) -> None:
    import asyncio

    from moneybin.mcp.remote.owner_liveness import OwnerLiveness

    owner = OwnerLiveness(pipe[0])
    try:
        task = asyncio.create_task(owner.wait_ready())
        await asyncio.sleep(0)
        assert not task.done()
        os.write(pipe[1], f"heartbeat {time.monotonic()}\n".encode())
        await asyncio.wait_for(task, 1)
        assert owner.alive
    finally:
        owner.close()


def test_sigkill_of_actual_pipe_writer_denies(pipe: tuple[int, int]) -> None:
    from moneybin.mcp.remote.owner_liveness import OwnerLiveness, OwnerLivenessError

    process = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(60)"],
        pass_fds=(pipe[1],),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    owner = OwnerLiveness(pipe[0], monotonic=Clock())
    try:
        os.write(pipe[1], b"heartbeat 100\n")
        assert owner.poll()
        os.close(pipe[1])
        process.kill()
        process.wait(timeout=1)
        with pytest.raises(OwnerLivenessError):
            owner.poll()
    finally:
        owner.close()
        if process.poll() is None:
            process.kill()
        process.wait(timeout=1)


def test_writer_emits_only_timestamp_liveness_and_consumes_fd(
    pipe: tuple[int, int],
) -> None:
    from moneybin.mcp.remote.owner_liveness import OwnerHeartbeatWriter

    clock = Clock()
    writer = OwnerHeartbeatWriter(pipe[1], monotonic=clock)
    writer.write()
    assert os.read(pipe[0], 128) == b"heartbeat 100.0\n"
    writer.close()
    writer.close()
    with pytest.raises(OSError):
        os.fstat(pipe[1])


def test_full_pipe_fails_writer_permanently_without_dropping_records(
    pipe: tuple[int, int],
) -> None:
    from moneybin.mcp.remote.owner_liveness import (
        OwnerHeartbeatWriter,
        OwnerLivenessError,
    )

    writer = OwnerHeartbeatWriter(pipe[1], monotonic=Clock())
    try:
        with suppress(BlockingIOError):
            while True:
                os.write(pipe[1], b"x" * 4096)
        with pytest.raises(OwnerLivenessError):
            writer.write()
        os.read(pipe[0], 4096)
        with pytest.raises(OwnerLivenessError):
            writer.write()
    finally:
        writer.close()


@pytest.mark.parametrize("stamp", [math.nan, math.inf, -1])
def test_writer_rejects_invalid_clock(pipe: tuple[int, int], stamp: float) -> None:
    from moneybin.mcp.remote.owner_liveness import (
        OwnerHeartbeatWriter,
        OwnerLivenessError,
    )

    clock = Clock()
    clock.now = stamp
    writer = OwnerHeartbeatWriter(pipe[1], monotonic=clock)
    try:
        with pytest.raises(OwnerLivenessError):
            writer.write()
    finally:
        writer.close()


def test_poll_cannot_report_alive_after_read_crosses_deadline(
    pipe: tuple[int, int], monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin.mcp.remote.owner_liveness import OwnerLiveness, OwnerLivenessError

    clock = Clock()
    owner = OwnerLiveness(pipe[0], monotonic=clock)
    actual_read = os.read

    def delayed_read(fd: int, size: int) -> bytes:
        chunk = actual_read(fd, size)
        clock.now = 103.0
        return chunk

    try:
        os.write(pipe[1], b"heartbeat 100\n")
        monkeypatch.setattr(os, "read", delayed_read)
        with pytest.raises(OwnerLivenessError):
            owner.poll()
        assert not owner.alive
    finally:
        owner.close()


def test_short_write_is_terminal_with_real_pipe_side_effect(
    pipe: tuple[int, int], monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin.mcp.remote.owner_liveness import (
        OwnerHeartbeatWriter,
        OwnerLivenessError,
    )

    clock = Clock()
    writer = OwnerHeartbeatWriter(pipe[1], monotonic=clock)
    actual_write = os.write

    def short_write(fd: int, record: bytes) -> int:
        return actual_write(fd, record[:-1])

    try:
        monkeypatch.setattr(os, "write", short_write)
        with pytest.raises(OwnerLivenessError):
            writer.write()
        assert os.read(pipe[0], 128) == b"heartbeat 100.0"
        clock.now = 101
        with pytest.raises(OwnerLivenessError):
            writer.write()
    finally:
        writer.close()


def test_concurrent_checks_and_close_always_end_denied(pipe: tuple[int, int]) -> None:
    from concurrent.futures import ThreadPoolExecutor

    from moneybin.mcp.remote.owner_liveness import OwnerLiveness

    owner = OwnerLiveness(pipe[0], monotonic=Clock())
    os.write(pipe[1], b"heartbeat 100\n")
    assert owner.alive
    with ThreadPoolExecutor(max_workers=4) as workers:
        checks = [workers.submit(lambda: owner.alive) for _ in range(30)]
        closures = [workers.submit(owner.close) for _ in range(6)]
        for check in checks:
            assert isinstance(check.result(timeout=1), bool)
        for close in closures:
            close.result(timeout=1)
    assert not owner.alive


@pytest.mark.parametrize("previously_ready", [True, False])
def test_closed_writer_overrides_buffered_heartbeat(
    pipe: tuple[int, int], previously_ready: bool
) -> None:
    from moneybin.mcp.remote.owner_liveness import OwnerLiveness, OwnerLivenessError

    clock = Clock()
    owner = OwnerLiveness(pipe[0], monotonic=clock)
    try:
        if previously_ready:
            os.write(pipe[1], b"heartbeat 99.9\n")
            assert owner.alive
        os.write(pipe[1], b"heartbeat 100\n")
        os.close(pipe[1])
        with pytest.raises(OwnerLivenessError):
            owner.check()
        assert not owner.alive
    finally:
        owner.close()
