"""Observer IPC invalidates the real authority without native OS events."""

import asyncio
import json
import sys
import time
from datetime import timedelta

import pytest

from moneybin.config import RemoteMCPConfig
from moneybin.mcp.remote.authority import RemoteAccessDeniedError, RemoteAuthority
from moneybin.mcp.remote.lifecycle import (
    LifecycleMonitor,
    LifecycleMonitorUnavailableError,
)
from moneybin.privacy.authorization import VerifiedConnection
from tests.moneybin.test_mcp.remote.test_authority import (
    authority as authority,
)
from tests.moneybin.test_mcp.remote.test_authority import (
    clock as clock,
)
from tests.moneybin.test_mcp.remote.test_authority import (
    connection as connection,
)
from tests.moneybin.test_mcp.remote.test_authority import (
    grant as grant,
)
from tests.moneybin.test_mcp.remote.test_authority import (
    state as state,
)


@pytest.mark.parametrize("session_bound", [False, True])
@pytest.mark.parametrize(
    "reason",
    [
        "lock",
        "sleep",
        "wake",
        "session_inactive",
        "session_active",
        "protected_data_unavailable",
    ],
)
async def test_lifecycle_event_cancels_dispatch_commit_and_send_until_local_unlock(
    authority: RemoteAuthority,
    connection: VerifiedConnection,
    reason: str,
    session_bound: bool,
) -> None:
    monitor = LifecycleMonitor(authority, RemoteMCPConfig())
    now = time.monotonic()
    monitor.observe(json.dumps({"event": "ready", "monotonic": now}).encode() + b"\n")
    monitor.observe(
        json.dumps({"event": "heartbeat", "monotonic": now}).encode() + b"\n"
    )
    with pytest.raises(RemoteAccessDeniedError):
        await authority.register_request(connection, "reports.read")
    if session_bound:
        authority.resume(intent=authority.begin_unlock())
    else:
        authority.unlock(timedelta(minutes=1))
    request = await authority.register_request(connection, "reports.read")
    monitor.observe(
        json.dumps({"event": "invalidate", "reason": reason, "monotonic": now}).encode()
        + b"\n"
    )
    with pytest.raises(RemoteAccessDeniedError):
        authority.check(request)
    with pytest.raises(RemoteAccessDeniedError), authority.publication(request):
        pytest.fail("Invalidated authority entered a commit")
    with pytest.raises(RemoteAccessDeniedError):
        async with authority.send_publication(request):
            pytest.fail("Invalidated authority entered a send")
    monitor.observe(
        json.dumps({"event": "heartbeat", "monotonic": now}).encode() + b"\n"
    )
    with pytest.raises(RemoteAccessDeniedError):
        await authority.register_request(connection, "reports.read")
    authority.unlock(timedelta(minutes=1))
    fresh = await authority.register_request(connection, "reports.read")
    await authority.finish_request(fresh)


@pytest.mark.parametrize(
    "record",
    [
        b"not-json\n",
        b"{}\n",
        b"[]\n",
        b'{"event":"heartbeat","monotonic":1,"extra":"PRIVATE"}\n',
        b'{"event":"heartbeat","event":"ready","monotonic":1}\n',
        b'{"event":"heartbeat","monotonic":NaN}\n',
        b'{"event":"heartbeat","monotonic":true}\n',
        b'{"event":"invalidate","reason":"unlock","monotonic":1}\n',
        b'{"event":"ready","monotonic":1}',
        b"x" * 1024 + b"\n",
    ],
)
def test_untrusted_observer_records_are_refused_without_echo(
    authority: RemoteAuthority,
    record: bytes,
) -> None:
    monitor = LifecycleMonitor(authority, RemoteMCPConfig())
    with pytest.raises(LifecycleMonitorUnavailableError) as caught:
        monitor.observe(record)
    assert "PRIVATE" not in str(caught.value)
    with pytest.raises(RemoteAccessDeniedError):
        authority.unlock(timedelta(minutes=1))


def test_buffered_stale_heartbeat_cannot_refresh_authority(
    authority: RemoteAuthority,
) -> None:
    monitor = LifecycleMonitor(authority, RemoteMCPConfig())
    with pytest.raises(LifecycleMonitorUnavailableError):
        monitor.observe(
            json.dumps({"event": "ready", "monotonic": time.monotonic() - 4}).encode()
            + b"\n"
        )


async def _child(body: str) -> asyncio.subprocess.Process:
    return await asyncio.create_subprocess_exec(
        sys.executable,
        "-u",
        "-c",
        body,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
        env={},
        limit=513,
    )


_READY_HEARTBEAT = "import json,os,sys,time\nfor event in ('ready','heartbeat'):\n print(json.dumps({'event':event,'monotonic':time.monotonic()}),flush=True)\n"


async def test_synthetic_child_owner_eof_is_reaped_and_never_grants(
    authority: RemoteAuthority,
    connection: VerifiedConnection,
) -> None:
    process = await _child(_READY_HEARTBEAT + "sys.stdin.buffer.read()\n")

    async def spawn(_: RemoteMCPConfig) -> asyncio.subprocess.Process:
        return process

    monitor = LifecycleMonitor(authority, RemoteMCPConfig(), process_factory=spawn)
    await monitor.start()
    try:
        assert monitor.healthy
        with pytest.raises(RemoteAccessDeniedError):
            await authority.register_request(connection, "reports.read")
        authority.unlock(timedelta(minutes=1))
    finally:
        await monitor.stop()
    assert process.returncode == 0
    assert monitor.healthy is False
    with pytest.raises(RemoteAccessDeniedError):
        authority.unlock(timedelta(minutes=1))


@pytest.mark.parametrize("ending", ["stale", "malformed", "eof", "exit"])
async def test_synthetic_child_failure_denies_and_reaps_the_owned_process(
    authority: RemoteAuthority,
    connection: VerifiedConnection,
    ending: str,
) -> None:
    endings = {
        "stale": "sys.stdin.buffer.read()\n",
        "malformed": "time.sleep(.03)\nprint('PRIVATE',flush=True)\nsys.stdin.buffer.read()\n",
        "eof": "time.sleep(.03)\nos.close(1)\nsys.stdin.buffer.read()\n",
        "exit": "time.sleep(.03)\nraise SystemExit(9)\n",
    }
    process = await _child(_READY_HEARTBEAT + endings[ending])

    async def spawn(_: RemoteMCPConfig) -> asyncio.subprocess.Process:
        return process

    config = RemoteMCPConfig(
        heartbeat_seconds=0.02, heartbeat_max_age_seconds=0.15, stop_grace_seconds=0.2
    )
    monitor = LifecycleMonitor(authority, config, process_factory=spawn)
    await monitor.start()
    authority.unlock(timedelta(minutes=1))
    request = await authority.register_request(connection, "reports.read")
    await asyncio.wait_for(monitor.wait_closed(), timeout=2)
    assert monitor.healthy is False
    assert process.returncode is not None
    with pytest.raises(RemoteAccessDeniedError):
        authority.check(request)
    with pytest.raises(RemoteAccessDeniedError):
        authority.unlock(timedelta(minutes=1))


async def test_startup_requires_ready_then_heartbeat_and_reaps_unready_child(
    authority: RemoteAuthority,
) -> None:
    process = await _child(
        "import sys\nprint('not-ready',flush=True)\nsys.stdin.buffer.read()\n"
    )

    async def spawn(_: RemoteMCPConfig) -> asyncio.subprocess.Process:
        return process

    monitor = LifecycleMonitor(authority, RemoteMCPConfig(), process_factory=spawn)
    with pytest.raises(LifecycleMonitorUnavailableError):
        await monitor.start()
    assert process.returncode == 0
