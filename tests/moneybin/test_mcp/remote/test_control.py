"""Private control uses OS peer identity and bounded, typed local messages."""

import asyncio
import json
import os
import socket
import tempfile
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pydantic import JsonValue

from moneybin.privacy.authorization import VerifiedConnection
from moneybin.privacy.taxonomy import DataClass
from moneybin.services.remote_access import control
from moneybin.services.remote_access.models import GrantApproval
from tests.moneybin.test_mcp.remote import SOCKET_ROOT


@pytest.fixture
def socket_path() -> Iterator[Path]:
    # macOS's sockaddr_un limit excludes pytest's long temporary roots.
    with tempfile.TemporaryDirectory(prefix="mbctl-", dir=SOCKET_ROOT) as root:
        yield Path(root) / "control.sock"


async def status_handler(request: control.ControlRequest) -> dict[str, JsonValue]:
    return {"command": request.command, "locked": True}


async def raw_request(path: Path, payload: bytes) -> bytes:
    reader, writer = await asyncio.open_unix_connection(str(path))
    try:
        writer.write(payload)
        await writer.drain()
        return await asyncio.wait_for(reader.read(), timeout=2)
    finally:
        writer.close()
        await writer.wait_closed()


def foreign_peer_uid(_: socket.socket) -> int:
    return os.geteuid() + 1


async def test_private_socket_dispatches_status_and_cleans_up(
    socket_path: Path,
) -> None:
    async with control.LocalControlServer(socket_path, status_handler):
        assert socket_path.stat().st_mode & 0o777 == 0o600
        assert socket_path.stat().st_uid == os.geteuid()
        reply = await control.request_control(socket_path, control.StatusRequest())
        assert reply.ok is True
        assert reply.result == {"command": "status", "locked": True}
        assert reply.error is None
    assert not socket_path.exists()


@pytest.mark.parametrize(
    ("payload", "command"),
    [
        (b'{"command":"status"}\n', "status"),
        (b'{"command":"lock"}\n', "lock"),
        (b'{"command":"revoke"}\n', "revoke"),
        (b'{"command":"revoke","grant_id":"synthetic-grant"}\n', "revoke"),
        (b'{"command":"unlock","duration_seconds":60}\n', "unlock"),
    ],
)
async def test_only_declared_commands_reach_handler(
    socket_path: Path, payload: bytes, command: str
) -> None:
    async with control.LocalControlServer(socket_path, status_handler):
        reply = json.loads(await raw_request(socket_path, payload))
        assert reply == {
            "ok": True,
            "result": {"command": command, "locked": True},
            "error": None,
        }


async def test_approve_preserves_typed_owner_terms(socket_path: Path) -> None:
    approval = GrantApproval(
        connection=VerifiedConnection(
            issuer="https://identity.example.test",
            subject="synthetic-owner",
            client_id="synthetic-client",
            connection_id="synthetic-connection",
            resource="https://remote.example.test/mcp",
        ),
        operations=frozenset({"reports.read"}),
        classes=frozenset({DataClass.AGGREGATE}),
        purpose="Synthetic local control test",
        expires_at=datetime.now(UTC) + timedelta(minutes=5),
        policy_version="1",
    )

    async def approve_handler(request: control.ControlRequest) -> dict[str, JsonValue]:
        assert isinstance(request, control.ApproveRequest)
        assert request.approval == approval
        return {"approved": True}

    async with control.LocalControlServer(socket_path, approve_handler):
        reply = await control.request_control(
            socket_path, control.ApproveRequest(approval=approval)
        )
        assert reply.ok
        assert reply.result == {"approved": True}


@pytest.mark.parametrize(
    "payload",
    [
        b'{"command":"status","profile":"other"}\n',
        b'{"command":"__call__"}\n',
        b'{"command":"unlock","duration_seconds":0}\n',
        b'{"command":"unlock","duration_seconds":28801}\n',
        b'{"command":"unlock","duration_seconds":true}\n',
        b'{"command":"unlock","duration_seconds":"60"}\n',
        b'{"command":"unlock","duration_seconds":NaN}\n',
        b'{"command":"unlock","duration_seconds":Infinity}\n',
        b'{"command":"unlock","duration_seconds":1e999}\n',
        b'{"command":"status","command":"lock"}\n',
        b'{"command":"status"} trailing\n',
        b'{"command":"approve","approval":{}}\n',
        b'{"command":"revoke","grant_id":""}\n',
        b"[]\n",
        b"\xff\n",
        b"{}" + b" " * 16384 + b"\n",
    ],
)
async def test_invalid_messages_never_dispatch(
    socket_path: Path, payload: bytes
) -> None:
    async def forbidden_handler(_: control.ControlRequest) -> dict[str, JsonValue]:
        pytest.fail("Invalid request reached the control handler")

    async with control.LocalControlServer(socket_path, forbidden_handler):
        reply = json.loads(await raw_request(socket_path, payload))
        assert reply == {"ok": False, "result": None, "error": "invalid_request"}


async def test_handler_errors_never_disclose_exception(socket_path: Path) -> None:
    async def failing_handler(_: control.ControlRequest) -> dict[str, JsonValue]:
        raise RuntimeError("synthetic private error must not cross the socket")

    async with control.LocalControlServer(socket_path, failing_handler):
        reply = await control.request_control(socket_path, control.LockRequest())
        assert not reply.ok
        assert reply.result is None
        assert reply.error == "unavailable"


async def test_oversized_reply_is_replaced_with_fixed_error(socket_path: Path) -> None:
    async def huge_handler(_: control.ControlRequest) -> dict[str, JsonValue]:
        return {"value": "a" * 16384}

    async with control.LocalControlServer(socket_path, huge_handler):
        reply = await control.request_control(socket_path, control.StatusRequest())
        assert not reply.ok
        assert reply.error == "unavailable"


def test_real_socket_credentials_match_effective_uid() -> None:
    left, right = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    with left, right:
        # Exercise the OS adapter directly as well as both wire endpoints.
        assert control._peer_uid(left) == os.geteuid()  # pyright: ignore[reportPrivateUsage]
        assert control._peer_uid(right) == os.geteuid()  # pyright: ignore[reportPrivateUsage]


def test_peer_credentials_fail_closed_on_unsupported_platform(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(control.sys, "platform", "unsupported")
    left, right = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    with left, right, pytest.raises(control.LocalControlError):
        control._peer_uid(left)  # pyright: ignore[reportPrivateUsage]  # fail-closed adapter test


async def test_foreign_peer_is_rejected_before_reading(
    socket_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def forbidden_handler(_: control.ControlRequest) -> dict[str, JsonValue]:
        pytest.fail("Unverified peer reached the handler")

    async with control.LocalControlServer(socket_path, forbidden_handler):
        monkeypatch.setattr(control, "_peer_uid", foreign_peer_uid)
        reader, writer = await asyncio.open_unix_connection(str(socket_path))
        try:
            assert await asyncio.wait_for(reader.read(), 1) == b""
        finally:
            writer.close()
            await writer.wait_closed()


async def test_client_rejects_unverified_server(
    socket_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with control.LocalControlServer(socket_path, status_handler):
        monkeypatch.setattr(control, "_peer_uid", foreign_peer_uid)
        with pytest.raises(control.LocalControlError):
            await control.request_control(socket_path, control.StatusRequest())


async def test_incomplete_line_and_handler_have_deadline(
    socket_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(control, "CONTROL_DEADLINE_SECONDS", 0.05)
    cancelled = asyncio.Event()

    async def blocked_handler(_: control.ControlRequest) -> dict[str, JsonValue]:
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()
        return {}

    async with control.LocalControlServer(socket_path, blocked_handler):
        assert await raw_request(socket_path, b'{"command":"status"}') == b""
        assert await raw_request(socket_path, b'{"command":"status"}\n') == b""
        assert cancelled.is_set()


async def test_connection_limit_rejects_excess_without_dispatch(
    socket_path: Path,
) -> None:
    entered = 0
    full = asyncio.Event()

    async def hold_handler(_: control.ControlRequest) -> dict[str, JsonValue]:
        nonlocal entered
        entered += 1
        if entered == 8:
            full.set()
        await asyncio.Event().wait()
        return {}

    writers: list[asyncio.StreamWriter] = []
    async with control.LocalControlServer(socket_path, hold_handler):
        try:
            for _ in range(8):
                _, writer = await asyncio.open_unix_connection(str(socket_path))
                writers.append(writer)
                writer.write(b'{"command":"status"}\n')
                await writer.drain()
            await asyncio.wait_for(full.wait(), 1)
            reader, writer = await asyncio.open_unix_connection(str(socket_path))
            writers.append(writer)
            assert await asyncio.wait_for(reader.read(), 1) == b""
            assert entered == 8
        finally:
            for writer in writers:
                writer.close()
                await writer.wait_closed()


async def test_close_cancels_and_drains_handler_even_when_cancelled(
    socket_path: Path,
) -> None:
    entered = asyncio.Event()
    cleaning = asyncio.Event()
    release = asyncio.Event()
    finished = asyncio.Event()

    async def handler(_: control.ControlRequest) -> dict[str, JsonValue]:
        entered.set()
        try:
            await asyncio.Event().wait()
        finally:
            cleaning.set()
            await release.wait()
            finished.set()
        return {}

    server = control.LocalControlServer(socket_path, handler)
    await server.start()
    _, writer = await asyncio.open_unix_connection(str(socket_path))
    try:
        writer.write(b'{"command":"status"}\n')
        await writer.drain()
        await asyncio.wait_for(entered.wait(), 1)
        closing = asyncio.create_task(server.close())
        await asyncio.wait_for(cleaning.wait(), 1)
        closing.cancel()
        await asyncio.sleep(0)
        assert not closing.done()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await closing
        assert finished.is_set()
        assert not socket_path.exists()
    finally:
        release.set()
        writer.close()
        await writer.wait_closed()
        await server.close()


async def test_cleanup_preserves_replacement_inode(socket_path: Path) -> None:
    server = control.LocalControlServer(socket_path, status_handler)
    await server.start()
    socket_path.unlink()
    socket_path.write_text("unrelated replacement")
    await server.close()
    assert socket_path.read_text() == "unrelated replacement"


async def test_start_never_unlinks_existing_path(socket_path: Path) -> None:
    socket_path.write_text("preserve")
    with pytest.raises(control.LocalControlError):
        async with control.LocalControlServer(socket_path, status_handler):
            pytest.fail("Existing path was replaced")
    assert socket_path.read_text() == "preserve"


async def test_socket_parent_must_be_private(socket_path: Path) -> None:
    socket_path.parent.chmod(0o755)
    with pytest.raises(control.LocalControlError):
        async with control.LocalControlServer(socket_path, status_handler):
            pytest.fail("Public control directory was accepted")
    assert not socket_path.exists()


@pytest.mark.parametrize(
    "payload",
    [
        b'{"ok":true,"result":{},"error":null,"extra":true}\n',
        b'{"ok":true,"ok":false,"result":{},"error":null}\n',
        b'{"ok":true,"result":{"value":NaN},"error":null}\n',
        b'{"ok":true,"result":{"value":1e999},"error":null}\n',
        b'{"ok":true,"result":null,"error":null}\n',
        b'{"ok":false,"result":{},"error":"unavailable"}\n',
        b'{"ok":false,"result":null,"error":"private error contents"}\n',
        b'{"ok":"true","result":{},"error":null}\n',
        b'{"ok":true,"result":{},"error":null}',
        b'{"ok":true,"result":{"value":"' + b"a" * 16384 + b'"}}\n',
    ],
)
async def test_client_rejects_invalid_or_oversized_replies(
    socket_path: Path, payload: bytes
) -> None:
    async def malformed_reply(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            await reader.readuntil(b"\n")
            writer.write(payload)
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_unix_server(malformed_reply, path=str(socket_path))
    try:
        with pytest.raises(control.LocalControlError, match="unavailable"):
            await control.request_control(socket_path, control.StatusRequest())
    finally:
        server.close()
        await server.wait_closed()


async def test_servers_keep_profile_handlers_and_lifecycles_independent(
    socket_path: Path,
) -> None:
    async def other_handler(_: control.ControlRequest) -> dict[str, JsonValue]:
        return {"profile": "synthetic-other"}

    other_path = socket_path.with_name("other.sock")
    first = control.LocalControlServer(socket_path, status_handler)
    async with control.LocalControlServer(other_path, other_handler):
        await first.start()
        await first.close()
        reply = await control.request_control(other_path, control.StatusRequest())
        assert reply.result == {"profile": "synthetic-other"}
