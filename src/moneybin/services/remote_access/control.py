"""Bounded owner-only IPC; the injected handler fixes the profile and authority."""

from __future__ import annotations

import asyncio
import ctypes
import json
import math
import os
import re
import socket
import stat
import struct
import sys
from collections.abc import Awaitable, Callable
from pathlib import Path
from types import TracebackType
from typing import Annotated, Literal, Self, TypeGuard

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    TypeAdapter,
    ValidationError,
    model_validator,
)

from moneybin.config import MAX_REMOTE_UNLOCK_LEASE_SECONDS
from moneybin.privacy.authorization import VerifiedConnection
from moneybin.services.remote_access.models import (
    CONNECTION_PAGE_MAX_ITEMS,
    GrantApproval,
)

CONTROL_MAX_BYTES = 16 * 1024
CONTROL_DEADLINE_SECONDS = 5.0
CONTROL_MAX_CONNECTIONS = 8


class LocalControlError(RuntimeError):
    """The private local control channel is unavailable or untrusted."""


class _Request(BaseModel):
    model_config = ConfigDict(
        frozen=True, extra="forbid", strict=True, hide_input_in_errors=True
    )

    deployment_digest: str | None = Field(default=None, pattern=r"^[a-f0-9]{64}$")


class StatusRequest(_Request):
    """Read safe operational status from this server's profile."""

    command: Literal["status"] = "status"


class ConnectionsRequest(_Request):
    """Inspect only this owner's bounded, verified OAuth connection catalog."""

    command: Literal["connections"] = "connections"
    limit: int = Field(
        default=CONNECTION_PAGE_MAX_ITEMS, ge=1, le=CONNECTION_PAGE_MAX_ITEMS
    )
    after: str | None = Field(default=None, min_length=1, max_length=256)


class ClientActivityRequest(_Request):
    """Inspect a verified recipient on this worker only."""

    command: Literal["client_activity"] = "client_activity"
    connection: VerifiedConnection = Field(repr=False)
    expected_generation: str = Field(pattern=r"^[a-f0-9]{32}$")


class ClientActivity(BaseModel):
    """One nonfinancial observation with freshly read owner decisions."""

    model_config = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)

    observed_at: AwareDatetime
    approval: GrantApproval = Field(repr=False)
    standing_consent: bool = Field(strict=True)


_PAIRING_VALUE = r"^[A-Za-z0-9_-]{43}$"


def valid_pairing_value(value: object) -> TypeGuard[str]:
    """Admit only fixed-width URL-safe attempts and proofs."""
    return isinstance(value, str) and re.fullmatch(_PAIRING_VALUE, value) is not None


def valid_pairing_origin(origin: object) -> TypeGuard[str]:
    """Allow exactly one canonical IPv4 loopback HTTP origin with a high port."""
    if not isinstance(origin, str):
        return False
    match = re.fullmatch(r"http://127[.]0[.]0[.]1:([1-9][0-9]{3,4})", origin)
    return match is not None and 1024 <= int(match[1]) <= 65535


class _PairingRequest(_Request):
    attempt: str = Field(pattern=_PAIRING_VALUE, repr=False)
    expected_generation: str = Field(pattern=r"^[a-f0-9]{32}$")


class BeginPairingRequest(_PairingRequest):
    """Prepare a single browser pairing on this worker."""

    command: Literal["begin_pairing"] = "begin_pairing"
    origin: str = Field(repr=False)

    @model_validator(mode="after")
    def _origin(self) -> Self:
        if not valid_pairing_origin(self.origin):
            raise ValueError("Invalid pairing origin.")
        return self


class CancelPairingRequest(_PairingRequest):
    """Invalidate one browser pairing attempt."""

    command: Literal["cancel_pairing"] = "cancel_pairing"


class ReviewReceiptRequest(_PairingRequest):
    """Consume a single locally paired OAuth result without approving it."""

    command: Literal["review_receipt"] = "review_receipt"


class LockRequest(_Request):
    """Invalidate local unlock authority and drain admitted work."""

    command: Literal["lock"] = "lock"


class StopRequest(_Request):
    """Deny authority and request worker shutdown after publication drains."""

    command: Literal["stop"] = "stop"


class RevokeRequest(_Request):
    """Withdraw one grant, or all grants when no ID is supplied."""

    command: Literal["revoke"] = "revoke"
    grant_id: str | None = Field(default=None, min_length=1, max_length=256)


class ResumeRequest(_Request):
    """Explicitly resume for this monitored Mac session."""

    command: Literal["resume"] = "resume"
    expected_generation: str | None = Field(default=None, pattern=r"^[a-f0-9]{32}$")


class UnlockRequest(_Request):
    """Request a finite lease after the handler verifies local key access."""

    command: Literal["unlock"] = "unlock"
    expected_generation: str | None = Field(default=None, pattern=r"^[a-f0-9]{32}$")
    duration_seconds: float = Field(
        gt=0, le=MAX_REMOTE_UNLOCK_LEASE_SECONDS, allow_inf_nan=False
    )


class ApproveRequest(_Request):
    """Submit explicit disclosure terms without implicitly unlocking data."""

    command: Literal["approve"] = "approve"
    approval: GrantApproval
    expected_generation: str | None = Field(default=None, pattern=r"^[a-f0-9]{32}$")
    require_unapproved: bool = False

    @model_validator(mode="after")
    def _review_guards(self) -> Self:
        if self.require_unapproved != (self.expected_generation is not None):
            raise ValueError("Review approval requires both guards.")
        return self


ControlRequest = Annotated[
    StatusRequest
    | ConnectionsRequest
    | ClientActivityRequest
    | BeginPairingRequest
    | CancelPairingRequest
    | ReviewReceiptRequest
    | LockRequest
    | StopRequest
    | RevokeRequest
    | UnlockRequest
    | ResumeRequest
    | ApproveRequest,
    Field(discriminator="command"),
]
ControlHandler = Callable[[ControlRequest], Awaitable[dict[str, JsonValue]]]
_REQUEST_ADAPTER = TypeAdapter[ControlRequest](ControlRequest)


class ControlReply(BaseModel):
    """A bounded result or fixed error code, never an exception's contents."""

    model_config = ConfigDict(
        frozen=True, extra="forbid", strict=True, hide_input_in_errors=True
    )

    ok: bool
    result: dict[str, JsonValue] | None = Field(default=None, repr=False)
    error: Literal["invalid_request", "unavailable"] | None = None

    @model_validator(mode="after")
    def _consistent(self) -> Self:
        if self.ok:
            valid = self.result is not None and self.error is None
        else:
            valid = self.result is None and self.error is not None
        if not valid:
            raise ValueError("Invalid control reply.")
        return self


def _peer_uid(peer: socket.socket) -> int:
    """Read kernel credentials, never a client-supplied UID or loopback address."""
    if peer.family != socket.AF_UNIX or peer.type != socket.SOCK_STREAM:
        raise LocalControlError("Local control peer cannot be verified.")
    if sys.platform == "darwin":
        # Darwin getpeereid(3) reports the effective UID at connect/listen time.
        try:
            getpeereid = ctypes.CDLL(None, use_errno=True).getpeereid
        except AttributeError:
            raise LocalControlError("Local control peer cannot be verified.") from None
        getpeereid.argtypes = [
            ctypes.c_int,
            ctypes.POINTER(ctypes.c_uint),
            ctypes.POINTER(ctypes.c_uint),
        ]
        getpeereid.restype = ctypes.c_int
        uid, gid = ctypes.c_uint(), ctypes.c_uint()
        if getpeereid(peer.fileno(), ctypes.byref(uid), ctypes.byref(gid)) != 0:
            raise LocalControlError("Local control peer cannot be verified.")
        return uid.value
    if sys.platform == "linux" and hasattr(socket, "SO_PEERCRED"):
        # Linux unix(7): struct ucred is pid_t, uid_t, gid_t in native layout.
        try:
            credentials = peer.getsockopt(
                socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("3i")
            )
            _, uid, _ = struct.unpack("iII", credentials)
            return uid
        except (OSError, struct.error):
            raise LocalControlError("Local control peer cannot be verified.") from None
    raise LocalControlError("Local control peer cannot be verified.")


def require_local_peer(peer: socket.socket) -> None:
    """Require a Unix stream connected to this effective user."""
    if _peer_uid(peer) != os.geteuid():
        raise LocalControlError("Local control peer cannot be verified.")


def _verify_peer(writer: asyncio.StreamWriter) -> None:
    transport_socket = writer.get_extra_info("socket")
    if transport_socket is None:
        raise LocalControlError("Local control peer cannot be verified.")
    with socket.socket(fileno=os.dup(transport_socket.fileno())) as peer:
        require_local_peer(peer)


def _unique_object(pairs: list[tuple[str, JsonValue]]) -> dict[str, JsonValue]:
    result: dict[str, JsonValue] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate key.")
        result[key] = value
    return result


def _finite_float(value: str) -> float:
    number = float(value)
    if not math.isfinite(number):
        raise ValueError("Nonfinite number.")
    return number


def _no_constant(_: str) -> JsonValue:
    raise ValueError("Nonfinite number.")


def _validate_json(data: bytes) -> None:
    if not data.endswith(b"\n") or len(data) > CONTROL_MAX_BYTES:
        raise ValueError("Invalid control message.")
    json.loads(
        data.decode("utf-8"),
        object_pairs_hook=_unique_object,
        parse_float=_finite_float,
        parse_constant=_no_constant,
    )


def _encode(value: BaseModel) -> bytes:
    chunks: list[bytes] = []
    size = 1
    encoder = json.JSONEncoder(allow_nan=False, separators=(",", ":"))
    for chunk in encoder.iterencode(value.model_dump(mode="json")):
        encoded = chunk.encode("utf-8")
        size += len(encoded)
        if size > CONTROL_MAX_BYTES:
            raise ValueError("Control message exceeds its bound.")
        chunks.append(encoded)
    return b"".join(chunks) + b"\n"


async def _close_writer(writer: asyncio.StreamWriter) -> None:
    writer.close()
    try:
        async with asyncio.timeout(CONTROL_DEADLINE_SECONDS):
            await writer.wait_closed()
    except (OSError, TimeoutError):
        writer.transport.abort()


async def _finish(task: asyncio.Task[None]) -> None:
    """Finish socket/handler cleanup before propagating caller cancellation."""
    cancelled = False
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            cancelled = True
    task.result()
    if cancelled:
        raise asyncio.CancelledError


class LocalControlServer:
    """Own one private socket; handlers cannot select a profile from input."""

    def __init__(self, path: Path, handler: ControlHandler) -> None:
        """Keep authority injection separate from socket/protocol ownership."""
        self._path = path
        self._handler = handler
        self._server: asyncio.Server | None = None
        self._directory_fd: int | None = None
        self._identity: tuple[int, int] | None = None
        self._tasks: set[asyncio.Task[None]] = set()
        self._closing: asyncio.Task[None] | None = None
        self._started = False

    async def start(self) -> None:
        """Bind once without deleting existing files or changing process cwd."""
        if self._started or self._closing is not None:
            raise LocalControlError("Local control cannot be started.")
        self._started = True
        endpoint: socket.socket | None = None
        try:
            self._directory_fd = os.open(
                self._path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
            )
            parent = os.fstat(self._directory_fd)
            if parent.st_uid != os.geteuid() or stat.S_IMODE(parent.st_mode) != 0o700:
                raise LocalControlError("Local control directory is not private.")
            endpoint = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            endpoint.setblocking(False)
            endpoint.bind(str(self._path))
            info = os.stat(
                self._path.name, dir_fd=self._directory_fd, follow_symlinks=False
            )
            self._identity = info.st_dev, info.st_ino
            os.chmod(self._path.name, 0o600, dir_fd=self._directory_fd)
            endpoint.listen(CONTROL_MAX_CONNECTIONS)
            self._server = await asyncio.start_unix_server(
                self._accept, sock=endpoint, limit=CONTROL_MAX_BYTES
            )
        except BaseException as error:
            if endpoint is not None:
                endpoint.close()
            self._unlink_owned()
            if isinstance(error, asyncio.CancelledError):
                raise
            raise LocalControlError("Local control is unavailable.") from None

    def _accept(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        if self._closing is not None or len(self._tasks) >= CONTROL_MAX_CONNECTIONS:
            writer.transport.abort()
            return
        task = asyncio.create_task(self._serve(reader, writer))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _serve(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            async with asyncio.timeout(CONTROL_DEADLINE_SECONDS):
                _verify_peer(writer)
                try:
                    data = await reader.readuntil(b"\n")
                    _validate_json(data)
                    request = _REQUEST_ADAPTER.validate_json(data, strict=True)
                except (
                    ValueError,
                    RecursionError,
                    asyncio.LimitOverrunError,
                    asyncio.IncompleteReadError,
                ):
                    reply = ControlReply(ok=False, error="invalid_request")
                else:
                    try:
                        result = await self._handler(request)
                        reply = ControlReply(ok=True, result=result)
                        _encode(reply)
                    except Exception:  # injected errors must not cross the wire
                        reply = ControlReply(ok=False, error="unavailable")
                writer.write(_encode(reply))
                await writer.drain()
        except (OSError, LocalControlError, TimeoutError):
            pass
        finally:
            await _close_writer(writer)

    def _unlink_owned(self) -> None:
        if self._directory_fd is None:
            return
        try:
            if self._identity is not None:
                try:
                    current = os.stat(
                        self._path.name,
                        dir_fd=self._directory_fd,
                        follow_symlinks=False,
                    )
                    if (current.st_dev, current.st_ino) == self._identity:
                        os.unlink(self._path.name, dir_fd=self._directory_fd)
                except FileNotFoundError:
                    pass
        finally:
            os.close(self._directory_fd)
            self._directory_fd = None

    async def _shutdown(self) -> None:
        try:
            if self._server is not None:
                self._server.close()
            tasks = tuple(self._tasks)
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            if self._server is not None:
                await self._server.wait_closed()
        finally:
            self._unlink_owned()

    async def close(self) -> None:
        """Stop admission, cancel and drain every handler, then unlink our inode."""
        if self._closing is None:
            self._closing = asyncio.create_task(self._shutdown())
        await _finish(self._closing)

    async def __aenter__(self) -> Self:
        """Start this fixed-profile server for the owning lifecycle."""
        await self.start()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Drain control work on normal exit and cancellation alike."""
        await self.close()


async def request_control(path: Path, request: ControlRequest) -> ControlReply:
    """Exchange one bounded typed message with a kernel-verified owner peer."""
    writer: asyncio.StreamWriter | None = None
    try:
        async with asyncio.timeout(CONTROL_DEADLINE_SECONDS):
            payload = _encode(request)
            _validate_json(payload)
            _REQUEST_ADAPTER.validate_json(payload, strict=True)
            reader, writer = await asyncio.open_unix_connection(
                str(path), limit=CONTROL_MAX_BYTES
            )
            _verify_peer(writer)
            writer.write(payload)
            await writer.drain()
            data = await reader.readuntil(b"\n")
            _validate_json(data)
            return ControlReply.model_validate_json(data, strict=True)
    except (
        OSError,
        ValueError,
        RecursionError,
        ValidationError,
        TimeoutError,
        asyncio.LimitOverrunError,
        asyncio.IncompleteReadError,
    ):
        raise LocalControlError("Local control is unavailable.") from None
    finally:
        if writer is not None:
            await _finish(asyncio.create_task(_close_writer(writer)))
