"""One-shot macOS guardian job description and private heartbeat transfer."""

from __future__ import annotations

import asyncio
import fcntl
import hashlib
import math
import os
import plistlib
import re
import secrets
import socket
import stat
import sys
import tempfile
import time
from collections.abc import AsyncGenerator, Callable, Generator
from contextlib import ExitStack, asynccontextmanager, contextmanager
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field

from moneybin.config import get_base_dir
from moneybin.mcp.remote.owner_liveness import (
    HEARTBEAT_INTERVAL_SECONDS,
    MAX_OWNER_AGE_SECONDS,
    OwnerHeartbeatWriter,
    OwnerLivenessError,
)
from moneybin.mcp.remote.session import SessionGuardian, profile_session
from moneybin.mcp.remote.worker import WORKER_SPEC_MAX_BYTES, WorkerSpec
from moneybin.services.remote_access.control import (
    LocalControlError,
    require_local_peer,
)
from moneybin.services.remote_access.launch_gate import ProfileLaunch


class HandoffError(RuntimeError):
    """A private session could not be bound to its originating owner."""


class GuardianRequest(BaseModel):
    """Bind a unique job to the exact private request before acquiring ownership."""

    model_config = ConfigDict(
        frozen=True, strict=True, extra="forbid", hide_input_in_errors=True
    )
    session: str = Field(
        default_factory=lambda: secrets.token_hex(16), pattern="^[a-f0-9]{32}$"
    )
    home: Path
    spec: WorkerSpec

    def binding(self) -> str:
        """Public consistency check only. The kernel authenticates the peer."""
        return hashlib.sha256(
            self.model_dump_json(warnings="error").encode()
        ).hexdigest()

    def plist(self, executable: Path, endpoint: Path) -> bytes:
        """Describe a single session without registering or activating a job."""
        for path in (executable, endpoint):
            if not path.is_absolute() or ".." in path.parts:
                raise ValueError("Absolute guardian paths required.")
        return plistlib.dumps({
            "Label": f"org.moneybin.guardian.{self.session}",
            "ProgramArguments": [str(executable), str(endpoint), self.binding()],
            "EnvironmentVariables": {"MONEYBIN_HOME": str(self.home)},
            "RunAtLoad": True,
            "KeepAlive": False,
            "AbandonProcessGroup": False,
            "Umask": 0o077,
        })


def _reader(fd: int) -> None:
    if (
        fd < 3
        or not stat.S_ISFIFO(os.fstat(fd).st_mode)
        or fcntl.fcntl(fd, fcntl.F_GETFL) & os.O_ACCMODE != os.O_RDONLY
    ):
        raise ValueError


def send_request(peer: socket.socket, request: GuardianRequest, reader: int) -> None:
    """Consume one connected socket, retaining the caller's original descriptor."""
    with peer:
        try:
            require_local_peer(peer)
            _reader(reader)
            payload = request.model_dump_json(warnings="error").encode()
            if len(payload) > WORKER_SPEC_MAX_BYTES:
                raise ValueError
            deadline = time.monotonic() + MAX_OWNER_AGE_SECONDS
            peer.settimeout(MAX_OWNER_AGE_SECONDS)
            if socket.send_fds(peer, [payload[:1]], [reader]) != 1:
                raise ValueError
            peer.settimeout(deadline - time.monotonic())
            peer.sendall(payload[1:])
        except (OSError, ValueError, LocalControlError):
            raise HandoffError("Guardian transfer failed.") from None


@asynccontextmanager
async def caller_session(
    peer: socket.socket, request: GuardianRequest
) -> AsyncGenerator[asyncio.Event]:
    """Transfer the reader and tie liveness to the calling event loop.

    The yielded event signals guardian loss, never readiness. Losing the
    guardian must not cancel an otherwise healthy local stdio session.
    """
    async with _heartbeat_session(peer, request) as (lost, _):
        yield lost


@asynccontextmanager
async def _heartbeat_session(
    peer: socket.socket, request: GuardianRequest
) -> AsyncGenerator[tuple[asyncio.Event, OwnerHeartbeatWriter]]:
    loop = asyncio.get_running_loop()
    lost = asyncio.Event()
    timer: asyncio.TimerHandle | None = None
    with ExitStack() as resources:
        with peer:
            reader, writer = os.pipe()
            try:
                try:
                    heartbeat = OwnerHeartbeatWriter(writer)
                except BaseException:
                    os.close(writer)
                    raise
                resources.callback(heartbeat.close)
                send_request(peer, request, reader)
            finally:
                os.close(reader)

        def tick() -> None:
            nonlocal timer
            try:
                heartbeat.write()
            except OwnerLivenessError:
                heartbeat.close()
                lost.set()
                return
            timer = loop.call_later(HEARTBEAT_INTERVAL_SECONDS / 2, tick)

        heartbeat.write()
        timer = loop.call_later(HEARTBEAT_INTERVAL_SECONDS / 2, tick)
        try:
            yield lost, heartbeat
        finally:
            timer.cancel()


def readiness_record(binding: str, generation: str) -> bytes:
    """Encode the request digest and admitted profile generation only."""
    if not re.fullmatch("[a-f0-9]{64}", binding) or not re.fullmatch(
        "[a-f0-9]{32}", generation
    ):
        raise HandoffError("Invalid guardian readiness.")
    return f"{binding} {generation}\n".encode("ascii")


@asynccontextmanager
async def ready_session(
    peer: socket.socket, request: GuardianRequest, *, startup_timeout: float
) -> AsyncGenerator[tuple[str, asyncio.Event]]:
    """Maintain heartbeats while awaiting the guardian's final ingress check."""
    with peer:
        if not math.isfinite(startup_timeout) or startup_timeout <= 0:
            raise ValueError("Finite positive startup bound required.")
        async with _heartbeat_session(peer.dup(), request) as (lost, heartbeat):
            # The guardian reads the request through EOF. Retain the reverse
            # direction only until the single bounded acknowledgement arrives.
            try:
                peer.shutdown(socket.SHUT_WR)
                peer.setblocking(False)
                binding = request.binding()
                limit = len(readiness_record(binding, "0" * 32))
                reply = bytearray()
                loop = asyncio.get_running_loop()
                async with asyncio.timeout(startup_timeout):
                    while chunk := await loop.sock_recv(peer, limit + 1 - len(reply)):
                        reply.extend(chunk)
                        if len(reply) > limit:
                            raise ValueError
                generation = (
                    reply.partition(b" ")[2].removesuffix(b"\n").decode("ascii")
                )
                if lost.is_set() or bytes(reply) != readiness_record(
                    binding, generation
                ):
                    raise ValueError
                # A queued acknowledgement can outlive the guardian before the
                # next periodic heartbeat has noticed its closed reader.
                heartbeat.write()
            except (OSError, ValueError, HandoffError, OwnerLivenessError):
                raise HandoffError("Guardian readiness was not confirmed.") from None
            peer.close()
            yield generation, lost


@contextmanager
def receive_request(
    peer: socket.socket, binding: str, *, timeout: float = MAX_OWNER_AGE_SECONDS
) -> Generator[tuple[GuardianRequest, int]]:
    """Consume a single stream through EOF. Lend the pipe only within this scope."""
    rights: list[int] = []
    try:
        with peer:
            try:
                require_local_peer(peer)
                if (
                    not math.isfinite(timeout)
                    or not 0 < timeout <= MAX_OWNER_AGE_SECONDS
                ):
                    raise ValueError
                deadline = time.monotonic() + timeout
                data = bytearray()
                while True:
                    peer.settimeout(deadline - time.monotonic())
                    chunk, received, flags, _ = socket.recv_fds(
                        peer, WORKER_SPEC_MAX_BYTES + 1 - len(data), 256
                    )
                    rights.extend(received)
                    for fd in received:
                        os.set_inheritable(fd, False)
                    if (
                        flags & (socket.MSG_CTRUNC | socket.MSG_TRUNC)
                        or len(rights) != 1
                    ):
                        raise ValueError
                    if not chunk:
                        break
                    data.extend(chunk)
                    if len(data) > WORKER_SPEC_MAX_BYTES:
                        raise ValueError
                _reader(rights[0])
                request = GuardianRequest.model_validate_json(bytes(data), strict=True)
                if (
                    request.binding() != binding
                    or request.home.resolve() != request.home
                    or request.model_dump_json().encode() != bytes(data)
                ):
                    raise ValueError
            except (OSError, ValueError, LocalControlError):
                raise HandoffError("Guardian transfer refused.") from None
        yield request, rights[0]
    finally:
        for fd in rights:
            os.close(fd)


@asynccontextmanager
async def guardian_session(
    peer: socket.socket,
    binding: str,
    build: Callable[[ProfileLaunch, WorkerSpec, int], SessionGuardian],
    *,
    startup_timeout: float,
) -> AsyncGenerator[SessionGuardian]:
    """Receive before starting the private job loop. Build takes the pipe on success."""
    with receive_request(peer, binding) as (request, reader):
        if request.home != get_base_dir():
            raise HandoffError("Guardian home mismatch.")

        def prepare(launch: ProfileLaunch) -> SessionGuardian:
            owned = os.dup(reader)
            try:
                return build(launch, request.spec, owned)
            except BaseException:
                os.close(owned)
                raise

        spec = request.spec
        async with profile_session(
            spec.deployment.profile_id, spec, prepare, startup_timeout=startup_timeout
        ) as guardian:
            yield guardian


@contextmanager
def rendezvous(
    *, timeout: float = MAX_OWNER_AGE_SECONDS
) -> Generator[tuple[Path, Callable[[], socket.socket]]]:
    """Caller owns a short, private path. Close the listener on the first attempt."""
    if not math.isfinite(timeout) or not 0 < timeout <= MAX_OWNER_AGE_SECONDS:
        raise ValueError("Invalid guardian deadline.")
    # The Mac guardian accepts only the canonical, short /private/tmp path.
    root = "/private/tmp" if sys.platform == "darwin" else "/tmp"  # noqa: S108  # mkdtemp creates a private directory
    directory = Path(tempfile.mkdtemp(prefix="mbjob-", dir=root))
    endpoint = directory / "session.sock"
    identity = None
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener:
            listener.bind(str(endpoint))
            identity = endpoint.lstat()
            listener.listen(1)
            deadline = time.monotonic() + timeout

            def accept() -> socket.socket:
                try:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise TimeoutError("Guardian connection expired.")
                    listener.settimeout(remaining)
                    return listener.accept()[0]
                finally:
                    listener.close()

            yield endpoint, accept
    finally:
        try:
            if identity is not None:
                if not os.path.samestat(identity, endpoint.lstat()):
                    raise HandoffError("Guardian endpoint changed.")
                endpoint.unlink()
            directory.rmdir()
        except OSError:
            raise HandoffError("Guardian cleanup requires local recovery.") from None
