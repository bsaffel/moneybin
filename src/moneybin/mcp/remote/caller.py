"""Launch one nonpersistent guardian for a foreground or stdio caller."""

import asyncio
import hashlib
import logging
import os
import signal
import socket
import stat
import tempfile
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager, suppress
from pathlib import Path

from moneybin.mcp.remote.guardian_job import HandoffError, ready_session, rendezvous
from moneybin.mcp.remote.native_session import STARTUP_TIMEOUT_SECONDS, native_request

logger = logging.getLogger(__name__)


# Set by the trusted Mac release build. Source checkouts have no native payload.
GUARDIAN_SHA256: str | None = None


def guardian_executable() -> Path:
    """Accept only the release-local executable matching the embedded digest."""
    directory = Path(__file__).resolve().parent / "native"
    binary = directory / "moneybin-guardian"
    try:
        if not GUARDIAN_SHA256 or not stat.S_ISDIR(directory.lstat().st_mode):
            raise ValueError
        with os.fdopen(
            os.open(binary, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb"
        ) as stream:
            info = os.fstat(stream.fileno())
            if (
                not stat.S_ISREG(info.st_mode)
                or info.st_mode & (stat.S_ISUID | stat.S_ISGID | 0o022)
                or not os.access(binary, os.X_OK)
                or hashlib.file_digest(stream, "sha256").hexdigest() != GUARDIAN_SHA256
                or not os.path.samestat(info, binary.lstat())
            ):
                raise ValueError
    except (ValueError, OSError):
        raise HandoffError("Verified MoneyBin guardian is unavailable.") from None
    return binary


async def launchctl(*arguments: str) -> None:
    """Run only the system job manager with no inherited application streams."""
    process = await asyncio.create_subprocess_exec(
        "/bin/launchctl",
        *arguments,
        env={},
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.DEVNULL,
    )
    try:
        async with asyncio.timeout(3):
            if await process.wait():
                raise HandoffError("Session job manager refused the request.")
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()


async def _accept_peer(accept: Callable[[], socket.socket]) -> socket.socket:
    # Cancelling a thread await cannot cancel the bounded kernel accept.
    pending = asyncio.create_task(asyncio.to_thread(accept))
    try:
        return await asyncio.shield(pending)
    except asyncio.CancelledError:
        with suppress(OSError):
            (await pending).close()
        raise


@asynccontextmanager
async def active_session(profile: str) -> AsyncGenerator[tuple[str, asyncio.Event]]:
    """Hold the one-shot job and pipe until the exact caller leaves."""
    request = native_request(profile)
    executable = await asyncio.to_thread(guardian_executable)
    domain = f"gui/{os.geteuid()}"
    label = f"org.moneybin.guardian.{request.session}"
    with (
        tempfile.TemporaryDirectory(prefix="mbjob-") as directory,
        rendezvous() as (endpoint, accept),
    ):
        path = Path(directory) / (label + ".plist")
        path.write_bytes(request.plist(executable, endpoint))
        try:
            await launchctl("bootstrap", domain, str(path))
            with await _accept_peer(accept) as peer:
                async with ready_session(
                    peer, request, startup_timeout=STARTUP_TIMEOUT_SECONDS
                ) as (
                    _,
                    lost,
                ):
                    yield request.spec.deployment.resource_url, lost
        finally:
            await launchctl("bootout", f"{domain}/{label}")


async def foreground(profile: str, report: Callable[[str], None]) -> None:
    """Report locked readiness once. An unexpected guardian exit is a failure."""
    loop = asyncio.get_running_loop()
    previous = signal.getsignal(signal.SIGTERM)
    task = asyncio.current_task()
    if task is None:
        raise HandoffError("Foreground session requires an owning task.")
    terminated = False

    def terminate() -> None:
        nonlocal terminated
        if not terminated:
            terminated = True
            task.cancel()

    loop.add_signal_handler(signal.SIGTERM, terminate)
    try:
        async with active_session(profile) as (url, lost):
            report(url)
            await lost.wait()
            raise HandoffError("Remote session ended.")
    except asyncio.CancelledError:
        if not terminated:
            raise
    finally:
        loop.remove_signal_handler(signal.SIGTERM)
        signal.signal(signal.SIGTERM, previous)


async def run_with_stdio(profile: str, local: Callable[[], Awaitable[None]]) -> None:
    """Keep the local protocol independent of remote startup or guardian loss."""

    async def remote() -> None:
        try:
            async with active_session(profile) as (_, lost):
                await lost.wait()
        except (OSError, RuntimeError, ValueError):
            pass
        logger.warning("Remote MCP unavailable. Local stdio remains available.")

    task = asyncio.create_task(remote())
    try:
        await local()
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
