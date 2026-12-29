"""Own a single prebound IPv4 listener until local setup ends."""

import asyncio
import socket
import threading
import time
from collections.abc import Callable, Generator, Sequence
from contextlib import contextmanager

import uvicorn
from starlette.routing import BaseRoute
from uvicorn.protocols.http.h11_impl import H11Protocol

from moneybin.setup_http.security import LaunchOutcome, SetupLaunch


class _SetupHTTP(H11Protocol):
    def connection_made(self, transport: asyncio.Transport) -> None:
        # Uvicorn's access_log=False clears process-wide handlers. Disable only
        # this connection, including the optional ASGI trace of raw URLs.
        self.access_log = False
        self.app = self.config.app
        super().connection_made(transport)


class _SetupServer(uvicorn.Server):
    @contextmanager
    def capture_signals(self) -> Generator[None, None, None]:
        # The CLI owns signals. Its task cancellation drives our shutdown.
        yield


async def launch_setup(
    routes: Sequence[BaseRoute] = (),
    *,
    open_browser: Callable[[str], bool],
    clock: Callable[[], float] = time.monotonic,
) -> LaunchOutcome:
    """Ask the trusted opener once. Return only a bounded terminal result."""
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.bind(("127.0.0.1", 0))
            launch = SetupLaunch(listener.getsockname()[1], clock=clock)
            config = uvicorn.Config(
                launch.app(routes),
                http=_SetupHTTP,
                ws="none",
                proxy_headers=False,
                log_config=None,
                server_header=False,
                lifespan="off",
                timeout_graceful_shutdown=1,
            )
            server = _SetupServer(config)
            serving = asyncio.create_task(server.serve(sockets=[listener]))
            failed = threading.Event()

            def open_once() -> None:
                try:
                    if not open_browser(launch.url):
                        failed.set()
                except Exception:
                    # Browser errors may contain the entire capability URL.
                    failed.set()

            result: LaunchOutcome = "blocked"
            try:
                while not server.started and not serving.done():
                    await asyncio.sleep(0.01)
                if server.started and launch.outcome is None:
                    # A blocking platform opener must not keep the owner alive.
                    threading.Thread(target=open_once, daemon=True).start()
                while not serving.done() and not failed.is_set():
                    if outcome := launch.outcome:
                        result = outcome
                        break
                    await asyncio.sleep(0.1)
            finally:
                launch.close("cancelled")
                server.should_exit = True
                try:
                    await serving
                except Exception:
                    # Keep server details private and let owner cancellation propagate.
                    result = "blocked"
                if launch.cleanup is not None:
                    await launch.cleanup
            return result
    except OSError:
        return "blocked"
