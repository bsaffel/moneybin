"""Read the profile's Tailscale node and saved routes under the guardian deadline."""

import asyncio
import io
import json
import os
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any, cast

from moneybin.mcp.remote.ingress import TailscaleIngress
from moneybin.services.remote_access.control import (
    _finite_float,  # pyright: ignore[reportPrivateUsage]  # same strict local JSON rules
    _no_constant,  # pyright: ignore[reportPrivateUsage]  # same strict local JSON rules
    _unique_object,  # pyright: ignore[reportPrivateUsage]  # same strict local JSON rules
)
from moneybin.services.remote_access.control_client import (
    _finish,  # pyright: ignore[reportPrivateUsage]  # shield local helper cleanup
    _reap,  # pyright: ignore[reportPrivateUsage]  # close the independent pipe before waiting
)

_MAX_BYTES = 1024 * 1024


class IngressStatusError(RuntimeError):
    """The configured ingress could not be verified without repair."""


async def run_profile_cli[T](
    argv: tuple[str, ...],
    cwd: Path,
    consume: Callable[[asyncio.StreamReader], Awaitable[T]],
) -> T:
    """Run one profile command under the caller's deadline and reap it on every exit."""
    # A separate pipe keeps process.wait() independent of backpressure or an
    # inherited writer. SessionGuardian bounds both probes with one deadline.
    reader, writer = os.pipe()
    with io.FileIO(reader, "rb") as source, io.FileIO(writer, "wb") as sink:
        stream = asyncio.StreamReader(limit=_MAX_BYTES)
        transport, _ = await asyncio.get_running_loop().connect_read_pipe(
            lambda: asyncio.StreamReaderProtocol(stream), source
        )
        try:
            process = await asyncio.create_subprocess_exec(
                *argv,
                cwd=cwd,
                env={},
                stdin=asyncio.subprocess.DEVNULL,
                stdout=sink,
                stderr=asyncio.subprocess.DEVNULL,
                close_fds=True,
            )
            sink.close()
            try:
                result = await consume(stream)
                if await process.wait() != 0:
                    raise ValueError
                return result
            finally:
                await _finish(asyncio.create_task(_reap(process, transport)))
        finally:
            transport.close()


async def _bounded_output(stream: asyncio.StreamReader) -> bytes:
    try:
        await stream.readexactly(_MAX_BYTES + 1)
    except asyncio.IncompleteReadError as eof:
        return eof.partial
    raise ValueError


async def _read(argv: tuple[str, ...], cwd: Path) -> dict[str, Any]:
    raw = await run_profile_cli(argv, cwd, _bounded_output)
    value = json.loads(
        raw.decode("utf-8"),
        object_pairs_hook=_unique_object,
        parse_float=_finite_float,
        parse_constant=_no_constant,
    )
    if not isinstance(value, dict):
        raise ValueError
    return cast(dict[str, Any], value)


async def verify_ingress_status(
    ingress: TailscaleIngress, *, expected_node_id: str
) -> None:
    """Verify an already running node, never enroll it or change its routes."""
    try:
        ingress.validate_status(
            await _read(ingress.status_argv, ingress.cwd),
            expected_node_id=expected_node_id,
        )
        ingress.validate_serve_config(
            await _read(ingress.serve_status_argv, ingress.cwd)
        )
    except (OSError, ValueError, RecursionError):
        raise IngressStatusError("Remote ingress verification failed.") from None
