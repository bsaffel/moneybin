"""Explicit setup only. Native authority stays with the trusted local launcher."""

from __future__ import annotations

import asyncio
import importlib
import json
import re
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol, cast

from pydantic import SecretStr

from moneybin.mcp.remote.ingress import TailscaleIngress
from moneybin.mcp.remote.ingress_status import (
    _read,  # pyright: ignore[reportPrivateUsage]  # same bounded CLI status reader
    run_profile_cli,
)
from moneybin.mcp.remote.node_state import verify_saved_node_state
from moneybin.mcp.remote.processes import OwnedProcess
from moneybin.services.remote_access.control import _unique_object  # pyright: ignore[reportPrivateUsage]  # reject ambiguous login destinations
from moneybin.services.remote_access.control_client import _finish  # pyright: ignore[reportPrivateUsage]  # wait for cleanup through cancellation
from moneybin.services.remote_access.models import ProfileDeployment
from moneybin.services.remote_access.supervisor import ProfileOwnership


class SetupNode(Protocol):
    """One owned daemon. Its session must stop and reap it on every exit."""

    async def run(self, argv: tuple[str, ...], *, administrator: bool) -> None:
        """Run one fixed command in the profile directory, requiring successful exit."""
        ...

    async def status(self) -> dict[str, Any]:
        """Read this daemon's current node identity."""
        ...

    async def config(self) -> dict[str, Any]:
        """Read all routes and permissions from this daemon."""
        ...


type NodeSession = Callable[
    [ProfileOwnership, TailscaleIngress], AbstractAsyncContextManager[SetupNode]
]
type Browser = Callable[[SecretStr], bool]


class SetupCommand(Protocol):
    """Trusted host mediation for interactive enrollment and one-time administrator actions."""

    async def __call__(
        self, argv: tuple[str, ...], cwd: Path, *, administrator: bool
    ) -> None:
        """Wait for command completion, including cleanup on cancellation."""
        ...


@dataclass(frozen=True)
class _NativeNode:
    owner: ProfileOwnership
    ingress: TailscaleIngress
    child: OwnedProcess
    execute: SetupCommand

    def _check(self) -> None:
        self.child.check_running()
        self.owner.record_socket(self.ingress.local_api_socket)

    async def run(self, argv: tuple[str, ...], *, administrator: bool) -> None:
        """Only fixed forwarding commands may cross the privileged boundary."""
        reset, private = self.ingress.private_bootstrap_argvs
        allowed = {private: True, reset: False}
        if isinstance(self.ingress.deployment, ProfileDeployment):
            allowed.update(dict.fromkeys(self.ingress.privileged_setup_argvs, True))
        else:
            allowed[
                self.ingress.node.enrollment_argv(self.ingress.hostname.split(".")[0])
            ] = False
        if argv not in allowed or allowed[argv] is not administrator:
            raise ValueError
        self._check()
        await self.execute(argv, self.ingress.cwd, administrator=administrator)
        self._check()

    async def status(self) -> dict[str, Any]:
        """Inspect the generation-scoped node."""
        self._check()
        return await _read(self.ingress.status_argv, self.ingress.cwd)

    async def config(self) -> dict[str, Any]:
        """Inspect its complete routing table."""
        self._check()
        return await _read(self.ingress.serve_status_argv, self.ingress.cwd)


def native_node_session(execute: SetupCommand) -> NodeSession:
    """Supervise the verified profile daemon while the host mediates commands."""

    @asynccontextmanager
    async def session(
        owner: ProfileOwnership, ingress: TailscaleIngress
    ) -> AsyncGenerator[SetupNode]:
        owner.require_cleanup_ownership()
        if (
            owner.state_dir != ingress.cwd
            or owner.endpoint_path("tailscale.sock") != ingress.local_api_socket
        ):
            raise ValueError
        child = OwnedProcess.launch(
            owner, ingress.daemon_path, ingress.daemon_argv[1:], cwd=owner.state_dir
        )
        recorded = False
        try:
            async with asyncio.timeout(30):
                while True:
                    child.check_running()
                    try:
                        owner.record_socket(ingress.local_api_socket)
                        recorded = True
                        break
                    except FileNotFoundError:
                        await asyncio.sleep(0.05)
            yield _NativeNode(owner, ingress, child, execute)
            child.check_running()
        finally:
            stopping = asyncio.create_task(asyncio.to_thread(child.stop))
            try:
                await _finish(stopping)
            finally:
                if (
                    recorded
                    and isinstance(ingress.deployment, ProfileDeployment)
                    and stopping.exception() is None
                ):
                    # Publication may reopen this endpoint for recovery, even
                    # when cancellation arrived during the shielded stop.
                    owner.retire_setup_node_socket()

    return session


def open_passkey(link: SecretStr) -> bool:
    """Use Launch Services directly so a one-use credential never appears in argv."""
    workspace = importlib.import_module("AppKit").NSWorkspace.sharedWorkspace()
    url = importlib.import_module("Foundation").NSURL.URLWithString_(
        link.get_secret_value()
    )
    return bool(url and workspace.openURL_(url))


async def _enroll_output(stream: asyncio.StreamReader, browser: Browser) -> None:
    # The pinned CLI writes successive indented JSON objects while waiting for
    # browser sign-in. Never wait for process exit before opening the login.
    pending = bytearray()
    remaining = 65536
    opened = False
    running = False
    while line := await stream.readline():
        remaining -= len(line)
        if remaining < 0:
            raise ValueError
        pending.extend(line)
        if not line.rstrip().endswith(b"}"):
            continue
        value: object = json.loads(pending, object_pairs_hook=_unique_object)
        pending.clear()
        if not isinstance(value, dict) or running:
            raise ValueError
        event = cast(dict[str, object], value)
        if event.get("Error"):
            raise ValueError
        running = event.get("BackendState") == "Running"
        destination = event.get("AuthURL")
        if destination:
            if (
                opened
                or running
                or not isinstance(destination, str)
                or not re.fullmatch(
                    r"https://login\.tailscale\.com/a/[a-zA-Z0-9_-]+", destination
                )
                or not browser(SecretStr(destination))
            ):
                raise ValueError
            opened = True
    if pending.strip() or not running:
        raise ValueError


async def _ordinary_command(argv: tuple[str, ...], cwd: Path, browser: Browser) -> None:
    enroll = argv[2] == "up"
    command = (*argv, "--json") if enroll else argv

    async def consume(stream: asyncio.StreamReader) -> None:
        if enroll:
            await _enroll_output(stream, browser)
        elif await stream.read(1):
            raise ValueError

    await run_profile_cli(command, cwd, consume)


def trusted_setup_session(
    administer: Callable[[tuple[str, ...], Path], Awaitable[bool]],
    browser: Browser = open_passkey,
) -> NodeSession:
    """Run pinned ordinary commands and require host execution for forwarding.

    The trusted host must execute the exact argv in cwd after owner authorization,
    reap it even on cancellation, and return True only for a successful exit.
    No browser-supplied command, shell string or reusable privilege is accepted.
    """
    from moneybin.mcp.remote import native_session

    async def execute(argv: tuple[str, ...], cwd: Path, *, administrator: bool) -> None:
        try:
            if Path(argv[0]) != native_session.verified_companion("tailscale"):
                raise ValueError
            if administrator:
                if await administer(argv, cwd) is not True:
                    raise ValueError
            else:
                await _ordinary_command(argv, cwd, browser)
        except Exception:
            raise RuntimeError("Profile network setup did not complete.") from None

    @asynccontextmanager
    async def session(
        owner: ProfileOwnership, ingress: TailscaleIngress
    ) -> AsyncGenerator[SetupNode]:
        if ingress.cli_path != native_session.verified_companion(
            "tailscale"
        ) or ingress.daemon_path != native_session.verified_companion("tailscaled"):
            raise ValueError
        async with native_node_session(execute)(owner, ingress) as node:
            yield node

    return session


async def check_node(
    node: SetupNode, ingress: TailscaleIngress, node_id: str, *, public: bool = False
) -> None:
    """Require the running profile's identity and exact forwarding map together."""
    ingress.validate_status(await node.status(), expected_node_id=node_id)
    routes = await node.config()
    if public:
        ingress.validate_serve_config(routes)
    else:
        ingress.validate_private_bootstrap_config(routes)


async def install_private(
    owner: ProfileOwnership, ingress: TailscaleIngress, session: NodeSession
) -> str:
    """Only a fresh state directory can request a new node."""
    owner.assert_bootstrap_empty()
    async with asyncio.timeout(300), session(owner, ingress) as node:
        await node.run(
            ingress.node.enrollment_argv(ingress.hostname.split(".")[0]),
            administrator=False,
        )
        status = await node.status()
        own = status.get("Self")
        node_id = (
            cast(dict[str, object], own).get("ID") if isinstance(own, dict) else None
        )
        if not isinstance(node_id, str):
            raise ValueError
        ingress.validate_status(status, expected_node_id=node_id)
        if await node.config() != {}:
            raise ValueError
        reset, install = ingress.private_bootstrap_argvs
        await node.run(reset, administrator=False)
        await node.run(install, administrator=True)
        await check_node(node, ingress, node_id)
    verify_saved_node_state(
        ingress.node,
        owner,
        expected_node_id=node_id,
        expected_config=ingress.expected_private_bootstrap_config(),
    )
    return node_id


async def _restore_private(
    owner: ProfileOwnership, ingress: TailscaleIngress, node: SetupNode, node_id: str
) -> None:
    reset, restore = ingress.private_bootstrap_argvs
    owner.require_cleanup_ownership()
    ingress.validate_status(await node.status(), expected_node_id=node_id)
    await node.run(reset, administrator=False)
    if await node.config() != {}:
        raise ValueError
    await node.run(restore, administrator=True)
    await check_node(node, ingress, node_id)


@asynccontextmanager
async def install_public(
    owner: ProfileOwnership,
    ingress: TailscaleIngress,
    session: NodeSession,
    node_id: str,
) -> AsyncGenerator[None]:
    """No provider, worker or proxy may be listening during route replacement."""
    for name in ("pocket.sock", "identity.sock", "mcp.sock"):
        owner.backend_path(name)
    verify_saved_node_state(
        ingress.node,
        owner,
        expected_node_id=node_id,
        expected_config=ingress.expected_private_bootstrap_config(),
    )
    installed = False
    try:
        async with asyncio.timeout(300), session(owner, ingress) as node:
            await check_node(node, ingress, node_id)
            reset, _ = ingress.private_bootstrap_argvs
            try:
                await node.run(reset, administrator=False)
                if await node.config() != {}:
                    raise ValueError
                for command in ingress.privileged_setup_argvs:
                    owner.require_cleanup_ownership()
                    ingress.validate_status(
                        await node.status(), expected_node_id=node_id
                    )
                    await node.run(command, administrator=True)
                await check_node(node, ingress, node_id, public=True)
                installed = True
            except (Exception, asyncio.CancelledError) as failure:
                # Never reset another node if ownership changed during authorization.
                try:
                    async with asyncio.timeout(30):
                        await _restore_private(owner, ingress, node, node_id)
                except Exception:
                    if isinstance(failure, asyncio.CancelledError):
                        failure.add_note("Check private routes before retrying setup.")
                        raise failure from None
                    raise RuntimeError(
                        "Check private routes before retrying setup."
                    ) from None
                raise
        verify_saved_node_state(
            ingress.node,
            owner,
            expected_node_id=node_id,
            expected_config=ingress.expected_serve_config(),
        )
        yield
    except (Exception, asyncio.CancelledError):
        if not installed:
            raise
        # The first daemon is already reaped. Reopen only the exact deployment
        # we installed, with no provider or application endpoints listening.
        owner.require_setup_namespace(existing_authority=True)
        for name in ("pocket.sock", "identity.sock", "mcp.sock"):
            owner.backend_path(name)
        verify_saved_node_state(
            ingress.node,
            owner,
            expected_node_id=node_id,
            expected_config=ingress.expected_serve_config(),
        )
        async with asyncio.timeout(30), session(owner, ingress) as node:
            await check_node(node, ingress, node_id, public=True)
            await _restore_private(owner, ingress, node, node_id)
        verify_saved_node_state(
            ingress.node,
            owner,
            expected_node_id=node_id,
            expected_config=ingress.expected_private_bootstrap_config(),
        )
        raise
