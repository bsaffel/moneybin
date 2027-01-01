"""One session's locked HTTP worker; no bootstrap, publication or key recovery."""

from __future__ import annotations

import argparse
import asyncio
import fcntl
import ipaddress
import json
import logging
import os
import select
import signal
import stat
import sys
import time
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import AsyncExitStack, asynccontextmanager, suppress
from pathlib import Path
from typing import Self
from urllib.parse import urlsplit

import httpx2
from pydantic import BaseModel, ConfigDict, Field, JsonValue, model_validator

from moneybin import config as application_config
from moneybin.config import MoneyBinSettings, RemoteMCPConfig
from moneybin.mcp.remote.app import create_remote_app
from moneybin.mcp.remote.auth import create_remote_auth
from moneybin.mcp.remote.authority import RemoteAuthority
from moneybin.mcp.remote.http_server import create_http_server
from moneybin.mcp.remote.identity_transport import PrivateIdentityTransport
from moneybin.mcp.remote.lifecycle import LifecycleMonitor
from moneybin.mcp.remote.metadata import BoundedMetadataClient
from moneybin.mcp.remote.operator import LocalOperator
from moneybin.mcp.remote.owner_liveness import OwnerLiveness
from moneybin.secrets import SecretStore
from moneybin.services.profile_config import (
    canonical_profile_directory,
    read_profile_config,
)
from moneybin.services.remote_access.control import (
    ControlRequest,
    LocalControlServer,
    StatusRequest,
)
from moneybin.services.remote_access.launch_gate import (
    launch_settings,
    persisted_disabled,
    validate_launch_fields,
)
from moneybin.services.remote_access.models import ProfileDeployment
from moneybin.services.remote_access.state import RemoteStateStore
from moneybin.services.remote_access.supervisor import ProfileOwnership

WORKER_SPEC_MAX_BYTES = 32768
_POLL_SECONDS = 0.02
_UNAVAILABLE = "Remote worker is unavailable."


@asynccontextmanager
async def _deny_on_exit(deny: Callable[[], None]) -> AsyncGenerator[None]:
    try:
        yield
    finally:
        deny()


class WorkerUnavailableError(RuntimeError):
    """Worker startup or session health failed without exposing provider errors."""


class WorkerSpec(BaseModel):
    """A full immutable deployment and bounded configuration, never bootstrap."""

    model_config = ConfigDict(
        frozen=True, strict=True, extra="forbid", hide_input_in_errors=True
    )

    deployment: ProfileDeployment
    config: RemoteMCPConfig
    database_path: Path
    launch_fields: tuple[str, ...] = ()
    approved_redirect_uris: tuple[str, ...] = Field(min_length=1, max_length=32)

    @model_validator(mode="after")
    def _pinned(self) -> Self:
        validate_launch_fields(self.launch_fields)
        if type(self.deployment) is not ProfileDeployment or not self.config.enabled:
            raise ValueError(_UNAVAILABLE)
        if (
            not self.config.upstream_client_id
            or not self.config.upstream_client_id.strip()
        ):
            raise ValueError(_UNAVAILABLE)
        for name in ("resource_url", "identity_issuer", "owner_subject", "state_dir"):
            if getattr(self.config, name) != getattr(self.deployment, name):
                raise ValueError(_UNAVAILABLE)
        if not self.database_path.is_absolute() or ".." in self.database_path.parts:
            raise ValueError(_UNAVAILABLE)
        if len(set(self.approved_redirect_uris)) != len(self.approved_redirect_uris):
            raise ValueError(_UNAVAILABLE)
        for uri in self.approved_redirect_uris:
            parsed = urlsplit(uri)
            if (
                len(uri) > 2048
                or str(httpx2.URL(uri)) != uri
                or parsed.scheme != "https"
                or not parsed.hostname
                or parsed.username is not None
                or parsed.password is not None
                or parsed.fragment
                or "#" in uri
                or "*" in uri
                or parsed.hostname == "localhost"
            ):
                raise ValueError(_UNAVAILABLE)
            try:
                address = ipaddress.ip_address(parsed.hostname)
            except ValueError:
                pass
            else:
                if address.is_loopback:
                    raise ValueError(_UNAVAILABLE)
        return self


class _WorkerLaunch(BaseModel):
    """Private transport selectors derived exclusively from startup admission."""

    model_config = ConfigDict(
        frozen=True, strict=True, extra="forbid", hide_input_in_errors=True
    )
    spec: WorkerSpec
    moneybin_home: Path

    @model_validator(mode="after")
    def _canonical_home(self) -> Self:
        if (
            not self.moneybin_home.is_absolute()
            or self.moneybin_home.resolve() != self.moneybin_home
        ):
            raise ValueError(_UNAVAILABLE)
        return self


def _settings_for_launch(launch: _WorkerLaunch) -> MoneyBinSettings:
    """Load fresh sources at the admitted home without reentering the config lock."""
    try:
        os.environ["MONEYBIN_HOME"] = str(launch.moneybin_home)
        os.environ.pop("MONEYBIN_MCP__REMOTE__ENABLED", None)
        spec = launch.spec
        profile_dir = canonical_profile_directory(
            launch.moneybin_home / "profiles" / spec.deployment.profile_id
        )
        if persisted_disabled(read_profile_config(profile_dir)):
            raise ValueError
        selected = launch_settings(
            spec.deployment.profile_id,
            spec.config,
            spec.database_path,
            spec.launch_fields,
        )
        if (
            selected.profile != spec.deployment.profile_id
            or canonical_profile_directory(selected.profile_dir) != profile_dir
            or selected.database.path != spec.database_path
            or selected.mcp.remote != spec.config
        ):
            raise ValueError
        return selected
    except (OSError, ValueError, RuntimeError):
        raise WorkerUnavailableError(_UNAVAILABLE) from None


async def run_worker(
    spec: WorkerSpec,
    *,
    generation: str,
    lock_fd: int,
    owner_fd: int,
    secret_store: SecretStore | None = None,
    settings: MoneyBinSettings | None = None,
    launch: _WorkerLaunch | None = None,
    lifetime_fd: int | None = None,
    observer_factory: Callable[[RemoteMCPConfig], Awaitable[asyncio.subprocess.Process]]
    | None = None,
    verify_key: Callable[[Path, SecretStore], None] | None = None,
) -> None:
    """Consume borrowed descriptors; explicit test seams are never CLI options."""
    stopping = False
    stop = asyncio.Event()
    authority: RemoteAuthority | None = None
    owner: OwnerLiveness | None = None
    ownership: ProfileOwnership | None = None
    ownership_handed_off = False
    tasks: list[asyncio.Task[object]] = []
    prior_settings = application_config._current_settings  # pyright: ignore[reportPrivateUsage]  # explicit in-process synthetic settings seam
    prior_profile = application_config._current_profile  # pyright: ignore[reportPrivateUsage]  # preserve unset synthetic process state without profile resolution
    server = None
    served: asyncio.Task[None] | None = None

    def request_stop() -> None:
        nonlocal stopping
        stopping = True
        if authority is not None:
            authority.deny_now()
        stop.set()

    def session_healthy() -> bool:
        return not stopping and owner is not None and owner.alive

    async def watch_owner() -> None:
        while not stop.is_set():
            if not session_healthy():
                request_stop()
                return
            await asyncio.sleep(_POLL_SECONDS)

    async def watch_monitor(monitor: LifecycleMonitor) -> None:
        await monitor.wait_closed()
        request_stop()

    try:
        # Revalidate even model_copy/model_construct cannot smuggle a partial spec.
        spec = WorkerSpec.model_validate_json(spec.model_dump_json(), strict=True)
        profile_dir = (
            canonical_profile_directory(
                launch.moneybin_home / "profiles" / spec.deployment.profile_id
            )
            if launch is not None
            else None
        )
        ownership_handed_off = True
        ownership = ProfileOwnership.borrow(
            spec.deployment.state_dir,
            generation=generation,
            lock_fd=lock_fd,
            profile_dir=profile_dir,
            lifetime_fd=lifetime_fd,
        )
        owner = OwnerLiveness(owner_fd)
        await owner.wait_ready()
        tasks.append(asyncio.create_task(watch_owner()))
        if Path.cwd() != ownership.state_dir:
            raise WorkerUnavailableError(_UNAVAILABLE)
        application_config.set_current_profile(spec.deployment.profile_id)
        if settings is not None:
            if (
                settings.profile != spec.deployment.profile_id
                or settings.database.path != spec.database_path
                or settings.mcp.remote != spec.config
            ):
                raise WorkerUnavailableError(_UNAVAILABLE)
            # Shared tool bodies resolve this same cache; no real profile file/env read.
            application_config._current_settings = settings  # pyright: ignore[reportPrivateUsage]  # explicit in-process synthetic settings seam
        else:
            if launch is None or launch.spec != spec:
                raise WorkerUnavailableError(_UNAVAILABLE)
            application_config._current_settings = _settings_for_launch(launch)  # pyright: ignore[reportPrivateUsage]  # worker validates fresh sources before shared tool cache
        selected = application_config.get_settings()
        if (
            selected.profile != spec.deployment.profile_id
            or selected.database.path != spec.database_path
            or selected.mcp.remote != spec.config
        ):
            raise WorkerUnavailableError(_UNAVAILABLE)
        secrets = (
            secret_store
            if secret_store is not None
            else SecretStore.for_remote(spec.deployment.profile_id)
        )
        async with AsyncExitStack() as cleanup, _deny_on_exit(request_stop):
            state = await RemoteStateStore.open(
                spec.deployment,
                secrets,
                max_size_bytes=spec.config.max_auth_storage_bytes,
            )
            cleanup.push_async_callback(state.close)
            authority = RemoteAuthority(
                state, spec.config, session_healthy=session_healthy
            )
            monitor = (
                LifecycleMonitor(authority, spec.config)
                if observer_factory is None
                else LifecycleMonitor(
                    authority, spec.config, process_factory=observer_factory
                )
            )
            cleanup.push_async_callback(monitor.stop)
            await monitor.start()
            tasks.append(asyncio.create_task(watch_monitor(monitor)))
            owner.check()
            if stopping:
                raise WorkerUnavailableError(_UNAVAILABLE)
            issuer_base = spec.deployment.identity_issuer.rstrip("/")
            metadata = BoundedMetadataClient(
                allowed_urls=(
                    issuer_base + "/.well-known/openid-configuration",
                    issuer_base + "/.well-known/jwks.json",
                ),
                config=spec.config,
                transport=PrivateIdentityTransport(
                    deployment=spec.deployment,
                    ownership=ownership,
                    config=spec.config,
                ),
            )
            cleanup.push_async_callback(metadata.aclose)
            proxy = await create_remote_auth(
                spec.deployment,
                spec.config,
                secrets,
                state,
                authority,
                approved_redirect_uris=spec.approved_redirect_uris,
                signed_chatgpt=True,
                metadata_client=metadata,
                upstream_transport_factory=lambda: PrivateIdentityTransport(
                    deployment=spec.deployment,
                    ownership=ownership,
                    config=spec.config,
                ),
            )
            owner.check()
            if stopping or not monitor.healthy:
                raise WorkerUnavailableError(_UNAVAILABLE)
            operator = LocalOperator(
                spec.deployment,
                authority,
                database_path=spec.database_path,
                session_healthy=session_healthy,
                verified_connection=proxy.is_known_connection,
                verified_assistant=lambda connection: proxy.is_known_connection(
                    connection, require_verified_host=True
                ),
                generation=ownership.generation,
                connection_catalog=proxy.connections,
                begin_pairing=proxy.begin_pairing,
                cancel_pairing=proxy.cancel_pairing,
                take_review_connection=proxy.take_review_connection,
                verify_key=(
                    None
                    if verify_key is None
                    else lambda path, _store: verify_key(path, secrets)
                ),
                stop_requested=request_stop,
            )
            server = create_http_server(
                create_remote_app(spec.deployment, spec.config, authority, proxy),
                spec.deployment,
                spec.config,
                ownership,
                on_exit=request_stop,
            )

            async def control(request: ControlRequest) -> dict[str, JsonValue]:
                result = await operator.handle(request)
                if isinstance(request, StatusRequest):
                    result |= {
                        "generation": generation,
                        "ready": bool(
                            server.started and monitor.healthy and session_healthy()
                        ),
                    }
                return result

            control_server = LocalControlServer(
                ownership.backend_path("control.sock"), control
            )
            await control_server.start()
            cleanup.push_async_callback(control_server.close)
            ownership.record_socket(ownership.state_dir / "control.sock")
            served = asyncio.create_task(server.serve())
            stopped = asyncio.create_task(stop.wait())
            tasks.append(stopped)
            try:
                done, _ = await asyncio.wait(
                    (served, stopped), return_when=asyncio.FIRST_COMPLETED
                )
                request_stop()
                server.should_exit = True
                if served in done:
                    await served
                else:
                    async with asyncio.timeout(spec.config.stop_grace_seconds + 1):
                        await served
            finally:
                request_stop()
                server.should_exit = True
                if not served.done():
                    served.cancel()
                await asyncio.gather(served, return_exceptions=True)
    except asyncio.CancelledError:
        request_stop()
        raise
    except Exception:
        request_stop()
        raise WorkerUnavailableError(_UNAVAILABLE) from None
    finally:
        request_stop()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if owner is not None:
            owner.close()
        else:
            with suppress(OSError):
                os.close(owner_fd)
        if ownership is not None:
            ownership.close()
        elif not ownership_handed_off:
            with suppress(OSError):
                os.close(lock_fd)
            if lifetime_fd is not None:
                with suppress(OSError):
                    os.close(lifetime_fd)
        if prior_profile is None:
            application_config.clear_current_profile()
        else:
            application_config.set_current_profile(prior_profile)
        application_config._current_settings = prior_settings  # pyright: ignore[reportPrivateUsage]  # restore explicit synthetic settings seam


def _unique_spec_object(pairs: list[tuple[str, JsonValue]]) -> dict[str, JsonValue]:
    result: dict[str, JsonValue] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(_UNAVAILABLE)
        result[key] = value
    return result


def _no_spec_constant(_: str) -> JsonValue:
    raise ValueError(_UNAVAILABLE)


def _read_payload(descriptor: int) -> bytes:
    """Read one private FD under a total deadline, closed schema and byte cap."""
    try:
        info = os.fstat(descriptor)
        if fcntl.fcntl(descriptor, fcntl.F_GETFL) & os.O_ACCMODE != os.O_RDONLY:
            raise ValueError
        if stat.S_ISREG(info.st_mode):
            if (
                info.st_uid != os.geteuid()
                or stat.S_IMODE(info.st_mode) != 0o600
                or info.st_nlink != 1
            ):
                raise ValueError
        elif not stat.S_ISFIFO(info.st_mode):
            raise ValueError
        os.set_blocking(descriptor, False)
        payload = bytearray()
        deadline = time.monotonic() + 5
        while len(payload) <= WORKER_SPEC_MAX_BYTES:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not select.select([descriptor], [], [], remaining)[0]:
                raise ValueError
            chunk = os.read(descriptor, WORKER_SPEC_MAX_BYTES + 1 - len(payload))
            if not chunk:
                break
            payload.extend(chunk)
        if not payload or len(payload) > WORKER_SPEC_MAX_BYTES:
            raise ValueError
        json.loads(
            payload,
            object_pairs_hook=_unique_spec_object,
            parse_constant=_no_spec_constant,
        )
        return bytes(payload)
    except Exception:
        raise WorkerUnavailableError(_UNAVAILABLE) from None


def _read_launch(descriptor: int) -> _WorkerLaunch:
    """Validate the closed private launch envelope before selecting a home."""
    try:
        return _WorkerLaunch.model_validate_json(_read_payload(descriptor), strict=True)
    except ValueError:
        raise WorkerUnavailableError(_UNAVAILABLE) from None


def main() -> int:
    """Fixed isolated-module entry accepts only private inherited descriptors."""
    with open(os.devnull, "w") as sink:
        os.dup2(sink.fileno(), 1)
        os.dup2(sink.fileno(), 2)
    logging.disable(logging.CRITICAL)
    parser = argparse.ArgumentParser(add_help=False, exit_on_error=False)
    parser.add_argument("--spec-fd", type=int, required=True)
    parser.add_argument("--lock-fd", type=int, required=True)
    parser.add_argument("--owner-fd", type=int, required=True)
    parser.add_argument("--lifetime-fd", type=int, required=True)
    parser.add_argument("--generation", required=True)
    try:
        args, extra = parser.parse_known_args()
        if (
            not sys.flags.isolated
            or extra
            or min(args.spec_fd, args.lock_fd, args.owner_fd, args.lifetime_fd) < 3
            or len({args.spec_fd, args.lock_fd, args.owner_fd, args.lifetime_fd}) != 4
        ):
            return 1
        try:
            launch = _read_launch(args.spec_fd)
            spec = launch.spec
        finally:
            os.close(args.spec_fd)
        os.chdir(spec.deployment.state_dir)

        async def run() -> None:
            loop = asyncio.get_running_loop()
            current = asyncio.current_task()
            if current is None:
                raise WorkerUnavailableError(_UNAVAILABLE)
            for sig in (signal.SIGINT, signal.SIGTERM):
                loop.add_signal_handler(sig, current.cancel)
            await run_worker(
                spec,
                generation=args.generation,
                lock_fd=args.lock_fd,
                owner_fd=args.owner_fd,
                launch=launch,
                lifetime_fd=args.lifetime_fd,
            )

        asyncio.run(run())
        return 0
    except (Exception, asyncio.CancelledError, SystemExit):
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
