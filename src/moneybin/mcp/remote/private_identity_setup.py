"""One-shot private identity provisioning under retained profile ownership."""

from __future__ import annotations

import asyncio
import math
import os
import secrets
import stat
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path

import httpx2
from pydantic import SecretStr

from moneybin.config import RemoteMCPConfig
from moneybin.mcp.remote.identity import NativeIdentityRecipe
from moneybin.mcp.remote.node_state import verify_saved_node_state
from moneybin.mcp.remote.processes import OwnedProcess, OwnedProcessError
from moneybin.secrets import SecretStore
from moneybin.services.remote_access.enrollment import (
    EnrollmentError,
    load_enrollment,
    save_enrollment,
)
from moneybin.services.remote_access.identity_setup import (
    EnrollmentLauncher,
    IdentitySetupError,
    IdentitySetupReceipt,
    PreparedIdentitySetup,
    VerifiedOwnerEnrollment,
)
from moneybin.services.remote_access.pocket import (
    POCKET_UNIX_SOCKET_MAX_BYTES,
    PocketOwnerSpec,
)
from moneybin.services.remote_access.supervisor import (
    ProfileOwnership,
    ProfileOwnershipError,
)

_ERROR = "Private identity setup is unavailable."
_CLEANUP = "Private identity child cleanup failed; setup progress may have been saved."
_RECOVERY = (
    "Private identity endpoint cleanup is uncertain; setup progress was preserved. "
    "Local recovery is required."
)


@dataclass
class _PrivateEndpoint:
    path: Path
    recorded_identity: tuple[int, int] | None = None

    def needs_recovery(self) -> bool:
        try:
            info = self.path.lstat()
        except FileNotFoundError:
            return False
        except OSError:
            return True
        return self.recorded_identity != (info.st_dev, info.st_ino)


def _check(
    prepared: PreparedIdentitySetup, owner: ProfileOwnership, child: OwnedProcess
) -> None:
    prepared.require_owned_lifetime(owner)
    child.check_running()


def _socket_ready(owner: ProfileOwnership, socket: _PrivateEndpoint) -> bool:
    try:
        info = socket.path.lstat()
    except FileNotFoundError:
        return False
    if (
        not stat.S_ISSOCK(info.st_mode)
        or info.st_uid != os.geteuid()
        or stat.S_IMODE(info.st_mode) != 0o600
    ):
        raise IdentitySetupError(_ERROR)
    owner.record_socket(socket.path, expected_identity=(info.st_dev, info.st_ino))
    socket.recorded_identity = (info.st_dev, info.st_ino)
    return True


async def _wait_ready(
    prepared: PreparedIdentitySetup,
    owner: ProfileOwnership,
    child: OwnedProcess,
    socket: _PrivateEndpoint,
    socket_address: str,
    timeout: float,
) -> None:
    async with asyncio.timeout(timeout):
        async with httpx2.AsyncClient(
            base_url=httpx2.URL(prepared.journal.bootstrap.identity_issuer).copy_with(
                scheme="http"
            ),
            transport=httpx2.AsyncHTTPTransport(
                uds=socket_address,
                trust_env=False,
                retries=0,
                limits=httpx2.Limits(max_connections=1, max_keepalive_connections=0),
            ),
            trust_env=False,
            follow_redirects=False,
            timeout=timeout,
        ) as health:
            while True:
                _check(prepared, owner, child)
                if _socket_ready(owner, socket):
                    try:
                        async with health.stream("GET", "/healthz") as response:
                            _check(prepared, owner, child)
                            if response.status_code == 204:
                                return
                            if response.status_code != 503:
                                raise IdentitySetupError(_ERROR)
                    except (httpx2.ConnectError, httpx2.ConnectTimeout):
                        # The listener precedes Pocket's ready router and actors.
                        _check(prepared, owner, child)
                await asyncio.sleep(0.05)


async def _cleanup_child(
    child: OwnedProcess,
    provision: asyncio.Task[IdentitySetupReceipt | VerifiedOwnerEnrollment] | None,
    timeout: float,
) -> None:
    try:
        if provision is not None:
            if provision.done():
                if not provision.cancelled():
                    provision.exception()
            else:
                provision.cancel()
                with suppress(asyncio.CancelledError):
                    await provision
    finally:
        await asyncio.to_thread(child.stop, timeout=timeout)


def prepare_enrolled_identity(
    prepared: PreparedIdentitySetup,
    owner: ProfileOwnership,
    recipe: NativeIdentityRecipe,
    store: SecretStore,
    *,
    new_node_id: str | None = None,
) -> SecretStr:
    """Bind the private node before provisioning or resume with its original key."""
    try:
        prepared.require_owned_lifetime(owner)
        ingress = recipe.ingress
        if ingress.deployment != prepared.journal.bootstrap:
            raise EnrollmentError(_ERROR)
        previous = (
            load_enrollment(store, prepared.journal) if new_node_id is None else None
        )
        node_id = previous.node_id if previous else new_node_id
        if not node_id:
            raise EnrollmentError(_ERROR)
        verify_saved_node_state(
            ingress.node,
            owner,
            expected_node_id=node_id,
            expected_config=ingress.expected_private_bootstrap_config(),
        )
        if previous is not None:
            return previous.encryption_key
        return save_enrollment(
            store,
            owner,
            prepared,
            node_id=node_id,
            encryption_key=SecretStr(secrets.token_urlsafe(32)),
        ).encryption_key
    except (IdentitySetupError, ValueError, OSError):
        raise EnrollmentError(_ERROR) from None


async def provision_enrolled_identity(
    prepared: PreparedIdentitySetup,
    owner: ProfileOwnership,
    recipe: NativeIdentityRecipe,
    *,
    store: SecretStore,
    owner_spec: PocketOwnerSpec,
    config: RemoteMCPConfig,
    startup_timeout: float,
    new_node_id: str | None = None,
    verify_receipt: IdentitySetupReceipt | None = None,
    enroll: EnrollmentLauncher | None = None,
) -> IdentitySetupReceipt | VerifiedOwnerEnrollment:
    """Resume against the original enrollment. Only explicit enrollment can mint a link."""
    if enroll is not None and verify_receipt is None:
        raise IdentitySetupError(_ERROR)
    if verify_receipt is not None and new_node_id is not None:
        raise IdentitySetupError(_ERROR)
    if not math.isfinite(startup_timeout) or startup_timeout <= 0:
        raise IdentitySetupError(_ERROR)
    config = RemoteMCPConfig.model_validate(config.model_dump())
    prepared.validate_binding(owner_spec, config)
    key = prepare_enrolled_identity(
        prepared, owner, recipe, store, new_node_id=new_node_id
    )
    return await provision_private_identity(
        prepared,
        owner,
        recipe,
        encryption_key=key,
        bootstrap_api_key=SecretStr(secrets.token_urlsafe(32)),
        owner_spec=owner_spec,
        config=config,
        store=store,
        startup_timeout=startup_timeout,
        verify_receipt=verify_receipt,
        enroll=enroll,
    )


async def provision_private_identity(
    prepared: PreparedIdentitySetup,
    owner: ProfileOwnership,
    recipe: NativeIdentityRecipe,
    *,
    encryption_key: SecretStr,
    bootstrap_api_key: SecretStr,
    owner_spec: PocketOwnerSpec,
    config: RemoteMCPConfig,
    store: SecretStore,
    startup_timeout: float,
    verify_receipt: IdentitySetupReceipt | None = None,
    enroll: EnrollmentLauncher | None = None,
) -> IdentitySetupReceipt | VerifiedOwnerEnrollment:
    """Run private provisioning once; caller retains socket cleanup and ownership."""
    child: OwnedProcess | None = None
    provision: asyncio.Task[IdentitySetupReceipt | VerifiedOwnerEnrollment] | None = (
        None
    )
    endpoint: _PrivateEndpoint | None = None
    cancelled: asyncio.CancelledError | None = None
    try:
        config = RemoteMCPConfig.model_validate(config.model_dump())
        prepared.require_owned_lifetime(owner)
        bootstrap = prepared.journal.bootstrap
        if (
            recipe.ingress.deployment != bootstrap
            or recipe.cwd != bootstrap.state_dir
            or recipe.ingress.generation != owner.generation
            or not math.isfinite(startup_timeout)
            or startup_timeout <= 0
        ):
            raise IdentitySetupError(_ERROR)
        socket = owner.backend_path("pocket.sock")
        endpoint = _PrivateEndpoint(socket)
        socket_address = "pocket.sock" if Path.cwd() == owner.state_dir else str(socket)
        if len(os.fsencode(socket_address)) > POCKET_UNIX_SOCKET_MAX_BYTES:
            raise IdentitySetupError(_ERROR)
        environment = recipe.private_bootstrap_environment(
            encryption_key, bootstrap_api_key
        )
        argv = recipe.pocket_argv
        prepared.require_owned_lifetime(owner)
        child = OwnedProcess.launch(
            owner, Path(argv[0]), argv[1:], cwd=recipe.cwd, environment=environment
        )
        await _wait_ready(
            prepared, owner, child, endpoint, socket_address, startup_timeout
        )
        _check(prepared, owner, child)
        provision = asyncio.create_task(
            prepared.provision(
                owner_spec=owner_spec,
                api_key=bootstrap_api_key,
                config=config,
                store=store,
                verify_receipt=verify_receipt,
                enroll=enroll,
            )
        )
        while not provision.done():
            _check(prepared, owner, child)
            await asyncio.wait({provision}, timeout=0.05)
        receipt = await provision
        _check(prepared, owner, child)
        return receipt
    except asyncio.CancelledError as error:
        cancelled = error
        raise
    except (
        OwnedProcessError,
        ProfileOwnershipError,
        OSError,
        ValueError,
        TimeoutError,
        httpx2.HTTPError,
    ):
        raise IdentitySetupError(_ERROR) from None
    finally:
        if child is not None:
            cleanup = asyncio.create_task(
                _cleanup_child(child, provision, config.stop_grace_seconds)
            )
            # Ownership must outlive reap even when the caller cancels repeatedly.
            while not cleanup.done():
                try:
                    await asyncio.shield(cleanup)
                except asyncio.CancelledError as error:
                    cancelled = error
                except (IdentitySetupError, OwnedProcessError, OSError):
                    break
            try:
                cleanup.result()
            except (IdentitySetupError, OwnedProcessError, OSError):
                if cancelled is not None:
                    cancelled.add_note(_CLEANUP)
                    raise cancelled from None
                raise IdentitySetupError(_CLEANUP) from None
            if endpoint is not None and endpoint.needs_recovery():
                if cancelled is not None:
                    cancelled.add_note(_RECOVERY)
                    raise cancelled from None
                raise IdentitySetupError(_RECOVERY) from None
            if cancelled is not None:
                raise cancelled
