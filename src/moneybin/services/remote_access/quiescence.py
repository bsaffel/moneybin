"""Hold exclusive remote process ownership throughout financial lifecycle changes."""

from __future__ import annotations

import asyncio
import logging
import os
import threading
import time
from collections.abc import Callable, Coroutine, Generator
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from functools import wraps
from pathlib import Path
from typing import TYPE_CHECKING, Any

from moneybin import error_codes
from moneybin.config import MoneyBinSettings, get_settings
from moneybin.errors import UserError
from moneybin.secrets import SecretStore

if TYPE_CHECKING:
    from moneybin.services.remote_access.models import ProfileDeployment
    from moneybin.services.remote_access.supervisor import ProfileOwnership

logger = logging.getLogger(__name__)


class RemoteQuiescenceError(UserError):
    """Financial state cannot change until its configured remote owner has exited."""

    def __init__(
        self,
        *,
        hint: str = "Inspect this profile's remote session and deployment configuration before retrying.",
    ) -> None:
        """Keep backend details out of operator errors."""
        super().__init__(
            "Remote session quiescence could not be verified; financial state was not changed.",
            code=error_codes.INFRA_SETUP_REQUIRED,
            hint=hint,
        )


@dataclass
class _HeldMutation:
    deployment: ProfileDeployment | None
    database_path: Path
    ownership: ProfileOwnership | None
    profile_dir: Path
    owner: object
    active: bool = True


_held: ContextVar[_HeldMutation | None] = ContextVar("remote_mutation", default=None)


def _mutation_owner() -> object:
    try:
        return asyncio.current_task() or threading.current_thread()
    except RuntimeError:
        return threading.current_thread()


def _run[T](function: Callable[[], Coroutine[Any, Any, T]]) -> T:
    # Synchronous services also run inside MCP event loops. Keep the bounded
    # local RPC/storage loop separate without changing profile context.
    with ThreadPoolExecutor(max_workers=1) as executor:
        return executor.submit(lambda: asyncio.run(function())).result()


def _deployment(settings: MoneyBinSettings) -> ProfileDeployment | None:
    remote = settings.mcp.remote
    resource, issuer, subject, directory = (
        remote.resource_url,
        remote.identity_issuer,
        remote.owner_subject,
        remote.state_dir,
    )
    values = (resource, issuer, subject, directory)
    if all(value is None for value in values):
        return None
    if resource is None or issuer is None or subject is None or directory is None:
        raise RemoteQuiescenceError()
    from moneybin.services.remote_access.models import ProfileDeployment

    return ProfileDeployment(
        profile_id=settings.profile,
        resource_url=resource,
        identity_issuer=issuer,
        owner_subject=subject,
        state_dir=directory,
    )


async def _validate_authority(
    settings: MoneyBinSettings, deployment: ProfileDeployment
) -> None:
    from moneybin.services.remote_access.state import RemoteStateStore

    store = await RemoteStateStore.open(
        deployment,
        SecretStore.for_remote(settings.profile),
        max_size_bytes=settings.mcp.remote.max_auth_storage_bytes,
    )
    await store.close()


@contextmanager
def quiesce_remote_mutation(
    *,
    settings: MoneyBinSettings,
    database_path: Path,
) -> Generator[None, None, None]:
    """Stop the pinned worker, then hold process ownership through mutation.

    Stop receipts are intent acknowledgements. Only the exclusive profile lock
    proves all lock-inheriting workers have exited and prevents a new unlock.
    """
    with ExitStack() as stack:
        try:
            deployment = _deployment(settings)
            path = database_path.resolve()
            profile_dir = settings.profile_dir
            existing = _held.get()
            if existing is not None and (
                not existing.active or existing.owner is not _mutation_owner()
            ):
                existing = None
            if existing is not None:
                if (
                    existing.deployment != deployment
                    or existing.database_path != path
                    or existing.profile_dir != profile_dir
                ):
                    raise RemoteQuiescenceError()
                if existing.ownership is not None:
                    os.close(existing.ownership.duplicate_lock_fd())
            else:
                if deployment is not None:
                    from moneybin.services.remote_access.control_client import (
                        RemoteOperatorClient,
                    )
                    from moneybin.services.remote_access.supervisor import (
                        validate_state_directory,
                    )

                    if path != settings.database.path.resolve():
                        raise RemoteQuiescenceError()
                    validate_state_directory(deployment.state_dir)
                    validate_state_directory(deployment.authority_dir)
                    try:
                        _run(RemoteOperatorClient(deployment).stop)
                    except Exception:
                        logger.debug(
                            "Remote stop unavailable; checking exclusive process ownership."
                        )
                deadline = time.monotonic() + settings.mcp.remote.stop_grace_seconds
                if profile_dir.parent.exists():
                    from moneybin.services.remote_access.supervisor import (
                        ProfileLifetimeFence,
                        ProfileOwnershipError,
                        UnsafeDirectoryError,
                    )

                    while True:
                        try:
                            fence = ProfileLifetimeFence(profile_dir)
                            break
                        except UnsafeDirectoryError:
                            raise RemoteQuiescenceError(
                                hint=(
                                    "Check ownership and permissions on the profiles "
                                    "directory and its parents. Use a private location "
                                    "without group or public write access."
                                )
                            ) from None
                        except ProfileOwnershipError:
                            remaining = deadline - time.monotonic()
                            if remaining <= 0:
                                raise RemoteQuiescenceError() from None
                            time.sleep(min(0.025, remaining))
                    stack.enter_context(fence)
                elif deployment is not None:
                    raise RemoteQuiescenceError()
                ownership = None
                if deployment is not None:
                    from moneybin.services.remote_access.supervisor import (
                        ProfileOwnership,
                        ProfileOwnershipError,
                    )

                    while True:
                        try:
                            ownership = ProfileOwnership(deployment.state_dir)
                            break
                        except ProfileOwnershipError:
                            remaining = deadline - time.monotonic()
                            if remaining <= 0:
                                raise RemoteQuiescenceError() from None
                            time.sleep(min(0.025, remaining))
                    stack.enter_context(ownership)
                    _run(lambda: _validate_authority(settings, deployment))
                held = _HeldMutation(
                    deployment, path, ownership, profile_dir, _mutation_owner()
                )
                token = _held.set(held)
                stack.callback(_held.reset, token)
                # Child tasks copy the reference, so invalidate it before release.
                stack.callback(setattr, held, "active", False)
        except UserError:
            raise
        except Exception:
            raise RemoteQuiescenceError() from None
        yield


def guard_database_mutation[**P, T](function: Callable[P, T]) -> Callable[P, T]:
    """Wrap CLI financial lifecycle operations without changing their signatures."""

    @wraps(function)
    def guarded(*args: P.args, **kwargs: P.kwargs) -> T:
        settings = get_settings()
        with quiesce_remote_mutation(
            settings=settings, database_path=settings.database.path
        ):
            return function(*args, **kwargs)

    return guarded


def mutation_settings(
    *, profile: str | None = None, profile_required: bool = False
) -> MoneyBinSettings:
    """Keep a configured selected deployment authoritative for service callers."""
    settings = get_settings()
    if _deployment(settings) is None and isinstance(profile, str):
        settings = MoneyBinSettings(profile=profile)
    if _deployment(settings) is not None and (
        (profile_required and profile is None)
        or (profile is not None and profile != settings.profile)
    ):
        raise RemoteQuiescenceError()
    return settings


def require_remote_removal_before_delete(settings: MoneyBinSettings) -> None:
    """Preserve a configured deployment's lock inode and authority during deletion."""
    if _deployment(settings) is not None:
        raise RemoteQuiescenceError(
            hint="Configured remote profile removal is not yet available. Preserve the profile and its remote state until the dedicated removal workflow is implemented."
        )
