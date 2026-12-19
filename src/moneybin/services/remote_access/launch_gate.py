"""Serialize startup admission with durable disable before any child can start."""

from __future__ import annotations

import os
from collections.abc import Generator, Mapping
from contextlib import ExitStack, contextmanager
from pathlib import Path
from typing import cast

from pydantic_settings import EnvSettingsSource

from moneybin.config import MoneyBinSettings, RemoteMCPConfig, get_base_dir
from moneybin.services.profile_config import (
    ProfileConfigTransaction,
    canonical_profile_directory,
    profile_config_transaction,
)
from moneybin.services.remote_access.models import ProfileDeployment
from moneybin.services.remote_access.supervisor import ProfileOwnership

_UNAVAILABLE = "Remote startup admission is unavailable."
_ADMITTED = object()


class ProfileLaunchError(RuntimeError):
    """Selected profile cannot safely admit a remote startup."""


def persisted_disabled(document: Mapping[str, object]) -> bool:
    """An explicit saved false vetoes remote startup regardless of process env."""
    mcp = document.get("mcp")
    remote = (
        cast(dict[str, object], mcp).get("remote") if isinstance(mcp, dict) else None
    )
    return (
        isinstance(remote, dict)
        and cast(dict[str, object], remote).get("enabled") is False
    )


class ProfileLaunch:
    """A startup capability bound to held config and exact process ownership."""

    def __init__(
        self,
        *,
        admitted: object,
        settings: MoneyBinSettings,
        owner: ProfileOwnership,
        deployment: ProfileDeployment,
        config: RemoteMCPConfig,
        database_path: Path,
        transaction: ProfileConfigTransaction,
        moneybin_home: Path,
        enabled_from_process_env: bool,
    ) -> None:
        """Create admission only after the held profile and ownership are verified."""
        if admitted is not _ADMITTED:
            raise ProfileLaunchError(_UNAVAILABLE)
        self._settings = settings
        self._owner = owner
        self._moneybin_home = moneybin_home
        self._enabled_from_process_env = enabled_from_process_env
        self._deployment = deployment
        self._config = config
        self._database_path = database_path
        self._transaction = transaction
        self._config_held = True

    @property
    def settings(self) -> MoneyBinSettings:
        """Fresh settings checked against the admitted specification."""
        return self._settings

    @property
    def owner(self) -> ProfileOwnership:
        """Exact process ownership retained for this session."""
        return self._owner

    @property
    def moneybin_home(self) -> Path:
        """Canonical selected home admitted by the parent."""
        return self._moneybin_home

    @property
    def enabled_from_process_env(self) -> bool:
        """Whether the positive enable leaf came from the process source."""
        return self._enabled_from_process_env

    @property
    def deployment(self) -> ProfileDeployment:
        """Exact admitted deployment identity."""
        return self._deployment

    def require(
        self,
        owner: ProfileOwnership,
        deployment: ProfileDeployment,
        config: RemoteMCPConfig,
        database_path: Path,
    ) -> None:
        """Refuse expired, mismatched or changed startup state before side effects."""
        try:
            if (
                not self._config_held
                or owner is not self.owner
                or deployment != self._deployment
                or config != self._config
                or database_path != self._database_path
                or get_base_dir() != self.moneybin_home
                or owner.profile_dir
                != canonical_profile_directory(
                    self.moneybin_home / "profiles" / deployment.profile_id
                )
                or persisted_disabled(self._transaction.read())
            ):
                raise ValueError
            fresh = MoneyBinSettings(profile=deployment.profile_id)
            _require_binding(
                fresh, self.moneybin_home, deployment, config, database_path
            )
            descriptor = owner.duplicate_lock_fd()
            os.close(descriptor)
            lifetime = owner.duplicate_lifetime_fd()
            if lifetime is None:
                raise ValueError
            os.close(lifetime)
        except (OSError, ValueError, RuntimeError):
            raise ProfileLaunchError(_UNAVAILABLE) from None

    def end_startup(self) -> None:
        """Expire this capability before releasing the startup configuration lock."""
        self._config_held = False


def _require_binding(
    settings: MoneyBinSettings,
    home: Path,
    deployment: ProfileDeployment,
    config: RemoteMCPConfig,
    database_path: Path,
) -> None:
    if (
        settings.profile != deployment.profile_id
        or canonical_profile_directory(settings.profile_dir)
        != canonical_profile_directory(home / "profiles" / deployment.profile_id)
        or not settings.mcp.remote.enabled
        or settings.mcp.remote != config
        or settings.database.path != database_path
        or any(
            getattr(settings.mcp.remote, name) != getattr(deployment, name)
            for name in (
                "resource_url",
                "identity_issuer",
                "owner_subject",
                "state_dir",
            )
        )
    ):
        raise ProfileLaunchError(_UNAVAILABLE)


@contextmanager
def admit_profile_launch(
    profile: str,
    deployment: ProfileDeployment,
    config: RemoteMCPConfig,
    database_path: Path,
    *,
    transaction: ProfileConfigTransaction,
) -> Generator[ProfileLaunch]:
    """Bind startup to this exact held transaction and nonblocking ownership."""
    with ExitStack() as ownership_stack:
        try:
            if profile != deployment.profile_id:
                raise ValueError
            home = get_base_dir()
            transaction.require_profile(home / "profiles" / profile)
            if persisted_disabled(transaction.read()):
                raise ValueError
            settings = MoneyBinSettings(profile=profile)
            _require_binding(settings, home, deployment, config, database_path)
            supplied = EnvSettingsSource(MoneyBinSettings)().get("mcp")
            remote = (
                cast(dict[str, object], supplied).get("remote")
                if isinstance(supplied, dict)
                else None
            )
            positive = isinstance(remote, dict) and "enabled" in remote
            owner = ownership_stack.enter_context(
                ProfileOwnership(deployment.state_dir, profile_dir=settings.profile_dir)
            )
            launch = ProfileLaunch(
                admitted=_ADMITTED,
                settings=settings,
                owner=owner,
                deployment=deployment,
                config=config,
                database_path=database_path,
                transaction=transaction,
                moneybin_home=home,
                enabled_from_process_env=positive,
            )
        except (OSError, ValueError, RuntimeError):
            raise ProfileLaunchError(_UNAVAILABLE) from None
        try:
            yield launch
        finally:
            launch.end_startup()


@contextmanager
def profile_launch(
    profile: str,
    deployment: ProfileDeployment,
    config: RemoteMCPConfig,
    database_path: Path,
) -> Generator[ProfileLaunch]:
    """Take config first, nonblocking ownership second, and admit exact startup."""
    if profile != deployment.profile_id:
        raise ProfileLaunchError(_UNAVAILABLE)
    with ExitStack() as config_stack:
        transaction = config_stack.enter_context(
            profile_config_transaction(get_base_dir() / "profiles" / profile)
        )
        with admit_profile_launch(
            profile, deployment, config, database_path, transaction=transaction
        ) as launch:
            yield launch
