"""Serialize startup admission with durable disable before any child can start."""

from __future__ import annotations

import os
from collections.abc import Generator, Mapping
from contextlib import ExitStack, contextmanager
from pathlib import Path
from typing import Any, cast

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


# Audit new fields before allowing them to override saved settings in a child.
_REMOTE_FIELDS = frozenset({
    "enabled",
    "resource_url",
    "identity_issuer",
    "upstream_client_id",
    "owner_subject",
    "state_dir",
    "unlock_lease_seconds",
    "grant_seconds",
    "access_token_seconds",
    "authorization_seconds",
    "max_pending_authorizations",
    "max_request_bytes",
    "request_body_timeout_seconds",
    "max_result_bytes",
    "protected_requests_per_minute",
    "protected_burst",
    "max_http_concurrency",
    "max_concurrent_operations",
    "anonymous_requests_per_minute",
    "anonymous_burst",
    "send_timeout_seconds",
    "heartbeat_seconds",
    "heartbeat_max_age_seconds",
    "stop_grace_seconds",
    "metadata_timeout_seconds",
    "max_metadata_bytes",
    "max_auth_storage_bytes",
})


def process_launch_fields() -> tuple[str, ...]:
    """Use the settings parser for nested names, JSON, casing and precedence."""
    source = EnvSettingsSource(MoneyBinSettings)()
    mcp = source.get("mcp")
    remote = (
        cast(dict[str, object], mcp).get("remote") if isinstance(mcp, dict) else None
    )
    fields = {
        name for name in _REMOTE_FIELDS if isinstance(remote, dict) and name in remote
    }
    database = source.get("database")
    if isinstance(database, dict) and "path" in database:
        fields.add("database.path")
    return tuple(sorted(fields))


def validate_launch_fields(fields: tuple[str, ...]) -> None:
    """Require canonical selectors on both private transports."""
    if fields != tuple(sorted(set(fields))) or set(fields) - _REMOTE_FIELDS - {
        "database.path"
    }:
        raise ValueError(_UNAVAILABLE)


def launch_settings(
    profile: str, config: RemoteMCPConfig, database_path: Path, fields: tuple[str, ...]
) -> MoneyBinSettings:
    """Replay validated leaf values only, reloading all other profile settings."""
    validate_launch_fields(fields)
    overrides: dict[str, Any] = {}
    remote = {name: getattr(config, name) for name in fields if name in _REMOTE_FIELDS}
    if remote:
        overrides["mcp"] = {"remote": remote}
    if "database.path" in fields:
        overrides["database"] = {"path": database_path}
    return MoneyBinSettings(profile=profile, **overrides)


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
        launch_fields: tuple[str, ...] | None,
    ) -> None:
        """Create admission only after the held profile and ownership are verified."""
        if admitted is not _ADMITTED:
            raise ProfileLaunchError(_UNAVAILABLE)
        self._settings = settings
        self._owner = owner
        self._moneybin_home = moneybin_home
        self._replay_fields = launch_fields or ()
        self._launch_fields = (
            process_launch_fields() if launch_fields is None else launch_fields
        )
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
        return "enabled" in self._launch_fields

    @property
    def launch_fields(self) -> tuple[str, ...]:
        """Exact process selectors admitted for the worker handoff."""
        return self._launch_fields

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
            fresh = launch_settings(
                deployment.profile_id, config, database_path, self._replay_fields
            )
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
    launch_fields: tuple[str, ...] | None = None,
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
            settings = launch_settings(
                profile, config, database_path, launch_fields or ()
            )
            _require_binding(settings, home, deployment, config, database_path)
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
                launch_fields=launch_fields,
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
    *,
    launch_fields: tuple[str, ...] | None = None,
) -> Generator[ProfileLaunch]:
    """Take config first, nonblocking ownership second, and admit exact startup."""
    if profile != deployment.profile_id:
        raise ProfileLaunchError(_UNAVAILABLE)
    with ExitStack() as config_stack:
        transaction = config_stack.enter_context(
            profile_config_transaction(get_base_dir() / "profiles" / profile)
        )
        with admit_profile_launch(
            profile,
            deployment,
            config,
            database_path,
            transaction=transaction,
            launch_fields=launch_fields,
        ) as launch:
            yield launch
