"""Profile lifecycle management for MoneyBin.

Handles creation, listing, switching, deletion, display, and
configuration of user profiles. Each profile is an isolation boundary
with its own database, logs, and configuration.
"""

from __future__ import annotations

import contextlib
import logging
import os
import re
import shutil
from collections.abc import Callable, Generator
from pathlib import Path
from typing import TYPE_CHECKING, cast

import yaml

from moneybin import error_codes
from moneybin.config import get_base_dir, validate_profile_setting
from moneybin.errors import UserError
from moneybin.utils.user_config import (
    generate_profile_config,
    get_default_profile,
    normalize_profile_name,
    set_default_profile,
)

if TYPE_CHECKING:
    from moneybin.repositories.profile_settings_repo import ProfileSettingsRepo

logger = logging.getLogger(__name__)

_SAFE_KEY = re.compile(r"^[a-z][a-z0-9_]*$")


@contextlib.contextmanager
def _restrictive_umask() -> Generator[None, None, None]:
    """Force ``os.umask(0o077)`` for the wrapped block.

    Used around ``mkdir`` calls so directories land at ``0o700`` atomically,
    without a window at the default umask between ``mkdir`` and ``chmod``.
    """
    prev = os.umask(0o077)
    try:
        yield
    finally:
        os.umask(prev)


def _read_yaml(path: Path) -> dict[str, object]:
    """Read a YAML file and return its contents as a dict.

    Returns an empty dict if the file doesn't exist or isn't a mapping.

    Args:
        path: Path to the YAML file.

    Returns:
        Parsed dict, or empty dict.
    """
    if not path.exists():
        return {}
    with open(path) as f:
        loaded = yaml.safe_load(f)
    return loaded if isinstance(loaded, dict) else {}


class ProfileExistsError(Exception):
    """Raised when attempting to create a profile that already exists."""


class ProfileNotFoundError(UserError):
    """Raised when a profile does not exist.

    A ``UserError`` so ``classify_user_error`` recognizes it: every CLI command
    wrapped in ``handle_cli_errors`` (and every MCP tool) then renders the clean
    message and exit code instead of letting a traceback reach the user. Call
    sites that pre-date the central handler still catch it by name.
    """

    def __init__(self, message: str) -> None:
        """Initialize with the standard not-found code."""
        super().__init__(message, code=error_codes.MUTATION_NOT_FOUND)


class ProfileService:
    """Manages profile lifecycle operations.

    Each profile is stored as a subdirectory under ``<base>/profiles/``.
    The active profile is persisted in the user-level config file via
    :func:`~moneybin.utils.user_config.set_default_profile`.
    """

    def __init__(self) -> None:
        """Initialize the service using the resolved base directory."""
        self._base = get_base_dir()
        self._profiles_dir = self._base / "profiles"

    def _profile_dir(self, name: str) -> Path:
        """Return the directory path for a profile (does not check existence).

        Args:
            name: Raw or normalized profile name.

        Returns:
            Path to the profile directory.

        Raises:
            ValueError: If the normalized name escapes the profiles directory.
        """
        profile_dir = self._profiles_dir / normalize_profile_name(name)
        if not profile_dir.is_relative_to(self._profiles_dir):
            raise ValueError(f"Invalid profile name: {name!r}")
        return profile_dir

    def exists(self, name: str) -> bool:
        """True if the profile directory exists at all — registered or not.

        `create()` refuses on the bare directory, so callers offering recovery
        advice need this to know whether `profile create` is even open to them.
        """
        try:
            return self._profile_dir(name).exists()
        except ValueError:
            return False

    def is_registered(self, name: str) -> bool:
        """True if the profile was set up (has a config.yaml), not just db-init'd.

        Distinguishes a fully-registered profile from a bare directory a manual
        `db init` may have left behind — the two need different onboarding
        guidance.
        """
        try:
            return (self._profile_dir(name) / "config.yaml").exists()
        except ValueError:
            return False

    def has_database(self, name: str) -> bool:
        """True if the profile directory already holds a database file.

        `create()` adopts an unregistered directory and initializes a database only
        when one is absent, so a caller that wants to tell the user which of the two
        happened has to ask before calling. (It reports on the file's presence, not
        its health — see `db_path` / `system doctor` for that.)
        """
        try:
            return (self._profile_dir(name) / "moneybin.duckdb").exists()
        except ValueError:
            return False

    def ensure_registered(self, name: str, *, init_inbox: bool = False) -> Path:
        """Scaffold the non-database half of a profile: logs, temp, inbox, config.

        A bare `moneybin db init` leaves a directory (and database) that `list()`
        hides — it filters on `config.yaml` — and that never got an inbox. This
        fills in what's missing, in place, without touching an existing database.

        `create()` composes this for both the fresh and the adopted path, so there
        is one scaffolding routine rather than two that can drift. Callers that
        must run their own checks *before* scaffolding (e.g. `DemoService`, whose
        data-safety guard has to clear first) call it directly.

        `config.yaml` is written LAST because it is the commit marker: `list()`
        shows a profile once it exists, and `create()` refuses once it does. Do NOT
        move it earlier — if it were written before the inbox (or before the caller's
        database init), a failure half-way would leave a profile that is visible,
        incomplete, and no longer completable by `create`: the dead end this whole
        contract exists to remove.

        Idempotent: a fully-registered profile is left alone.
        """
        normalized = normalize_profile_name(name)
        profile_dir = self._profile_dir(name)
        with _restrictive_umask():
            (profile_dir / "logs").mkdir(mode=0o700, exist_ok=True)
            (profile_dir / "temp").mkdir(mode=0o700, exist_ok=True)
        if init_inbox:
            self.ensure_inbox(normalized)
        if not (profile_dir / "config.yaml").exists():
            generate_profile_config(profile_dir, normalized)
            logger.debug(f"Completed registration for profile: {normalized}")
        return profile_dir

    def create(
        self,
        name: str,
        *,
        init_inbox: bool = False,
        reporting_timezone: str | None = None,
        home_currency: str | None = None,
    ) -> Path:
        """Create a profile, or complete an unregistered one, in place.

        Creates ``<base>/profiles/<normalized_name>/`` with subdirectories
        ``logs/`` and ``temp/``, a ``config.yaml`` with sensible defaults, and an
        encrypted database.

        A directory with no ``config.yaml`` is *adopted*, not refused: a bare
        ``moneybin db init``, a hand ``mkdir``, or a partial delete leaves exactly
        that, and refusing it would strand the profile with no repair verb
        (``profile list`` hides it, and it has no inbox). Adoption never touches an
        existing database and never rolls the directory back — it may already hold
        the user's data.

        Args:
            name: Profile name (will be normalized to lowercase with hyphens).
            reporting_timezone: IANA calendar for fresh profiles; defaults to UTC.
                Adoption retains the existing database policy.
            home_currency: ISO 4217 home currency for fresh profiles; ``None``
                leaves it unset. Adoption retains the existing database's.
            init_inbox: When True, also create the import-inbox layout at
                ``<inbox_root>/<normalized_name>/{inbox,processed,failed,pending}/``.

        Returns:
            Path to the profile directory.

        Raises:
            ProfileExistsError: If a *registered* profile (one with a
                ``config.yaml``) already exists under the normalized name.
            ValueError: If the name contains no valid characters.
        """
        from moneybin.repositories.profile_settings_repo import (
            validate_reporting_timezone,
        )
        from moneybin.services.currency_service import require_currency

        if reporting_timezone is not None:
            validate_reporting_timezone(reporting_timezone)
        if home_currency is not None:
            home_currency = require_currency(home_currency)
        normalized = normalize_profile_name(name)
        profile_dir = self._profile_dir(name)
        # 0o700: profile dir holds the encrypted DB, privacy.log.jsonl, and
        # other per-profile state; not readable by other users. Restrictive
        # umask makes the perms apply at creation time — no window where the
        # dir exists at the umask-default (typically 0o755).
        #
        # mkdir(exist_ok=False) doubles as the existence check, so the
        # registered-vs-bare decision happens atomically against the filesystem
        # rather than in a check-then-act window.
        try:
            with _restrictive_umask():
                profile_dir.mkdir(parents=True, exist_ok=False, mode=0o700)
            adopted = False
        except FileExistsError:
            if (profile_dir / "config.yaml").exists():
                raise ProfileExistsError(
                    f"Profile '{normalized}' already exists"
                ) from None
            adopted = True
            # An adopted directory was made by something else — `db init`, or a hand
            # `mkdir` — at whatever the ambient umask was, typically 0o755. The
            # encrypted database and privacy log are about to live behind it under
            # our name, so it gets the same 0o700 the fresh path guarantees rather
            # than keeping perms we never chose.
            profile_dir.chmod(0o700)
        try:
            # Inbox first: a denied inbox root (macOS TCC on ~/Documents) must
            # fail before the database and its schema are built, not after.
            if init_inbox:
                self.ensure_inbox(normalized)
            # Database before registration: `_init_database` is the step that
            # actually fails in the field (a locked or unavailable OS keychain), and
            # `ensure_registered` writes the `config.yaml` commit marker. Registering
            # first would leave a failed create visible to `list()` and refused by
            # `create()` — stranding the user exactly as before.
            if not (profile_dir / "moneybin.duckdb").exists():
                self._init_database(
                    profile_dir,
                    normalized,
                    reporting_timezone=reporting_timezone or "UTC",
                    home_currency=home_currency,
                )
            else:
                # Adoption is read-only: retain both database bytes and its policy.
                self.reporting_timezone(normalized)
            self.ensure_registered(normalized)
        except Exception:
            # Roll back only a directory we made ourselves. An adopted directory
            # may hold a `db init`'d database — the thing the caller is trying to
            # recover — and rmtree would destroy it. It stays unregistered, so a
            # retry of `create` still completes it.
            if not adopted:
                shutil.rmtree(profile_dir, ignore_errors=True)
            raise
        logger.debug(f"{'Completed' if adopted else 'Created'} profile: {normalized}")
        return profile_dir

    @staticmethod
    def inbox_root(name: str) -> Path:
        """Where ``name``'s import-inbox layout lives: ``<inbox_root>/<profile>/``."""
        from moneybin.config import MoneyBinSettings

        # Don't pass import_= explicitly — let MoneyBinSettings build it via
        # its default_factory so MONEYBIN_IMPORT___INBOX_ROOT env overrides
        # apply (e.g. test isolation in tests/conftest.py).
        return MoneyBinSettings(profile=normalize_profile_name(name)).profile_inbox_dir

    @staticmethod
    def ensure_inbox(name: str) -> Path:
        """Create the import-inbox layout for ``name`` and return its root."""
        from moneybin.config import MoneyBinSettings
        from moneybin.services.inbox_service import InboxService

        settings = MoneyBinSettings(profile=normalize_profile_name(name))
        service = InboxService(db=None, settings=settings)
        service.ensure_layout()
        return service.root

    def recorded_key_mode(self, name: str) -> str | None:
        """The ``database.encryption_key_mode`` the profile's config.yaml records."""
        try:
            config = _read_yaml(self._profile_dir(name) / "config.yaml")
        except ValueError:
            return None
        database = config.get("database")
        if not isinstance(database, dict):
            return None
        mode = cast(dict[str, object], database).get("encryption_key_mode")
        return (
            mode if isinstance(mode, str) and mode in ("auto", "passphrase") else None
        )

    def _init_database(
        self,
        profile_dir: Path,
        profile: str,
        *,
        reporting_timezone: str = "UTC",
        home_currency: str | None = None,
    ) -> None:
        """Initialize an encrypted database for the profile.

        Args:
            profile_dir: Path to the profile directory.
            reporting_timezone: IANA calendar to persist before registration.
            home_currency: ISO 4217 home currency to persist, if chosen.
            profile: Normalized profile name. Scopes the keychain entry so
                profiles never share encryption keys.
        """
        from moneybin.database import init_db

        init_db(
            profile_dir / "moneybin.duckdb",
            profile=profile,
            reporting_timezone=reporting_timezone,
            home_currency=home_currency,
        )

    def reporting_timezone(self, name: str) -> str:
        """Read an existing profile's calendar without adopting or mutating it."""
        return self._read_setting(name, lambda s: s.get_reporting_timezone())

    def home_currency(self, name: str) -> str | None:
        """Read an existing profile's home currency; ``None`` when never chosen."""
        return self._read_setting(name, lambda s: s.get_home_currency())

    def _read_setting[T](
        self, name: str, read: Callable[[ProfileSettingsRepo], T]
    ) -> T:
        """Read one database-held setting of a profile that need not be active."""
        from moneybin.database import Database
        from moneybin.repositories.profile_settings_repo import ProfileSettingsRepo
        from moneybin.secrets import SecretStore

        with Database(
            self._profile_dir(name) / "moneybin.duckdb",
            read_only=True,
            secret_store=SecretStore(profile=normalize_profile_name(name)),
        ) as db:
            return read(ProfileSettingsRepo(db))

    def list(self) -> list[dict[str, str | bool]]:
        """List all profiles with their active status.

        Returns:
            List of dicts with keys ``name`` (str), ``active`` (bool), and
            ``path`` (str). Sorted alphabetically by name. Returns an empty
            list when no profiles directory exists.
        """
        if not self._profiles_dir.exists():
            return []
        active = get_default_profile()
        profiles: list[dict[str, str | bool]] = []
        for entry in sorted(self._profiles_dir.iterdir()):
            if entry.is_dir() and (entry / "config.yaml").exists():
                profiles.append({
                    "name": entry.name,
                    "active": entry.name == active,
                    "path": str(entry),
                })
        return profiles

    def switch(self, name: str) -> None:
        """Switch the active profile.

        Updates the global user config so subsequent commands use this profile.

        Args:
            name: Profile name to activate (normalized before lookup).

        Raises:
            ProfileNotFoundError: If the named profile directory does not exist.
            ValueError: If the name contains no valid characters.
        """
        normalized = normalize_profile_name(name)
        profile_dir = self._profile_dir(name)
        if not profile_dir.exists():
            raise ProfileNotFoundError(f"Profile '{normalized}' not found")
        set_default_profile(normalized)
        logger.debug(f"Switched active profile: {normalized}")

    def delete(self, name: str) -> None:
        """Delete a profile and all its data.

        Removes the entire profile directory tree. This operation is
        irreversible.

        Args:
            name: Profile name to delete (normalized before lookup).

        Raises:
            ProfileNotFoundError: If the named profile directory does not exist.
            ValueError: If the name contains no valid characters, or if the
                profile is currently active.
        """
        normalized = normalize_profile_name(name)
        profile_dir = self._profile_dir(name)
        if profile_dir.is_symlink():
            raise ValueError("Cannot delete a profile through a symbolic link")
        if not profile_dir.exists():
            raise ProfileNotFoundError(f"Profile '{normalized}' not found")
        if normalized == get_default_profile():
            raise ValueError(
                f"Cannot delete the active profile '{normalized}'. "
                "Switch to another profile first: moneybin profile switch <name>"
            )
        from moneybin.config import MoneyBinSettings
        from moneybin.services.profile_config import canonical_profile_directory
        from moneybin.services.remote_access.quiescence import (
            quiesce_remote_mutation,
            require_remote_removal_before_delete,
        )

        selected = MoneyBinSettings(profile=normalized)
        require_remote_removal_before_delete(selected)
        target = canonical_profile_directory(profile_dir)
        if canonical_profile_directory(selected.profile_dir) != target:
            raise ValueError("Profile settings do not match the deletion target")
        with quiesce_remote_mutation(
            settings=selected, database_path=selected.database.path
        ):
            fresh = MoneyBinSettings(profile=normalized)
            if canonical_profile_directory(fresh.profile_dir) != target:
                raise ValueError("Profile settings do not match the deletion target")
            require_remote_removal_before_delete(fresh)
            # Capture the opaque sync id to clear credentials before removing it.
            sync_id_file = target / "profile_id"
            sync_profile_id = (
                sync_id_file.read_text().strip() if sync_id_file.exists() else None
            )
            # Clear broker credentials while the profile identity still exists, so
            # a denied cleanup leaves enough information for a safe retry.
            if sync_profile_id:
                from moneybin.connectors.sync_client import SyncClient

                SyncClient.clear_tokens_for_profile(sync_profile_id)
            # Keep the root for cleanup retries, but preserve keys until all data is gone.
            for entry in target.iterdir():
                if entry.is_dir() and not entry.is_symlink():
                    shutil.rmtree(entry)
                else:
                    entry.unlink()
            from moneybin.crypto_constants import KEY_NAME, SALT_NAME
            from moneybin.secrets import SecretNotFoundError, SecretStore

            store = SecretStore(profile=normalized)
            for key_name in (KEY_NAME, SALT_NAME):
                try:
                    store.delete_key(key_name)
                except SecretNotFoundError:
                    pass
            target.rmdir()
        logger.debug(f"Deleted profile directory: {normalized}")

    def show(
        self, name: str | None = None
    ) -> dict[str, str | bool | dict[str, object]]:
        """Show resolved settings for a profile.

        Args:
            name: Profile name to inspect. Defaults to the currently active
                profile, falling back to ``"default"`` if none is set.

        Returns:
            Dict with keys: ``name``, ``active``, ``path``, ``database_path``,
            ``database_exists``, and ``config`` (the raw config.yaml contents).

        Raises:
            ProfileNotFoundError: If the named profile directory does not exist.
            ValueError: If the name contains no valid characters.
        """
        active = get_default_profile()
        if name is None:
            name = active or "default"
        normalized = normalize_profile_name(name)
        profile_dir = self._profile_dir(name)
        if not profile_dir.exists():
            raise ProfileNotFoundError(f"Profile '{normalized}' not found")
        config_data = _read_yaml(profile_dir / "config.yaml")
        db_path = profile_dir / "moneybin.duckdb"
        return {
            "name": normalized,
            "active": normalized == active,
            "path": str(profile_dir),
            "database_path": str(db_path),
            "database_exists": db_path.exists(),
            "config": config_data,
        }

    def set(self, name: str, key: str, value: str) -> None:
        """Set a config value in a profile's config.yaml.

        Supports declared ``section.field`` keys and ``mcp.remote.enabled``; the value is coerced to the field's type.

        Args:
            name: Profile name (normalized before lookup).
            key: Dot-separated config key, e.g. ``"logging.level"``.
            value: String value to set.

        Raises:
            ProfileNotFoundError: If the named profile directory does not exist.
            ValueError: If ``key`` is not a declared, non-secret
                ``section.field``, the value is rejected by the field's type,
                or the name contains no valid characters.
        """
        normalized = normalize_profile_name(name)
        profile_dir = self._profile_dir(name)
        if not profile_dir.exists():
            raise ProfileNotFoundError(f"Profile '{normalized}' not found")
        from moneybin.services.profile_config import profile_config_transaction

        with profile_config_transaction(profile_dir) as transaction:
            data = transaction.read()
            parts = key.split(".")
            nested_enable = key == "mcp.remote.enabled"
            if len(parts) != 2 and not nested_enable:
                raise ValueError(
                    f"Key must be section.field (e.g., 'logging.level'), got: {key}"
                )
            if not all(_SAFE_KEY.match(part) for part in parts):
                raise ValueError(
                    f"Key parts must be lowercase identifiers, got: {key!r}"
                )
            section, field = parts[:2]
            saved = data.get(section)
            section_dict = (
                cast(dict[str, object], saved) if isinstance(saved, dict) else {}
            )
            if nested_enable:
                remote = section_dict.get("remote")
                remote_dict = (
                    cast(dict[str, object], remote) if isinstance(remote, dict) else {}
                )
                validated = validate_profile_setting(
                    section, field, {**remote_dict, "enabled": value}, section_dict
                )
                section_dict["remote"] = {
                    **remote_dict,
                    "enabled": validated["enabled"],
                }
            else:
                section_dict[field] = validate_profile_setting(
                    section, field, value, section_dict
                )
            data[section] = section_dict
            transaction.replace(data)
        logger.info(f"Set {key} for profile {normalized}")
