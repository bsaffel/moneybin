"""Bind private identity provisioning to durable local setup intentions."""

from __future__ import annotations

import asyncio
import os
import threading
from collections.abc import Awaitable, Callable, Generator
from contextlib import AbstractAsyncContextManager, contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from urllib.parse import quote

from pydantic import SecretStr

from moneybin.config import RemoteMCPConfig, get_base_dir, pocket_id_issuer
from moneybin.secrets import (
    SecretNotFoundError,
    SecretStorageUnavailableError,
    SecretStore,
    SecretUnavailableError,
)
from moneybin.services.profile_config import (
    canonical_profile_directory,
    read_profile_config,
)
from moneybin.services.remote_access.credentials import (
    RemoteOIDCCredential,
    RemoteOIDCCredentialError,
    load_remote_oidc_credential,
    save_remote_oidc_credential,
)
from moneybin.services.remote_access.models import ProfileBootstrap
from moneybin.services.remote_access.pocket import (
    PocketOwnerSpec,
    PocketProvisioner,
    PocketProvisioningError,
)
from moneybin.services.remote_access.setup_journal import SetupJournal
from moneybin.services.remote_access.supervisor import (
    ProfileOwnership,
    ProfileOwnershipError,
)

_ERROR = "Private identity setup is unavailable."
_RECOVERY = "Local identity credentials require explicit recovery."
_STORE_UNAVAILABLE = "Local identity credential storage is unavailable."


@dataclass(frozen=True)
class BrowserEnrollment:
    """Keep private forwarding alive until Pocket confirms registration."""

    open: Callable[[SecretStr], AbstractAsyncContextManager[None]]


EnrollmentLauncher = Callable[[SecretStr], Awaitable[None]] | BrowserEnrollment


class IdentitySetupError(RuntimeError):
    """Setup cannot safely continue without exposing provider or credential data."""


@dataclass(frozen=True)
class IdentitySetupReceipt:
    """Exact persisted provider IDs; never enrollment or activation proof."""

    owner_id: str
    client_id: str
    secret_id: str


@dataclass(frozen=True)
class VerifiedOwnerEnrollment:
    """Registered passkeys observed during setup. Fresh login is still required."""

    identity: IdentitySetupReceipt
    credential_count: int


def pocket_bootstrap(bootstrap: ProfileBootstrap) -> ProfileBootstrap:
    """Canonicalize setup inputs only. Persisted journals must still match exactly."""
    validated = ProfileBootstrap.model_validate(bootstrap.model_dump())
    return validated.model_copy(
        update={"identity_issuer": pocket_id_issuer(validated.identity_issuer)}
    )


@contextmanager
def _identity_setup_ownership(
    bootstrap: ProfileBootstrap, *, create: bool
) -> Generator[tuple[ProfileBootstrap, ProfileOwnership]]:
    try:
        # Model copies and constructed instances may have bypassed validation.
        bootstrap = pocket_bootstrap(bootstrap)
        selected = get_base_dir() / "profiles" / bootstrap.profile_id
        profile = canonical_profile_directory(selected)
        profile_before = profile.lstat()
        marker = profile / "config.yaml"
        marker_before = marker.lstat()
        read_profile_config(profile)
    except (OSError, ValueError):
        raise IdentitySetupError(_ERROR) from None
    with ProfileOwnership(
        bootstrap.state_dir, create=create, profile_dir=profile
    ) as ownership:
        try:
            current_profile = canonical_profile_directory(selected)
            profile_after = current_profile.lstat()
            marker_after = marker.lstat()
            if (
                current_profile != profile
                or (profile_before.st_dev, profile_before.st_ino)
                != (profile_after.st_dev, profile_after.st_ino)
                or (marker_before.st_dev, marker_before.st_ino)
                != (marker_after.st_dev, marker_after.st_ino)
            ):
                raise IdentitySetupError(_ERROR)
            read_profile_config(profile)
        except (OSError, ValueError):
            raise IdentitySetupError(_ERROR) from None
        yield bootstrap, ownership


@contextmanager
def create_identity_setup(
    *,
    bootstrap: ProfileBootstrap,
    owner_id: str,
    client_id: str,
    preflight: Callable[[ProfileOwnership], None] | None = None,
) -> Generator[tuple[ProfileOwnership, PreparedIdentitySetup]]:
    """Create intentions and retain ownership until caller-owned children are reaped.

    Callers writing configuration must acquire its lock before entering, never
    while holding yielded ownership. This helper does not write configuration.
    """
    with _identity_setup_ownership(bootstrap, create=True) as (validated, ownership):
        if preflight is not None:
            preflight(ownership)
        created = SetupJournal.create(
            bootstrap=validated,
            ownership=ownership,
            owner_id=owner_id,
            client_id=client_id,
        )
        prepared = PreparedIdentitySetup.open(bootstrap=validated, ownership=ownership)
        if (
            prepared.journal.owner_id != created.owner_id
            or prepared.journal.client_id != created.client_id
        ):
            raise IdentitySetupError(_ERROR)
        prepared._enrollment_write.release()  # pyright: ignore[reportPrivateUsage]  # only this factory creates a fresh journal
        yield ownership, prepared


@contextmanager
def resume_identity_setup(
    *, bootstrap: ProfileBootstrap, existing_authority: bool = False
) -> Generator[tuple[ProfileOwnership, PreparedIdentitySetup]]:
    """Open existing intentions, retaining ownership through caller child shutdown.

    Configuration writers must acquire its lock before entering this context.
    """
    with _identity_setup_ownership(bootstrap, create=False) as (validated, ownership):
        yield (
            ownership,
            PreparedIdentitySetup(
                bootstrap=validated,
                ownership=ownership,
                existing_authority=existing_authority,
            ),
        )


@dataclass(frozen=True, init=False)
class PreparedIdentitySetup:
    """Verify durable intentions before children, retaining the same held ownership."""

    journal: SetupJournal
    _enrollment_write: threading.Semaphore = field(repr=False, compare=False)
    _ownership: ProfileOwnership = field(repr=False)
    _generation: str = field(repr=False)
    _verify_only: bool = field(repr=False)

    def __init__(
        self,
        *,
        bootstrap: ProfileBootstrap,
        ownership: ProfileOwnership,
        existing_authority: bool = False,
    ) -> None:
        """Open the durable journal before retaining its exact ownership generation."""
        journal = SetupJournal.open(
            bootstrap=bootstrap,
            ownership=ownership,
            existing_authority=existing_authority,
        )
        object.__setattr__(self, "_verify_only", existing_authority)
        object.__setattr__(self, "_enrollment_write", threading.Semaphore(0))
        object.__setattr__(self, "journal", journal)
        object.__setattr__(self, "_ownership", ownership)
        object.__setattr__(self, "_generation", ownership.generation)

    @classmethod
    def open(
        cls, *, bootstrap: ProfileBootstrap, ownership: ProfileOwnership
    ) -> PreparedIdentitySetup:
        """Read and verify the existing journal before provider children start."""
        return cls(bootstrap=bootstrap, ownership=ownership)

    def claim_enrollment_write(self, owner: ProfileOwnership) -> None:
        """Consume the fresh journal's only write attempt even on ambiguous failure."""
        self.require_owned_lifetime(owner)
        if not self._enrollment_write.acquire(blocking=False):
            raise IdentitySetupError(_RECOVERY)

    def require_owned_lifetime(self, owner: ProfileOwnership) -> None:
        """Require this preparation's exact live profile and state ownership."""
        try:
            owner.require_cleanup_ownership()
            bootstrap = ProfileBootstrap.model_validate(
                self.journal.bootstrap.model_dump()
            )
            profile = canonical_profile_directory(
                get_base_dir() / "profiles" / bootstrap.profile_id
            )
            if (
                owner is not self._ownership
                or owner.generation != self._generation
                or owner.state_dir != bootstrap.state_dir
                or owner.profile_dir != profile
            ):
                raise IdentitySetupError(_ERROR)
            descriptor = owner.duplicate_lock_fd()
            os.close(descriptor)
            lifetime = owner.duplicate_lifetime_fd()
            if lifetime is None:
                raise IdentitySetupError(_ERROR)
            os.close(lifetime)
        except (OSError, ValueError, ProfileOwnershipError):
            raise IdentitySetupError(_ERROR) from None

    def _assert_owned(self) -> None:
        if self._ownership.generation != self._generation:
            raise IdentitySetupError(_ERROR)
        descriptor = self._ownership.duplicate_lock_fd()
        os.close(descriptor)

    def validate_binding(
        self, owner_spec: PocketOwnerSpec, config: RemoteMCPConfig
    ) -> None:
        """Reject changed provider inputs before writing enrollment or starting setup."""
        bootstrap = self.journal.bootstrap
        if (
            owner_spec.owner_id != self.journal.owner_id
            or config.resource_url != bootstrap.resource_url
            or config.identity_issuer is None
            or pocket_id_issuer(config.identity_issuer) != bootstrap.identity_issuer
            or config.state_dir != bootstrap.state_dir
            or config.upstream_client_id not in (None, self.journal.client_id)
            or config.owner_subject not in (None, self.journal.owner_id)
        ):
            raise IdentitySetupError(_ERROR)

    async def provision(
        self,
        *,
        owner_spec: PocketOwnerSpec,
        api_key: SecretStr,
        config: RemoteMCPConfig,
        store: SecretStore,
        verify_receipt: IdentitySetupReceipt | None = None,
        enroll: EnrollmentLauncher | None = None,
    ) -> IdentitySetupReceipt | VerifiedOwnerEnrollment:
        """Provision once, or check passkeys read-only against a prior receipt."""
        try:
            self._assert_owned()
            if self._verify_only and (verify_receipt is None or enroll is not None):
                raise IdentitySetupError(_ERROR)
            if enroll is not None and verify_receipt is None:
                raise IdentitySetupError(_ERROR)
            self.validate_binding(owner_spec, config)
            profile = self.journal.bootstrap.profile_id
            client_id = self.journal.client_id
            try:
                credential = load_remote_oidc_credential(
                    store, profile=profile, expected_client_id=client_id
                )
            except SecretUnavailableError:
                raise IdentitySetupError(_STORE_UNAVAILABLE) from None
            except SecretNotFoundError:
                credential = None
            self._assert_owned()
            if verify_receipt is not None and (
                credential is None
                or verify_receipt
                != IdentitySetupReceipt(
                    self.journal.owner_id, client_id, credential.secret_id
                )
            ):
                raise IdentitySetupError(_RECOVERY)
            callback = self.journal.bootstrap.resource_url.removesuffix("/mcp")
            callback += "/auth/callback"
            async with PocketProvisioner(
                bootstrap=self.journal.bootstrap,
                ownership=self._ownership,
                api_key=api_key,
                config=config,
            ) as provider:
                self._assert_owned()
                await provider.verify_application_configuration()
                if credential is None:
                    self._assert_owned()
                    await provider.ensure_owner(owner_spec)
                    self._assert_owned()
                    client = await provider.ensure_oidc_client(
                        client_id, callback_url=callback
                    )
                    if not client.created_now:
                        raise IdentitySetupError(_RECOVERY)
                    secret = client.created_secret
                    if secret is None:
                        self._assert_owned()
                        secret = await provider.create_client_secret(client_id)
                    credential = RemoteOIDCCredential(
                        client_id=client_id,
                        secret_id=secret.secret_id,
                        secret=secret.secret,
                    )
                    self._assert_owned()
                    save_remote_oidc_credential(
                        store, profile=profile, credential=credential
                    )
                else:
                    await provider.verify_owner(owner_spec)
                    await provider.verify_oidc_client(client_id, callback_url=callback)
                self._assert_owned()
                readback = load_remote_oidc_credential(
                    store, profile=profile, expected_client_id=client_id
                )
                if readback != credential:
                    raise IdentitySetupError(_RECOVERY)
                secrets = await provider.list_client_secrets(client_id)
                managed = next(
                    (
                        item
                        for item in secrets
                        if item.secret_id == credential.secret_id
                    ),
                    None,
                )
                if managed is None or not managed.is_active:
                    raise IdentitySetupError(_RECOVERY)
                expires = managed.expires_at
                if expires is not None and (
                    expires.utcoffset() is None or expires <= datetime.now(UTC)
                ):
                    raise IdentitySetupError(_RECOVERY)
                self._assert_owned()
                if verify_receipt is not None:
                    if enroll is not None and not await provider.owner_credential_count(
                        owner_spec
                    ):
                        self.require_owned_lifetime(self._ownership)
                        token = await provider.mint_enrollment_token(owner_spec)
                        self.require_owned_lifetime(self._ownership)
                        issuer = self.journal.bootstrap.identity_issuer
                        link = SecretStr(
                            f"{issuer}/lc/{quote(token.get_secret_value(), safe='')}"
                        )
                        try:
                            async with asyncio.timeout(300):
                                if isinstance(enroll, BrowserEnrollment):
                                    async with enroll.open(link):
                                        while not await provider.owner_credential_count(
                                            owner_spec
                                        ):
                                            self.require_owned_lifetime(self._ownership)
                                            await asyncio.sleep(1)
                                else:
                                    await enroll(link)
                        except Exception:
                            raise IdentitySetupError(_ERROR) from None
                        self.require_owned_lifetime(self._ownership)
                    count = await provider.verify_owner_credentials(owner_spec)
                    self._assert_owned()
                    return VerifiedOwnerEnrollment(verify_receipt, count)
                return IdentitySetupReceipt(
                    self.journal.owner_id, client_id, credential.secret_id
                )
        except RemoteOIDCCredentialError:
            raise IdentitySetupError(_RECOVERY) from None
        except (SecretUnavailableError, SecretStorageUnavailableError):
            raise IdentitySetupError(_STORE_UNAVAILABLE) from None
        except (
            SecretNotFoundError,
            PocketProvisioningError,
            ProfileOwnershipError,
            OSError,
            ValueError,
        ):
            raise IdentitySetupError(_ERROR) from None
