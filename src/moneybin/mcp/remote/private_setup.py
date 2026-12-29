"""Private profile preparation. No publication, connection grants or unlocks."""

from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass
from pathlib import Path
from typing import cast
from uuid import UUID

from moneybin.config import (
    MoneyBinSettings,
    RemoteMCPConfig,
    get_base_dir,
    pocket_id_issuer,
    profile_settings_with_yaml,
)
from moneybin.mcp.remote.native_session import STARTUP_TIMEOUT_SECONDS, verified_recipe
from moneybin.mcp.remote.node_state import verify_saved_node_state
from moneybin.mcp.remote.private_identity_setup import (
    prepare_enrolled_identity,
    provision_enrolled_identity,
)
from moneybin.secrets import (
    REMOTE_MCP_AUTHORITY_ANCHOR_KEY,
    REMOTE_MCP_ENROLLMENT,
    REMOTE_MCP_OIDC_CLIENT_SECRET,
    REMOTE_MCP_SIGNING_KEY,
    REMOTE_MCP_STORAGE_KEY,
    SecretNotFoundError,
    SecretStorageUnavailableError,
    SecretStore,
    SecretUnavailableError,
)
from moneybin.services.profile_config import (
    async_profile_config_transaction,
    canonical_profile_directory,
    read_profile_config,
)
from moneybin.services.remote_access.credentials import load_remote_oidc_credential
from moneybin.services.remote_access.identity_setup import (
    EnrollmentLauncher,
    IdentitySetupError,
    IdentitySetupReceipt,
    VerifiedOwnerEnrollment,
    create_identity_setup,
    pocket_bootstrap,
    resume_identity_setup,
)
from moneybin.services.remote_access.models import ProfileBootstrap
from moneybin.services.remote_access.pocket import PocketOwnerSpec
from moneybin.services.remote_access.state import RemoteStateError, RemoteStateStore
from moneybin.services.remote_access.supervisor import ProfileOwnership

_ERROR = "Private setup could not be verified. Check this profile before retrying."
_FAILURES = (
    OSError,
    ValueError,
    RuntimeError,
    SecretNotFoundError,
    SecretStorageUnavailableError,
    RemoteStateError,
)


@dataclass(frozen=True)
class PrivateSetupResult:
    """A passkey count for this attempt, never permission to publish or unlock."""

    credential_count: int


@dataclass(frozen=True, repr=False)
class PrivateSetup:
    """One local setup intent. Never deserialize this from a browser request."""

    bootstrap: ProfileBootstrap
    owner_spec: PocketOwnerSpec
    client_id: str
    store: SecretStore
    directory: Path
    _original: dict[str, object]

    @classmethod
    def inspect(
        cls,
        *,
        bootstrap: ProfileBootstrap,
        owner_spec: PocketOwnerSpec,
        client_id: str,
        store: SecretStore,
    ) -> PrivateSetup:
        """Capture the selected profile before the owner confirms private setup."""
        try:
            bootstrap = pocket_bootstrap(bootstrap)
            directory = canonical_profile_directory(
                get_base_dir() / "profiles" / bootstrap.profile_id
            )
            if (
                not (directory / "config.yaml").is_file()
                or store.profile != bootstrap.profile_id
            ):
                raise ValueError
            client = UUID(client_id)
            if not client.int or str(client) != client_id:
                raise ValueError
            setup = cls(
                bootstrap,
                PocketOwnerSpec.model_validate(owner_spec.model_dump()),
                client_id,
                store,
                directory,
                read_profile_config(directory),
            )
            setup._candidate()
            return setup
        except _FAILURES:
            raise IdentitySetupError(_ERROR) from None

    def _candidate(self) -> tuple[dict[str, object], RemoteMCPConfig]:
        profile = self.bootstrap.profile_id
        document = deepcopy(self._original)
        mcp = document.setdefault("mcp", {})
        if not isinstance(mcp, dict):
            raise ValueError
        raw = cast(dict[str, object], mcp).setdefault("remote", {})
        saved = RemoteMCPConfig.model_validate(raw)
        current = MoneyBinSettings(profile=profile)
        if canonical_profile_directory(current.profile_dir) != self.directory:
            raise ValueError
        for existing in (saved, current.mcp.remote):
            if (
                existing.enabled
                or existing.resource_url not in (None, self.bootstrap.resource_url)
                or existing.state_dir not in (None, self.bootstrap.state_dir)
                or existing.owner_subject not in (None, self.owner_spec.owner_id)
                or existing.upstream_client_id not in (None, self.client_id)
                or (
                    existing.identity_issuer
                    and pocket_id_issuer(existing.identity_issuer)
                    != self.bootstrap.identity_issuer
                )
            ):
                raise ValueError
        cast(dict[str, object], raw).update(
            enabled=False,
            resource_url=self.bootstrap.resource_url,
            identity_issuer=self.bootstrap.identity_issuer,
            state_dir=str(self.bootstrap.state_dir),
            owner_subject=self.owner_spec.owner_id,
            upstream_client_id=self.client_id,
        )
        effective = profile_settings_with_yaml(profile, document).mcp.remote
        if effective != RemoteMCPConfig.model_validate(raw):
            raise ValueError
        return document, effective

    async def provision(self, *, new_node_id: str | None = None) -> None:
        """Configure the private provider or resume its journal without publication."""
        try:
            async with async_profile_config_transaction(self.directory) as transaction:
                if transaction.read() != self._original:
                    raise ValueError
                _, config = self._candidate()

                def preflight(owner: ProfileOwnership) -> None:
                    for name in (
                        REMOTE_MCP_ENROLLMENT,
                        REMOTE_MCP_OIDC_CLIENT_SECRET,
                        REMOTE_MCP_STORAGE_KEY,
                        REMOTE_MCP_SIGNING_KEY,
                        REMOTE_MCP_AUTHORITY_ANCHOR_KEY,
                    ):
                        try:
                            self.store.get_remote_key(
                                name, profile=self.bootstrap.profile_id
                            )
                        except SecretUnavailableError:
                            raise
                        except SecretNotFoundError:
                            continue
                        raise ValueError
                    ingress = verified_recipe(owner, self.bootstrap).ingress
                    verify_saved_node_state(
                        ingress.node,
                        owner,
                        expected_node_id=new_node_id,
                        expected_config=ingress.expected_private_bootstrap_config(),
                    )

                lifetime = (
                    create_identity_setup(
                        bootstrap=self.bootstrap,
                        owner_id=self.owner_spec.owner_id,
                        client_id=self.client_id,
                        preflight=preflight,
                    )
                    if new_node_id is not None
                    else resume_identity_setup(bootstrap=self.bootstrap)
                )
                with lifetime as (owner, prepared):
                    await provision_enrolled_identity(
                        prepared,
                        owner,
                        verified_recipe(owner, self.bootstrap),
                        store=self.store,
                        owner_spec=self.owner_spec,
                        config=config,
                        new_node_id=new_node_id,
                        startup_timeout=STARTUP_TIMEOUT_SECONDS,
                    )
        except _FAILURES:
            raise IdentitySetupError(_ERROR) from None

    async def enroll_first_passkey(
        self, launch: EnrollmentLauncher
    ) -> PrivateSetupResult:
        """Hand the link only to a trusted launcher that waits for the owner."""
        if launch is None:
            raise IdentitySetupError(_ERROR)
        return await self._verify(launch)

    async def finish(self) -> PrivateSetupResult:
        """Observe passkeys afresh before saving the disabled deployment and empty authority."""
        return await self._verify(None)

    async def _verify(self, launch: EnrollmentLauncher | None) -> PrivateSetupResult:
        try:
            async with async_profile_config_transaction(self.directory) as transaction:
                if transaction.read() != self._original:
                    raise ValueError
                candidate, config = self._candidate()
                with resume_identity_setup(bootstrap=self.bootstrap) as (
                    owner,
                    prepared,
                ):
                    credential = load_remote_oidc_credential(
                        self.store,
                        profile=self.bootstrap.profile_id,
                        expected_client_id=self.client_id,
                    )
                    receipt = IdentitySetupReceipt(
                        self.owner_spec.owner_id, self.client_id, credential.secret_id
                    )
                    proof = await provision_enrolled_identity(
                        prepared,
                        owner,
                        verified_recipe(owner, self.bootstrap),
                        store=self.store,
                        owner_spec=self.owner_spec,
                        config=config,
                        verify_receipt=receipt,
                        enroll=launch,
                        startup_timeout=STARTUP_TIMEOUT_SECONDS,
                    )
                    if (
                        not isinstance(proof, VerifiedOwnerEnrollment)
                        or proof.identity != receipt
                        or proof.credential_count < 1
                    ):
                        raise ValueError
                    owner.retire_provider_socket()
                    if (
                        prepared.open(bootstrap=self.bootstrap, ownership=owner).journal
                        != prepared.journal
                        or transaction.read() != self._original
                    ):
                        raise ValueError
                    prepare_enrolled_identity(
                        prepared,
                        owner,
                        verified_recipe(owner, self.bootstrap),
                        self.store,
                    )
                    if (
                        load_remote_oidc_credential(
                            self.store,
                            profile=self.bootstrap.profile_id,
                            expected_client_id=self.client_id,
                        )
                        != credential
                    ):
                        raise ValueError
                    if self._candidate() != (candidate, config):
                        raise ValueError
                    if launch is not None:
                        return PrivateSetupResult(proof.credential_count)
                    if candidate != self._original:
                        transaction.replace(candidate)
                    settings = MoneyBinSettings(profile=self.bootstrap.profile_id)
                    transaction.require_profile(settings.profile_dir)
                    if transaction.read() != candidate or settings.mcp.remote != config:
                        raise ValueError
                    deployment = self.bootstrap.finalize(owner_subject=receipt.owner_id)
                    authority = await RemoteStateStore.initialize(
                        deployment,
                        self.store,
                        max_size_bytes=config.max_auth_storage_bytes,
                        ownership=owner,
                    )
                    await authority.close()
                    check = await RemoteStateStore.open(
                        deployment,
                        self.store,
                        max_size_bytes=config.max_auth_storage_bytes,
                    )
                    await check.close()
            return PrivateSetupResult(proof.credential_count)
        except _FAILURES:
            raise IdentitySetupError(_ERROR) from None
