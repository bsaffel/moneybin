"""Owner-directed profile setup. No runtime start, connection grants or unlocks."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import AbstractContextManager, asynccontextmanager
from copy import deepcopy
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast
from uuid import UUID

from pydantic import SecretStr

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
from moneybin.mcp.remote.setup_ingress import (
    Browser,
    NodeSession,
    check_node,
    install_private,
    install_public,
    open_passkey,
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
from moneybin.services.remote_access.enrollment import load_enrollment
from moneybin.services.remote_access.identity_setup import (
    BrowserEnrollment,
    EnrollmentLauncher,
    IdentitySetupError,
    IdentitySetupReceipt,
    PreparedIdentitySetup,
    VerifiedOwnerEnrollment,
    create_identity_setup,
    pocket_bootstrap,
    resume_identity_setup,
)
from moneybin.services.remote_access.models import ProfileBootstrap
from moneybin.services.remote_access.pocket import PocketOwnerSpec
from moneybin.services.remote_access.setup_journal import SetupJournal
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

    def _require_unused_store(self) -> None:
        for name in (
            REMOTE_MCP_ENROLLMENT,
            REMOTE_MCP_OIDC_CLIENT_SECRET,
            REMOTE_MCP_STORAGE_KEY,
            REMOTE_MCP_SIGNING_KEY,
            REMOTE_MCP_AUTHORITY_ANCHOR_KEY,
        ):
            try:
                self.store.get_remote_key(name, profile=self.bootstrap.profile_id)
            except SecretUnavailableError:
                raise
            except SecretNotFoundError:
                continue
            raise ValueError

    async def prepare_node(self, session: NodeSession) -> str:
        """Record verified enrollment before returning so setup can resume after exit."""
        try:
            async with async_profile_config_transaction(self.directory) as transaction:
                if transaction.read() != self._original:
                    raise ValueError
                self._candidate()
                self._require_unused_store()
                with ProfileOwnership(
                    self.bootstrap.state_dir, profile_dir=self.directory
                ) as owner:
                    ingress = verified_recipe(owner, self.bootstrap).ingress
                    node_id = await install_private(owner, ingress, session)
                    if transaction.read() != self._original:
                        raise ValueError
                    self._candidate()
                # The daemon and its socket must be gone before opening a journal.
                # Keep the configuration transaction and recheck the saved node
                # under the new ownership before writing any identity state.
                with self._new_identity(node_id) as (owner, prepared):
                    prepare_enrolled_identity(
                        prepared,
                        owner,
                        verified_recipe(owner, self.bootstrap),
                        self.store,
                        new_node_id=node_id,
                    )
                return node_id
        except Exception:
            raise IdentitySetupError(_ERROR) from None

    def _new_identity(
        self, node_id: str
    ) -> AbstractContextManager[tuple[ProfileOwnership, PreparedIdentitySetup]]:
        def preflight(owner: ProfileOwnership) -> None:
            self._require_unused_store()
            ingress = verified_recipe(owner, self.bootstrap).ingress
            verify_saved_node_state(
                ingress.node,
                owner,
                expected_node_id=node_id,
                expected_config=ingress.expected_private_bootstrap_config(),
            )

        return create_identity_setup(
            bootstrap=self.bootstrap,
            owner_id=self.owner_spec.owner_id,
            client_id=self.client_id,
            preflight=preflight,
        )

    async def provision(self, *, new_node_id: str | None = None) -> None:
        """Configure the private provider or resume its journal without publication."""
        try:
            async with async_profile_config_transaction(self.directory) as transaction:
                if transaction.read() != self._original:
                    raise ValueError
                _, config = self._candidate()

                fresh = False
                if new_node_id is not None:
                    try:
                        self.store.get_remote_key(
                            REMOTE_MCP_ENROLLMENT, profile=self.bootstrap.profile_id
                        )
                    except SecretUnavailableError:
                        raise
                    except SecretNotFoundError:
                        fresh = True
                lifetime = (
                    self._new_identity(new_node_id)
                    if fresh and new_node_id is not None
                    else resume_identity_setup(bootstrap=self.bootstrap)
                )
                with lifetime as (owner, prepared):
                    if not fresh and new_node_id is not None:
                        prepared.journal.require_unprovisioned(owner)
                        if (
                            load_enrollment(self.store, prepared.journal).node_id
                            != new_node_id
                        ):
                            raise ValueError
                    await provision_enrolled_identity(
                        prepared,
                        owner,
                        verified_recipe(owner, self.bootstrap),
                        store=self.store,
                        owner_spec=self.owner_spec,
                        config=config,
                        new_node_id=new_node_id if fresh else None,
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

    async def register_passkey(
        self, session: NodeSession, browser: Browser = open_passkey
    ) -> PrivateSetupResult:
        """Open the one-use link privately, only on explicit first enrollment."""
        return await self._verify(None, registration=(session, browser))

    async def publish(
        self, session: NodeSession, *, profile: str, address: str
    ) -> None:
        """Called only by the trusted owner session after exact publication review."""
        if (
            profile != self.bootstrap.profile_id
            or address != self.bootstrap.resource_url
        ):
            raise IdentitySetupError(_ERROR)
        await self._verify(None, publication=session)

    async def _verify(
        self,
        launch: EnrollmentLauncher | None,
        *,
        registration: tuple[NodeSession, Browser] | None = None,
        publication: NodeSession | None = None,
    ) -> PrivateSetupResult:
        try:
            async with async_profile_config_transaction(self.directory) as transaction:
                if transaction.read() != self._original:
                    raise ValueError
                candidate, config = self._candidate()
                deployment = self.bootstrap.finalize(
                    owner_subject=self.owner_spec.owner_id
                )
                existing = False
                if publication is not None and candidate == self._original:
                    # A prefilled disabled profile need not have finished setup.
                    try:
                        deployment.get_secret(
                            self.store, REMOTE_MCP_AUTHORITY_ANCHOR_KEY
                        )
                    except SecretUnavailableError:
                        raise
                    except SecretNotFoundError:
                        pass
                    else:
                        existing = True
                with resume_identity_setup(
                    bootstrap=self.bootstrap, existing_authority=existing
                ) as (
                    owner,
                    prepared,
                ):
                    if existing:
                        prior = await RemoteStateStore.open(
                            deployment,
                            self.store,
                            max_size_bytes=config.max_auth_storage_bytes,
                        )
                        await prior.close()
                    credential = load_remote_oidc_credential(
                        self.store,
                        profile=self.bootstrap.profile_id,
                        expected_client_id=self.client_id,
                    )
                    receipt = IdentitySetupReceipt(
                        self.owner_spec.owner_id, self.client_id, credential.secret_id
                    )
                    recipe = verified_recipe(owner, self.bootstrap)
                    enrollment = load_enrollment(self.store, prepared.journal)
                    if registration is not None:
                        session, browser = registration

                        @asynccontextmanager
                        async def open_private(link: SecretStr) -> AsyncGenerator[None]:
                            ingress = recipe.ingress
                            verify_saved_node_state(
                                ingress.node,
                                owner,
                                expected_node_id=enrollment.node_id,
                                expected_config=ingress.expected_private_bootstrap_config(),
                            )
                            async with session(owner, ingress) as node:
                                await check_node(node, ingress, enrollment.node_id)
                                prepared.require_owned_lifetime(owner)
                                if transaction.read() != self._original or not browser(
                                    link
                                ):
                                    raise ValueError
                                yield
                                await check_node(node, ingress, enrollment.node_id)

                        launch = BrowserEnrollment(open_private)
                    proof = await provision_enrolled_identity(
                        prepared,
                        owner,
                        recipe,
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
                        SetupJournal.open(
                            bootstrap=self.bootstrap,
                            ownership=owner,
                            existing_authority=existing,
                        )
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
                    if load_enrollment(self.store, prepared.journal) != enrollment:
                        raise ValueError
                    if launch is not None:
                        return PrivateSetupResult(proof.credential_count)
                    if candidate != self._original:
                        transaction.replace(candidate)
                    settings = MoneyBinSettings(profile=self.bootstrap.profile_id)
                    transaction.require_profile(settings.profile_dir)
                    if transaction.read() != candidate or settings.mcp.remote != config:
                        raise ValueError
                    if not existing:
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
                    if publication is not None:
                        enabled = deepcopy(candidate)
                        remote = cast(dict[str, Any], enabled["mcp"])["remote"]
                        remote["enabled"] = True
                        expected = config.model_copy(update={"enabled": True})
                        profile = deployment.profile_id
                        if (
                            profile_settings_with_yaml(profile, enabled).mcp.remote
                            != expected
                        ):
                            raise ValueError
                        async with install_public(
                            owner,
                            verified_recipe(owner, deployment).ingress,
                            publication,
                            enrollment.node_id,
                        ):
                            owner.require_cleanup_ownership()
                            if (
                                transaction.read() != candidate
                                or self._candidate() != (candidate, config)
                                or load_enrollment(self.store, prepared.journal)
                                != enrollment
                                or load_remote_oidc_credential(
                                    self.store,
                                    profile=profile,
                                    expected_client_id=self.client_id,
                                )
                                != credential
                            ):
                                raise ValueError
                            check = await RemoteStateStore.open(
                                deployment,
                                self.store,
                                max_size_bytes=config.max_auth_storage_bytes,
                            )
                            await check.close()
                            if (
                                profile_settings_with_yaml(profile, enabled).mcp.remote
                                != expected
                            ):
                                raise ValueError
                            try:
                                transaction.replace(enabled)
                                settings = MoneyBinSettings(profile=profile)
                                transaction.require_profile(settings.profile_dir)
                                if (
                                    transaction.read() != enabled
                                    or settings.mcp.remote != expected
                                ):
                                    raise ValueError
                            except Exception:
                                # Directory sync may fail after the atomic rename.
                                # Never overwrite an intervening profile edit.
                                if transaction.read() == enabled:
                                    transaction.replace(candidate)
                                raise
            return PrivateSetupResult(proof.credential_count)
        except Exception:
            raise IdentitySetupError(_ERROR) from None
