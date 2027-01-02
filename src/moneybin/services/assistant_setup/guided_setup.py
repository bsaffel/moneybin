"""Pair and verify one assistant against a selected profile deployment."""

from collections.abc import Awaitable, Callable, Generator
from contextlib import contextmanager
from datetime import datetime
from hashlib import sha256
from typing import Protocol

from moneybin.config import MoneyBinSettings, get_base_dir
from moneybin.privacy.authorization import VerifiedConnection
from moneybin.services.assistant_setup.connection import (
    ClientProbe,
    ConnectionAttempt,
    ConnectionEvidence,
    ConnectionPhase,
    GuidedStepError,
    ObservedConnection,
    Preflight,
    Readiness,
    StalePreflightError,
)
from moneybin.services.profile_config import (
    canonical_profile_directory,
    read_profile_config,
)
from moneybin.services.profile_service import ProfileService
from moneybin.services.remote_access.control import ClientActivity, LocalControlError
from moneybin.services.remote_access.control_client import RemoteOperatorClient
from moneybin.services.remote_access.launch_gate import persisted_disabled
from moneybin.services.remote_access.models import ProfileDeployment
from moneybin.services.remote_access.review import (
    ConnectionReview,
    ReviewUnavailableError,
)
from moneybin.temporal import parse_utc
from moneybin.utils.user_config import normalize_profile_name


class ActivityReader(Protocol):
    """The operator's unbound activity method, supplied explicitly by the launcher."""

    async def __call__(
        self,
        client: RemoteOperatorClient,
        connection: VerifiedConnection,
        /,
        *,
        expected_generation: str,
    ) -> ClientActivity | None:
        """Read authenticated activity for this recipient and worker."""
        ...


class DeploymentSetup:
    """Bind pairing and activity to one deployment without startup authority."""

    def __init__(
        self,
        deployment: ProfileDeployment,
        *,
        readiness: Callable[[ProfileDeployment], Awaitable[Readiness]],
        activity: ActivityReader,
        financial_changes: bool = False,
    ) -> None:
        """Bind every control operation to the reviewed deployment."""
        self._deployment = deployment
        self._readiness = readiness
        self._activity = activity
        # Only a launcher that displays persistent changes may request these terms.
        self._financial_changes = financial_changes
        self._operator = RemoteOperatorClient(self._deployment)
        self._binding: ConnectionAttempt | None = None
        self._owned = False
        self.begin_pairing = self._operator.begin_pairing
        self.cancel_pairing = self._operator.cancel_pairing
        self.resume = self._operator.resume
        self.unlock = self._operator.unlock

    def _check_configuration(self, settings: MoneyBinSettings) -> None:
        if not settings.mcp.remote.enabled:
            raise StalePreflightError

    async def inspect(self, binding: ConnectionAttempt) -> Preflight:
        """Pin the reviewed profile, effective settings and independent checks."""
        deployment = self._deployment
        if binding.profile != deployment.profile_id or self._binding not in (
            None,
            binding,
        ):
            raise StalePreflightError
        self._binding = binding
        readiness = await self._readiness(deployment)
        settings = MoneyBinSettings(profile=binding.profile)
        config = settings.mcp.remote
        document = read_profile_config(settings.profile_dir)
        self._check_configuration(settings)
        if (
            readiness.address != deployment.resource_url
            or readiness.published != config.enabled
            or (
                config.enabled
                and (
                    persisted_disabled(document)
                    or config.resource_url != deployment.resource_url
                    or config.identity_issuer != deployment.identity_issuer
                    or config.owner_subject != deployment.owner_subject
                    or config.state_dir != deployment.state_dir
                )
            )
        ):
            raise StalePreflightError
        revision = sha256(
            repr((document, config, settings.database.path)).encode()
        ).hexdigest()
        return Preflight(binding, revision, readiness, config.unlock_lease_seconds)

    @contextmanager
    def ownership(self, binding: ConnectionAttempt) -> Generator[None]:
        """Serialize changes within this launch."""
        if binding != self._binding or self._owned:
            raise GuidedStepError
        self._owned = True
        try:
            yield
        finally:
            self._owned = False

    async def prepare(self, binding: ConnectionAttempt) -> None:
        """An existing deployment cannot be provisioned here."""
        raise GuidedStepError

    async def publish(self, binding: ConnectionAttempt, address: str) -> None:
        """The operator client has no authority to publish."""
        raise GuidedStepError

    async def runtime(self, binding: ConnectionAttempt) -> ConnectionEvidence:
        """Bracket the paged catalog with status checks on the same worker."""
        if binding != self._binding:
            raise StalePreflightError
        unavailable = ConnectionEvidence(binding, None, False, None)
        try:
            status = await self._operator.status()
        except LocalControlError:
            return unavailable
        generation = status.get("generation")
        locked = status.get("locked")
        expiry = status.get("expires_at")
        if (
            status.get("available") is not True
            or status.get("ready") is not True
            or status.get("profile") != binding.profile
            or status.get("resource") != self._deployment.resource_url
            or status.get("issuer") != self._deployment.identity_issuer
            or not isinstance(generation, str)
            or not generation
            or not isinstance(locked, bool)
            or (expiry is not None and not isinstance(expiry, str))
        ):
            return unavailable
        rows: list[ObservedConnection] = []
        cursor = None
        while True:
            page = await self._operator.connections(after=cursor)
            for row in page.items:
                if row.verified_host != binding.expected_host:
                    continue
                rows.append(
                    ObservedConnection(
                        binding,
                        generation,
                        row.connection.connection_id,
                        approved=row.approval is not None
                        and row.grant_id is not None
                        and not row.revoked
                        and not row.expired,
                        revoked=row.revoked,
                        expired=row.expired,
                        recipient=row.connection,
                    )
                )
            if page.next_cursor is None:
                break
            if cursor is not None and page.next_cursor <= cursor:
                raise ReviewUnavailableError
            cursor = page.next_cursor
        if await self._operator.status() != status:
            return unavailable
        return ConnectionEvidence(
            binding,
            generation,
            True,
            locked,
            tuple(rows),
            self._deployment.resource_url,
            None if expiry is None else parse_utc(expiry),
            session_bound=status.get("session_bound") is True,
        )

    async def from_pairing(
        self, *, attempt: str, generation: str, expected_host: str, expires_at: datetime
    ) -> ConnectionReview | None:
        """Only the worker's one-use receipt selects a recipient for approval."""
        return await ConnectionReview.from_pairing(
            deployment=self._deployment,
            attempt=attempt,
            generation=generation,
            expected_host=expected_host,
            financial_changes=self._financial_changes,
            expires_at=expires_at,
        )

    async def verify(self, current: ObservedConnection) -> ClientProbe | None:
        """Ask for authenticated activity, never issue a financial query."""
        if current.binding != self._binding or current.recipient is None:
            raise ReviewUnavailableError
        activity = await self._activity(
            self._operator, current.recipient, expected_generation=current.generation
        )
        if activity is None:
            return None
        return ClientProbe(
            current, activity.observed_at, activity.approval, activity.standing_consent
        )


class _ConfiguredReadiness(Readiness):
    def phase(self) -> ConnectionPhase:
        # Reconnection has no enrollment steps. The adapter checks worker
        # readiness and pairing verifies sign-in, not a saved passkey flag.
        return "waiting_for_runtime"


async def _configured(deployment: ProfileDeployment) -> Readiness:
    if not ProfileService().is_registered(deployment.profile_id):
        raise StalePreflightError
    return _ConfiguredReadiness(
        address=deployment.resource_url,
        profile="pass",
        helpers="unknown",
        storage="unknown",
        owner="unknown",
        communication="unknown",
        identity=True,
        passkey=False,
        published=True,
    )


def configured_setup(profile: str) -> DeploymentSetup:
    """Read the enabled deployment without constructing a native startup request."""
    if normalize_profile_name(profile) != profile:
        raise StalePreflightError
    directory = canonical_profile_directory(get_base_dir() / "profiles" / profile)
    settings = MoneyBinSettings(profile=profile)
    config = settings.mcp.remote
    if (
        settings.profile != profile
        or settings.profile_dir != directory
        or not config.enabled
        or not config.upstream_client_id
        or not settings.database.path.is_absolute()
        or ".." in settings.database.path.parts
    ):
        raise StalePreflightError
    deployment = ProfileDeployment.model_validate({
        "profile_id": profile,
        "resource_url": config.resource_url,
        "identity_issuer": config.identity_issuer,
        "owner_subject": config.owner_subject,
        "state_dir": config.state_dir,
    })
    return DeploymentSetup(
        deployment,
        readiness=_configured,
        activity=RemoteOperatorClient.client_activity,
        financial_changes=True,
    )
