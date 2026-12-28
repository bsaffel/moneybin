"""One owner-browser review, retained by the trusted launcher for one attempt."""

import asyncio
import secrets
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from moneybin.config import (
    MoneyBinSettings,
    get_base_dir,
    get_current_profile,
    get_settings,
)
from moneybin.database import get_database
from moneybin.privacy.authorization import DISCLOSURE_POLICY_VERSION, VerifiedConnection
from moneybin.privacy.disclosure import (
    REDACTION_POLICY_VERSION,
    remote_host_for_recipient_name,
    terms_version_for,
)
from moneybin.privacy.taxonomy import DataClass
from moneybin.services.consent_service import SHARING_CATEGORY, ConsentService
from moneybin.services.profile_config import async_profile_config_transaction
from moneybin.services.remote_access.control import CONTROL_DEADLINE_SECONDS
from moneybin.services.remote_access.control_client import RemoteOperatorClient
from moneybin.services.remote_access.launch_gate import persisted_disabled
from moneybin.services.remote_access.models import GrantApproval, ProfileDeployment


class ReviewUnavailableError(RuntimeError):
    """The owner must start a fresh review."""


class DecisionUnconfirmedError(RuntimeError):
    """A write was attempted. Inspect both stores before any recovery."""


def _now() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class ReviewTerms:
    """Browser-visible terms. No OAuth identity, authority or credentials."""

    revision: str
    recipient: str
    profile: str
    purpose: str
    operations: tuple[str, ...]
    classes: tuple[DataClass, ...]
    disclosure: str
    standing_consent: bool
    expires_at: datetime
    review_expires_at: datetime


class ConnectionReview:
    """Keep one server-side instance per correlated OAuth result, never per POST."""

    def __init__(
        self,
        *,
        deployment: ProfileDeployment,
        attempt: str,
        generation: str,
        connection: VerifiedConnection,
        expected_host: str,
        expires_at: datetime,
    ) -> None:
        """Accept only the launcher's trusted attempt and OAuth identity."""
        if (
            not attempt.strip()
            or not generation
            or expected_host != "claude-ai"
            or connection.issuer != deployment.identity_issuer
            or connection.subject != deployment.owner_subject
            or connection.resource != deployment.resource_url
            or expires_at.tzinfo is None
            or expires_at <= _now()
        ):
            raise ReviewUnavailableError
        self._deployment = deployment
        self._attempt = attempt
        self._generation = generation
        self._connection = connection
        self._expected_host = expected_host
        self._expires_at = expires_at
        self._operator = RemoteOperatorClient(deployment)
        self._settings = MoneyBinSettings(profile=deployment.profile_id)
        self._terms: ReviewTerms | None = None
        self._standing: str | None = None
        self._closed = False
        self._busy = False

    def close(self) -> None:
        """Cancel without changing profile, connection or standing consent."""
        self._closed = True

    def _check(self) -> None:
        if self._closed or _now() >= self._expires_at:
            raise ReviewUnavailableError

    def _check_settings(self) -> None:
        self._check()
        profile = self._deployment.profile_id
        if get_current_profile(auto_resolve=False) != profile:
            raise ReviewUnavailableError
        for settings in (get_settings(), MoneyBinSettings(profile=profile)):
            remote = settings.mcp.remote
            if (
                settings.profile != profile
                or not remote.enabled
                or remote != self._settings.mcp.remote
                or settings.database.path != self._settings.database.path
                or settings.profile_dir != get_base_dir() / "profiles" / profile
                or any(
                    getattr(remote, key) != getattr(self._deployment, key)
                    for key in (
                        "resource_url",
                        "identity_issuer",
                        "owner_subject",
                        "state_dir",
                    )
                )
            ):
                raise ReviewUnavailableError

    async def _verify(
        self, *, grant_id: str | None = None, approval: GrantApproval | None = None
    ) -> None:
        self._check_settings()
        cursor = None
        while True:
            page = await self._operator.connections(after=cursor)
            match = next(
                (item for item in page.items if item.connection == self._connection),
                None,
            )
            if match is not None:
                break
            if not page.next_cursor or (
                cursor is not None and page.next_cursor <= cursor
            ):
                raise ReviewUnavailableError
            cursor = page.next_cursor
            self._check()
        if (
            match.verified_host != self._expected_host
            or match.grant_id != grant_id
            or match.approval != approval
            or match.revoked
            or match.expired
        ):
            raise ReviewUnavailableError
        status = await self._operator.status()
        if (
            status.get("ready") is not True
            or status.get("available") is not True
            or status.get("generation") != self._generation
        ):
            raise ReviewUnavailableError
        self._check_settings()

    async def _ledger(self, *, record: bool = False) -> str | None:
        """Do not release profile serialization while a cancelled write can finish."""
        job = asyncio.create_task(asyncio.to_thread(self._access_ledger, record=record))
        cancelled = False
        while not job.done():
            try:
                await asyncio.shield(job)
            except asyncio.CancelledError:
                cancelled = True
        result = job.result()
        if cancelled:
            raise asyncio.CancelledError
        self._check()
        return result

    def _access_ledger(self, *, record: bool) -> str | None:
        host = remote_host_for_recipient_name(self._expected_host)
        if host is None:
            raise ReviewUnavailableError
        with get_database(
            read_only=not record,
            require_existing=True,
            migrations="skip",
            max_wait=CONTROL_DEADLINE_SECONDS,
        ) as db:
            self._check()
            if db.path != self._settings.database.path:
                raise ReviewUnavailableError
            service = ConsentService(db)
            current = service.active_host_grant(host=host, category=SHARING_CATEGORY)
            if not record:
                return current.grant_id if current is not None else None
            if current is not None or self._terms is None:
                raise ReviewUnavailableError
            grant, _ = service.grant_host_consent(
                host=host,
                category=SHARING_CATEGORY,
                actor="local.setup",
                approved_via="local_browser",
                grant_prompt=self._terms.disclosure,
            )
            saved = service.active_host_grant(host=host, category=SHARING_CATEGORY)
            if saved is None or saved.grant_id != grant.grant_id:
                raise ReviewUnavailableError
            return saved.grant_id

    async def review(self) -> ReviewTerms:
        """Read the current terms without holding a lock across human interaction."""
        self._check()
        if self._busy:
            raise ReviewUnavailableError
        if self._terms is not None:
            return self._terms
        self._busy = True
        try:
            await self._verify()
            host = remote_host_for_recipient_name(self._expected_host)
            if host is None or not host.display_name:
                raise ReviewUnavailableError
            self._standing = await self._ledger()
            self._versions = (
                terms_version_for(host),
                REDACTION_POLICY_VERSION,
                DISCLOSURE_POLICY_VERSION,
            )
            self._terms = ReviewTerms(
                revision=secrets.token_urlsafe(32),
                recipient=host.display_name,
                profile=self._deployment.profile_id,
                purpose="Read financial reports",
                operations=("reports.read",),
                classes=(
                    DataClass.AGGREGATE,
                    DataClass.BALANCE,
                    DataClass.TXN_AMOUNT,
                    DataClass.INCOME_AMOUNT,
                ),
                disclosure=ConsentService.host_statement(host, SHARING_CATEGORY),
                standing_consent=self._standing is not None,
                expires_at=_now()
                + timedelta(seconds=self._settings.mcp.remote.grant_seconds),
                review_expires_at=self._expires_at,
            )
            return self._terms
        finally:
            self._busy = False

    async def decide(self, *, attempt: str, revision: str, choice: str) -> None:
        """Consume once on the wizard event loop. No implicit lease or renewal."""
        self._check()
        terms = self._terms
        if (
            self._busy
            or terms is None
            or attempt != self._attempt
            or revision != terms.revision
            or choice not in ("allow", "decline")
        ):
            raise ReviewUnavailableError
        self._busy = True
        try:
            async with async_profile_config_transaction(
                self._settings.profile_dir
            ) as transaction:
                if persisted_disabled(transaction.read()):
                    raise ReviewUnavailableError
                await self._verify()
                host = remote_host_for_recipient_name(self._expected_host)
                if (
                    host is None
                    or self._versions
                    != (
                        terms_version_for(host),
                        REDACTION_POLICY_VERSION,
                        DISCLOSURE_POLICY_VERSION,
                    )
                    or ConsentService.host_statement(host, SHARING_CATEGORY)
                    != terms.disclosure
                    or await self._ledger() != self._standing
                    or _now() >= terms.expires_at
                ):
                    raise ReviewUnavailableError
                approval = GrantApproval(
                    connection=self._connection,
                    operations=frozenset(terms.operations),
                    classes=frozenset(
                        terms.classes if choice == "allow" else (DataClass.AGGREGATE,)
                    ),
                    purpose=terms.purpose,
                    expires_at=terms.expires_at,
                    policy_version=DISCLOSURE_POLICY_VERSION,
                )
                try:
                    result = await self._operator.approve(
                        approval,
                        expected_generation=self._generation,
                        require_unapproved=True,
                    )
                    grant_id = result.get("grant_id")
                    if not isinstance(grant_id, str) or not grant_id:
                        raise ReviewUnavailableError
                    await self._verify(grant_id=grant_id, approval=approval)
                    if choice == "allow":
                        if self._standing is None:
                            await self._ledger(record=True)
                            await self._verify(grant_id=grant_id, approval=approval)
                        elif await self._ledger() != self._standing:
                            raise ReviewUnavailableError
                except (Exception, asyncio.CancelledError):
                    raise DecisionUnconfirmedError(
                        "Check connection and sharing status before retrying."
                    ) from None
        finally:
            self.close()
