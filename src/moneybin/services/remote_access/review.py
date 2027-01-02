"""One owner-browser review, retained by the trusted launcher for one attempt."""

import asyncio
import secrets
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Self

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
from moneybin.services.remote_access.control import (
    CONTROL_DEADLINE_SECONDS,
    LocalControlError,
    valid_pairing_value,
)
from moneybin.services.remote_access.control_client import RemoteOperatorClient
from moneybin.services.remote_access.launch_gate import persisted_disabled
from moneybin.services.remote_access.models import (
    FINANCIAL_CLASSES,
    FINANCIAL_OPERATIONS,
    FINANCIAL_PURPOSE,
    REPORT_CLASSES,
    REPORT_OPERATIONS,
    REPORT_PURPOSE,
    ConnectionSummary,
    GrantApproval,
    ProfileDeployment,
)


class ReviewUnavailableError(RuntimeError):
    """The owner must start a fresh review."""


class DecisionUnconfirmedError(RuntimeError):
    """A write was attempted. Inspect both stores before any recovery."""


def _now() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class DecisionStatus:
    """Current observations only. They never authorize a retry or unlock."""

    connection_approved: bool
    standing_consent: bool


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
    expires_at: datetime | None
    review_expires_at: datetime
    decline_expires_at: datetime | None = None

    def operations_for(self, choice: str) -> tuple[str, ...]:
        """Decline never inherits the write operations shown for Allow."""
        return self.operations if choice == "allow" else REPORT_OPERATIONS

    def purpose_for(self, choice: str) -> str:
        """Bind disclosure to the purpose actually authorized."""
        return self.purpose if choice == "allow" else REPORT_PURPOSE


class ConnectionReview:
    """Keep one server-side instance per correlated OAuth result, never per POST."""

    @classmethod
    async def from_pairing(
        cls,
        *,
        deployment: ProfileDeployment,
        attempt: str,
        generation: str,
        expected_host: str,
        expires_at: datetime,
        financial_changes: bool = False,
    ) -> Self | None:
        """Consume the launcher's one-use receipt. Only a pending login returns None."""
        if (
            not valid_pairing_value(attempt)
            or expected_host not in ("claude-ai", "chatgpt")
            or expires_at.tzinfo is None
            or expires_at <= _now()
        ):
            raise ReviewUnavailableError
        try:
            connection = await RemoteOperatorClient(deployment).take_review_connection(
                attempt=attempt, generation=generation
            )
        except (LocalControlError, ValueError):
            raise ReviewUnavailableError from None
        if connection is None:
            if expires_at <= _now():
                raise ReviewUnavailableError
            return None
        return cls(
            deployment=deployment,
            attempt=attempt,
            generation=generation,
            expected_host=expected_host,
            expires_at=expires_at,
            connection=connection,
            financial_changes=financial_changes,
        )

    def __init__(
        self,
        *,
        deployment: ProfileDeployment,
        attempt: str,
        generation: str,
        connection: VerifiedConnection,
        expected_host: str,
        expires_at: datetime,
        financial_changes: bool = False,
    ) -> None:
        """Accept only the launcher's trusted attempt and OAuth identity."""
        if (
            not attempt.strip()
            or not generation
            or expected_host not in ("claude-ai", "chatgpt")
            or connection.issuer != deployment.identity_issuer
            or connection.subject != deployment.owner_subject
            or connection.resource != deployment.resource_url
            or expires_at.tzinfo is None
            or expires_at <= _now()
        ):
            raise ReviewUnavailableError
        self._deployment = deployment
        self._financial_changes = financial_changes is True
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
        self._uncertain: GrantApproval | None = None

    def matches_recipient(self, recipient: VerifiedConnection) -> bool:
        """Compare the catalog observation with this exchange's private receipt."""
        return recipient == self._connection

    def close(self) -> None:
        """Cancel without changing profile, connection or standing consent."""
        self._closed = True
        self._uncertain = None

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

    async def _current_connection(self) -> ConnectionSummary:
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
        if match.verified_host != self._expected_host or match.revoked or match.expired:
            raise ReviewUnavailableError
        status = await self._operator.status()
        if (
            status.get("ready") is not True
            or status.get("available") is not True
            or status.get("generation") != self._generation
        ):
            raise ReviewUnavailableError
        self._check_settings()
        return match

    async def _verify(
        self, *, grant_id: str | None = None, approval: GrantApproval | None = None
    ) -> None:
        match = await self._current_connection()
        if match.grant_id != grant_id or match.approval != approval:
            raise ReviewUnavailableError

    async def inspect_decision(self) -> DecisionStatus:
        """Read both stores after an uncertain write without repeating the choice."""
        self._check()
        expected = self._uncertain
        if self._busy or expected is None:
            raise ReviewUnavailableError
        async with async_profile_config_transaction(
            self._settings.profile_dir
        ) as transaction:
            if persisted_disabled(transaction.read()):
                raise ReviewUnavailableError
            match = await self._current_connection()
            if (match.grant_id is None) != (match.approval is None) or (
                match.approval is not None and match.approval != expected
            ):
                raise ReviewUnavailableError
            standing = await self._ledger()
            if await self._current_connection() != match:
                raise ReviewUnavailableError
            return DecisionStatus(match.approval is not None, standing is not None)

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
        if self._busy or self._uncertain is not None:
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
                purpose=FINANCIAL_PURPOSE
                if self._financial_changes
                else REPORT_PURPOSE,
                operations=FINANCIAL_OPERATIONS
                if self._financial_changes
                else REPORT_OPERATIONS,
                classes=FINANCIAL_CLASSES
                if self._financial_changes
                else REPORT_CLASSES,
                disclosure=ConsentService.host_statement(host, SHARING_CATEGORY),
                standing_consent=self._standing is not None,
                expires_at=None,
                decline_expires_at=_now()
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
            or self._uncertain is not None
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
                    or _now() >= self._expires_at
                ):
                    raise ReviewUnavailableError
                expires_at = (
                    terms.expires_at
                    if choice == "allow"
                    else terms.decline_expires_at or terms.expires_at
                )
                if (expires_at is None and choice != "allow") or (
                    expires_at is not None and _now() >= expires_at
                ):
                    raise ReviewUnavailableError
                approval = GrantApproval(
                    connection=self._connection,
                    operations=frozenset(terms.operations_for(choice)),
                    classes=frozenset(
                        terms.classes if choice == "allow" else (DataClass.AGGREGATE,)
                    ),
                    purpose=terms.purpose_for(choice),
                    expires_at=expires_at,
                    remembered=expires_at is None,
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
                    self._uncertain = approval
                    raise DecisionUnconfirmedError(
                        "Check connection and sharing status before retrying."
                    ) from None
        finally:
            self._busy = False
            if self._uncertain is None:
                self.close()
