"""Connection evidence and guided preparation for one setup attempt."""

import secrets
from collections.abc import Callable, Coroutine
from contextlib import AbstractContextManager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from typing import Any, Literal, Protocol

from pydantic import JsonValue

from moneybin.config import validate_remote_url
from moneybin.privacy.authorization import (
    DisclosureDeniedError,
    VerifiedConnection,
    authorize_disclosure,
)
from moneybin.privacy.disclosure import remote_host_for_recipient_name
from moneybin.privacy.taxonomy import DataClass
from moneybin.services.assistant_setup.models import Assistant, LaunchContext
from moneybin.services.remote_access.models import (
    FINANCIAL_CLASSES,
    FINANCIAL_OPERATIONS,
    FINANCIAL_PURPOSE,
    REPORT_CLASSES,
    REPORT_OPERATIONS,
    GrantApproval,
)
from moneybin.services.remote_access.review import (
    ConnectionReview,
    DecisionStatus,
    DecisionUnconfirmedError,
    ReviewTerms,
    ReviewUnavailableError,
)
from moneybin.temporal import parse_utc

ConnectionPhase = Literal[
    "pending",
    "waiting_for_runtime",
    "waiting_for_connection",
    "ambiguous",
    "connection_observed",
    "blocked",
    "prepare_identity",
    "waiting_for_passkey",
    "review_publication",
    "ready_to_pair",
    "pairing_pending",
    "review_access",
    "decision_unconfirmed",
    "review_unlock",
    "unlock_confirmed",
    "verification_pending",
    "verified",
    "unlock_expired",
    "approval_expired",
    "completed",
]
Result = Literal["pass", "blocked", "unknown"]


@dataclass(frozen=True)
class ConnectionAttempt:
    """Private correlation independent of the browser's session ID."""

    profile: str
    assistant: Assistant
    launch_context: LaunchContext
    attempt: str = field(default_factory=lambda: secrets.token_urlsafe(32), repr=False)

    @property
    def expected_host(self) -> str:
        """Use the same verified host for the catalog and the pairing receipt."""
        return "claude-ai" if self.assistant == "claude" else "chatgpt"


@dataclass(frozen=True)
class ObservedConnection:
    """Evidence supplied by the checker, never by the browser."""

    binding: ConnectionAttempt
    generation: str = field(repr=False)
    connection_id: str = field(repr=False)
    approved: bool = False
    revoked: bool = False
    expired: bool = False
    recipient: VerifiedConnection | None = field(default=None, repr=False)


@dataclass(frozen=True)
class ClientProbe:
    """Authenticated, nonfinancial client activity and current permission readback."""

    connection: ObservedConnection = field(repr=False)
    observed_at: datetime
    approval: GrantApproval | None = field(repr=False)
    standing_consent: bool


@dataclass(frozen=True)
class ConnectionEvidence:
    """A single observation of the runtime and its connection catalog."""

    binding: ConnectionAttempt
    generation: str | None = field(repr=False)
    available: bool
    locked: bool | None
    connections: tuple[ObservedConnection, ...] = ()
    resource_url: str | None = None
    unlock_expires_at: datetime | None = None
    session_bound: bool = False


ConnectionCheck = Callable[[ConnectionAttempt], Coroutine[Any, Any, ConnectionEvidence]]


@dataclass(frozen=True)
class Readiness:
    """Only the verified public address and bounded observations reach the tab."""

    address: str
    profile: Result
    helpers: Result
    storage: Result
    owner: Result
    communication: Result
    identity: bool
    passkey: bool
    published: bool

    def phase(self) -> ConnectionPhase:
        """An identity receipt alone never proves passkey enrollment."""
        validate_remote_url(self.address)
        checks = (
            self.profile,
            self.helpers,
            self.storage,
            self.owner,
            self.communication,
        )
        if any(check != "pass" for check in checks):
            return "blocked"
        if not self.identity:
            return "prepare_identity"
        if not self.passkey:
            return "waiting_for_passkey"
        if not self.published:
            return "review_publication"
        return "waiting_for_runtime"


@dataclass(frozen=True)
class Preflight:
    """The configuration revision remains private even when the address is stable."""

    binding: ConnectionAttempt
    config_revision: str = field(repr=False)
    readiness: Readiness
    unlock_lease_seconds: int


class GuidedSetup(Protocol):
    """Injected offline dependencies. The installed launcher supplies none."""

    async def inspect(self, binding: ConnectionAttempt) -> Preflight:
        """Read current prerequisites and configuration together."""
        ...

    def ownership(self, binding: ConnectionAttempt) -> AbstractContextManager[None]:
        """Scope provisioning ownership to one reviewed change."""
        ...

    async def prepare(self, binding: ConnectionAttempt) -> None:
        """Prepare private identity without certifying enrollment."""
        ...

    async def publish(self, binding: ConnectionAttempt, address: str) -> None:
        """Simulate publication of the exact reviewed address."""
        ...

    async def runtime(self, binding: ConnectionAttempt) -> ConnectionEvidence:
        """Observe a separately owned runtime."""
        ...

    async def begin_pairing(self, *, attempt: str, generation: str, origin: str) -> str:
        """Issue one proof bound to the browser origin."""
        ...

    async def cancel_pairing(self, *, attempt: str, generation: str) -> None:
        """Abandon only the initiating worker's attempt."""
        ...

    async def from_pairing(
        self, *, attempt: str, generation: str, expected_host: str, expires_at: datetime
    ) -> ConnectionReview | None:
        """Mirror ConnectionReview.from_pairing with the deployment already bound."""
        ...

    async def resume(self, *, expected_generation: str) -> dict[str, JsonValue]:
        """Resume the current Mac session only on an explicit local request."""
        ...

    async def unlock(
        self, duration_seconds: float, *, expected_generation: str
    ) -> dict[str, JsonValue]:
        """Return the worker's acknowledgement of a single lease."""
        ...

    async def verify(self, current: ObservedConnection) -> ClientProbe | None:
        """Read the last client probe and current gates without fetching rows."""
        ...


class StalePreflightError(ValueError):
    """The reviewed configuration changed before the owner acted."""


class GuidedStepError(ValueError):
    """The requested operation is unavailable at this step."""


class AmbiguousPairingError(GuidedStepError):
    """A second matching connection invalidates the attempt permanently."""


@dataclass(frozen=True)
class ConnectionSummary:
    """Only these fields may appear in a page. IDs expire at the next check."""

    approved: bool
    revoked: bool
    expired: bool
    id: str = field(default_factory=lambda: secrets.token_urlsafe(24))


@dataclass(frozen=True)
class ConnectionSession:
    """Only a verified simulation can finish after a fresh check."""

    binding: ConnectionAttempt
    id: str = field(default_factory=lambda: secrets.token_urlsafe(24))
    revision: int = 1
    phase: ConnectionPhase = "pending"
    generation: str | None = field(default=None, repr=False)
    available: bool = False
    locked: bool | None = None
    connections: tuple[ConnectionSummary, ...] = ()
    active_connection: ObservedConnection | None = field(default=None, repr=False)
    preflight: Preflight | None = None
    review: ConnectionReview | None = field(default=None, repr=False)
    terms: ReviewTerms | None = None
    decision_status: DecisionStatus | None = None
    choice: Literal["allow", "decline"] | None = None
    unlocked_at: datetime | None = None
    unlock_expires_at: datetime | None = None
    session_bound: bool = False
    verified_at: datetime | None = None

    async def _inspect(self, setup: GuidedSetup) -> Preflight:
        current = await setup.inspect(self.binding)
        if current.binding != self.binding or not current.config_revision:
            raise ValueError("Unbound setup evidence.")
        return current

    async def prepare(
        self,
        setup: GuidedSetup,
        *,
        publication: tuple[str, str] | None,
        check_active: Callable[[], None],
    ) -> "ConnectionSession":
        """Revalidate the reviewed intent under ownership. Release before waiting."""
        if self.preflight is None:
            raise GuidedStepError
        address = self.preflight.readiness.address
        if publication is None:
            if self.phase != "prepare_identity":
                raise GuidedStepError
        elif self.phase != "review_publication" or publication != (
            self.binding.profile,
            address,
        ):
            raise GuidedStepError
        with setup.ownership(self.binding):
            if await self._inspect(setup) != self.preflight:
                raise StalePreflightError
            check_active()
            if publication is None:
                await setup.prepare(self.binding)
            else:
                await setup.publish(self.binding, address)
            current = await self._inspect(setup)
            if current.readiness.address != address:
                raise StalePreflightError
        return replace(
            self,
            revision=self.revision + 1,
            preflight=current,
            phase=current.readiness.phase(),
        )

    async def inspect(self, setup: GuidedSetup) -> "ConnectionSession":
        """Check the separate runtime only after publication has been verified."""
        current = await self._inspect(setup)
        phase = current.readiness.phase()
        if self.phase == "pairing_pending" and self.preflight != current:
            raise StalePreflightError
        if phase != "waiting_for_runtime":
            return ConnectionSession(
                self.binding, self.id, self.revision + 1, phase, preflight=current
            )
        runtime = await setup.runtime(self.binding)
        if runtime.available and runtime.resource_url != current.readiness.address:
            raise StalePreflightError
        observed = self.checked(runtime)
        if self.phase == "pairing_pending":
            if not observed.available or observed.generation != self.generation:
                raise StalePreflightError
            phase = "pairing_pending"
        elif observed.available:
            phase = "ready_to_pair"
        if observed.phase == "ambiguous":
            phase = "ambiguous"
        return replace(observed, preflight=current, phase=phase)

    async def pairing_target(self, setup: GuidedSetup) -> tuple[str, str]:
        """Bind pairing to the reviewed configuration and current worker."""
        if self.phase != "ready_to_pair" or self.generation is None:
            raise GuidedStepError
        checked = await self.inspect(setup)
        if checked.phase == "ambiguous":
            raise AmbiguousPairingError
        if (
            checked.preflight != self.preflight
            or checked.phase != self.phase
            or checked.generation != self.generation
        ):
            raise StalePreflightError
        return self.binding.attempt, self.generation

    async def receive_review(
        self, setup: GuidedSetup, expires_at: datetime, check_active: Callable[[], None]
    ) -> "ConnectionSession":
        """Only a receipt from this exchange can identify the recipient."""
        if self.phase != "pairing_pending" or self.generation is None:
            raise GuidedStepError
        expected = self.binding.expected_host
        check_active()
        review = await setup.from_pairing(
            attempt=self.binding.attempt,
            generation=self.generation,
            expected_host=expected,
            expires_at=expires_at,
        )
        if review is None:
            return self
        try:
            check_active()
            # OAuth can finish between the initial catalog read and receipt pickup.
            runtime = await setup.runtime(self.binding)
            observed = self.checked(runtime)
            current = observed.active_connection
            check_active()
            if (
                current is None
                or current.recipient is None
                or runtime.generation != self.generation
                or self.preflight is None
                or runtime.resource_url != self.preflight.readiness.address
                or not review.matches_recipient(current.recipient)
            ):
                raise ReviewUnavailableError
            terms = await review.review()
            check_active()
            host = remote_host_for_recipient_name(expected)
            now = datetime.now(UTC)
            decline_end = terms.decline_expires_at or terms.expires_at
            reports = terms.operations == REPORT_OPERATIONS and (
                terms.expires_at is not None or terms.classes == REPORT_CLASSES
            )
            financial = (
                terms.operations == FINANCIAL_OPERATIONS
                and terms.classes == FINANCIAL_CLASSES
                and terms.purpose == FINANCIAL_PURPOSE
                and terms.expires_at is None
            )
            if (
                host is None
                or terms.recipient != host.display_name
                or terms.profile != self.binding.profile
                or not (reports or financial)
                or (terms.expires_at is not None and now >= terms.expires_at)
                or decline_end is None
                or now >= min(terms.review_expires_at, decline_end)
            ):
                raise ReviewUnavailableError
            return replace(
                observed,
                revision=self.revision,
                phase="review_access",
                review=review,
                terms=terms,
            )
        except BaseException:
            review.close()
            raise

    @property
    def approval_expires_at(self) -> datetime | None:
        """Decline always has a deadline, even when Allow would be remembered."""
        if not self.terms or not self.choice:
            return None
        if self.choice == "decline":
            return self.terms.decline_expires_at or self.terms.expires_at
        return self.terms.expires_at

    async def _revalidate(self, setup: GuidedSetup) -> "ConnectionSession":
        if self.generation is None or self.preflight != await self._inspect(setup):
            raise ReviewUnavailableError
        runtime = await setup.runtime(self.binding)
        observed = self.checked(runtime)
        current = observed.active_connection
        if (
            current is None
            or runtime.generation != self.generation
            or self.preflight is None
            or runtime.resource_url != self.preflight.readiness.address
            or (
                self.active_connection is not None
                and (
                    current.connection_id != self.active_connection.connection_id
                    or current.recipient != self.active_connection.recipient
                )
            )
            or (
                self.unlocked_at is not None
                and (
                    runtime.locked is not False
                    or runtime.session_bound is not self.session_bound
                    or runtime.unlock_expires_at != self.unlock_expires_at
                )
            )
            or self.terms is None
            or (
                self.approval_expires_at is not None
                and datetime.now(UTC) >= self.approval_expires_at
            )
        ):
            raise ReviewUnavailableError
        return observed

    async def decide(
        self,
        setup: GuidedSetup,
        revision: str,
        choice: Literal["allow", "decline"],
        check_active: Callable[[], None],
    ) -> "ConnectionSession":
        """Never infer approval from a partial write."""
        if self.phase != "review_access" or not self.review or not self.terms:
            raise GuidedStepError
        if revision != self.terms.revision:
            raise ReviewUnavailableError
        observed = await self._revalidate(setup)
        expiry = replace(self, choice=choice).approval_expires_at
        now = datetime.now(UTC)
        if now >= self.terms.review_expires_at or (
            expiry is not None and now >= expiry
        ):
            raise ReviewUnavailableError
        check_active()
        try:
            await self.review.decide(
                attempt=self.binding.attempt, revision=revision, choice=choice
            )
        except DecisionUnconfirmedError:
            return replace(observed, phase="decision_unconfirmed")
        return replace(
            observed.with_approval(True),
            phase="review_unlock",
            review=None,
            choice=choice,
        )

    def with_approval(self, approved: bool) -> "ConnectionSession":
        """Keep the sole active summary in sync with the review's readback."""
        if self.active_connection is None:
            raise ReviewUnavailableError
        return replace(
            self,
            active_connection=replace(self.active_connection, approved=approved),
            connections=tuple(
                ConnectionSummary(
                    row.approved if row.revoked or row.expired else approved,
                    row.revoked,
                    row.expired,
                )
                for row in self.connections
            ),
        )

    async def unlock(
        self,
        setup: GuidedSetup,
        duration: int | Literal["session"],
        check_active: Callable[[], None],
    ) -> "ConnectionSession":
        """Require an explicit, generation-bound acknowledgement before advancing."""
        if (
            self.phase != "review_unlock"
            or not self.preflight
            or (
                duration != "session"
                and not 0 < duration <= self.preflight.unlock_lease_seconds
            )
        ):
            raise GuidedStepError
        observed = await self._revalidate(setup)
        if not observed.active_connection or not observed.active_connection.approved:
            raise ReviewUnavailableError
        generation = observed.active_connection.generation
        check_active()
        if duration == "session":
            ack = await setup.resume(expected_generation=generation)
        else:
            ack = await setup.unlock(duration, expected_generation=generation)
        expiry = ack.get("expires_at")
        if (
            ack.get("generation") != generation
            or ack.get("available") is not True
            or ack.get("locked") is not False
            or "expires_at" not in ack
        ):
            raise ReviewUnavailableError
        now = datetime.now(UTC)
        if duration == "session":
            if ack.get("session_bound") is not True or expiry is not None:
                raise ReviewUnavailableError
            end = None
        else:
            if (
                not isinstance(expiry, str)
                or ack.get("session_bound", False) is not False
            ):
                raise ReviewUnavailableError
            end = parse_utc(expiry)
            if not now < end <= now + timedelta(seconds=duration):
                raise ReviewUnavailableError
        return replace(
            observed,
            phase="unlock_confirmed",
            locked=False,
            unlocked_at=now,
            unlock_expires_at=end,
            session_bound=duration == "session",
        )

    def current(self) -> "ConnectionSession":
        """Expire the observation once per deadline, even on a read."""
        if not self.choice or not self.terms:
            return self
        now = datetime.now(UTC)
        expiry = self.approval_expires_at
        approval_expired = expiry is not None and now >= expiry
        phase: ConnectionPhase
        if self.unlock_expires_at and now >= self.unlock_expires_at:
            phase = "unlock_expired"
        elif approval_expired:
            phase = "approval_expired"
        else:
            return self
        if self.phase == phase and not (approval_expired and self.active_connection):
            return self
        rows = self.connections
        if approval_expired:
            rows = tuple(
                row
                if row.expired or row.revoked
                else replace(row, approved=False, expired=True)
                for row in rows
            )
        return replace(
            self,
            revision=self.revision + 1,
            phase=phase,
            active_connection=None if approval_expired else self.active_connection,
            connections=rows,
            locked=None if phase == "unlock_expired" else self.locked,
            verified_at=None,
        )

    async def verify(self, setup: GuidedSetup, *, finish: bool) -> "ConnectionSession":
        """Observe client activity after unlock, then recheck the same runtime."""
        if (
            self.phase not in ("unlock_confirmed", "verification_pending", "verified")
            or (finish and self.phase != "verified")
            or not self.active_connection
            or not self.unlocked_at
            or not self.terms
            or self.choice not in ("allow", "decline")
        ):
            raise GuidedStepError
        probe = await setup.verify(self.active_connection)
        observed = await self._revalidate(setup)
        current = observed.active_connection
        if current is None or not current.approved:
            raise ReviewUnavailableError
        pending = replace(observed, phase="verification_pending", verified_at=None)
        now = datetime.now(UTC)
        if (
            not probe
            or probe.connection != current
            or not current.recipient
            or current.recipient.connection_id != current.connection_id
            or not self.preflight
            or current.recipient.resource != self.preflight.readiness.address
            or probe.observed_at.tzinfo is None
            or not self.unlocked_at <= probe.observed_at <= now
            or not probe.approval
            or probe.approval.operations
            != frozenset(self.terms.operations_for(self.choice))
            or probe.approval.expires_at != self.approval_expires_at
            or probe.approval.remembered is not (self.approval_expires_at is None)
            or (self.choice == "allow" and not probe.standing_consent)
        ):
            return pending.current()
        classes = frozenset(
            self.terms.classes if self.choice == "allow" else (DataClass.AGGREGATE,)
        )
        if probe.approval.classes != classes:
            return pending.current()
        try:
            authorize_disclosure(
                current.recipient,
                classes,
                self.terms.purpose_for(self.choice),
                now,
                approval=probe.approval,
            )
        except DisclosureDeniedError:
            return pending.current()
        return replace(
            observed,
            phase="completed" if finish else "verified",
            verified_at=probe.observed_at,
        ).current()

    def checked(self, evidence: ConnectionEvidence) -> "ConnectionSession":
        """Replace the entire observation, dropping unrelated and stale rows."""
        if evidence.binding != self.binding or (
            evidence.available and not evidence.generation
        ):
            raise ValueError("Unbound connection evidence.")
        matches = tuple(
            item
            for item in evidence.connections
            if evidence.available
            and item.binding == self.binding
            and item.generation == evidence.generation
        )
        active = [item for item in matches if not item.revoked and not item.expired]
        phase: ConnectionPhase
        if not evidence.available:
            phase = "waiting_for_runtime"
        elif not active:
            phase = "waiting_for_connection"
        elif len(active) == 1:
            phase = "connection_observed"
        else:
            phase = "ambiguous"
        return replace(
            self,
            revision=self.revision + 1,
            phase=phase,
            generation=evidence.generation,
            available=evidence.available,
            locked=evidence.locked if evidence.available else None,
            active_connection=active[0] if len(active) == 1 else None,
            connections=tuple(
                ConnectionSummary(item.approved, item.revoked, item.expired)
                for item in matches
            ),
        )
