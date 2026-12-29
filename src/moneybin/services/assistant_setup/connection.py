"""Read-only connection evidence for one setup attempt."""

import secrets
from collections.abc import Callable, Coroutine
from dataclasses import dataclass, field, replace
from typing import Any, Literal

from moneybin.services.assistant_setup.models import Assistant, LaunchContext

ConnectionPhase = Literal[
    "pending",
    "waiting_for_runtime",
    "waiting_for_connection",
    "ambiguous",
    "connection_observed",
]


@dataclass(frozen=True)
class ConnectionAttempt:
    """Private correlation independent of the browser's session ID."""

    profile: str
    assistant: Assistant
    launch_context: LaunchContext
    attempt: str = field(default_factory=lambda: secrets.token_urlsafe(32), repr=False)


@dataclass(frozen=True)
class ObservedConnection:
    """Evidence supplied by the checker, never by the browser."""

    binding: ConnectionAttempt
    generation: str = field(repr=False)
    connection_id: str = field(repr=False)
    approved: bool = False
    revoked: bool = False
    expired: bool = False


@dataclass(frozen=True)
class ConnectionEvidence:
    """A single observation of the runtime and its connection catalog."""

    binding: ConnectionAttempt
    generation: str | None = field(repr=False)
    available: bool
    locked: bool | None
    connections: tuple[ObservedConnection, ...] = ()


ConnectionCheck = Callable[[ConnectionAttempt], Coroutine[Any, Any, ConnectionEvidence]]


@dataclass(frozen=True)
class ConnectionSummary:
    """Only these fields may appear in a page. IDs expire at the next check."""

    approved: bool
    revoked: bool
    expired: bool
    id: str = field(default_factory=lambda: secrets.token_urlsafe(24))


@dataclass(frozen=True)
class ConnectionSession:
    """An observation never makes a live session eligible to finish."""

    binding: ConnectionAttempt
    id: str = field(default_factory=lambda: secrets.token_urlsafe(24))
    revision: int = 1
    phase: ConnectionPhase = "pending"
    generation: str | None = field(default=None, repr=False)
    available: bool = False
    locked: bool | None = None
    connections: tuple[ConnectionSummary, ...] = ()

    def checked(self, evidence: ConnectionEvidence) -> "ConnectionSession":
        """Replace the entire observation, dropping unrelated and stale rows."""
        if evidence.binding != self.binding or (
            evidence.available and not evidence.generation
        ):
            raise ValueError("Unbound connection evidence.")
        summaries = tuple(
            ConnectionSummary(item.approved, item.revoked, item.expired)
            for item in evidence.connections
            if evidence.available
            and item.binding == self.binding
            and item.generation == evidence.generation
        )
        active = sum(not item.revoked and not item.expired for item in summaries)
        phase: ConnectionPhase
        if not evidence.available:
            phase = "waiting_for_runtime"
        elif not active:
            phase = "waiting_for_connection"
        elif active == 1:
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
            connections=summaries,
        )
