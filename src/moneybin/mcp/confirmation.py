"""Payload-bound confirmation for high-impact MCP operations."""

from __future__ import annotations

import hashlib
import json
import secrets
import threading
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from fastmcp.server.dependencies import get_context
from fastmcp.server.elicitation import ScalarElicitationType
from pydantic import BaseModel, ConfigDict, Field, JsonValue, NonNegativeInt, StrictBool
from pydantic.dataclasses import dataclass as form

from moneybin import error_codes
from moneybin.config import (
    DEFAULT_CONFIRMATION_TTL_SECONDS,
    MAX_CONFIRMATION_TTL_SECONDS,
    MIN_CONFIRMATION_TTL_SECONDS,
    get_settings,
)
from moneybin.errors import UserError
from moneybin.mcp.direct_input import supports_direct_input
from moneybin.mcp.elicitation import (
    FORM_CONFIG,
    PromptFailure,
    elicit_form,
    explicitly_confirmed,
    record_unavailable,
    supports_elicitation,
)
from moneybin.mcp.remote.context import current_remote_context

if TYPE_CHECKING:
    from fastmcp.server.context import Context

_MAX_EXPIRED_TOKENS = 1024


@form(config=FORM_CONFIG)
class _ConfirmationAnswer(ScalarElicitationType[bool]):
    value: StrictBool = Field(
        title="Confirm high-impact operation",
        description="Select true only after reviewing the exact operation.",
    )


class ConfirmationBinding(BaseModel):
    """Canonical description of the exact mutation a user approves."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    arguments: dict[str, JsonValue]
    resolved_ids: tuple[str, ...]
    actor: str
    profile: str
    authorization_context: str
    operation_kind: str
    blast_radius: dict[str, NonNegativeInt]

    def canonical_bytes(self) -> bytes:
        """Return deterministic JSON bytes for confirmation binding."""
        payload = self.model_dump(mode="json")
        return json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()


@dataclass(frozen=True)
class _Entry:
    digest: bytes
    expires_at: datetime


@dataclass(frozen=True)
class ConfirmationGrant:
    """Immutable proof that one exact binding received confirmation."""

    _digest: bytes

    def verify(self, binding: ConfirmationBinding) -> None:
        """Raise unless ``binding`` exactly matches the confirmed digest."""
        _require_digest(self._digest, binding)


def _binding_digest(binding: ConfirmationBinding) -> bytes:
    return hashlib.sha256(binding.canonical_bytes()).digest()


def _expired() -> UserError:
    return UserError(
        "Confirmation token has expired.",
        code=error_codes.MUTATION_CONFIRMATION_EXPIRED,
    )


def _replayed_or_unknown() -> UserError:
    return UserError(
        "Confirmation token is unknown or already used.",
        code=error_codes.MUTATION_CONFIRMATION_REPLAYED,
    )


def _mismatch() -> UserError:
    return UserError(
        "Confirmation no longer matches the requested mutation.",
        code=error_codes.MUTATION_CONFIRMATION_MISMATCH,
    )


def _confirmation_declined(reason: str = "declined") -> UserError:
    return UserError(
        "The high-impact operation was not confirmed.",
        code=error_codes.MUTATION_CONFIRMATION_DECLINED,
        details={"reason": reason},
    )


def _confirmation_timed_out() -> UserError:
    return UserError(
        "Nobody answered the confirmation prompt in time. Nothing was written.",
        code=error_codes.MUTATION_CONFIRMATION_DECLINED,
        hint=(
            "Request this operation again to raise a fresh prompt, then have "
            "the user answer it."
        ),
        details={"reason": "timeout"},
    )


def _require_digest(expected: bytes, binding: ConfirmationBinding) -> None:
    actual = _binding_digest(binding)
    if not secrets.compare_digest(expected, actual):
        raise _mismatch()


class ConfirmationBroker:
    """Issue and consume process-local, opaque, single-use confirmation tokens."""

    def __init__(self, *, ttl_seconds: int | None = None) -> None:
        """Initialize an empty broker with the configured confirmation TTL."""
        if ttl_seconds is not None and not (
            MIN_CONFIRMATION_TTL_SECONDS <= ttl_seconds <= MAX_CONFIRMATION_TTL_SECONDS
        ):
            raise ValueError(
                "Confirmation TTL must be between "
                f"{MIN_CONFIRMATION_TTL_SECONDS} and "
                f"{MAX_CONFIRMATION_TTL_SECONDS} seconds inclusive."
            )
        self._ttl_seconds = ttl_seconds
        self._lock = threading.Lock()
        self._entries: dict[str, _Entry] = {}
        self._expired_tokens: dict[str, None] = {}

    @property
    def ttl_seconds(self) -> int:
        """The configured token lifetime."""
        if self._ttl_seconds is not None:
            return self._ttl_seconds
        try:
            return get_settings().mcp.confirmation_ttl_seconds
        except RuntimeError:
            return DEFAULT_CONFIRMATION_TTL_SECONDS

    def issue(self, binding: ConfirmationBinding, *, now: datetime) -> str:
        """Issue a process-local opaque token for exactly ``binding``."""
        ttl_seconds = self.ttl_seconds
        entry = _Entry(
            digest=_binding_digest(binding),
            expires_at=now + timedelta(seconds=ttl_seconds),
        )
        with self._lock:
            self._evict_expired_locked(now)
            token = secrets.token_urlsafe(32)
            while token in self._entries or token in self._expired_tokens:
                token = secrets.token_urlsafe(32)
            self._entries[token] = entry
        return token

    def consume(
        self,
        token: str,
        *,
        now: datetime,
    ) -> ConfirmationGrant:
        """Consume ``token`` once and return its live immutable digest grant."""
        with self._lock:
            entry = self._entries.pop(token, None)
            was_evicted = token in self._expired_tokens
            if was_evicted:
                del self._expired_tokens[token]
            self._evict_expired_locked(now)
        if entry is None:
            if was_evicted:
                raise _expired()
            raise _replayed_or_unknown()
        if now >= entry.expires_at:
            raise _expired()
        return ConfirmationGrant(entry.digest)

    def _evict_expired_locked(self, now: datetime) -> None:
        """Remove abandoned expired entries while the broker lock is held."""
        expired_tokens = [
            token for token, entry in self._entries.items() if now >= entry.expires_at
        ]
        for token in expired_tokens:
            del self._entries[token]
            self._expired_tokens[token] = None
        while len(self._expired_tokens) > _MAX_EXPIRED_TOKENS:
            oldest_token = next(iter(self._expired_tokens))
            del self._expired_tokens[oldest_token]


def _utcnow() -> datetime:
    return datetime.now(UTC)


def _active_context() -> Context | None:
    try:
        return get_context()
    except RuntimeError:
        return None


def _confirmation_required(
    token: str,
    binding: ConfirmationBinding,
    *,
    expires_in_seconds: int,
) -> UserError:
    return UserError(
        "This high-impact operation needs explicit confirmation.",
        code=error_codes.MUTATION_CONFIRMATION_REQUIRED,
        details={
            "confirmation_token": token,
            "expires_in_seconds": expires_in_seconds,
            "operation_kind": binding.operation_kind,
            "blast_radius": binding.blast_radius,
        },
    )


def _confirmation_unavailable(
    binding: ConfirmationBinding,
    *,
    cli_equivalent: str | None,
    cli_note: str | None = None,
) -> UserError:
    """Refuse rather than degrade an elicitation-only operation into a token.

    Everywhere else, a client that cannot prompt gets an opaque token instead.
    For an operation this hard to undo, that fallback IS the hole: the token is
    returned to the *calling agent*, which can redeem it on its very next call
    and never put the prompt in front of a person. Send the caller to a surface
    that can actually ask a human instead.
    """
    route = cli_equivalent or "the moneybin CLI"
    hint = f"Run `{route}`, which prompts on the terminal."
    if cli_note:
        # That command completes the operation that forced this refusal. When
        # the caller sent more than that, the rest went down with it, and a
        # hint that stops here reads as "you are done".
        hint = f"{hint} {cli_note}"
    return UserError(
        "This operation must be confirmed by a person, and this client cannot "
        "show a confirmation prompt.",
        code=error_codes.MUTATION_CONFIRMATION_REQUIRED,
        hint=hint,
        details={
            "operation_kind": binding.operation_kind,
            "blast_radius": binding.blast_radius,
        },
    )


def _token_not_accepted() -> UserError:
    return UserError(
        "confirmation_token is not accepted for this operation: it must be "
        "confirmed through a prompt answered by a person.",
        code=error_codes.MUTATION_INVALID_INPUT,
        hint="Repeat the call without confirmation_token to ask the person directly.",
    )


confirmation_broker = ConfirmationBroker()


async def grant_confirmation_or_raise(
    *,
    binding: ConfirmationBinding | None,
    message: str,
    confirmation_token: str | None,
    elicitation_only: bool = False,
    cli_equivalent: str | None = None,
    cli_note: str | None = None,
    broker: ConfirmationBroker = confirmation_broker,
) -> ConfirmationGrant:
    """Return a digest grant through elicitation or one consumed opaque token.

    ``elicitation_only`` removes the token from the contract entirely for
    operations whose cost of a wrong silent action is too high to let the
    caller confirm itself: a supplied token is refused rather than consumed,
    and a client that cannot prompt is refused rather than handed one. The
    prompt becomes the only route through. ``cli_equivalent`` names the command
    that refusal points at, since a refusal with no way forward is a dead end.
    ``cli_note`` adds what that command does not cover — a batch refused whole
    loses the decisions travelling beside the one that forced the refusal.
    """
    if current_remote_context() is not None:
        hint = (
            f"Review and run `{cli_equivalent}` locally."
            if cli_equivalent
            else "Use the local MoneyBin CLI to review and run this operation."
        )
        if cli_note:
            hint = f"{hint} {cli_note}"
        raise UserError(
            "Remote human approval is unavailable for this operation.",
            code=error_codes.MUTATION_CONFIRMATION_REQUIRED,
            hint=hint,
            details={"reason": "remote_human_approval_unavailable"},
        )
    ctx = _active_context()
    can_prompt = ctx is not None and (
        supports_elicitation(ctx) or supports_direct_input(ctx)
    )
    if (elicitation_only or can_prompt) and confirmation_token is not None:
        # Refuse before consuming: burning the token would also let a caller
        # destroy a confirmation somebody else was about to redeem.
        raise _token_not_accepted()
    if not can_prompt:
        record_unavailable(ctx, site="confirmation_grant")
    if confirmation_token is not None:
        return broker.consume(confirmation_token, now=_utcnow())
    if binding is None:
        raise ValueError("binding is required when issuing or eliciting confirmation")

    if ctx is not None and can_prompt:
        expected_digest = _binding_digest(binding)
        result = await elicit_form(
            ctx,
            message,
            response_type=_ConfirmationAnswer,
            binding=expected_digest,
            site="confirmation_grant",
        )
        # result is None only when nobody answered in time. Refuse rather than
        # minting a token: the token is returned to the *caller*, so degrading
        # an unanswered prompt into one hands the calling agent a key to its
        # own unconfirmed operation. A client that rendered the prompt can
        # render it again; only a client that never offered one needs a token.
        if result is None:
            raise _confirmation_timed_out()
        if isinstance(result, PromptFailure):
            raise _confirmation_declined(result.value)
        if explicitly_confirmed(result):
            return ConfirmationGrant(expected_digest)
        raise _confirmation_declined()

    if elicitation_only:
        raise _confirmation_unavailable(
            binding,
            cli_equivalent=cli_equivalent,
            cli_note=cli_note,
        )

    token = broker.issue(binding, now=_utcnow())
    raise _confirmation_required(
        token,
        binding,
        expires_in_seconds=broker.ttl_seconds,
    )
