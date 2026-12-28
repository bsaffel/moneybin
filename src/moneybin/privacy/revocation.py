"""Transport-neutral proof of profile-wide remote access withdrawal."""

from collections.abc import Generator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass

from moneybin import error_codes
from moneybin.config import get_settings
from moneybin.errors import UserError


class RemoteWithdrawalPartialError(Exception):
    """Cause marker for confirmed withdrawal; never replaces cancellation."""


@dataclass(frozen=True, slots=True)
class RemoteWithdrawalReceipt:
    """Internal durable-withdrawal result; not a browser approval capability."""

    profile: str
    withdrawn: bool


_receipt: ContextVar[RemoteWithdrawalReceipt | None] = ContextVar(
    "remote_withdrawal_receipt", default=None
)


@contextmanager
def bind_remote_withdrawal(
    receipt: RemoteWithdrawalReceipt,
) -> Generator[None, None, None]:
    """Limit withdrawal proof to the operation recording the ledger change."""
    token = _receipt.set(receipt)
    try:
        yield
    finally:
        _receipt.reset(token)


def require_remote_withdrawal(profile: str) -> None:
    """Refuse remote-consent changes without withdrawal of this profile."""
    settings = get_settings()
    remote = settings.mcp.remote
    configured = any(
        value is not None
        for value in (
            remote.resource_url,
            remote.identity_issuer,
            remote.owner_subject,
            remote.state_dir,
        )
    )
    receipt = _receipt.get()
    if settings.profile != profile or (
        configured
        and (receipt is None or receipt.profile != profile or not receipt.withdrawn)
    ):
        raise UserError(
            "Remote access must be withdrawn before recording consent revocation.",
            code=error_codes.MUTATION_INVALID_INPUT,
            hint="Revoke through the privacy command to withdraw remote access first.",
        )
