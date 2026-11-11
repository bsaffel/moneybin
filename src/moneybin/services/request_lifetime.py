"""Cross-thread cancellation and final-publication coordination."""

from __future__ import annotations

import threading
from collections.abc import Callable, Generator
from contextlib import AbstractContextManager, contextmanager, nullcontext
from contextvars import ContextVar


class PublicationCancelledError(RuntimeError):
    """Raised when a request ended before its final publication boundary."""


class RequestLifetime:
    """Coordinate cancellation with one or more atomic publication sections."""

    def __init__(self) -> None:
        """Create one live request with no active publication sections."""
        self._condition = threading.Condition()
        self._cancelled = False
        self._publishing = 0

    def raise_if_cancelled(self) -> None:
        """Stop surviving worker activity after its caller has gone away."""
        with self._condition:
            if self._cancelled:
                raise PublicationCancelledError(
                    "Request ended before publication completed."
                )

    def cancel_and_wait(self) -> None:
        """Cancel future publication and wait for an entered boundary to leave."""
        self.cancel()
        self.wait_for_publication()

    def cancel(self) -> None:
        """Synchronously stop any publication section not yet entered."""
        with self._condition:
            self._cancelled = True

    def wait_for_publication(self) -> None:
        """Wait for a publication section that was already entered to leave."""
        with self._condition:
            while self._publishing:
                self._condition.wait()

    @contextmanager
    def publication_barrier(self) -> Generator[None]:
        """Enter a final side-effect section only while the request is live."""
        with self._condition:
            if self._cancelled:
                raise PublicationCancelledError(
                    "Request ended before publication completed."
                )
            self._publishing += 1
        try:
            yield
        finally:
            with self._condition:
                self._publishing -= 1
                self._condition.notify_all()


_current_request_lifetime: ContextVar[RequestLifetime | None] = ContextVar(
    "current_request_lifetime",
    default=None,
)
_publication_authority: ContextVar[
    Callable[[], AbstractContextManager[None]] | None
] = ContextVar("publication_authority", default=None)


def has_publication_authority() -> bool:
    """Whether final publication is restricted by an external request authority."""
    return _publication_authority.get() is not None


@contextmanager
def publication_authority_scope(
    authority: Callable[[], AbstractContextManager[None]],
) -> Generator[None]:
    """Bind final authorization alongside cancellation in copied worker contexts."""
    token = _publication_authority.set(authority)
    try:
        yield
    finally:
        _publication_authority.reset(token)


@contextmanager
def request_lifetime_scope(lifetime: RequestLifetime) -> Generator[None]:
    """Bind a request lifetime so copied worker contexts share cancellation."""
    token = _current_request_lifetime.set(lifetime)
    try:
        yield
    finally:
        _current_request_lifetime.reset(token)


def current_request_lifetime() -> RequestLifetime | None:
    """Return the lifetime inherited by the current task or worker thread."""
    return _current_request_lifetime.get()


@contextmanager
def publication_barrier(
    lifetime: RequestLifetime | None,
) -> Generator[None]:
    """Use the lifetime's barrier, or a no-op outside managed requests."""
    authority = _publication_authority.get()
    with authority() if authority is not None else nullcontext():
        if lifetime is None:
            yield
            return
        with lifetime.publication_barrier():
            yield
