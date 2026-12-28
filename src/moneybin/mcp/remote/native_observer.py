"""A session-owned Cocoa observer emits invalidation and liveness, never authority."""

from __future__ import annotations

import argparse
import importlib
import json
import math
import os
import select
import sys
import time
from collections.abc import Callable, Sequence
from functools import cache
from importlib.metadata import version as package_version
from typing import Any, Protocol, TextIO, cast

PYOBJC_VERSION = "12.2.2"
MAX_RECORD_BYTES = 512
INVALIDATION_REASONS = frozenset({
    "lock",
    "sleep",
    "wake",
    "session_inactive",
    "session_active",
    "protected_data_unavailable",
})
_POLL_SECONDS = 0.025


class NativeObserverUnavailableError(RuntimeError):
    """The admitted native observer cannot establish or retain observation."""


class NotificationCenter(Protocol):
    """The maintained Cocoa subscription seam, also usable with fake bindings."""

    def addObserver_selector_name_object_(  # noqa: N802  # maintained Cocoa selector
        self,
        observer: object,
        selector: str,
        name: str,
        sender: object | None,
    ) -> None:
        """Register the exact Cocoa selector for one notification."""
        ...

    def removeObserver_(self, observer: object) -> None:  # noqa: N802  # maintained Cocoa selector
        """Remove the exact retained Cocoa observer."""
        ...


class _Sink:
    def __init__(self, dispatch: Callable[[str], None]) -> None:
        self.dispatch = dispatch

    def handleNotification_(self, notification: Any) -> None:  # noqa: N802  # maintained Cocoa selector
        self.dispatch(str(notification.name()))


class NativeObserver:
    """Retain one sink and unsubscribe every partially installed registration."""

    def __init__(
        self,
        callback: Callable[[str], None],
        bindings: Sequence[tuple[NotificationCenter, str, str]],
        *,
        sink: Any = None,
        pump: Callable[[], None] | None = None,
    ) -> None:
        """Bind only fixed invalidation labels; an activation event cannot grant."""
        if not bindings or any(
            reason not in INVALIDATION_REASONS for _, _, reason in bindings
        ):
            raise NativeObserverUnavailableError(
                "Native lifecycle observation is unavailable."
            )
        self._callback = callback
        self._bindings = tuple(bindings)
        self._reasons = {name: reason for _, name, reason in bindings}
        self._sink = sink if sink is not None else _Sink(self._dispatch)
        self._sink.dispatch = self._dispatch
        self._pump = pump
        self._registered: list[NotificationCenter] = []
        self.failed = False

    @property
    def registered(self) -> bool:
        """Whether this observer retains registered notification centers."""
        return bool(self._registered)

    def _dispatch(self, name: str) -> None:
        try:
            self._callback(self._reasons[name])
        except Exception:
            # Cocoa can swallow callback exceptions; the main loop must stop heartbeats.
            self.failed = True

    def start(self) -> None:
        """Subscribe all centers or withdraw every installed callback."""
        if self.registered or self.failed:
            raise NativeObserverUnavailableError(
                "Native lifecycle observation is unavailable."
            )
        try:
            for center, name, _ in self._bindings:
                center.addObserver_selector_name_object_(
                    self._sink, "handleNotification:", name, None
                )
                if not any(center is old for old in self._registered):
                    self._registered.append(center)
        except Exception:
            self.failed = True
            self.stop()
            raise NativeObserverUnavailableError(
                "Native lifecycle observation is unavailable."
            ) from None

    def pump(self) -> None:
        """Advance the same run loop that receives the lifecycle notifications."""
        if self._pump is None or self.failed:
            raise NativeObserverUnavailableError(
                "Native lifecycle observation is unavailable."
            )
        self._pump()

    def stop(self) -> None:
        """Remove only this sink, including after partially failed setup."""
        for center in self._registered:
            try:
                center.removeObserver_(self._sink)
            except Exception:
                self.failed = True
        self._registered.clear()


@cache
def _native_sink_type() -> Any:
    foundation = importlib.import_module("Foundation")

    def handleNotification_(self: Any, notification: Any) -> None:  # noqa: N802  # maintained Cocoa selector
        self.dispatch(str(notification.name()))

    return type(
        "MoneyBinLifecycleSink",
        (foundation.NSObject,),
        {"handleNotification_": handleNotification_},
    )


def create_native_observer(callback: Callable[[str], None]) -> NativeObserver:
    """Load only the admitted Darwin bridge; local stdio never imports Cocoa."""
    try:
        if (
            sys.platform != "darwin"
            or package_version("pyobjc-framework-Cocoa") != PYOBJC_VERSION
            or package_version("pyobjc-core") != PYOBJC_VERSION
        ):
            raise NativeObserverUnavailableError(
                "Native lifecycle observation is unavailable."
            )
        appkit = importlib.import_module("AppKit")
        foundation = importlib.import_module("Foundation")
        workspace = appkit.NSWorkspace.sharedWorkspace().notificationCenter()
        distributed = foundation.NSDistributedNotificationCenter.defaultCenter()
        default = foundation.NSNotificationCenter.defaultCenter()
        bindings = [
            (distributed, "com.apple.screenIsLocked", "lock"),
            (workspace, appkit.NSWorkspaceWillSleepNotification, "sleep"),
            (workspace, appkit.NSWorkspaceDidWakeNotification, "wake"),
            (
                workspace,
                appkit.NSWorkspaceSessionDidResignActiveNotification,
                "session_inactive",
            ),
            (
                workspace,
                appkit.NSWorkspaceSessionDidBecomeActiveNotification,
                "session_active",
            ),
            (
                default,
                appkit.NSApplicationProtectedDataWillBecomeUnavailableNotification,
                "protected_data_unavailable",
            ),
        ]

        def pump() -> None:
            foundation.NSRunLoop.currentRunLoop().runUntilDate_(
                foundation.NSDate.dateWithTimeIntervalSinceNow_(_POLL_SECONDS)
            )

        return NativeObserver(
            callback,
            [
                (cast(NotificationCenter, center), str(name), reason)
                for center, name, reason in bindings
            ],
            sink=_native_sink_type().alloc().init(),
            pump=pump,
        )
    except Exception:
        raise NativeObserverUnavailableError(
            "Native lifecycle observation is unavailable."
        ) from None


def _emit(output: TextIO, event: str, *, reason: str | None = None) -> None:
    record: dict[str, str | float] = {"event": event, "monotonic": time.monotonic()}
    if reason is not None:
        record["reason"] = reason
    print(
        json.dumps(record, separators=(",", ":"), allow_nan=False),
        file=output,
        flush=True,
    )


def run_observer(
    observer: NativeObserver,
    *,
    owner_fd: int,
    heartbeat_seconds: float,
    output: TextIO,
) -> int:
    """Owner-pipe EOF or any byte stops the child; heartbeat requires loop progress."""
    if not math.isfinite(heartbeat_seconds) or heartbeat_seconds <= 0:
        raise NativeObserverUnavailableError(
            "Native lifecycle observation is unavailable."
        )
    observer.start()
    try:
        _emit(output, "ready")
        next_heartbeat = time.monotonic() + heartbeat_seconds
        while not observer.failed:
            if select.select([owner_fd], [], [], 0)[0]:
                os.read(owner_fd, 1)
                break
            observer.pump()
            if observer.failed:
                break
            if time.monotonic() >= next_heartbeat:
                _emit(output, "heartbeat")
                next_heartbeat = time.monotonic() + heartbeat_seconds
    finally:
        observer.stop()
        _emit(output, "stopped")
    return 1 if observer.failed else 0


def main() -> int:
    """Serve the fixed lifecycle protocol on the owned process's stdout only."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--heartbeat-seconds", type=float, default=1.0)
    args = parser.parse_args()
    try:
        observer = create_native_observer(
            lambda reason: _emit(sys.stdout, "invalidate", reason=reason)
        )
        return run_observer(
            observer,
            owner_fd=sys.stdin.fileno(),
            heartbeat_seconds=args.heartbeat_seconds,
            output=sys.stdout,
        )
    except Exception:
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
