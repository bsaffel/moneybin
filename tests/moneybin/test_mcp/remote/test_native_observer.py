"""Native registration is characterized with fake notification centers only."""

import io
import json
import os
from importlib.metadata import PackageNotFoundError
from typing import Any

import pytest

from moneybin.mcp.remote.native_observer import (
    INVALIDATION_REASONS,
    NativeObserver,
    NativeObserverUnavailableError,
    create_native_observer,
    run_observer,
)


class Center:
    """A private fake notification center; never broadcasts native events."""

    def __init__(self, *, fail: bool = False) -> None:
        """Record exact subscriptions, optionally failing during setup."""
        self.fail = fail
        self.observers: list[tuple[Any, str]] = []
        self.removed: list[object] = []

    def addObserver_selector_name_object_(  # noqa: N802  # maintained Cocoa selector
        self,
        observer: object,
        selector: str,
        name: str,
        sender: object | None,
    ) -> None:
        assert selector == "handleNotification:"
        if self.fail:
            raise RuntimeError("PRIVATE-SENTINEL")
        self.observers.append((observer, name))

    def removeObserver_(self, observer: object) -> None:  # noqa: N802  # maintained Cocoa selector
        self.removed.append(observer)
        self.observers = [item for item in self.observers if item[0] is not observer]

    def post(self, name: str) -> None:
        class Notification:
            def name(self) -> str:
                return name

        for sink, registered in self.observers:
            if registered == name:
                sink.handleNotification_(Notification())


@pytest.mark.parametrize("reason", sorted(INVALIDATION_REASONS))
def test_registered_event_invalidates_and_stop_unsubscribes(reason: str) -> None:
    center = Center()
    events: list[str] = []
    observer = NativeObserver(events.append, [(center, "synthetic.event", reason)])
    observer.start()
    center.post("synthetic.event")
    center.post("synthetic.unlock")
    assert events == [reason]
    observer.stop()
    center.post("synthetic.event")
    assert events == [reason]
    assert len(center.removed) == 1


def test_partial_registration_failure_cleans_up_without_provider_error_text() -> None:
    first, failing = Center(), Center(fail=True)
    observer = NativeObserver(
        lambda _: None,
        [(first, "synthetic.lock", "lock"), (failing, "synthetic.sleep", "sleep")],
    )
    with pytest.raises(NativeObserverUnavailableError) as caught:
        observer.start()
    assert first.observers == []
    assert "PRIVATE-SENTINEL" not in str(caught.value)


def test_parent_eof_stops_and_emits_only_the_closed_record_shape() -> None:
    read_fd, write_fd = os.pipe()
    os.close(write_fd)
    output = io.StringIO()
    observer = NativeObserver(lambda _: None, [(Center(), "synthetic.lock", "lock")])
    try:
        assert (
            run_observer(observer, owner_fd=read_fd, heartbeat_seconds=1, output=output)
            == 0
        )
    finally:
        os.close(read_fd)
    records = [json.loads(line) for line in output.getvalue().splitlines()]
    assert [record["event"] for record in records] == ["ready", "stopped"]
    assert all(set(record) == {"event", "monotonic"} for record in records)
    assert observer.registered is False


def test_unsupported_platform_never_imports_native_bindings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("moneybin.mcp.remote.native_observer.sys.platform", "linux")
    with pytest.raises(NativeObserverUnavailableError):
        create_native_observer(lambda _: None)


@pytest.mark.parametrize("version", [None, "12.2.1", "12.3.0"])
def test_missing_or_unadmitted_bridge_fails_closed(
    monkeypatch: pytest.MonkeyPatch,
    version: str | None,
) -> None:
    monkeypatch.setattr("moneybin.mcp.remote.native_observer.sys.platform", "darwin")

    def installed_version(_: str) -> str:
        if version is None:
            raise PackageNotFoundError
        return version

    monkeypatch.setattr(
        "moneybin.mcp.remote.native_observer.package_version", installed_version
    )
    with pytest.raises(NativeObserverUnavailableError):
        create_native_observer(lambda _: None)
