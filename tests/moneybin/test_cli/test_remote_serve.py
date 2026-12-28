"""Remote foreground and stdio lifetime without activating any native jobs."""

import asyncio
import json
import signal
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest
from typer.testing import CliRunner

from moneybin.cli.commands.mcp import app
from tests.moneybin.test_services.test_remote_launch_gate import saved_profile


@pytest.fixture
def profile(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> str:
    home = tmp_path.resolve() / "home"
    monkeypatch.setenv("MONEYBIN_HOME", str(home))
    name, _, _, _ = saved_profile(home, home / "state")

    def current(*, auto_resolve: bool = True) -> str:
        return name

    monkeypatch.setattr("moneybin.config.get_current_profile", current)
    return name


def test_serve_rejects_insecure(profile: str) -> None:
    result = CliRunner().invoke(app, ["remote", "serve", "--insecure"])
    assert result.exit_code == 2
    assert "No such option" in result.output


@pytest.mark.parametrize("case", ["terminate", "startup", "lost"])
def test_foreground(profile: str, case: str) -> None:
    from moneybin.mcp.remote import caller

    events: list[str] = []

    @asynccontextmanager
    async def session(selected: str) -> AsyncGenerator[tuple[str, asyncio.Event]]:
        assert selected == profile
        events.append("start")
        if case == "startup":
            raise OSError("sensitive diagnostic")
        lost = asyncio.Event()
        loop = asyncio.get_running_loop()
        if case == "terminate":
            loop.call_soon(signal.raise_signal, signal.SIGTERM)
        else:
            loop.call_soon(lost.set)
        try:
            yield "https://mcp.example.test/mcp", lost
        finally:
            events.append("stop")

    previous = signal.getsignal(signal.SIGTERM)
    with patch.object(caller, "active_session", session):
        result = CliRunner().invoke(app, ["remote", "serve", "-o", "json"])
    assert signal.getsignal(signal.SIGTERM) == previous
    assert result.exit_code == (0 if case == "terminate" else 1), result.exception
    assert "sensitive" not in result.output
    body = json.loads(result.stdout)
    if case == "startup":
        assert body["status"] == "error"
        assert events == ["start"]
    else:
        assert body["data"] == {
            "resource_url": "https://mcp.example.test/mcp",
            "locked": True,
        }
        assert events == ["start", "stop"]


@pytest.mark.parametrize("case", ["healthy", "failed", "lost"])
async def test_stdio_lifetime(profile: str, case: str) -> None:
    from moneybin.mcp.remote import caller

    started = asyncio.Event()
    stopped = asyncio.Event()

    @asynccontextmanager
    async def session(selected: str) -> AsyncGenerator[tuple[str, asyncio.Event]]:
        assert selected == profile
        started.set()
        if case == "failed":
            raise OSError("private")
        lost = asyncio.Event()
        if case == "lost":
            lost.set()
        try:
            yield "https://mcp.example.test/mcp", lost
        finally:
            stopped.set()

    async def local() -> None:
        await asyncio.wait_for(started.wait(), 1)
        if case == "lost":
            await asyncio.wait_for(stopped.wait(), 1)
        else:
            assert not stopped.is_set()

    run = AsyncMock(side_effect=local)
    with patch.object(caller, "active_session", session):
        await caller.run_with_stdio(profile, run)
    run.assert_awaited_once()
    assert stopped.is_set() == (case != "failed")


def test_missing_helper_stays_closed(profile: str) -> None:
    from moneybin.mcp.remote import caller

    with (
        patch.object(caller, "guardian_executable", side_effect=FileNotFoundError),
        patch.object(caller, "rendezvous") as bind,
    ):
        result = CliRunner().invoke(app, ["remote", "serve", "-o", "json"])
    assert result.exit_code == 1
    assert json.loads(result.stdout)["status"] == "error"
    bind.assert_not_called()


def test_configured_stdio_uses_same_session(profile: str) -> None:
    from moneybin.config import MoneyBinSettings
    from moneybin.mcp.remote import caller

    with (
        patch("moneybin.cli.commands.mcp._is_unconfigured", return_value=False),
        patch(
            "moneybin.config.get_settings",
            return_value=MoneyBinSettings(profile=profile),
        ),
        patch("moneybin.config.get_database_path", return_value=Path("/synthetic")),
        patch("moneybin.mcp.server.init_db"),
        patch("moneybin.mcp.server.check_schema_at_boot"),
        patch("moneybin.mcp.server.purge_expired_import_previews_at_boot"),
        patch("moneybin.mcp.server.close_db"),
        patch("moneybin.mcp.server.mcp") as server,
        patch("moneybin.observability.setup_observability"),
        patch.object(caller, "run_with_stdio", new_callable=AsyncMock) as run,
        patch("moneybin.cli.commands.mcp.signal.signal"),
        patch("moneybin.cli.commands.mcp.importlib"),
    ):
        result = CliRunner().invoke(app, ["serve"])
    assert result.exit_code == 0, result.exception
    assert not result.stdout
    run.assert_awaited_once()
    assert run.await_args is not None and run.await_args.args[0] == profile
    server.run.assert_not_called()


@pytest.mark.parametrize("failure", [False, True])
async def test_job_registered_and_removed_for_exact_session(
    profile: str, failure: bool
) -> None:
    import plistlib
    import socket

    from moneybin.mcp.remote import caller
    from moneybin.mcp.remote.guardian_job import GuardianRequest

    events: list[str] = []
    endpoint = Path("/private/tmp/synthetic/session.sock")

    async def launch(*args: str) -> None:
        events.append(args[0])
        if args[0] == "bootstrap":
            data = plistlib.loads(Path(args[2]).read_bytes())
            assert data["ProgramArguments"][:2] == [
                "/synthetic/guardian",
                str(endpoint),
            ]
            events.append(data["Label"])
        else:
            assert args[1].endswith("/" + events[1])

    @asynccontextmanager
    async def ready(
        peer: socket.socket, request: GuardianRequest, *, startup_timeout: float
    ) -> AsyncGenerator[tuple[str, asyncio.Event]]:
        assert request.spec.deployment.profile_id == profile
        assert startup_timeout > 0
        assert events[1] == "org.moneybin.guardian." + request.session
        if failure:
            raise TimeoutError
        yield "a" * 32, asyncio.Event()

    peer, other = socket.socketpair()
    with (
        peer,
        other,
        patch.object(
            caller, "guardian_executable", return_value=Path("/synthetic/guardian")
        ),
        patch.object(caller, "rendezvous") as bind,
        patch.object(caller, "launchctl", launch),
        patch.object(caller, "ready_session", ready),
    ):
        bind.return_value.__enter__.return_value = (endpoint, lambda: peer)
        try:
            async with caller.active_session(profile) as (url, lost):
                assert not failure
                assert url == "https://mcp.example.test/mcp"
                assert not lost.is_set()
                assert len(events) == 2
        except TimeoutError:
            assert failure
    assert events[0] == "bootstrap" and events[2:] == ["bootout"]


@pytest.mark.parametrize(
    "case",
    [
        "valid",
        "unbundled",
        "tampered",
        "symlink",
        "writable",
        "not-executable",
        "missing-pin",
    ],
)
def test_guardian_is_pinned_inside_release(
    tmp_path: Path, case: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    import hashlib

    from moneybin.mcp.remote import caller
    from moneybin.mcp.remote.guardian_job import HandoffError

    binary = tmp_path / "native" / "moneybin-guardian"
    binary.parent.mkdir()
    payload = b"synthetic guardian"
    digest = hashlib.sha256(payload).hexdigest()
    target = tmp_path / "outside"
    target.write_bytes(payload)
    target.chmod(0o755)
    monkeypatch.setenv("PATH", str(tmp_path))
    if case == "symlink":
        binary.symlink_to(target)
    elif case != "unbundled":
        binary.write_bytes(payload if case != "tampered" else b"changed")
        binary.chmod({"writable": 0o777, "not-executable": 0o600}.get(case, 0o755))
    monkeypatch.setattr(caller, "__file__", str(tmp_path / "caller.py"))
    monkeypatch.setattr(
        caller, "GUARDIAN_SHA256", None if case == "missing-pin" else digest
    )
    if case == "valid":
        assert caller.guardian_executable() == binary
    else:
        with pytest.raises(HandoffError):
            caller.guardian_executable()


async def test_stdio_preserves_local_error_and_cancels_startup(profile: str) -> None:
    from moneybin.mcp.remote import caller

    pending = asyncio.Event()
    stopped = asyncio.Event()

    @asynccontextmanager
    async def session(selected: str) -> AsyncGenerator[tuple[str, asyncio.Event]]:
        pending.set()
        try:
            await asyncio.Event().wait()
            yield "unreachable", asyncio.Event()
        finally:
            stopped.set()

    async def local() -> None:
        await asyncio.wait_for(pending.wait(), 1)
        raise FileNotFoundError("local failure")

    with (
        patch.object(caller, "active_session", session),
        pytest.raises(FileNotFoundError, match="local failure"),
    ):
        await caller.run_with_stdio(profile, local)
    assert stopped.is_set()


async def test_cancel_before_peer_arrives_reaps_late_socket(profile: str) -> None:
    import socket
    import threading

    from moneybin.mcp.remote import caller

    started = asyncio.Event()
    release = threading.Event()
    loop = asyncio.get_running_loop()
    peer, other = socket.socketpair()

    def accept() -> socket.socket:
        loop.call_soon_threadsafe(started.set)
        release.wait(2)
        return peer

    async def launch() -> None:
        async with caller.active_session(profile):
            pytest.fail("unexpected readiness")

    with (
        peer,
        other,
        patch.object(
            caller, "guardian_executable", return_value=Path("/synthetic/guardian")
        ),
        patch.object(caller, "rendezvous") as bind,
        patch.object(caller, "launchctl", new_callable=AsyncMock) as manager,
    ):
        bind.return_value.__enter__.return_value = (
            Path("/synthetic/session.sock"),
            accept,
        )
        task = asyncio.create_task(launch())
        await asyncio.wait_for(started.wait(), 2)
        task.cancel()
        await asyncio.sleep(0)
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert peer.fileno() == -1
        assert [c.args[0] for c in manager.await_args_list] == ["bootstrap", "bootout"]
