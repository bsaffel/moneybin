"""Exercise the launcher with a disposable CLI and simulated Mac authorization."""

import asyncio
import sys
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest

from moneybin.mcp.remote import setup_ingress
from moneybin.services.remote_access.models import ProfileBootstrap
from moneybin.services.remote_access.supervisor import ProfileOwnership
from tests.moneybin.test_mcp.remote.test_private_identity_setup import (
    isolated as _isolated,
)
from tests.moneybin.test_mcp.remote.test_private_identity_setup import recipe_for

isolated = _isolated
pytestmark = pytest.mark.unit


@pytest.mark.parametrize(
    "case",
    [
        "ok",
        "foreign",
        "denied",
        "cancel",
        "failed",
        "oversize",
        "unfinished",
        "replaced",
    ],
)
async def test_trusted_launch(
    isolated: tuple[ProfileBootstrap, Path],
    monkeypatch: pytest.MonkeyPatch,
    case: str,
    capsys: pytest.CaptureFixture[str],
) -> None:
    from dataclasses import replace

    from moneybin.mcp.remote import native_session

    bootstrap, binary = isolated
    url = "https://login.tailscale.com/a/synthetic123"
    if case == "foreign":
        url = url.replace(".com/", ".com.invalid/")
    cli = binary.with_name("test-cli")
    cli.write_text(f"""#!{sys.executable}
import json, os, sys, time
assert "AMBIENT_SECRET" not in os.environ
assert sys.argv[1].startswith("--socket=runtime-")
assert not sys.stdin.read()
if sys.argv[2:] == ["serve", "reset"]:
    sys.exit(0)
assert sys.argv[2] == "up" and "--json" in sys.argv
print("private diagnostic", file=sys.stderr)
if {case!r} == "oversize":
    print("x" * 100000, flush=True)
print(json.dumps({{"AuthURL": {url!r}, "BackendState": "NeedsLogin"}}, indent=2), flush=True)
if {case!r} == "unfinished":
    sys.exit(0)
if {case!r} == "cancel":
    time.sleep(60)
if {case!r} == "failed":
    sys.exit(1)
print(json.dumps({{"BackendState":"Running"}}, indent=2))
""")
    cli.chmod(0o700)

    def verified(name: str) -> Path:
        return cli if name == "tailscale" else binary

    monkeypatch.setattr(native_session, "verified_companion", verified)
    child = Mock()
    monkeypatch.setattr(setup_ingress.OwnedProcess, "launch", Mock(return_value=child))
    opened = asyncio.Event()

    def show(link: object) -> bool:
        opened.set()
        return True

    browser = Mock(side_effect=show)
    authorize = AsyncMock(return_value=case != "denied")
    with ProfileOwnership(bootstrap.state_dir) as owner:
        ingress = replace(
            recipe_for(bootstrap, owner, binary).ingress,
            cli_path=cli,
            daemon_path=binary,
        )
        monkeypatch.setattr(owner, "record_socket", Mock())
        session = setup_ingress.trusted_setup_session(authorize, browser)
        async with session(owner, ingress) as node:
            up = ingress.node.enrollment_argv("synthetic")
            reset, private = ingress.private_bootstrap_argvs
            if case == "cancel":
                task = asyncio.create_task(node.run(up, administrator=False))
                try:
                    await asyncio.wait_for(opened.wait(), 4)
                finally:
                    task.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await asyncio.wait_for(task, 4)
            elif case == "replaced":
                monkeypatch.setattr(
                    native_session, "verified_companion", Mock(return_value=binary)
                )
                with pytest.raises(RuntimeError):
                    await node.run(private, administrator=True)
                authorize.assert_not_called()
            elif case in {"foreign", "failed", "oversize", "unfinished"}:
                with pytest.raises(RuntimeError) as caught:
                    await node.run(up, administrator=False)
                assert "synthetic123" not in str(caught.value)
                if case in {"foreign", "oversize"}:
                    browser.assert_not_called()
            else:
                await node.run(up, administrator=False)
                assert browser.call_args.args[0].get_secret_value() == url
                await node.run(reset, administrator=False)
                authorize.assert_not_called()
                if case == "denied":
                    with pytest.raises(RuntimeError):
                        await node.run(private, administrator=True)
                else:
                    await node.run(private, administrator=True)
                authorize.assert_awaited_once_with(private, owner.state_dir)
        child.stop.assert_called_once()
    captured = capsys.readouterr()
    assert "synthetic123" not in captured.out + captured.err
    assert "private diagnostic" not in captured.out + captured.err
