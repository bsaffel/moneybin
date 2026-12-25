"""Read-only ingress probes run against a synthetic CLI in a private directory."""

import asyncio
import json
import os
import sys
from dataclasses import replace
from pathlib import Path

import pytest

from moneybin.mcp.remote.ingress import TailscaleIngress
from moneybin.mcp.remote.ingress_status import IngressStatusError, verify_ingress_status
from tests.moneybin.test_mcp.remote.test_ingress import (
    _ingress,  # pyright: ignore[reportPrivateUsage]  # shared synthetic node plan
)

_CLI = """
import json, os, sys, time
from pathlib import Path
with open('calls', 'a') as log:
    print(json.dumps([sys.argv, os.getcwd(), os.environ.get("SYNTHETIC_SECRET"), os.getpid()]), file=log)
command = "routes" if "serve" in sys.argv else "node"
print("private-sentinel", file=sys.stderr)
data = Path(command).read_bytes()
if data == b"oversize":
    sys.stdout.buffer.write(b"x" * (4 * 1024 * 1024))
    sys.stdout.flush()
if data in (b"hang", b"oversize"):
    time.sleep(30)
sys.stdout.buffer.write(data)
sys.exit(int(Path("fail").exists()))
"""


@pytest.fixture
def ingress(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> TailscaleIngress:
    monkeypatch.setenv("SYNTHETIC_SECRET", "private-sentinel")
    cli = tmp_path / "synthetic cli"
    cli.write_text(f"#!{sys.executable} -I\n" + _CLI)
    cli.chmod(0o700)
    plan = replace(_ingress(tmp_path), cli_path=cli)
    plan.cwd.mkdir()
    (plan.cwd / "node").write_text(
        json.dumps({
            "BackendState": "Running",
            "Self": {"ID": "n1", "DNSName": f"{plan.hostname}."},
        })
    )
    (plan.cwd / "routes").write_text(json.dumps(plan.expected_serve_config()))
    return plan


def _calls(ingress: TailscaleIngress) -> list[tuple[list[str], str, str | None, int]]:
    return [
        json.loads(line) for line in (ingress.cwd / "calls").read_text().splitlines()
    ]


def _assert_reaped(ingress: TailscaleIngress) -> None:
    for _, _, _, pid in _calls(ingress):
        with pytest.raises(ChildProcessError):
            os.waitpid(pid, os.WNOHANG)


async def test_only_pinned_status_commands_in_order(ingress: TailscaleIngress) -> None:
    await verify_ingress_status(ingress, expected_node_id="n1")
    calls = _calls(ingress)
    assert [tuple(argv) for argv, *_ in calls] == [
        ingress.status_argv,
        ingress.serve_status_argv,
    ]
    assert all(
        Path(cwd) == ingress.cwd.resolve() and secret is None
        for _, cwd, secret, _ in calls
    )
    _assert_reaped(ingress)


@pytest.mark.parametrize(
    "fault",
    [
        "identity",
        "routes",
        "duplicate",
        "nan",
        "overflow",
        "array",
        "encoding",
        "exit",
        "oversize",
    ],
)
async def test_refusal_is_sanitized_and_reaped(
    ingress: TailscaleIngress, fault: str
) -> None:
    node = ingress.cwd / "node"
    if fault == "routes":
        (ingress.cwd / "routes").write_text('{"private-sentinel":true}')
    elif fault == "duplicate":
        node.write_text(
            node.read_text().replace('"ID":', '"ID":"private-sentinel","ID":')
        )
    elif fault in {"nan", "overflow"}:
        number = "NaN" if fault == "nan" else "1e999"
        node.write_text('{"ignored":' + number + "," + node.read_text()[1:])
    elif fault == "array":
        node.write_text("[]")
    elif fault == "encoding":
        node.write_bytes(node.read_text().encode("utf-16"))
    elif fault == "exit":
        (ingress.cwd / "fail").touch()
    elif fault == "oversize":
        node.write_text("oversize")
    with pytest.raises(IngressStatusError) as raised:
        async with asyncio.timeout(4):
            await verify_ingress_status(
                ingress, expected_node_id="other" if fault == "identity" else "n1"
            )
    assert "private-sentinel" not in str(raised.value)
    assert len(_calls(ingress)) == (2 if fault == "routes" else 1)
    _assert_reaped(ingress)


@pytest.mark.parametrize("cancel", [False, True])
async def test_guardian_timeout_or_cancellation_reaps_probe(
    ingress: TailscaleIngress, cancel: bool
) -> None:
    (ingress.cwd / "routes").write_text("hang")
    async with asyncio.timeout(4):
        task = asyncio.create_task(
            verify_ingress_status(ingress, expected_node_id="n1")
        )
        try:
            while not (ingress.cwd / "calls").exists() or len(_calls(ingress)) < 2:
                await asyncio.sleep(0.01)
            if cancel:
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
            else:
                with pytest.raises(TimeoutError):
                    async with asyncio.timeout(0.02):
                        await task
            _assert_reaped(ingress)
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
