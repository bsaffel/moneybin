"""Remote telemetry accounts for actual refusals and revocations."""

import asyncio
import json
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import patch

import httpx2
import pytest
from starlette.types import Message

from moneybin.mcp.remote import observability
from moneybin.mcp.remote.app import create_remote_app
from moneybin.mcp.remote.observability import record_denial
from tests.moneybin.test_mcp.remote.test_auth import harness as _auth_harness

remote_harness = _auth_harness


def capture_denials(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, str]]:
    """Collect the reason and operation of each refusal audited from here on."""
    denials: list[tuple[str, str]] = []

    def record(event: dict[str, Any]) -> None:
        if event["action"] == "remote.denied":
            denials.append((event["reason"], event["operation"]))

    monkeypatch.setattr(observability, "write_privacy_event", record)
    monkeypatch.setattr(observability, "_DENIAL_AUDIT_LAST", {})
    return denials


def test_labels_and_audit_events_never_include_untrusted_values() -> None:
    record_denial("TOKEN-SENTINEL", "CALLER-SENTINEL")
    from moneybin.privacy.log import read_privacy_events_page

    events = read_privacy_events_page({}, limit=10).events
    assert events[-1]["action"] == "remote.denied"
    assert events[-1]["reason"] == events[-1]["operation"] == "unknown"
    assert "SENTINEL" not in str(events)


@pytest.mark.parametrize("cancelled", [False, True])
async def test_final_send_retains_permit_and_releases_on_completion_or_cancellation(
    remote_harness: tuple[Any, ...], cancelled: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin.mcp._registration import register
    from moneybin.mcp.remote.limits import RemoteLimitError
    from moneybin.privacy.authorization import (
        DISCLOSURE_POLICY_VERSION,
        VerifiedConnection,
    )
    from moneybin.privacy.taxonomy import DataClass
    from moneybin.protocol.envelope import ResponseEnvelope, build_envelope
    from moneybin.services.remote_access.models import GrantApproval
    from tests.moneybin.test_mcp.remote.test_egress import SafePayload

    proxy, _, issue, _, _, authority, _, deployment, config, *_ = remote_harness
    tokens = await issue()
    identity = await proxy.load_access_token(tokens.access_token)
    assert identity is not None
    connection = VerifiedConnection(
        issuer=identity.claims["iss"],
        subject=identity.claims["sub"],
        client_id=identity.client_id,
        connection_id=identity.claims["connection_id"],
        resource=identity.claims["resource"],
    )
    await authority.approve(
        GrantApproval(
            connection=connection,
            operations=frozenset({"reports.read"}),
            classes=frozenset({DataClass.AGGREGATE}),
            purpose="Synthetic read",
            expires_at=datetime.now(UTC) + timedelta(hours=1),
            policy_version=DISCLOSURE_POLICY_VERSION,
        )
    )
    authority.heartbeat()
    authority.unlock(timedelta(minutes=1))

    async def synthetic_read() -> ResponseEnvelope[SafePayload]:
        return build_envelope(data=SafePayload("synthetic-record"))

    with patch(
        "moneybin.mcp.remote.app.get_current_profile",
        return_value=deployment.profile_id,
    ):
        app = create_remote_app(deployment, config, authority, proxy)
        register(app.server, synthetic_read, "reports", "Synthetic read")
        body = json.dumps({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": "reports", "arguments": {}},
        }).encode()
        scope: dict[str, Any] = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "method": "POST",
            "scheme": "https",
            "path": "/mcp",
            "raw_path": b"/mcp",
            "query_string": b"",
            "http_version": "1.1",
            "server": ("remote.example.test", 443),
            "client": ("192.0.2.1", 1234),
            "headers": [
                (
                    b"host",
                    deployment.resource_url
                    .removeprefix("https://")
                    .removesuffix("/mcp")
                    .encode(),
                ),
                (b"accept", b"application/json, text/event-stream"),
                (b"content-type", b"application/json"),
                (b"authorization", f"Bearer {tokens.access_token}".encode()),
            ],
        }
        consumed = False
        entered = asyncio.Event()
        release = asyncio.Event()

        async def receive() -> Message:
            nonlocal consumed
            if not consumed:
                consumed = True
                return {"type": "http.request", "body": body, "more_body": False}
            await asyncio.Event().wait()
            raise AssertionError("Unreachable")

        async def send(message: Message) -> None:
            if message["type"] == "http.response.body":
                assert b"synthetic-record" in message["body"]
                entered.set()
                await release.wait()

        async with app.http_app.router.lifespan_context(app.http_app):
            task = asyncio.create_task(app(scope, receive, send))
            await asyncio.wait_for(entered.wait(), 5)
            for number in range(config.max_concurrent_operations - 1):
                await app._limits.acquire(f"synthetic-parallel-{number}")  # pyright: ignore[reportPrivateUsage]  # fill other finite permits
            with pytest.raises(RemoteLimitError, match="concurrency"):
                await app._limits.acquire("another-synthetic-grant")  # pyright: ignore[reportPrivateUsage]  # real transport must retain permit
            denials = capture_denials(monkeypatch)
            async with httpx2.AsyncClient(
                transport=httpx2.ASGITransport(app=app),
                base_url=deployment.resource_url.removesuffix("/mcp"),
            ) as client:
                denied = await client.post(
                    "/mcp",
                    content=body,
                    headers={
                        "authorization": f"Bearer {tokens.access_token}",
                        "accept": "application/json, text/event-stream",
                        "content-type": "application/json",
                    },
                )
            assert denied.status_code == 403
            assert denials == [("concurrency", "reports.read")]
            for _ in range(config.max_concurrent_operations - 1):
                app._limits.release()  # pyright: ignore[reportPrivateUsage]  # release only synthetic parallel permits
            if cancelled:
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
            else:
                release.set()
                await asyncio.wait_for(task, 5)


def test_repeated_denials_are_audited_once_a_minute(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    receipts: list[dict[str, Any]] = []
    monkeypatch.setattr(observability, "write_privacy_event", receipts.append)
    monkeypatch.setattr(observability, "_DENIAL_AUDIT_LAST", {}, raising=False)
    for stamp in (0.0, 1.0, 59.0):
        with patch(
            "moneybin.mcp.remote.observability.time.monotonic", return_value=stamp
        ):
            observability.record_denial("rate")
    assert len(receipts) == 1
    with patch("moneybin.mcp.remote.observability.time.monotonic", return_value=60.0):
        observability.record_denial("rate")
        observability.record_denial("disclosure", "reports.read")
        observability.record_revocation()
        observability.record_revocation()
    assert len(receipts) == 5
