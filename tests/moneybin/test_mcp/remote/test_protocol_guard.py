"""Exact OAuth resource admission precedes dispatch without changing valid bodies."""

import asyncio
import json
from urllib.parse import urlencode

import pytest
from starlette.types import Message, Receive, Scope, Send

from moneybin.config import RemoteMCPConfig

pytestmark = pytest.mark.unit
RESOURCE = "https://resource.example.test/mcp"


async def dispatch(
    path: str = "/authorize",
    method: str = "GET",
    *,
    query: bytes = b"",
    chunks: list[bytes] | None = None,
    headers: list[tuple[bytes, bytes]] | None = None,
    limit: int = 1048576,
    stalled: bool = False,
    disconnected: bool = False,
    response_delay: float = 0,
) -> tuple[list[Message], bytes | None]:
    from moneybin.mcp.remote.protocol_guard import ExactResourceGuard

    sent: list[Message] = []
    received: bytes | None = None
    pending = list(chunks or [b""])

    async def receive() -> Message:
        if stalled:
            await asyncio.Event().wait()
        if disconnected:
            return {"type": "http.disconnect"}
        return {
            "type": "http.request",
            "body": pending.pop(0),
            "more_body": bool(pending),
        }

    async def send(message: Message) -> None:
        sent.append(message)
        if message["type"] == "http.response.start":
            await asyncio.sleep(response_delay)

    async def app(_scope: Scope, receive: Receive, send: Send) -> None:
        nonlocal received
        body = bytearray()
        while True:
            message = await receive()
            body.extend(message.get("body", b""))
            if not message.get("more_body", False):
                break
        received = bytes(body)
        await send({"type": "http.response.start", "status": 204, "headers": []})

    guard = ExactResourceGuard(
        app,
        resource=RESOURCE,
        config=RemoteMCPConfig(
            max_request_bytes=limit, request_body_timeout_seconds=0.02
        ),
    )
    await guard(
        {
            "type": "http",
            "path": path,
            "method": method,
            "query_string": query,
            "headers": headers
            if headers is not None
            else [(b"content-type", b"application/x-www-form-urlencoded")],
        },
        receive,
        send,
    )
    return sent, received


@pytest.mark.parametrize(
    "path,method", [("/authorize", "GET"), ("/authorize", "POST"), ("/token", "POST")]
)
async def test_exact_resource_reaches_dispatch_with_unchanged_body(
    path: str, method: str
) -> None:
    data = urlencode({"resource": RESOURCE, "state": "opaque"}).encode()
    sent, received = await dispatch(
        path,
        method,
        query=data if method == "GET" else b"",
        chunks=[data] if method == "POST" else None,
    )
    assert sent[0]["status"] == 204
    assert received == (data if method == "POST" else b"")


@pytest.mark.parametrize(
    "method,path", [("GET", "/authorize"), ("POST", "/authorize"), ("POST", "/token")]
)
@pytest.mark.parametrize(
    "resource",
    [
        None,
        "",
        RESOURCE + "/",
        RESOURCE + "?query=1",
        RESOURCE + "#fragment",
        "https://other.test/mcp",
    ],
)
async def test_missing_or_aliased_resource_denies_before_dispatch(
    method: str, path: str, resource: str | None
) -> None:
    data = urlencode({"resource": resource} if resource is not None else {}).encode()
    sent, received = await dispatch(path, method, query=data, chunks=[data])
    assert received is None
    assert sent[0]["status"] == 400
    assert json.loads(sent[1]["body"]) == {"error": "invalid_target"}
    assert (b"cache-control", b"no-store") in sent[0]["headers"]


@pytest.mark.parametrize("method", ["GET", "POST"])
async def test_duplicate_resource_is_not_collapsed(method: str) -> None:
    data = urlencode([("resource", RESOURCE), ("resource", RESOURCE)]).encode()
    sent, received = await dispatch(method=method, query=data, chunks=[data])
    assert sent[0]["status"] == 400
    assert received is None


@pytest.mark.parametrize(
    "headers",
    [
        [],
        [(b"content-type", b"application/json")],
        [
            (b"content-type", b"application/x-www-form-urlencoded"),
            (b"Content-Type", b"application/x-www-form-urlencoded"),
        ],
    ],
)
async def test_non_form_or_duplicate_content_type_denies(
    headers: list[tuple[bytes, bytes]],
) -> None:
    sent, received = await dispatch(
        method="POST",
        headers=headers,
        chunks=[urlencode({"resource": RESOURCE}).encode()],
    )
    assert sent[0]["status"] in {400, 415}
    assert received is None


async def test_chunked_body_is_replayed_once_unchanged() -> None:
    data = urlencode({"resource": RESOURCE, "code": "opaque"}).encode()
    sent, received = await dispatch(
        method="POST", chunks=[data[:3], data[3:9], data[9:]]
    )
    assert sent[0]["status"] == 204
    assert received == data


@pytest.mark.parametrize("method", ["GET", "POST"])
async def test_actual_size_limit_ignores_missing_content_length(method: str) -> None:
    data = urlencode({"resource": RESOURCE}).encode()
    for limit, status in [(len(data), 204), (len(data) - 1, 413)]:
        sent, received = await dispatch(
            method=method, query=data, chunks=[data[:8], data[8:]], limit=limit
        )
        assert sent[0]["status"] == status
        assert (received is not None) == (status == 204)


@pytest.mark.parametrize("data", [b"resource=%FF", b"\xff", b"x=1&" * 1001])
async def test_invalid_text_or_excessive_form_fields_deny(data: bytes) -> None:
    sent, received = await dispatch(method="POST", chunks=[data])
    assert sent[0]["status"] == 400
    assert received is None


async def test_stalled_request_body_has_a_total_deadline() -> None:
    async with asyncio.timeout(0.3):
        sent, received = await dispatch(method="POST", stalled=True)
    assert sent[0]["status"] == 408
    assert received is None


async def test_slow_rejection_send_is_not_a_second_body_timeout_response() -> None:
    sent, received = await dispatch(
        method="POST", chunks=[b"oversize"], limit=1, response_delay=0.04
    )
    assert [m["status"] for m in sent if m["type"] == "http.response.start"] == [413]
    assert received is None


@pytest.mark.parametrize("size,status", [(1048576, 204), (1048577, 413)])
async def test_exact_default_request_size_boundary(size: int, status: int) -> None:
    prefix = urlencode({"resource": RESOURCE}).encode() + b"&x="
    data = prefix + b"a" * (size - len(prefix))
    sent, _ = await dispatch(method="POST", chunks=[data])
    assert sent[0]["status"] == status


async def test_disconnect_never_reaches_oauth_dispatch() -> None:
    sent, received = await dispatch(method="POST", disconnected=True)
    assert sent == []
    assert received is None


@pytest.mark.parametrize(
    "path,method",
    [
        ("/mcp", "POST"),
        ("/revoke", "POST"),
        ("/token", "GET"),
        ("/auth/callback", "GET"),
    ],
)
async def test_other_routes_pass_without_resource_policy(
    path: str, method: str
) -> None:
    sent, received = await dispatch(path, method, chunks=[b"original"])
    assert sent[0]["status"] == 204
    assert received == b"original"
