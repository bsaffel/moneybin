"""Pinned metadata retrieval bounds wire data, decoding and total elapsed time."""

import asyncio
import gzip
import traceback
from collections.abc import AsyncIterator, Callable, Coroutine
from typing import Any

import httpx2
import pytest

from moneybin.config import RemoteMCPConfig

pytestmark = pytest.mark.unit
DISCOVERY = "https://identity.example.test/.well-known/openid-configuration"
JWKS = "https://identity.example.test/.well-known/jwks.json"


class Body(httpx2.AsyncByteStream):
    """Controlled wire bytes exercise the real client and response lifecycle."""

    def __init__(self, chunks: list[bytes], *, delay: float = 0) -> None:
        """Construct a finite response without accessing the network."""
        self.chunks = chunks
        self.delay = delay
        self.closed = False

    async def __aiter__(self) -> AsyncIterator[bytes]:
        """Yield controlled encoded bytes with optional cooperative latency."""
        for chunk in self.chunks:
            await asyncio.sleep(self.delay)
            yield chunk

    async def aclose(self) -> None:
        self.closed = True


def client(
    handler: Callable[[httpx2.Request], httpx2.Response]
    | Callable[[httpx2.Request], Coroutine[Any, Any, httpx2.Response]],
    *,
    deadline: float = 5,
    limit: int = 262144,
) -> httpx2.AsyncClient:
    from moneybin.mcp.remote.metadata import BoundedMetadataClient

    return BoundedMetadataClient(
        allowed_urls=(DISCOVERY, JWKS),
        config=RemoteMCPConfig(
            metadata_timeout_seconds=deadline, max_metadata_bytes=limit
        ),
        transport=httpx2.MockTransport(handler),
    )


async def test_json_is_buffered_and_stream_closed() -> None:
    body = Body([b'{"keys":', b"[]}"])
    async with client(lambda _: httpx2.Response(200, stream=body)) as http:
        response = await http.get(JWKS)
        assert response.json() == {"keys": []}
        assert response.is_closed
        assert body.closed
    assert http.is_closed


@pytest.mark.parametrize(
    "url",
    [
        "http://identity.example.test/.well-known/jwks.json",
        JWKS + "?extra=1",
        JWKS + "#fragment",
        JWKS + "/",
        "https://other.example.test/.well-known/jwks.json",
        "https://IDENTITY.example.test/.well-known/jwks.json",
        "https://identity.example.test@other.test/.well-known/jwks.json",
    ],
)
@pytest.mark.parametrize("entrypoint", ["get", "request"])
async def test_unapproved_url_never_reaches_transport(
    url: str, entrypoint: str
) -> None:
    def forbidden(_: httpx2.Request) -> httpx2.Response:
        pytest.fail("Unapproved destination reached transport")

    async with client(forbidden) as http:
        with pytest.raises(httpx2.HTTPError):
            if entrypoint == "get":
                await http.get(url)
            else:
                await http.request("GET", url)


async def test_redirect_does_not_reach_destination_and_closes() -> None:
    seen: list[str] = []
    body = Body([b"private"])

    def handler(request: httpx2.Request) -> httpx2.Response:
        seen.append(str(request.url))
        return httpx2.Response(
            302, headers={"location": "https://other.test"}, stream=body
        )

    async with client(handler) as http:
        with pytest.raises(httpx2.HTTPError):
            await http.get(JWKS)
    assert seen == [JWKS]
    assert body.closed


@pytest.mark.parametrize("phase", ["headers", "body", "trickle", "close"])
async def test_one_deadline_covers_headers_body_and_cleanup(phase: str) -> None:
    class HangingClose(Body):
        async def aclose(self) -> None:
            self.closed = True
            if phase == "close":
                await asyncio.Event().wait()

    body = HangingClose(
        [b" "] * 20 if phase == "trickle" else [b"{}"],
        delay=0.01 if phase == "trickle" else (0.1 if phase == "body" else 0),
    )

    async def handler(_: httpx2.Request) -> httpx2.Response:
        if phase == "headers":
            await asyncio.Event().wait()
        return httpx2.Response(200, stream=body)

    before = asyncio.all_tasks()
    async with client(handler, deadline=0.03) as http:
        async with asyncio.timeout(0.3):
            with pytest.raises(httpx2.HTTPError, match="deadline"):
                await http.get(JWKS)
    if phase != "headers":
        assert body.closed
    assert asyncio.all_tasks() == before


@pytest.mark.parametrize("compressed", [False, True])
async def test_decoded_size_is_bounded(compressed: bool) -> None:
    data = b'"' + b"a" * 1000 + b'"'
    wire = gzip.compress(data) if compressed else data
    body = Body([wire[i : i + 7] for i in range(0, len(wire), 7)])
    headers = {"content-encoding": "gzip"} if compressed else {}
    async with client(
        lambda _: httpx2.Response(200, headers=headers, stream=body), limit=100
    ) as http:
        with pytest.raises(httpx2.HTTPError, match="size"):
            await http.get(JWKS)
    assert body.closed


async def test_encoded_size_is_bounded_even_with_small_decoded_body() -> None:
    body = Body([gzip.compress(b"{}")])
    async with client(
        lambda _: httpx2.Response(
            200, headers={"content-encoding": "gzip"}, stream=body
        ),
        limit=16,
    ) as http:
        with pytest.raises(httpx2.HTTPError, match="size"):
            await http.get(JWKS)
    assert body.closed


async def test_gzip_is_decoded_once() -> None:
    body = Body([gzip.compress(b'{"keys":[]}')])
    async with client(
        lambda _: httpx2.Response(
            200, headers={"content-encoding": "gzip"}, stream=body
        )
    ) as http:
        assert (await http.get(JWKS)).json() == {"keys": []}


@pytest.mark.parametrize(
    "data,encoding",
    [
        (b"private invalid json", "identity"),
        (b"private invalid gzip", "gzip"),
        (gzip.compress(b"{}", mtime=0)[:-4], "gzip"),
        (gzip.compress(b"{}", mtime=0) + gzip.compress(b"{}", mtime=0), "gzip"),
        (b"private", "br"),
    ],
)
async def test_bad_content_is_sanitized_and_closed(data: bytes, encoding: str) -> None:
    body = Body([data])
    async with client(
        lambda _: httpx2.Response(
            200, headers={"content-encoding": encoding}, stream=body
        )
    ) as http:
        with pytest.raises(httpx2.HTTPError) as error:
            await http.get(JWKS)
    assert "private" not in "".join(traceback.format_exception(error.value))
    assert body.closed


async def test_transport_failure_does_not_expose_details() -> None:
    def fail(_: httpx2.Request) -> httpx2.Response:
        raise httpx2.ConnectError("private-sentinel")

    async with client(fail) as http:
        with pytest.raises(httpx2.HTTPError) as error:
            await http.get(JWKS)
    assert "private-sentinel" not in "".join(traceback.format_exception(error.value))


@pytest.mark.parametrize("size", [262144, 262145])
async def test_exact_body_size_boundary(size: int) -> None:
    body = Body([b'"' + b"a" * (size - 2) + b'"'])
    async with client(lambda _: httpx2.Response(200, stream=body)) as http:
        if size == 262144:
            assert len((await http.get(JWKS)).content) == 262144
        else:
            with pytest.raises(httpx2.HTTPError):
                await http.get(JWKS)


async def test_prebuffered_transport_cannot_hide_encoded_wire_size() -> None:
    async with client(lambda _: httpx2.Response(200, json={"keys": []})) as http:
        with pytest.raises(httpx2.HTTPError):
            await http.get(JWKS)


@pytest.mark.parametrize("method", ["POST", "HEAD"])
async def test_non_get_requests_never_reach_transport(method: str) -> None:
    def forbidden(_: httpx2.Request) -> httpx2.Response:
        pytest.fail("Non-GET reached transport")

    async with client(forbidden) as http:
        with pytest.raises(httpx2.HTTPError):
            await http.request(method, JWKS)


async def test_redirect_option_cannot_bypass_policy() -> None:
    def forbidden(_: httpx2.Request) -> httpx2.Response:
        pytest.fail("Options bypassed policy")

    async with client(forbidden) as http:
        with pytest.raises(httpx2.HTTPError):
            await http.get(JWKS, follow_redirects=True)


async def test_direct_send_enforces_the_same_destination_boundary() -> None:
    def forbidden(_: httpx2.Request) -> httpx2.Response:
        pytest.fail("Direct send bypassed pinning")

    async with client(forbidden) as http:
        with pytest.raises(httpx2.HTTPError):
            await http.send(httpx2.Request("GET", "https://other.test/jwks"))


async def test_http_failure_does_not_expose_destination_or_body() -> None:
    body = Body([b"private-sentinel"])
    async with client(lambda _: httpx2.Response(500, stream=body)) as http:
        with pytest.raises(httpx2.HTTPError) as error:
            await http.get(JWKS)
    details = "".join(traceback.format_exception(error.value))
    assert "private-sentinel" not in details
    assert JWKS not in details
    assert body.closed


@pytest.mark.parametrize("url", ["", "http://id.test/jwks", JWKS + "#fragment"])
def test_invalid_pin_fails_without_network(url: str) -> None:
    from moneybin.mcp.remote.metadata import BoundedMetadataClient

    with pytest.raises(ValueError):
        BoundedMetadataClient(allowed_urls=(url,), config=RemoteMCPConfig())
