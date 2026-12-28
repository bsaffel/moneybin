"""Pinned identity metadata with bounded wire bytes, decoding and elapsed time."""

from __future__ import annotations

import asyncio
import json
import zlib
from collections.abc import AsyncGenerator, Iterable
from typing import Any

import httpx2

from moneybin.config import RemoteMCPConfig


class MetadataFetchError(httpx2.HTTPError):
    """Identity metadata could not be retrieved within its approved boundary."""


class BoundedMetadataClient(httpx2.AsyncClient):
    """Only fetch operator-pinned discovery/JWKS URLs; construction performs no IO."""

    def __init__(
        self,
        *,
        allowed_urls: Iterable[str],
        config: RemoteMCPConfig,
        transport: httpx2.AsyncBaseTransport | None = None,
    ) -> None:
        """Pin exact URLs and use validated profile limits, including cleanup time."""
        self._approved_urls = frozenset(allowed_urls)
        try:
            if not self._approved_urls or any(
                str(httpx2.URL(url)) != url
                or httpx2.URL(url).scheme != "https"
                or not httpx2.URL(url).host
                or httpx2.URL(url).userinfo
                or httpx2.URL(url).fragment
                for url in self._approved_urls
            ):
                raise ValueError("Metadata URLs must be exact HTTPS URLs")
        except httpx2.InvalidURL:
            raise ValueError("Metadata URLs must be exact HTTPS URLs") from None
        self._deadline_seconds = config.metadata_timeout_seconds
        self._max_bytes = config.max_metadata_bytes
        super().__init__(
            transport=transport,
            timeout=self._deadline_seconds,
            follow_redirects=False,
            trust_env=False,
            limits=httpx2.Limits(max_connections=2, max_keepalive_connections=2),
            headers={"accept-encoding": "identity", "accept": "application/json"},
        )

    async def get(self, url: httpx2.URL | str, **kwargs: Any) -> httpx2.Response:
        """Reject aliases and per-request options before HTTPX normalizes URLs."""
        return await self.request("GET", url, **kwargs)

    async def request(
        self, method: str, url: httpx2.URL | str, **kwargs: Any
    ) -> httpx2.Response:
        """Keep inherited request entry points within the same pinned boundary."""
        if method != "GET" or str(url) not in self._approved_urls or kwargs:
            raise MetadataFetchError("Metadata request is not approved")
        return await self.send(self.build_request("GET", url))

    async def send(self, request: httpx2.Request, **kwargs: Any) -> httpx2.Response:
        """Buffer encoded and decoded bytes under one cooperative total deadline."""
        if request.method != "GET" or str(request.url) not in self._approved_urls:
            raise MetadataFetchError("Metadata request is not approved")
        if kwargs.get("follow_redirects", False) not in (
            False,
            httpx2.USE_CLIENT_DEFAULT,
        ) or kwargs.get("auth") not in (None, httpx2.USE_CLIENT_DEFAULT):
            raise MetadataFetchError("Metadata request options are not approved")
        deadline = asyncio.get_running_loop().time() + self._deadline_seconds
        try:
            async with asyncio.timeout_at(deadline):
                response = await super().send(
                    request, stream=True, follow_redirects=False
                )
                try:
                    if not response.is_success:
                        raise MetadataFetchError("Metadata HTTP status rejected")
                    body = await self._read_body(response, deadline)
                    json.loads(body)
                    return httpx2.Response(
                        response.status_code,
                        content=body,
                        headers={"content-type": "application/json"},
                        request=request,
                    )
                finally:
                    # Re-arm cancellation when reading already consumed the deadline.
                    async with asyncio.timeout_at(deadline):
                        await response.aclose()
        except MetadataFetchError:
            raise
        except TimeoutError:
            raise MetadataFetchError("Metadata deadline exceeded") from None
        except (
            httpx2.HTTPError,
            httpx2.StreamError,
            ValueError,
            RecursionError,
            zlib.error,
        ):
            raise MetadataFetchError("Metadata fetch failed") from None

    async def _read_body(self, response: httpx2.Response, deadline: float) -> bytes:
        if response.is_stream_consumed or not isinstance(
            response.stream, httpx2.AsyncByteStream
        ):
            raise MetadataFetchError("Metadata encoded stream is unavailable")
        encoding = response.headers.get("content-encoding", "identity").lower().strip()
        if encoding not in {"identity", "gzip"}:
            raise MetadataFetchError("Metadata content encoding rejected")
        decoder = (
            zlib.decompressobj(16 + zlib.MAX_WBITS) if encoding == "gzip" else None
        )
        encoded_size = 0
        body = bytearray()
        # Raw public stream iteration avoids aiter_raw's unbounded implicit close.
        iterator = response.stream.__aiter__()
        try:
            async for chunk in iterator:
                encoded_size += len(chunk)
                if encoded_size > self._max_bytes:
                    raise MetadataFetchError("Metadata body size exceeded")
                if decoder:
                    chunk = decoder.decompress(chunk, self._max_bytes - len(body) + 1)
                body.extend(chunk)
                if len(body) > self._max_bytes:
                    raise MetadataFetchError("Metadata body size exceeded")
        finally:
            if isinstance(iterator, AsyncGenerator):
                async with asyncio.timeout_at(deadline):
                    await iterator.aclose()
        if decoder and (not decoder.eof or decoder.unused_data):
            raise MetadataFetchError("Metadata content encoding rejected")
        return bytes(body)
