"""Reject ambiguous OAuth resource parameters before maintained OAuth dispatch."""

import asyncio
import json
from urllib.parse import parse_qs

from starlette.types import ASGIApp, Message, Receive, Scope, Send

from moneybin.config import RemoteMCPConfig, validate_remote_url


class ExactResourceGuard:
    """Require one exact resource on authorization and token exchange requests."""

    def __init__(self, app: ASGIApp, *, resource: str, config: RemoteMCPConfig) -> None:
        """Bind one immutable endpoint and finite request-body admission limits."""
        self._app = app
        self._resource = validate_remote_url(resource)
        self._max_bytes = config.max_request_bytes
        self._body_timeout_seconds = config.request_body_timeout_seconds

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Validate raw input and replay an admitted POST body without rewriting it."""
        if scope["type"] != "http" or not (
            (scope["path"] == "/authorize" and scope["method"] in {"GET", "POST"})
            or (scope["path"] == "/token" and scope["method"] == "POST")
        ):
            await self._app(scope, receive, send)
            return
        data: bytes = scope.get("query_string", b"")
        downstream_receive = receive
        if scope["method"] == "POST":
            content_types = [
                value
                for name, value in scope.get("headers", [])
                if name.lower() == b"content-type"
            ]
            if len(content_types) > 1:
                await self._refuse(send, 400, "invalid_request")
                return
            if (
                len(content_types) != 1
                or content_types[0].split(b";", 1)[0].lower().strip()
                != b"application/x-www-form-urlencoded"
            ):
                await self._refuse(send, 415, "invalid_request")
                return
            body = bytearray()
            rejection: int | None = None
            try:
                async with asyncio.timeout(self._body_timeout_seconds):
                    while True:
                        message = await receive()
                        if message["type"] == "http.disconnect":
                            return
                        if message["type"] != "http.request":
                            rejection = 400
                            break
                        chunk = message.get("body", b"")
                        if len(body) + len(chunk) > self._max_bytes:
                            rejection = 413
                            break
                        body.extend(chunk)
                        if not message.get("more_body", False):
                            break
            except TimeoutError:
                await self._refuse(send, 408, "invalid_request")
                return
            if rejection is not None:
                await self._refuse(send, rejection, "invalid_request")
                return
            data = bytes(body)
            replayed = False

            async def replay() -> Message:
                nonlocal replayed
                if not replayed:
                    replayed = True
                    return {"type": "http.request", "body": data, "more_body": False}
                return await receive()

            downstream_receive = replay
        if len(data) > self._max_bytes:
            await self._refuse(send, 413, "invalid_request")
            return
        try:
            fields = parse_qs(
                data.decode("utf-8"),
                keep_blank_values=True,
                errors="strict",
                max_num_fields=1000,
            )
        except (UnicodeError, ValueError):
            await self._refuse(send, 400, "invalid_request")
            return
        if fields.get("resource") != [self._resource]:
            await self._refuse(send, 400, "invalid_target")
            return
        await self._app(scope, downstream_receive, send)

    @staticmethod
    async def _refuse(send: Send, status: int, error: str) -> None:
        await send({
            "type": "http.response.start",
            "status": status,
            "headers": [
                (b"content-type", b"application/json"),
                (b"cache-control", b"no-store"),
            ],
        })
        await send({
            "type": "http.response.body",
            "body": json.dumps({"error": error}).encode(),
        })
