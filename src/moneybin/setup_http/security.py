"""One launch, one tab. Authority never survives the listener."""

import asyncio
import secrets
import time
from collections.abc import Callable, Sequence
from datetime import UTC, datetime, timedelta
from importlib.resources import files
from typing import Literal

from starlette.datastructures import MutableHeaders
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import BaseRoute, Router
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from moneybin.setup_http.errors import error

LaunchOutcome = Literal["completed", "cancelled", "expired", "blocked"]
_BOOTSTRAP_SECONDS = 60
_IDLE_SECONDS = 600
_ABSOLUTE_SECONDS = 1800
_TOKEN_BYTES = 32
_HEADERS = {
    "Cache-Control": "no-store",
    "Referrer-Policy": "no-referrer",
    "X-Content-Type-Options": "nosniff",
    "X-Frame-Options": "DENY",
    "Cross-Origin-Opener-Policy": "same-origin",
    "Cross-Origin-Resource-Policy": "same-origin",
    "Content-Security-Policy": (
        "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; "
        "frame-ancestors 'none'; form-action 'none'; base-uri 'none'"
    ),
}
_ASSETS = {
    "/": ("setup.html", "text/html"),
    "/bootstrap.js": ("bootstrap.js", "text/javascript"),
    "/setup.css": ("setup.css", "text/css"),
}


def _matches(values: list[str], expected: str | None) -> bool:
    return (
        expected is not None
        and len(values) == 1
        and values[0].isascii()
        and secrets.compare_digest(values[0], expected)
    )


class SetupLaunch:
    """Own the in-memory state of one single-event-loop server."""

    def __init__(self, port: int, *, clock: Callable[[], float] = time.monotonic):
        """Start the bootstrap deadline for an already bound port."""
        self._host = f"127.0.0.1:{port}"
        self._origin = f"http://{self._host}"
        self._clock = clock
        start = clock()
        self._absolute = start + _ABSOLUTE_SECONDS
        self._deadline = start + _BOOTSTRAP_SECONDS
        self._fragment: str | None = secrets.token_urlsafe(_TOKEN_BYTES)
        self._name = f"moneybin_setup_{secrets.token_hex(16)}"
        self._cookie: str | None = None
        self._proof: str | None = None
        self._outcome: LaunchOutcome | None = None
        self.on_close: Callable[[LaunchOutcome], None] | None = None
        self.cleanup: asyncio.Task[None] | None = None
        self.handoff_target: str | None = None
        self._workflows: set[asyncio.Task[None]] = set()

    @property
    def origin(self) -> str:
        """The exact bound origin, independent of request headers."""
        return self._origin

    @property
    def url(self) -> str:
        """Pass only to the local browser opener."""
        return f"{self._origin}/#{self._fragment or ''}"

    @property
    def review_deadline(self) -> datetime:
        """Freeze the current deadline before later activity extends idle time."""
        return datetime.now(UTC) + timedelta(seconds=self._deadline - self._clock())

    @property
    def outcome(self) -> LaunchOutcome | None:
        """Enforce expiry both between requests and at admission."""
        if self._outcome is None and self._clock() >= self._deadline:
            self.close("expired")
        return self._outcome

    def close(self, outcome: LaunchOutcome) -> None:
        """Revoke authority immediately, retaining the first terminal result."""
        if self._outcome is not None:
            return
        self._outcome = outcome
        self._fragment = self._cookie = self._proof = None
        self.handoff_target = None
        for task in self._workflows:
            if task is not asyncio.current_task():
                task.cancel()
        if self.on_close is not None:
            self.on_close(outcome)

    def app(self, routes: Sequence[BaseRoute]) -> ASGIApp:
        """Put every workflow handler behind the same admission checks."""
        router = Router(routes, redirect_slashes=False)

        async def dispatch(scope: Scope, receive: Receive, send: Send) -> None:
            request = Request(scope)
            status = None

            async def private_send(message: Message) -> None:
                nonlocal status
                if message["type"] == "http.response.start":
                    headers = MutableHeaders(scope=message)
                    for name in set(headers):
                        if name.startswith("access-control-"):
                            del headers[name]
                    headers.update(_HEADERS)
                    status = message["status"]
                    if (
                        status == 200
                        and scope["path"] == "/handoff"
                        and self.handoff_target
                    ):
                        headers["Referrer-Policy"] = "strict-origin"
                        headers["Content-Security-Policy"] = (
                            "default-src 'none'; script-src 'self'; style-src 'self'; "
                            "frame-ancestors 'none'; base-uri 'none'; "
                            f"form-action {self.handoff_target};"
                        )
                await send(message)

            try:
                response = self._admit(request)
                if response is not None:
                    await response(scope, receive, private_send)
                    return
                request.state.launch = self
                # Cancel the workflow without cancelling its ASGI response owner.
                async with asyncio.TaskGroup() as group:
                    workflow = group.create_task(router(scope, receive, private_send))
                    self._workflows.add(workflow)
                    workflow.add_done_callback(self._workflows.discard)
                if workflow.cancelled() and status is None:
                    response = (
                        error("expired")
                        if scope["path"].startswith("/api/")
                        else Response(status_code=410)
                    )
                    await response(scope, receive, private_send)
                if (
                    self.outcome is None
                    and request.method not in ("GET", "HEAD")
                    and not getattr(request.state, "replayed", False)
                    and status is not None
                    and 200 <= status < 300
                ):
                    self._touch()
            except Exception:
                # Uvicorn logs unhandled exceptions, including request-derived text.
                self.close("blocked")
                if status is None:
                    await Response(status_code=500, headers=_HEADERS)(
                        scope, receive, send
                    )

        return dispatch

    def _touch(self) -> None:
        self._deadline = min(self._absolute, self._clock() + _IDLE_SECONDS)

    def _admit(self, request: Request) -> Response | None:
        api = request.scope["path"].startswith("/api/")
        headers = request.headers
        origins = headers.getlist("origin")
        read = request.method in ("GET", "HEAD")
        if (
            headers.getlist("host") != [self._host]
            or ((origins or not read) and origins != [self._origin])
            or any(k == "forwarded" or k.startswith("x-forwarded-") for k in headers)
        ):
            return error("denied") if api else Response(status_code=403)
        if self.outcome is not None:
            return error("expired") if api else Response(status_code=410)
        path = request.scope["path"]
        if (path in _ASSETS or path == "/bootstrap") and request.scope["query_string"]:
            return Response(status_code=400)
        if read and path in _ASSETS:
            name, media_type = _ASSETS[path]
            asset = files(__package__).joinpath("static", name).read_bytes()
            return Response(asset, media_type=media_type)
        if request.method == "POST" and path == "/bootstrap":
            if not _matches(headers.getlist("x-moneybin-launch"), self._fragment):
                return Response(status_code=401)
            # No await between comparison and consumption, including concurrent POSTs.
            self._fragment = None
            self._cookie = secrets.token_urlsafe(_TOKEN_BYTES)
            self._proof = secrets.token_urlsafe(_TOKEN_BYTES)
            self._touch()
            response = JSONResponse({"proof": self._proof})
            response.set_cookie(
                self._name, self._cookie, httponly=True, samesite="strict"
            )
            return response
        cookies = [
            part.strip().partition("=")[2]
            for value in headers.getlist("cookie")
            for part in value.split(";")
            if part.strip().partition("=")[0] == self._name
        ]
        # Top-level navigation cannot attach a tab proof. Serve only a static,
        # empty form. Minting a proof still requires the authenticated POST.
        if (
            self.handoff_target
            and request.method == "GET"
            and path in ("/handoff", "/handoff.js")
            and not request.scope["query_string"]
            and _matches(cookies, self._cookie)
            and headers.getlist("sec-fetch-site") == ["same-origin"]
        ):
            name, media_type = (
                ("handoff.html", "text/html")
                if path == "/handoff"
                else ("handoff.js", "text/javascript")
            )
            return Response(
                files(__package__).joinpath("static", name).read_bytes(),
                media_type=media_type,
            )
        if not _matches(cookies, self._cookie) or not _matches(
            headers.getlist("x-moneybin-proof"), self._proof
        ):
            return (
                error("authentication_required") if api else Response(status_code=401)
            )
        if request.method == "DELETE" and path == "/bootstrap":
            self.close("cancelled")
            response = Response(status_code=204)
            response.delete_cookie(self._name, httponly=True, samesite="strict")
            return response
        return None
