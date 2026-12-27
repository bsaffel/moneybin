"""Profile-bound routes for a temporary SetupLaunch."""

from typing import Any

from pydantic.json_schema import models_json_schema
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route
from starlette.types import Receive, Scope, Send

from moneybin.services.assistant_setup.models import LaunchContext
from moneybin.setup_http.errors import ERRORS, SetupError, error
from moneybin.setup_http.schemas import (
    ETAG_PATTERN,
    KEY_PATTERN,
    ROOT,
    CreateSession,
    SessionStatus,
)
from moneybin.setup_http.sessions import Sessions

_RESOURCE = ROOT + "/{id}"
_ROUTES = {
    ROOT: ("POST",),
    _RESOURCE: ("GET", "DELETE"),
    _RESOURCE + "/checks": ("POST",),
    _RESOURCE + "/finish": ("POST",),
}
_ERROR_STATUSES = sorted({status for status, _ in ERRORS.values()})


class _UnknownAPI:
    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        await error("not_found")(scope, receive, send)


def setup_routes(*, profile: str, launch_context: LaunchContext) -> list[Route]:
    """Build the local workflow routes for one trusted invocation."""
    sessions = Sessions(profile, launch_context)

    async def context(request: Request) -> Response:
        if request.scope["query_string"]:
            return Response(status_code=400)
        return JSONResponse({
            "profile": sessions.profile,
            "launch_context": sessions.context,
        })

    routes = [
        Route(path, sessions.handle, methods=methods)
        for path, methods in _ROUTES.items()
    ]
    routes.append(Route("/context", context, methods=["GET"], include_in_schema=False))
    routes.append(Route("/api/{path:path}", _UnknownAPI(), include_in_schema=False))
    return routes


def _content(name: str) -> dict[str, Any]:
    return {
        "content": {
            "application/json": {"schema": {"$ref": f"#/components/schemas/{name}"}}
        }
    }


def _operation(path: str, method: str) -> dict[str, Any]:
    create = path == ROOT
    parameters: list[dict[str, Any]] = []
    if not create:
        parameters.append({
            "in": "path",
            "name": "id",
            "required": True,
            "schema": {"type": "string"},
        })
    for header, pattern, required in (
        ("Origin", None, method != "GET"),
        ("If-Match", ETAG_PATTERN, not create and method != "GET"),
        ("Idempotency-Key", KEY_PATTERN, method == "POST"),
    ):
        if required:
            schema = {"type": "string"}
            if pattern:
                schema["pattern"] = pattern
            parameters.append({
                "in": "header",
                "name": header,
                "required": True,
                "schema": schema,
            })

    responses: dict[str, Any] = {
        str(status): {"$ref": f"#/components/responses/Error{status}"}
        for status in _ERROR_STATUSES
        if status in (400, 401, 403, 404, 410)
        or (status == 409 and method == "POST")
        or (status == 412 and not create and method != "GET")
        or (status == 503 and path.endswith("/checks"))
    }
    operation: dict[str, Any] = {"parameters": parameters, "responses": responses}
    if method == "DELETE":
        responses["204"] = {"description": "Cancelled. The launch is closed."}
    else:
        headers = {
            "ETag": {
                "required": True,
                "schema": {"type": "string", "pattern": ETAG_PATTERN},
            }
        }
        if create:
            operation["requestBody"] = {"required": True, **_content("CreateSession")}
            headers["Location"] = {"required": True, "schema": {"type": "string"}}
        responses["201" if create else "200"] = {
            "description": "The requested session revision.",
            "headers": headers,
            **_content("SessionStatus"),
        }
    return operation


def _error_description(status: int) -> str:
    if status == 503:
        return (
            "An `unavailable` response leaves the session revision unchanged. "
            "When `next_action` is `retry`, send a new POST to `/checks` with a "
            "fresh `Idempotency-Key` and the current ETag in `If-Match`. "
            "Repeating the original request with the same key only replays the 503."
        )
    return ", ".join(code for code, (value, _) in ERRORS.items() if value == status)


def openapi() -> dict[str, Any]:
    """Export the local contract without starting or registering a listener."""
    _, definitions = models_json_schema(
        [
            (CreateSession, "validation"),
            (SessionStatus, "serialization"),
            (SetupError, "serialization"),
        ],
        ref_template="#/components/schemas/{model}",
    )
    schemas = definitions["$defs"]
    schemas["CreateSession"]["examples"] = [{"assistant": "claude", "mode": "local"}]
    schemas["SessionStatus"]["examples"] = [
        {
            "id": "example-attempt",
            "revision": 1,
            "profile": "example",
            "assistant": "claude",
            "mode": "local",
            "launch_context": "cli",
            "phase": "pending",
            "checks": [],
            "handoff": None,
            "next_action": "run_checks",
            "retry_after_seconds": 2,
        }
    ]
    schemas["SetupError"]["examples"] = [
        {"code": code, "next_action": action} for code, (_, action) in ERRORS.items()
    ]
    return {
        "openapi": "3.1.1",
        "info": {
            "title": "MoneyBin local setup",
            "version": "1.0.0",
            "description": (
                "Temporary IPv4 loopback browser only. The launch cookie with a random "
                "per-launch name and the tab proof are both required. Mutations require "
                "the exact launch origin. Only creation accepts a body. No query strings. "
                "Use a distinct key per POST and replay unchanged requests only while "
                "the launch remains open. Finish acknowledges a handoff and closes setup."
            ),
        },
        "security": [{"TabProof": []}],
        "components": {
            "securitySchemes": {
                "TabProof": {
                    "type": "apiKey",
                    "in": "header",
                    "name": "X-MoneyBin-Proof",
                    "description": "Valid only with the HttpOnly cookie set by this launch.",
                },
            },
            "schemas": schemas,
            "responses": {
                f"Error{status}": {
                    "description": _error_description(status),
                    **_content("SetupError"),
                }
                for status in _ERROR_STATUSES
            },
        },
        "paths": {
            path: {method.lower(): _operation(path, method) for method in methods}
            for path, methods in _ROUTES.items()
        },
    }
