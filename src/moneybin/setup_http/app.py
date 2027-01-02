"""Profile-bound routes for a temporary SetupLaunch."""

from typing import Any

from pydantic.json_schema import models_json_schema
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route
from starlette.types import Receive, Scope, Send

from moneybin.services.assistant_setup.connection import ConnectionCheck, GuidedSetup
from moneybin.services.assistant_setup.models import LaunchContext
from moneybin.setup_http.errors import ERRORS, CheckInProgress, SetupError, error
from moneybin.setup_http.schemas import (
    CONNECTIONS,
    ETAG_PATTERN,
    KEY_PATTERN,
    ROOT,
    STATUS,
    ConnectionPage,
    ConnectionSessionStatus,
    CreateConnectionSession,
    CreateSession,
    Decision,
    PageRequest,
    PairingProof,
    Publication,
    RuntimeStatus,
    SessionStatus,
    Unlock,
)
from moneybin.setup_http.sessions import Sessions

_RESOURCE = ROOT + "/{id}"
_PAIRING = tuple(
    _RESOURCE + "/" + suffix
    for suffix in ("pairings", "decisions", "unlocks", "verifications")
)
_GUIDED = (*_PAIRING, _RESOURCE + "/preparations", _RESOURCE + "/publication-requests")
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


def setup_routes(
    *,
    profile: str,
    launch_context: LaunchContext,
    connection_check: ConnectionCheck | None = None,
    guided_setup: GuidedSetup | None = None,
    configured: bool = False,
) -> list[Route]:
    """Build the local workflow routes for one trusted invocation."""
    sessions = Sessions(profile, launch_context, connection_check, guided_setup)

    async def context(request: Request) -> Response:
        if request.scope["query_string"]:
            return Response(status_code=400)
        return JSONResponse({
            "profile": sessions.profile,
            "launch_context": sessions.context,
            **({"configured": True} if configured else {}),
            **({"guided": True} if guided_setup is not None else {}),
        })

    routes = [
        Route(path, sessions.handle, methods=methods)
        for path, methods in _ROUTES.items()
    ]
    if guided_setup is not None:
        routes.extend(
            Route(path, sessions.handle, methods=["POST"])
            for path in (_PAIRING if configured else _GUIDED)
        )
    if connection_check is not None or guided_setup is not None:
        routes.extend(
            Route(path, sessions.handle, methods=["GET"])
            for path in (STATUS, CONNECTIONS)
        )
    routes.append(Route("/context", context, methods=["GET"], include_in_schema=False))
    routes.append(Route("/api/{path:path}", _UnknownAPI(), include_in_schema=False))
    return routes


def _content(*names: str) -> dict[str, Any]:
    refs = [{"$ref": f"#/components/schemas/{name}"} for name in names]
    schema = refs[0] if len(refs) == 1 else {"oneOf": refs}
    return {"content": {"application/json": {"schema": schema}}}


def _operation(path: str, method: str, *, injected: bool = False) -> dict[str, Any]:
    create = path == ROOT
    parameters: list[dict[str, Any]] = []
    if "{id}" in path:
        parameters.append({
            "in": "path",
            "name": "id",
            "required": True,
            "schema": {"type": "string"},
        })
    if path == CONNECTIONS:
        for name, schema in PageRequest.model_json_schema()["properties"].items():
            parameters.append({"in": "query", "name": name, "schema": schema})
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
            body = (
                _content("CreateSession", "CreateConnectionSession")
                if injected
                else _content("CreateSession")
            )
            operation["requestBody"] = {"required": True, **body}
            headers["Location"] = {"required": True, "schema": {"type": "string"}}
        if path == STATUS:
            content = _content("RuntimeStatus")
        elif path == CONNECTIONS:
            content = _content("ConnectionPage")
        elif injected and not path.endswith("/finish"):
            content = _content("SessionStatus", "ConnectionSessionStatus")
        else:
            content = _content("SessionStatus")
        responses["201" if create else "200"] = {
            "description": "The last checked revision."
            if path in (STATUS, CONNECTIONS)
            else "The requested session revision.",
            "headers": headers,
            **content,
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


def connection_openapi() -> dict[str, Any]:
    """Describe the injected checker contract without changing installed routes."""
    spec = openapi()
    spec["info"].update(
        title="MoneyBin setup with an injected connection checker",
        description=(
            "Test dependencies only. The launch cookie and tab proof are required. "
            "Only creation accepts a body. Only connections accepts query parameters. "
            "An explicit check replaces both projections and invalidates prior cursors. "
            "Live sessions cannot finish. No access is granted."
        ),
    )
    _, definitions = models_json_schema(
        [
            (CreateConnectionSession, "validation"),
            (ConnectionSessionStatus, "serialization"),
            (RuntimeStatus, "serialization"),
            (ConnectionPage, "serialization"),
            (CheckInProgress, "serialization"),
        ],
        ref_template="#/components/schemas/{model}",
    )
    spec["components"]["schemas"].update(definitions["$defs"])
    spec["components"]["responses"]["Error409"].update(
        _content("SetupError", "CheckInProgress"),
        description=_error_description(409) + ", check_in_progress",
    )
    spec["paths"] = {
        path: {
            method.lower(): _operation(path, method, injected=True)
            for method in methods
        }
        for path, methods in {
            **_ROUTES,
            STATUS: ("GET",),
            CONNECTIONS: ("GET",),
        }.items()
    }
    return spec


def guided_openapi(*, configured: bool = False) -> dict[str, Any]:
    """Describe the configured launcher or the full offline workflow."""
    spec = connection_openapi()
    spec["info"].update(
        title="MoneyBin live connection setup"
        if configured
        else "MoneyBin offline guided setup",
        description=(
            "Require the launch cookie and tab proof. "
            "Only connections accepts query parameters. Pairings, decisions, "
            "unlocks and verifications are single use. "
            "Replaying a successful POST to one of these endpoints returns 409. "
            "Verification requires fresh client evidence. Finish rechecks that evidence "
            "before closing setup. Closing setup preserves access decisions."
        ),
    )
    _, definitions = models_json_schema(
        [
            (Publication, "validation"),
            (PairingProof, "serialization"),
            (Decision, "validation"),
            (Unlock, "validation"),
        ],
        ref_template="#/components/schemas/{model}",
    )
    spec["components"]["schemas"].update(definitions["$defs"])
    finish = spec["paths"][_RESOURCE + "/finish"]["post"]["responses"]
    finish["200"].update(_content("SessionStatus", "ConnectionSessionStatus"))
    for path in _PAIRING if configured else _GUIDED:
        operation = _operation(path, "POST", injected=True)
        responses = operation["responses"]
        responses["503"] = {"$ref": "#/components/responses/Error503"}
        if path.endswith("/publication-requests"):
            operation["requestBody"] = {"required": True, **_content("Publication")}
        if path.endswith("/pairings"):
            responses["200"].update(
                _content("PairingProof"), description="One-use form proof."
            )
        elif path.endswith("/verifications"):
            responses.pop("503")
            responses["200"].update(_content("ConnectionSessionStatus"))
        elif path.endswith(("/decisions", "/unlocks")):
            name = "Decision" if path.endswith("/decisions") else "Unlock"
            operation["requestBody"] = {"required": True, **_content(name)}
            responses["200"].update(_content("ConnectionSessionStatus"))
        else:
            accepted = responses["202"] = responses.pop("200")
            accepted.update(_content("ConnectionSessionStatus"))
            accepted["headers"]["Location"] = {
                "required": True,
                "schema": {"type": "string"},
            }
        spec["paths"][path] = {"post": operation}
    return spec
