"""Assemble an authenticated remote app without starting a listener or opening data."""

from __future__ import annotations

import asyncio
import json
from typing import Any, cast

from fastmcp import FastMCP
from fastmcp.server.dependencies import get_access_token, get_http_request
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from mcp.server.auth.middleware.bearer_auth import AuthenticatedUser
from pydantic import BaseModel, JsonValue
from starlette.middleware import Middleware as HTTPMiddleware
from starlette.requests import Request
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from moneybin.config import RemoteMCPConfig, get_current_profile
from moneybin.mcp.remote.auth import RemoteOIDCProxy
from moneybin.mcp.remote.authority import RemoteAccessDeniedError, RemoteAuthority
from moneybin.mcp.remote.chatgpt import chatgpt_callback
from moneybin.mcp.remote.context import remote_request_scope
from moneybin.mcp.remote.egress import GuardedSend, RequestHolder
from moneybin.mcp.remote.limits import RemoteLimitError, RemoteLimits
from moneybin.mcp.remote.observability import RemoteObservation
from moneybin.mcp.remote.pairing import PAIR_PATH
from moneybin.mcp.remote.policy import authorize_operation, resolve_operation
from moneybin.mcp.remote.protocol_guard import ExactResourceGuard
from moneybin.privacy.authorization import VerifiedConnection
from moneybin.services.remote_access.models import ProfileDeployment

HOLDER_SCOPE_KEY = "moneybin.remote.request"
_OBSERVATION_SCOPE_KEY = "moneybin.remote.observation"
_PROTOCOL_METHODS = frozenset({
    "initialize",
    "ping",
    "tools/list",
    "resources/list",
    "resources/templates/list",
    "prompts/list",
    "notifications/initialized",
    "notifications/cancelled",
})


def _observation() -> RemoteObservation | None:
    try:
        value = get_http_request().scope.get(_OBSERVATION_SCOPE_KEY)
    except RuntimeError:
        return None
    return value if isinstance(value, RemoteObservation) else None


class UnverifiedRateGuard:
    """Spend anonymous RPC budget after the maintained bearer verifier runs."""

    def __init__(self, app: ASGIApp, *, limits: RemoteLimits) -> None:
        """Compose inside maintained HTTP authentication without inspecting headers."""
        self._app = app
        self._limits = limits

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Only the SDK's verified user type bypasses this anonymous RPC budget."""
        if (
            scope["type"] == "http"
            and scope["path"] == "/mcp"
            and not isinstance(scope.get("user"), AuthenticatedUser)
            and not await self._limits.anonymous()
        ):
            observation = scope.get(_OBSERVATION_SCOPE_KEY)
            if isinstance(observation, RemoteObservation):
                observation.deny("rate")
            await _refuse(send, 429)
            return
        await self._app(scope, receive, send)


class RemoteAdmission(Middleware):
    """Bind only verified per-message identity to live delegation and disclosure."""

    def __init__(
        self,
        deployment: ProfileDeployment,
        authority: RemoteAuthority,
        limits: RemoteLimits,
    ) -> None:
        """Pin one immutable deployment and its live authority."""
        self._deployment = deployment
        self._authority = authority
        self._limits = limits

    def _identity(self) -> tuple[VerifiedConnection, str | None]:
        token = get_access_token()
        if token is None:
            raise ValueError("Missing verified token")
        claims = token.claims
        connection = VerifiedConnection(
            issuer=claims["iss"],
            subject=claims["sub"],
            client_id=token.client_id,
            connection_id=claims["connection_id"],
            resource=claims["resource"],
        )
        if (
            connection.issuer != self._deployment.identity_issuer
            or connection.subject != self._deployment.owner_subject
            or connection.resource != self._deployment.resource_url
            or get_current_profile(auto_resolve=False) != self._deployment.profile_id
        ):
            raise ValueError("Deployment identity mismatch")
        # The client ID can veto a mismatched binding, never establish proof.
        expected_host = (
            "chatgpt" if chatgpt_callback(connection.client_id) else "claude-ai"
        )
        host = (
            expected_host
            if claims.get("moneybin_verified_host") == expected_host
            else None
        )
        return connection, host

    async def on_message(
        self, context: MiddlewareContext[Any], call_next: CallNext[Any, Any]
    ) -> Any:
        """Pin only the fixed server's public negotiation and registry metadata."""
        result = await call_next(context)
        if context.method not in _PROTOCOL_METHODS:
            return result
        try:
            holder = get_http_request().scope.get(HOLDER_SCOPE_KEY)
        except RuntimeError:
            return result
        if not isinstance(holder, RequestHolder):
            return result
        if context.method == "initialize" and isinstance(result, BaseModel):
            holder.public_result = result.model_dump(
                mode="json", by_alias=True, exclude_none=True
            )
        elif context.method == "ping":
            holder.public_result = {}
        else:
            converters = {
                "tools/list": ("tools", "to_mcp_tool"),
                "resources/list": ("resources", "to_mcp_resource"),
                "resources/templates/list": ("resourceTemplates", "to_mcp_template"),
                "prompts/list": ("prompts", "to_mcp_prompt"),
            }
            converter = converters.get(context.method or "")
            if converter is not None:
                key, method = converter
                holder.public_result = {
                    key: [
                        getattr(item, method)().model_dump(
                            mode="json", by_alias=True, exclude_none=True
                        )
                        for item in result
                    ]
                }
        if holder.public_result is not None and holder.unlock_revision is not None:
            try:
                connection, host = self._identity()
                if host is not None:
                    self._authority.observe_client(
                        connection, host, holder.unlock_revision
                    )
            except (KeyError, TypeError, ValueError, RemoteAccessDeniedError):
                # Discovery stays available even when verification is unavailable.
                pass
        return result

    async def on_call_tool(
        self, context: MiddlewareContext[Any], call_next: CallNext[Any, Any]
    ) -> Any:
        """Authorize every resolved batch operation before entering a tool."""
        observation = _observation()
        stage = "authority"
        try:
            connection, verified_host = self._identity()
            arguments = cast(dict[str, JsonValue], context.message.arguments or {})
            stage = "policy"
            operation = resolve_operation(context.message.name, arguments)
            if observation is not None:
                observation.set_operation(operation)
            stage = "authority"
            holder = get_http_request().scope.get(HOLDER_SCOPE_KEY)
            if not isinstance(holder, RequestHolder) or holder.request is not None:
                raise ValueError("Missing unique transport request")
            request = await self._authority.register_request(connection, operation)
            holder.request = request
            stage = "policy"
            authorize_operation(context.message.name, arguments, request)
            await self._limits.acquire(request.grant.id)
            holder.release_limit = self._limits.release
        except RemoteLimitError as error:
            if observation is not None:
                observation.deny(error.reason)
            raise
        except RemoteAccessDeniedError:
            if observation is not None:
                observation.deny(stage)
            raise
        except (KeyError, TypeError, ValueError):
            if observation is not None:
                observation.deny("authority")
            raise RemoteAccessDeniedError(
                "Remote operation is not permitted."
            ) from None
        with remote_request_scope(
            self._authority,
            request,
            profile_id=self._deployment.profile_id,
            verified_host=verified_host,
        ):
            return await call_next(context)

    async def on_read_resource(
        self, context: MiddlewareContext[Any], call_next: CallNext[Any, Any]
    ) -> Any:
        """Refuse ambient schema text until its complete metadata is classified."""
        observation = _observation()
        if observation is not None:
            observation.deny("policy")
        raise RemoteAccessDeniedError("Remote resource output is unavailable.")

    async def on_get_prompt(
        self, context: MiddlewareContext[Any], call_next: CallNext[Any, Any]
    ) -> Any:
        """No prompt argument or output bypasses the reviewed envelope boundary."""
        observation = _observation()
        if observation is not None:
            observation.deny("policy")
        raise RemoteAccessDeniedError("Remote prompt output is unavailable.")


class RemoteApp:
    """One unserved deployment with bounded ingress and final publication control."""

    def __init__(
        self,
        server: FastMCP,
        config: RemoteMCPConfig,
        authority: RemoteAuthority,
        deployment: ProfileDeployment,
        limits: RemoteLimits,
        pairing: RemoteOIDCProxy | None = None,
    ) -> None:
        """Construct stateless JSON HTTP without starting network listeners."""
        self._pairing = pairing
        self.server = server
        self.http_app = server.http_app(
            path="/mcp",
            stateless_http=True,
            json_response=True,
            event_store=None,
            middleware=[HTTPMiddleware(UnverifiedRateGuard, limits=limits)],
        )
        self._app: ASGIApp = ExactResourceGuard(
            self.http_app,
            resource=deployment.resource_url,
            config=config,
        )
        self._authority = authority
        self._config = config
        self._limits = limits
        self._active_http = 0

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Keep the original request registered until actual HTTP sends finish."""
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return
        # This event-loop-local admission has no await or queued waiter.
        if self._active_http >= self._config.max_http_concurrency:
            async with asyncio.timeout(self._config.send_timeout_seconds):
                await _refuse(send, 503)
            return
        self._active_http += 1
        observation = RemoteObservation()
        scope[_OBSERVATION_SCOPE_KEY] = observation

        async def observed_send(message: Message) -> None:
            await observation.send(send, message)

        try:
            await self._serve_http(scope, receive, observed_send, observation)
        finally:
            self._active_http -= 1

    async def _serve_http(
        self,
        scope: Scope,
        receive: Receive,
        send: Send,
        observation: RemoteObservation,
    ) -> None:
        """Bound request input and retain protected permits through actual sends."""
        holder = RequestHolder()
        if scope["path"] == "/mcp" and scope["method"] == "POST":
            holder.unlock_revision = self._authority.unlock_revision
        scope[HOLDER_SCOPE_KEY] = holder
        if scope["path"] in {
            "/register",
            "/authorize",
            "/token",
            "/auth/callback",
            PAIR_PATH,
        }:
            if not await self._limits.anonymous():
                observation.deny("rate")
                await _refuse(send, 429)
                return
        method: str | None = None
        data = bytearray()
        if scope["method"] == "POST":
            try:
                async with asyncio.timeout(self._config.request_body_timeout_seconds):
                    while True:
                        message = await receive()
                        if message["type"] != "http.request":
                            raise ValueError("Request disconnected")
                        data.extend(message.get("body", b""))
                        if len(data) > self._config.max_request_bytes:
                            observation.deny("unknown")
                            await _refuse(send, 413)
                            return
                        if not message.get("more_body", False):
                            break
                if scope["path"] == "/mcp":
                    document = json.loads(data)
                    if not isinstance(document, dict):
                        raise ValueError("JSON batch transport is unavailable")
                    document = cast(dict[str, Any], document)
                    method = document.get("method")
                    if not isinstance(
                        method, str
                    ) or method not in _PROTOCOL_METHODS | {
                        "tools/call",
                        "resources/read",
                        "prompts/get",
                    }:
                        raise ValueError("Unsupported remote protocol method")
                    params = document.get("params") or {}
                    if not isinstance(params, dict):
                        raise ValueError("Invalid remote parameters")
                    params = cast(dict[str, Any], params)
                    if params.get("_meta") or "task" in params:
                        raise ValueError(
                            "Unsupported remote progress or background task"
                        )
            except (ValueError, UnicodeError, TimeoutError):
                observation.deny("unknown")
                await _refuse(send, 400)
                return
        else:
            method = None
        replayed = False

        async def replay() -> Message:
            nonlocal replayed
            if scope["method"] == "POST" and not replayed:
                replayed = True
                return {"type": "http.request", "body": bytes(data), "more_body": False}
            return await receive()

        if scope["path"] == PAIR_PATH:
            response = (
                self._pairing.exchange_pairing(Request(scope), bytes(data))
                if self._pairing
                else None
            )
            if response is None:
                await _refuse(send, 400)
            else:
                await response(scope, replay, send)
            return
        if scope["path"] != "/mcp":
            await self._app(scope, replay, send)
            return

        guarded = GuardedSend(
            send,
            authority=self._authority,
            holder=holder,
            config=self._config,
            protocol_method=method if method in _PROTOCOL_METHODS else None,
        )
        try:
            await self._app(scope, replay, guarded)
        finally:
            try:
                if holder.request is not None:
                    await self._authority.finish_request(holder.request)
            finally:
                if holder.release_limit is not None:
                    holder.release_limit()


async def _refuse(send: Send, status: int) -> None:
    await send({
        "type": "http.response.start",
        "status": status,
        "headers": [(b"content-type", b"application/json")],
    })
    await send({
        "type": "http.response.body",
        "body": b'{"error":"invalid_remote_request"}',
    })


def create_remote_app(
    deployment: ProfileDeployment,
    config: RemoteMCPConfig,
    authority: RemoteAuthority,
    auth: RemoteOIDCProxy,
) -> RemoteApp:
    """Build one explicitly selected deployment; never resolve profiles or keys."""
    if get_current_profile(auto_resolve=False) != deployment.profile_id:
        raise ValueError("Remote deployment requires its explicitly selected profile.")
    if type(auth) is not RemoteOIDCProxy or not auth.bound_to(
        deployment, config, authority
    ):
        raise ValueError("Remote authentication does not match this deployment.")
    from moneybin.mcp.resources import register_resources
    from moneybin.mcp.server import register_core_tools

    limits = RemoteLimits(config)
    server = FastMCP(
        "MoneyBin",
        auth=auth,
        mask_error_details=True,
        middleware=[RemoteAdmission(deployment, authority, limits)],
        instructions="Remote MoneyBin uses explicit connection grants, a local unlock lease and current disclosure approval. The complete standard registry is advertised; only admitted read operations and category writes can execute. Unclassified outputs, resources, prompts and confirmation-required actions require the local application. A response error or withheld output can mean the operation outcome is unknown; inspect locally before retrying a mutation.",
    )
    register_core_tools(server)
    register_resources(server)
    return RemoteApp(server, config, authority, deployment, limits, auth)
