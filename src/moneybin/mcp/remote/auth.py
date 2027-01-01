"""Pinned OIDC proxy with durable downstream recipient binding.

Successful login establishes identity only. RemoteAuthority and shared disclosure
policy still gate financial operations; only explicit grant-checked refresh runs.
"""

from __future__ import annotations

import asyncio
import ipaddress
import secrets as random_secrets
import time
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from importlib.metadata import version as package_version
from typing import Any, Literal, cast
from urllib.parse import parse_qs, urlsplit
from weakref import WeakValueDictionary

import httpx2
from fastmcp.server.auth.oauth_proxy.models import UpstreamTokenSet
from fastmcp.server.auth.oauth_proxy.upstream import AsyncOAuth2Client
from fastmcp.server.auth.oidc_proxy import OIDCConfiguration, OIDCProxy
from fastmcp.server.auth.providers.jwt import JWTVerifier
from fastmcp.server.dependencies import get_http_request
from joserfc.errors import JoseError
from key_value.aio.protocols.key_value import AsyncKeyValue
from mcp.server.auth.provider import (
    AccessToken,
    AuthorizationCode,
    AuthorizationParams,
    RefreshToken,
    RegistrationError,
    TokenError,
)
from mcp.shared.auth import OAuthClientInformationFull, OAuthToken
from pydantic import AnyHttpUrl, BaseModel, ConfigDict
from starlette.requests import Request
from starlette.responses import HTMLResponse, RedirectResponse, Response

from moneybin.config import RemoteMCPConfig
from moneybin.mcp.remote.authority import RemoteAuthority
from moneybin.mcp.remote.chatgpt import (
    ChatGPTClient,
    ChatGPTManager,
    chatgpt_callback,
    is_chatgpt_redirect,
)
from moneybin.mcp.remote.metadata import BoundedMetadataClient
from moneybin.mcp.remote.pairing import BrowserPairing
from moneybin.mcp.remote.pairing import fingerprint as _fingerprint
from moneybin.mcp.remote.transactions import (
    TRANSACTION_COLLECTION,
    VOLATILE_OAUTH_COLLECTIONS,
    BoundedTransactionStore,
)
from moneybin.privacy.authorization import VerifiedConnection
from moneybin.secrets import (
    REMOTE_MCP_SIGNING_KEY,
    SecretStore,
)
from moneybin.services.remote_access.control import (
    LocalControlError,
    valid_pairing_origin,
    valid_pairing_value,
)
from moneybin.services.remote_access.credentials import load_remote_oidc_credential
from moneybin.services.remote_access.models import (
    CONNECTION_PAGE_MAX_ITEMS,
    ConnectionPage,
    ConnectionSummary,
    ProfileDeployment,
)
from moneybin.services.remote_access.state import RemoteStateError, RemoteStateStore

_TOKEN_BINDINGS = "moneybin-remote-token-bindings"  # noqa: S105  # collection name only
_CONNECTIONS = "moneybin-remote-connections"
_ADMITTED_FASTMCP_VERSION = "4.2.11"
CLAUDE_CALLBACK = "https://claude.ai/api/mcp/auth_callback"


def _unavailable() -> TokenError:
    return TokenError("invalid_grant", "Remote connection is unavailable.")


@dataclass(repr=False)
class _ReviewTransaction:
    attempt_hash: str
    txn_id: str
    client_id: str
    last_wall: float
    deadline: float
    monotonic_deadline: float
    code_hash: str | None = None
    receipt: VerifiedConnection | None = None

    def current(self) -> bool:
        wall = time.time()
        if not (
            self.last_wall <= wall < self.deadline
            and time.monotonic() < self.monotonic_deadline
        ):
            # A clock rollback must never make an expired attempt usable again.
            self.monotonic_deadline = float("-inf")
            return False
        self.last_wall = wall
        return True


class _Binding(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)

    connection: VerifiedConnection
    access_hash: str
    refresh_hash: str | None
    verified_host: Literal["claude-ai", "chatgpt"] | None = None
    revoked: bool = False


def _exact_https(url: str) -> httpx2.URL:
    parsed = httpx2.URL(url)
    if (
        parsed.scheme != "https"
        or not parsed.host
        or parsed.userinfo
        or parsed.fragment
        or "#" in url
        or str(parsed) != url
        or "*" in url
    ):
        raise ValueError("Exact HTTPS endpoint required")
    return parsed


class RemoteOAuthClient(AsyncOAuth2Client):
    """Retain maintained OAuth wire behavior with explicit bounded HTTP policy."""

    def __init__(
        self,
        *,
        client_id: str,
        client_secret: str,
        token_endpoint_auth_method: str | None,
        config: RemoteMCPConfig,
        transport: httpx2.AsyncBaseTransport | None = None,
    ) -> None:
        """Configure the pinned 4.2.11 constructor seam without a default client."""
        self.client_id = client_id
        self.client_secret = client_secret
        self.token_endpoint_auth_method = (
            token_endpoint_auth_method or "client_secret_basic"
        )
        # FastMCP 4.2.11 exposes no HTTP client injection; all OAuth methods stay inherited.
        self._client = httpx2.AsyncClient(
            timeout=config.metadata_timeout_seconds,
            trust_env=False,
            follow_redirects=False,
            transport=transport,
        )


class RemoteOIDCProxy(OIDCProxy):
    """One profile's verified identities; never an authorization or unlock grant."""

    def __init__(
        self,
        *,
        deployment: ProfileDeployment,
        config: RemoteMCPConfig,
        state: RemoteStateStore,
        authority: RemoteAuthority,
        discovery: OIDCConfiguration,
        storage: BoundedTransactionStore,
        verifier: JWTVerifier,
        signing_key: str,
        client_secret: str,
        approved_redirect_uris: tuple[str, ...],
        signed_chatgpt: bool = False,
        upstream_transport_factory: Callable[[], httpx2.AsyncBaseTransport]
        | None = None,
    ) -> None:
        """Bind one deployment to explicit secure storage and validated discovery."""
        self._deployment = deployment
        self._config = config
        self._upstream_transport_factory = upstream_transport_factory
        self._state = state
        self._authority = authority
        self._discovery = discovery
        self._storage: AsyncKeyValue = storage
        self.transactions = storage
        self._review: _ReviewTransaction | None = None
        self._pairing: BrowserPairing | None = None
        self._redirects = frozenset(approved_redirect_uris)
        self._connection_locks: WeakValueDictionary[str, asyncio.Lock] = (
            WeakValueDictionary()
        )
        origin = deployment.resource_url.removesuffix("/mcp")
        if not config.upstream_client_id:
            raise ValueError("Remote authentication requires an upstream client ID")
        super().__init__(
            config_url=deployment.identity_issuer.rstrip("/")
            + "/.well-known/openid-configuration",
            client_id=config.upstream_client_id,
            client_secret=client_secret,
            base_url=origin,
            issuer_url=origin,
            resource_base_url=origin,
            token_verifier=verifier,
            client_storage=storage,
            jwt_signing_key=signing_key,
            verify_id_token=True,
            redirect_path="/auth/callback",
            allowed_client_redirect_uris=list(approved_redirect_uris),
            require_authorization_consent=True,
            enable_cimd=False,
            forward_resource=False,
            valid_scopes=["openid"],
            fallback_access_token_expiry_seconds=config.access_token_seconds,
            fallback_refresh_token_expiry_seconds=config.grant_seconds,
            fastmcp_access_token_expiry_seconds=config.access_token_seconds,
        )
        if signed_chatgpt:
            self._cimd_manager = ChatGPTManager(config)
        self.set_mcp_path("/mcp")

    def get_oidc_configuration(
        self, config_url: AnyHttpUrl, strict: bool | None, timeout_seconds: int | None
    ) -> OIDCConfiguration:
        """Use prevalidated bounded asynchronous discovery, never a sync fetch."""
        return self._discovery.model_copy(deep=True)

    def bound_to(
        self,
        deployment: ProfileDeployment,
        config: RemoteMCPConfig,
        authority: RemoteAuthority,
    ) -> bool:
        """Confirm the exact deployment policy and live authority for app assembly."""
        return (
            self._deployment == deployment
            and self._config == config
            and self._authority is authority
        )

    def _lock(self, identity: str) -> asyncio.Lock:
        lock = self._connection_locks.get(identity)
        if lock is None:
            lock = asyncio.Lock()
            self._connection_locks[identity] = lock
        return lock

    def _create_upstream_oauth_client(self) -> AsyncOAuth2Client:
        secret = self._upstream_client_secret
        if secret is None:
            raise _unavailable()
        return RemoteOAuthClient(
            client_id=self._upstream_client_id,
            client_secret=secret.get_secret_value(),
            token_endpoint_auth_method=self._token_endpoint_auth_method,
            config=self._config,
            transport=(
                self._upstream_transport_factory()
                if self._upstream_transport_factory is not None
                else None
            ),
        )

    @asynccontextmanager
    async def _upstream_oauth_client(self) -> AsyncGenerator[AsyncOAuth2Client]:
        deadline = (
            asyncio.get_running_loop().time() + self._config.metadata_timeout_seconds
        )
        client = self._create_upstream_oauth_client()
        try:
            async with asyncio.timeout_at(deadline):
                yield client
        finally:
            # Re-arm the original deadline if token IO already consumed its budget.
            async with asyncio.timeout_at(deadline):
                await client.aclose()

    def _validate_client_redirect_uri(self, redirect_uri: str) -> bool:
        return redirect_uri in self._redirects or (
            self._cimd_manager is not None and is_chatgpt_redirect(redirect_uri)
        )

    def _approved_client(self, client: OAuthClientInformationFull) -> bool:
        if isinstance(client, ChatGPTClient):
            callback = chatgpt_callback(client.client_id)
            return bool(
                callback
                and self._cimd_manager
                and client.token_endpoint_auth_method == "private_key_jwt"  # noqa: S105  # OAuth method
                and tuple(map(str, client.redirect_uris or ())) == (callback,)
            )
        return bool(client.client_id and client.redirect_uris) and all(
            str(uri) in self._redirects for uri in client.redirect_uris or ()
        )

    async def register_client(self, client_info: OAuthClientInformationFull) -> None:
        """Register only clients whose complete callback set is approved."""
        if chatgpt_callback(client_info.client_id) or not self._approved_client(
            client_info
        ):
            raise RegistrationError(
                "invalid_redirect_uri", "Client callback is not approved."
            )
        await super().register_client(client_info)

    async def get_client(self, client_id: str) -> OAuthClientInformationFull | None:
        """Reject unregistered-client synthesis and unapproved stored callbacks."""
        if chatgpt_callback(client_id):
            return (
                await self._cimd_manager.get_client(client_id)
                if self._cimd_manager
                else None
            )
        client = await super().get_client(client_id)
        if client is None or not self._approved_client(client):
            return None
        if getattr(client, "allow_unregistered_redirect_uris", False):
            return None
        return client

    async def authorize(
        self, client: OAuthClientInformationFull, params: AuthorizationParams
    ) -> str:
        """Bound a new browser transaction to the exact protected resource."""
        if (
            not self._approved_client(client)
            or str(params.redirect_uri)
            not in tuple(map(str, client.redirect_uris or ()))
            or params.resource != self._deployment.resource_url
        ):
            raise _unavailable()
        await self.transactions.check_admission()
        pairing = self._active_pairing()
        if (
            pairing is None
            or not pairing.cookie_hash
            or not pairing.matches(get_http_request())
        ):
            return await super().authorize(client, params)
        if pairing.claimed or tuple(map(str, client.redirect_uris or ())) != (
            chatgpt_callback(client.client_id) or CLAUDE_CALLBACK,
        ):
            self._clear_pairing()
            return await super().authorize(client, params)
        # Reserve before yielding, so two tabs cannot race to bind the same setup.
        pairing.claimed = True
        try:
            location = await super().authorize(client, params)
            (txn_id,) = parse_qs(urlsplit(location).query)["txn_id"]
            await self._bind_review(
                pairing.attempt_hash, txn_id, client.client_id, pairing
            )
            return location
        except BaseException:
            if self._pairing is pairing:
                self._clear_pairing()
            raise

    def _clear_pairing(self) -> None:
        self._pairing = None
        self._review = None

    def _active_pairing(self) -> BrowserPairing | None:
        if self._pairing and not self._pairing.current():
            self._clear_pairing()
        return self._pairing

    def begin_pairing(self, *, attempt: str, origin: str) -> str:
        """Issue a form proof only to a trusted, deployment-bound local caller."""
        if (
            not valid_pairing_value(attempt)
            or not valid_pairing_origin(origin)
            or self._active_pairing() is not None
            or (self._review and self._review.current())
            or CLAUDE_CALLBACK not in self._redirects
        ):
            raise LocalControlError("Browser pairing unavailable.")
        self._review = None
        self._pairing, proof = BrowserPairing.issue(
            attempt,
            origin,
            urlsplit(self._deployment.resource_url).netloc,
            self._config.authorization_seconds,
        )
        return proof

    def cancel_pairing(self, *, attempt: str) -> None:
        """Cancel only the matching setup attempt without touching grants."""
        pairing = self._active_pairing()
        if not pairing or not random_secrets.compare_digest(
            pairing.attempt_hash, _fingerprint(attempt)
        ):
            raise LocalControlError("Browser pairing unavailable.")
        self._clear_pairing()

    def exchange_pairing(self, request: Request, body: bytes) -> Response | None:
        """Exchange a one-time proof without granting access or returning data."""
        pairing = self._active_pairing()
        return (
            pairing.exchange(request, body, self._config.authorization_seconds)
            if pairing
            else None
        )

    async def bind_review_transaction(
        self, *, attempt: str, txn_id: str, client_id: str
    ) -> None:
        """Trusted continuation only. The browser proof must be verified before binding."""
        if not valid_pairing_value(attempt) or self._active_pairing() is not None:
            raise LocalControlError("Invalid review attempt.")
        await self._bind_review(_fingerprint(attempt), txn_id, client_id, None)

    async def _bind_review(
        self,
        attempt_hash: str,
        txn_id: str,
        client_id: str,
        pairing: BrowserPairing | None,
    ) -> None:
        started, ticks = time.time(), time.monotonic()
        txn, remaining = await self.transactions.ttl(
            txn_id, collection=TRANSACTION_COLLECTION
        )
        if (
            not txn
            or pairing is not self._active_pairing()
            or not remaining
            or txn.get("txn_id") != txn_id
            or not client_id
            or txn.get("client_id") != client_id
            or txn.get("client_redirect_uri")
            != (chatgpt_callback(client_id) or CLAUDE_CALLBACK)
            or txn.get("resource") != self._deployment.resource_url
            or (self._review is not None and self._review.current())
        ):
            raise LocalControlError("Connection review unavailable.")
        self._review = _ReviewTransaction(
            attempt_hash,
            txn_id,
            client_id,
            started,
            started + remaining,
            ticks + remaining,
        )

    def take_review_connection(self, attempt: str) -> VerifiedConnection | None:
        """Consume the exact verified receipt once. Pending exchanges give no identity."""
        pairing = self._active_pairing()
        review = self._review
        if (
            pairing
            and review is None
            and random_secrets.compare_digest(
                pairing.attempt_hash, _fingerprint(attempt)
            )
        ):
            return None
        if (
            not review
            or not review.current()
            or not random_secrets.compare_digest(
                review.attempt_hash, _fingerprint(attempt)
            )
        ):
            raise LocalControlError("Connection review unavailable.")
        if review.receipt is not None:
            self._clear_pairing()
        return review.receipt

    async def _handle_consent(
        self, request: Request
    ) -> HTMLResponse | RedirectResponse:
        """Keep the exact paired browser through SDK consent, including a copied link."""
        pairing = self._active_pairing()
        review = self._review
        if pairing and review and review.code_hash is None:
            submitted = request.method == "POST"
            fields = await request.form() if submitted else request.query_params
            ids = fields.getlist("txn_id")
            if review.txn_id in ids and (
                ids != [review.txn_id]
                or not pairing.matches(request)
                or (submitted and fields.getlist("action") != ["approve"])
            ):
                if self._pairing is pairing:
                    self._clear_pairing()
        return await super()._handle_consent(request)

    async def _handle_idp_callback(
        self, request: Request
    ) -> HTMLResponse | RedirectResponse:
        txn_id = request.query_params.get("state")
        if not txn_id:
            return HTMLResponse("Authorization is unavailable.", status_code=400)
        _, remaining = await self.transactions.ttl(
            txn_id, collection=TRANSACTION_COLLECTION
        )
        if remaining is None:
            return HTMLResponse("Authorization is unavailable.", status_code=400)
        try:
            async with asyncio.timeout(remaining):
                pairing = self._active_pairing()
                review = self._review
                if (
                    pairing
                    and review
                    and review.txn_id == txn_id
                    and not pairing.matches(request)
                ):
                    self._clear_pairing()
                response = await super()._handle_idp_callback(request)
                if (
                    review is not None
                    and review is self._review
                    and review.current()
                    and request.query_params.getlist("state") == [review.txn_id]
                    and review.code_hash is None
                ):
                    target = response.headers.get("location", "")
                    if (
                        isinstance(response, RedirectResponse)
                        and response.status_code == 302
                        and target.startswith(
                            (chatgpt_callback(review.client_id) or CLAUDE_CALLBACK)
                            + "?"
                        )
                        and "error" not in request.query_params
                    ):
                        codes = parse_qs(
                            urlsplit(target).query, keep_blank_values=True
                        ).get("code", [])
                        if len(codes) == 1 and codes[0]:
                            review.code_hash = _fingerprint(codes[0])
                    if review.code_hash is None:
                        self._clear_pairing()
                return response
        except TimeoutError:
            await self.transactions.delete(txn_id, collection=TRANSACTION_COLLECTION)
            return HTMLResponse("Authorization expired.", status_code=400)

    async def _try_transparent_refresh(
        self, upstream_token_set: UpstreamTokenSet
    ) -> UpstreamTokenSet:
        """Implicit refresh has no grant-bound connection context and is denied."""
        raise _unavailable()

    def _downstream_claims(
        self, token: str, client_id: str, *, refresh: bool = False
    ) -> dict[str, Any]:
        claims = self.jwt_issuer.verify_token(
            token, expected_token_use="refresh" if refresh else "access"
        )
        if (
            claims.get("client_id") != client_id
            or claims.get("aud") != self._deployment.resource_url
        ):
            raise _unavailable()
        return claims

    def _owned_connection(self, connection: VerifiedConnection) -> bool:
        return (
            connection.issuer == self._deployment.identity_issuer
            and connection.subject == self._deployment.owner_subject
            and connection.resource == self._deployment.resource_url
        )

    async def is_known_connection(
        self, connection: VerifiedConnection, *, require_verified_host: bool = False
    ) -> bool:
        """Admit approval only for an exact durable, still eligible OAuth identity."""
        try:
            if not self._state.is_available or not self._owned_connection(connection):
                return False
            raw = await self._storage.get(
                connection.connection_id, collection=_CONNECTIONS
            )
            if raw is None:
                return False
            binding = _Binding.model_validate(raw, strict=True)
            record = await self._state.get_grant_record(connection)
            return (
                binding.connection == connection
                and (not require_verified_host or binding.verified_host is not None)
                and not binding.revoked
                and (record is None or not record.revoked)
            )
        except Exception:
            return False

    async def connections(
        self, *, limit: int = CONNECTION_PAGE_MAX_ITEMS, after: str | None = None
    ) -> ConnectionPage:
        """Project only verified identities and complete current owner approval terms."""
        try:
            if type(limit) is not int or not 1 <= limit <= CONNECTION_PAGE_MAX_ITEMS:
                raise ValueError
            if after is not None and not 1 <= len(after) <= 256:
                raise ValueError
            entries = await self._state._connection_entries(  # pyright: ignore[reportPrivateUsage]  # internal provider-only projection
                limit=limit + 1, after=after
            )
            rows: list[ConnectionSummary] = []
            for key, entry in entries[:limit]:
                binding = _Binding.model_validate(entry.value_as_dict, strict=True)
                connection = binding.connection
                if key != connection.connection_id or not self._owned_connection(
                    connection
                ):
                    raise ValueError
                grant = await self._state.get_grant_record(connection)
                row = ConnectionSummary(
                    verified_host=binding.verified_host,
                    connection=connection,
                    approval=None if grant is None else grant.approval,
                    grant_id=None if grant is None else grant.id,
                    revoked=binding.revoked or (grant is not None and grant.revoked),
                    expired=grant is not None
                    and grant.approval.is_expired_at(datetime.now(UTC)),
                )
                candidate = rows + [row]
                cursor = (
                    connection.connection_id if len(entries) > len(candidate) else None
                )
                try:
                    ConnectionPage(items=tuple(candidate), next_cursor=cursor)
                except ValueError:
                    if not rows:
                        raise
                    return ConnectionPage(
                        items=tuple(rows), next_cursor=rows[-1].connection.connection_id
                    )
                rows = candidate
            return ConnectionPage(
                items=tuple(rows),
                next_cursor=rows[-1].connection.connection_id
                if len(entries) > len(rows)
                else None,
            )
        except Exception:
            raise ValueError("Connection catalog is unavailable.") from None

    async def _lookup(self, token: str, *, refresh: bool = False) -> _Binding | None:
        digest = _fingerprint(token)
        reference = await self._storage.get(digest, collection=_TOKEN_BINDINGS)
        if reference is None:
            return None
        raw = await self._storage.get(
            reference.get("connection_id", ""), collection=_CONNECTIONS
        )
        if raw is None:
            return None
        binding = _Binding.model_validate(raw, strict=True)
        expected = binding.refresh_hash if refresh else binding.access_hash
        if (
            binding.revoked
            or not await self.is_known_connection(binding.connection)
            or digest != expected
            or reference.get("connection_id") != binding.connection.connection_id
        ):
            return None
        connection = binding.connection
        if (
            connection.issuer != self._deployment.identity_issuer
            or connection.subject != self._deployment.owner_subject
            or connection.resource != self._deployment.resource_url
        ):
            return None
        self._downstream_claims(token, connection.client_id, refresh=refresh)
        return binding

    async def _persist_binding(self, binding: _Binding) -> None:
        reference = {"connection_id": binding.connection.connection_id}
        await self._storage.put(
            binding.access_hash, reference, collection=_TOKEN_BINDINGS
        )
        if binding.refresh_hash:
            await self._storage.put(
                binding.refresh_hash, reference, collection=_TOKEN_BINDINGS
            )
        # One final authoritative record activates both references and retires old ones.
        await self._storage.put(
            binding.connection.connection_id,
            binding.model_dump(mode="json"),
            collection=_CONNECTIONS,
        )

    async def _verified_host(
        self, client: OAuthClientInformationFull, code: AuthorizationCode
    ) -> Literal["claude-ai", "chatgpt"] | None:
        if isinstance(client, ChatGPTClient):
            if code.client_id != client.client_id or str(
                code.redirect_uri
            ) != chatgpt_callback(client.client_id):
                raise _unavailable()
            return "chatgpt"
        # A DCR name is self-reported. Only a completed exchange through the
        # app's exclusive callback proves receipt, even for an approved client.
        if (
            not client.client_id
            or code.client_id != client.client_id
            or str(code.redirect_uri) != CLAUDE_CALLBACK
            or tuple(map(str, client.redirect_uris or ())) != (CLAUDE_CALLBACK,)
        ):
            return None
        registered = await self.get_client(client.client_id)
        if (
            registered is None
            or registered.client_id != client.client_id
            or registered.redirect_uris != client.redirect_uris
        ):
            return None
        return "claude-ai"

    async def _associate(
        self,
        client: OAuthClientInformationFull,
        tokens: OAuthToken,
        *,
        verified_host: Literal["claude-ai", "chatgpt"] | None = None,
        previous: _Binding | None = None,
    ) -> _Binding:
        self._downstream_claims(tokens.access_token, client.client_id)
        identity = await super().load_access_token(tokens.access_token)
        if identity is None or (
            (identity.claims or {}).get("iss"),
            (identity.claims or {}).get("sub"),
        ) != (self._deployment.identity_issuer, self._deployment.owner_subject):
            raise _unavailable()
        if tokens.refresh_token:
            self._downstream_claims(
                tokens.refresh_token, client.client_id, refresh=True
            )
        connection = VerifiedConnection(
            issuer=self._deployment.identity_issuer,
            subject=self._deployment.owner_subject,
            client_id=client.client_id,
            connection_id=previous.connection.connection_id
            if previous
            else random_secrets.token_urlsafe(24),
            resource=self._deployment.resource_url,
        )
        if previous is not None and connection != previous.connection:
            raise _unavailable()
        binding = _Binding(
            connection=connection,
            verified_host=previous.verified_host if previous else verified_host,
            access_hash=_fingerprint(tokens.access_token),
            refresh_hash=_fingerprint(tokens.refresh_token)
            if tokens.refresh_token
            else None,
        )
        await self._persist_binding(binding)
        if previous is not None:
            # Only the durable replacement can retire the old lookup keys.
            for digest in (previous.access_hash, previous.refresh_hash):
                if digest and digest not in (binding.access_hash, binding.refresh_hash):
                    await self._storage.delete(digest, collection=_TOKEN_BINDINGS)
        return binding

    async def exchange_authorization_code(
        self, client: OAuthClientInformationFull, authorization_code: AuthorizationCode
    ) -> OAuthToken:
        """Issue tokens only after durable verified recipient binding succeeds."""
        try:
            async with (
                asyncio.timeout(self._config.authorization_seconds),
                self._lock(_fingerprint(authorization_code.code)),
            ):
                if not self._approved_client(client) or (
                    chatgpt_callback(client.client_id)
                    and (
                        not isinstance(client, ChatGPTClient)
                        or not client.consume_proof()
                    )
                ):
                    raise _unavailable()
                tokens = await super().exchange_authorization_code(
                    client, authorization_code
                )
                binding = await self._associate(
                    client,
                    tokens,
                    verified_host=await self._verified_host(client, authorization_code),
                )
                review = self._review
                if (
                    review is not None
                    and review.current()
                    and review.receipt is None
                    and review.client_id == binding.connection.client_id
                    and binding.verified_host is not None
                    and review.code_hash == _fingerprint(authorization_code.code)
                ):
                    review.receipt = binding.connection
                return tokens
        except (Exception, asyncio.CancelledError) as error:
            # The maintained proxy/storage stack can raise provider-specific errors.
            if isinstance(error, asyncio.CancelledError):
                raise
            raise _unavailable() from None

    async def load_access_token(self, token: str) -> AccessToken | None:
        """Return verified pending identity without granting financial authority."""
        try:
            binding = await self._lookup(token)
            if binding is None:
                return None
            verified = await super().load_access_token(token)
            if verified is None or (
                (verified.claims or {}).get("iss"),
                (verified.claims or {}).get("sub"),
            ) != (binding.connection.issuer, binding.connection.subject):
                return None
            claims = self._downstream_claims(token, binding.connection.client_id)
            return verified.model_copy(
                update={
                    "token": token,
                    "client_id": binding.connection.client_id,
                    "expires_at": claims["exp"],
                    "claims": {
                        **(verified.claims or {}),
                        "moneybin_verified_host": binding.verified_host,
                        "connection_id": binding.connection.connection_id,
                        "resource": binding.connection.resource,
                    },
                }
            )
        except (
            JoseError,
            ValueError,
            KeyError,
            TypeError,
            TokenError,
            RemoteStateError,
        ):
            return None

    async def load_refresh_token(
        self, client: OAuthClientInformationFull, refresh_token: str
    ) -> RefreshToken | None:
        """Require a current connection grant before admitting explicit refresh."""
        try:
            binding = await self._lookup(refresh_token, refresh=True)
            if (
                binding is None
                or binding.connection.client_id != client.client_id
                or await self._state.get_grant(binding.connection) is None
            ):
                return None
            return await super().load_refresh_token(client, refresh_token)
        except (
            JoseError,
            ValueError,
            KeyError,
            TypeError,
            TokenError,
            RemoteStateError,
        ):
            return None

    async def exchange_refresh_token(
        self,
        client: OAuthClientInformationFull,
        refresh_token: RefreshToken,
        scopes: list[str],
    ) -> OAuthToken:
        """Serialize explicit refresh and persist replacement binding before release."""
        try:
            if chatgpt_callback(client.client_id) and (
                not isinstance(client, ChatGPTClient) or not client.consume_proof()
            ):
                raise _unavailable()
            binding = await self._lookup(refresh_token.token, refresh=True)
            if binding is None:
                raise _unavailable()
            async with (
                asyncio.timeout(self._config.authorization_seconds),
                self._lock(binding.connection.connection_id),
            ):
                current = await self.load_refresh_token(client, refresh_token.token)
                if current is None:
                    raise _unavailable()
                tokens = await super().exchange_refresh_token(client, current, scopes)
                if await self._state.get_grant(binding.connection) is None:
                    raise _unavailable()
                await self._associate(client, tokens, previous=binding)
                if await self._state.get_grant(binding.connection) is None:
                    raise _unavailable()
                return tokens
        except (Exception, asyncio.CancelledError) as error:
            # Provider and storage failures must never release replacement tokens.
            if isinstance(error, asyncio.CancelledError):
                raise
            raise _unavailable() from None

    async def revoke_connection(self, connection_id: str) -> None:
        """Drain financial authority before durable token denial or provider cleanup."""
        async with self._lock(connection_id):
            raw = await self._storage.get(connection_id, collection=_CONNECTIONS)
            if raw is None:
                return
            binding = _Binding.model_validate(raw)
            await self._authority.revoke_connection(binding.connection)
            await self._storage.put(
                connection_id,
                binding.model_copy(update={"revoked": True}).model_dump(mode="json"),
                collection=_CONNECTIONS,
            )

    async def revoke_token(self, token: AccessToken | RefreshToken) -> None:
        """Revoke MoneyBin authority before maintained provider token cleanup."""
        binding = await self._lookup(
            token.token, refresh=isinstance(token, RefreshToken)
        )
        if binding is not None:
            await self.revoke_connection(binding.connection.connection_id)
        await super().revoke_token(token)


async def create_remote_auth(
    deployment: ProfileDeployment,
    config: RemoteMCPConfig,
    secrets: SecretStore,
    state: RemoteStateStore,
    authority: RemoteAuthority,
    *,
    approved_redirect_uris: tuple[str, ...],
    metadata_client: BoundedMetadataClient,
    signed_chatgpt: bool = False,
    upstream_transport_factory: Callable[[], httpx2.AsyncBaseTransport] | None = None,
) -> RemoteOIDCProxy:
    """Construct an unserved profile proxy from explicit secrets and bounded metadata."""
    if package_version("fastmcp") != _ADMITTED_FASTMCP_VERSION:
        raise ValueError("Remote authentication requires an admitted FastMCP version")
    if not config.upstream_client_id:
        raise ValueError("Remote authentication requires an upstream client ID")
    if not approved_redirect_uris or len(set(approved_redirect_uris)) != len(
        approved_redirect_uris
    ):
        raise ValueError("Distinct approved callback URLs are required")
    for uri in approved_redirect_uris:
        parsed = _exact_https(uri)
        loopback = parsed.host == "localhost"
        try:
            loopback |= ipaddress.ip_address(parsed.host).is_loopback
        except ValueError:
            pass
        if loopback:
            raise ValueError("Public HTTPS client callbacks are required")
    credential = load_remote_oidc_credential(
        secrets,
        profile=deployment.profile_id,
        expected_client_id=config.upstream_client_id,
    )
    client_secret = credential.secret.get_secret_value()
    signing_key = deployment.get_secret(secrets, REMOTE_MCP_SIGNING_KEY)
    if not client_secret or not signing_key:
        raise ValueError("Explicit remote authentication secrets are required")
    discovery_url = (
        deployment.identity_issuer.rstrip("/") + "/.well-known/openid-configuration"
    )
    raw_document: object = (await metadata_client.get(discovery_url)).json()
    if not isinstance(raw_document, dict):
        raise ValueError("Identity discovery must be an object")
    document = cast(dict[str, Any], raw_document)
    if document.get("issuer") != deployment.identity_issuer:
        raise ValueError("Identity discovery issuer does not match the pinned issuer")
    issuer_origin = urlsplit(deployment.identity_issuer).netloc
    for name in (
        "authorization_endpoint",
        "token_endpoint",
        "jwks_uri",
        "revocation_endpoint",
        "userinfo_endpoint",
        "registration_endpoint",
        "introspection_endpoint",
    ):
        endpoint = document.get(name)
        if endpoint is None and name not in {
            "authorization_endpoint",
            "token_endpoint",
            "jwks_uri",
        }:
            continue
        if (
            not isinstance(endpoint, str)
            or urlsplit(str(_exact_https(endpoint))).netloc != issuer_origin
        ):
            raise ValueError(
                "Identity discovery endpoint does not match the pinned origin"
            )
    discovery = OIDCConfiguration.model_validate(document)
    if "RS256" not in (discovery.id_token_signing_alg_values_supported or ()):
        raise ValueError("Identity issuer must support RS256 verification")
    await metadata_client.get(str(discovery.jwks_uri))
    verifier = JWTVerifier(
        jwks_uri=str(discovery.jwks_uri),
        issuer=deployment.identity_issuer,
        audience=config.upstream_client_id,
        algorithm="RS256",
        http_client=metadata_client,
    )
    await state.clear_collections(VOLATILE_OAUTH_COLLECTIONS)
    storage = BoundedTransactionStore(
        state.oauth_storage(),
        max_pending=config.max_pending_authorizations,
        max_age=config.authorization_seconds,
    )
    return RemoteOIDCProxy(
        deployment=deployment,
        config=config,
        state=state,
        authority=authority,
        discovery=discovery,
        storage=storage,
        verifier=verifier,
        signing_key=signing_key,
        client_secret=client_secret,
        approved_redirect_uris=approved_redirect_uris,
        signed_chatgpt=signed_chatgpt,
        upstream_transport_factory=upstream_transport_factory,
    )
