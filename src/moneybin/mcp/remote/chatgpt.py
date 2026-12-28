"""ChatGPT's pinned client metadata and signed token requests."""

import re
from typing import Any, cast

import httpx2
from fastmcp.server.auth.cimd import CIMDClientManager, CIMDDocument
from fastmcp.server.auth.oauth_proxy.models import ProxyDCRClient
from fastmcp.utilities.auth import decode_jwt_header
from pydantic import PrivateAttr

from moneybin.config import RemoteMCPConfig
from moneybin.mcp.remote.metadata import BoundedMetadataClient

_KEYS = "https://chatgpt.com/oauth/jwks.json"
_STABLE_CALLBACK = "https://chatgpt.com/connector_platform_oauth_redirect"
_CALLBACK_ID = r"[A-Za-z0-9_-]{1,128}"
_CALLBACK_PREFIX = "https://chatgpt.com/connector/oauth/"


def is_chatgpt_redirect(uri: str) -> bool:
    """Recheck the stored redirect shape after exact transaction admission."""
    return (
        uri == _STABLE_CALLBACK
        or uri.startswith(_CALLBACK_PREFIX)
        and bool(re.fullmatch(_CALLBACK_ID, uri.removeprefix(_CALLBACK_PREFIX)))
    )


def chatgpt_callback(client_id: str) -> str | None:
    """Derive the only permitted redirect before any metadata fetch."""
    # FastMCP advertises RFC 9207, so ChatGPT selects the stable pair.
    if client_id == "https://chatgpt.com/oauth/client.json":
        return _STABLE_CALLBACK
    match = re.fullmatch(
        rf"https://chatgpt\.com/oauth/({_CALLBACK_ID})/client\.json", client_id
    )
    return _CALLBACK_PREFIX + match[1] if match else None


class ChatGPTClient(ProxyDCRClient):
    """Fresh per lookup. Never persist proof on the public client document."""

    _authenticated: bool = PrivateAttr(default=False)

    def record_proof(self) -> None:
        """Mark the current request after FastMCP verifies its assertion."""
        self._authenticated = True

    def consume_proof(self) -> bool:
        """Use the token handler's verification only for this exchange."""
        verified, self._authenticated = self._authenticated, False
        return verified


class ChatGPTManager(CIMDClientManager):
    """Restrict FastMCP's metadata discovery to the signed ChatGPT client."""

    def __init__(self, config: RemoteMCPConfig) -> None:
        """Use one replay cache per running provider."""
        super().__init__(default_scope="openid", valid_scopes=["openid"])
        self._config = config

    def is_cimd_client_id(self, client_id: str) -> bool:
        """Never dispatch arbitrary client IDs to a network fetcher."""
        return chatgpt_callback(client_id) is not None

    async def get_client(self, client_id_url: str) -> ChatGPTClient | None:
        """Require matching published identity, callback and signing key origin."""
        callback = chatgpt_callback(client_id_url)
        if not callback:
            return None
        try:
            async with BoundedMetadataClient(
                allowed_urls=[client_id_url], config=self._config
            ) as http:
                data = (await http.get(client_id_url)).json()
            if not isinstance(data, dict):
                return None
            data = cast(dict[str, Any], data)
            methods = data.get(
                "token_endpoint_auth_methods_supported",
                [data.get("token_endpoint_auth_method")],
            )
            if (
                data.get("client_id") != client_id_url
                or data.get("redirect_uris") != [callback]
                or data.get("jwks_uri") != _KEYS
                or "jwks" in data
                or not isinstance(methods, list)
                or "private_key_jwt" not in methods
            ):
                return None
            doc = CIMDDocument.model_validate({
                **data,
                "token_endpoint_auth_method": "private_key_jwt",
            })
            return ChatGPTClient.model_validate({
                "client_id": client_id_url,
                "client_name": "ChatGPT",
                "redirect_uris": [callback],
                "allowed_redirect_uri_patterns": [callback],
                "grant_types": ["authorization_code", "refresh_token"],
                "scope": "openid",
                "token_endpoint_auth_method": "private_key_jwt",
                "cimd_document": doc,
            })
        except (httpx2.HTTPError, ValueError, TypeError):
            return None

    async def validate_private_key_jwt(
        self, assertion: str, client: ProxyDCRClient, token_endpoint: str
    ) -> bool:
        """Verify the named key, audience, subject, lifetime and replay protection."""
        if not isinstance(client, ChatGPTClient) or not client.cimd_document:
            raise ValueError("Unrecognized client")
        try:
            header = decode_jwt_header(assertion)
            kid = header.get("kid")
            if not isinstance(kid, str) or not kid:
                raise ValueError
            async with BoundedMetadataClient(
                allowed_urls=[_KEYS], config=self._config
            ) as http:
                keys = (await http.get(_KEYS)).json()["keys"]
            if not isinstance(keys, list):
                raise ValueError
            # FastMCP otherwise falls back to a lone key even on a kid mismatch.
            (key,) = [
                k for k in cast(list[dict[str, Any]], keys) if k.get("kid") == kid
            ]
            if key.get("use", "sig") != "sig" or key.get(
                "alg", header.get("alg")
            ) != header.get("alg"):
                raise ValueError
            doc = client.cimd_document.model_copy(
                update={"jwks_uri": None, "jwks": {"keys": [key]}}
            )
            if not await self._assertion_validator.validate_assertion(
                assertion, client.client_id, token_endpoint, doc
            ):
                raise ValueError
        except (httpx2.HTTPError, ValueError, TypeError, AttributeError, KeyError):
            raise ValueError("Client verification failed") from None
        client.record_proof()
        return True
