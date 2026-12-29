"""HTTP client for moneybin-sync.

Pure transport — no business logic, no database access. Methods correspond
1:1 to server endpoints. Service-layer orchestration lives in SyncService.

Token storage uses SecretStore and requires a writable secure OS keychain.
A legacy plaintext token file records no issuing server, so it is removed, never
imported; new credentials are never written to plaintext files.

Timeouts:
- _DEFAULT_TIMEOUT (15s) for most endpoints
- _LONG_TIMEOUT (120s) for POST /sync/trigger
- _LINK_POLL_DEADLINE (300s) for the browser link flow (decoupled from the HTTP
  timeouts: completing a bank's OAuth + MFA can take minutes)
Per design — no per-endpoint configuration knobs unless evidence demands them.
"""

from __future__ import annotations

import hashlib
import ipaddress
import json
import logging
import re
import sys
import time
import webbrowser
from datetime import date
from pathlib import Path
from typing import Any, TypeVar, cast
from urllib.parse import unquote_to_bytes, urlsplit
from uuid import UUID

import httpx
from filelock import FileLock, Timeout
from pydantic import BaseModel, ValidationError

from moneybin import error_codes
from moneybin.connectors.sync_encryption_models import (
    AckRequest,
    AckResponse,
    ActivationResult,
    DeliveryAdmission,
    DeliveryDescriptor,
    DeliveryLimits,
    DeliveryReadiness,
    DeliveryStatus,
    KeyReadiness,
    RegistrationChallenge,
    Subject,
    TriggerRequest,
)
from moneybin.connectors.sync_errors import (
    SyncAPIError,
    SyncAuthError,
    SyncLinkError,
    SyncTimeoutError,
)
from moneybin.connectors.sync_key_models import (
    KeyActionStart,
    KeyActionStatus,
    parse_key_json,
)
from moneybin.connectors.sync_models import (
    AuthToken,
    ConnectedInstitution,
    DeviceAuthorizationChallenge,
    LinkInitiateResponse,
    LinkStatusResponse,
    LoginPollResult,
    SyncAccountScope,
    SyncAckV2Response,
    SyncDisconnectResponse,
    SyncEnvelopeV2,
    SyncStatusV2Response,
    SyncTriggerV2Response,
)
from moneybin.errors import UserError
from moneybin.secrets import (
    SecretNotFoundError,
    SecretStorageUnavailableError,
    SecretStore,
    SecretUnavailableError,
)

ModelT = TypeVar("ModelT", bound=BaseModel)

logger = logging.getLogger(__name__)

_KEYRING_JWT_KEY = "jwt"
_KEYRING_REFRESH_KEY = "refresh_token"
_PENDING_KEY = "pending"
# The server that issued the stored pair. The address can change by five routes
# (login, `profile set`, a hand edit, a dotenv, the environment) and only one of
# them clears credentials, so the pair itself records where it may be presented.
_KEYRING_SERVER_KEY = "server"

_DEFAULT_TIMEOUT = httpx.Timeout(15.0, connect=10.0)
_REFRESH_WAIT = 5.0
_LONG_TIMEOUT = httpx.Timeout(120.0, connect=10.0)
_LINK_POLL_INTERVAL = 3.0
# How long the CLI waits for the user to finish the browser link flow before
# giving up. Decoupled from the HTTP timeouts above: completing a real bank's
# OAuth + MFA can legitimately take minutes, far longer than any single request.
_LINK_POLL_DEADLINE = 300.0
_KEY_CONTROL_BYTES = 131072
_KEY_BACKUP_BYTES = DeliveryLimits().recovery_backup_bytes
_READINESS_PATH = "/sync/keys/readiness"
_READINESS_BYTES = 16384


def validate_server_url_transport(
    server_url: str, *, allow_path_encoding: bool = False
) -> None:
    """Require an exact HTTPX spelling except for ordinary sync's saved paths."""
    try:
        canonical = str(httpx.URL(server_url))
        if canonical == server_url:
            return
        if allow_path_encoding:
            # Older profiles retained literal spaces and Unicode in the API prefix.
            # Only path escaping may differ, never the authority or path segments.
            original = urlsplit(server_url)
            wire = urlsplit(canonical)
            if (
                original.username is None
                and not original.query
                and not original.fragment
                and server_url.removesuffix(original.path)
                == canonical.removesuffix(wire.path)
                and unquote_to_bytes(original.path) == unquote_to_bytes(wire.path)
            ):
                return
    except (ValueError, httpx.InvalidURL):
        pass
    raise UserError(
        "The sync server address is not an unambiguous HTTP address.",
        code=error_codes.MUTATION_INVALID_INPUT,
        hint="Use an ASCII hostname and an encoded path without dot segments.",
    ) from None


def _credential_lock() -> FileLock:
    """Keep pair comparisons and multi-slot keychain changes indivisible."""
    from moneybin.config import get_base_dir

    return FileLock(
        get_base_dir() / ".sync-credentials.lock",
        mode=0o600,
        preserve_lock_file=True,
        fallback_to_soft=False,
    )


def prepare_login(
    client: SyncClient, challenge: DeviceAuthorizationChallenge
) -> str | None:
    """Bind a local profile before disclosing its code, or return the Cloud URL."""
    uri = challenge.verification_uri_complete or challenge.verification_uri
    if not uri:
        raise SyncAPIError("Missing device authorization destination.")
    # The broker advertises its bind address, which may differ from our API
    # origin. Use the route only to choose instructions, never as a target.
    try:
        destination = urlsplit(uri)
    except ValueError:
        raise SyncAPIError("Invalid device authorization destination.") from None
    if destination.path != "/auth/device/pending":
        return uri
    if not re.fullmatch("[0-9a-f]{32}", challenge.user_code):
        raise SyncAPIError("Invalid local device pairing request.")
    client.poll_login(challenge.device_code.get_secret_value(), bind_profile=True)
    return None


class SyncClient:
    """HTTP client using profile-scoped SecretStore credentials."""

    _sleep = staticmethod(time.sleep)

    def __init__(
        self,
        server_url: str,
        profile_id: str | None = None,
        *,
        secret_store: SecretStore | None = None,
    ) -> None:
        """Bind transport to a broker identity and its secure credential store."""
        self._server_url = server_url.rstrip("/")
        validate_server_url_transport(self._server_url, allow_path_encoding=True)
        self._profile_id = profile_id
        self._store = secret_store or SecretStore.for_sync(profile_id)
        self._client = httpx.Client(base_url=self._server_url, timeout=_DEFAULT_TIMEOUT)

    @property
    def server_url(self) -> str:
        """The server this client talks to, without a trailing slash."""
        return self._server_url

    def _optional_key(self, name: str) -> str | None:
        try:
            return self._store.get_key(name)
        except SecretUnavailableError:
            raise
        except SecretNotFoundError:
            return None

    def _store_tokens(
        self,
        *,
        access_token: str,
        refresh_token: str,
        expected: tuple[str, str] | None = None,
    ) -> None:
        with _credential_lock():
            if expected is not None and self._stored_pair() != expected:
                raise SyncAuthError("Sync login changed. Retry the retained operation.")
            self._publish_tokens(access_token, refresh_token)

    def _publish_tokens(self, access_token: str, refresh_token: str) -> None:
        """Publish a verified pair; interrupted writes remain unavailable."""
        if not access_token.strip() or not refresh_token.strip():
            raise SecretStorageUnavailableError("Sync credential pair is incomplete.")
        # Separate keychain writes are not atomic. Readers must refuse a pair
        # until both new values have been verified and the marker is removed.
        self._store.set_key(_PENDING_KEY, "1")
        if self._optional_key(_PENDING_KEY) != "1":
            raise SecretStorageUnavailableError(
                "Sync credential write could not start safely."
            )
        try:
            self._store.set_key(_KEYRING_JWT_KEY, access_token)
            self._store.set_key(_KEYRING_REFRESH_KEY, refresh_token)
            self._store.set_key(_KEYRING_SERVER_KEY, self._server_url)
            if (
                self._optional_key(_KEYRING_JWT_KEY) != access_token
                or self._optional_key(_KEYRING_REFRESH_KEY) != refresh_token
                or self._optional_key(_KEYRING_SERVER_KEY) != self._server_url
            ):
                raise SecretStorageUnavailableError(
                    "Sync credential verification failed."
                )
            self._store.delete_key(_PENDING_KEY)
            if self._optional_key(_PENDING_KEY) is not None:
                raise SecretStorageUnavailableError(
                    "Sync credential publication failed."
                )
        except (SecretNotFoundError, SecretStorageUnavailableError):
            # Leave the pending marker if any part of cleanup fails. A fresh
            # client then refuses a mixed pair, even when both slots exist.
            try:
                self._delete_pair(self._store)
            except (SecretNotFoundError, SecretStorageUnavailableError):
                pass
            raise SecretStorageUnavailableError(
                "Sync credentials could not be safely stored. Unlock the OS "
                "keychain and run `moneybin sync login` again."
            ) from None

    @staticmethod
    def _delete_pair(store: SecretStore) -> None:
        for name in (
            _KEYRING_JWT_KEY,
            _KEYRING_REFRESH_KEY,
            _KEYRING_SERVER_KEY,
            _PENDING_KEY,
        ):
            try:
                store.delete_key(name)
            except SecretUnavailableError:
                raise
            except SecretNotFoundError:
                pass
            try:
                store.get_key(name)
            except SecretUnavailableError:
                raise
            except SecretNotFoundError:
                continue
            raise SecretStorageUnavailableError(
                "Sync credential removal could not be verified."
            )

    def _read_pair(self) -> tuple[str, str] | None:
        with _credential_lock():
            return self._stored_pair()

    def _stored_pair(self) -> tuple[str, str] | None:
        if self._optional_key(_PENDING_KEY) is not None:
            raise SecretStorageUnavailableError(
                "Sync credential storage was interrupted. Run `moneybin sync login` again."
            )
        access = self._optional_key(_KEYRING_JWT_KEY)
        refresh = self._optional_key(_KEYRING_REFRESH_KEY)
        if self._profile_id is not None:
            # A plaintext file from before keychain storage records no issuer. It
            # can never be presented, so remove it rather than leave a token on
            # disk, whether or not a keychain pair exists beside it.
            path = self._legacy_token_path(self._profile_id)
            try:
                path.unlink(missing_ok=True)
            except OSError:
                logger.warning(f"Could not remove the legacy sync token file {path}")
        if access is not None or refresh is not None:
            if not access or not refresh or not access.strip() or not refresh.strip():
                raise SecretStorageUnavailableError(
                    "Sync credential pair is incomplete. Run `moneybin sync login` again."
                )
            # A pair stored before pairs recorded their issuer counts as absent:
            # the address may have changed since, so no server is known to own it.
            # Kept, not deleted: an override that points elsewhere for one run
            # must not log the profile out of its own server.
            if self._optional_key(_KEYRING_SERVER_KEY) != self._server_url:
                return None
            return access, refresh
        return None

    def _read_token(self) -> str | None:
        pair = self._read_pair()
        return pair[0] if pair else None

    def _read_refresh_token(self) -> str | None:
        pair = self._read_pair()
        return pair[1] if pair else None

    @staticmethod
    def _legacy_token_path(profile_id: str | None) -> Path:
        name = f".sync_token-{profile_id}" if profile_id else ".sync_token"
        return Path.home() / ".moneybin" / name

    def logout(self) -> None:
        """Remove local credentials; this does not revoke the broker session."""
        self._clear_tokens()

    @classmethod
    def clear_tokens_for_profile(cls, profile_id: str) -> None:
        """Remove only the named broker identity's credentials and legacy file."""
        with _credential_lock():
            cls._delete_pair(SecretStore.for_sync(profile_id))
        cls._legacy_token_path(profile_id).unlink(missing_ok=True)

    def _clear_tokens(self, *, expected: tuple[str, str] | None = None) -> None:
        with _credential_lock():
            if expected is not None and self._stored_pair() != expected:
                return
            self._delete_pair(self._store)
        self._legacy_token_path(self._profile_id).unlink(missing_ok=True)

    # ------------------------------ Login ------------------------------

    def begin_login(self) -> DeviceAuthorizationChallenge:
        """Begin RFC 8628 device authorization without polling or opening a browser."""
        try:
            code_resp = self._client.post("/auth/device/code")
        except httpx.RequestError as e:
            raise SyncAPIError(
                f"sync server unreachable at {self._server_url}: {e}"
            ) from e
        code_resp.raise_for_status()
        return DeviceAuthorizationChallenge.model_validate(code_resp.json())

    def poll_login(
        self, device_code: str, *, bind_profile: bool = False
    ) -> LoginPollResult:
        """Poll device authorization once and persist tokens only on completion."""
        token_body: dict[str, str] = {"device_code": device_code}
        if self._profile_id:
            token_body["profile_id"] = self._profile_id
        elif bind_profile:
            raise SyncAPIError("Local device pairing requires a profile.")
        try:
            poll = self._client.post("/auth/device/token", json=token_body)
        except httpx.RequestError:
            raise SyncAPIError(
                "Device authorization unavailable. Please retry."
            ) from None
        if bind_profile:
            try:
                pending = poll.status_code == 202 and parse_key_json(poll.content) == {
                    "status": "pending"
                }
            except (ValueError, RecursionError):
                pending = False
            if not pending:
                raise SyncAPIError("Local administrator approval was not requested.")
            return LoginPollResult(status="pending")
        if poll.status_code == 200:
            token = AuthToken.model_validate(poll.json())
            self._store_tokens(
                access_token=token.access_token,
                refresh_token=token.refresh_token,
            )
            return LoginPollResult(status="authenticated")
        if poll.status_code == 202:
            status = poll.json().get("status")
            if status in {"pending", "slow_down"}:
                return LoginPollResult(status=status)
            raise SyncAPIError(f"unexpected 202 status: {status}")
        if poll.status_code == 403:
            raise SyncAuthError("user denied device authorization")
        if poll.status_code == 400:
            raise SyncAuthError("device code expired or invalid; restart login")
        raise SyncAPIError(
            f"unexpected status {poll.status_code} from /auth/device/token"
        )

    def login(
        self,
        *,
        open_browser: bool = True,
        challenge: DeviceAuthorizationChallenge | None = None,
    ) -> None:
        """Run the blocking CLI wrapper over the nonblocking device flow."""
        if challenge is None:
            challenge = self.begin_login()
        uri = prepare_login(self, challenge)
        if uri is None:
            print(  # noqa: T201  # temporary login instructions belong on stderr
                "On your broker, run moneybin-sync approve-device and enter this "
                "temporary code. Approve only if the broker shows profile ID "
                f"{self.consumer_id!r}. Pairing lasts until revoked.",
                file=sys.stderr,
            )
        else:
            print(f"To sign in, visit: {uri}", file=sys.stderr)  # noqa: T201
        print(f"Code: {challenge.user_code}", file=sys.stderr)  # noqa: T201
        if uri is not None and open_browser:
            try:
                webbrowser.open(uri)
            except webbrowser.Error:
                pass  # fall through; URL already printed

        interval = challenge.interval
        device_code = challenge.device_code.get_secret_value()
        while True:
            self._sleep(interval)
            result = self.poll_login(device_code)
            if result.status == "authenticated":
                return
            if result.status == "slow_down":
                interval += 5.0  # RFC 8628 §3.5

    # ------------------------------ Authed transport ------------------------------

    def _authed_request(
        self,
        method: str,
        path: str,
        *,
        json_body: dict[str, object] | None = None,
        params: dict[str, str] | None = None,
        timeout: httpx.Timeout = _DEFAULT_TIMEOUT,
    ) -> httpx.Response:
        pair = self._read_pair()
        if pair is None:
            raise SyncAuthError("not authenticated — run `moneybin sync login`")
        headers = {"Authorization": f"Bearer {pair[0]}"}
        try:
            resp = self._client.request(
                method,
                path,
                json=json_body,
                params=params,
                headers=headers,
                timeout=timeout,
            )
            if resp.status_code == 401:
                pair = self._refresh(expected=pair)
                headers["Authorization"] = f"Bearer {pair[0]}"
                resp = self._client.request(
                    method,
                    path,
                    json=json_body,
                    params=params,
                    headers=headers,
                    timeout=timeout,
                )
                if resp.status_code == 401:
                    # Refresh succeeded but the retry still 401'd — token store
                    # drift, server-side revocation, or the refresh issued a
                    # token the resource server rejects. Treat as auth (run
                    # sync login), not generic API.
                    self._clear_tokens(expected=pair)
                    raise SyncAuthError(
                        "session expired after refresh — run `moneybin sync login`"
                    )
        except httpx.RequestError:
            # Connection refused, DNS failure, timeout, etc. Wrap so
            # classify_user_error can surface a clean CLI/MCP message instead
            # of a raw httpx traceback.
            raise SyncAPIError(
                "Sync broker could not be reached; retry this operation"
            ) from None
        if resp.status_code >= 400:
            raise SyncAPIError(
                f"Sync broker request failed (HTTP {resp.status_code})",
                status_code=resp.status_code,
            )
        return resp

    def _refresh(
        self, *, expected: tuple[str, str] | None = None, key_transport: bool = False
    ) -> tuple[str, str]:
        """Serialize single-use exchanges without blocking login or logout."""
        from moneybin.config import get_base_dir

        scope = hashlib.sha256((self._profile_id or "").encode()).hexdigest()
        try:
            with FileLock(
                get_base_dir() / f".sync-refresh-{scope}.lock",
                timeout=_REFRESH_WAIT,
                mode=0o600,
                preserve_lock_file=True,
                fallback_to_soft=False,
            ):
                return self._exchange_refresh(expected, key_transport=key_transport)
        except Timeout:
            raise SyncAPIError(
                "Sync refresh is already running. Please retry."
            ) from None

    def _exchange_refresh(
        self, expected: tuple[str, str] | None, *, key_transport: bool
    ) -> tuple[str, str]:
        pair = self._read_pair()
        if expected is not None and pair != expected:
            raise SyncAuthError("Sync login changed. Retry the retained operation.")
        if pair is None:
            raise SyncAuthError("no refresh token stored — run `moneybin sync login`")
        refresh = pair[1]
        try:
            if key_transport:
                body = self._bounded_key_http(
                    "POST",
                    "/auth/refresh",
                    token=None,
                    content=json.dumps({"refresh_token": refresh}).encode(),
                    maximum=16384,
                )
                token = self._key_model(AuthToken, body)
            else:
                resp = self._client.post(
                    "/auth/refresh", json={"refresh_token": refresh}
                )
                if resp.status_code == 401:
                    raise SyncAuthError("Refresh rejected.")
                if resp.status_code != 200:
                    raise SyncAPIError(
                        "Sync session could not be refreshed. Please retry.",
                        status_code=resp.status_code,
                    )
                token = AuthToken.model_validate_json(resp.content)
        except (httpx.RequestError, ValidationError):
            raise SyncAPIError(
                "Sync session could not be refreshed. Please retry."
            ) from None
        except SyncAuthError:
            self._clear_tokens(expected=pair)
            raise SyncAuthError("session expired — run `moneybin sync login`") from None
        self._store_tokens(
            access_token=token.access_token,
            refresh_token=token.refresh_token,
            expected=pair,
        )
        return token.access_token, token.refresh_token

    def key_origin(self) -> str:
        """Require encrypted transport and explicitly derive the bare AAD origin."""
        from moneybin.privacy.sync_crypto import canonical_server_origin

        validate_server_url_transport(self._server_url)
        url = httpx.URL(self._server_url)
        try:
            loopback = (
                url.host == "localhost" or ipaddress.ip_address(url.host).is_loopback
            )
        except ValueError:
            loopback = False
        if (
            url.scheme not in {"https", "http"}
            or not url.host
            or url.userinfo
            or url.query
            or url.fragment
            or (url.scheme == "http" and not loopback)
        ):
            raise SyncAPIError(
                "Sync key operations require HTTPS or a loopback development server."
            )
        return canonical_server_origin(
            str(url.copy_with(path="", query=None, fragment=None)).rstrip("/")
        )

    @staticmethod
    def _key_model(model: type[ModelT], body: bytes) -> ModelT:
        try:
            return model.model_validate(parse_key_json(body))
        except (ValueError, RecursionError, httpx.InvalidURL):
            raise SyncAPIError("Invalid sync key response.") from None

    def _bounded_key_http(
        self,
        method: str,
        path: str,
        *,
        token: str | None,
        content: bytes | None = None,
        params: dict[str, str] | None = None,
        maximum: int = _KEY_CONTROL_BYTES,
        delivery: bool = False,
        octets: bool = False,
    ) -> bytes:
        self.key_origin()
        headers = {"Accept-Encoding": "identity", "Content-Type": "application/json"}
        if token is not None:
            headers["Authorization"] = f"Bearer {token}"
        if delivery:
            headers["MoneyBin-Delivery-Version"] = "1"
        headers["Accept"] = "application/octet-stream" if octets else "application/json"
        try:
            with self._client.stream(
                method,
                self._server_url + path,
                content=content,
                params=params,
                headers=headers,
                follow_redirects=False,
                timeout=_DEFAULT_TIMEOUT,
            ) as response:
                if response.status_code == 401:
                    raise SyncAuthError("Sync key authentication expired.")
                if response.status_code < 200 or response.status_code >= 300:
                    raise SyncAPIError("Sync key request refused.")
                if (
                    response.headers.get("content-encoding", "identity").lower()
                    != "identity"
                ):
                    raise SyncAPIError("Compressed sync key response refused.")
                length: int | None = None
                media = response.headers.get("content-type", "").lower()
                if media.split(";", 1)[0] != headers["Accept"]:
                    raise SyncAPIError("Invalid sync response type.")
                lengths = response.headers.get_list("content-length")
                if lengths:
                    if (
                        len(lengths) != 1
                        or len(lengths[0]) > len(str(maximum))
                        or not lengths[0].isascii()
                        or not lengths[0].isdecimal()
                    ):
                        raise SyncAPIError("Invalid sync response length.")
                    length = int(lengths[0])
                    if length > maximum:
                        raise SyncAPIError("Sync response exceeds its size limit.")
                if octets and (
                    length is None
                    or length < 1
                    or response.headers.get("cache-control") != "no-store"
                ):
                    raise SyncAPIError("Invalid encrypted sync response.")
                body = bytearray()
                for chunk in response.iter_bytes(chunk_size=4096):
                    if len(body) + len(chunk) > maximum:
                        raise SyncAPIError("Sync key response exceeds its size limit.")
                    body.extend(chunk)
                if length is not None and len(body) != length:
                    raise SyncAPIError("Invalid encrypted delivery length.")
                return bytes(body)
        except httpx.HTTPError:
            raise SyncAPIError(
                "Sync key transport failed; retry the retained operation."
            ) from None

    def _key_request(
        self,
        method: str,
        path: str,
        *,
        expected: Subject | None,
        content: bytes | None = None,
        params: dict[str, str] | None = None,
        maximum: int = _KEY_CONTROL_BYTES,
        delivery: bool = False,
        octets: bool = False,
    ) -> bytes:
        if expected is None and (method != "GET" or path != _READINESS_PATH):
            raise SyncAPIError("A trusted sync identity is required.")
        self.key_origin()
        pair = self._read_pair()
        if pair is None:
            raise SyncAuthError("Not authenticated; run `moneybin sync login`.")
        for attempt in range(2):
            token = pair[0]
            try:
                if expected is not None:
                    # A concurrent login must not swap the bearer after this check.
                    self._checked_readiness(
                        self._bounded_key_http(
                            "GET",
                            _READINESS_PATH,
                            token=token,
                            maximum=_READINESS_BYTES,
                        ),
                        expected,
                    )
                return self._bounded_key_http(
                    method,
                    path,
                    token=token,
                    content=content,
                    params=params,
                    maximum=maximum,
                    delivery=delivery,
                    octets=octets,
                )
            except SyncAuthError:
                if attempt == 1:
                    self._clear_tokens(expected=pair)
                    raise SyncAuthError(
                        "Sync key session expired after refresh."
                    ) from None
                pair = self._refresh(expected=pair, key_transport=True)
        raise SyncAuthError("Sync key authentication unavailable.")

    @staticmethod
    def _key_identifier(value: str) -> str:
        try:
            if str(UUID(value)) != value:
                raise ValueError
        except (ValueError, AttributeError, TypeError):
            raise SyncAPIError("Invalid sync key identifier.") from None
        return value

    def _checked_readiness(self, body: bytes, expected: Subject | None) -> KeyReadiness:
        result = self._key_model(KeyReadiness, body)
        self._verify_readiness(result, expected)
        return result

    @staticmethod
    def _verify_readiness(result: KeyReadiness, expected: Subject | None) -> None:
        if expected is not None and result.subject != expected:
            raise SyncAPIError(
                "Sync identity changed; the retained key operation was refused."
            )
        if result.active and result.active.generation != result.current_generation:
            raise SyncAPIError(
                "Active sync recipient is outside the current generation."
            )

    def delivery_readiness(self, *, expected: Subject | None) -> DeliveryReadiness:
        """Require explicit delivery status from the paired broker."""
        body = self._key_request(
            "GET",
            _READINESS_PATH,
            params={"include_delivery": "true"},
            expected=None,
            maximum=_READINESS_BYTES,
        )
        result = self._key_model(DeliveryReadiness, body)
        self._verify_readiness(result, expected)
        return result

    def key_readiness(self, *, expected: Subject | None = None) -> KeyReadiness:
        """Read authenticated owner metadata independently of recovery bytes."""
        body = self._key_request(
            "GET", _READINESS_PATH, expected=None, maximum=_READINESS_BYTES
        )
        return self._checked_readiness(body, expected)

    def key_stage(self, body: bytes, *, expected: Subject) -> RegistrationChallenge:
        """Stage the exact retained registration body."""
        return self._key_model(
            RegistrationChallenge,
            self._key_request(
                "POST", "/sync/keys/registrations", expected=expected, content=body
            ),
        )

    def key_backup(
        self, *, expected: Subject, registration_id: str | None = None
    ) -> bytes:
        """Read exact encrypted backup bytes under the recovery cap."""
        if registration_id is not None:
            self._key_identifier(registration_id)
        return self._key_request(
            "GET",
            "/sync/keys/backup",
            expected=expected,
            params={"registration_id": registration_id} if registration_id else None,
            maximum=_KEY_BACKUP_BYTES,
            octets=True,
        )

    def key_action_start(self, body: bytes, *, expected: Subject) -> KeyActionStart:
        """Start an immutable broker-mediated key action."""
        return self._key_model(
            KeyActionStart,
            self._key_request(
                "POST", "/sync/keys/actions", expected=expected, content=body
            ),
        )

    def key_action_status(
        self, action_id: str, *, expected: Subject
    ) -> KeyActionStatus:
        """Read authoritative action status without reconciling or mutating it."""
        self._key_identifier(action_id)
        return self._key_model(
            KeyActionStatus,
            self._key_request(
                "GET",
                f"/sync/keys/actions/{action_id}",
                expected=expected,
                maximum=16384,
            ),
        )

    def key_action_restart(
        self, action_id: str, *, expected: Subject
    ) -> KeyActionStart:
        """Explicitly restart eligible authority without replacing its stage."""
        self._key_identifier(action_id)
        return self._key_model(
            KeyActionStart,
            self._key_request(
                "POST", f"/sync/keys/actions/{action_id}/restart", expected=expected
            ),
        )

    def key_action_challenge(
        self, action_id: str, *, expected: Subject
    ) -> RegistrationChallenge:
        """Read the action's current native possession challenge."""
        self._key_identifier(action_id)
        return self._key_model(
            RegistrationChallenge,
            self._key_request(
                "GET", f"/sync/keys/actions/{action_id}/challenge", expected=expected
            ),
        )

    def key_activate(self, body: bytes, *, expected: Subject) -> ActivationResult:
        """Send or replay the exact retained activation body."""
        return self._key_model(
            ActivationResult,
            self._key_request(
                "POST", "/sync/keys/activate", expected=expected, content=body
            ),
        )

    # ------------------------------ Institutions ------------------------------

    def list_institutions(self) -> list[ConnectedInstitution]:
        """Return all connected institutions for the authenticated user."""
        resp = self._authed_request(
            "GET",
            "/institutions",
            params={"contract_version": "2", "consumer_id": self.consumer_id},
        )
        try:
            return [ConnectedInstitution.model_validate(item) for item in resp.json()]
        except (ValidationError, ValueError):
            raise SyncAPIError("Invalid connection listing from broker") from None

    def disconnect(
        self,
        connection_id: str,
        *,
        credential_generation: int,
        accounts: list[SyncAccountScope],
    ) -> SyncDisconnectResponse:
        """Remove precisely the confirmed generation and native account identity set."""
        try:
            response = self._authed_request(
                "DELETE",
                f"/connections/{connection_id}",
                params={"consumer_id": self.consumer_id},
                json_body={
                    "credential_generation": credential_generation,
                    "accounts": [
                        account.model_dump(mode="json", by_alias=True)
                        for account in accounts
                    ],
                },
            )
        except SyncAPIError as error:
            if error.status_code == 409:
                raise SyncAPIError(
                    "Disconnect refused; inspect current sync status and reconfirm this grant",
                    status_code=409,
                ) from None
            raise
        try:
            result = SyncDisconnectResponse.model_validate(response.json())
            if (
                result.connection_id != UUID(connection_id)
                or result.credential_generation != credential_generation
                or {account.identity for account in result.accounts}
                != {account.identity for account in accounts}
            ):
                raise ValueError("Unexpected removed grant")
            return result
        except (ValidationError, ValueError):
            raise SyncAPIError("Invalid disconnect response from broker") from None

    # ------------------------------ Link flow ------------------------------

    def initiate_link(
        self,
        *,
        provider: str = "plaid",
        provider_item_id: str | None = None,
        connection_id: str | None = None,
        return_to: str | None = None,
    ) -> LinkInitiateResponse:
        """Start a Plaid Link session; returns session_id and hosted link_url."""
        body: dict[str, object] = {"provider": provider}
        if provider == "simplefin":
            body["consumer_id"] = self.consumer_id
            if connection_id is not None:
                body["connection_id"] = connection_id
        if provider_item_id:
            body["provider_item_id"] = provider_item_id
        if return_to:
            body["return_to"] = return_to
        resp = self._authed_request("POST", "/sync/link/initiate", json_body=body)
        try:
            return LinkInitiateResponse.model_validate(resp.json())
        except (ValidationError, ValueError):
            raise SyncAPIError("Invalid link initiation response from broker") from None

    def get_link_status(self, session_id: str) -> LinkStatusResponse:
        """Single-shot GET /sync/link/status — returns whatever state the server holds.

        Used by CLI `sync link-status` and MCP `sync_status`; both are
        event-driven (caller decides when to check) rather than blocking. Use
        `poll_link_status` instead when the caller needs to block until a
        terminal state.
        """
        resp = self._authed_request(
            "GET",
            "/sync/link/status",
            params={"session_id": session_id},
        )
        try:
            status = LinkStatusResponse.model_validate(resp.json())
        except (ValidationError, ValueError):
            raise SyncAPIError("Invalid link status from broker") from None
        if status.error not in {
            None,
            "SESSION_EXPIRED",
            "EXCHANGE_FAILED",
            "claim_rejected",
            "claim_outcome_unknown",
            "payment_required",
            "rate_limited",
            "authorization_revoked",
        }:
            status.error = (
                "Link failed; inspect connection status before starting a new link"
            )
        return status

    def poll_link_status(self, session_id: str) -> LinkStatusResponse:
        """Poll GET /sync/link/status until status reaches a terminal state.

        Terminal: 'linked' (returns) or 'failed' (raises SyncLinkError).
        Times out after _LINK_POLL_DEADLINE seconds → SyncTimeoutError.
        """
        deadline = time.time() + _LINK_POLL_DEADLINE
        while time.time() < deadline:
            self._sleep(_LINK_POLL_INTERVAL)
            status = self.get_link_status(session_id)
            if status.status in {"linked", "claim_outcome_unknown"}:
                return status
            if status.status == "failed":
                raise SyncLinkError(status.error or "link session failed")
            # status == "pending" → continue
        raise SyncTimeoutError(
            "link flow timed out — user may have abandoned the browser"
        )

    # ------------------------------ Sync trigger and data ------------------------------

    @property
    def consumer_id(self) -> str:
        """Use the profile's persistent identity without exposing it as a user selector."""
        from moneybin.config import get_settings
        from moneybin.utils.user_config import get_or_create_profile_id

        return self._profile_id or get_or_create_profile_id(get_settings().profile_dir)

    def _v2_response(
        self,
        response: httpx.Response,
        model: type[ModelT],
        *,
        job_id: str | None = None,
    ) -> ModelT:
        try:
            body = response.json()
            if not isinstance(body, dict):
                raise SyncAPIError(
                    "Sync broker upgrade required for contract version 2"
                )
            body = cast(dict[str, Any], body)
            if body.get("contract_version") != 2:
                raise SyncAPIError(
                    "Sync broker upgrade required for contract version 2"
                )
            result = model.model_validate(body)
            if job_id is not None and body.get("job_id") != str(UUID(job_id)):
                raise SyncAPIError("Sync broker returned mismatched job evidence")
            return result
        except (ValidationError, ValueError):
            raise SyncAPIError("Sync broker returned invalid job evidence") from None

    def trigger_sync(
        self,
        *,
        provider_item_id: str | None = None,
        reset_cursor: bool = False,
        provider: str | None = None,
        connection_id: str | None = None,
        history_start: date | None = None,
    ) -> SyncTriggerV2Response:
        """Request a bounded v2 job under the internal consumer identity."""
        body: dict[str, object] = {
            "contract_version": 2,
            "consumer_id": self.consumer_id,
        }
        if provider_item_id is not None:
            body["provider_item_id"] = provider_item_id
        if provider is not None:
            body["provider"] = provider
        if connection_id is not None:
            body["connection_id"] = connection_id
        if history_start is not None:
            body["history_start"] = history_start.isoformat()
        if reset_cursor:
            body["force"] = True
        return self._v2_response(
            self._authed_request(
                "POST",
                "/sync/trigger",
                json_body=body,
                timeout=_LONG_TIMEOUT,
            ),
            SyncTriggerV2Response,
        )

    def get_data(self, job_id: str) -> SyncEnvelopeV2:
        """Read a held v2 envelope without advancing any checkpoint."""
        return self._v2_response(
            self._authed_request(
                "GET",
                "/sync/data",
                params={"job_id": job_id, "consumer_id": self.consumer_id},
            ),
            SyncEnvelopeV2,
            job_id=job_id,
        )

    def get_status(self, job_id: str) -> SyncStatusV2Response:
        """Read durable authenticated metadata, including after held payload expiry."""
        return self._v2_response(
            self._authed_request(
                "GET",
                "/sync/status",
                params={"job_id": job_id, "consumer_id": self.consumer_id},
            ),
            SyncStatusV2Response,
            job_id=job_id,
        )

    def ack(self, job_id: str) -> SyncAckV2Response:
        """Acknowledge a durable job and receive its stored post-ack evidence."""
        return self._v2_response(
            self._authed_request(
                "POST",
                "/sync/ack",
                json_body={"job_id": job_id, "consumer_id": self.consumer_id},
            ),
            SyncAckV2Response,
            job_id=job_id,
        )

    def trigger_delivery(
        self,
        *,
        expected: Subject,
        provider_item_id: str | None = None,
        reset_cursor: bool = False,
    ) -> DeliveryAdmission:
        """Queue a generation-pinned encrypted sync without readable fallback."""
        try:
            request = TriggerRequest.model_validate({
                **(
                    {"provider_item_id": provider_item_id}
                    if provider_item_id is not None
                    else {}
                ),
                "reset_cursor": reset_cursor,
            })
        except ValidationError:
            raise SyncAPIError("Invalid encrypted delivery request.") from None
        return self._key_model(
            DeliveryAdmission,
            self._key_request(
                "POST",
                "/sync/trigger",
                delivery=True,
                expected=expected,
                content=request.model_dump_json(exclude_none=True).encode(),
            ),
        )

    def get_delivery_status(self, job_id: str, *, expected: Subject) -> DeliveryStatus:
        """Read bounded encrypted job status without provider metadata."""
        self._key_identifier(job_id)
        result = self._key_model(
            DeliveryStatus,
            self._key_request(
                "GET",
                "/sync/status",
                delivery=True,
                expected=expected,
                params={"job_id": job_id},
            ),
        )
        if result.job_id != job_id:
            raise SyncAPIError("Invalid encrypted delivery response.")
        return result

    def get_delivery(self, job_id: str, *, expected: Subject) -> DeliveryDescriptor:
        """Read the completed delivery descriptor containing no URLs."""
        self._key_identifier(job_id)
        result = self._key_model(
            DeliveryDescriptor,
            self._key_request(
                "GET",
                "/sync/data",
                delivery=True,
                expected=expected,
                params={"job_id": job_id},
            ),
        )
        if result.job_id != job_id:
            raise SyncAPIError("Invalid encrypted delivery response.")
        return result

    def get_manifest(self, job_id: str, *, expected: Subject) -> bytes:
        """Read exact bounded manifest ciphertext from the fixed broker path."""
        self._key_identifier(job_id)
        return self._key_request(
            "GET",
            f"/sync/data/{job_id}/manifest",
            delivery=True,
            expected=expected,
            maximum=DeliveryLimits().manifest_ciphertext_bytes,
            octets=True,
        )

    def get_fragment(self, job_id: str, sequence: int, *, expected: Subject) -> bytes:
        """Read exact bounded fragment ciphertext from the fixed broker path."""
        self._key_identifier(job_id)
        if (
            type(sequence) is not int
            or not 0 <= sequence < DeliveryLimits().fragments_per_job
        ):
            raise SyncAPIError("Invalid encrypted fragment sequence.")
        return self._key_request(
            "GET",
            f"/sync/data/{job_id}/fragments/{sequence}",
            delivery=True,
            expected=expected,
            maximum=DeliveryLimits().ciphertext_fragment_bytes,
            octets=True,
        )

    def ack_delivery(
        self, job_id: str, *, manifest_digest: str, expected: Subject
    ) -> AckResponse:
        """Bind encrypted acknowledgement to the authenticated owner and manifest."""
        try:
            request = AckRequest(job_id=job_id, manifest_digest=manifest_digest)
        except ValidationError:
            raise SyncAPIError("Invalid encrypted acknowledgment.") from None
        result = self._key_model(
            AckResponse,
            self._key_request(
                "POST",
                "/sync/ack",
                delivery=True,
                expected=expected,
                content=request.model_dump_json().encode(),
            ),
        )
        if result.job_id != job_id:
            raise SyncAPIError("Invalid encrypted acknowledgment response.")
        return result
