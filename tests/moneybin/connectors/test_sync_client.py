"""Unit tests for SyncClient."""

from __future__ import annotations

import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event
from unittest.mock import Mock

import httpx
import pytest
import respx

from moneybin import error_codes
from moneybin.connectors.sync_client import (
    _DEFAULT_TIMEOUT,  # type: ignore[reportPrivateUsage]
    _KEYRING_JWT_KEY,  # type: ignore[reportPrivateUsage]
    _KEYRING_REFRESH_KEY,  # type: ignore[reportPrivateUsage]
    _KEYRING_SERVER_KEY,  # type: ignore[reportPrivateUsage]
    _LINK_POLL_DEADLINE,  # type: ignore[reportPrivateUsage]
    _LONG_TIMEOUT,  # type: ignore[reportPrivateUsage]
    SyncClient,
)
from moneybin.connectors.sync_errors import (
    SyncAPIError,
    SyncAuthError,
    SyncLinkError,
    SyncTimeoutError,
)
from moneybin.connectors.sync_models import (
    DeviceAuthorizationChallenge,
    PlaidSyncDataResponse,
    SyncAckV2Response,
    SyncEnvelopeV2,
)
from moneybin.errors import UserError
from moneybin.secrets import SecretNotFoundError, SecretStore

JOB_ID = "00000000-0000-4000-8000-000000000abc"
CONNECTION_ID = "00000000-0000-4000-8000-000000000def"
BATCH_ID = "00000000-0000-4000-8000-000000000123"


class FakeSecretStore(SecretStore):
    """An isolated in-memory credential backend for transport tests."""

    def __init__(self) -> None:
        """Start with an empty isolated credential collection."""
        self.values: dict[str, str] = {}

    def get_key(self, name: str) -> str:
        if name not in self.values:
            raise SecretNotFoundError(name)
        return self.values[name]

    def set_key(self, name: str, value: str) -> None:
        self.values[name] = value

    def delete_key(self, name: str) -> None:
        if name not in self.values:
            raise SecretNotFoundError(name)
        del self.values[name]


@pytest.fixture
def sync_client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> SyncClient:
    """Use fake credentials and a temporary home, never the real keychain."""
    for var in (
        "ALL_PROXY",
        "all_proxy",
        "HTTPS_PROXY",
        "https_proxy",
        "HTTP_PROXY",
        "http_proxy",
    ):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("HOME", str(tmp_path))
    return SyncClient(
        server_url="https://test.api",
        profile_id="test-consumer",
        secret_store=FakeSecretStore(),
    )


def test_sync_client_initial_state_has_no_token(sync_client: SyncClient) -> None:
    assert sync_client._read_token() is None  # type: ignore[reportPrivateUsage]


def test_sync_client_store_and_read_token(sync_client: SyncClient) -> None:
    sync_client._store_tokens(access_token="jwt-1", refresh_token="ref-1")  # type: ignore[reportPrivateUsage]  # noqa: S106  # test fixture, not a real credential
    assert sync_client._read_token() == "jwt-1"  # type: ignore[reportPrivateUsage]
    assert sync_client._read_refresh_token() == "ref-1"  # type: ignore[reportPrivateUsage]


def test_sync_client_clear_tokens(sync_client: SyncClient) -> None:
    sync_client._store_tokens(access_token="jwt-1", refresh_token="ref-1")  # type: ignore[reportPrivateUsage]  # noqa: S106  # test fixture, not a real credential
    sync_client._clear_tokens()  # type: ignore[reportPrivateUsage]
    assert sync_client._read_token() is None  # type: ignore[reportPrivateUsage]
    assert sync_client._read_refresh_token() is None  # type: ignore[reportPrivateUsage]


def test_timeout_constants() -> None:
    """Timeout constants per design decision (no per-endpoint config knobs)."""
    assert _DEFAULT_TIMEOUT.read == 15.0  # type: ignore[reportPrivateUsage]
    assert _LONG_TIMEOUT.read == 120.0  # type: ignore[reportPrivateUsage]
    assert _LINK_POLL_DEADLINE == 300.0  # type: ignore[reportPrivateUsage]


@respx.mock
def test_login_happy_path(sync_client: SyncClient) -> None:
    respx.post("https://test.api/auth/device/code").mock(
        return_value=httpx.Response(
            200,
            json={
                "device_code": "Ag_EE...",
                "user_code": "ABCD-EFGH",
                "verification_uri": "https://tenant.auth0.com/activate",
                "verification_uri_complete": "https://tenant.auth0.com/activate?user_code=ABCD-EFGH",
                "expires_in": 900,
                "interval": 0,  # 0 so test doesn't actually sleep
            },
        )
    )
    respx.post("https://test.api/auth/device/token").mock(
        return_value=httpx.Response(
            200,
            json={
                "access_token": "eyJ-jwt",  # test fixture, not a real credential
                "refresh_token": "v1.refresh",  # test fixture, not a real credential
                "expires_in": 3600,
                "token_type": "Bearer",
                "id_token": "eyJ-id",
            },
        )
    )
    sync_client.login(open_browser=False)
    assert sync_client._read_token() == "eyJ-jwt"  # type: ignore[reportPrivateUsage]
    assert sync_client._read_refresh_token() == "v1.refresh"  # type: ignore[reportPrivateUsage]


@respx.mock
def test_login_pending_then_success(sync_client: SyncClient) -> None:
    respx.post("https://test.api/auth/device/code").mock(
        return_value=httpx.Response(
            200,
            json={
                "device_code": "dc-1",
                "user_code": "ABCD-EFGH",
                "verification_uri": "https://x",
                "verification_uri_complete": "https://x",
                "expires_in": 900,
                "interval": 0,
            },
        )
    )
    respx.post("https://test.api/auth/device/token").mock(
        side_effect=[
            httpx.Response(202, json={"status": "pending"}),
            httpx.Response(202, json={"status": "pending"}),
            httpx.Response(
                200,
                json={
                    "access_token": "eyJ-jwt",  # test fixture, not a real credential
                    "refresh_token": "v1.refresh",  # test fixture, not a real credential
                    "expires_in": 3600,
                    "token_type": "Bearer",
                    "id_token": "eyJ-id",
                },
            ),
        ]
    )
    sync_client.login(open_browser=False)
    assert sync_client._read_token() == "eyJ-jwt"  # type: ignore[reportPrivateUsage]


@respx.mock
def test_login_slow_down_increases_interval(sync_client: SyncClient) -> None:
    respx.post("https://test.api/auth/device/code").mock(
        return_value=httpx.Response(
            200,
            json={
                "device_code": "dc-1",
                "user_code": "ABCD-EFGH",
                "verification_uri": "https://x",
                "verification_uri_complete": "https://x",
                "expires_in": 900,
                "interval": 0,
            },
        )
    )
    respx.post("https://test.api/auth/device/token").mock(
        side_effect=[
            httpx.Response(202, json={"status": "slow_down"}),
            httpx.Response(
                200,
                json={
                    "access_token": "eyJ-jwt",  # test fixture, not a real credential
                    "refresh_token": "v1.refresh",  # test fixture, not a real credential
                    "expires_in": 3600,
                    "token_type": "Bearer",
                    "id_token": "eyJ-id",
                },
            ),
        ]
    )
    # Capture sleep duration to verify slow_down triggers interval bump
    sleeps: list[float] = []
    sync_client._sleep = sleeps.append  # type: ignore[method-assign]  # test hook
    sync_client.login(open_browser=False)
    # Expect: first poll sees slow_down (interval was 0, bumped to 5); second succeeds.
    assert sleeps[-1] >= 5.0


@respx.mock
def test_login_user_denied_raises(sync_client: SyncClient) -> None:
    respx.post("https://test.api/auth/device/code").mock(
        return_value=httpx.Response(
            200,
            json={
                "device_code": "dc-1",
                "user_code": "ABCD-EFGH",
                "verification_uri": "https://x",
                "verification_uri_complete": "https://x",
                "expires_in": 900,
                "interval": 0,
            },
        )
    )
    respx.post("https://test.api/auth/device/token").mock(
        return_value=httpx.Response(403, json={"error": "access_denied"})
    )
    with pytest.raises(SyncAuthError):
        sync_client.login(open_browser=False)


@respx.mock
def test_begin_login_returns_safe_challenge_without_polling(
    sync_client: SyncClient,
) -> None:
    """Nonblocking login exposes the user challenge but never a device code."""
    token_route = respx.post("https://test.api/auth/device/token")
    respx.post("https://test.api/auth/device/code").mock(
        return_value=httpx.Response(
            200,
            json={
                "device_code": "secret-device-code",
                "user_code": "ABCD-EFGH",
                "verification_uri": "https://x/activate",
                "verification_uri_complete": "https://x/activate?code=ABCD-EFGH",
                "expires_in": 900,
                "interval": 5,
            },
        )
    )

    challenge = sync_client.begin_login()

    assert challenge.user_code == "ABCD-EFGH"
    assert challenge.verification_uri_complete == "https://x/activate?code=ABCD-EFGH"
    assert challenge.device_code.get_secret_value() == "secret-device-code"
    assert challenge.expires_in == 900
    assert token_route.call_count == 0
    assert sync_client._read_token() is None  # type: ignore[reportPrivateUsage]


@respx.mock
def test_poll_login_pending_then_stores_tokens_on_completion(
    sync_client: SyncClient,
) -> None:
    """A single poll reports pending; a later poll stores the returned tokens."""
    route = respx.post("https://test.api/auth/device/token").mock(
        side_effect=[
            httpx.Response(202, json={"status": "pending"}),
            httpx.Response(
                200,
                json={
                    "access_token": "eyJ-jwt",
                    "refresh_token": "v1.refresh",
                    "expires_in": 3600,
                    "token_type": "Bearer",
                },
            ),
        ]
    )

    pending = sync_client.poll_login("secret-device-code")
    authenticated = sync_client.poll_login("secret-device-code")

    assert pending.status == "pending"
    assert authenticated.status == "authenticated"
    assert route.call_count == 2
    assert sync_client._read_token() == "eyJ-jwt"  # type: ignore[reportPrivateUsage]
    assert sync_client._read_refresh_token() == "v1.refresh"  # type: ignore[reportPrivateUsage]


@respx.mock
def test_local_login_binds_before_showing_code(
    sync_client: SyncClient,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    code = "a" * 32
    challenge = DeviceAuthorizationChallenge.model_validate({
        "device_code": "device-secret",
        "user_code": code,
        "verification_uri_complete": "http://localhost:9000/auth/device/pending",
        "interval": 0,
        "expires_in": 300,
    })
    monkeypatch.setattr("webbrowser.open", Mock(side_effect=AssertionError("browser")))
    calls = 0

    def poll(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        assert json.loads(request.content) == {
            "device_code": "device-secret",
            "profile_id": "test-consumer",
        }
        calls += 1
        shown = capsys.readouterr().err
        assert "device-secret" not in shown
        if calls == 1:
            assert not shown
            return httpx.Response(202, json={"status": "pending"})
        assert "moneybin-sync approve-device" in shown and code in shown
        assert "test-consumer" in shown
        return httpx.Response(200, json=_TOKENS)

    respx.post("https://test.api/auth/device/token").mock(side_effect=poll)
    sync_client.login(challenge=challenge)
    assert calls == 2
    assert sync_client._read_pair() == ("new-jwt", "new-refresh")  # type: ignore[reportPrivateUsage]


_TOKENS = {
    "access_token": "new-jwt",
    "refresh_token": "new-refresh",
    "expires_in": 3600,
}


@pytest.mark.parametrize("code", ["b" * 32, "b" * 31 + "\n"])
@respx.mock
def test_local_login_rejects_auto_approval_and_unsafe_code(
    sync_client: SyncClient, capsys: pytest.CaptureFixture[str], code: str
) -> None:
    challenge = DeviceAuthorizationChallenge.model_validate({
        "device_code": "device-secret",
        "user_code": code,
        "verification_uri_complete": "http://localhost:9000/auth/device/pending",
        "interval": 0,
        "expires_in": 300,
    })
    respx.post("https://test.api/auth/device/token").respond(200, json=_TOKENS)
    with pytest.raises(SyncAPIError):
        sync_client.login(challenge=challenge, open_browser=False)
    assert sync_client._read_pair() is None  # type: ignore[reportPrivateUsage]
    assert not capsys.readouterr().err


@pytest.mark.parametrize(
    "temporary", [httpx.Response(503), httpx.ReadTimeout("private")]
)
@respx.mock
def test_temporary_refresh_preserves_pair_for_retry(
    sync_client: SyncClient, temporary: httpx.Response | httpx.ReadTimeout
) -> None:
    sync_client._store_tokens(access_token="old", refresh_token="keep")  # type: ignore[reportPrivateUsage]  # noqa: S106  # synthetic pair
    respx.get("https://test.api/institutions").mock(
        side_effect=[
            httpx.Response(401),
            httpx.Response(401),
            httpx.Response(200, json=[]),
        ]
    )
    refresh = respx.post(
        "https://test.api/auth/refresh", json={"refresh_token": "keep"}
    ).mock(side_effect=[temporary, httpx.Response(200, json=_TOKENS)])
    with pytest.raises(SyncAPIError, match="retry") as error:
        sync_client.list_institutions()
    assert "private" not in str(error.value)
    assert sync_client._read_pair() == ("old", "keep")  # type: ignore[reportPrivateUsage]
    assert sync_client.list_institutions() == []
    assert refresh.call_count == 2
    assert sync_client._read_pair() == ("new-jwt", "new-refresh")  # type: ignore[reportPrivateUsage]


@pytest.mark.parametrize("invalid", ["url", "json", "duplicate"])
@respx.mock
def test_local_login_rejects_malformed_binding(
    sync_client: SyncClient, invalid: str
) -> None:
    challenge = DeviceAuthorizationChallenge.model_validate({
        "device_code": "device-secret",
        "user_code": "b" * 32,
        "verification_uri_complete": (
            "http://[invalid/auth/device/pending"
            if invalid == "url"
            else "http://localhost:9000/auth/device/pending"
        ),
        "interval": 0,
        "expires_in": 300,
    })
    if invalid != "url":
        respx.post("https://test.api/auth/device/token").mock(
            side_effect=[
                httpx.Response(
                    202,
                    text="{"
                    if invalid == "json"
                    else '{"status":"other","status":"pending"}',
                ),
                httpx.Response(200, json=_TOKENS),
            ]
        )
    with pytest.raises(SyncAPIError):
        sync_client.login(challenge=challenge, open_browser=False)


@pytest.mark.parametrize(
    "replace_during", ["request", "refresh", "successful", "retry"]
)
@respx.mock
def test_refresh_cannot_replace_or_clear_another_login(
    sync_client: SyncClient, replace_during: str
) -> None:
    sync_client._store_tokens(access_token="old", refresh_token="old")  # type: ignore[reportPrivateUsage]  # noqa: S106  # synthetic pair

    def replace(_: httpx.Request) -> httpx.Response:
        sync_client._store_tokens(access_token="other", refresh_token="other")  # type: ignore[reportPrivateUsage]  # noqa: S106  # synthetic pair
        if replace_during == "successful":
            return httpx.Response(200, json=_TOKENS)
        return httpx.Response(401)

    def institutions(request: httpx.Request) -> httpx.Response:
        if replace_during == "request":
            return replace(request)
        if request.headers["Authorization"] == "Bearer old":
            return httpx.Response(401)
        if replace_during == "retry":
            return replace(request)
        return httpx.Response(200, json=[])

    respx.get("https://test.api/institutions").mock(side_effect=institutions)
    if replace_during == "retry":
        respx.post("https://test.api/auth/refresh").respond(200, json=_TOKENS)
    elif replace_during != "request":
        respx.post("https://test.api/auth/refresh").mock(side_effect=replace)
    with pytest.raises(SyncAuthError):
        sync_client.list_institutions()
    assert sync_client._read_pair() == ("other", "other")  # type: ignore[reportPrivateUsage]


@respx.mock
def test_authed_request_refreshes_on_401_then_retries(sync_client: SyncClient) -> None:
    sync_client._store_tokens(access_token="old-jwt", refresh_token="old-refresh")  # type: ignore[reportPrivateUsage]  # noqa: S106  # test fixture, not a real credential

    # First call: 401. Refresh succeeds with rotated tokens. Retry: 200.
    institutions_route = respx.get("https://test.api/institutions").mock(
        side_effect=[
            httpx.Response(401, json={"error": "Unauthorized"}),
            httpx.Response(200, json=[]),
        ]
    )
    refresh_route = respx.post("https://test.api/auth/refresh").mock(
        return_value=httpx.Response(
            200,
            json={
                "access_token": "new-jwt",  # test fixture, not a real credential
                "refresh_token": "new-refresh",  # test fixture, not a real credential
                "expires_in": 3600,
                "token_type": "Bearer",
            },
        )
    )

    result = sync_client.list_institutions()
    assert result == []
    assert sync_client._read_token() == "new-jwt"  # type: ignore[reportPrivateUsage]
    assert sync_client._read_refresh_token() == "new-refresh"  # type: ignore[reportPrivateUsage]
    assert institutions_route.call_count == 2
    assert refresh_route.call_count == 1


def test_single_use_refresh_waiter_cannot_clear_the_winner(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    monkeypatch.setattr("moneybin.connectors.sync_client._REFRESH_WAIT", 0.05)
    store = FakeSecretStore()
    refreshing, release = Event(), Event()
    refresh_calls: list[bytes] = []

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/auth/refresh":
            refresh_calls.append(request.content)
            if len(refresh_calls) > 1:
                return httpx.Response(401)
            refreshing.set()
            assert release.wait(5)
            return httpx.Response(200, json=_TOKENS)
        if request.headers["Authorization"] == "Bearer old":
            return httpx.Response(401)
        return httpx.Response(200, json=[])

    def client() -> SyncClient:
        instance = SyncClient(
            "https://test.api", profile_id="example", secret_store=store
        )
        instance._client = httpx.Client(  # type: ignore[reportPrivateUsage]
            base_url=instance.server_url, transport=httpx.MockTransport(handle)
        )
        return instance

    first, second = client(), client()
    first._store_tokens(access_token="old", refresh_token="once")  # type: ignore[reportPrivateUsage]  # noqa: S106  # synthetic pair
    with ThreadPoolExecutor(max_workers=1) as pool:
        winner = pool.submit(first.list_institutions)
        try:
            assert refreshing.wait(5)
            with pytest.raises(SyncAPIError, match="retry"):
                second.list_institutions()
            assert second._read_pair() == ("old", "once")  # type: ignore[reportPrivateUsage]
        finally:
            release.set()
        assert winner.result(timeout=5) == []
    assert len(refresh_calls) == 1
    assert second._read_pair() == ("new-jwt", "new-refresh")  # type: ignore[reportPrivateUsage]
    assert second.list_institutions() == []


@respx.mock
def test_refresh_failure_clears_tokens_and_raises(sync_client: SyncClient) -> None:
    sync_client._store_tokens(access_token="old-jwt", refresh_token="expired-refresh")  # type: ignore[reportPrivateUsage]  # noqa: S106  # test fixture, not a real credential

    respx.get("https://test.api/institutions").mock(
        return_value=httpx.Response(401, json={"error": "Unauthorized"})
    )
    respx.post("https://test.api/auth/refresh").mock(
        return_value=httpx.Response(401, json={"error": "refresh token expired"})
    )

    with pytest.raises(SyncAuthError):
        sync_client.list_institutions()
    assert sync_client._read_token() is None  # type: ignore[reportPrivateUsage]
    assert sync_client._read_refresh_token() is None  # type: ignore[reportPrivateUsage]


@respx.mock
def test_401_after_successful_refresh_raises_auth_not_api(
    sync_client: SyncClient,
) -> None:
    """401-after-refresh must classify as auth failure, not generic API error.

    Token store drift / server-side revocation: refresh issues a new token,
    but the retry still 401s. Must surface as SyncAuthError (run sync login),
    not as a generic SyncAPIError.
    """
    sync_client._store_tokens(access_token="old-jwt", refresh_token="old-refresh")  # type: ignore[reportPrivateUsage]  # noqa: S106  # test fixture, not a real credential

    respx.get("https://test.api/institutions").mock(
        side_effect=[
            httpx.Response(401, json={"error": "Unauthorized"}),
            httpx.Response(401, json={"error": "still unauthorized"}),
        ]
    )
    respx.post("https://test.api/auth/refresh").mock(
        return_value=httpx.Response(
            200,
            json={
                "access_token": "new-jwt",
                "refresh_token": "new-refresh",
                "expires_in": 3600,
                "token_type": "Bearer",
            },
        )
    )

    with pytest.raises(SyncAuthError, match="session expired after refresh"):
        sync_client.list_institutions()
    assert sync_client._read_token() is None  # type: ignore[reportPrivateUsage]


@respx.mock
def test_initiate_link_returns_session_and_url(sync_client: SyncClient) -> None:
    sync_client._store_tokens(access_token="jwt", refresh_token="r")  # type: ignore[reportPrivateUsage]  # noqa: S106  # test fixture, not a real credential
    respx.post("https://test.api/sync/link/initiate").mock(
        return_value=httpx.Response(
            200,
            json={
                "session_id": "sess_abc",
                "link_url": "https://hosted.plaid.com/link/xyz",
                "link_type": "widget_flow",
                "expiration": "2026-05-13T13:30:00Z",
            },
        )
    )
    result = sync_client.initiate_link()
    assert result.session_id == "sess_abc"
    assert result.link_type == "widget_flow"


@respx.mock
def test_initiate_link_passes_provider_item_id_for_update_mode(
    sync_client: SyncClient,
) -> None:
    sync_client._store_tokens(access_token="jwt", refresh_token="r")  # type: ignore[reportPrivateUsage]  # noqa: S106  # test fixture, not a real credential
    route = respx.post("https://test.api/sync/link/initiate").mock(
        return_value=httpx.Response(
            200,
            json={
                "session_id": "sess_abc",
                "link_url": "https://hosted.plaid.com/link/xyz",
                "link_type": "widget_flow",
                "expiration": "2026-05-13T13:30:00Z",
            },
        )
    )
    sync_client.initiate_link(provider_item_id="item_existing")
    sent_body = route.calls.last.request.content
    assert b"item_existing" in sent_body


@respx.mock
def test_poll_link_until_linked(sync_client: SyncClient) -> None:
    sync_client._store_tokens(access_token="jwt", refresh_token="r")  # type: ignore[reportPrivateUsage]  # noqa: S106  # test fixture, not a real credential
    respx.get("https://test.api/sync/link/status").mock(
        side_effect=[
            httpx.Response(
                200,
                json={
                    "session_id": "sess_abc",
                    "status": "pending",
                    "expiration": "2026-05-13T13:30:00Z",
                },
            ),
            httpx.Response(
                200,
                json={
                    "session_id": "sess_abc",
                    "status": "linked",
                    "provider_item_id": "item_new",
                    "institution_name": "Chase",
                    "expiration": "2026-05-13T13:30:00Z",
                },
            ),
        ]
    )
    sync_client._sleep = lambda _: None  # skip real sleep  # type: ignore[method-assign]
    result = sync_client.poll_link_status("sess_abc")
    assert result.status == "linked"
    assert result.provider_item_id == "item_new"


@respx.mock
def test_poll_link_failed_raises(sync_client: SyncClient) -> None:
    sync_client._store_tokens(access_token="jwt", refresh_token="r")  # type: ignore[reportPrivateUsage]  # noqa: S106  # test fixture, not a real credential
    respx.get("https://test.api/sync/link/status").mock(
        return_value=httpx.Response(
            200,
            json={
                "session_id": "sess_abc",
                "status": "failed",
                "error": "user cancelled flow",
                "expiration": "2026-05-13T13:30:00Z",
            },
        )
    )
    sync_client._sleep = lambda _: None  # type: ignore[method-assign]
    with pytest.raises(
        SyncLinkError,
        match="Link failed; inspect connection status before starting a new link",
    ) as exc_info:
        sync_client.poll_link_status("sess_abc")
    assert "user cancelled flow" not in str(exc_info.value)


class _FakeClock:
    """A deterministic clock: each .time() call returns the next preset value."""

    def __init__(self, values: list[float]) -> None:
        self._it = iter(values)

    def time(self) -> float:
        return next(self._it)


@respx.mock
def test_poll_link_status_keeps_polling_past_old_two_minute_deadline(
    sync_client: SyncClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The link deadline is 5 min, decoupled from the 120s sync-trigger HTTP
    # timeout: completing a real bank's OAuth + MFA can take minutes. A simulated
    # clock that crosses the OLD 120s mark while the session is still pending must
    # keep polling rather than time out.
    sync_client._store_tokens(access_token="jwt", refresh_token="r")  # type: ignore[reportPrivateUsage]  # noqa: S106  # test fixture, not a real credential
    route = respx.get("https://test.api/sync/link/status").mock(
        return_value=httpx.Response(
            200,
            json={
                "session_id": "sess_abc",
                "status": "pending",
                "expiration": "2026-05-13T13:30:00Z",
            },
        )
    )
    sync_client._sleep = lambda _: None  # type: ignore[method-assign]
    # deadline = first time.time() (0.0) + _LINK_POLL_DEADLINE (300) = 300. The
    # checks at t=130 and t=200 are past the old 120s deadline but under 300, so
    # two polls happen; t=301 ends the loop → SyncTimeoutError.
    monkeypatch.setattr(
        "moneybin.connectors.sync_client.time",
        _FakeClock([0.0, 130.0, 200.0, 301.0]),
    )
    with pytest.raises(SyncTimeoutError):
        sync_client.poll_link_status("sess_abc")
    assert route.call_count == 2


@respx.mock
def test_trigger_sync_returns_synchronous_result(sync_client: SyncClient) -> None:
    sync_client._store_tokens(access_token="jwt", refresh_token="r")  # type: ignore[reportPrivateUsage]  # noqa: S106  # test fixture, not a real credential
    respx.post("https://test.api/sync/trigger").mock(
        return_value=httpx.Response(
            201,
            json={
                "job_id": JOB_ID,
                "contract_version": 2,
                "status": "completed",
                "transaction_count": 42,
            },
        )
    )
    result = sync_client.trigger_sync()
    assert str(result.job_id) == JOB_ID
    assert result.status == "completed"
    assert result.transaction_count == 42


@respx.mock
def test_trigger_sync_passes_provider_item_id_and_force(
    sync_client: SyncClient,
) -> None:
    sync_client._store_tokens(access_token="jwt", refresh_token="r")  # type: ignore[reportPrivateUsage]  # noqa: S106  # test fixture, not a real credential
    route = respx.post("https://test.api/sync/trigger").mock(
        return_value=httpx.Response(
            201,
            json={
                "job_id": JOB_ID,
                "contract_version": 2,
                "status": "completed",
                "transaction_count": 0,
            },
        )
    )
    sync_client.trigger_sync(provider_item_id="item_x", reset_cursor=True)
    body = route.calls.last.request.content
    assert b"item_x" in body
    assert b'"force":true' in body or b'"force": true' in body
    assert b'"contract_version":2' in body or b'"contract_version": 2' in body
    assert sync_client.consumer_id.encode() in body


@respx.mock
def test_get_data_returns_parsed_sync_data(sync_client: SyncClient) -> None:
    sync_client._store_tokens(access_token="jwt", refresh_token="r")  # type: ignore[reportPrivateUsage]  # noqa: S106  # test fixture, not a real credential
    respx.get("https://test.api/sync/data").mock(
        return_value=httpx.Response(
            200,
            json={
                "job_id": JOB_ID,
                "contract_version": 2,
                "status": "completed",
                "sources": [
                    {
                        "provider": "plaid",
                        "connection_id": CONNECTION_ID,
                        "credential_generation": 1,
                        "batches": [
                            {
                                "batch_id": BATCH_ID,
                                "fetched_at": "2026-04-08T00:00:00Z",
                                "window": None,
                                "payload": {
                                    "accounts": [
                                        {
                                            "account_id": "a1",
                                            "account_type": "depository",
                                            "account_subtype": "checking",
                                            "institution_name": "Chase",
                                            "official_name": "Total",
                                            "mask": "0001",
                                        }
                                    ],
                                    "transactions": [
                                        {
                                            "transaction_id": "t1",
                                            "account_id": "a1",
                                            "transaction_date": "2026-04-07",
                                            "amount": "10.00",
                                            "description": "x",
                                            "pending": False,
                                        }
                                    ],
                                    "balances": [],
                                    "removed_transactions": [],
                                    "metadata": {
                                        "job_id": JOB_ID,
                                        "synced_at": "2026-04-08T00:00:00Z",
                                        "institutions": [
                                            {
                                                "provider_item_id": "item_x",
                                                "status": "completed",
                                                "transaction_count": 1,
                                            }
                                        ],
                                    },
                                },
                            }
                        ],
                        "outcomes": [
                            {
                                "account_id": None,
                                "native_scope": {
                                    "kind": "plaid_item",
                                    "provider_item_id": "item_x",
                                },
                                "window": None,
                                "status": "complete",
                                "error_code": None,
                            }
                        ],
                    }
                ],
            },
        )
    )
    result = sync_client.get_data(JOB_ID)
    assert isinstance(result, SyncEnvelopeV2)
    assert str(result.job_id) == JOB_ID
    assert result.sources[0].provider == "plaid"
    plaid = PlaidSyncDataResponse.model_validate(result.sources[0].batches[0].payload)
    assert plaid.transactions[0].transaction_id == "t1"


@respx.mock
def test_ack_posts_job_id_and_returns_ack_response(sync_client: SyncClient) -> None:
    sync_client._store_tokens(access_token="jwt", refresh_token="r")  # type: ignore[reportPrivateUsage]  # noqa: S106  # test fixture, not a real credential
    route = respx.post("https://test.api/sync/ack").mock(
        return_value=httpx.Response(
            200,
            json={
                "job_id": JOB_ID,
                "contract_version": 2,
                "status": "acked",
                "acked_at": "2026-04-08T00:01:00Z",
                "results": [
                    {
                        "provider": "plaid",
                        "connection_id": CONNECTION_ID,
                        "credential_generation": 1,
                        "outcomes": [],
                    }
                ],
            },
        )
    )

    result = sync_client.ack(JOB_ID)

    assert isinstance(result, SyncAckV2Response)
    assert str(result.job_id) == JOB_ID
    assert result.status == "acked"
    assert json.loads(route.calls.last.request.content) == {
        "job_id": JOB_ID,
        "consumer_id": sync_client.consumer_id,
    }


def _clear_proxy_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for var in (
        "ALL_PROXY",
        "all_proxy",
        "HTTPS_PROXY",
        "https_proxy",
        "HTTP_PROXY",
        "http_proxy",
    ):
        monkeypatch.delenv(var, raising=False)


@respx.mock
def test_login_sends_profile_id_when_set(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The client forwards its opaque profile_id so the broker namespaces the subject."""
    _clear_proxy_env(monkeypatch)
    client = SyncClient(
        server_url="https://test.api",
        secret_store=FakeSecretStore(),
        profile_id="ab12cd34ef56",
    )
    respx.post("https://test.api/auth/device/code").mock(
        return_value=httpx.Response(
            200,
            json={
                "device_code": "dev",
                "user_code": "X",
                "verification_uri_complete": "https://x",
                "interval": 0,
                "expires_in": 900,
            },
        )
    )
    token_route = respx.post("https://test.api/auth/device/token").mock(
        return_value=httpx.Response(
            200,
            json={
                "access_token": "jwt",  # test fixture, not a real credential
                "refresh_token": "ref",  # test fixture, not a real credential
                "expires_in": 3600,
                "token_type": "Bearer",
            },
        )
    )

    client.login(open_browser=False)

    sent = json.loads(token_route.calls.last.request.content)
    assert sent["profile_id"] == "ab12cd34ef56"


@respx.mock
def test_login_omits_profile_id_when_not_set(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Legacy-server compat: profile_id must be absent from the token body when not set."""
    _clear_proxy_env(monkeypatch)
    client = SyncClient(server_url="https://test.api", secret_store=FakeSecretStore())
    respx.post("https://test.api/auth/device/code").mock(
        return_value=httpx.Response(
            200,
            json={
                "device_code": "dev",
                "user_code": "X",
                "verification_uri_complete": "https://x",
                "interval": 0,
                "expires_in": 900,
            },
        )
    )
    token_route = respx.post("https://test.api/auth/device/token").mock(
        return_value=httpx.Response(
            200,
            json={
                "access_token": "jwt",  # test fixture, not a real credential
                "refresh_token": "ref",  # test fixture, not a real credential
                "expires_in": 3600,
                "token_type": "Bearer",
            },
        )
    )

    client.login(open_browser=False)

    sent = json.loads(token_route.calls.last.request.content)
    assert "profile_id" not in sent


def test_tokens_are_isolated_per_profile(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Two profiles must not share a keychain slot — tokens encode a per-profile subject."""
    _clear_proxy_env(monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path))
    store: dict[tuple[str, str], str] = {}

    def _set(service: str, user: str, pw: str) -> None:
        store[(service, user)] = pw

    def _get(service: str, user: str) -> str | None:
        return store.get((service, user))

    monkeypatch.setattr("moneybin.secrets.keyring.set_password", _set)
    monkeypatch.setattr("moneybin.secrets.keyring.get_password", _get)

    def delete(service: str, user: str) -> None:
        store.pop((service, user), None)

    monkeypatch.setattr("moneybin.secrets.keyring.delete_password", delete)

    alice = SyncClient(server_url="https://test.api", profile_id="aaaaaaaaaaaa")
    bob = SyncClient(server_url="https://test.api", profile_id="bbbbbbbbbbbb")

    alice._store_tokens(access_token="jwt-a", refresh_token="ref-a")  # type: ignore[reportPrivateUsage]  # noqa: S106  # test fixture

    assert alice._read_token() == "jwt-a"  # type: ignore[reportPrivateUsage]
    assert bob._read_token() is None  # type: ignore[reportPrivateUsage]


@pytest.mark.parametrize("cleanup", ["logout", "refresh_failure"])
def test_named_cleanup_preserves_unscoped_and_sibling_credentials(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cleanup: str
) -> None:
    """Credential cleanup only removes storage for the known broker identity."""
    _clear_proxy_env(monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path))
    store: dict[tuple[str, str], str] = {}

    def _set(service: str, user: str, pw: str) -> None:
        store[(service, user)] = pw

    def _get(service: str, user: str) -> str | None:
        return store.get((service, user))

    def _delete(service: str, user: str) -> None:
        store.pop((service, user), None)

    monkeypatch.setattr("moneybin.secrets.keyring.set_password", _set)
    monkeypatch.setattr("moneybin.secrets.keyring.get_password", _get)
    monkeypatch.setattr("moneybin.secrets.keyring.delete_password", _delete)

    # A legacy (unscoped) token left by a pre-per-profile version of the client.
    store[("moneybin-sync", _KEYRING_JWT_KEY)] = "legacy-jwt"
    store[("moneybin-sync", _KEYRING_REFRESH_KEY)] = "legacy-ref"

    alice = SyncClient(server_url="https://test.api", profile_id="aaaaaaaaaaaa")
    bob = SyncClient(server_url="https://test.api", profile_id="bbbbbbbbbbbb")
    alice._store_tokens(access_token="jwt-a", refresh_token="ref-a")  # type: ignore[reportPrivateUsage]  # noqa: S106  # test fixture
    bob._store_tokens(access_token="jwt-b", refresh_token="ref-b")  # type: ignore[reportPrivateUsage]  # noqa: S106  # test fixture

    store[("moneybin-sync", "pending")] = "legacy-pending"
    directory = tmp_path / ".moneybin"
    directory.mkdir()
    legacy_file = directory / ".sync_token"
    sibling_file = directory / ".sync_token-bbbbbbbbbbbb"
    scoped_file = directory / ".sync_token-aaaaaaaaaaaa"
    for path in (legacy_file, sibling_file, scoped_file):
        path.write_text('{"jwt":"stale-access","refresh_token":"stale-refresh"}')

    if cleanup == "logout":
        alice.logout()
    else:
        with respx.mock:
            respx.post("https://test.api/auth/refresh").mock(
                return_value=httpx.Response(401)
            )
            with pytest.raises(SyncAuthError):
                alice._refresh()  # type: ignore[reportPrivateUsage]  # exercise failed-refresh cleanup

    # The scoped identity is removed; unknown legacy identity remains intact.
    assert alice._read_token() is None  # type: ignore[reportPrivateUsage]
    assert alice._read_refresh_token() is None  # type: ignore[reportPrivateUsage]
    assert store[("moneybin-sync", _KEYRING_JWT_KEY)] == "legacy-jwt"
    assert store[("moneybin-sync", _KEYRING_REFRESH_KEY)] == "legacy-ref"
    assert store[("moneybin-sync", "pending")] == "legacy-pending"
    assert legacy_file.exists()
    assert sibling_file.exists()
    assert not scoped_file.exists()
    # Bob's scoped slots are untouched.
    assert bob._read_token() == "jwt-b"  # type: ignore[reportPrivateUsage]
    assert bob._read_refresh_token() == "ref-b"  # type: ignore[reportPrivateUsage]

    # A deliberately unscoped client can still clear its own legacy identity.
    SyncClient(server_url="https://test.api").logout()
    assert ("moneybin-sync", _KEYRING_JWT_KEY) not in store
    assert ("moneybin-sync", _KEYRING_REFRESH_KEY) not in store
    assert ("moneybin-sync", "pending") not in store
    assert not legacy_file.exists()
    # Bob's own reads above already removed his issuer-less plaintext file.
    assert not sibling_file.exists()
    assert bob._read_token() == "jwt-b"  # type: ignore[reportPrivateUsage]  # sibling credential isolation


def test_clear_tokens_for_profile_deletes_only_that_profiles_scoped_slots(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """clear_tokens_for_profile removes one profile's scoped slots, sparing siblings + legacy.

    Used when a profile is deleted: it must NOT touch the legacy unscoped slots
    (which may belong to another/legacy identity) or other profiles' tokens.
    """
    _clear_proxy_env(monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path))
    store: dict[tuple[str, str], str] = {}

    def _set(service: str, user: str, pw: str) -> None:
        store[(service, user)] = pw

    def _get(service: str, user: str) -> str | None:
        return store.get((service, user))

    def _delete(service: str, user: str) -> None:
        store.pop((service, user), None)

    monkeypatch.setattr("moneybin.secrets.keyring.set_password", _set)
    monkeypatch.setattr("moneybin.secrets.keyring.get_password", _get)
    monkeypatch.setattr("moneybin.secrets.keyring.delete_password", _delete)

    alice = SyncClient(server_url="https://test.api", profile_id="aaaaaaaaaaaa")
    bob = SyncClient(server_url="https://test.api", profile_id="bbbbbbbbbbbb")
    alice._store_tokens(access_token="jwt-a", refresh_token="ref-a")  # type: ignore[reportPrivateUsage]  # noqa: S106  # test fixture
    bob._store_tokens(access_token="jwt-b", refresh_token="ref-b")  # type: ignore[reportPrivateUsage]  # noqa: S106  # test fixture
    store[("moneybin-sync", _KEYRING_JWT_KEY)] = "legacy-jwt"

    SyncClient.clear_tokens_for_profile("aaaaaaaaaaaa")

    assert alice._read_token() is None  # type: ignore[reportPrivateUsage]
    assert alice._read_refresh_token() is None  # type: ignore[reportPrivateUsage]
    # Sibling profile and legacy unscoped slot are untouched.
    assert bob._read_token() == "jwt-b"  # type: ignore[reportPrivateUsage]
    assert store[("moneybin-sync", _KEYRING_JWT_KEY)] == "legacy-jwt"


@respx.mock
def test_login_reuses_a_supplied_challenge(sync_client: SyncClient) -> None:
    """The address check already holds a device code; login must not ask again."""
    code_route = respx.post("https://test.api/auth/device/code")
    respx.post("https://test.api/auth/device/token").mock(
        return_value=httpx.Response(
            200,
            json={
                "access_token": "eyJ-jwt",  # test fixture, not a real credential
                "refresh_token": "v1.refresh",  # test fixture, not a real credential
                "expires_in": 3600,
                "token_type": "Bearer",
            },
        )
    )
    challenge = DeviceAuthorizationChallenge.model_validate({
        "device_code": "dc-supplied",
        "user_code": "ABCD-EFGH",
        "verification_uri": "https://x",
        "expires_in": 900,
        "interval": 0,
    })

    sync_client.login(open_browser=False, challenge=challenge)

    assert not code_route.called
    assert sync_client._read_token() == "eyJ-jwt"  # type: ignore[reportPrivateUsage]


# --- Credentials are bound to the server that issued them -------------------


def _clients_sharing_a_store() -> tuple[SyncClient, SyncClient, FakeSecretStore]:
    store = FakeSecretStore()
    issuer = SyncClient(server_url="https://a.example.test", secret_store=store)
    other = SyncClient(server_url="https://b.example.test", secret_store=store)
    return issuer, other, store


def test_tokens_are_not_presented_to_a_different_server(
    sync_client: SyncClient,
) -> None:
    """However the address changed, another server never sees these tokens."""
    issuer, other, _ = _clients_sharing_a_store()
    issuer._store_tokens(access_token="jwt-a", refresh_token="refresh-a")  # type: ignore[reportPrivateUsage]  # noqa: S106  # test fixture, not a credential

    assert other._read_token() is None  # type: ignore[reportPrivateUsage]
    assert other._read_refresh_token() is None  # type: ignore[reportPrivateUsage]


def test_tokens_survive_a_different_server_looking(sync_client: SyncClient) -> None:
    """A temporary override must not log the profile out of its own server."""
    issuer, other, _ = _clients_sharing_a_store()
    issuer._store_tokens(access_token="jwt-a", refresh_token="refresh-a")  # type: ignore[reportPrivateUsage]  # noqa: S106  # test fixture, not a credential

    other._read_token()  # type: ignore[reportPrivateUsage]

    assert issuer._read_token() == "jwt-a"  # type: ignore[reportPrivateUsage]


def test_tokens_with_no_recorded_issuer_are_never_presented(
    sync_client: SyncClient,
) -> None:
    """The address may have changed since the pair was stored, so no server gets it."""
    issuer, other, store = _clients_sharing_a_store()
    store.values[_KEYRING_JWT_KEY] = "jwt-old"
    store.values["refresh_token"] = "refresh-old"  # noqa: S105  # test fixture, not a credential

    assert issuer._read_token() is None  # type: ignore[reportPrivateUsage]
    assert other._read_token() is None  # type: ignore[reportPrivateUsage]
    assert _KEYRING_SERVER_KEY not in store.values


def test_logout_removes_the_server_binding(sync_client: SyncClient) -> None:
    issuer, _, store = _clients_sharing_a_store()
    issuer._store_tokens(access_token="jwt-a", refresh_token="refresh-a")  # type: ignore[reportPrivateUsage]  # noqa: S106  # test fixture, not a credential

    issuer.logout()

    assert store.values == {}


@pytest.mark.parametrize(
    "raw",
    [
        "https://trusted.example。attacker.test/sync",
        "https://trusted.example．attacker.test/sync",
        "https://trusted.example｡attacker.test/sync",
        "https://test.api/a/../sync",
        "https://test.api/a/./sync",
        "https:// test.api/sync",
        "https://test.api/sync path/../sync",
        "https://test.api/café/./sync",
        "https://goód.example.test/sync",
        "https://☃.example.test/sync",
    ],
)
def test_transport_rewrite_is_refused_before_client_or_credential_access(
    raw: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    transport = Mock()
    store_factory = Mock()
    monkeypatch.setattr(httpx, "Client", transport)
    monkeypatch.setattr(SecretStore, "for_sync", store_factory)

    with pytest.raises(UserError) as excinfo:
        SyncClient(raw, profile_id="synthetic-profile")

    assert excinfo.value.code == error_codes.MUTATION_INVALID_INPUT
    assert raw not in str(excinfo.value)
    transport.assert_not_called()
    store_factory.assert_not_called()


@pytest.mark.parametrize("path", ["sync path", "café"])
def test_legacy_path_encoding_never_authorizes_key_or_delivery_transport(
    path: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin.connectors.sync_encryption_models import Subject

    store = FakeSecretStore()
    read = Mock(side_effect=AssertionError("accessed credentials"))
    monkeypatch.setattr(store, "get_key", read)
    client = SyncClient(f"https://test.api/{path}", secret_store=store)
    with pytest.raises(UserError) as excinfo:
        client.key_readiness()
    assert excinfo.value.code == error_codes.MUTATION_INVALID_INPUT
    with pytest.raises(UserError):
        client.trigger_delivery(expected=Subject(issuer="test", subject="alice"))
    read.assert_not_called()


def test_malformed_address_refusal_keeps_credentials_and_errors_private(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    raw = "https://synthetic-user:synthetic-password@☃.example.test/sync?private=query"
    store = FakeSecretStore()
    before = {"jwt": "existing-access", "refresh_token": "existing-refresh"}
    store.values.update(before)
    transport = Mock()
    monkeypatch.setattr(httpx, "Client", transport)

    with pytest.raises(UserError) as excinfo:
        SyncClient(raw, secret_store=store)

    assert excinfo.value.code == error_codes.MUTATION_INVALID_INPUT
    assert excinfo.value.__cause__ is None
    assert excinfo.value.__suppress_context__
    for private in (raw, "synthetic-user", "synthetic-password", "private=query"):
        assert private not in str(excinfo.value)
        assert private not in caplog.text
    assert store.values == before
    transport.assert_not_called()


@pytest.mark.parametrize(
    ("server_url", "endpoint"),
    [
        ("https://test.api", "https://test.api/auth/device/code"),
        ("https://test.api/sync/", "https://test.api/sync/auth/device/code"),
        ("http://localhost:8000/sync", "http://localhost:8000/sync/auth/device/code"),
        ("http://[::1]:8000/sync", "http://[::1]:8000/sync/auth/device/code"),
    ],
)
@respx.mock
def test_canonical_address_preserves_transport_prefix_and_credential_issuer(
    server_url: str, endpoint: str
) -> None:
    route = respx.post(endpoint).mock(
        return_value=httpx.Response(
            200,
            json={
                "device_code": "synthetic-device-code",
                "user_code": "ABCD-EFGH",
                "verification_uri": "https://test.api/device",
                "expires_in": 600,
            },
        )
    )
    store = FakeSecretStore()
    client = SyncClient(server_url, secret_store=store)
    try:
        client.begin_login()
        client._store_tokens(access_token="jwt-1", refresh_token="ref-1")  # type: ignore[reportPrivateUsage]  # noqa: S106  # synthetic credentials
        assert str(route.calls.last.request.url) == endpoint
        assert client.server_url == server_url.rstrip("/")
        assert store.values["server"] == server_url.rstrip("/")
    finally:
        client._client.close()  # type: ignore[reportPrivateUsage]  # close test transport
