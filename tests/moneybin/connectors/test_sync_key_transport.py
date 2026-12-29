"""Bounded key transport never exposes remote bodies or follows redirects."""

from collections.abc import Iterator
from pathlib import Path

import httpx
import pytest

from moneybin.connectors.sync_client import SyncClient
from moneybin.connectors.sync_errors import SyncAPIError, SyncAuthError
from tests.moneybin.test_services.test_sync_key_service import MemoryStore

pytestmark = pytest.mark.unit


class Chunks(httpx.SyncByteStream):
    """An oversized chunked response without a declared length."""

    def __iter__(self) -> Iterator[bytes]:
        """Yield bounded transport chunks exceeding the total key limit."""
        for _ in range(100):
            yield b"x" * 1024


@pytest.mark.parametrize(
    "kind", ["redirect", "compressed", "chunked", "error", "invalid"]
)
def test_unsafe_key_response_is_sanitized_and_bounded(kind: str) -> None:
    def handle(_: httpx.Request) -> httpx.Response:
        if kind == "redirect":
            return httpx.Response(
                307, headers={"Location": "https://other.example/private"}
            )
        if kind == "compressed":
            return httpx.Response(
                200, headers={"Content-Encoding": "gzip"}, stream=Chunks()
            )
        if kind == "chunked":
            return httpx.Response(200, stream=Chunks())
        return httpx.Response(500 if kind == "error" else 200, text="private-material")

    client = SyncClient("https://broker.example/api", secret_store=MemoryStore())
    client._client = httpx.Client(transport=httpx.MockTransport(handle))  # type: ignore[reportPrivateUsage]
    with pytest.raises(SyncAPIError) as raised:
        client.key_readiness()
    assert "private-material" not in str(raised.value)
    assert raised.value.__cause__ is None


def test_remote_http_refused_before_key_transport() -> None:
    client = SyncClient("http://broker.example/api", secret_store=MemoryStore())
    with pytest.raises(SyncAPIError, match="HTTPS"):
        client.key_readiness()


@pytest.mark.parametrize("new_login", [False, True])
def test_rejected_key_refresh_clears_only_stale_credentials(
    new_login: bool,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setenv("HOME", str(tmp_path))
    store = MemoryStore()
    store.values["key_lifecycle:v1"] = "retained-operation"
    requests: list[str] = []

    def handle(request: httpx.Request) -> httpx.Response:
        requests.append(request.url.path)
        if request.url.path.endswith("/refresh") and new_login:
            store.values.update({
                "jwt": "other-access",
                "refresh_token": "other-refresh",
            })
        return httpx.Response(401, text="private-response")

    client = SyncClient("https://broker.example/api", secret_store=store)
    client._client = httpx.Client(transport=httpx.MockTransport(handle))  # type: ignore[reportPrivateUsage]
    with pytest.raises(SyncAuthError) as raised:
        client.key_readiness()
    assert "moneybin sync login" in str(raised.value)
    assert raised.value.__cause__ is None
    for marker in ("opaque-access", "opaque-refresh", "private-response"):
        assert marker not in str(raised.value) and marker not in caplog.text
    if new_login:
        assert store.values == {
            "jwt": "other-access",
            "refresh_token": "other-refresh",
            "server": "https://broker.example/api",
            "key_lifecycle:v1": "retained-operation",
        }
    else:
        assert store.values == {"key_lifecycle:v1": "retained-operation"}
        with pytest.raises(SyncAuthError, match="moneybin sync login"):
            client.key_readiness()
    assert requests == ["/api/sync/keys/readiness", "/api/auth/refresh"]


@pytest.mark.parametrize("changed_during", ["readiness", "refresh"])
def test_key_refresh_does_not_use_or_replace_concurrent_login(
    changed_during: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from tests.moneybin.test_services.test_sync_key_service import Broker

    monkeypatch.setenv("HOME", str(tmp_path))
    store, broker = MemoryStore(), Broker()
    new_pair = {"jwt": "other-access", "refresh_token": "other-refresh"}

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/" + changed_during):
            store.values.update(new_pair)
        if request.url.path.endswith("/readiness"):
            return httpx.Response(401)
        assert changed_during == "refresh", "attempted refresh for another login"
        return broker.handle(request)

    client = SyncClient("https://broker.example/api", secret_store=store)
    client._client = httpx.Client(transport=httpx.MockTransport(handle))  # type: ignore[reportPrivateUsage]
    with pytest.raises(SyncAuthError):
        client.key_readiness()
    assert store.values == {**new_pair, "server": "https://broker.example/api"}


@pytest.mark.parametrize("kind", ["unavailable", "timeout"])
def test_transient_key_refresh_failure_keeps_credentials_for_retry(
    kind: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from tests.moneybin.test_services.test_sync_key_service import Broker

    monkeypatch.setenv("HOME", str(tmp_path))
    store, broker = MemoryStore(), Broker()
    original = dict(store.values)
    refresh_calls = 0

    def handle(request: httpx.Request) -> httpx.Response:
        nonlocal refresh_calls
        if request.url.path.endswith("/refresh"):
            refresh_calls += 1
            if refresh_calls == 1:
                if kind == "timeout":
                    raise httpx.ReadTimeout("private-response")
                return httpx.Response(503, text="private-response")
        elif request.headers["Authorization"] == "Bearer opaque-access":
            return httpx.Response(401)
        return broker.handle(request)

    client = SyncClient("https://broker.example/api", secret_store=store)
    client._client = httpx.Client(transport=httpx.MockTransport(handle))  # type: ignore[reportPrivateUsage]
    with pytest.raises(SyncAPIError) as raised:
        client.key_readiness()
    assert "private-response" not in str(raised.value)
    assert store.values == original
    assert client.key_readiness().subject.subject == "synthetic-owner"
    assert refresh_calls == 2


def test_key_mutation_cannot_bypass_expected_owner_check() -> None:
    from typing import cast

    from moneybin.connectors.sync_encryption_models import Subject

    def forbidden(_: httpx.Request) -> httpx.Response:
        pytest.fail("a registration without an expected owner reached transport")

    client = SyncClient("https://broker.example/api", secret_store=MemoryStore())
    client._client = httpx.Client(transport=httpx.MockTransport(forbidden))  # type: ignore[reportPrivateUsage]
    with pytest.raises(SyncAPIError):
        client.key_stage(b"{}", expected=cast(Subject, None))


@pytest.mark.parametrize("kind", ["duplicate_json", "false_length", "wrong_media"])
def test_ambiguous_key_response_is_rejected(kind: str) -> None:
    from tests.moneybin.test_services.test_sync_key_service import Broker

    def handle(request: httpx.Request) -> httpx.Response:
        data = Broker().handle(request).content
        headers = {"Content-Type": "application/json"}
        if kind == "duplicate_json":
            data = b'{"version":0,' + data[1:]
        elif kind == "false_length":
            headers["Content-Length"] = "1"
        else:
            headers["Content-Type"] = "text/plain"
        return httpx.Response(200, content=data, headers=headers)

    client = SyncClient("https://broker.example/api", secret_store=MemoryStore())
    client._client = httpx.Client(transport=httpx.MockTransport(handle))  # type: ignore[reportPrivateUsage]
    with pytest.raises(SyncAPIError):
        client.key_readiness()


@pytest.mark.parametrize(
    "url",
    [
        "http://authorize.example/auth/key_actions/{id}",
        "https://user@authorize.example/auth/key_actions/{id}",
        "https://authorize.example/auth/key_actions/{id}?secret=value",
        "https://authorize.example/auth/key_actions/{id}#private",
        "https://authorize.example/auth/key_actions/other",
    ],
)
def test_action_url_requires_exact_https_uuid_path(url: str) -> None:
    from pydantic import ValidationError

    from moneybin.connectors.sync_key_models import KeyActionStart

    action_id = "11111111-1111-4111-8111-111111111111"
    with pytest.raises((ValidationError, ValueError)):
        KeyActionStart(
            version=1,
            action_id=action_id,
            action_digest="d" * 64,
            authorization_url=url.format(id=action_id),
            expires_at=100,
        )


def test_boolean_action_version_refused() -> None:
    from pydantic import ValidationError

    from moneybin.connectors.sync_key_models import KeyActionStart

    action_id = "11111111-1111-4111-8111-111111111111"
    with pytest.raises(ValidationError):
        KeyActionStart.model_validate({
            "version": True,
            "action_id": action_id,
            "action_digest": "d" * 64,
            "expires_at": 100,
            "authorization_url": f"https://authorize.example/auth/key_actions/{action_id}",
        })


@pytest.mark.parametrize(
    "extra",
    [
        {},
        {"authorization_method": "browser"},
        {"authorization_method": "local_admin", "authorization_url": None},
        {
            "authorization_method": "local_admin",
            "authorization_url": "https://authorize.example/auth/key_actions/11111111-1111-4111-8111-111111111111",
        },
    ],
)
def test_action_requires_one_unambiguous_authority(
    extra: dict[str, str | None],
) -> None:
    from pydantic import ValidationError

    from moneybin.connectors.sync_key_models import KeyActionStart

    with pytest.raises(ValidationError):
        KeyActionStart.model_validate({
            "version": 1,
            "action_id": "11111111-1111-4111-8111-111111111111",
            "action_digest": "d" * 64,
            "expires_at": 100,
            **extra,
        })


def test_key_action_identifier_cannot_change_fixed_path() -> None:
    from moneybin.connectors.sync_encryption_models import Subject

    client = SyncClient("https://broker.example/api", secret_store=MemoryStore())

    def forbidden(_: httpx.Request) -> httpx.Response:
        pytest.fail("invalid action identifier reached transport")

    client._client = httpx.Client(transport=httpx.MockTransport(forbidden))  # type: ignore[reportPrivateUsage]
    with pytest.raises(SyncAPIError, match="identifier"):
        client.key_action_status("../backup", expected=Subject(issuer="i", subject="s"))


@pytest.mark.parametrize(
    "url, expected",
    [
        ("http://127.0.0.1:8000/api", "http://127.0.0.1:8000"),
        ("http://[::1]:8000/api", "http://[::1]:8000"),
        ("https://broker.example/api", "https://broker.example"),
    ],
)
def test_key_origin_preserves_selected_base_path(url: str, expected: str) -> None:
    client = SyncClient(url, secret_store=MemoryStore())
    assert client.key_origin() == expected
    assert client.server_url == url


def test_owner_check_and_mutation_use_same_captured_bearer() -> None:
    from moneybin.connectors.sync_encryption_models import Subject

    store = MemoryStore()
    mutations: list[str] = []
    owner = Subject(issuer="https://identity.example", subject="owner-a")
    action_id = "11111111-1111-4111-8111-111111111111"

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/readiness"):
            token = request.headers["Authorization"]
            # A second process logs another account into this same profile.
            store.values["jwt"] = "other-account-token"
            return httpx.Response(
                200,
                json={
                    "version": 1,
                    "suite": "age-x25519-v1",
                    "subject": owner.model_dump()
                    if token == "Bearer opaque-access"  # noqa: S105  # synthetic bearer fixture
                    else {"issuer": "https://identity.example", "subject": "owner-b"},
                    "ready": False,
                    "active": None,
                    "recovery_ready": False,
                    "current_generation": None,
                },
            )
        mutations.append(request.headers["Authorization"])
        return httpx.Response(
            200,
            json={
                "version": 1,
                "action_id": action_id,
                "action_digest": "d" * 64,
                "expires_at": 100,
                "authorization_url": f"https://authorize.example/auth/key_actions/{action_id}",
            },
        )

    client = SyncClient("https://broker.example/api", secret_store=store)
    client._client = httpx.Client(transport=httpx.MockTransport(handle))  # type: ignore[reportPrivateUsage]
    client.key_action_start(b"{}", expected=owner)
    assert mutations == ["Bearer opaque-access"]


def test_malformed_network_action_url_remains_sanitized() -> None:
    from moneybin.connectors.sync_encryption_models import Subject
    from tests.moneybin.test_services.test_sync_key_service import OWNER, Broker

    broker = Broker()
    marker = "synthetic-private-port-marker"

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/actions"):
            return httpx.Response(
                200,
                json={
                    "version": 1,
                    "action_id": broker.action_id,
                    "action_digest": "d" * 64,
                    "expires_at": 100,
                    "authorization_url": f"https://authorize.example:{marker}/auth/key_actions/{broker.action_id}",
                },
            )
        return broker.handle(request)

    client = SyncClient("https://broker.example/api", secret_store=MemoryStore())
    client._client = httpx.Client(transport=httpx.MockTransport(handle))  # type: ignore[reportPrivateUsage]
    with pytest.raises(SyncAPIError) as raised:
        client.key_action_start(b"{}", expected=Subject(**OWNER))
    assert str(raised.value) == "Invalid sync key response."
    assert marker not in str(raised.value) and raised.value.__cause__ is None
    assert raised.value.__suppress_context__
