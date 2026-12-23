"""Bounded key transport never exposes remote bodies or follows redirects."""

from collections.abc import Iterator

import httpx
import pytest

from moneybin.connectors.sync_client import SyncClient
from moneybin.connectors.sync_errors import SyncAPIError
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
