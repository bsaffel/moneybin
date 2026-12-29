"""Encrypted delivery transport binds identity and never accepts readable fallback."""

import json
from collections.abc import Iterator
from typing import cast

import httpx
import pytest

from moneybin.connectors.sync_client import SyncClient
from moneybin.connectors.sync_encryption_models import DeliveryLimits, Subject
from moneybin.connectors.sync_errors import SyncAPIError
from tests.moneybin.test_services.test_sync_key_service import MemoryStore

pytestmark = pytest.mark.unit
JOB = "11111111-1111-4111-8111-111111111111"
GENERATION = "22222222-2222-4222-8222-222222222222"
OWNER = Subject(issuer="https://issuer.test/", subject="synthetic-owner")
EXPIRES = "2099-01-01T00:00:00Z"


def readiness(owner: Subject = OWNER) -> dict[str, object]:
    return {
        "version": 1,
        "suite": "age-x25519-v1",
        "subject": owner.model_dump(),
        "ready": False,
        "active": None,
        "recovery_ready": False,
        "current_generation": None,
    }


def client_for(handle: object) -> SyncClient:
    store = MemoryStore()
    store.values.update({"server": "https://broker.test/api", "jwt": "captured-token"})
    client = SyncClient(store.values["server"], secret_store=store)
    client._client = httpx.Client(transport=httpx.MockTransport(handle))  # type: ignore[arg-type]
    return client


class Chunks(httpx.SyncByteStream):
    """Yield more than the negotiated control limit without buffering a body."""

    def __iter__(self) -> Iterator[bytes]:
        """Produce incremental chunks until the client refuses overflow."""
        for _ in range(300):
            yield b"x" * 4096


@pytest.mark.parametrize(
    "kind",
    [
        "chunked",
        "false_length",
        "redirect",
        "compressed",
        "plaintext",
        "error",
        "arbitrary_url",
        "huge_length",
    ],
)
def test_descriptor_refuses_unsafe_response_without_downgrade(kind: str) -> None:
    seen: list[str] = []

    def handle(request: httpx.Request) -> httpx.Response:
        seen.append(str(request.url))
        if request.url.path.endswith("readiness"):
            return httpx.Response(200, json=readiness())
        assert request.headers["MoneyBin-Delivery-Version"] == "1"
        if kind in {"chunked", "false_length"}:
            return httpx.Response(
                200,
                headers={
                    "Content-Type": "application/json",
                    **({"Content-Length": "1"} if kind == "false_length" else {}),
                },
                stream=Chunks(),
            )
        if kind == "huge_length":
            return httpx.Response(
                200,
                content=b"{}",
                headers={
                    "Content-Type": "application/json",
                    "Content-Length": "9" * 5000,
                },
            )
        if kind == "redirect":
            return httpx.Response(
                307, headers={"Location": "https://other.test/private-material"}
            )
        if kind == "compressed":
            return httpx.Response(
                200, headers={"Content-Encoding": "gzip"}, stream=Chunks()
            )
        if kind in {"plaintext", "error"}:
            return httpx.Response(
                500 if kind == "error" else 200,
                json={"transactions": [{"private-material": "secret"}]},
            )
        return httpx.Response(
            200,
            json={
                "version": 1,
                "suite": "age-x25519-v1",
                "job_id": JOB,
                "generation": GENERATION,
                "manifest_digest": "d" * 64,
                "manifest_bytes": 1,
                "expires_at": EXPIRES,
                "manifest_url": "https://other.test/private-material",
            },
        )

    with pytest.raises(SyncAPIError) as raised:
        client_for(handle).get_delivery(JOB, expected=OWNER)
    assert "private-material" not in str(raised.value)
    assert raised.value.__cause__ is None
    assert len(seen) == 2
    assert all(url.startswith("https://broker.test/api/") for url in seen)


@pytest.mark.parametrize(
    "kind",
    ["missing_length", "false_length", "wrong_media", "missing_cache", "overflow"],
)
def test_ciphertext_requires_exact_bounded_octets(kind: str) -> None:
    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("readiness"):
            return httpx.Response(200, json=readiness())
        headers = {
            "Content-Type": "application/octet-stream",
            "Content-Length": "3",
            "Cache-Control": "no-store",
        }
        if kind == "missing_length":
            headers.pop("Content-Length")
        elif kind == "false_length":
            headers["Content-Length"] = "2"
        elif kind == "wrong_media":
            headers["Content-Type"] = "application/json"
        elif kind == "missing_cache":
            headers.pop("Cache-Control")
        else:
            headers["Content-Length"] = str(
                DeliveryLimits().manifest_ciphertext_bytes + 1
            )
        return httpx.Response(200, headers=headers, stream=httpx.ByteStream(b"age"))

    with pytest.raises(SyncAPIError):
        client_for(handle).get_manifest(JOB, expected=OWNER)


def test_delivery_methods_use_fixed_paths_and_encrypted_models() -> None:
    seen: list[str] = []

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("readiness"):
            return httpx.Response(200, json=readiness())
        seen.append(request.url.path)
        assert request.headers["Authorization"] == "Bearer captured-token"
        assert request.headers["MoneyBin-Delivery-Version"] == "1"
        assert request.headers["Accept-Encoding"] == "identity"
        base = {
            "version": 1,
            "suite": "age-x25519-v1",
            "job_id": JOB,
            "generation": GENERATION,
            "expires_at": EXPIRES,
        }
        if request.url.path.endswith("trigger"):
            assert json.loads(request.content) == {
                "reset_cursor": True,
            }
            return httpx.Response(202, json={**base, "status": "queued"})
        if request.url.path.endswith("status"):
            return httpx.Response(
                200, json={**base, "status": "complete", "error": None}
            )
        if request.url.path.endswith("/data"):
            return httpx.Response(
                200, json={**base, "manifest_digest": "d" * 64, "manifest_bytes": 3}
            )
        if request.url.path.endswith("ack"):
            assert json.loads(request.content) == {
                "job_id": JOB,
                "manifest_digest": "d" * 64,
            }
            return httpx.Response(200, json={"job_id": JOB, "status": "acked"})
        return httpx.Response(
            200,
            content=b"age",
            headers={
                "Content-Type": "application/octet-stream",
                "Cache-Control": "no-store",
            },
        )

    client = client_for(handle)
    assert client.trigger_delivery(expected=OWNER, reset_cursor=True).status == "queued"
    assert client.get_delivery_status(JOB, expected=OWNER).status == "complete"
    assert client.get_delivery(JOB, expected=OWNER).manifest_bytes == 3
    assert client.get_manifest(JOB, expected=OWNER) == b"age"
    assert client.get_fragment(JOB, 0, expected=OWNER) == b"age"
    assert (
        client.ack_delivery(JOB, manifest_digest="d" * 64, expected=OWNER).job_id == JOB
    )
    assert seen == [
        "/api/sync/trigger",
        "/api/sync/status",
        "/api/sync/data",
        f"/api/sync/data/{JOB}/manifest",
        f"/api/sync/data/{JOB}/fragments/0",
        "/api/sync/ack",
    ]


@pytest.mark.parametrize(
    "job,sequence",
    [("https://other.test/secret", 0), (JOB, -1), (JOB, True), (JOB, 256)],
)
def test_invalid_fixed_path_input_refused_before_network(
    job: str, sequence: int
) -> None:
    def forbidden(_: httpx.Request) -> httpx.Response:
        raise AssertionError("Invalid local input must not send credentials")

    with pytest.raises(SyncAPIError):
        client_for(forbidden).get_fragment(job, sequence, expected=OWNER)


@pytest.mark.parametrize(
    "digest,expected", [(None, OWNER), ("d" * 64, None), ("private-material", OWNER)]
)
def test_half_specified_or_invalid_encrypted_ack_refused_before_network(
    digest: str | None, expected: Subject | None
) -> None:
    def forbidden(_: httpx.Request) -> httpx.Response:
        raise AssertionError("Invalid ACK must not send credentials")

    with pytest.raises(SyncAPIError):
        client_for(forbidden).ack_delivery(
            JOB, manifest_digest=cast(str, digest), expected=cast(Subject, expected)
        )


def test_refresh_rechecks_owner_before_delivery_request() -> None:
    requested: list[str] = []

    def handle(request: httpx.Request) -> httpx.Response:
        requested.append(request.url.path)
        if request.url.path == "/api/auth/refresh":
            assert "Authorization" not in request.headers
            assert request.headers["Accept-Encoding"] == "identity"
            assert json.loads(request.content) == {"refresh_token": "opaque-refresh"}
            return httpx.Response(
                200,
                json={
                    "access_token": "new",
                    "refresh_token": "rotated",
                    "expires_in": 3600,
                },
            )
        if request.headers["Authorization"] == "Bearer captured-token":
            return httpx.Response(401)
        assert request.headers["Authorization"] == "Bearer new"
        return httpx.Response(
            200, json=readiness(Subject(issuer=OWNER.issuer, subject="other-owner"))
        )

    client = client_for(handle)
    with pytest.raises(SyncAPIError, match="identity changed"):
        client.get_delivery(JOB, expected=OWNER)
    assert requested == [
        "/api/sync/keys/readiness",
        "/api/auth/refresh",
        "/api/sync/keys/readiness",
    ]


@pytest.mark.parametrize(
    "kind", ["duplicate_json", "duplicate_length", "duplicate_encoding"]
)
def test_ambiguous_delivery_control_response_refused(kind: str) -> None:
    body = json.dumps({
        "version": 1,
        "suite": "age-x25519-v1",
        "job_id": JOB,
        "generation": GENERATION,
        "manifest_digest": "d" * 64,
        "manifest_bytes": 3,
        "expires_at": EXPIRES,
    }).encode()
    if kind == "duplicate_json":
        body = b'{"version":0,' + body[1:]
    headers = [("Content-Type", "application/json"), ("Content-Length", str(len(body)))]
    if kind == "duplicate_length":
        headers.append(("Content-Length", str(len(body))))
    if kind == "duplicate_encoding":
        headers.extend([
            ("Content-Encoding", "identity"),
            ("Content-Encoding", "identity"),
        ])

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("readiness"):
            return httpx.Response(200, json=readiness())
        return httpx.Response(200, content=body, headers=headers)

    with pytest.raises(SyncAPIError):
        client_for(handle).get_delivery(JOB, expected=OWNER)
