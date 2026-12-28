"""Browser pairing travels only over the deployment-bound private control channel."""

from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest
from pydantic import JsonValue, TypeAdapter, ValidationError

from moneybin.mcp.remote.authority import RemoteAuthority
from moneybin.mcp.remote.operator import LocalOperator
from moneybin.services.remote_access.control import (
    ControlReply,
    ControlRequest,
    LocalControlError,
    StopRequest,
)
from moneybin.services.remote_access.control_client import RemoteOperatorClient
from tests.moneybin.test_mcp.remote.test_state import make_deployment

_ATTEMPT = "a" * 41 + "_-"
_PROOF = "P" * 41 + "-_"
_GENERATION = "a" * 32
_ORIGIN = "http://127.0.0.1:12345"
_REQUEST = TypeAdapter[ControlRequest](ControlRequest)


async def test_wizard_unlock_is_bound_to_the_reviewed_worker(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    deployment = make_deployment(tmp_path)
    authority = Mock(spec=RemoteAuthority, deployment=deployment)
    authority.status.return_value = (False, None, True)
    verify = Mock()
    owner = LocalOperator(
        deployment,
        authority,
        database_path=tmp_path / "unused.duckdb",
        session_healthy=lambda: True,
        verified_connection=AsyncMock(),
        generation=_GENERATION,
        verify_key=verify,
    )
    monkeypatch.setattr("moneybin.mcp.remote.operator.SecretStore", Mock())

    async def exchange(state_dir: Path, payload: bytes) -> ControlReply:
        request = _REQUEST.validate_json(payload, strict=True)
        return ControlReply(ok=True, result=await owner.handle(request))

    monkeypatch.setattr(
        "moneybin.services.remote_access.control_client._exchange", exchange
    )
    client = RemoteOperatorClient(deployment)
    with pytest.raises(LocalControlError):
        await client.unlock(60, expected_generation="b" * 32)
    verify.assert_not_called()
    authority.begin_unlock.assert_not_called()
    authority.unlock.assert_not_called()
    result = await client.unlock(60, expected_generation=_GENERATION)
    assert result["generation"] == _GENERATION
    verify.assert_called_once()
    authority.unlock.assert_called_once()
    assert authority.unlock.call_args.args[0].total_seconds() == 60


@pytest.mark.parametrize("received", [None, "b" * 32])
async def test_unlock_rejects_unbound_ack_without_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, received: str | None
) -> None:
    deployment = make_deployment(tmp_path)
    response: dict[str, JsonValue] = {"deployment_digest": deployment.identity_digest}
    if received:
        response["generation"] = received
    exchange = AsyncMock(return_value=ControlReply(ok=True, result=response))
    monkeypatch.setattr(
        "moneybin.services.remote_access.control_client._exchange", exchange
    )
    with pytest.raises(LocalControlError):
        await RemoteOperatorClient(deployment).unlock(
            60, expected_generation=_GENERATION
        )
    exchange.assert_awaited_once()


def operator(
    tmp_path: Path, begin: Mock | None, cancel: Mock | None, *, healthy: bool = True
) -> LocalOperator:
    deployment = make_deployment(tmp_path)
    authority = Mock(spec=RemoteAuthority, deployment=deployment)
    authority.status.return_value = (True, None, True)
    return LocalOperator(
        deployment,
        authority,
        database_path=tmp_path / "unused.duckdb",
        session_healthy=lambda: healthy,
        verified_connection=AsyncMock(
            side_effect=AssertionError("No OAuth identity yet")
        ),
        generation=_GENERATION,
        begin_pairing=begin,
        cancel_pairing=cancel,
        stop_requested=Mock(),
    )


@pytest.mark.parametrize("port", [1024, 65535])
async def test_pairing_roundtrip_and_redaction(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    port: int,
) -> None:
    deployment = make_deployment(tmp_path)
    begin = Mock(return_value=_PROOF)
    cancel = Mock()
    owner = operator(tmp_path, begin, cancel)
    origin = f"http://127.0.0.1:{port}"

    async def exchange(state_dir: Path, payload: bytes) -> ControlReply:
        assert state_dir == deployment.state_dir
        request = _REQUEST.validate_json(payload, strict=True)
        assert _ATTEMPT not in repr(request) and origin not in repr(request)
        reply = ControlReply(ok=True, result=await owner.handle(request))
        assert _PROOF not in repr(reply)
        return ControlReply.model_validate_json(reply.model_dump_json())

    monkeypatch.setattr(
        "moneybin.services.remote_access.control_client._exchange", exchange
    )
    client = RemoteOperatorClient(deployment)
    assert (
        await client.begin_pairing(
            attempt=_ATTEMPT, generation=_GENERATION, origin=origin
        )
        == _PROOF
    )
    begin.assert_called_once_with(attempt=_ATTEMPT, origin=origin)
    assert await client.cancel_pairing(attempt=_ATTEMPT, generation=_GENERATION) is None
    cancel.assert_called_once_with(attempt=_ATTEMPT)


@pytest.mark.parametrize(
    "origin",
    [
        "http://127.0.0.1:1023",
        "http://127.0.0.1:65536",
        "http://127.0.0.1:01234",
        "http://localhost:1024",
        "https://127.0.0.1:12345",
        _ORIGIN + "/",
        _ORIGIN + "?q=1",
        _ORIGIN + "#",
        _ORIGIN + "\n",
        "http://127.0.0.1:１２３４",
        "http://user@127.0.0.1:12345",
        "http://127.0.0.1:12345@other.test",
    ],
)
def test_pairing_rejects_noncanonical_origins(origin: str) -> None:
    with pytest.raises(ValidationError) as failure:
        _REQUEST.validate_python({
            "command": "begin_pairing",
            "attempt": _ATTEMPT,
            "origin": origin,
            "expected_generation": _GENERATION,
        })
    assert _ATTEMPT not in str(failure.value)


@pytest.mark.parametrize("command", ["begin_pairing", "cancel_pairing"])
@pytest.mark.parametrize(
    "guard",
    ["attempt", "generation", "deployment", "unhealthy", "stopping", "unsupported"],
)
async def test_pairing_rejected_before_callback(
    tmp_path: Path, command: str, guard: str
) -> None:
    digest = make_deployment(tmp_path).identity_digest
    callback = None if guard == "unsupported" else Mock(return_value=_PROOF)
    owner = operator(tmp_path, callback, callback, healthy=guard != "unhealthy")
    if guard == "stopping":
        await owner.handle(StopRequest(deployment_digest=digest))
    raw = {
        "command": command,
        "attempt": _ATTEMPT if guard != "attempt" else "!" * 43,
        "deployment_digest": digest if guard != "deployment" else "0" * 64,
        "expected_generation": _GENERATION if guard != "generation" else "b" * 32,
    }
    if command == "begin_pairing":
        raw["origin"] = _ORIGIN
    if guard == "attempt":
        with pytest.raises(ValidationError):
            _REQUEST.validate_python(raw)
    else:
        with pytest.raises(LocalControlError):
            await owner.handle(_REQUEST.validate_python(raw))
    if callback:
        callback.assert_not_called()


@pytest.mark.parametrize(
    "invalid", ["generation", "deployment", "short", "characters", "type", "cancel"]
)
async def test_client_rejects_wrong_or_malformed_acknowledgements(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, invalid: str
) -> None:
    deployment = make_deployment(tmp_path)
    result: dict[str, JsonValue] = {
        "generation": "b" * 32 if invalid == "generation" else _GENERATION,
        "deployment_digest": "0" * 64
        if invalid == "deployment"
        else deployment.identity_digest,
        "proof": {"short": "a" * 42, "characters": "!" * 43, "type": 123}.get(
            invalid, _PROOF
        ),
    }
    monkeypatch.setattr(
        "moneybin.services.remote_access.control_client._exchange",
        AsyncMock(return_value=ControlReply(ok=True, result=result)),
    )
    client = RemoteOperatorClient(deployment)
    with pytest.raises(LocalControlError) as failure:
        if invalid == "cancel":
            await client.cancel_pairing(attempt=_ATTEMPT, generation=_GENERATION)
        else:
            await client.begin_pairing(
                attempt=_ATTEMPT, generation=_GENERATION, origin=_ORIGIN
            )
    assert _PROOF not in str(failure.value)


async def test_operator_does_not_return_malformed_proof(tmp_path: Path) -> None:
    owner = operator(tmp_path, Mock(return_value="!" * 43), Mock())
    request = _REQUEST.validate_python({
        "command": "begin_pairing",
        "attempt": _ATTEMPT,
        "origin": _ORIGIN,
        "expected_generation": _GENERATION,
        "deployment_digest": make_deployment(tmp_path).identity_digest,
    })
    with pytest.raises(LocalControlError):
        await owner.handle(request)
