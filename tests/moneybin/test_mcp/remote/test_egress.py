"""Only classified payloads cross the canonical remote envelope boundary."""

import json
import re
from dataclasses import dataclass, replace
from typing import Annotated, Any, cast
from unittest.mock import Mock

import pytest

from moneybin.mcp._registration import (
    _wire_result_adapter,  # pyright: ignore[reportPrivateUsage]
)
from moneybin.mcp.remote.authority import RemoteAuthority, RemoteRequest
from moneybin.mcp.remote.context import remote_request_scope
from moneybin.privacy.taxonomy import DataClass
from moneybin.protocol.envelope import ResponseEnvelope, build_envelope
from tests.moneybin.test_mcp.remote.test_context import (
    active_request as _context_request,
)

authorized_request = _context_request


@dataclass
class SafePayload:
    """A synthetic identifier-only response."""

    record_id: Annotated[str, DataClass.RECORD_ID]


@dataclass
class SensitivePayload:
    """A synthetic financial response requiring approval."""

    amount: Annotated[str, DataClass.TXN_AMOUNT]


@pytest.mark.parametrize("nested", ["DIFFERENT_PRIVATE_CURSOR", None])
async def test_nested_cursor_cannot_diverge_from_its_top_level_witness(
    authorized_request: tuple[RemoteAuthority, RemoteRequest], nested: str | None
) -> None:
    from moneybin.mcp.remote.egress import RemoteEgressDeniedError, authorize_envelope
    from moneybin.privacy.metadata import public_literal

    authority, request = authorized_request
    envelope = build_envelope(
        data={"transactions": [], "next_cursor": nested}, next_cursor="same-cursor"
    )
    envelope.metadata_disclosures = {"next_cursor": public_literal("same-cursor")}
    with remote_request_scope(authority, request, profile_id="alpha"):
        with pytest.raises(RemoteEgressDeniedError, match="cursor"):
            authorize_envelope(
                envelope, static_classes=frozenset({DataClass.AGGREGATE})
            )


@pytest.mark.parametrize(
    "host,wrote",
    [(None, False), (None, True), ("claude-ai", False), ("claude-ai", True)],
)
async def test_registered_consent_gate_preserves_safe_outcome(
    authorized_request: tuple[RemoteAuthority, RemoteRequest],
    wrote: bool,
    host: str | None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from types import SimpleNamespace

    from moneybin.config import RemoteMCPConfig
    from moneybin.mcp.decorator import mcp_tool
    from moneybin.mcp.remote.app import HOLDER_SCOPE_KEY
    from moneybin.mcp.remote.egress import GuardedSend, RequestHolder
    from moneybin.mcp.sharing_consent import SharingGate
    from moneybin.services.mutation_context import current_operation_id

    authority, original = authorized_request
    request = await approve_metadata_classes(authority, original, DataClass.TXN_AMOUNT)
    holder = RequestHolder(request)
    monkeypatch.setattr(
        "fastmcp.server.dependencies.get_http_request",
        lambda: SimpleNamespace(scope={HOLDER_SCOPE_KEY: holder}),
    )
    monkeypatch.setattr("moneybin.mcp.decorator.write_privacy_event", Mock())
    if host:
        monkeypatch.setattr(
            SharingGate,
            "granted",
            Mock(side_effect=[True, False] if wrote else [False]),
        )
    operations: list[str] = []

    @mcp_tool(read_only=not wrote)
    async def tool() -> ResponseEnvelope[SensitivePayload]:
        operations.append(current_operation_id())
        return build_envelope(
            data=SensitivePayload("PRIVATE-SENTINEL"), sensitivity="high"
        )

    with remote_request_scope(
        authority, request, profile_id="alpha", verified_host=host
    ):
        result = await _wire_result_adapter(tool)()
    assert "PRIVATE-SENTINEL" not in str(result)
    body = result.structured_content
    assert body is not None
    if wrote and host:
        assert body["status"] == "ok"
        assert len(operations) == 1
        assert body["data"] == {"operation_id": operations[0], "result_withheld": True}
        assert holder.disclosure_classes == {DataClass.RECORD_ID, DataClass.TXN_AMOUNT}
        assert "do not repeat" in body["actions"][0]
    else:
        assert body["error"]["code"] == "privacy_sharing_consent_required"
        assert not operations
        if host:
            assert "--recipient claude-ai" in body["error"]["hint"]
    emitted: list[Any] = []

    async def send(message: Any) -> None:
        emitted.append(message)

    guarded = GuardedSend(
        send, authority=authority, holder=holder, config=RemoteMCPConfig()
    )
    await guarded({"type": "http.response.start", "status": 200, "headers": []})
    await guarded({
        "type": "http.response.body",
        "body": json.dumps({
            "jsonrpc": "2.0",
            "id": 1,
            "result": {
                "content": [{"type": "text", "text": result.content[0].text}],
                "structuredContent": body,
            },
        }).encode(),
    })
    assert json.loads(emitted[-1]["body"])["result"]["structuredContent"] == body
    assert "PRIVATE-SENTINEL" not in str(emitted)


@pytest.mark.parametrize("forged", [False, True])
async def test_dynamic_query_consent_requires_exact_gate_refusal(
    authorized_request: tuple[RemoteAuthority, RemoteRequest],
    monkeypatch: pytest.MonkeyPatch,
    forged: bool,
) -> None:
    from moneybin.errors import UserError
    from moneybin.mcp.decorator import mcp_tool
    from moneybin.mcp.sharing_consent import SharingGate
    from moneybin.privacy.disclosure import remote_host_for_recipient_name
    from moneybin.privacy.sensitivity import Sensitivity

    authority, request = authorized_request
    monkeypatch.setattr("moneybin.mcp.decorator.write_privacy_event", Mock())

    @mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.HIGH)
    async def tool() -> ResponseEnvelope[Any]:
        gate = SharingGate(remote_host_for_recipient_name("claude-ai"))
        error = gate.refusal_error()
        if forged:
            raise UserError("PRIVATE-SENTINEL", code=error.code)
        raise error

    with remote_request_scope(
        authority, request, profile_id="alpha", verified_host="claude-ai"
    ):
        result = await _wire_result_adapter(tool)()
    assert "PRIVATE-SENTINEL" not in str(result)
    assert result.structured_content["error"]["code"] == (
        "remote_output_denied" if forged else "privacy_sharing_consent_required"
    )


@pytest.mark.parametrize(
    "change", ["error", "host", "data", "actions", "receipt", "recovery"]
)
async def test_registered_consent_rejects_changed_response(
    authorized_request: tuple[RemoteAuthority, RemoteRequest], change: str
) -> None:
    from moneybin.mcp.sharing_consent import SharingGate
    from moneybin.privacy.disclosure import remote_host_for_recipient_name

    authority, request = authorized_request
    host = remote_host_for_recipient_name("claude-ai")
    assert host is not None

    async def tool() -> ResponseEnvelope[SafePayload]:
        if change in {"actions", "receipt"}:
            env = SharingGate(
                host=None, wrote=True, operation_id="op-synthetic"
            ).release(build_envelope(data=SafePayload("private"), sensitivity="high"))
            if change == "actions":
                env.actions.append("PRIVATE-SENTINEL")
            else:
                env.data["operation_id"] = "PRIVATE-SENTINEL"
            return env
        gate = SharingGate(
            host=replace(host, display_name="PRIVATE-SENTINEL")
            if change == "host"
            else host
        )
        env = gate.refusal()
        if change == "error":
            assert env.error
            env.error = env.error.model_copy(update={"message": "PRIVATE-SENTINEL"})
        elif change == "data":
            env.data.append("PRIVATE-SENTINEL")
        elif change == "recovery":
            assert env.recovery_actions
            env.recovery_actions[0].arguments["view"] = "PRIVATE-SENTINEL"
        return env

    with remote_request_scope(
        authority, request, profile_id="alpha", verified_host="claude-ai"
    ):
        result = await _wire_result_adapter(tool)()
    assert "PRIVATE-SENTINEL" not in str(result)
    assert result.structured_content["error"]["code"] == "remote_output_denied"


async def test_static_floor_refuses_before_tool_execution(
    authorized_request: tuple[RemoteAuthority, RemoteRequest],
) -> None:
    authority, request = authorized_request
    executed = False

    async def tool() -> ResponseEnvelope[SensitivePayload]:
        nonlocal executed
        executed = True
        return build_envelope(data=SensitivePayload("SENTINEL"))

    with remote_request_scope(authority, request, profile_id="alpha"):
        result = await _wire_result_adapter(tool)()
    assert not executed
    assert "SENTINEL" not in str(result)
    assert result.structured_content is not None
    assert result.structured_content["status"] == "error"


@pytest.mark.parametrize(
    "extra", ["actions", "error", "recovery_actions", "period", "next_cursor"]
)
async def test_unclassified_extra_paths_refuse_complete_envelope(
    authorized_request: tuple[RemoteAuthority, RemoteRequest],
    extra: str,
) -> None:
    from moneybin.protocol.envelope import ErrorDetail

    authority, request = authorized_request

    async def tool() -> ResponseEnvelope[SafePayload]:
        envelope = build_envelope(data=SafePayload("PAYLOAD-SENTINEL"))
        if extra == "period":
            envelope.summary = replace(envelope.summary, period="EXTRA-SENTINEL")
        elif extra == "error":
            envelope = envelope.with_error(
                ErrorDetail(code="synthetic", message="EXTRA-SENTINEL")
            )
        else:
            setattr(
                envelope,
                extra,
                ["EXTRA-SENTINEL"] if extra != "next_cursor" else "EXTRA-SENTINEL",
            )
        return envelope

    with remote_request_scope(authority, request, profile_id="alpha"):
        result = await _wire_result_adapter(tool)()
    assert "SENTINEL" not in str(result)
    assert result.structured_content is not None
    assert result.structured_content["status"] == "error"


async def test_safe_payload_has_identical_text_and_structured_json(
    authorized_request: tuple[RemoteAuthority, RemoteRequest],
) -> None:
    authority, request = authorized_request

    async def tool() -> ResponseEnvelope[SafePayload]:
        return build_envelope(data=SafePayload("record-1"))

    with remote_request_scope(authority, request, profile_id="alpha"):
        result = await _wire_result_adapter(tool)()
    assert result.structured_content is not None
    assert result.structured_content["data"] == {"record_id": "record-1"}
    assert json.loads(result.content[0].text) == result.structured_content


async def test_dynamic_classes_are_authorized_before_serialization(
    authorized_request: tuple[RemoteAuthority, RemoteRequest],
) -> None:
    authority, request = authorized_request

    async def tool() -> ResponseEnvelope[Any]:
        return build_envelope(
            data={"amount": "SENTINEL"}, classes_returned=["txn_amount"]
        )

    tool._mcp_dynamic_classification = True  # type: ignore[attr-defined]
    with remote_request_scope(authority, request, profile_id="alpha"):
        result = await _wire_result_adapter(tool)()
    assert "SENTINEL" not in str(result)
    assert result.structured_content is not None
    assert result.structured_content["status"] == "error"


async def test_local_stdio_keeps_existing_extra_fields() -> None:
    async def tool() -> ResponseEnvelope[SafePayload]:
        return build_envelope(data=SafePayload("local"), actions=["local hint"])

    result = await _wire_result_adapter(tool)()
    assert result.structured_content is not None
    assert result.structured_content["actions"] == ["local hint"]


def publication_messages(holder: Any) -> tuple[dict[str, Any], dict[str, Any]]:
    """Build a canonical protected JSON response, never a real financial row."""
    envelope = {"status": "ok", "data": {"record_id": "SENTINEL"}}
    holder.authorized_json = json.dumps(envelope)
    body = json.dumps({
        "jsonrpc": "2.0",
        "id": 1,
        "result": {
            "content": [{"type": "text", "text": holder.authorized_json}],
            "structuredContent": envelope,
        },
    }).encode()
    return {"type": "http.response.start", "status": 200, "headers": []}, {
        "type": "http.response.body",
        "body": body,
    }


async def test_revoked_after_serialization_before_send_releases_no_bytes(
    authorized_request: tuple[RemoteAuthority, RemoteRequest],
) -> None:
    from moneybin.config import RemoteMCPConfig
    from moneybin.mcp.remote.egress import GuardedSend, RequestHolder

    authority, request = authorized_request
    holder = RequestHolder(request)
    emitted: list[Any] = []

    async def send(message: Any) -> None:
        emitted.append(message)

    guarded = GuardedSend(
        send, authority=authority, holder=holder, config=RemoteMCPConfig()
    )
    start, body = publication_messages(holder)
    await guarded(start)
    await authority.lock()
    await guarded(body)
    assert emitted[0]["status"] == 403
    assert "SENTINEL" not in str(emitted)


async def test_revocation_waits_for_entered_send_and_blocks_following_body(
    authorized_request: tuple[RemoteAuthority, RemoteRequest],
) -> None:
    import asyncio

    from moneybin.config import RemoteMCPConfig
    from moneybin.mcp.remote.egress import GuardedSend, RequestHolder

    authority, request = authorized_request
    holder = RequestHolder(request)
    entered, release = asyncio.Event(), asyncio.Event()
    emitted: list[Any] = []

    async def send(message: Any) -> None:
        if message["type"] == "http.response.start":
            entered.set()
            await release.wait()
        emitted.append(message)

    guarded = GuardedSend(
        send, authority=authority, holder=holder, config=RemoteMCPConfig()
    )
    start, body = publication_messages(holder)
    await guarded(start)
    publication = asyncio.create_task(guarded(body))
    await entered.wait()
    revoke = asyncio.create_task(authority.lock())
    await asyncio.sleep(0)
    assert not revoke.done()
    release.set()
    await revoke
    await publication
    assert [message["type"] for message in emitted] == ["http.response.start"]


async def test_bounded_receiver_timeout_drains_entered_send(
    authorized_request: tuple[RemoteAuthority, RemoteRequest],
) -> None:
    import asyncio

    from moneybin.config import RemoteMCPConfig
    from moneybin.mcp.remote.egress import GuardedSend, RequestHolder

    authority, request = authorized_request
    holder = RequestHolder(request)
    entered = asyncio.Event()

    async def send(message: Any) -> None:
        entered.set()
        await asyncio.Event().wait()

    guarded = GuardedSend(
        send,
        authority=authority,
        holder=holder,
        config=RemoteMCPConfig(send_timeout_seconds=0.01),
    )
    start, body = publication_messages(holder)
    await guarded(start)
    publication = asyncio.create_task(guarded(body))
    await entered.wait()
    await asyncio.wait_for(authority.lock(), timeout=1)
    await publication


async def test_overflow_and_unclassified_framework_results_release_no_sentinel(
    authorized_request: tuple[RemoteAuthority, RemoteRequest],
) -> None:
    from moneybin.config import RemoteMCPConfig
    from moneybin.mcp.remote.egress import GuardedSend, RequestHolder

    authority, request = authorized_request
    for limit in (1, 10000):
        holder = RequestHolder(request)
        emitted: list[Any] = []

        async def send(message: Any, sink: list[Any] = emitted) -> None:
            sink.append(message)

        guarded = GuardedSend(
            send,
            authority=authority,
            holder=holder,
            config=RemoteMCPConfig(max_result_bytes=limit),
        )
        await guarded({"type": "http.response.start", "status": 200, "headers": []})
        await guarded({
            "type": "http.response.body",
            "body": b'{"result":{"content":[{"type":"text","text":"SENTINEL"}]}}',
        })
        assert "SENTINEL" not in str(emitted)
        assert emitted[0]["status"] == 403


@pytest.mark.parametrize("variant", ["valid", "metadata", "outer", "nested", "text"])
async def test_protected_wrapper_and_headers_cannot_bypass_canonical_value(
    authorized_request: tuple[RemoteAuthority, RemoteRequest],
    variant: str,
) -> None:
    from moneybin.config import RemoteMCPConfig
    from moneybin.mcp.remote.egress import GuardedSend, RequestHolder

    authority, request = authorized_request
    holder = RequestHolder(request)
    emitted: list[Any] = []

    async def send(message: Any) -> None:
        emitted.append(message)

    guarded = GuardedSend(
        send, authority=authority, holder=holder, config=RemoteMCPConfig()
    )
    start, body = publication_messages(holder)
    start["headers"] = [(b"private-header", b"HEADER-SENTINEL")]
    document = json.loads(body["body"])
    if variant == "metadata":
        document["result"]["_meta"] = {"private": "WRAPPER-SENTINEL"}
        body["body"] = json.dumps(document).encode()
    elif variant == "outer":
        body["body"] = b'{"result":"SENTINEL",' + body["body"][1:]
    elif variant == "nested":
        body["body"] = body["body"].replace(
            b'"record_id":', b'"record_id":"PRIVATE","record_id":'
        )
    elif variant == "text":
        item = document["result"]["content"][0]
        item["text"] = '{"status":"PRIVATE",' + item["text"][1:]
        body["body"] = json.dumps(document).encode()
    await guarded(start)
    await guarded(body)
    if variant == "valid":
        assert emitted[0]["status"] == 200
        assert emitted[1]["body"] == body["body"]
        assert "HEADER-SENTINEL" not in str(emitted)
        return
    assert "SENTINEL" not in str(emitted)
    assert emitted[0]["status"] == 403


async def test_empty_holder_does_not_authorize_arbitrary_protocol_body(
    authorized_request: tuple[RemoteAuthority, RemoteRequest],
) -> None:
    from moneybin.config import RemoteMCPConfig
    from moneybin.mcp.remote.egress import GuardedSend, RequestHolder

    authority, _ = authorized_request
    emitted: list[Any] = []

    async def send(message: Any) -> None:
        emitted.append(message)

    guarded = GuardedSend(
        send,
        authority=authority,
        holder=RequestHolder(),
        config=RemoteMCPConfig(),
        protocol_method="tools/list",
    )
    await guarded({"type": "http.response.start", "status": 200, "headers": []})
    await guarded({"type": "http.response.body", "body": b'{"secret":"SENTINEL"}'})
    assert "SENTINEL" not in str(emitted)


async def test_policy_version_changed_after_serialization_blocks_release(
    authorized_request: tuple[RemoteAuthority, RemoteRequest],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from moneybin.config import RemoteMCPConfig
    from moneybin.mcp.remote.egress import GuardedSend, RequestHolder

    authority, request = authorized_request
    holder = RequestHolder(request)
    emitted: list[Any] = []

    async def send(message: Any) -> None:
        emitted.append(message)

    guarded = GuardedSend(
        send, authority=authority, holder=holder, config=RemoteMCPConfig()
    )
    start, body = publication_messages(holder)
    holder.disclosure_classes = frozenset({DataClass.RECORD_ID})
    await guarded(start)
    monkeypatch.setattr(
        "moneybin.privacy.authorization.DISCLOSURE_POLICY_VERSION", "policy-v2"
    )
    await guarded(body)
    assert "SENTINEL" not in str(emitted)


@dataclass
class CriticalPayload:
    """A synthetic identifier still requires the ordinary Critical transform."""

    account: Annotated[str, DataClass.ACCOUNT_IDENTIFIER]


@pytest.fixture
def approved_sharing(mcp_db: object) -> None:
    from moneybin.database import get_database
    from moneybin.privacy.disclosure import remote_host_for_recipient_name
    from moneybin.services.consent_service import SHARING_CATEGORY, ConsentService

    host = remote_host_for_recipient_name("claude-ai")
    assert host is not None
    with get_database(read_only=False) as db:
        ConsentService(db).grant_host_consent(
            host=host,
            approved_via="cli_prompt",
            actor="test",
            category=SHARING_CATEGORY,
        )


@pytest.mark.usefixtures("approved_sharing")
async def test_static_critical_mask_is_preserved_on_both_remote_content_surfaces(
    authorized_request: tuple[RemoteAuthority, RemoteRequest],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from contextlib import nullcontext
    from types import SimpleNamespace

    from moneybin.database import get_database
    from moneybin.mcp.decorator import mcp_tool
    from moneybin.mcp.remote.app import HOLDER_SCOPE_KEY
    from moneybin.mcp.remote.egress import RequestHolder

    authority, request = authorized_request
    monkeypatch.setattr("moneybin.mcp.decorator.write_privacy_event", Mock())

    holder = RequestHolder(request)
    monkeypatch.setattr(
        "fastmcp.server.dependencies.get_http_request",
        lambda: SimpleNamespace(scope={HOLDER_SCOPE_KEY: holder}),
    )

    @mcp_tool()
    async def critical_tool() -> ResponseEnvelope[CriticalPayload]:
        return build_envelope(data=CriticalPayload("123456789012"))

    with get_database(read_only=True) as db:
        monkeypatch.setattr(
            "moneybin.mcp.sharing_consent.get_database",
            Mock(return_value=nullcontext(db)),
        )
        with remote_request_scope(
            authority, request, profile_id="alpha", verified_host="claude-ai"
        ):
            result = await _wire_result_adapter(critical_tool)()
    assert holder.sharing_grant is not None
    assert holder.sharing_grant[0].name == "claude-ai"
    assert result.structured_content is not None
    assert result.structured_content["data"] == {"account": "****9012"}
    assert "123456789012" not in str(result)
    assert json.loads(result.content[0].text) == result.structured_content


@pytest.mark.usefixtures("approved_sharing")
async def test_actual_dynamic_sql_retains_lineage_mask_before_remote_serialization(
    authorized_request: tuple[RemoteAuthority, RemoteRequest],
    mcp_db: object,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from moneybin.database import get_database
    from moneybin.mcp.tools.sql import sql_query

    authority, original = authorized_request
    approval = original.grant.approval.model_copy(
        update={
            "classes": frozenset({DataClass.ROUTING_NUMBER}),
            "operations": frozenset({"sql_query.read"}),
        }
    )
    await authority.approve(approval)
    request = await authority.register_request(approval.connection, "sql_query.read")
    monkeypatch.setattr("moneybin.mcp.decorator.write_privacy_event", Mock())
    from collections.abc import Generator
    from contextlib import contextmanager

    from moneybin.database import Database

    with get_database(read_only=False) as db:
        db.execute("UPDATE core.dim_accounts SET routing_number = ?", ["123456789"])

        @contextmanager
        def prepared_fixture_database(*args: Any, **kwargs: Any) -> Generator[Database]:
            # The minimal MCP fixture omits production readiness stamps; this
            # test owns a pre-opened synthetic handle to exercise real SQL lineage.
            yield db

        monkeypatch.setattr(
            "moneybin.mcp.tools.sql.get_database", prepared_fixture_database
        )
        monkeypatch.setattr(
            "moneybin.mcp.sharing_consent.get_database", prepared_fixture_database
        )
        with remote_request_scope(
            authority, request, profile_id="alpha", verified_host="claude-ai"
        ):
            result = await _wire_result_adapter(sql_query)(
                query="SELECT routing_number FROM core.dim_accounts LIMIT 1"
            )
    assert result.structured_content is not None
    assert result.structured_content["status"] == "ok", result.structured_content
    [row] = result.structured_content["data"]
    assert set(row) == {"routing_number"}
    assert re.fullmatch(r"\*{5}~[0-9a-f]{8}", row["routing_number"])
    assert "123456789" not in str(result)
    assert json.loads(result.content[0].text) == result.structured_content


async def test_empty_holder_requires_provenance_even_for_protocol_shaped_data(
    authorized_request: tuple[RemoteAuthority, RemoteRequest],
) -> None:
    from moneybin.config import RemoteMCPConfig
    from moneybin.mcp.remote.egress import GuardedSend, RequestHolder

    authority, _ = authorized_request
    emitted: list[Any] = []

    async def send(message: Any) -> None:
        emitted.append(message)

    guarded = GuardedSend(
        send,
        authority=authority,
        holder=RequestHolder(),
        config=RemoteMCPConfig(),
        protocol_method="tools/list",
    )
    await guarded({"type": "http.response.start", "status": 200, "headers": []})
    await guarded({
        "type": "http.response.body",
        "body": b'{"jsonrpc":"2.0","id":1,"result":{"tools":[{"name":"private","description":"SENTINEL"}]}}',
    })
    assert "SENTINEL" not in str(emitted)


async def test_public_response_failure_after_start_does_not_start_second_response(
    authorized_request: tuple[RemoteAuthority, RemoteRequest],
) -> None:
    from moneybin.config import RemoteMCPConfig
    from moneybin.mcp.remote.egress import GuardedSend, RequestHolder

    authority, _ = authorized_request
    emitted: list[Any] = []

    async def send(message: Any) -> None:
        emitted.append(message)
        if message["type"] == "http.response.body":
            raise RuntimeError("Synthetic receiver failure")

    guarded = GuardedSend(
        send,
        authority=authority,
        holder=RequestHolder(public_result={}),
        config=RemoteMCPConfig(),
        protocol_method="ping",
    )
    await guarded({"type": "http.response.start", "status": 200, "headers": []})
    await guarded({
        "type": "http.response.body",
        "body": b'{"jsonrpc":"2.0","id":1,"result":{}}',
    })
    assert [message["type"] for message in emitted].count("http.response.start") == 1


async def approve_metadata_classes(
    authority: RemoteAuthority, request: RemoteRequest, *classes: DataClass
) -> RemoteRequest:
    """Replace synthetic consent explicitly and obtain its new immutable request."""
    approval = request.grant.approval.model_copy(update={"classes": frozenset(classes)})
    await authority.approve(approval)
    return await authority.register_request(approval.connection, request.operation)


@pytest.mark.parametrize("data_class", [DataClass.DESCRIPTION, DataClass.TXN_AMOUNT])
async def test_metadata_action_fact_requires_its_actual_disclosure_class(
    authorized_request: tuple[RemoteAuthority, RemoteRequest],
    data_class: DataClass,
) -> None:
    from moneybin.privacy.metadata import (
        classified_value,
        formatted_text,
        sequence_value,
    )

    authority, request = authorized_request
    fact = sequence_value([
        formatted_text(
            "Inspect {value}",
            value=classified_value(
                "PRIVATE-SENTINEL", contract_type=Annotated[str, data_class]
            ),
        )
    ])

    async def tool() -> ResponseEnvelope[SafePayload]:
        envelope = build_envelope(
            data=SafePayload("PAYLOAD-SENTINEL"), actions=cast(list[str], fact.value)
        )
        envelope.metadata_disclosures = {"actions": fact}
        return envelope

    with remote_request_scope(authority, request, profile_id="alpha"):
        result = await _wire_result_adapter(tool)()
    assert "SENTINEL" not in str(result)


async def test_matching_reviewed_metadata_is_authorized_without_wire_provenance(
    authorized_request: tuple[RemoteAuthority, RemoteRequest],
) -> None:
    from moneybin.privacy.metadata import (
        classified_value,
        formatted_text,
        public_literal,
        sequence_value,
    )

    authority, original = authorized_request
    request = await approve_metadata_classes(authority, original, DataClass.DESCRIPTION)
    actions = sequence_value([
        formatted_text(
            "Inspect {value}",
            value=classified_value(
                "approved note", contract_type=Annotated[str, DataClass.DESCRIPTION]
            ),
        )
    ])

    async def tool() -> ResponseEnvelope[SafePayload]:
        envelope = build_envelope(
            data=SafePayload("record-1"),
            actions=cast(list[str], actions.value),
            period="Public period",
        )
        envelope.metadata_disclosures = {
            "actions": actions,
            "summary.period": public_literal("Public period"),
        }
        return envelope

    with remote_request_scope(authority, request, profile_id="alpha"):
        result = await _wire_result_adapter(tool)()
    assert result.structured_content is not None
    assert result.structured_content["actions"] == ["Inspect approved note"]
    assert result.structured_content["summary"]["period"] == "Public period"
    assert "metadata_disclosures" not in str(result)
    assert json.loads(result.content[0].text) == result.structured_content


@pytest.mark.parametrize(
    "problem",
    ["unknown_path", "wrong_type", "mismatch", "mutated_value", "unused_fact"],
)
async def test_metadata_fact_must_cover_exact_known_actual_wire_value(
    authorized_request: tuple[RemoteAuthority, RemoteRequest],
    problem: str,
) -> None:
    from moneybin.privacy.metadata import public_literal, sequence_value

    authority, request = authorized_request
    actions = sequence_value([public_literal("Reviewed instruction")])

    async def tool() -> ResponseEnvelope[SafePayload]:
        envelope = build_envelope(
            data=SafePayload("PAYLOAD-SENTINEL"), actions=["Reviewed instruction"]
        )
        envelope.metadata_disclosures = {"actions": actions}
        if problem == "unknown_path":
            envelope.metadata_disclosures = {"data.private": actions}
        elif problem == "wrong_type":
            envelope.metadata_disclosures = {
                "actions": {"classes": [], "value": envelope.actions}
            }
        elif problem == "mismatch":
            envelope.actions = ["EXTRA-SENTINEL"]
        elif problem == "mutated_value":
            envelope.actions.append("EXTRA-SENTINEL")
        else:
            envelope.metadata_disclosures = {
                "actions": actions,
                "next_cursor": public_literal("Unused"),
            }
        return envelope

    with remote_request_scope(authority, request, profile_id="alpha"):
        result = await _wire_result_adapter(tool)()
    assert "SENTINEL" not in str(result)
    assert result.structured_content is not None
    assert result.structured_content["status"] == "error"


@dataclass
class RecoveryArguments:
    """An explicitly classified synthetic recovery parameter."""

    note: Annotated[str, DataClass.USER_NOTE]


@dataclass
class RecoveryWitness:
    """The complete recovery value has no free-key unclassified arguments."""

    tool: Annotated[str, DataClass.TXN_TYPE]
    arguments: RecoveryArguments
    rationale: Annotated[str, DataClass.DESCRIPTION]
    confidence: Annotated[str, DataClass.TXN_TYPE]
    idempotent: Annotated[bool, DataClass.AGGREGATE]


async def test_recovery_arguments_require_complete_typed_provenance(
    authorized_request: tuple[RemoteAuthority, RemoteRequest],
) -> None:
    from moneybin.errors import RecoveryAction
    from moneybin.privacy.metadata import classified_value, sequence_value

    authority, original = authorized_request
    request = await approve_metadata_classes(
        authority, original, DataClass.USER_NOTE, DataClass.DESCRIPTION
    )
    fact = sequence_value([
        classified_value(
            RecoveryWitness(
                "synthetic_action",
                RecoveryArguments("approved note"),
                "Synthetic recovery",
                "certain",
                False,
            ),
            contract_type=RecoveryWitness,
        )
    ])

    async def tool() -> ResponseEnvelope[SafePayload]:
        envelope = build_envelope(
            data=SafePayload("record-1"),
            recovery_actions=[
                RecoveryAction(
                    tool="synthetic_action",
                    arguments={"note": "approved note"},
                    rationale="Synthetic recovery",
                    confidence="certain",
                    idempotent=False,
                )
            ],
        )
        envelope.metadata_disclosures = {"recovery_actions": fact}
        return envelope

    with remote_request_scope(authority, request, profile_id="alpha"):
        result = await _wire_result_adapter(tool)()
    assert result.structured_content is not None
    assert result.structured_content["recovery_actions"][0]["arguments"] == {
        "note": "approved note"
    }


async def test_approved_partial_error_keeps_authorized_data_and_error(
    authorized_request: tuple[RemoteAuthority, RemoteRequest],
) -> None:
    from moneybin.errors import ErrorDetail
    from moneybin.privacy.metadata import (
        classified_value,
        mapping_value,
        public_literal,
    )

    authority, original = authorized_request
    request = await approve_metadata_classes(authority, original, DataClass.DESCRIPTION)
    error_fact = mapping_value({
        "code": public_literal("synthetic"),
        "message": classified_value(
            "approved error", contract_type=Annotated[str, DataClass.DESCRIPTION]
        ),
    })

    async def tool() -> ResponseEnvelope[SafePayload]:
        envelope = build_envelope(data=SafePayload("record-1")).with_error(
            ErrorDetail(code="synthetic", message="approved error")
        )
        envelope.metadata_disclosures = {"error": error_fact}
        return envelope

    with remote_request_scope(authority, request, profile_id="alpha"):
        result = await _wire_result_adapter(tool)()
    assert result.structured_content is not None
    assert result.structured_content["data"] == {"record_id": "record-1"}
    assert result.structured_content["error"]["message"] == "approved error"
    assert result.structured_content["status"] == "error"


async def test_metadata_classes_are_pinned_with_actual_json_for_final_policy_check(
    authorized_request: tuple[RemoteAuthority, RemoteRequest],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from types import SimpleNamespace

    from moneybin.config import RemoteMCPConfig
    from moneybin.mcp.remote.app import HOLDER_SCOPE_KEY
    from moneybin.mcp.remote.egress import GuardedSend, RequestHolder
    from moneybin.privacy.metadata import classified_value, sequence_value

    authority, original = authorized_request
    request = await approve_metadata_classes(authority, original, DataClass.DESCRIPTION)
    holder = RequestHolder(request)
    monkeypatch.setattr(
        "fastmcp.server.dependencies.get_http_request",
        lambda: SimpleNamespace(scope={HOLDER_SCOPE_KEY: holder}),
    )
    actions = sequence_value([
        classified_value(
            "APPROVED-METADATA-SENTINEL",
            contract_type=Annotated[str, DataClass.DESCRIPTION],
        )
    ])

    async def tool() -> ResponseEnvelope[SafePayload]:
        envelope = build_envelope(
            data=SafePayload("record-1"), actions=cast(list[str], actions.value)
        )
        envelope.metadata_disclosures = {"actions": actions}
        return envelope

    with remote_request_scope(authority, request, profile_id="alpha"):
        result = await _wire_result_adapter(tool)()
    assert holder.disclosure_classes == frozenset({
        DataClass.RECORD_ID,
        DataClass.DESCRIPTION,
    })
    assert holder.authorized_json is not None
    emitted: list[Any] = []

    async def send(message: Any) -> None:
        emitted.append(message)

    guarded = GuardedSend(
        send, authority=authority, holder=holder, config=RemoteMCPConfig()
    )
    await guarded({"type": "http.response.start", "status": 200, "headers": []})
    monkeypatch.setattr(
        "moneybin.privacy.authorization.DISCLOSURE_POLICY_VERSION", "new-policy"
    )
    await guarded({
        "type": "http.response.body",
        "body": json.dumps({
            "jsonrpc": "2.0",
            "id": 1,
            "result": {
                "content": [{"type": "text", "text": result.content[0].text}],
                "structuredContent": result.structured_content,
            },
        }).encode(),
    })
    assert emitted[0]["status"] == 403
    assert "SENTINEL" not in str(emitted)


async def test_metadata_value_change_after_authorization_cannot_be_pinned(
    authorized_request: tuple[RemoteAuthority, RemoteRequest],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from types import SimpleNamespace

    from moneybin.mcp.remote.app import HOLDER_SCOPE_KEY
    from moneybin.mcp.remote.egress import (
        RemoteEgressDeniedError,
        RequestHolder,
        authorize_envelope,
        mark_authorized_output,
    )
    from moneybin.privacy.metadata import public_literal, sequence_value

    authority, request = authorized_request
    holder = RequestHolder(request)
    monkeypatch.setattr(
        "fastmcp.server.dependencies.get_http_request",
        lambda: SimpleNamespace(scope={HOLDER_SCOPE_KEY: holder}),
    )
    fact = sequence_value([public_literal("Reviewed instruction")])
    envelope = build_envelope(
        data=SafePayload("record-1"), actions=["Reviewed instruction"]
    )
    envelope.metadata_disclosures = {"actions": fact}
    with remote_request_scope(authority, request, profile_id="alpha"):
        authorize_envelope(envelope, static_classes=frozenset({DataClass.RECORD_ID}))
        # The object and the public fact.value copy can both change; immutable
        # witness bytes continue to describe only the previously reviewed value.
        envelope.actions.append("MUTATION-SENTINEL")
        copy = fact.value
        assert isinstance(copy, list)
        copy.append("MUTATION-SENTINEL")
        with pytest.raises(RemoteEgressDeniedError):
            mark_authorized_output(
                envelope.to_json(), classes=frozenset({DataClass.RECORD_ID})
            )
    assert holder.authorized_json is None


@pytest.mark.parametrize("at_send", [False, True])
@pytest.mark.parametrize("blocked", ["unresolved", "internal", "floored"])
async def test_unreviewed_class_blocks_the_whole_remote_result(
    authorized_request: tuple[RemoteAuthority, RemoteRequest],
    monkeypatch: pytest.MonkeyPatch,
    at_send: bool,
    blocked: str,
) -> None:
    from types import SimpleNamespace

    from moneybin.mcp.remote.app import HOLDER_SCOPE_KEY
    from moneybin.mcp.remote.egress import (
        RemoteEgressDeniedError,
        RequestHolder,
        authorize_envelope,
        mark_authorized_output,
    )

    authority, request = authorized_request
    holder = RequestHolder(request)
    monkeypatch.setattr(
        "fastmcp.server.dependencies.get_http_request",
        lambda: SimpleNamespace(scope={HOLDER_SCOPE_KEY: holder}),
    )
    # Simulate a stale sender retaining the retired class spelling.
    unreviewed = (
        cast(DataClass, blocked) if blocked == "floored" else DataClass(blocked)
    )
    classes = frozenset({DataClass.RECORD_ID, unreviewed})
    envelope = build_envelope(
        data={"record_id": "record-1", "unknown": "SENTINEL"},
        classes_returned=[DataClass.RECORD_ID.value, blocked],
    )
    with remote_request_scope(authority, request, profile_id="alpha"):
        reason = (
            "unknown classes"
            if blocked == "floored" and not at_send
            else "not fully classified"
        )
        with pytest.raises(RemoteEgressDeniedError, match=reason):
            if at_send:
                mark_authorized_output(envelope.to_json(), classes=classes)
            else:
                authorize_envelope(envelope, static_classes=None)
    assert holder.authorized_json is None


@pytest.mark.parametrize("change", ["revoked", "replaced", "unchanged"])
async def test_sharing_grant_is_rechecked_between_headers_and_body(
    authorized_request: tuple[RemoteAuthority, RemoteRequest],
    monkeypatch: pytest.MonkeyPatch,
    change: str,
) -> None:
    from types import SimpleNamespace

    from moneybin.config import RemoteMCPConfig
    from moneybin.mcp.remote import egress
    from moneybin.mcp.remote.app import HOLDER_SCOPE_KEY
    from moneybin.mcp.sharing_consent import SharingGate
    from moneybin.privacy.disclosure import remote_host_for_recipient_name
    from moneybin.services.request_lifetime import has_publication_authority

    authority, request = authorized_request
    holder = egress.RequestHolder(request)
    monkeypatch.setattr(
        "fastmcp.server.dependencies.get_http_request",
        lambda: SimpleNamespace(scope={HOLDER_SCOPE_KEY: holder}),
    )
    emitted: list[Any] = []
    host = remote_host_for_recipient_name("claude-ai")
    assert host is not None

    def granted(gate: SharingGate) -> bool:
        assert has_publication_authority()
        assert gate.host == host
        gate.grant_id = "second" if emitted and change == "replaced" else "first"
        return not emitted or change != "revoked"

    monkeypatch.setattr(SharingGate, "granted", granted)
    with remote_request_scope(
        authority, request, profile_id="alpha", verified_host="claude-ai"
    ):
        egress.pin_sharing_grant(
            SharingGate(host, grant_id="first", decision="allowed")
        )

    async def send(message: Any) -> None:
        emitted.append(message)

    guarded = egress.GuardedSend(
        send, authority=authority, holder=holder, config=RemoteMCPConfig()
    )
    start, body = publication_messages(holder)
    await guarded(start)
    await guarded(body)
    assert emitted[0]["status"] == 200
    assert ("SENTINEL" in str(emitted)) == (change == "unchanged")
