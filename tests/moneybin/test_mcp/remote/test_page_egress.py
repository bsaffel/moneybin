"""Any paged tool gets the standard sentence and remote approval of its marker."""

from dataclasses import dataclass, replace
from pathlib import Path
from typing import Annotated, Any
from unittest.mock import Mock

import pytest

from moneybin.mcp.decorator import mcp_tool
from moneybin.mcp.remote.authority import RemoteAuthority, RemoteRequest
from moneybin.mcp.remote.context import remote_request_scope
from moneybin.mcp.remote.egress import RemoteEgressDeniedError, authorize_envelope
from moneybin.privacy.classification import classify
from moneybin.privacy.taxonomy import DataClass
from moneybin.protocol.envelope import ResponseEnvelope, build_envelope
from moneybin.protocol.pagination import NEXT_PAGE_ACTION, encode_keyset_cursor
from moneybin.protocol.row_set import row_set
from tests.moneybin.test_mcp.remote.test_context import (
    active_request as _request_fixture,
)

active_request = _request_fixture


@dataclass
class _Row:
    record_id: Annotated[str, DataClass.RECORD_ID]
    number: Annotated[str, DataClass.ACCOUNT_IDENTIFIER]


@row_set("rows")
@dataclass
class _Payload:
    rows: list[_Row]


@mcp_tool()
def paged_tool(
    key: str = "row-a", next_page: bool = True, hint: str | None = None
) -> ResponseEnvelope[_Payload]:
    """Page with no privacy code of its own."""
    cursor = encode_keyset_cursor(
        namespace="paged",
        scope={"text": "private filter"},
        snapshot=("row-z",),
        after=(key,),
        total=2,
    )
    return build_envelope(
        data=_Payload(rows=[_Row("row-a", "123456789")]),
        total_count=2,
        next_cursor=cursor if next_page else None,
        actions=[hint] if hint is not None else [],
    )


@pytest.fixture
async def request_scope(
    active_request: tuple[RemoteAuthority, RemoteRequest],
    mcp_db: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> Any:
    monkeypatch.setattr("moneybin.mcp.decorator.write_privacy_event", Mock())
    authority, original = active_request
    approval = original.grant.approval.model_copy(
        update={"classes": frozenset(DataClass)}
    )
    await authority.approve(approval)
    request = await authority.register_request(approval.connection, original.operation)
    return lambda: remote_request_scope(
        authority, request, profile_id="alpha", verified_host="claude-ai"
    )


def _authorize(envelope: ResponseEnvelope[Any]) -> ResponseEnvelope[Any]:
    return authorize_envelope(envelope, static_classes=classify(_Payload).classes)


async def test_new_paged_tool_needs_no_privacy_code(request_scope: Any) -> None:
    envelope = await paged_tool()
    assert envelope.actions == [NEXT_PAGE_ACTION]
    assert envelope.metadata_disclosures is None
    with request_scope():
        assert _authorize(envelope) is envelope


async def test_last_page_has_no_next_page_sentence(request_scope: Any) -> None:
    envelope = await paged_tool(next_page=False)
    assert envelope.actions == []
    with request_scope():
        assert _authorize(envelope) is envelope


async def test_marker_naming_a_masked_value_is_refused(request_scope: Any) -> None:
    envelope = await paged_tool(key="123456789")
    assert envelope.data.rows[0].number != "123456789"
    with request_scope():
        with pytest.raises(RemoteEgressDeniedError):
            _authorize(envelope)


@pytest.mark.parametrize("cursor", ["not-a-marker", "bm90IGpzb24="])
async def test_text_that_is_not_a_page_marker_is_refused(
    cursor: str, request_scope: Any
) -> None:
    envelope = replace(await paged_tool(), next_cursor=cursor)
    with request_scope():
        with pytest.raises(RemoteEgressDeniedError):
            _authorize(envelope)


async def test_paging_does_not_approve_the_tools_other_hints(
    request_scope: Any,
) -> None:
    envelope = await paged_tool(hint="unreviewed text")
    assert envelope.actions == ["unreviewed text", NEXT_PAGE_ACTION]
    with request_scope():
        with pytest.raises(RemoteEgressDeniedError):
            _authorize(envelope)
