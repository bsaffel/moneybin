"""Investment read metadata retains typed, value-bound disclosure evidence."""

from dataclasses import replace
from datetime import date
from pathlib import Path
from typing import Literal
from unittest.mock import Mock, patch

import pytest

from moneybin.database import get_database
from moneybin.mcp.remote.authority import RemoteAuthority, RemoteRequest
from moneybin.mcp.remote.context import remote_request_scope
from moneybin.mcp.remote.egress import authorize_envelope
from moneybin.mcp.tools.investments import investments_coarse
from moneybin.privacy.authorization import DisclosureDeniedError
from moneybin.privacy.metadata import ClassifiedValue
from moneybin.privacy.taxonomy import DataClass
from moneybin.services.investment_service import InvestmentService
from tests.moneybin.db_helpers import name_account
from tests.moneybin.test_mcp.remote.test_context import (
    active_request as _request_fixture,
)
from tests.moneybin.test_mcp.test_investments_tools import (
    _investment_method,  # pyright: ignore[reportPrivateUsage]
    _investment_result,  # pyright: ignore[reportPrivateUsage]
)

active_request = _request_fixture
View = Literal["events", "holdings", "lots", "gains", "securities"]


async def approve_classes(
    authority: RemoteAuthority,
    request: RemoteRequest,
    classes: frozenset[DataClass],
) -> RemoteRequest:
    """Explicitly replace fixture approval and obtain the new original request."""
    approval = request.grant.approval.model_copy(update={"classes": classes})
    await authority.approve(approval)
    return await authority.register_request(approval.connection, request.operation)


@pytest.mark.parametrize("view", ["events", "holdings", "lots", "gains", "securities"])
async def test_all_paginated_read_views_keep_wire_and_authorize_complete_metadata(
    active_request: tuple[RemoteAuthority, RemoteRequest],
    mcp_db: Path,
    monkeypatch: pytest.MonkeyPatch,
    view: View,
) -> None:
    monkeypatch.setattr("moneybin.mcp.decorator.write_privacy_event", Mock())
    authority, original = active_request
    request = await approve_classes(authority, original, frozenset(DataClass))
    with patch.object(
        InvestmentService,
        _investment_method(view),
        return_value=_investment_result(view, ["item-b", "item-c"]),
    ):
        envelope = await investments_coarse(view=view, limit=1)
    assert envelope.error is None
    assert envelope.next_cursor is not None
    original_wire = envelope.to_json()
    with remote_request_scope(
        authority, request, profile_id="alpha", verified_host="claude-ai"
    ):
        authorized = authorize_envelope(envelope, static_classes=None)
    assert authorized.to_json() == original_wire
    assert "metadata_disclosures" not in original_wire
    assert envelope.metadata_disclosures is not None
    assert isinstance(envelope.metadata_disclosures["next_cursor"], ClassifiedValue)
    assert envelope.metadata_disclosures["next_cursor"].matches(envelope.next_cursor)


@pytest.mark.parametrize("view", ["holdings", "lots", "gains"])
async def test_overlap_reason_uses_existing_typed_warning_source(
    active_request: tuple[RemoteAuthority, RemoteRequest],
    mcp_db: Path,
    monkeypatch: pytest.MonkeyPatch,
    view: View,
) -> None:
    monkeypatch.setattr("moneybin.mcp.decorator.write_privacy_event", Mock())
    authority, original = active_request
    request = await approve_classes(authority, original, frozenset(DataClass))
    reason = "investment_source_overlap: 2 rows in 1 account(s) are unreconciled"
    result = replace(
        _investment_result(view, ["item-b"]), warnings=[reason], degraded_reason=reason
    )
    with patch.object(InvestmentService, _investment_method(view), return_value=result):
        envelope = await investments_coarse(view=view)
    original_wire = envelope.to_json()
    with remote_request_scope(
        authority, request, profile_id="alpha", verified_host="claude-ai"
    ):
        assert (
            authorize_envelope(envelope, static_classes=None).to_json() == original_wire
        )
    assert envelope.metadata_disclosures is not None
    fact = envelope.metadata_disclosures["summary.degraded_reason"]
    assert isinstance(fact, ClassifiedValue)
    assert fact.classes == frozenset({DataClass.AGGREGATE})
    assert fact.matches(reason)


async def test_cursor_and_continuation_filters_are_not_public_echoes(
    active_request: tuple[RemoteAuthority, RemoteRequest],
    mcp_db: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("moneybin.mcp.decorator.write_privacy_event", Mock())
    authority, original = active_request
    request = await approve_classes(
        authority, original, frozenset(DataClass) - {DataClass.USER_NOTE}
    )
    reference = "Private 'ACCOUNT-SENTINEL' savings"
    with get_database(read_only=False) as db:
        name_account(db, "ACC001", reference)
    with patch.object(
        InvestmentService,
        "list_events",
        return_value=_investment_result("events", ["item-b", "item-c"]),
    ):
        envelope = await investments_coarse(
            view="events",
            account=reference,
            limit=1,
            start=date(2024, 1, 1),
            end=date(2024, 12, 31),
        )
    assert envelope.error is None
    assert reference in envelope.actions[-1] or repr(reference) in envelope.actions[-1]
    with remote_request_scope(
        authority, request, profile_id="alpha", verified_host="claude-ai"
    ):
        with pytest.raises(DisclosureDeniedError):
            authorize_envelope(envelope, static_classes=None)
    allowed = await approve_classes(authority, request, frozenset(DataClass))
    original_wire = envelope.to_json()
    with remote_request_scope(
        authority, allowed, profile_id="alpha", verified_host="claude-ai"
    ):
        assert (
            authorize_envelope(envelope, static_classes=None).to_json() == original_wire
        )
    assert envelope.metadata_disclosures is not None
    for path in ("actions", "next_cursor"):
        fact = envelope.metadata_disclosures[path]
        assert isinstance(fact, ClassifiedValue)
        assert DataClass.USER_NOTE in fact.classes
        assert DataClass.TXN_DATE in fact.classes


async def test_catalog_pagination_without_selectors_needs_no_financial_class_grant(
    active_request: tuple[RemoteAuthority, RemoteRequest],
    mcp_db: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("moneybin.mcp.decorator.write_privacy_event", Mock())
    authority, original = active_request
    request = await approve_classes(authority, original, frozenset())
    with patch.object(
        InvestmentService,
        "list_securities",
        return_value=_investment_result("securities", ["item-b", "item-c"]),
    ):
        envelope = await investments_coarse(view="securities", limit=1)
    with remote_request_scope(
        authority, request, profile_id="alpha", verified_host="claude-ai"
    ):
        assert authorize_envelope(envelope, static_classes=None) is envelope
    assert envelope.metadata_disclosures is not None
    cursor = envelope.metadata_disclosures["next_cursor"]
    assert isinstance(cursor, ClassifiedValue)
    assert cursor.classes <= {
        DataClass.TXN_TYPE,
        DataClass.RECORD_ID,
        DataClass.AGGREGATE,
    }


async def test_future_unproven_reason_preserves_local_wire_and_refuses_remotely(
    active_request: tuple[RemoteAuthority, RemoteRequest],
    mcp_db: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from moneybin.mcp.remote.egress import RemoteEgressDeniedError

    monkeypatch.setattr("moneybin.mcp.decorator.write_privacy_event", Mock())
    authority, original = active_request
    request = await approve_classes(authority, original, frozenset(DataClass))
    result = replace(
        _investment_result("holdings", ["item-b"]),
        warnings=["FUTURE-PRIVATE-SENTINEL"],
        degraded_reason="FUTURE-PRIVATE-SENTINEL",
    )
    with patch.object(InvestmentService, "holdings", return_value=result):
        envelope = await investments_coarse(view="holdings")
    assert envelope.error is None
    assert envelope.summary.degraded_reason == "FUTURE-PRIVATE-SENTINEL"
    original_wire = envelope.to_json()
    with remote_request_scope(
        authority, request, profile_id="alpha", verified_host="claude-ai"
    ):
        with pytest.raises(RemoteEgressDeniedError):
            authorize_envelope(envelope, static_classes=None)
    assert envelope.to_json() == original_wire


@pytest.mark.parametrize(
    ("start", "end", "period"),
    [
        (date(2024, 1, 1), None, "from 2024-01-01"),
        (None, date(2024, 12, 31), "through 2024-12-31"),
        (date(2024, 1, 1), date(2024, 12, 31), "2024-01-01 to 2024-12-31"),
    ],
)
async def test_period_proves_the_complete_selected_date_window(
    active_request: tuple[RemoteAuthority, RemoteRequest],
    mcp_db: Path,
    monkeypatch: pytest.MonkeyPatch,
    start: date | None,
    end: date | None,
    period: str,
) -> None:
    monkeypatch.setattr("moneybin.mcp.decorator.write_privacy_event", Mock())
    authority, original = active_request
    request = await approve_classes(authority, original, frozenset(DataClass))
    with patch.object(
        InvestmentService,
        "list_events",
        return_value=_investment_result("events", ["item-b"]),
    ):
        envelope = await investments_coarse(view="events", start=start, end=end)
    with remote_request_scope(
        authority, request, profile_id="alpha", verified_host="claude-ai"
    ):
        assert authorize_envelope(envelope, static_classes=None) is envelope
    assert envelope.summary.period == period
    assert envelope.metadata_disclosures is not None
    fact = envelope.metadata_disclosures["summary.period"]
    assert isinstance(fact, ClassifiedValue)
    assert DataClass.TXN_DATE in fact.classes
    assert fact.matches(period)


@pytest.mark.parametrize("view", ["events", "holdings", "lots", "gains", "securities"])
async def test_unsigned_cursor_snapshot_requires_filtered_source_membership(
    active_request: tuple[RemoteAuthority, RemoteRequest],
    mcp_db: Path,
    monkeypatch: pytest.MonkeyPatch,
    view: View,
) -> None:
    from moneybin.mcp.remote.egress import RemoteEgressDeniedError
    from moneybin.protocol.pagination import decode_keyset_cursor, encode_keyset_cursor

    monkeypatch.setattr("moneybin.mcp.decorator.write_privacy_event", Mock())
    authority, original = active_request
    request = await approve_classes(authority, original, frozenset(DataClass))
    scope = {
        "view": view,
        "account": None,
        "security": None,
        "start": None,
        "end": None,
        "open_only": True if view == "lots" else None,
    }
    snapshot = (
        ("private-account-123456789-SENTINEL", "security")
        if view == "holdings"
        else ("private-account-123456789-SENTINEL",)
    )
    after = ("item-a", "security") if view == "holdings" else ("item-a",)
    forged = encode_keyset_cursor(
        namespace="investments", scope=scope, snapshot=snapshot, after=after, total=3
    )
    with patch.object(
        InvestmentService,
        _investment_method(view),
        return_value=_investment_result(view, ["item-b", "item-c", "item-d"]),
    ):
        envelope = await investments_coarse(view=view, limit=1, cursor=forged)
    assert envelope.error is None
    assert envelope.next_cursor is not None
    assert (
        decode_keyset_cursor(
            envelope.next_cursor, namespace="investments", scope=scope
        ).snapshot
        == snapshot
    )
    original_wire = envelope.to_json()
    with remote_request_scope(
        authority, request, profile_id="alpha", verified_host="claude-ai"
    ):
        with pytest.raises(RemoteEgressDeniedError):
            authorize_envelope(envelope, static_classes=None)
    assert envelope.to_json() == original_wire


@pytest.mark.parametrize("view", ["events", "holdings", "lots", "gains", "securities"])
async def test_legitimate_second_page_continuation_has_live_source_key_evidence(
    active_request: tuple[RemoteAuthority, RemoteRequest],
    mcp_db: Path,
    monkeypatch: pytest.MonkeyPatch,
    view: View,
) -> None:
    monkeypatch.setattr("moneybin.mcp.decorator.write_privacy_event", Mock())
    authority, original = active_request
    request = await approve_classes(authority, original, frozenset(DataClass))
    with patch.object(
        InvestmentService,
        _investment_method(view),
        return_value=_investment_result(view, ["item-b", "item-c", "item-d", "item-e"]),
    ):
        first = await investments_coarse(view=view, limit=1)
        second = await investments_coarse(view=view, limit=1, cursor=first.next_cursor)
    assert second.error is None
    assert second.next_cursor is not None
    original_wire = second.to_json()
    with remote_request_scope(
        authority, request, profile_id="alpha", verified_host="claude-ai"
    ):
        assert (
            authorize_envelope(second, static_classes=None).to_json() == original_wire
        )
    assert second.metadata_disclosures is not None
    fact = second.metadata_disclosures["next_cursor"]
    assert isinstance(fact, ClassifiedValue)
    assert fact.matches(second.next_cursor)


async def test_deleted_snapshot_preserves_local_continuation_but_refuses_remote_fact(
    active_request: tuple[RemoteAuthority, RemoteRequest],
    mcp_db: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from moneybin.mcp.remote.egress import RemoteEgressDeniedError

    monkeypatch.setattr("moneybin.mcp.decorator.write_privacy_event", Mock())
    authority, original = active_request
    request = await approve_classes(authority, original, frozenset(DataClass))
    with patch.object(
        InvestmentService,
        "list_events",
        side_effect=[
            _investment_result("events", ["item-b", "item-c", "item-d", "item-e"]),
            _investment_result("events", ["item-b", "item-c", "item-d"]),
        ],
    ):
        first = await investments_coarse(view="events", limit=1)
        second = await investments_coarse(
            view="events", limit=1, cursor=first.next_cursor
        )
    assert second.error is None
    assert second.next_cursor is not None
    assert second.data.rows[0].investment_transaction_id == "item-c"
    original_wire = second.to_json()
    with remote_request_scope(
        authority, request, profile_id="alpha", verified_host="claude-ai"
    ):
        with pytest.raises(RemoteEgressDeniedError):
            authorize_envelope(second, static_classes=None)
    assert second.to_json() == original_wire
