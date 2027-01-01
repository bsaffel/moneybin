"""Tests for @mcp_tool(dynamic_classification=True) mode.

Verifies that the decorator masks and classifies a payload by its runtime type,
keeps classes a tool names itself, and logs the per-call values.
"""

from __future__ import annotations

import asyncio
import inspect
from dataclasses import dataclass, replace
from typing import Annotated, Any
from unittest.mock import patch

import pytest

from moneybin.mcp.decorator import mcp_tool
from moneybin.privacy.payloads.reports import (
    ReportOutputColumn,
    ReportResultPayload,
    ReportSemanticsPayload,
)
from moneybin.privacy.sensitivity import Sensitivity
from moneybin.privacy.taxonomy import DataClass
from moneybin.protocol.envelope import ErrorDetail, ResponseEnvelope, build_envelope
from moneybin.protocol.row_set import row_set


@mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.HIGH)
def _dyn_tool() -> ResponseEnvelope[Any]:
    return build_envelope(
        data=[{"account_id": "****1234", "amount": -5}],
        sensitivity="high",
        classes_returned=["account_identifier", "txn_amount"],
    )


@pytest.mark.unit
def test_dynamic_classification_declares_a_maximum_sensitivity() -> None:
    """Dynamic tools carry an explicit documentation-safe sensitivity ceiling."""
    signature = inspect.signature(mcp_tool)

    assert "maximum_sensitivity" in signature.parameters
    with pytest.raises(ValueError, match="requires maximum_sensitivity"):
        mcp_tool(dynamic_classification=True)
    with pytest.raises(ValueError, match="only valid with dynamic_classification"):
        mcp_tool(maximum_sensitivity=Sensitivity.HIGH)
    assert _dyn_tool._mcp_declared_sensitivity is Sensitivity.HIGH  # type: ignore[attr-defined]


@pytest.mark.unit
def test_dynamic_tool_preserves_per_call_sensitivity() -> None:
    """Decorator must NOT stamp the per-call sensitivity down/up to the static placeholder."""
    env = asyncio.run(_dyn_tool())  # type: ignore[arg-type]
    assert env.summary.sensitivity == "high"


@pytest.mark.unit
def test_untyped_rows_pass_as_the_tool_returned_them() -> None:
    """SQL rows have no declared type, so their masking happens before this."""
    env = asyncio.run(_dyn_tool())  # type: ignore[arg-type]
    assert env.data == [{"account_id": "****1234", "amount": -5}]


@dataclass(frozen=True)
class _Row:
    number: Annotated[str, DataClass.ACCOUNT_IDENTIFIER]
    routing: Annotated[str | None, DataClass.ROUTING_NUMBER] = None


@row_set("rows")
@dataclass(frozen=True)
class _CriticalView:
    rows: list[_Row]


@dataclass(frozen=True)
class _LowView:
    total: Annotated[int, DataClass.AGGREGATE]


async def _call_forgetful(
    envelope: ResponseEnvelope[Any],
) -> tuple[ResponseEnvelope[Any], list[Any]]:
    """Return ``envelope`` from a dynamic tool that does no privacy work."""
    events: list[Any] = []

    @mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.CRITICAL)
    def _forgetful() -> ResponseEnvelope[Any]:
        return envelope

    with patch("moneybin.mcp.decorator.write_privacy_event", events.append):
        result = await _forgetful()  # type: ignore[arg-type]
    return result, events


@pytest.mark.unit
async def test_a_tool_that_forgets_to_mask_cannot_return_a_number() -> None:
    view = _CriticalView(rows=[_Row(number="123456789012", routing="987654321")])

    result, events = await _call_forgetful(build_envelope(data=view))

    assert result.error is None
    assert result.data.rows == [_Row(number="****9012", routing="*****")]
    assert result.summary.sensitivity == "critical"
    assert [event["classes_returned"] for event in events] == [
        ["account_identifier", "routing_number"]
    ]
    assert events[0]["sensitivity"] == "critical"


@pytest.mark.unit
async def test_naming_classes_does_not_skip_masking() -> None:
    view = _CriticalView(rows=[_Row(number="123456789012")])

    result, _ = await _call_forgetful(
        build_envelope(data=view, classes_returned=["aggregate"])
    )

    assert result.data.rows[0].number == "****9012"


@pytest.mark.unit
async def test_a_payload_attached_to_an_error_is_masked() -> None:
    view = _CriticalView(rows=[_Row(number="123456789012")])
    failed = replace(
        build_envelope(data=view),
        error=ErrorDetail(message="Nothing imported", code="synthetic"),
    )

    result, _ = await _call_forgetful(failed)

    assert result.data.rows[0].number == "****9012"
    assert result.summary.sensitivity == "critical"


@pytest.mark.unit
async def test_the_returned_view_sets_the_tier_not_the_ceiling() -> None:
    result, _ = await _call_forgetful(build_envelope(data=_LowView(total=3)))

    assert result.summary.sensitivity == "low"


@pytest.mark.unit
async def test_a_payload_declaring_no_classes_is_refused() -> None:
    """Nothing could mask it, so it must not go out claiming ``low``."""
    result, events = await _call_forgetful(
        build_envelope(data={"number": "123456789012"})
    )

    assert result.error is not None
    assert "123456789012" not in result.to_json()
    assert len(events) == 1


@pytest.mark.unit
async def test_dynamic_tool_logs_per_call_classes() -> None:
    """Privacy log event must contain the envelope's per-call classes_returned."""
    captured: list[Any] = []

    def _capture_event(event: Any) -> None:
        captured.append(event)

    with patch("moneybin.mcp.decorator.write_privacy_event", _capture_event):
        await _dyn_tool()  # type: ignore[arg-type]

    assert len(captured) == 1
    event = captured[0]
    assert event["classes_returned"] == ["account_identifier", "txn_amount"]
    assert event["sensitivity"] == "high"


@pytest.mark.unit
async def test_dynamic_report_audit_logs_actual_returned_row_count() -> None:
    captured: list[Any] = []

    def _capture_event(event: Any) -> None:
        captured.append(event)

    @mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.HIGH)
    def _report_tool() -> ResponseEnvelope[Any]:
        payload = ReportResultPayload(
            report_id="core:spending_trend",
            parameters={},
            semantics=ReportSemanticsPayload(
                unit="currency",
                currency=None,
                sign="signed",
                kind="flow",
                valuation_basis="transaction amount",
                fx_basis="no FX conversion",
                time_basis="calendar month",
                denominator=None,
                comparison_window=None,
                exclusions=(),
                provenance=("reports.spending",),
            ),
            columns=[
                ReportOutputColumn(
                    name="amount",
                    description="Signed money amount.",
                    data_class="txn_amount",
                ),
            ],
            rows=[{"amount": -5}, {"amount": -8}],
            sensitivity="high",
            count=2,
            truncated=False,
            period="2026-07",
        )
        return build_envelope(
            data=payload,
            sensitivity="high",
            returned_count=len(payload.rows),
            total_count=2,
            classes_returned=["txn_amount"],
        )

    with patch("moneybin.mcp.decorator.write_privacy_event", _capture_event):
        envelope = await _report_tool()  # type: ignore[arg-type]

    assert envelope.summary.returned_count == 2
    assert captured[0]["row_count"] == 2


@pytest.mark.unit
async def test_dynamic_tool_critical_sensitivity_preserved() -> None:
    """A dynamic tool returning critical sensitivity is not stamped to high."""

    @mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.CRITICAL)
    def _critical_tool() -> ResponseEnvelope[Any]:
        return build_envelope(
            data=[{"account_id": "****5678"}],
            sensitivity="critical",
            classes_returned=["account_identifier"],
        )

    env = await _critical_tool()  # type: ignore[arg-type]
    assert env.summary.sensitivity == "critical"


@pytest.mark.unit
async def test_dynamic_tool_error_envelope_logs_unclassified() -> None:
    """Error envelopes from dynamic tools (no classes_returned) log as unclassified."""
    from moneybin.errors import UserError
    from moneybin.protocol.envelope import build_error_envelope

    captured: list[Any] = []

    def _capture_event(event: Any) -> None:
        captured.append(event)

    @mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.HIGH)
    def _error_tool() -> ResponseEnvelope[Any]:
        return build_error_envelope(
            error=UserError("bad query", code="invalid_query"),
            sensitivity="low",
        )

    with patch("moneybin.mcp.decorator.write_privacy_event", _capture_event):
        env = await _error_tool()  # type: ignore[arg-type]

    assert len(captured) == 1
    event = captured[0]
    # Error envelopes have no classes_returned → logged as ["unclassified"]
    assert event["classes_returned"] == ["unclassified"]
    # The low error sensitivity must NOT be stamped up to the HIGH placeholder
    # (dynamic tools own their per-call sensitivity, including error envelopes).
    assert env.summary.sensitivity == "low"
    assert event["sensitivity"] == "low"
