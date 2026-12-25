# tests/moneybin/test_mcp/test_decorator.py
"""Tests for MCP tool decorator and sensitivity middleware."""

from typing import Any
from unittest.mock import patch

import pytest

from moneybin import error_codes
from moneybin.errors import UserError
from moneybin.mcp.decorator import internal_envelope_adapter, mcp_tool
from moneybin.privacy.introspection import PrivacyContractError
from moneybin.privacy.payloads.accounts import AccountListPayload
from moneybin.privacy.payloads.categories import CategoryDeletePayload
from moneybin.privacy.sensitivity import Sensitivity, log_tool_call
from moneybin.privacy.taxonomy import Tier
from moneybin.protocol.envelope import ResponseEnvelope, SummaryMeta


class TestSensitivity:
    """Tests for the Sensitivity enum."""

    @pytest.mark.unit
    def test_values(self) -> None:
        assert Sensitivity.LOW == "low"
        assert Sensitivity.MEDIUM == "medium"
        assert Sensitivity.HIGH == "high"

    @pytest.mark.unit
    def test_ordering(self) -> None:
        # Sensitivity levels should be orderable for middleware checks
        tiers = [Sensitivity.LOW, Sensitivity.MEDIUM, Sensitivity.HIGH]
        assert tiers == sorted(tiers, key=lambda s: list(Sensitivity).index(s))


class TestLogToolCall:
    """Tests for the tool call logging stub."""

    @pytest.mark.unit
    def test_log_tool_call_returns_none(self, caplog: pytest.LogCaptureFixture) -> None:
        """log_tool_call is a stub — it logs but doesn't block."""
        with caplog.at_level("DEBUG"):
            result = log_tool_call("reports_spending_summary", Sensitivity.LOW)
        assert result is None

    @pytest.mark.unit
    def test_log_tool_call_logs_sensitivity(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level("DEBUG"):
            log_tool_call("transactions_search", Sensitivity.MEDIUM)
        assert "transactions_search" in caplog.text
        assert "medium" in caplog.text


class TestMCPToolDecorator:
    """Tests for the @mcp_tool decorator."""

    @pytest.mark.unit
    def test_decorator_does_not_attach_output_schema(self) -> None:
        @mcp_tool()
        def sample() -> ResponseEnvelope[AccountListPayload]:  # type: ignore[return]
            ...

        assert not hasattr(sample, "_mcp_output_schema")

    @pytest.mark.unit
    def test_decorator_sets_sensitivity_attribute(self) -> None:
        """Dynamic tools expose their declared HIGH maximum sensitivity."""

        @mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.HIGH)
        def my_tool() -> ResponseEnvelope[Any]:  # type: ignore[return]
            ...

        assert my_tool._mcp_sensitivity == Sensitivity.HIGH  # type: ignore[attr-defined]

    @pytest.mark.unit
    def test_discloses_raises_the_tier_above_the_payload_it_returns(self) -> None:
        """A confirm prompt can disclose more than the response ever carries.

        Deriving the tier from the typed payload is right for a tool whose only
        output is that payload. A destructive tool that elicits first also
        discloses whatever its prompt renders, and that text is invisible to the
        payload walk — so ``summary.sensitivity`` and the audit event understated
        what the caller was shown. ``discloses`` is the declaration that closes it.
        """

        @mcp_tool(read_only=False, destructive=True, discloses=Tier.MEDIUM)
        def prompting_tool() -> ResponseEnvelope[CategoryDeletePayload]:  # type: ignore[return]
            ...

        @mcp_tool(read_only=False, destructive=True)
        def silent_tool() -> ResponseEnvelope[CategoryDeletePayload]:  # type: ignore[return]
            ...

        assert silent_tool._mcp_sensitivity == Sensitivity.LOW  # type: ignore[attr-defined]
        assert prompting_tool._mcp_sensitivity == Sensitivity.MEDIUM  # type: ignore[attr-defined]

    @pytest.mark.unit
    def test_discloses_never_lowers_a_payload_derived_tier(self) -> None:
        """The declaration describes an addition to the payload, not a substitute.

        Reading it as the answer rather than as a floor would let a tool declare
        its prompt MEDIUM and thereby unmask a CRITICAL payload — a downgrade
        expressed as a disclosure. The fixture's payload is CRITICAL precisely so
        the max() is load-bearing; on a LOW payload both readings agree and the
        test would prove nothing.
        """

        @mcp_tool(discloses=Tier.MEDIUM)
        def declaring_tool() -> ResponseEnvelope[AccountListPayload]:  # type: ignore[return]
            ...

        @mcp_tool()
        def baseline_tool() -> ResponseEnvelope[AccountListPayload]:  # type: ignore[return]
            ...

        assert baseline_tool._mcp_sensitivity == Sensitivity.CRITICAL  # type: ignore[attr-defined]
        assert declaring_tool._mcp_sensitivity == Sensitivity.CRITICAL  # type: ignore[attr-defined]

    @pytest.mark.unit
    def test_discloses_is_rejected_on_a_dynamic_tool(self) -> None:
        """A dynamic tool sets its own per-call tier, so a static floor misleads."""
        with pytest.raises(ValueError, match="discloses"):

            @mcp_tool(
                dynamic_classification=True,
                maximum_sensitivity=Sensitivity.HIGH,
                discloses=Tier.MEDIUM,
            )
            def sample() -> ResponseEnvelope[Any]:  # type: ignore[return]
                ...

    @pytest.mark.unit
    def test_decorator_preserves_function_name(self) -> None:
        @mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.HIGH)
        def reports_spending_summary() -> ResponseEnvelope[Any]:  # type: ignore[return]
            ...

        assert reports_spending_summary.__name__ == "reports_spending_summary"

    @pytest.mark.unit
    async def test_decorator_calls_log_tool_call(self) -> None:

        @mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.HIGH)
        def my_tool() -> ResponseEnvelope[Any]:
            return ResponseEnvelope(
                summary=SummaryMeta(total_count=0, returned_count=0),
                data=[],
            )

        with patch("moneybin.mcp.decorator.log_tool_call") as mock_log:
            await my_tool()
            mock_log.assert_called_once()
            args = mock_log.call_args[0]
            assert args[0] == "my_tool"
            assert args[1] == Sensitivity.HIGH  # dynamic_classification=True → HIGH

    @pytest.mark.unit
    def test_decorator_supports_domain(self) -> None:
        """The mcp_tool decorator carries the domain string as an attribute."""

        @mcp_tool(
            dynamic_classification=True,
            maximum_sensitivity=Sensitivity.HIGH,
            domain="categorize",
        )
        def example_tool() -> ResponseEnvelope[Any]:  # type: ignore[return]
            ...

        assert example_tool._mcp_domain == "categorize"  # type: ignore[attr-defined]

    @pytest.mark.unit
    def test_decorator_default_domain_is_none(self) -> None:
        """Tools without an explicit domain are core tools (always visible)."""

        @mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.HIGH)
        def example_tool() -> ResponseEnvelope[Any]:  # type: ignore[return]
            ...

        assert example_tool._mcp_domain is None  # type: ignore[attr-defined]

    @pytest.mark.unit
    async def test_decorator_returns_response_envelope(self) -> None:
        """When a tool returns a ResponseEnvelope, the decorator returns it directly."""

        @mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.HIGH)
        def my_tool() -> ResponseEnvelope[Any]:
            return ResponseEnvelope(
                summary=SummaryMeta(total_count=1, returned_count=1),
                data=[{"value": 42}],
                classes_returned=["aggregate"],
            )

        result = await my_tool()
        assert isinstance(result, ResponseEnvelope)
        assert result.summary.total_count == 1
        assert result.data == [{"value": 42}]  # pyright: ignore[reportUnknownMemberType]

    @pytest.mark.unit
    def test_decorator_rejects_non_envelope_return_annotation(self) -> None:
        """Tools must declare a parameterized response envelope."""

        def my_tool() -> str:
            return "plain string result"

        with pytest.raises(
            PrivacyContractError, match=r"return type must be ResponseEnvelope\[T\]"
        ):
            mcp_tool(
                dynamic_classification=True,
                maximum_sensitivity=Sensitivity.HIGH,
            )(my_tool)


@pytest.mark.unit
async def test_internal_envelope_adapter_is_not_public_tool_metadata() -> None:
    """Internal helpers stay awaitable without becoming MCP registry candidates."""

    @internal_envelope_adapter(sensitivity=Sensitivity.MEDIUM)
    def helper(*, fail: bool = False) -> ResponseEnvelope[Any]:
        if fail:
            raise UserError("declined", code="DECLINED")
        return ResponseEnvelope(
            summary=SummaryMeta(total_count=1, returned_count=1),
            data=[{"value": 42}],
        )

    assert not any(name.startswith("_mcp_") for name in vars(helper))

    success = await helper()
    assert success.summary.sensitivity == "medium"

    failure = await helper(fail=True)
    assert failure.error is not None
    assert failure.error.code == "DECLINED"
    assert failure.summary.sensitivity == "low"


@pytest.mark.unit
def test_mcp_tool_default_annotations() -> None:
    """Defaults: read_only=True, destructive=False, idempotent=True, open_world=False."""

    @mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.HIGH)
    def example() -> ResponseEnvelope[Any]:  # type: ignore[return]
        ...

    assert example._mcp_read_only is True  # type: ignore[attr-defined]
    assert example._mcp_destructive is False  # type: ignore[attr-defined]
    assert example._mcp_idempotent is True  # type: ignore[attr-defined]
    assert example._mcp_open_world is False  # type: ignore[attr-defined]


@pytest.mark.unit
def test_find_list_params_no_lists() -> None:
    """A signature with no list params yields empty list."""
    from moneybin.mcp.decorator import (
        _find_list_params,  # pyright: ignore[reportPrivateUsage]
    )

    def fn(name: str, count: int) -> None: ...

    assert _find_list_params(fn) == []


@pytest.mark.unit
def test_find_list_params_single_list() -> None:
    """A list[str] param is detected."""
    from moneybin.mcp.decorator import (
        _find_list_params,  # pyright: ignore[reportPrivateUsage]
    )

    def fn(items: list[str]) -> None: ...

    assert _find_list_params(fn) == ["items"]


@pytest.mark.unit
def test_find_list_params_sequence() -> None:
    """Sequence[Mapping[...]] is detected (transactions_categorize_commit shape)."""
    from collections.abc import Mapping, Sequence

    from moneybin.mcp.decorator import (
        _find_list_params,  # pyright: ignore[reportPrivateUsage]
    )

    def fn(items: Sequence[Mapping[str, str]]) -> None: ...

    assert _find_list_params(fn) == ["items"]


@pytest.mark.unit
def test_find_list_params_multiple() -> None:
    """Multiple list params are all returned (e.g. accept + reject)."""
    from moneybin.mcp.decorator import (
        _find_list_params,  # pyright: ignore[reportPrivateUsage]
    )

    def fn(accept: list[str], reject: list[str]) -> None: ...

    assert sorted(_find_list_params(fn)) == ["accept", "reject"]


@pytest.mark.unit
def test_find_list_params_optional_list() -> None:
    """list[X] | None is detected (Optional list arg)."""
    from moneybin.mcp.decorator import (
        _find_list_params,  # pyright: ignore[reportPrivateUsage]
    )

    def fn(items: list[str] | None = None) -> None: ...

    assert _find_list_params(fn) == ["items"]


@pytest.mark.unit
def test_find_list_params_str_not_a_list() -> None:
    """Str is not treated as a list even though it's a Sequence."""
    from moneybin.mcp.decorator import (
        _find_list_params,  # pyright: ignore[reportPrivateUsage]
    )

    def fn(name: str) -> None: ...

    assert _find_list_params(fn) == []


@pytest.mark.unit
def test_find_list_params_dict_set_not_lists() -> None:
    """dict/set/frozenset are Collection but not Sequence — must not be cap-checked.

    len(dict) returns key-count, not item-count, so applying the collection
    cap to a dict-typed param surfaces confusing too_many_items errors.
    Real callers: system_audit(filters: dict[...]),
    transactions_categorize_assist(date_range: dict[...]).
    """
    from typing import Any

    from moneybin.mcp.decorator import (
        _find_list_params,  # pyright: ignore[reportPrivateUsage]
    )

    def fn_dict(filters: dict[str, Any] | None = None) -> None: ...
    def fn_set(values: set[str]) -> None: ...
    def fn_frozenset(values: frozenset[str]) -> None: ...

    assert _find_list_params(fn_dict) == []
    assert _find_list_params(fn_set) == []
    assert _find_list_params(fn_frozenset) == []


@pytest.mark.unit
def test_mcp_tool_explicit_annotations() -> None:
    """Explicit kwargs override defaults."""

    @mcp_tool(
        dynamic_classification=True,
        maximum_sensitivity=Sensitivity.HIGH,
        read_only=False,
        destructive=True,
        idempotent=False,
        open_world=True,
    )
    def example() -> ResponseEnvelope[Any]:  # type: ignore[return]
        ...

    assert example._mcp_read_only is False  # type: ignore[attr-defined]
    assert example._mcp_destructive is True  # type: ignore[attr-defined]
    assert example._mcp_idempotent is False  # type: ignore[attr-defined]
    assert example._mcp_open_world is True  # type: ignore[attr-defined]


@pytest.mark.unit
async def test_max_items_under_cap_passes() -> None:
    """A list under the cap calls the body normally."""
    from moneybin.mcp.decorator import mcp_tool
    from moneybin.protocol.envelope import build_envelope

    @mcp_tool(
        dynamic_classification=True,
        maximum_sensitivity=Sensitivity.HIGH,
        max_items=10,
    )
    def fn(items: list[str]) -> ResponseEnvelope[Any]:
        return build_envelope(
            data={"count": len(items)}, classes_returned=["aggregate"]
        )

    result = await fn(items=["a", "b", "c"])
    assert result.error is None
    assert result.data == {"count": 3}


@pytest.mark.unit
async def test_max_items_over_cap_returns_error() -> None:
    """A list over the cap returns ResponseEnvelope.error with code=too_many_items."""
    from moneybin.mcp.decorator import mcp_tool
    from moneybin.protocol.envelope import build_envelope

    @mcp_tool(
        dynamic_classification=True,
        maximum_sensitivity=Sensitivity.HIGH,
        max_items=2,
    )
    def fn(items: list[str]) -> ResponseEnvelope[Any]:
        return build_envelope(
            data={"count": len(items)}, classes_returned=["aggregate"]
        )

    result = await fn(items=["a", "b", "c"])
    assert result.error is not None
    assert result.error.code == error_codes.INFRA_TOO_MANY_ITEMS
    assert result.error.details is not None
    assert result.error.details["limit"] == 2
    assert result.error.details["received"] == 3
    assert result.error.details["parameter"] == "items"


@pytest.mark.unit
async def test_max_items_empty_list_passes() -> None:
    """An empty list is not a cap violation."""
    from moneybin.mcp.decorator import mcp_tool
    from moneybin.protocol.envelope import build_envelope

    @mcp_tool(
        dynamic_classification=True,
        maximum_sensitivity=Sensitivity.HIGH,
        max_items=2,
    )
    def fn(items: list[str]) -> ResponseEnvelope[Any]:
        return build_envelope(
            data={"count": len(items)}, classes_returned=["aggregate"]
        )

    result = await fn(items=[])
    assert result.error is None


@pytest.mark.unit
async def test_max_items_disabled_with_none() -> None:
    """max_items=None disables the cap entirely."""
    from moneybin.mcp.decorator import mcp_tool
    from moneybin.protocol.envelope import build_envelope

    @mcp_tool(
        dynamic_classification=True,
        maximum_sensitivity=Sensitivity.HIGH,
        max_items=None,
    )
    def fn(items: list[str]) -> ResponseEnvelope[Any]:
        return build_envelope(
            data={"count": len(items)}, classes_returned=["aggregate"]
        )

    result = await fn(items=["a"] * 10000)
    assert result.error is None
    assert result.data == {"count": 10000}


@pytest.mark.unit
async def test_max_items_default_inherits_settings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When max_items is not specified, decorator reads MCPConfig.max_items at call time."""
    from moneybin.mcp.decorator import mcp_tool
    from moneybin.protocol.envelope import build_envelope

    @mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.HIGH)
    def fn(items: list[str]) -> ResponseEnvelope[Any]:
        return build_envelope(
            data={"count": len(items)}, classes_returned=["aggregate"]
        )

    # Patch the cap getter rather than mutating the frozen settings object.
    monkeypatch.setattr("moneybin.mcp.decorator._get_max_items", lambda: 3)

    result = await fn(items=["a", "b", "c", "d"])
    assert result.error is not None
    assert result.error.code == error_codes.INFRA_TOO_MANY_ITEMS
    assert result.error.details is not None
    assert result.error.details["limit"] == 3


@pytest.mark.unit
async def test_max_items_multiple_list_params_each_capped() -> None:
    """Each list param is checked independently against the cap."""
    from moneybin.mcp.decorator import mcp_tool
    from moneybin.protocol.envelope import build_envelope

    @mcp_tool(
        dynamic_classification=True,
        maximum_sensitivity=Sensitivity.HIGH,
        max_items=2,
    )
    def fn(accept: list[str], reject: list[str]) -> ResponseEnvelope[Any]:
        return build_envelope(data={"a": len(accept), "r": len(reject)})

    # accept under, reject over → reject triggers
    result = await fn(accept=["x"], reject=["a", "b", "c"])
    assert result.error is not None
    assert result.error.details is not None
    assert result.error.details["parameter"] == "reject"


@pytest.mark.unit
async def test_register_emits_tool_annotations() -> None:
    """register() builds ToolAnnotations from wrapper attrs and passes to FastMCP."""
    from fastmcp import FastMCP

    from moneybin.mcp._registration import register
    from moneybin.protocol.envelope import build_envelope

    @mcp_tool(
        dynamic_classification=True,
        maximum_sensitivity=Sensitivity.HIGH,
        read_only=False,
        destructive=True,
        idempotent=False,
    )
    def write_tool(items: list[str]) -> ResponseEnvelope[Any]:
        return build_envelope(data={"n": len(items)})

    mcp = FastMCP("test")
    register(mcp, write_tool, "write_tool", "Write tool description.")

    tools = await mcp._list_tools()  # pyright: ignore[reportPrivateUsage]
    write = next(t for t in tools if t.name == "write_tool")
    assert write.annotations is not None
    assert write.annotations.read_only_hint is False
    assert write.annotations.destructive_hint is True
    assert write.annotations.idempotent_hint is False
    assert write.annotations.open_world_hint is False


@pytest.mark.unit
async def test_register_input_schema_extra_is_opt_in_and_validated() -> None:
    """A schema overlay changes only the explicitly enhanced registration."""
    from fastmcp import FastMCP

    from moneybin.mcp._registration import register
    from moneybin.protocol.envelope import build_envelope

    @mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.HIGH)
    def state_tool(
        state: str = "present",
        amount: float | None = None,
    ) -> ResponseEnvelope[Any]:
        return build_envelope(data={"state": state, "amount": amount})

    base = FastMCP("base")
    enhanced = FastMCP("enhanced")
    register(base, state_tool, "state_tool", "Base schema.")
    register(
        enhanced,
        state_tool,
        "state_tool",
        "Enhanced schema.",
        input_schema_extra={
            "allOf": [
                {
                    "if": {
                        "properties": {"state": {"const": "present"}},
                        "required": ["state"],
                    },
                    "then": {"required": ["amount"]},
                }
            ]
        },
    )

    base_tool = (await base._list_tools())[0]  # pyright: ignore[reportPrivateUsage]
    enhanced_tool = (
        await enhanced._list_tools()  # pyright: ignore[reportPrivateUsage]
    )[0]
    assert "allOf" not in base_tool.parameters
    assert enhanced_tool.parameters == base_tool.parameters | {
        "allOf": [
            {
                "if": {
                    "properties": {"state": {"const": "present"}},
                    "required": ["state"],
                },
                "then": {"required": ["amount"]},
            }
        ]
    }

    invalid = FastMCP("invalid")
    with pytest.raises(ValueError, match="unknown parameter"):
        register(
            invalid,
            state_tool,
            "state_tool",
            "Invalid schema.",
            input_schema_extra={"allOf": [{"then": {"required": ["missing"]}}]},
        )
    with pytest.raises(ValueError, match="cannot replace"):
        register(
            invalid,
            state_tool,
            "state_tool",
            "Invalid schema.",
            input_schema_extra={"properties": {}},
        )


@pytest.mark.unit
async def test_register_privacy_actor_override_preserves_default_actor() -> None:
    """An explicit public actor changes only that registration's provenance."""
    from fastmcp import Client, FastMCP

    from moneybin.mcp._registration import register
    from moneybin.protocol.envelope import build_envelope

    captured: list[dict[str, Any]] = []

    @mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.HIGH)
    def internal_default() -> ResponseEnvelope[Any]:
        return build_envelope(
            data={"ok": True},
            classes_returned=["txn_type"],
        )

    @mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.HIGH)
    def internal_replacement() -> ResponseEnvelope[Any]:
        return build_envelope(
            data={"ok": True},
            classes_returned=["txn_type"],
        )

    mcp = FastMCP("privacy-actor")
    register(mcp, internal_default, "public_default", "Default provenance.")
    register(
        mcp,
        internal_replacement,
        "public_replacement",
        "Replacement provenance.",
        privacy_actor="public_replacement",
    )

    with patch(
        "moneybin.mcp.decorator.write_privacy_event",
        captured.append,
    ):
        async with Client(mcp) as client:
            await client.call_tool("public_default", {})
            await client.call_tool("public_replacement", {})

    assert [event["actor"] for event in captured] == [
        "mcp.internal_default",
        "mcp.public_replacement",
    ]


@pytest.mark.unit
async def test_registered_result_uses_one_canonical_wire_value() -> None:
    """Text and structured content use the same serialized envelope."""
    import json
    from decimal import Decimal

    from fastmcp import Client, FastMCP
    from mcp.types import TextContent

    from moneybin.errors import RecoveryAction
    from moneybin.mcp._registration import register

    @mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.HIGH)
    def decimal_tool() -> ResponseEnvelope[Any]:
        return ResponseEnvelope(
            summary=SummaryMeta(total_count=1, returned_count=1),
            data=[{"amount": Decimal("12.34")}],
            classes_returned=["aggregate"],
            recovery_actions=[
                RecoveryAction(
                    tool="sql_query",
                    arguments={"query": "SELECT 1"},
                    rationale="Retry the read.",
                    confidence="suggested",
                    idempotent=True,
                )
            ],
        )

    mcp = FastMCP("wire-contract")
    register(mcp, decimal_tool, "decimal_tool", "Return a Decimal amount.")

    async with Client(mcp) as client:
        result = await client.call_tool("decimal_tool", {})

    text = next(
        block.text for block in result.content if isinstance(block, TextContent)
    )
    structured_content = result.structured_content
    assert structured_content is not None
    assert json.loads(text) == structured_content
    assert structured_content["data"][0]["amount"] == 12.34
    assert structured_content["recovery_actions"][0]["tool"] == "sql_query"


@pytest.mark.unit
def test_unclassified_failure_hint_matches_what_is_actually_logged(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The hint must not promise a traceback the logger deliberately omits.

    `_classify_or_envelope` logs the exception type and frame origin without
    `exc_info` on purpose — a traceback would append `str(exc)`, which can
    carry an amount, a SQL fragment, or a file path. Telling the operator the
    log "holds the traceback" sends them looking for something that was never
    written, and the only other place to find it is the thing we refused to
    log.
    """
    from moneybin.mcp.decorator import (
        _classify_or_envelope,  # pyright: ignore[reportPrivateUsage]
    )

    class _UnclassifiableError(Exception):
        """No `classify_user_error` branch matches this."""

    exc = _UnclassifiableError("balance was $1,234.56 for account 000123456789")

    with caplog.at_level("DEBUG"):
        envelope = _classify_or_envelope("some_tool", exc)

    assert envelope.error is not None
    assert envelope.error.code == error_codes.INFRA_UNCLASSIFIED_ERROR
    # The log genuinely carries neither the message nor a traceback...
    assert "balance was" not in caplog.text
    assert "Traceback" not in caplog.text
    assert "_UnclassifiableError" in caplog.text
    # ...so the hint must not send an operator looking for one.
    assert envelope.error.hint is not None
    assert "traceback" not in envelope.error.hint.lower()
