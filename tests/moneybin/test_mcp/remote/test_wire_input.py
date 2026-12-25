"""A local form must never become an unreviewed remote output."""

from fastmcp.tools import InputRequiredToolResult
from mcp.types import InputRequiredResult

from moneybin.mcp._registration import (
    _wire_result_adapter,  # pyright: ignore[reportPrivateUsage]  # test both transport exits
)
from moneybin.mcp.direct_input import DirectInputRequiredError
from moneybin.mcp.remote.authority import RemoteAuthority, RemoteRequest
from moneybin.mcp.remote.context import remote_request_scope
from moneybin.protocol.envelope import ResponseEnvelope
from tests.moneybin.test_mcp.remote.test_context import (
    active_request as _context_request,
)
from tests.moneybin.test_mcp.remote.test_egress import SafePayload

authorized_request = _context_request


async def test_form_is_local_only_even_when_payload_is_allowed(
    authorized_request: tuple[RemoteAuthority, RemoteRequest],
) -> None:
    authority, request = authorized_request
    calls = 0

    async def tool() -> ResponseEnvelope[SafePayload]:
        nonlocal calls
        calls += 1
        raise DirectInputRequiredError(
            InputRequiredResult(input_requests={}, request_state="PRIVATE-SENTINEL")
        )

    invoke = _wire_result_adapter(tool)
    assert isinstance(await invoke(), InputRequiredToolResult)
    with remote_request_scope(authority, request, profile_id="alpha"):
        result = await invoke()
    assert calls == 2
    assert result.structured_content is not None
    assert result.structured_content["error"]["code"] == "remote_output_denied"
    assert "PRIVATE-SENTINEL" not in str(result)
