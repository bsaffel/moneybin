"""Native forms over FastMCP's modern wire, including the sealed request state."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, PropertyMock, patch

import pytest
from fastmcp import Client, Context, FastMCP
from mcp.shared.exceptions import MCPError
from mcp.types import (
    CallToolResult,
    ElicitRequest,
    ElicitResult,
    Implementation,
    InputRequiredResult,
)

from moneybin.database import get_database
from moneybin.exports.service import ExportService
from moneybin.mcp._registration import register
from moneybin.mcp.confirmation import grant_confirmation_or_raise
from moneybin.mcp.decorator import mcp_tool
from moneybin.mcp.middleware import ValidationErrorMiddleware
from moneybin.mcp.tools.exports import (
    _select_redaction_mode,  # pyright: ignore[reportPrivateUsage]  # exercise the choice without publishing
    register_export_tools,
)
from moneybin.mcp.tools.import_tools import register_import_workflow_tools
from moneybin.privacy.disclosure import host_from_client_info
from moneybin.privacy.sensitivity import Sensitivity
from moneybin.protocol.envelope import ResponseEnvelope, SummaryMeta
from moneybin.services.consent_service import ConsentService
from tests.moneybin.test_mcp.test_confirmation import BINDING
from tests.moneybin.test_mcp.test_exports import (
    _local_destination,  # pyright: ignore[reportPrivateUsage]  # reuse synthetic destination
)


@pytest.fixture
def server() -> FastMCP:
    app = FastMCP("synthetic")
    app.add_middleware(ValidationErrorMiddleware(app))
    return app


@pytest.fixture
def writes(server: FastMCP) -> list[str]:
    saved: list[str] = []

    @mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.HIGH)
    async def apply(choice: bool = False) -> ResponseEnvelope[Any]:
        if choice:
            saved.append(await _select_redaction_mode(None))
        else:
            grant = await grant_confirmation_or_raise(
                binding=BINDING, message="Approve?", confirmation_token=None
            )
            grant.verify(BINDING)
            saved.append("approved")
        return ResponseEnvelope(
            summary=SummaryMeta(total_count=0, returned_count=0),
            data=[],
            classes_returned=["aggregate"],
        )

    register(server, apply, "apply", "Synthetic test")
    return saved


@pytest.mark.parametrize("answer", [True, "redacted", "unredacted"])
async def test_single_use_native_form(
    server: FastMCP, writes: list[str], answer: bool | str
) -> None:
    args = {"choice": isinstance(answer, str)}
    async with Client(server, elicitation_handler=AsyncMock()) as client:
        call = client.session.call_tool
        ask = await call("apply", args, allow_input_required=True)
        assert (
            isinstance(ask, InputRequiredResult)
            and ask.request_state
            and ask.input_requests
        )
        assert not writes
        [(key, form)] = ask.input_requests.items()
        assert isinstance(form, ElicitRequest)
        field = form.model_dump(by_alias=True)["params"]["requestedSchema"][
            "properties"
        ]["value"]
        assert field["title"] and field["description"]
        if isinstance(answer, str):
            assert field["enum"] == ["redacted", "unredacted"]
        else:
            assert field["type"] == "boolean"

        async def resume() -> CallToolResult:
            return await call(
                "apply",
                args,
                request_state=ask.request_state,
                input_responses={
                    key: ElicitResult(action="accept", content={"value": answer})
                },
            )

        results = await asyncio.gather(resume(), resume())
        assert writes == [answer if isinstance(answer, str) else "approved"]
        assert sorted(
            r.structured_content["status"] for r in results if r.structured_content
        ) == ["error", "ok"]


@pytest.mark.parametrize(
    ("choice", "reply"),
    [
        (False, ElicitResult(action="decline")),
        (False, ElicitResult(action="cancel")),
        (False, ElicitResult(action="accept", content={"value": False})),
        (False, ElicitResult(action="accept", content={"value": "true"})),
        (False, ElicitResult(action="accept", content={"value": 1})),
        (False, ElicitResult(action="accept", content={"value": True, "extra": True})),
        (False, None),
        (True, ElicitResult(action="accept", content={"value": "synthetic-private"})),
    ],
)
async def test_invalid_or_declined_burns_state_without_fallback(
    server: FastMCP,
    writes: list[str],
    choice: bool,
    reply: ElicitResult | None,
    caplog: pytest.LogCaptureFixture,
) -> None:
    args = {"choice": choice}
    async with Client(server, elicitation_handler=AsyncMock()) as client:
        call = client.session.call_tool
        ask = await call("apply", args, allow_input_required=True)
        assert isinstance(ask, InputRequiredResult) and ask.input_requests
        [key] = ask.input_requests
        for response in (
            reply,
            ElicitResult(
                action="accept", content={"value": "redacted" if choice else True}
            ),
        ):
            result = await call(
                "apply",
                args,
                request_state=ask.request_state,
                input_responses={key: response} if response else None,
            )
            assert result.structured_content and result.structured_content["error"]
            assert "confirmation_token" not in str(result.structured_content)
            assert (
                "synthetic-private" not in str(result.structured_content) + caplog.text
            )
        assert not writes


@pytest.mark.parametrize("change", ["profile", "expiry", "binding"])
async def test_changed_authorization(
    server: FastMCP, writes: list[str], monkeypatch: pytest.MonkeyPatch, change: str
) -> None:
    async with Client(server, elicitation_handler=AsyncMock()) as client:
        call = client.session.call_tool
        ask = await call("apply", {}, allow_input_required=True)
        assert isinstance(ask, InputRequiredResult) and ask.input_requests
        [key] = ask.input_requests
        if change == "profile":
            monkeypatch.setattr(
                "moneybin.mcp.direct_input.get_settings",
                lambda: type("Settings", (), {"profile": "different"}),
            )
        elif change == "expiry":
            monkeypatch.setattr(
                "moneybin.mcp.direct_input.monotonic", lambda: float("inf")
            )
        else:
            monkeypatch.setitem(BINDING.blast_radius, "accounts", 5)
        result = await call(
            "apply",
            {},
            request_state=ask.request_state,
            input_responses={
                key: ElicitResult(action="accept", content={"value": True})
            },
        )
        assert result.structured_content and result.structured_content["error"]
        assert not writes


async def test_answers_cannot_cross_between_simultaneous_prompts(
    server: FastMCP,
    writes: list[str],
) -> None:
    async with Client(server, elicitation_handler=AsyncMock()) as client:
        call = client.session.call_tool
        first = await call("apply", {}, allow_input_required=True)
        second = await call("apply", {}, allow_input_required=True)
        assert isinstance(first, InputRequiredResult) and first.input_requests
        assert isinstance(second, InputRequiredResult) and second.request_state
        [key] = first.input_requests
        result = await call(
            "apply",
            {},
            request_state=second.request_state,
            input_responses={
                key: ElicitResult(action="accept", content={"value": True})
            },
        )
        assert (
            result.structured_content and result.structured_content["status"] == "error"
        )
        assert not writes


async def test_sdk_refuses_changed_arguments_before_dispatch(
    server: FastMCP, writes: list[str]
) -> None:
    async with Client(server, elicitation_handler=AsyncMock()) as client:
        call = client.session.call_tool
        ask = await call("apply", {}, allow_input_required=True)
        assert isinstance(ask, InputRequiredResult) and ask.input_requests
        [key] = ask.input_requests
        with pytest.raises(MCPError, match="requestState"):
            await call(
                "apply",
                {"choice": True},
                request_state=ask.request_state,
                input_responses={
                    key: ElicitResult(action="accept", content={"value": "unredacted"})
                },
            )
        assert not writes


@pytest.mark.parametrize("during_publish", [False, True])
async def test_export_cannot_switch_destination(
    server: FastMCP, mcp_db: Path, tmp_path: Path, during_publish: bool
) -> None:
    register_export_tools(server)
    args = {
        "subject": {"kind": "bundle"},
        "destination": {"kind": "local", "name": "exports"},
    }
    original = _local_destination(tmp_path / "first")
    changed = _local_destination(tmp_path / "second")
    with (
        patch.object(
            ExportService,
            "resolve_destination",
            side_effect=[
                original,
                original if during_publish else changed,
                changed,
            ],
        ),
        patch.object(ExportService, "prepare_bundle") as prepare,
    ):
        async with Client(server, elicitation_handler=AsyncMock()) as client:
            call = client.session.call_tool
            ask = await call("export_run", args, allow_input_required=True)
            assert isinstance(ask, InputRequiredResult) and ask.input_requests
            [key] = ask.input_requests
            result = await call(
                "export_run",
                args,
                request_state=ask.request_state,
                input_responses={
                    key: ElicitResult(action="accept", content={"value": "unredacted"})
                },
            )
            assert result.structured_content
            assert (
                result.structured_content["error"]["code"]
                == "mutation_confirmation_mismatch"
            )
            prepare.assert_not_called()


async def test_direct_pdf_asks_before_staging(
    server: FastMCP,
    mcp_db: Path,
    tmp_path: Path,
    canary_pdf: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    register_import_workflow_tools(server)
    async with Client(server, elicitation_handler=AsyncMock()) as client:
        call = client.session.call_tool
        args = {"file_path": str(canary_pdf)}
        ask = await call("import_preview", args, allow_input_required=True)
        assert isinstance(ask, InputRequiredResult) and ask.input_requests
        [key] = ask.input_requests
        result = await call(
            "import_preview",
            args,
            request_state=ask.request_state,
            input_responses={
                key: ElicitResult(action="accept", content={"accept": True})
            },
        )
        assert result.structured_content
        assert result.structured_content["data"]["kind"] == "pdf_bridge"


@pytest.mark.parametrize("change", ["prior", "new", "revoked"])
async def test_direct_pdf_consent_bound_to_real_sdk_recipient(
    server: FastMCP,
    mcp_db: Path,
    tmp_path: Path,
    canary_pdf: Path,
    monkeypatch: pytest.MonkeyPatch,
    change: str,
) -> None:
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    monkeypatch.setattr(Context, "transport", PropertyMock(return_value="stdio"))
    register_import_workflow_tools(server)
    info = Implementation(name="claude-ai", version="1.0")
    args = {"file_path": str(canary_pdf)}
    async with Client(
        server, client_info=info, elicitation_handler=AsyncMock()
    ) as client:
        call = client.session.call_tool
        ask = None
        if change != "prior":
            ask = await call("import_preview", args, allow_input_required=True)
        with get_database(read_only=False) as db:
            service = ConsentService(db)
            service.grant_host_consent(
                host=host_from_client_info(info.name, info.version, transport="stdio"),
                approved_via="cli_prompt",
                actor="cli",
            )
            if change == "revoked":
                service.revoke_host_consent(
                    recipient_key="local:claude-ai", actor="cli"
                )
        if ask is None:
            result = await call("import_preview", args, allow_input_required=True)
            assert isinstance(result, CallToolResult) and result.structured_content
            assert result.structured_content["data"]["kind"] == "pdf_bridge"
        else:
            assert isinstance(ask, InputRequiredResult) and ask.input_requests
            [key] = ask.input_requests
            result = await call(
                "import_preview",
                args,
                request_state=ask.request_state,
                input_responses={
                    key: ElicitResult(action="accept", content={"accept": True})
                },
            )
            assert result.structured_content and result.structured_content["error"]
            assert "bridge_payload" not in str(result.structured_content)


@pytest.mark.parametrize("siblings", [True, False])
async def test_direct_batch_stops_before_writing_siblings(
    server: FastMCP,
    mcp_db: Path,
    tmp_path: Path,
    canary_pdf: Path,
    monkeypatch: pytest.MonkeyPatch,
    siblings: bool,
) -> None:
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    register_import_workflow_tools(server)
    csv = tmp_path / "cash.csv"
    csv.write_text("Date,Description,Amount\n2026-07-01,Coffee,4.50\n")
    paths = [str(csv), str(canary_pdf)] if siblings else [str(canary_pdf)]
    method = "import_files" if siblings else "import_file"
    with patch(f"moneybin.services.import_service.ImportService.{method}") as load:
        async with Client(server, elicitation_handler=AsyncMock()) as client:
            result = await client.session.call_tool(
                "import_files", {"paths": paths, "force": True}
            )
            assert result.structured_content
            assert "import_preview" in result.structured_content["error"]["hint"]
            load.assert_not_called()
