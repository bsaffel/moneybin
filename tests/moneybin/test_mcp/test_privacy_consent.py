"""MCP tests for granting, revoking and reading consent."""

from __future__ import annotations

import pytest

from moneybin import error_codes
from moneybin.config import clear_settings_cache, set_current_profile
from moneybin.mcp.tools.privacy import (
    privacy_coarse,
    privacy_consent_set_coarse,
    register_privacy_coarse_writes,
)
from moneybin.vocabulary import ConsentFeatureCategory

from .schema_assertions import isolated_server, listed_tool

pytestmark = pytest.mark.usefixtures("mcp_db")


def _set_backend(monkeypatch: pytest.MonkeyPatch, backend: str = "anthropic") -> None:
    monkeypatch.setenv("MONEYBIN_AI__DEFAULT_BACKEND", backend)
    clear_settings_cache()
    set_current_profile("test")


async def _grant(*categories: ConsentFeatureCategory) -> None:
    response = await privacy_consent_set_coarse(
        categories=list(categories), state="granted"
    )
    assert response.error is None


async def test_register_privacy_tools_registers_expected() -> None:
    from fastmcp import FastMCP

    from moneybin.mcp.tools.privacy import register_privacy_tools

    srv = FastMCP("test")
    register_privacy_tools(srv)
    names = {t.name for t in await srv._list_tools()}  # pyright: ignore[reportPrivateUsage]
    assert names == {"privacy", "privacy_consent_set"}


async def test_grant_no_backend_returns_error_envelope(
    mcp_db: object, monkeypatch: pytest.MonkeyPatch
) -> None:
    """No backend + no default → a well-formed error envelope, not an exception."""
    monkeypatch.delenv("MONEYBIN_AI__DEFAULT_BACKEND", raising=False)
    clear_settings_cache()
    set_current_profile("test")
    response = await privacy_consent_set_coarse(
        categories=["mcp-data-sharing"], state="granted"
    )

    assert response.error is not None
    assert response.error.code == error_codes.MUTATION_INVALID_INPUT


async def test_status_tool_reflects_grant(
    mcp_db: object, monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_backend(monkeypatch)
    await _grant("mcp-data-sharing")
    from moneybin.database import get_database

    with get_database(read_only=False) as db:
        db.execute(
            "UPDATE app.ai_consent_grants SET granted_at = "
            "TIMESTAMPTZ '2025-11-02 01:30:00.123456-04:00'"
        )
    env = await privacy_coarse()
    assert env.error is None
    cats = {g.feature_category for g in env.data.active_grants}
    assert "mcp-data-sharing" in cats
    assert env.to_dict()["data"]["active_grants"][0]["granted_at"] == (
        "2025-11-02T05:30:00.123456Z"
    )


async def test_consent_revoke_confirms_exact_categories(
    mcp_db: object, monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_backend(monkeypatch)
    await _grant("mcp-data-sharing", "matching-overview")

    first = await privacy_consent_set_coarse(
        categories=["matching-overview", "mcp-data-sharing"],
        state="revoked",
    )
    assert first.error is not None
    token = first.error.details["confirmation_token"]

    second = await privacy_consent_set_coarse(
        categories=["mcp-data-sharing", "matching-overview"],
        state="revoked",
        confirmation_token=token,
    )

    assert second.error is None
    assert second.data.state == "revoked"
    assert (await privacy_coarse()).data.active_grants == []


async def test_consent_grant_normalizes_order_and_returns_effective_set(
    mcp_db: object, monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_backend(monkeypatch)

    response = await privacy_consent_set_coarse(
        categories=["matching-overview", "mcp-data-sharing"],
        state="granted",
        mode="one-time",
    )

    assert response.error is None
    assert response.data.categories == [
        "matching-overview",
        "mcp-data-sharing",
    ]
    assert response.data.effective_categories == response.data.categories
    assert response.data.consent_mode == "one-time"
    assert response.data.backend == "anthropic"

    from moneybin.database import get_database

    with get_database(read_only=True) as db:
        operation_ids = {
            row[0]
            for row in db.execute(
                "SELECT operation_id FROM app.audit_log WHERE action = 'consent.grant'"
            ).fetchall()
        }
    assert operation_ids == {response.data.operation_id}

    noop = await privacy_consent_set_coarse(
        categories=["mcp-data-sharing", "matching-overview"],
        state="granted",
        mode="persistent",
    )
    assert noop.error is not None
    assert noop.error.code == error_codes.MUTATION_NOTHING_TO_DO


async def test_consent_revoke_rejects_token_after_live_state_changes(
    mcp_db: object, monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_backend(monkeypatch)
    from moneybin.database import get_database
    from moneybin.services.consent_service import ConsentService

    await _grant("mcp-data-sharing")
    first = await privacy_consent_set_coarse(
        categories=["mcp-data-sharing"],
        state="revoked",
    )
    assert first.error is not None

    with get_database(read_only=False) as db:
        ConsentService(db).revoke_consent(
            feature_category="mcp-data-sharing", backend=None, actor="cli"
        )
    stale = await privacy_consent_set_coarse(
        categories=["mcp-data-sharing"],
        state="revoked",
        confirmation_token=first.error.details["confirmation_token"],
    )

    assert stale.error is not None
    assert stale.error.code == error_codes.MUTATION_CONFIRMATION_MISMATCH


async def test_consent_revoke_rejects_one_time_mode(
    mcp_db: object, monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_backend(monkeypatch)

    response = await privacy_consent_set_coarse(
        categories=["mcp-data-sharing"],
        state="revoked",
        mode="one-time",
    )

    assert response.error is not None
    assert response.error.code == error_codes.MUTATION_INVALID_INPUT


async def test_consent_standard_registrar_advertises_closed_destructive_contract() -> (
    None
):
    mcp = isolated_server(register_privacy_coarse_writes)

    tools = await mcp._list_tools()  # pyright: ignore[reportPrivateUsage]
    assert {tool.name for tool in tools} == {"privacy_consent_set"}
    tool = await listed_tool(mcp, "privacy_consent_set")
    assert tool.output_schema is None
    assert tool.annotations is not None
    assert tool.annotations.destructive_hint is True
    assert set(tool.input_schema["properties"]["state"]["enum"]) == {
        "granted",
        "revoked",
    }


async def test_log_tool_returns_events(
    mcp_db: object, monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_backend(monkeypatch)
    await _grant("mcp-data-sharing")
    env = await privacy_coarse(view="log", limit=20)
    assert env.error is None
    grants = [e for e in env.data.events if e.action == "consent.grant"]
    assert grants, "consent.grant event missing from the privacy log"
    # consent_mode must survive the round-trip — auditors need persistent vs one-time.
    assert grants[0].consent_mode == "persistent"


async def test_privacy_consent_set_refuses_ai_host_recipient(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A host recipient key cannot be granted through the MCP surface."""
    _set_backend(monkeypatch)
    response = await privacy_consent_set_coarse(
        categories=["smart-import-parsing"],
        state="granted",
        backend="local:claude-ai",
    )
    assert response.error is not None
    assert response.error.code == error_codes.PRIVACY_CONSENT_RECIPIENT_UNSUPPORTED
    from moneybin.database import get_database

    with get_database(read_only=True) as db:
        count = db.execute("SELECT COUNT(*) FROM app.ai_consent_grants").fetchone()
    assert count == (0,)
