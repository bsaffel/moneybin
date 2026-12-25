"""Unproven runtime schema names cannot cross the authenticated remote boundary."""

from copy import deepcopy
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import patch

import httpx2
import pytest

from moneybin.mcp.pdf_disclosure import has_pdf_row_consent
from moneybin.mcp.remote.app import create_remote_app
from moneybin.mcp.remote.context import remote_request_scope
from moneybin.mcp.remote.egress import RemoteEgressDeniedError, authorize_known_floor
from moneybin.mcp.tools.sql import sql_schema
from moneybin.privacy.authorization import DISCLOSURE_POLICY_VERSION, VerifiedConnection
from moneybin.privacy.taxonomy import DataClass
from moneybin.services.remote_access.models import GrantApproval
from tests.moneybin.test_mcp.remote.test_auth import harness as _auth_harness

remote_harness = _auth_harness
_ALIAS = "raw.pdf_synthetic_owner_123456789"
_HEADER = "account_987654321"


@pytest.fixture
def schema_doc() -> dict[str, Any]:
    return {
        "version": 1,
        "generated_at": "2026-11-09T00:00:00+00:00",
        "conventions": {"amount_sign": "negative = expense, positive = income"},
        "tables": [
            {
                "name": _ALIAS,
                "purpose": "PDF seed data imported from file (alias=synthetic_owner_123456789).",
                "kind": "view",
                "columns": [
                    {
                        "name": _HEADER,
                        "type": "VARCHAR",
                        "nullable": True,
                        "comment": "",
                    }
                ],
                "examples": [],
            }
        ],
        "beyond_the_interface": {
            "note": "Synthetic structural metadata",
            "catalog_query": "SHOW ALL TABLES",
        },
    }


@pytest.fixture
def schema_calls(
    monkeypatch: pytest.MonkeyPatch, schema_doc: dict[str, Any]
) -> list[None]:
    calls: list[None] = []

    def schema_builder(*, pdf_columns_allowed: object) -> dict[str, Any]:
        assert pdf_columns_allowed is has_pdf_row_consent
        calls.append(None)
        return deepcopy(schema_doc)

    def no_financial_database(*_args: object, **_kwargs: object) -> None:
        pytest.fail("A financial database was opened")

    monkeypatch.setattr("moneybin.mcp.tools.sql.build_schema_doc", schema_builder)
    monkeypatch.setattr("moneybin.mcp.decorator._get_timeout_seconds", lambda: 30)
    monkeypatch.setattr("moneybin.mcp.decorator._get_max_items", lambda: None)
    monkeypatch.setattr("moneybin.database.Database.__init__", no_financial_database)
    return calls


async def approve_schema(
    remote_harness: tuple[Any, ...],
) -> tuple[Any, Any, VerifiedConnection]:
    proxy, _, issue, _, _, authority, _, _deployment, _config, *_ = remote_harness
    tokens = await issue()
    identity = await proxy.load_access_token(tokens.access_token)
    assert identity is not None
    connection = VerifiedConnection(
        issuer=identity.claims["iss"],
        subject=identity.claims["sub"],
        client_id=identity.client_id,
        connection_id=identity.claims["connection_id"],
        resource=identity.claims["resource"],
    )
    await authority.approve(
        GrantApproval(
            connection=connection,
            operations=frozenset({"sql_schema.read", "schema.read"}),
            classes=frozenset({DataClass.AGGREGATE}),
            purpose="Synthetic schema review",
            expires_at=datetime.now(UTC) + timedelta(hours=1),
            policy_version=DISCLOSURE_POLICY_VERSION,
        )
    )
    authority.heartbeat()
    authority.unlock(timedelta(minutes=1))
    return tokens, authority, connection


async def test_authenticated_schema_tool_cannot_release_runtime_identifiers(
    remote_harness: tuple[Any, ...], schema_calls: list[None]
) -> None:
    tokens, authority, _connection = await approve_schema(remote_harness)
    proxy, _, _, _, _, _, _, deployment, config, *_ = remote_harness
    with patch(
        "moneybin.mcp.remote.app.get_current_profile",
        return_value=deployment.profile_id,
    ):
        app = create_remote_app(deployment, config, authority, proxy)
        assert "sql_schema" in {tool.name for tool in await app.server.list_tools()}
        async with app.http_app.router.lifespan_context(app.http_app):
            async with httpx2.AsyncClient(
                transport=httpx2.ASGITransport(app=app),
                base_url=deployment.resource_url.removesuffix("/mcp"),
            ) as client:
                response = await client.post(
                    "/mcp",
                    headers={
                        "authorization": f"Bearer {tokens.access_token}",
                        "accept": "application/json, text/event-stream",
                    },
                    json={
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "tools/call",
                        "params": {"name": "sql_schema", "arguments": {"table": "*"}},
                    },
                )
    assert _ALIAS not in response.text
    assert _HEADER not in response.text
    assert schema_calls == []
    assert "remote_output_denied" in response.text


async def test_local_schema_tool_preserves_its_existing_document(
    schema_calls: list[None], schema_doc: dict[str, Any]
) -> None:
    result = await sql_schema(table="*")
    assert result.data == schema_doc
    assert result.classes_returned == ["aggregate"]
    assert result.summary.sensitivity == "low"
    assert schema_calls == [None]


@pytest.mark.parametrize("operation", ["sql_schema.read", "schema.read"])
async def test_unreviewed_schema_operation_refuses_before_dynamic_tool_body(
    remote_harness: tuple[Any, ...], schema_calls: list[None], operation: str
) -> None:
    _tokens, authority, connection = await approve_schema(remote_harness)
    deployment = remote_harness[7]
    request = await authority.register_request(connection, operation)
    try:
        with remote_request_scope(authority, request, profile_id=deployment.profile_id):
            with pytest.raises(RemoteEgressDeniedError, match="schema"):
                authorize_known_floor(sql_schema)
    finally:
        await authority.finish_request(request)
    assert schema_calls == []
