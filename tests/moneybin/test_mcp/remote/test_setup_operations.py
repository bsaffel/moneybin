"""Exercise delegated operations through MoneyBin's registered HTTP tools."""

from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import Mock

import httpx2
import pytest
from pydantic import AnyUrl

from moneybin import database
from moneybin.database import get_database
from moneybin.mcp.remote.app import create_remote_app
from moneybin.privacy.authorization import DISCLOSURE_POLICY_VERSION
from moneybin.privacy.disclosure import remote_host_for_recipient_name
from moneybin.privacy.taxonomy import DataClass
from moneybin.services.consent_service import SHARING_CATEGORY, ConsentService
from moneybin.services.remote_access.models import GrantApproval
from moneybin.tables import AUDIT_LOG, CATEGORIES, USER_CATEGORIES
from tests.moneybin.test_mcp.remote.test_auth import CLAUDE_CALLBACK
from tests.moneybin.test_mcp.remote.test_auth import harness as _auth_harness
from tests.moneybin.test_mcp.remote.test_oauth_flow import (
    _connection,  # pyright: ignore[reportPrivateUsage]  # shared synthetic OAuth identity
)

remote_harness = _auth_harness


@pytest.mark.usefixtures("mcp_db")
async def test_category_receipt_readback_and_withdrawal(
    remote_harness: tuple[Any, ...], monkeypatch: pytest.MonkeyPatch
) -> None:
    proxy, client, issue, _, _, authority, _, deployment, config, *_ = remote_harness
    registered = client.model_copy(
        update={
            "client_id": "synthetic-app",
            "redirect_uris": [AnyUrl(CLAUDE_CALLBACK)],
        }
    )
    await proxy.register_client(registered)
    tokens = await issue(registered, redirect=CLAUDE_CALLBACK)
    connection = await _connection(proxy, tokens.access_token)
    # Prepare the fixture locally before remote opens enforce migration readiness.
    monkeypatch.setattr(database.get_settings().database, "no_auto_upgrade", False)
    host = remote_host_for_recipient_name("claude-ai")
    assert host is not None
    # The fixture's empty SQLMesh stub needs the user-created half of dim_categories.
    with get_database(read_only=False) as db:
        ConsentService(db).grant_host_consent(
            host=host,
            approved_via="cli_prompt",
            actor="test",
            category=SHARING_CATEGORY,
        )
        db.execute(f"""
            CREATE OR REPLACE VIEW {CATEGORIES.full_name} AS
            SELECT category_id, category, subcategory, description,
                   FALSE AS is_default, is_active
            FROM {USER_CATEGORIES.full_name}
        """)  # noqa: S608  # TableRef constants
    monkeypatch.setattr(
        "moneybin.mcp.remote.app.get_current_profile",
        Mock(return_value=deployment.profile_id),
    )
    app = create_remote_app(deployment, config, authority, proxy)
    # Exercise an explicit category grant, separate from the reports-only preset.
    grant = await authority.approve(
        GrantApproval(
            connection=connection,
            operations=frozenset({"taxonomy.category.present", "taxonomy.read"}),
            classes=frozenset({
                DataClass.AGGREGATE,
                DataClass.TXN_TYPE,
                DataClass.CATEGORY,
                DataClass.RECORD_ID,
            }),
            purpose="Manage synthetic categories",
            expires_at=datetime.now(UTC) + timedelta(hours=1),
            policy_version=DISCLOSURE_POLICY_VERSION,
        )
    )
    authority.heartbeat()
    authority.unlock(timedelta(minutes=1))
    async with (
        app.http_app.router.lifespan_context(app.http_app),
        httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app=app),
            base_url=deployment.resource_url.removesuffix("/mcp"),
            headers={
                "accept": "application/json, text/event-stream",
                "authorization": f"Bearer {tokens.access_token}",
            },
            trust_env=False,
        ) as http,
    ):

        async def call(name: str, **arguments: Any) -> httpx2.Response:
            authority.heartbeat()
            return await http.post(
                "/mcp",
                json={
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "tools/call",
                    "params": {"name": name, "arguments": arguments},
                },
            )

        category = "Synthetic Remote Category"
        item = {"kind": "category", "state": "present", "category": category}
        write = await call("taxonomy_set", items=[item])
        assert write.status_code == 200, write.text
        receipt = write.json()["result"]["structuredContent"]["data"]
        assert "results" in receipt, write.text
        (change,) = receipt["results"]
        assert change["changed"] is True
        assert receipt["operation_id"]
        read = await call("taxonomy", query=category)
        assert read.status_code == 200, read.text
        (row,) = read.json()["result"]["structuredContent"]["data"]["rows"]
        assert row["category"] == category
        assert row["category_id"] == change["target_id"]

        await authority.revoke(grant.id)
        denied = await call("taxonomy")
        assert denied.status_code == 401
        assert category not in denied.text
        retry = await call("taxonomy_set", items=[{**item, "category": "Denied"}])
        assert retry.status_code == 401

    with get_database(read_only=True) as observer:
        assert observer.execute(
            f"""SELECT category_id, category
            FROM {USER_CATEGORIES.full_name}"""  # noqa: S608  # TableRef constant
        ).fetchall() == [(change["target_id"], category)]
        assert observer.execute(
            f"""SELECT operation_id, action FROM {AUDIT_LOG.full_name}
            WHERE actor = ?""",  # noqa: S608  # TableRef constant
            ["mcp"],
        ).fetchall() == [(receipt["operation_id"], "user_category.insert")]
