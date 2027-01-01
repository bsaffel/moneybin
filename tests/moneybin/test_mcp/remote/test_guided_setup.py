"""Exercise the injected wizard through private setup and a synthetic worker."""

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Literal
from unittest.mock import AsyncMock, Mock

import pytest
from pydantic import SecretStr

from moneybin import config, database
from moneybin.config import MoneyBinSettings
from moneybin.crypto_constants import KEY_NAME
from moneybin.mcp.remote import operator
from moneybin.mcp.remote.guided_setup import GuidedSetupAdapter
from moneybin.mcp.remote.private_setup import PrivateSetup
from moneybin.privacy.disclosure import remote_host_for_recipient_name
from moneybin.repositories.consent_repo import ConsentRepo
from moneybin.secrets import REMOTE_MCP_OIDC_CLIENT_SECRET, SecretUnavailableError
from moneybin.services.assistant_setup.connection import (
    ConnectionAttempt,
    ConnectionEvidence,
    ConnectionSession,
    ObservedConnection,
    Preflight,
    Readiness,
    StalePreflightError,
)
from moneybin.services.consent_service import SHARING_CATEGORY
from moneybin.services.remote_access import review
from moneybin.services.remote_access.control_client import RemoteOperatorClient
from moneybin.services.remote_access.models import (
    ConnectionPage,
    ConnectionSummary,
    ProfileDeployment,
)
from moneybin.services.user_reports_service import UserReportsService
from moneybin.setup_http.app import setup_routes
from moneybin.tables import AUDIT_LOG, CATEGORIES, FCT_TRANSACTIONS, USER_CATEGORIES
from tests.moneybin.db_helpers import create_core_tables
from tests.moneybin.test_mcp.remote import test_onboarding, test_onboarding_continuity
from tests.moneybin.test_mcp.remote.test_identity_setup import MemorySecrets
from tests.moneybin.test_mcp.remote.test_oauth_flow import (
    _complete_callback,  # pyright: ignore[reportPrivateUsage]  # shared OAuth requests
    _connection,  # pyright: ignore[reportPrivateUsage]  # shared OAuth requests
    _consent,  # pyright: ignore[reportPrivateUsage]  # shared OAuth requests
    _exchange,  # pyright: ignore[reportPrivateUsage]  # shared OAuth requests
    _register,  # pyright: ignore[reportPrivateUsage]  # shared OAuth requests
    synthetic_chatgpt,
)
from tests.moneybin.test_mcp.remote.test_pocket import OWNER
from tests.moneybin.test_mcp.remote.test_state import make_connection
from tests.moneybin.test_services.test_remote_launch_gate import saved_profile
from tests.moneybin.test_services.test_remote_review import wizard as wizard
from tests.moneybin.test_setup_http.test_guided import headers
from tests.moneybin.test_setup_http.test_sessions import open_tab

isolated = test_onboarding.isolated
intent = test_onboarding.intent
provider = test_onboarding.provider


def _create_category(name: str) -> dict[str, Any]:
    return {
        "jsonrpc": "2.0",
        "id": 2,
        "method": "tools/call",
        "params": {
            "name": "taxonomy_set",
            "arguments": {
                "items": [
                    {
                        "kind": "category",
                        "state": "present",
                        "category": name,
                    }
                ]
            },
        },
    }


@pytest.mark.parametrize("choice", ["allow", "decline"])
@pytest.mark.parametrize("assistant", ["claude", "chatgpt"])
async def test_wizard_to_verified_connection(
    intent: PrivateSetup,
    provider: Any,
    monkeypatch: pytest.MonkeyPatch,
    choice: str,
    assistant: str,
) -> None:
    node = test_onboarding.Node()
    address = intent.bootstrap.resource_url
    enrolled = False

    async def readiness(deployment: ProfileDeployment) -> Readiness:
        assert deployment == intent.bootstrap.finalize(owner_subject=OWNER)
        return Readiness(
            address,
            "pass",
            "pass",
            "pass",
            "pass",
            "pass",
            identity=REMOTE_MCP_OIDC_CLIENT_SECRET in provider_store.values,
            passkey=enrolled,
            published=MoneyBinSettings(profile="synthetic").mcp.remote.enabled,
        )

    assert isinstance(intent.store, MemorySecrets)
    provider_store = intent.store
    setup = GuidedSetupAdapter(
        intent,
        node=node.session,
        readiness=readiness,
        activity=RemoteOperatorClient.client_activity,
        financial_changes=True,
    )
    routes = setup_routes(profile="synthetic", launch_context="cli", guided_setup=setup)
    async with open_tab(routes) as tab:
        path = (await tab.create(mode="live", assistant=assistant)).headers["location"]
        revision = 1

        async def step(action: str, phase: str, **body: object) -> dict[str, Any]:
            nonlocal revision
            reply = await tab.client.post(
                path + "/" + action,
                headers=headers(revision, f"step-{revision}"),
                json=body or None,
            )
            assert reply.is_success, reply.text
            revision += 1
            assert reply.headers["etag"] == f'"{revision}"'
            if action != "pairings":
                assert reply.json()["phase"] == phase
            return reply.json()

        await step("checks", "prepare_identity")
        assert not node.commands
        if choice == "decline":
            # An interrupted launch already saved the private node.
            await intent.prepare_node(node.session)
        await step("preparations", "waiting_for_passkey")
        assert len(node.commands) == 3 and not node.running
        key = ("GET", f"/api/admin/users/{OWNER}/webauthn-credentials")
        provider.overrides[key] = 200, []

        def register(link: SecretStr) -> bool:
            assert node.running and "AllowFunnel" not in node.routes
            del provider.overrides[key]
            return True

        enrolled = (
            await intent.register_passkey(node.session, register)
        ).credential_count > 0
        await step("checks", "review_publication")
        await step(
            "publication-requests",
            "waiting_for_runtime",
            profile="synthetic",
            address=address,
        )
        assert not node.running
        intent.store.set_key(KEY_NAME, "synthetic-wizard-key")
        monkeypatch.setattr(config, "_current_profile", "synthetic")
        monkeypatch.setattr("moneybin.mcp.decorator.write_privacy_event", Mock())
        monkeypatch.setattr(
            review, "get_current_profile", Mock(return_value="synthetic")
        )
        monkeypatch.setattr(operator, "SecretStore", Mock(return_value=intent.store))
        monkeypatch.setattr(database, "SecretStore", Mock(return_value=intent.store))
        monkeypatch.setattr(database, "_cached_encryption_key", None)
        monkeypatch.setattr(database, "_migration_check_done", set[Path]())
        monkeypatch.setattr(
            "moneybin.services.consent_service.write_privacy_event", Mock()
        )
        with database.Database(
            MoneyBinSettings(profile="synthetic").database.path,
            read_only=False,
            secret_store=intent.store,
            no_auto_upgrade=False,
        ) as db:
            create_core_tables(db)
            db.execute(
                f"""INSERT INTO {FCT_TRANSACTIONS.full_name} (amount) VALUES (12345.67)"""  # noqa: S608
            )
            UserReportsService(db).create(
                name="synthetic_total",
                query_sql=f"""SELECT SUM(amount) AS total FROM {FCT_TRANSACTIONS.full_name}""",  # noqa: S608
                actor="cli",
            )
            db.execute(f"""
                CREATE OR REPLACE VIEW {CATEGORIES.full_name} AS
                SELECT category_id, category, subcategory, description,
                       FALSE AS is_default, is_active
                FROM {USER_CATEGORIES.full_name}
            """)  # noqa: S608
        # Keep signed client metadata scoped to this worker. Restart must
        # perform independent provider discovery with its own mock transport.
        with monkeypatch.context() as worker:
            async with test_onboarding_continuity._runtime(  # pyright: ignore[reportPrivateUsage]  # shared synthetic worker
                intent, worker
            ) as (flow, proxy, browser, generation):
                await step("checks", "ready_to_pair")
                proof = await step("pairings", "pairing_pending")
                await step("checks", "pairing_pending")
                paired = await browser.post(
                    "/setup/pair", headers={"origin": tab.launch.origin}, data=proof
                )
                assert paired.status_code == 204
                signed = None
                if assistant == "chatgpt":
                    client_id, signed = synthetic_chatgpt(flow, browser)
                else:
                    client_id = await _register(browser)
                location, fields = await _consent(flow, browser, client_id)
                code = await _complete_callback(
                    flow, browser, location, fields, check_replay=False
                )
                token = await _exchange(
                    flow,
                    browser,
                    client_id,
                    code,
                    assertion=signed() if signed else None,
                )
                assert token.status_code == 200
                recipient = await _connection(proxy, token.json()["access_token"])
                page = await step("checks", "review_access")
                assert page["terms"]["recipient"] == (
                    "Claude" if assistant == "claude" else "ChatGPT"
                )
                assert page["terms"]["operations"] == [
                    "reports.read",
                    "taxonomy.category.present",
                ]
                assert "create or reactivate categories" in page["terms"]["purpose"]
                assert recipient.connection_id not in str(
                    page
                ) and generation not in str(page)
                assert await flow.state.get_grant(recipient) is None
                await step(
                    "decisions",
                    "review_unlock",
                    revision=page["terms"]["revision"],
                    choice=choice,
                )
                grant = await flow.state.get_grant(recipient)
                assert grant and grant.approval.remembered == (choice == "allow")
                assert grant.approval.operations == (
                    {"reports.read", "taxonomy.category.present"}
                    if choice == "allow"
                    else {"reports.read"}
                )
                if choice == "decline":
                    assert grant.approval.expires_at is not None
                    assert grant.approval.purpose == "Read financial reports"
                    assert grant.approval.classes == {"aggregate"}
                assert flow.authority.status()[0]
                if choice == "allow":
                    await step("unlocks", "unlock_confirmed", session_bound=True)
                else:
                    await step("unlocks", "unlock_confirmed", duration_seconds=60)
                await step("verifications", "verification_pending")

                access = token.json()["access_token"]
                auth = {
                    "accept": "application/json, text/event-stream",
                    "authorization": f"Bearer {access}",
                }
                discovery = await browser.post(
                    "/mcp",
                    headers=auth,
                    json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
                )
                assert (
                    discovery.status_code == 200 and discovery.json()["result"]["tools"]
                )
                await step("verifications", "verified")
                await step("finish", "completed")
                assert tab.launch.outcome == "completed"
                assert not flow.authority.status()[0]
                report = await test_onboarding_continuity._report(browser, access)  # pyright: ignore[reportPrivateUsage]  # shared synthetic report

                write = await browser.post(
                    "/mcp", headers=auth, json=_create_category("Synthetic category")
                )
                expected_audit: list[tuple[str]] = []
                if choice == "allow":
                    assert report.json()["result"]["structuredContent"]["data"][
                        "rows"
                    ] == [{"total": 12345.67}]
                    receipt = write.json()["result"]["structuredContent"]["data"]
                    assert receipt["results"][0]["changed"] is True
                    assert receipt["operation_id"]
                    expected_audit.append((receipt["operation_id"],))
                    # Simulate a missing ledger decision with the connection still valid.
                    host = remote_host_for_recipient_name(
                        "claude-ai" if assistant == "claude" else "chatgpt"
                    )
                    assert host and host.recipient_key
                    with database.Database(
                        MoneyBinSettings(profile="synthetic").database.path,
                        read_only=False,
                        secret_store=intent.store,
                        assume_initialized=True,
                    ) as writer:
                        assert (
                            ConsentRepo(writer).revoke(
                                feature_category=SHARING_CATEGORY,
                                backend=host.recipient_key,
                                actor="test",
                                recipient_kind="ai_host",
                            )
                            == 1
                        )
                    refused = await browser.post(
                        "/mcp", headers=auth, json=_create_category("Missing consent")
                    )
                    assert (
                        refused.json()["result"]["structuredContent"]["error"]["code"]
                        == "privacy_sharing_consent_required"
                    )
                else:
                    assert "12345.67" not in report.text
                    # The amount column is outside the declined grant. Its
                    # query-input error has no approved disclosure metadata.
                    assert (
                        report.json()["result"]["structuredContent"]["error"]["code"]
                        == "remote_output_denied"
                    )
                    assert write.status_code == 403 or write.json()["result"]["isError"]
                client = RemoteOperatorClient(flow.deployment)
                assert (await client.revoke(grant.id))["withdrawn"]
                assert await proxy.load_access_token(access) is None
        # Pairing and OAuth consumed the anonymous burst. Prove the old token
        # fails authentication with a fresh worker, even after local Resume.
        async with test_onboarding_continuity._runtime(  # pyright: ignore[reportPrivateUsage]  # shared synthetic worker
            intent, monkeypatch
        ) as (restarted, verifier, browser, current):
            assert current != generation and restarted.authority.status()[0]
            assert await verifier.load_access_token(access) is None
            record = await restarted.state.get_grant_record(recipient)
            assert record and record.id == grant.id and record.revoked
            await RemoteOperatorClient(restarted.deployment).resume(
                expected_generation=current
            )
            retry = await browser.post(
                "/mcp", headers=auth, json=_create_category("Denied")
            )
            assert retry.status_code == 401
        with database.Database(
            MoneyBinSettings(profile="synthetic").database.path,
            read_only=True,
            secret_store=intent.store,
        ) as db:
            rows = db.execute(
                f"SELECT category FROM {USER_CATEGORIES.full_name}"  # noqa: S608
            ).fetchall()
            audit = db.execute(
                f"SELECT operation_id FROM {AUDIT_LOG.full_name} WHERE actor = 'mcp' AND action = 'user_category.insert'"  # noqa: S608
            ).fetchall()
            assert rows == ([("Synthetic category",)] if choice == "allow" else [])
            assert audit == expected_audit


@pytest.mark.parametrize("case", ["arrived", "mismatch", "ambiguous", "restart"])
async def test_refresh_catalog_after_consuming_receipt(
    wizard: tuple[review.ConnectionReview, AsyncMock, Mock], case: str
) -> None:
    receipt, client, _ = wizard
    recipient = client.connections.return_value.items[0].connection
    other = recipient.model_copy(update={"client_id": "other"})
    if case == "ambiguous":
        other = other.model_copy(update={"connection_id": "other"})
    binding = ConnectionAttempt("synthetic-launch", "claude", "cli", "trusted-attempt")
    ready = Readiness(
        recipient.resource, "pass", "pass", "pass", "pass", "pass", True, True, True
    )
    preflight = Preflight(binding, "version", ready, 60)
    generation = "b" * 32 if case == "restart" else "a" * 32
    matched = ObservedConnection(
        binding, generation, recipient.connection_id, recipient=recipient
    )
    unrelated = ObservedConnection(
        binding, generation, other.connection_id, recipient=other
    )
    # The first catalog read can precede OAuth completion or become stale.
    session = ConnectionSession(
        binding,
        phase="pairing_pending",
        generation="a" * 32,
        preflight=preflight,
        active_connection=None if case == "arrived" else matched,
    )
    rows = {"mismatch": (unrelated,), "ambiguous": (matched, unrelated)}.get(
        case, (matched,)
    )
    setup = AsyncMock()
    setup.from_pairing.return_value = receipt
    setup.runtime.return_value = ConnectionEvidence(
        binding, generation, True, True, rows, recipient.resource
    )
    deadline = datetime.now(UTC) + timedelta(minutes=5)
    if case == "arrived":
        checked = await session.receive_review(setup, deadline, lambda: None)
        assert checked.phase == "review_access" and checked.active_connection == matched
        assert checked.revision == session.revision
    else:
        with pytest.raises(review.ReviewUnavailableError):
            await session.receive_review(setup, deadline, lambda: None)
    setup.from_pairing.assert_awaited_once()
    client.approve.assert_not_awaited()


async def test_unavailable_store_never_prepares_a_new_node(
    intent: PrivateSetup,
) -> None:
    node = test_onboarding.Node()
    checks = Readiness(
        intent.bootstrap.resource_url,
        "pass",
        "pass",
        "pass",
        "pass",
        "pass",
        False,
        False,
        False,
    )
    setup = GuidedSetupAdapter(
        intent,
        node=node.session,
        readiness=AsyncMock(return_value=checks),
        activity=AsyncMock(),
    )
    assert isinstance(intent.store, MemorySecrets)
    intent.store.read_error = SecretUnavailableError("private")
    async with open_tab(
        setup_routes(profile="synthetic", launch_context="cli", guided_setup=setup)
    ) as tab:
        path = (await tab.create(mode="live")).headers["location"]
        assert (
            await tab.client.post(path + "/checks", headers=headers(1, "check"))
        ).is_success
        error = await tab.client.post(
            path + "/preparations", headers=headers(2, "prepare")
        )
        assert error.status_code == 503 and "private" not in error.text
        assert not node.commands


@pytest.mark.parametrize("restart", [True, False])
async def test_fresh_launch_reads_all_pages_of_existing_deployment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, restart: bool
) -> None:
    home = tmp_path / "home"
    profile, deployment, _, path = saved_profile(home, tmp_path / "state")
    monkeypatch.setenv("MONEYBIN_HOME", str(home))
    readiness = Readiness(
        deployment.resource_url,
        "pass",
        "pass",
        "pass",
        "pass",
        "pass",
        True,
        True,
        True,
    )
    setup = GuidedSetupAdapter(
        deployment, readiness=AsyncMock(return_value=readiness), activity=AsyncMock()
    )
    binding = ConnectionAttempt(profile, "chatgpt", "cli")
    with pytest.raises(StalePreflightError):
        await setup.inspect(ConnectionAttempt("other", "chatgpt", "cli"))
    status = {
        "ready": True,
        "available": True,
        "locked": True,
        "expires_at": None,
        "generation": "a" * 32,
        "profile": profile,
        "resource": deployment.resource_url,
        "issuer": deployment.identity_issuer,
    }
    monkeypatch.setattr(
        RemoteOperatorClient,
        "status",
        AsyncMock(
            side_effect=[
                status,
                status | {"generation": "b" * 32} if restart else status,
            ]
        ),
    )

    def row(key: str, host: Literal["claude-ai", "chatgpt"]) -> ConnectionSummary:
        return ConnectionSummary(
            connection=make_connection(deployment).model_copy(
                update={"connection_id": key}
            ),
            verified_host=host,
        )

    pages = AsyncMock(
        side_effect=[
            ConnectionPage(
                items=(row("first", "claude-ai"), row("second", "chatgpt")),
                next_cursor="second",
            ),
            ConnectionPage(items=(row("third", "chatgpt"),)),
        ]
    )
    monkeypatch.setattr(RemoteOperatorClient, "connections", pages)
    checked = await ConnectionSession(binding).inspect(setup)
    pages.assert_awaited_with(after="second")
    assert checked.phase == ("waiting_for_runtime" if restart else "ambiguous")
    assert len(checked.connections) == (0 if restart else 2)
    assert not path.exists()
