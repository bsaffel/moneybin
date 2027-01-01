"""Exercise the injected wizard through private setup and a synthetic worker."""

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Literal
from unittest.mock import AsyncMock, Mock

import pytest
from pydantic import SecretStr

from moneybin import database
from moneybin.config import MoneyBinSettings
from moneybin.crypto_constants import KEY_NAME
from moneybin.mcp.remote import operator
from moneybin.mcp.remote.guided_setup import GuidedSetupAdapter
from moneybin.mcp.remote.private_setup import PrivateSetup
from moneybin.privacy.authorization import VerifiedConnection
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
from moneybin.services.remote_access import review
from moneybin.services.remote_access.control_client import RemoteOperatorClient
from moneybin.services.remote_access.models import (
    ConnectionPage,
    ConnectionSummary,
    ProfileDeployment,
)
from moneybin.setup_http.app import setup_routes
from tests.moneybin.test_mcp.remote import test_onboarding, test_onboarding_continuity
from tests.moneybin.test_mcp.remote.test_identity_setup import MemorySecrets
from tests.moneybin.test_mcp.remote.test_oauth_flow import (
    _complete_callback,  # pyright: ignore[reportPrivateUsage]  # shared OAuth requests
    _connection,  # pyright: ignore[reportPrivateUsage]  # shared OAuth requests
    _consent,  # pyright: ignore[reportPrivateUsage]  # shared OAuth requests
    _exchange,  # pyright: ignore[reportPrivateUsage]  # shared OAuth requests
    _register,  # pyright: ignore[reportPrivateUsage]  # shared OAuth requests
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


@pytest.mark.parametrize("choice", ["allow", "decline"])
async def test_wizard_to_verified_connection(
    intent: PrivateSetup, provider: Any, monkeypatch: pytest.MonkeyPatch, choice: str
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
    activity = AsyncMock(return_value=None)
    setup = GuidedSetupAdapter(
        intent, node=node.session, readiness=readiness, activity=activity
    )
    routes = setup_routes(profile="synthetic", launch_context="cli", guided_setup=setup)
    async with open_tab(routes) as tab:
        path = (await tab.create(mode="live")).headers["location"]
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
        ):
            pass
        async with test_onboarding_continuity._runtime(  # pyright: ignore[reportPrivateUsage]  # shared synthetic worker
            intent, monkeypatch
        ) as (flow, proxy, browser, generation):
            await step("checks", "ready_to_pair")
            proof = await step("pairings", "pairing_pending")
            await step("checks", "pairing_pending")
            paired = await browser.post(
                "/setup/pair", headers={"origin": tab.launch.origin}, data=proof
            )
            assert paired.status_code == 204
            client_id = await _register(browser)
            location, fields = await _consent(flow, browser, client_id)
            code = await _complete_callback(
                flow, browser, location, fields, check_replay=False
            )
            token = await _exchange(flow, browser, client_id, code)
            recipient = await _connection(proxy, token.json()["access_token"])
            page = await step("checks", "review_access")
            assert recipient.connection_id not in str(page) and generation not in str(
                page
            )
            assert await flow.state.get_grant(recipient) is None
            await step(
                "decisions",
                "review_unlock",
                revision=page["terms"]["revision"],
                choice=choice,
            )
            grant = await flow.state.get_grant(recipient)
            assert grant and grant.approval.remembered == (choice == "allow")
            assert flow.authority.status()[0]
            if choice == "allow":
                await step("unlocks", "unlock_confirmed", session_bound=True)
            else:
                await step("unlocks", "unlock_confirmed", duration_seconds=60)
            await step("verifications", "verification_pending")

            async def observed(
                client: RemoteOperatorClient,
                connection: VerifiedConnection,
                *,
                expected_generation: str,
            ) -> Any:
                assert connection == recipient and expected_generation == generation
                assert (await client.status())["generation"] == generation
                return Mock(
                    observed_at=datetime.now(UTC),
                    approval=grant.approval,
                    standing_consent=choice == "allow",
                )

            activity.side_effect = observed
            await step("verifications", "verified")
            await step("finish", "completed")
            assert activity.await_count == 3
            assert tab.launch.outcome == "completed"
            assert not flow.authority.status()[0]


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
