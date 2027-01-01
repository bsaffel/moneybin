"""One offline profile from private setup through a revoked financial report."""

import secrets
from collections.abc import AsyncGenerator
from contextlib import ExitStack, asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import Mock, patch

import httpx2
import pytest
from pydantic import SecretStr, TypeAdapter

from moneybin import config, database
from moneybin.crypto_constants import KEY_NAME
from moneybin.mcp.remote import native_session, operator
from moneybin.mcp.remote.auth import RemoteOIDCProxy
from moneybin.mcp.remote.private_setup import PrivateSetup
from moneybin.privacy.disclosure import remote_host_for_recipient_name
from moneybin.repositories.consent_repo import ConsentRepo
from moneybin.services.consent_service import SHARING_CATEGORY
from moneybin.services.profile_config import profile_config_transaction
from moneybin.services.remote_access import control_client, review
from moneybin.services.remote_access.control import (
    ClientActivity,
    ControlReply,
    ControlRequest,
    LocalControlError,
    StatusRequest,
)
from moneybin.services.remote_access.identity_setup import (
    IdentitySetupError,
    IdentitySetupReceipt,
    VerifiedOwnerEnrollment,
    resume_identity_setup,
)
from moneybin.services.remote_access.launch_gate import admit_profile_launch
from moneybin.services.remote_access.state import RemoteStateStore
from moneybin.services.user_reports_service import UserReportsService
from moneybin.tables import AI_CONSENT_GRANTS, FCT_TRANSACTIONS, SCHEMA_MIGRATIONS
from tests.moneybin.db_helpers import create_core_tables
from tests.moneybin.test_mcp.remote import test_onboarding
from tests.moneybin.test_mcp.remote.test_oauth_flow import (
    _complete_callback,  # pyright: ignore[reportPrivateUsage]  # shared OAuth requests
    _connection,  # pyright: ignore[reportPrivateUsage]  # shared OAuth requests
    _consent,  # pyright: ignore[reportPrivateUsage]  # shared OAuth requests
    _exchange,  # pyright: ignore[reportPrivateUsage]  # shared OAuth requests
    _Flow,  # pyright: ignore[reportPrivateUsage]  # shared ASGI harness
    _pair_browser,  # pyright: ignore[reportPrivateUsage]  # shared ASGI harness
    _register,  # pyright: ignore[reportPrivateUsage]  # shared OAuth requests
    oauth_flow,
)
from tests.moneybin.test_mcp.remote.test_pocket import (
    CLIENT,
    KEY,
    OWNER,
    SECRET_ID,
    VALUE,
)

isolated = test_onboarding.isolated
intent = test_onboarding.intent
provider = test_onboarding.provider
pytestmark = pytest.mark.unit


@asynccontextmanager
async def _runtime(
    setup: PrivateSetup, monkeypatch: pytest.MonkeyPatch
) -> AsyncGenerator[tuple[_Flow, RemoteOIDCProxy, httpx2.AsyncClient, str]]:
    spec = native_session.native_request("synthetic").spec
    with ExitStack() as ownership:
        with profile_config_transaction(setup.directory) as transaction:
            launch = ownership.enter_context(
                admit_profile_launch(
                    "synthetic",
                    spec.deployment,
                    spec.config,
                    spec.database_path,
                    transaction=transaction,
                )
            )
            launch.require(
                launch.owner, spec.deployment, spec.config, spec.database_path
            )
            generation = launch.owner.generation
            launch.end_startup()
        state = await RemoteStateStore.open(
            launch.deployment,
            setup.store,
            max_size_bytes=spec.config.max_auth_storage_bytes,
        )
        async with (
            oauth_flow(
                launch.deployment,
                spec.config,
                setup.store,
                state,
                monkeypatch,
                upstream_id=CLIENT,
                upstream_secret=SecretStr(VALUE),
            ) as flow,
            _pair_browser(flow) as (proxy, browser),
        ):
            local = operator.LocalOperator(
                launch.deployment,
                flow.authority,
                database_path=spec.database_path,
                generation=generation,
                session_healthy=lambda: True,
                verified_connection=proxy.is_known_connection,
                verified_assistant=lambda connection: proxy.is_known_connection(
                    connection, require_verified_host=True
                ),
                connection_catalog=proxy.connections,
                begin_pairing=proxy.begin_pairing,
                take_review_connection=proxy.take_review_connection,
            )

            async def exchange(directory: Path, payload: bytes) -> ControlReply:
                assert directory == launch.deployment.state_dir
                codec: TypeAdapter[ControlRequest] = TypeAdapter(ControlRequest)
                request = codec.validate_json(payload)
                flow.authority.heartbeat()
                result = await local.handle(request)
                if isinstance(request, StatusRequest):
                    result.update(generation=generation, ready=True)
                reply = ControlReply(ok=True, result=result)
                return ControlReply.model_validate_json(reply.model_dump_json())

            monkeypatch.setattr(control_client, "_exchange", exchange)
            monkeypatch.setattr(review, "get_settings", lambda: launch.settings)
            monkeypatch.setattr(database, "get_settings", lambda: launch.settings)
            yield flow, proxy, browser, generation


async def _report(browser: httpx2.AsyncClient, access: str) -> httpx2.Response:
    return await browser.post(
        "/mcp",
        headers={
            "accept": "application/json, text/event-stream",
            "authorization": f"Bearer {access}",
        },
        json={
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "reports",
                "arguments": {"report_id": "synthetic_total"},
            },
        },
    )


async def test_saved_profile_to_reports_only_then_revoked_after_restart(
    intent: PrivateSetup, provider: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    node = test_onboarding.Node()
    await intent.prepare_node(node.session)
    await intent.provision()
    key = ("GET", f"/api/admin/users/{OWNER}/webauthn-credentials")
    provider.overrides[key] = 200, []

    def register(link: SecretStr) -> bool:
        assert node.running and "AllowFunnel" not in node.routes
        del provider.overrides[key]
        return True

    assert (await intent.register_passkey(node.session, register)).credential_count == 1
    await intent.publish(
        node.session, profile="synthetic", address=intent.bootstrap.resource_url
    )
    assert not node.running
    spec = native_session.native_request("synthetic").spec
    assert spec.database_path.is_relative_to(intent.directory)
    intent.store.set_key(KEY_NAME, "synthetic-report-key")
    monkeypatch.setattr(review, "get_current_profile", Mock(return_value="synthetic"))
    monkeypatch.setattr(config, "_current_profile", "synthetic")
    monkeypatch.setattr(operator, "SecretStore", Mock(return_value=intent.store))
    monkeypatch.setattr(database, "SecretStore", Mock(return_value=intent.store))
    monkeypatch.setattr(database, "_cached_encryption_key", None)
    monkeypatch.setattr(database, "_migration_check_done", set[Path]())
    monkeypatch.setattr("moneybin.mcp.decorator.write_privacy_event", Mock())
    monkeypatch.setattr("moneybin.services.consent_service.write_privacy_event", Mock())
    with database.Database(
        spec.database_path,
        read_only=False,
        secret_store=intent.store,
        no_auto_upgrade=False,
    ) as db:
        create_core_tables(db)
        db.execute(
            f"""INSERT INTO {FCT_TRANSACTIONS.full_name} (amount) VALUES (12345.67)"""  # noqa: S608  # TableRef constant
        )
        UserReportsService(db).create(
            name="synthetic_total",
            query_sql=f"""SELECT SUM(amount) AS total FROM {FCT_TRANSACTIONS.full_name}""",  # noqa: S608  # TableRef constant
            actor="cli",
        )

    async with _runtime(intent, monkeypatch) as (flow, proxy, browser, generation):
        client = control_client.RemoteOperatorClient(flow.deployment)
        attempt = secrets.token_urlsafe(32)
        origin = "http://127.0.0.1:58113"
        proof = await client.begin_pairing(
            attempt=attempt, generation=generation, origin=origin
        )
        paired = await browser.post(
            "/setup/pair", headers={"origin": origin}, data={"proof": proof}
        )
        assert paired.status_code == 204
        client_id = await _register(browser)
        location, fields = await _consent(flow, browser, client_id)
        code = await _complete_callback(
            flow, browser, location, fields, check_replay=False
        )
        token = await _exchange(flow, browser, client_id, code)
        assert token.status_code == 200
        access = token.json()["access_token"]
        connection = await _connection(proxy, access)
        assert await flow.state.get_grant(connection) is None
        session = await review.ConnectionReview.from_pairing(
            deployment=flow.deployment,
            attempt=attempt,
            generation=generation,
            expected_host="claude-ai",
            expires_at=datetime.now(UTC) + timedelta(minutes=5),
        )
        assert session is not None
        terms = await session.review()
        assert not terms.standing_consent and terms.operations == ("reports.read",)
        await session.decide(attempt=attempt, revision=terms.revision, choice="allow")
        grant = await flow.state.get_grant(connection)
        assert grant is not None and grant.approval.operations == {"reports.read"}
        assert grant.approval.remembered and grant.approval.expires_at is None

        async def activity() -> ClientActivity | None:
            return await client.client_activity(
                connection, expected_generation=generation
            )

        async def discover() -> None:
            response = await browser.post(
                "/mcp",
                headers={
                    "accept": "application/json, text/event-stream",
                    "authorization": f"Bearer {access}",
                },
                json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
            )
            assert response.status_code == 200 and response.json()["result"]["tools"]

        assert flow.authority.status()[0]
        await discover()
        locked = await _report(browser, access)
        assert locked.status_code == 403
        assert "12345.67" not in locked.text
        unlocked = await client.unlock(60, expected_generation=generation)
        assert not unlocked["locked"] and unlocked["expires_at"]
        allowed = await _report(browser, access)
        assert allowed.status_code == 200
        result = allowed.json()["result"]["structuredContent"]
        assert result["data"]["rows"] == [{"total": 12345.67}]
        assert await activity() is None
        before = datetime.now(UTC)
        with patch.object(
            database.Database,
            "execute",
            autospec=True,
            side_effect=database.Database.execute,
        ) as execute:
            await discover()
            observed = await activity()
        queries = [call.args[1] for call in execute.call_args_list]
        assert any(AI_CONSENT_GRANTS.full_name in sql for sql in queries)
        assert all(
            AI_CONSENT_GRANTS.full_name in sql or SCHEMA_MIGRATIONS.full_name in sql
            for sql in queries
        )
        assert observed and before <= observed.observed_at <= datetime.now(UTC)
        assert observed.approval == grant.approval and observed.standing_consent
        assert access not in repr(observed) and connection.subject not in repr(observed)
        monkeypatch.setattr(config, "_current_profile", "different")
        with pytest.raises(LocalControlError):
            await activity()
        monkeypatch.setattr(config, "_current_profile", "synthetic")
        with pytest.raises(LocalControlError):
            await client.client_activity(connection, expected_generation="0" * 32)
        unrelated = connection.model_copy(update={"client_id": "unrelated"})
        assert (
            await client.client_activity(unrelated, expected_generation=generation)
            is None
        )
        await client.resume(expected_generation=generation)
        assert await activity() is None
        await discover()
        assert await activity() is not None
        await client.lock()
        assert (await _report(browser, access)).status_code == 403
        resumed = await client.resume(expected_generation=generation)
        assert resumed["session_bound"] is True and resumed["expires_at"] is None
        assert (await _report(browser, access)).status_code == 200
        assert await activity() is None
        await discover()
        current_activity = await activity()
        assert current_activity and current_activity.standing_consent
        host = remote_host_for_recipient_name("claude-ai")
        assert host and host.recipient_key
        with database.Database(
            spec.database_path,
            read_only=False,
            secret_store=intent.store,
            assume_initialized=True,
        ) as db:
            assert (
                ConsentRepo(db).revoke(
                    feature_category=SHARING_CATEGORY,
                    backend=host.recipient_key,
                    actor="test",
                    recipient_kind="ai_host",
                )
                == 1
            )
        updated = await activity()
        assert updated and not updated.standing_consent
        assert updated.observed_at == current_activity.observed_at
        assert (await client.revoke(grant.id))["withdrawn"]
        assert await activity() is None
        assert await proxy.load_access_token(access) is None

    # The operator recovers inside Pocket ID. MoneyBin can only observe the
    # original owner again, with no first-enrollment or recovery token.
    provider.events.clear()
    receipt = IdentitySetupReceipt(OWNER, CLIENT, SECRET_ID)
    with resume_identity_setup(bootstrap=intent.bootstrap, existing_authority=True) as (
        _,
        prepared,
    ):

        async def observe() -> VerifiedOwnerEnrollment | IdentitySetupReceipt:
            return await prepared.provision(
                owner_spec=intent.owner_spec,
                api_key=SecretStr(KEY),
                config=spec.config,
                store=intent.store,
                verify_receipt=receipt,
            )

        provider.overrides[key] = 200, []
        with pytest.raises(IdentitySetupError):
            await observe()
        provider.overrides[key] = (
            200,
            [{"id": "replacement", "credentialID": "synthetic-recovered"}],
        )
        owner = provider.users[OWNER]
        provider.users[OWNER] = {**owner, "id": "different-owner"}
        with pytest.raises(IdentitySetupError):
            await observe()
        provider.users[OWNER] = owner
        assert await observe() == VerifiedOwnerEnrollment(receipt, 1)
    assert all(event.startswith("GET ") for event in provider.events)

    async with _runtime(intent, monkeypatch) as (restarted, auth, browser, current):
        assert current != generation and restarted.authority.status()[0]
        assert await auth.load_access_token(access) is None
        record = await restarted.state.get_grant_record(connection)
        assert record and record.id == grant.id and record.revoked
        await control_client.RemoteOperatorClient(restarted.deployment).unlock(
            60, expected_generation=current
        )
        denied = await _report(browser, access)
        assert (
            await client.client_activity(connection, expected_generation=current)
            is None
        )
        assert denied.status_code == 401
        assert "12345.67" not in denied.text
