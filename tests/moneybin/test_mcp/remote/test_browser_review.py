"""An owner choice crosses the real control codec, authority and encrypted ledger."""

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import Mock

import pytest
from pydantic import TypeAdapter

from moneybin import database
from moneybin.config import MoneyBinSettings
from moneybin.mcp.remote.authority import RemoteAuthority
from moneybin.mcp.remote.operator import LocalOperator
from moneybin.privacy.disclosure import remote_host_for_recipient_name
from moneybin.privacy.taxonomy import DataClass
from moneybin.services.consent_service import SHARING_CATEGORY, ConsentService
from moneybin.services.remote_access import control_client, review
from moneybin.services.remote_access.control import (
    ControlReply,
    ControlRequest,
    StatusRequest,
)
from moneybin.services.remote_access.models import ConnectionPage, ConnectionSummary
from moneybin.services.remote_access.state import RemoteStateStore
from tests.moneybin.test_mcp.remote.test_state import MemorySecrets, make_connection
from tests.moneybin.test_services.test_remote_launch_gate import saved_profile


@pytest.mark.parametrize("choice", ["allow", "decline"])
async def test_browser_choice_does_not_unlock_or_replace_a_grant(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, choice: str
) -> None:
    home = tmp_path / "home"
    profile, deployment, config, path = saved_profile(home, tmp_path / "state")
    monkeypatch.setenv("MONEYBIN_HOME", str(home))
    settings = MoneyBinSettings(profile=profile)
    monkeypatch.setattr(review, "get_current_profile", Mock(return_value=profile))
    monkeypatch.setattr(review, "get_settings", lambda: settings)
    monkeypatch.setattr(database, "get_settings", lambda: settings)
    monkeypatch.setattr(database, "_cached_encryption_key", None)
    monkeypatch.setattr(database, "_migration_check_done", set[Path]())
    store = Mock()
    store.get_key.return_value = "synthetic-browser-review"
    monkeypatch.setattr(database, "SecretStore", Mock(return_value=store))
    monkeypatch.setattr("moneybin.services.consent_service.write_privacy_event", Mock())
    host = remote_host_for_recipient_name("claude-ai")
    assert host is not None
    with database.Database(
        path, read_only=False, secret_store=store, no_auto_upgrade=False
    ) as db:
        if choice == "decline":
            ConsentService(db).grant_host_consent(
                host=host,
                approved_via="cli_prompt",
                actor="test",
                category=SHARING_CATEGORY,
            )

    state = await RemoteStateStore.initialize(
        deployment,
        MemorySecrets(profile=profile),
        max_size_bytes=config.max_auth_storage_bytes,
    )
    connection = make_connection(deployment)
    generation = "a" * 32
    authority = RemoteAuthority(state, config)

    async def known(candidate: Any) -> bool:
        return candidate == connection

    async def catalog(*, limit: int, after: str | None) -> ConnectionPage:
        grant = await state.get_grant_record(connection)
        return ConnectionPage(
            items=(
                ConnectionSummary(
                    connection=connection,
                    verified_host="claude-ai",
                    grant_id=grant.id if grant else None,
                    approval=grant.approval if grant else None,
                ),
            )
        )

    async def verified_assistant(candidate: Any) -> bool:
        page = await catalog(limit=1, after=None)
        return any(
            item.connection == candidate and item.verified_host == "claude-ai"
            for item in page.items
        )

    attempt = "x" * 43
    receipt = Mock(side_effect=[None, connection])
    operator = LocalOperator(
        deployment,
        authority,
        database_path=path,
        session_healthy=lambda: True,
        verified_connection=known,
        verified_assistant=verified_assistant,
        connection_catalog=catalog,
        generation=generation,
        take_review_connection=receipt,
    )

    async def exchange(directory: Path, payload: bytes) -> ControlReply:
        assert directory == deployment.state_dir
        codec: TypeAdapter[ControlRequest] = TypeAdapter(ControlRequest)
        request = codec.validate_json(payload)
        authority.heartbeat()
        result = await operator.handle(request)
        if isinstance(request, StatusRequest):
            result.update(generation=generation, ready=True)
        reply = ControlReply(ok=True, result=result)
        return ControlReply.model_validate_json(reply.model_dump_json())

    monkeypatch.setattr(control_client, "_exchange", exchange)
    try:
        deadline = datetime.now(UTC) + timedelta(minutes=5)

        async def poll() -> review.ConnectionReview | None:
            return await review.ConnectionReview.from_pairing(
                deployment=deployment,
                attempt=attempt,
                generation=generation,
                expected_host="claude-ai",
                expires_at=deadline,
            )

        assert await poll() is None
        assert await state.get_grant_record(connection) is None
        session = await poll()
        assert session is not None
        receipt.assert_called_with(attempt)
        terms = await session.review()
        assert terms.standing_consent == (choice == "decline")
        assert await state.get_grant_record(connection) is None
        await session.decide(attempt=attempt, revision=terms.revision, choice=choice)
        grant = await state.get_grant(connection)
        assert grant is not None and grant.approval.operations == {"reports.read"}
        assert (DataClass.BALANCE in grant.approval.classes) == (choice == "allow")
        assert grant.approval.remembered is (choice == "allow")
        assert grant.approval.expires_at == (
            terms.expires_at if choice == "allow" else terms.decline_expires_at
        )
        assert authority.status()[0] is True
        with database.Database(path, read_only=True, secret_store=store) as db:
            assert (
                ConsentService(db).active_host_grant(
                    host=host, category=SHARING_CATEGORY
                )
                is not None
            )
    finally:
        await state.close()
