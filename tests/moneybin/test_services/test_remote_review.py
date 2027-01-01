"""The local wizard can act only on the review it received."""

import asyncio
from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, Mock

import pytest

from moneybin.config import MoneyBinSettings
from moneybin.privacy.taxonomy import DataClass, Tier
from moneybin.services.remote_access import review
from moneybin.services.remote_access.models import ConnectionPage, ConnectionSummary
from tests.moneybin.test_mcp.remote.test_state import make_connection
from tests.moneybin.test_services.test_remote_launch_gate import saved_profile


@pytest.fixture
def wizard(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> tuple[review.ConnectionReview, AsyncMock, Mock]:
    home = tmp_path / "home"
    profile, deployment, _, _ = saved_profile(home, tmp_path / "state")
    monkeypatch.setenv("MONEYBIN_HOME", str(home))
    settings = MoneyBinSettings(profile=profile)
    monkeypatch.setattr(review, "get_settings", lambda: settings)
    monkeypatch.setattr(review, "get_current_profile", Mock(return_value=profile))
    connection = make_connection(deployment)
    operator = AsyncMock()
    operator.deployment = deployment
    operator.status.return_value = {
        "ready": True,
        "available": True,
        "generation": "a" * 32,
    }
    operator.connections.return_value = ConnectionPage(
        items=(ConnectionSummary(connection=connection, verified_host="claude-ai"),)
    )
    monkeypatch.setattr(review, "RemoteOperatorClient", Mock(return_value=operator))
    ledger = Mock()
    ledger.active_host_grant.return_value = None

    def save(**kwargs: Any) -> tuple[Mock, bool]:
        grant = Mock(grant_id="standing")
        ledger.active_host_grant.return_value = grant
        return grant, True

    ledger.grant_host_consent.side_effect = save

    async def approve(approval: Any, **kwargs: Any) -> dict[str, str]:
        row = operator.connections.return_value.items[0]
        operator.connections.return_value = ConnectionPage(
            items=(row.model_copy(update={"grant_id": "new", "approval": approval}),)
        )
        return {"grant_id": "new"}

    operator.approve.side_effect = approve
    monkeypatch.setattr(
        review,
        "ConsentService",
        Mock(return_value=ledger, host_statement=Mock(return_value="Cloud disclosure")),
    )
    db = Mock(path=settings.database.path)

    monkeypatch.setattr(review, "get_database", Mock(return_value=nullcontext(db)))
    return (
        review.ConnectionReview(
            deployment=deployment,
            attempt="trusted-attempt",
            generation="a" * 32,
            connection=connection,
            expected_host="claude-ai",
            expires_at=datetime.now(UTC) + timedelta(minutes=5),
        ),
        operator,
        ledger,
    )


@pytest.mark.parametrize("invalid", ["attempt", "expired", "unknown", "failed"])
async def test_invalid_handoff_cannot_create_a_review(
    tmp_path: Path,
    wizard: tuple[review.ConnectionReview, AsyncMock, Mock],
    invalid: str,
) -> None:
    _, operator, ledger = wizard
    _, deployment, _, _ = saved_profile(tmp_path / "other", tmp_path / "other-state")
    operator.take_review_connection.side_effect = review.LocalControlError("private")
    with pytest.raises(review.ReviewUnavailableError) as failure:
        await review.ConnectionReview.from_pairing(
            deployment=deployment,
            attempt="bad" if invalid == "attempt" else "a" * 43,
            generation="a" * 32,
            expected_host="unknown" if invalid == "unknown" else "claude-ai",
            expires_at=datetime.now(UTC)
            + timedelta(seconds=-1 if invalid == "expired" else 30),
        )
    assert "private" not in str(failure.value)
    assert operator.take_review_connection.await_count == int(invalid == "failed")
    operator.approve.assert_not_awaited()
    ledger.grant_host_consent.assert_not_called()


@pytest.mark.parametrize("financial_changes", [False, True])
async def test_chatgpt_review_uses_verified_remote_recipient(
    wizard: tuple[review.ConnectionReview, AsyncMock, Mock],
    financial_changes: bool,
) -> None:
    from moneybin.privacy.disclosure import host_for_recipient_name

    _, operator, ledger = wizard
    connection = operator.connections.return_value.items[0].connection
    operator.take_review_connection.return_value = connection
    operator.connections.return_value = ConnectionPage(
        items=(ConnectionSummary(connection=connection, verified_host="chatgpt"),)
    )
    session = await review.ConnectionReview.from_pairing(
        deployment=operator.deployment,
        attempt="a" * 43,
        generation="a" * 32,
        expected_host="chatgpt",
        financial_changes=financial_changes,
        expires_at=datetime.now(UTC) + timedelta(minutes=1),
    )
    assert session
    terms = await session.review()
    assert terms.recipient == "ChatGPT"
    if financial_changes:
        assert terms.operations == ("reports.read", "taxonomy.category.present")
        assert (
            terms.purpose
            == "Read financial reports and create or reactivate categories"
        )
    else:
        assert terms.operations == ("reports.read",)
    assert terms.profile == operator.deployment.profile_id
    operator.approve.assert_not_awaited()
    ledger.grant_host_consent.assert_not_called()
    assert host_for_recipient_name("chatgpt") is None
    await session.decide(attempt="a" * 43, revision=terms.revision, choice="allow")
    host = ledger.grant_host_consent.call_args.kwargs["host"]
    assert host.recipient_key == "remote:chatgpt" and host.terms.vendor == "OpenAI"
    operator.approve.assert_awaited_once()
    assert operator.approve.await_args.args[0].operations == frozenset(terms.operations)
    operator.unlock.assert_not_awaited()


async def test_one_browser_decision_no_automatic_unlock(
    wizard: tuple[review.ConnectionReview, AsyncMock, Mock],
) -> None:
    session, operator, ledger = wizard
    terms = await session.review()
    assert terms.recipient == "Claude" and terms.operations == ("reports.read",)
    assert terms.profile == operator.deployment.profile_id
    assert terms.purpose == "Read financial reports"
    assert terms.expires_at is None
    assert terms.decline_expires_at is not None
    assert terms.decline_expires_at > datetime.now(UTC)
    assert not terms.standing_consent
    assert terms.disclosure == "Cloud disclosure"
    assert operator.deployment.owner_subject not in repr(terms)
    assert operator.deployment.resource_url not in repr(terms)
    assert operator.deployment.identity_issuer not in repr(terms)
    assert DataClass.BALANCE in terms.classes
    operator.approve.assert_not_awaited()
    ledger.grant_host_consent.assert_not_called()
    results = await asyncio.gather(
        *(
            session.decide(
                attempt="trusted-attempt", revision=terms.revision, choice="allow"
            )
            for _ in range(2)
        ),
        return_exceptions=True,
    )
    assert None in results
    assert (
        sum(isinstance(result, review.ReviewUnavailableError) for result in results)
        == 1
    )
    operator.approve.assert_awaited_once()
    approval = operator.approve.await_args.args[0]
    assert approval.remembered and approval.expires_at is None
    assert approval.connection == operator.connections.return_value.items[0].connection
    assert approval.operations == frozenset(terms.operations)
    assert approval.classes == frozenset(terms.classes)
    assert operator.approve.await_args.kwargs == {
        "expected_generation": "a" * 32,
        "require_unapproved": True,
    }
    ledger.grant_host_consent.assert_called_once()
    operator.unlock.assert_not_awaited()


async def test_decline_does_not_touch_other_connections(
    wizard: tuple[review.ConnectionReview, AsyncMock, Mock],
) -> None:
    session, operator, ledger = wizard
    ledger.active_host_grant.return_value = Mock(grant_id="standing")
    terms = await session.review()
    assert terms.standing_consent
    assert terms.profile == operator.deployment.profile_id
    await session.decide(
        attempt="trusted-attempt", revision=terms.revision, choice="decline"
    )
    approval = operator.approve.await_args.args[0]
    assert not approval.remembered
    assert approval.expires_at == terms.decline_expires_at
    assert approval.expires_at > datetime.now(UTC)
    assert all(
        item.tier == Tier.LOW for item in operator.approve.await_args.args[0].classes
    )
    ledger.grant_host_consent.assert_not_called()
    ledger.revoke_host_consent.assert_not_called()
    operator.unlock.assert_not_awaited()


@pytest.mark.parametrize(
    "change",
    [
        "host",
        "connection",
        "generation",
        "grant",
        "consent",
        "attempt",
        "revision",
        "choice",
        "cancel",
        "expiry",
        "settings",
    ],
)
async def test_changed_or_unbound_review_cannot_grant(
    wizard: tuple[review.ConnectionReview, AsyncMock, Mock],
    change: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session, operator, ledger = wizard
    terms = await session.review()
    row = operator.connections.return_value.items[0]
    if change == "host":
        operator.connections.return_value = ConnectionPage(
            items=(row.model_copy(update={"verified_host": None}),)
        )
    if change == "connection":
        operator.connections.return_value = ConnectionPage(items=())
    if change == "generation":
        operator.status.return_value["generation"] = "b" * 32
    if change == "grant":
        operator.connections.return_value = ConnectionPage(
            items=(row.model_copy(update={"grant_id": "other"}),)
        )
    if change == "consent":
        ledger.active_host_grant.return_value = Mock(grant_id="new")
    if change == "cancel":
        session.close()
    if change == "expiry":
        monkeypatch.setattr(
            review, "_now", lambda: datetime.now(UTC) + timedelta(hours=2)
        )
    if change == "settings":
        monkeypatch.setenv("MONEYBIN_MCP__REMOTE__GRANT_SECONDS", "12")
    with pytest.raises(review.ReviewUnavailableError):
        await session.decide(
            attempt="other" if change == "attempt" else "trusted-attempt",
            revision="other" if change == "revision" else terms.revision,
            choice="yes" if change == "choice" else "allow",
        )
    operator.approve.assert_not_awaited()
    ledger.grant_host_consent.assert_not_called()


@pytest.mark.parametrize("failure", ["ack", "stale", "ledger"])
async def test_partial_write_is_not_replayed(
    wizard: tuple[review.ConnectionReview, AsyncMock, Mock], failure: str
) -> None:
    session, operator, ledger = wizard
    terms = await session.review()
    if failure == "ack":
        operator.approve.side_effect = TimeoutError
    elif failure == "stale":
        operator.approve.side_effect = None
        operator.approve.return_value = {"grant_id": "missing"}
    else:
        ledger.grant_host_consent.side_effect = RuntimeError
    with pytest.raises(review.DecisionUnconfirmedError):
        await session.decide(
            attempt="trusted-attempt", revision=terms.revision, choice="allow"
        )
    with pytest.raises(review.ReviewUnavailableError):
        await session.decide(
            attempt="trusted-attempt", revision=terms.revision, choice="allow"
        )
    operator.approve.assert_awaited_once()
    assert ledger.grant_host_consent.call_count == int(failure == "ledger")
    operator.unlock.assert_not_awaited()
    snapshot = await session.inspect_decision()
    assert snapshot.connection_approved is (failure == "ledger")
    assert not snapshot.standing_consent
    operator.approve.assert_awaited_once()
    assert ledger.grant_host_consent.call_count == int(failure == "ledger")
    operator.unlock.assert_not_awaited()


async def test_inspection_after_lost_ack_reads_both_stores_without_replay(
    wizard: tuple[review.ConnectionReview, AsyncMock, Mock],
) -> None:
    session, operator, ledger = wizard
    terms = await session.review()
    with pytest.raises(review.ReviewUnavailableError):
        await session.inspect_decision()

    def save_then_fail(**kwargs: Any) -> None:
        ledger.active_host_grant.return_value = Mock(grant_id="saved")
        raise TimeoutError

    ledger.grant_host_consent.side_effect = save_then_fail
    with pytest.raises(review.DecisionUnconfirmedError):
        await session.decide(
            attempt="trusted-attempt", revision=terms.revision, choice="allow"
        )
    snapshot = await session.inspect_decision()
    assert snapshot.connection_approved and snapshot.standing_consent
    operator.status.return_value["generation"] = "b" * 32
    with pytest.raises(review.ReviewUnavailableError):
        await session.inspect_decision()
    operator.approve.assert_awaited_once()
    ledger.grant_host_consent.assert_called_once()
    operator.unlock.assert_not_awaited()


async def test_cancellation_after_submission_is_uncertain(
    wizard: tuple[review.ConnectionReview, AsyncMock, Mock],
) -> None:
    session, operator, ledger = wizard
    terms = await session.review()
    operator.approve.side_effect = asyncio.CancelledError()
    with pytest.raises(review.DecisionUnconfirmedError):
        await session.decide(
            attempt="trusted-attempt", revision=terms.revision, choice="allow"
        )
    ledger.grant_host_consent.assert_not_called()
    operator.unlock.assert_not_awaited()


async def test_ledger_stays_off_event_loop_and_revocation_during_write_is_detected(
    wizard: tuple[review.ConnectionReview, AsyncMock, Mock],
) -> None:
    import threading

    session, operator, ledger = wizard
    loop_thread = threading.get_ident()
    threads: list[int] = []

    def revoke_during_write(**kwargs: Any) -> tuple[Mock, bool]:
        threads.append(threading.get_ident())
        grant = Mock(grant_id="written")
        ledger.active_host_grant.return_value = grant
        operator.connections.return_value = ConnectionPage(items=())
        return grant, True

    ledger.grant_host_consent.side_effect = revoke_during_write
    terms = await session.review()
    with pytest.raises(review.DecisionUnconfirmedError):
        await session.decide(
            attempt="trusted-attempt", revision=terms.revision, choice="allow"
        )
    assert len(threads) == 1 and threads[0] != loop_thread
    ledger.revoke_host_consent.assert_not_called()
