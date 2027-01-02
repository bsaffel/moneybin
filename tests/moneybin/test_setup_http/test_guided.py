"""Offline provider observations behind the authenticated setup browser."""

import asyncio
import json
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest
import time_machine
from jsonschema import Draft202012Validator, validate
from starlette.routing import Route
from typer.testing import CliRunner

from moneybin.cli.commands.mcp import app as mcp_app
from moneybin.config import CLISettings
from moneybin.privacy.authorization import DISCLOSURE_POLICY_VERSION, VerifiedConnection
from moneybin.privacy.disclosure import (
    remote_host_for_recipient_name,
    sharing_statement,
)
from moneybin.privacy.taxonomy import DataClass
from moneybin.services.assistant_setup import connection
from moneybin.services.assistant_setup.connection import (
    ConnectionAttempt,
    ConnectionEvidence,
    ObservedConnection,
)
from moneybin.services.remote_access.identity_setup import (
    create_identity_setup,
    resume_identity_setup,
)
from moneybin.services.remote_access.models import (
    ConnectionPage,
    ConnectionSummary,
    GrantApproval,
    ProfileBootstrap,
)
from moneybin.services.remote_access.review import (
    ConnectionReview,
    DecisionStatus,
    DecisionUnconfirmedError,
    ReviewTerms,
    ReviewUnavailableError,
)
from moneybin.setup_http import app
from tests.moneybin.test_setup_http.test_sessions import (
    CHECK,
    CONNECTIONS,
    FINISH,
    ROOT,
    STATUS,
    Browser,
    open_tab,
)

URL = "https://moneybin.example.invalid/mcp"
GENERATION = "a" * 32
PROOF = "p" * 43


class OfflineSetup:
    """Observe ownership, enrollment, publication and the separate runtime."""

    def __init__(self) -> None:
        """Start before private preparation with no runtime."""
        self.calls: list[str] = []
        self.owned = self.identity = self.enrolled = False
        self.published = self.running = False
        self.address = URL
        self.config_revision = "private-state"
        self.generation = GENERATION
        self.ambiguous = False
        self.binding: ConnectionAttempt | None = None
        self.pair: tuple[str, str, str] | None = None
        self.cancelled: list[tuple[str, str]] = []
        self.profile: connection.Result = "pass"
        self.pending = 1
        self.pending_probes = 1
        self.grant_seconds = 3600
        self.remember = self.financial = False
        self.standing = False
        self.approval: GrantApproval | None = None
        self.recipient = VerifiedConnection(
            issuer="https://identity.example.invalid",
            subject="private-owner",
            client_id="private-client",
            connection_id="private-0",
            resource=URL,
        )
        self.review = Mock(spec=ConnectionReview)
        self.approved = False
        self.review.decide.side_effect = self.approve
        self.unlock = AsyncMock(
            return_value={
                "generation": GENERATION,
                "available": True,
                "locked": False,
                "expires_at": (datetime.now(UTC) + timedelta(seconds=60)).isoformat(),
            }
        )
        self.resume = AsyncMock(
            return_value={
                "generation": GENERATION,
                "available": True,
                "locked": False,
                "expires_at": None,
                "session_bound": True,
            }
        )
        self.session_active = True
        self.cap = 120

    @contextmanager
    def ownership(self, binding: ConnectionAttempt) -> Generator[None]:
        assert not self.owned and binding == self.binding
        self.owned = True
        try:
            yield
        finally:
            self.owned = False

    async def inspect(self, binding: ConnectionAttempt) -> "connection.Preflight":
        self.calls.append("inspect")
        self.binding = binding
        return connection.Preflight(
            binding,
            self.config_revision,
            connection.Readiness(
                self.address,
                self.profile,
                "pass",
                "pass",
                "pass",
                "pass",
                identity=self.identity,
                passkey=self.enrolled,
                published=self.published,
            ),
            self.cap,
        )

    async def prepare(self, binding: ConnectionAttempt) -> None:
        assert self.owned and not self.identity
        self.calls.append("prepare")
        self.identity = True

    async def publish(self, binding: ConnectionAttempt, address: str) -> None:
        assert self.owned and binding == self.binding and address == self.address
        self.calls.append("publish")
        self.published = True

    async def runtime(self, binding: ConnectionAttempt) -> ConnectionEvidence:
        assert self.published and not self.owned
        self.calls.append("runtime")
        rows = tuple(
            ObservedConnection(
                binding,
                self.generation,
                f"private-{i}",
                approved=self.approved,
                recipient=self.recipient,
            )
            for i in range(2 if self.ambiguous else 1)
        )
        expiry = (
            datetime.fromisoformat(self.unlock.return_value["expires_at"])
            if self.unlock.await_count
            else None
        )
        return ConnectionEvidence(
            binding,
            self.generation,
            self.running,
            expiry is None and not self.resume.await_count,
            rows,
            URL,
            expiry,
            session_bound=bool(self.resume.await_count and self.session_active),
        )

    async def approve(self, *, attempt: str, revision: str, choice: str) -> None:
        terms = self.review.review.return_value
        self.standing = choice == "allow" or terms.standing_consent
        self.approval = GrantApproval(
            connection=self.recipient,
            operations=frozenset(terms.operations_for(choice)),
            classes=frozenset(
                terms.classes if choice == "allow" else [DataClass.AGGREGATE]
            ),
            purpose=terms.purpose_for(choice),
            expires_at=terms.decline_expires_at
            if choice == "decline" and self.remember
            else terms.expires_at,
            remembered=self.remember and choice == "allow",
            policy_version=DISCLOSURE_POLICY_VERSION,
        )
        self.approved = True

    async def verify(
        self, current: ObservedConnection
    ) -> "connection.ClientProbe | None":
        self.calls.append("verify")
        if self.pending_probes:
            self.pending_probes -= 1
            return None
        return connection.ClientProbe(
            current, datetime.now(UTC), self.approval, self.standing
        )

    async def begin_pairing(self, *, attempt: str, generation: str, origin: str) -> str:
        self.calls.append("pair")
        self.pair = attempt, generation, origin
        return PROOF

    async def cancel_pairing(self, *, attempt: str, generation: str) -> None:
        self.cancelled.append((attempt, generation))

    async def from_pairing(
        self, *, attempt: str, generation: str, expected_host: str, expires_at: datetime
    ) -> ConnectionReview | None:
        assert self.pair and self.pair[:2] == (attempt, generation)
        assert self.binding
        assert expected_host == (
            "claude-ai" if self.binding.assistant == "claude" else "chatgpt"
        )
        assert (
            datetime.now(UTC) < expires_at <= datetime.now(UTC) + timedelta(minutes=10)
        )
        self.calls.append("receipt")
        if self.pending:
            self.pending -= 1
            return None
        host = remote_host_for_recipient_name(expected_host)
        assert host and host.display_name
        self.review.review.return_value = ReviewTerms(
            revision="review-token",
            recipient=host.display_name,
            profile="example",
            purpose="Read financial reports",
            operations=("reports.read",),
            classes=(
                DataClass.AGGREGATE,
                DataClass.BALANCE,
                DataClass.TXN_AMOUNT,
                DataClass.INCOME_AMOUNT,
            ),
            disclosure=sharing_statement(host),
            standing_consent=expected_host == "chatgpt",
            expires_at=datetime.now(UTC) + timedelta(seconds=self.grant_seconds),
            review_expires_at=expires_at,
        )
        if self.financial:
            from moneybin.services.remote_access.models import (
                FINANCIAL_CLASSES,
                FINANCIAL_OPERATIONS,
                FINANCIAL_PURPOSE,
            )

            self.review.review.return_value = replace(
                self.review.review.return_value,
                purpose=FINANCIAL_PURPOSE,
                operations=FINANCIAL_OPERATIONS,
                classes=FINANCIAL_CLASSES,
            )
        if self.remember:
            self.review.review.return_value = replace(
                self.review.review.return_value,
                decline_expires_at=self.review.review.return_value.expires_at,
                expires_at=None,
            )
        return self.review

    def routes(self) -> list[Route]:
        return app.setup_routes(
            profile="example", launch_context="cli", guided_setup=self
        )


def headers(revision: int, key: str) -> dict[str, str]:
    return {"If-Match": f'"{revision}"', "Idempotency-Key": key}


async def paired(tab: Browser, setup: OfflineSetup, assistant: str = "claude") -> str:
    setup.identity = setup.enrolled = setup.published = setup.running = True
    setup.pending = 0
    path = (await tab.create(mode="live", assistant=assistant)).headers["location"]
    await tab.client.post(path + "/checks", headers=CHECK)
    assert (await tab.client.post(path + "/pairings", headers=FINISH)).is_success
    return path


@pytest.mark.parametrize(
    ("assistant", "choice"), [("claude", "allow"), ("chatgpt", "decline")]
)
async def test_one_bound_decision_and_separate_unlock(
    assistant: str, choice: str
) -> None:
    setup = OfflineSetup()
    async with open_tab(setup.routes()) as tab:
        path = await paired(tab, setup, assistant)
        client = tab.client
        page = await client.post(path + "/checks", headers=headers(3, "review"))
        assert page.json()["phase"] == "review_access"
        terms = page.json()["terms"]
        assert terms["recipient"] == ("Claude" if assistant == "claude" else "ChatGPT")
        assert terms["standing_consent"] == (assistant == "chatgpt")
        assert terms["operations"] == ["reports.read"]
        assert setup.binding and setup.binding.attempt not in page.text
        assert GENERATION not in page.text and "private-" not in page.text
        assert (await client.get(path)).json() == page.json()
        setup.review.review.assert_awaited_once()
        assert setup.calls.count("receipt") == 1
        body = {"revision": terms["revision"], "choice": choice}
        decide, unlock = path + "/decisions", path + "/unlocks"
        duration = {"duration_seconds": 60}
        assert (
            await client.post(unlock, headers=headers(4, "early"), json=duration)
        ).status_code == 403
        for key in ("attempt", "grant", "operations"):
            assert (
                await client.post(
                    decide, headers=headers(4, key), json=body | {key: "forged"}
                )
            ).status_code == 400
        assert (
            await client.post(decide, headers=headers(3, "stale"), json=body)
        ).status_code == 412
        setup.review.decide.assert_not_awaited()
        submit = headers(4, "decision")
        observations = setup.calls.count("runtime")
        accepted = await client.post(decide, headers=submit, json=body)
        assert accepted.json()["phase"] == "review_unlock"
        assert accepted.json()["unlock_lease_seconds"] == setup.cap
        approved = await client.get(CONNECTIONS)
        assert approved.headers["etag"] == accepted.headers["etag"]
        assert approved.json()["items"][0]["approved"]
        assert setup.calls.count("runtime") == observations + 1
        assert (await client.post(decide, headers=submit, json=body)).status_code == 409
        assert (
            await client.post(decide, headers=headers(5, "duplicate"), json=body)
        ).status_code == 403
        setup.review.decide.assert_awaited_once_with(
            attempt=setup.binding.attempt, **body
        )
        for i, invalid in enumerate((0, -1, True, 0.5, "60", setup.cap + 1)):
            assert (
                await client.post(
                    unlock,
                    headers=headers(5, f"invalid-{i}"),
                    json={"duration_seconds": invalid},
                )
            ).is_error
        setup.unlock.assert_not_awaited()
        ack = await client.post(unlock, headers=headers(5, "unlock"), json=duration)
        assert ack.json()["phase"] == "unlock_confirmed"
        assert ack.json()["unlock_expires_at"]
        assert GENERATION not in ack.text
        catalog = await client.get(CONNECTIONS)
        assert catalog.json()["items"][0]["approved"]
        assert "private-" not in catalog.text
        assert (
            await client.post(unlock, headers=headers(6, "renew"), json=duration)
        ).status_code == 403
        setup.unlock.assert_awaited_once_with(60, expected_generation=GENERATION)
        spec = app.guided_openapi()
        for reply in (page, accepted, ack):
            route = reply.request.url.path.replace(path, ROOT + "/{id}")
            operation = spec["paths"][route]["post"]
            schema = operation["responses"]["200"]["content"]["application/json"][
                "schema"
            ]
            validate(
                reply.json(),
                {"components": spec["components"], **schema},
                cls=Draft202012Validator,
            )


DECISION = {"revision": "review-token", "choice": "allow"}


async def request_resume(
    tab: Browser, setup: OfflineSetup, choice: str = "allow"
) -> str:
    path = await paired(tab, setup)
    client = tab.client
    review = await client.post(path + "/checks", headers=headers(3, "review"))
    assert review.json()["phase"] == "review_access"
    accepted = await client.post(
        path + "/decisions",
        headers=headers(4, "choose"),
        json={**DECISION, "choice": choice},
    )
    assert accepted.json()["phase"] == "review_unlock"
    setup.resume.assert_not_awaited()
    setup.unlock.assert_not_awaited()
    return path


@pytest.mark.parametrize("choice", ["allow", "decline"])
async def test_expired_choice_is_rejected_before_decision(choice: str) -> None:
    setup = OfflineSetup()
    setup.remember = choice == "decline"
    setup.grant_seconds = 30
    async with open_tab(setup.routes()) as tab:
        path = await paired(tab, setup)
        review = await tab.client.post(path + "/checks", headers=headers(3, "review"))
        assert review.json()["phase"] == "review_access"
        with time_machine.travel(datetime.now(UTC) + timedelta(seconds=31)):
            result = await tab.client.post(
                path + "/decisions",
                headers=headers(4, "choose"),
                json={**DECISION, "choice": choice},
            )
        assert result.status_code == 403
        setup.review.decide.assert_not_awaited()


@pytest.mark.parametrize("choice", ["allow", "decline"])
async def test_remembered_reports_never_extend_low_decline(choice: str) -> None:
    setup = OfflineSetup()
    setup.remember = True
    setup.grant_seconds = 30
    setup.pending_probes = 0
    async with open_tab(setup.routes()) as tab:
        path = await request_resume(tab, setup, choice)
        client = tab.client
        result = await client.post(
            path + "/unlocks",
            headers=headers(5, "resume"),
            json={"session_bound": True},
        )
        assert result.json()["phase"] == "unlock_confirmed"
        assert (result.json()["approval_expires_at"] is None) == (choice == "allow")
        checked = await client.post(
            path + "/verifications", headers=headers(6, "probe")
        )
        assert checked.json()["phase"] == "verified"
        with time_machine.travel(datetime.now(UTC) + timedelta(seconds=31)):
            assert (await client.get(path)).json()["phase"] == (
                "verified" if choice == "allow" else "approval_expired"
            )
        assert setup.review.decide.await_count == 1


async def test_session_resume_requires_explicit_choice_and_independent_probe() -> None:
    setup = OfflineSetup()
    async with open_tab(setup.routes()) as tab:
        path = await request_resume(tab, setup)
        client = tab.client
        for i, body in enumerate((
            {},
            {"duration_seconds": None},
            {"session_bound": False},
            {"session_bound": 1},
            {"session_bound": "true"},
            {"session_bound": True, "duration_seconds": 60},
            {"session_bound": True, "duration_seconds": None},
        )):
            assert (
                await client.post(
                    path + "/unlocks", headers=headers(5, f"invalid-{i}"), json=body
                )
            ).status_code == 400
        setup.resume.assert_not_awaited()
        result = await client.post(
            path + "/unlocks",
            headers=headers(5, "resume"),
            json={"session_bound": True},
        )
        assert result.json()["phase"] == "unlock_confirmed"
        assert result.json()["session_bound"] is True
        assert result.json()["unlock_expires_at"] is None
        verify = path + "/verifications"
        assert (await client.post(verify, headers=headers(6, "missing"))).json()[
            "phase"
        ] == "verification_pending"
        assert (await client.post(verify, headers=headers(7, "probe"))).json()[
            "phase"
        ] == "verified"
        setup.session_active = False
        assert (
            await client.post(path + "/finish", headers=headers(8, "finish"))
        ).is_error
        setup.resume.assert_awaited_once_with(expected_generation=GENERATION)
        setup.unlock.assert_not_awaited()


@pytest.mark.parametrize(
    ("field", "wrong"),
    [
        ("session_bound", 1),
        ("expires_at", "2030-01-01T00:00:00Z"),
        ("generation", "stale"),
        ("available", 1),
        ("locked", 0),
    ],
)
@pytest.mark.parametrize("missing", [True, False])
async def test_resume_requires_positive_session_ack(
    field: str, wrong: object, missing: bool
) -> None:
    setup = OfflineSetup()
    async with open_tab(setup.routes()) as tab:
        path = await request_resume(tab, setup)
        if missing:
            setup.resume.return_value.pop(field)
        else:
            setup.resume.return_value[field] = wrong
        result = await tab.client.post(
            path + "/unlocks",
            headers=headers(5, "resume"),
            json={"session_bound": True},
        )
        assert result.is_error
        setup.resume.assert_awaited_once()
        setup.unlock.assert_not_awaited()


async def unlocked(tab: Browser, setup: OfflineSetup) -> str:
    path = await paired(tab, setup)
    client = tab.client
    await client.post(path + "/checks", headers=headers(3, "review"))
    await client.post(path + "/decisions", headers=headers(4, "choose"), json=DECISION)
    ack = await client.post(
        path + "/unlocks", headers=headers(5, "unlock"), json={"duration_seconds": 60}
    )
    assert ack.json()["phase"] == "unlock_confirmed"
    return path


async def test_guided_status_matches_operator_without_exposing_grant(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    setup = OfflineSetup()
    async with open_tab(setup.routes()) as tab:
        await unlocked(tab, setup)
        status = await tab.client.get(STATUS)
        catalog = await tab.client.get(CONNECTIONS)
        operator = AsyncMock()
        operator.status.return_value = setup.unlock.return_value
        grant = ConnectionSummary(
            connection=setup.recipient,
            verified_host="claude-ai",
            approval=setup.approval,
            grant_id="private-grant",
        )
        operator.connections.return_value = ConnectionPage(items=(grant,))
        monkeypatch.setattr(
            "moneybin.cli.commands.mcp_remote._operator",
            lambda: (operator, Mock(cli=CLISettings())),
        )
        runner = CliRunner()
        for command, response in (("status", status), ("connections", catalog)):
            result = await asyncio.to_thread(
                runner.invoke, mcp_app, ["remote", command, "-o", "json"]
            )
            assert result.exit_code == 0
            data = json.loads(result.stdout)["data"]
            if command == "status":
                for field in ("locked", "available"):
                    assert response.json()[field] == data[field]
            else:
                assert response.json()["items"][0]["approved"] == bool(
                    data[0]["approval"]
                )
            assert "private-" not in response.text and GENERATION not in response.text


async def test_own_probe_and_current_permission_required_to_finish() -> None:
    setup = OfflineSetup()
    async with open_tab(setup.routes()) as tab:
        path = await unlocked(tab, setup)
        client = tab.client
        verify, finish = path + "/verifications", path + "/finish"
        assert (await client.post(finish, headers=headers(6, "early"))).is_error
        forged = await client.post(
            verify, headers=headers(6, "forged"), json={"verified": True}
        )
        assert forged.status_code == 400
        pending = await client.post(verify, headers=headers(6, "missing"))
        assert pending.json()["phase"] == "verification_pending"
        assert pending.json()["next_action"] == "verify"
        checked = await client.post(verify, headers=headers(7, "probe"))
        assert checked.json()["phase"] == "verified"
        assert checked.json()["next_action"] == "finish"
        assert checked.json()["verified_at"]
        assert setup.binding and setup.binding.attempt not in checked.text
        assert "private-" not in checked.text and GENERATION not in checked.text
        assert (
            await client.post(verify, headers=headers(7, "probe"))
        ).status_code == 409
        done = await client.post(finish, headers=headers(8, "finish"))
        assert done.json()["phase"] == "completed"
        assert tab.launch.outcome == "completed"
        assert setup.running and setup.approved and setup.unlock.await_count == 1
        spec = app.guided_openapi()
        for reply in (pending, checked, done):
            route = reply.request.url.path.replace(path, ROOT + "/{id}")
            operation = spec["paths"][route]["post"]
            schema = operation["responses"]["200"]["content"]["application/json"][
                "schema"
            ]
            validate(
                reply.json(),
                {"components": spec["components"], **schema},
                cls=Draft202012Validator,
            )


@pytest.mark.parametrize(
    "change",
    [
        "profile",
        "assistant",
        "attempt",
        "generation",
        "connection",
        "client",
        "stale",
        "future",
        "operation",
        "classes",
        "consent",
        "policy",
        "approval",
    ],
)
async def test_verification_rejects_unrelated_or_insufficient_evidence(
    change: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    setup = OfflineSetup()
    setup.pending_probes = 0
    async with open_tab(setup.routes()) as tab:
        path = await unlocked(tab, setup)
        assert setup.binding and setup.approval
        row = (await setup.runtime(setup.binding)).connections[0]
        probe = await setup.verify(row)
        assert probe
        if change in ("profile", "assistant", "attempt"):
            binding = replace(
                setup.binding,
                **{change: "chatgpt" if change == "assistant" else "other"},
            )
            probe = replace(probe, connection=replace(row, binding=binding))
        elif change == "generation":
            probe = replace(probe, connection=replace(row, generation="other"))
        elif change == "connection":
            probe = replace(probe, connection=replace(row, connection_id="other"))
        elif change in ("stale", "future"):
            offset = -60 if change == "stale" else 60
            probe = replace(
                probe, observed_at=datetime.now(UTC) + timedelta(seconds=offset)
            )
        elif change == "consent":
            probe = replace(probe, standing_consent=False)
        elif change == "approval":
            probe = replace(probe, approval=None)
        else:
            update = {
                "client": {
                    "connection": setup.recipient.model_copy(
                        update={"client_id": "other"}
                    )
                },
                "operation": {"operations": frozenset({"sql_query.read"})},
                "classes": {"classes": frozenset({DataClass.AGGREGATE})},
                "policy": {"policy_version": "old"},
            }[change]
            probe = replace(probe, approval=setup.approval.model_copy(update=update))
        monkeypatch.setattr(setup, "verify", AsyncMock(return_value=probe))
        response = await tab.client.post(
            path + "/verifications", headers=headers(6, "probe")
        )
        assert response.json()["phase"] == "verification_pending"
        assert response.json()["verified_at"] is None
        assert (
            await tab.client.post(path + "/finish", headers=headers(7, "finish"))
        ).is_error
        assert tab.launch.outcome is None


@pytest.mark.parametrize(
    "change", ["expiry", "owner", "lease", "permission", "configuration", "recipient"]
)
async def test_finish_rechecks_authority_without_unlocking_again(change: str) -> None:
    setup = OfflineSetup()
    setup.pending_probes = 0
    async with open_tab(setup.routes()) as tab:
        path = await unlocked(tab, setup)
        checked = await tab.client.post(
            path + "/verifications", headers=headers(6, "verify")
        )
        assert checked.json()["phase"] == "verified"
        if change == "owner":
            setup.running = False
        elif change == "lease":
            setup.unlock.return_value["expires_at"] = (
                datetime.now(UTC) + timedelta(seconds=30)
            ).isoformat()
        elif change == "permission":
            setup.standing = False
        elif change == "configuration":
            setup.config_revision = "changed"
        elif change == "recipient":
            setup.recipient = setup.recipient.model_copy(update={"client_id": "other"})
            assert setup.approval
            setup.approval = setup.approval.model_copy(
                update={"connection": setup.recipient}
            )
        now = datetime.now(UTC) + timedelta(seconds=61 if change == "expiry" else 0)
        with time_machine.travel(now):
            if change == "expiry":
                stale = await tab.client.get(path)
                assert stale.json()["phase"] == "unlock_expired"
                assert stale.json()["verified_at"] is None
            result = await tab.client.post(
                path + "/finish", headers=headers(7, "finish")
            )
            assert result.is_error or result.json()["phase"] in (
                "unlock_expired",
                "verification_pending",
            )
        assert tab.launch.outcome != "completed"
        assert setup.approved and setup.unlock.await_count == 1


@pytest.mark.parametrize("grant_first", [True, False])
async def test_expiration_revises_once_and_allows_cancel(grant_first: bool) -> None:
    setup = OfflineSetup()
    setup.pending_probes = 0
    if grant_first:
        setup.grant_seconds = 30
    async with open_tab(setup.routes()) as tab:
        path = await unlocked(tab, setup)
        checked = await tab.client.post(
            path + "/verifications", headers=headers(6, "verify")
        )
        assert checked.json()["phase"] == "verified"
        with time_machine.travel(
            datetime.now(UTC) + timedelta(seconds=31 if grant_first else 61)
        ):
            expired = await tab.client.get(path)
            assert expired.json()["phase"] == (
                "approval_expired" if grant_first else "unlock_expired"
            )
            assert expired.json()["verified_at"] is None
            assert expired.headers["etag"] == '"8"'
            catalog = (await tab.client.get(CONNECTIONS)).json()["items"]
            assert catalog[0]["expired"] == grant_first
            assert catalog[0]["approved"] != grant_first
            assert (await tab.client.get(path)).json() == expired.json()
            assert (
                await tab.client.delete(path, headers={"If-Match": '"8"'})
            ).status_code == 204
        assert setup.unlock.await_count == 1


async def test_owner_exit_during_verification_leaves_other_work_intact() -> None:
    started = asyncio.Event()

    class Paused(OfflineSetup):
        async def verify(self, current: ObservedConnection) -> None:
            started.set()
            await asyncio.Event().wait()

    setup = Paused()
    other = OfflineSetup()
    async with (
        open_tab(setup.routes()) as tab,
        open_tab(other.routes()) as second,
        asyncio.timeout(5),
    ):
        path = await unlocked(tab, setup)
        independent = await paired(second, other)
        request = asyncio.create_task(
            tab.client.post(path + "/verifications", headers=headers(6, "verify"))
        )
        await started.wait()
        tab.launch.close("cancelled")
        assert (await request).status_code == 410
        assert tab.launch.cleanup
        await tab.launch.cleanup
        assert setup.pair and setup.cancelled == [setup.pair[:2]]
        assert setup.approved and setup.running
        assert (await second.client.get(independent)).json()[
            "phase"
        ] == "pairing_pending"
        assert not other.cancelled


async def test_interrupted_setup_reopens_only_exact_journal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    profile = tmp_path / "profiles" / "example"
    profile.mkdir(parents=True, mode=0o700)
    (profile / "config.yaml").write_text("{}")
    bootstrap = ProfileBootstrap(
        profile_id="example",
        resource_url=URL,
        identity_issuer="https://identity.example.invalid",
        state_dir=tmp_path / "state",
    )
    journal = bootstrap.state_dir / "identity-data" / "setup-journal.json"

    class Interrupted(OfflineSetup):
        async def prepare(self, binding: ConnectionAttempt) -> None:
            with create_identity_setup(
                bootstrap=bootstrap,
                owner_id="00000000-0000-4000-8000-000000000001",
                client_id="00000000-0000-4000-8000-000000000002",
            ):
                await super().prepare(binding)
                raise OSError("lost reply")

        async def inspect(self, binding: ConnectionAttempt) -> connection.Preflight:
            if journal.exists():
                expected = bootstrap.model_copy(update={"resource_url": self.address})
                with resume_identity_setup(bootstrap=expected):
                    return await super().inspect(binding)
            return await super().inspect(binding)

        async def publish(self, binding: ConnectionAttempt, address: str) -> None:
            await super().publish(binding, address)
            raise OSError("lost reply")

    setup = Interrupted()
    async with open_tab(setup.routes()) as tab:
        path = (await tab.create(mode="live")).headers["location"]
        await tab.client.post(path + "/checks", headers=CHECK)
        lost = await tab.client.post(path + "/preparations", headers=FINISH)
        assert lost.status_code == 503 and setup.identity
        original = journal.read_bytes()
        assert setup.binding and setup.binding.attempt.encode() not in original
        first = setup.binding
        old_proof = tab.client.headers["X-MoneyBin-Proof"]
        tab.launch.close("cancelled")
    async with open_tab(setup.routes()) as tab:
        assert (
            await tab.client.get(path, headers={"X-MoneyBin-Proof": old_proof})
        ).status_code == 401
        path = (await tab.create(mode="live")).headers["location"]
        setup.address = "https://other.example.invalid/mcp"
        assert (
            await tab.client.post(path + "/checks", headers=CHECK)
        ).status_code == 503
        setup.address = URL
        current = await tab.client.post(path + "/checks", headers=headers(1, "retry"))
        assert current.json()["phase"] == "waiting_for_passkey"
        assert setup.binding != first
        setup.enrolled = True
        review = await tab.client.post(path + "/checks", headers=headers(2, "enrolled"))
        assert review.json()["phase"] == "review_publication"
        lost = await tab.client.post(
            path + "/publication-requests",
            headers=headers(3, "publish"),
            json={"profile": "example", "address": URL},
        )
        assert lost.status_code == 503 and setup.published
        tab.launch.close("expired")
    async with open_tab(setup.routes()) as tab:
        path = (await tab.create(mode="live")).headers["location"]
        fresh = await tab.client.post(path + "/checks", headers=CHECK)
        assert fresh.json()["phase"] == "waiting_for_runtime"
        assert fresh.json()["preflight"]["published"]
        assert setup.calls.count("prepare") == setup.calls.count("publish") == 1
        assert journal.read_bytes() == original and old_proof.encode() not in original
        assert not setup.approved and not setup.pair
        setup.unlock.assert_not_awaited()


@pytest.mark.parametrize(
    "change", ["revoked", "expired", "missing", "unapproved", "replaced"]
)
async def test_unlock_requires_the_same_active_approval(
    change: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    setup = OfflineSetup()
    async with open_tab(setup.routes()) as tab:
        path = await paired(tab, setup)
        client = tab.client
        await client.post(path + "/checks", headers=headers(3, "review"))
        decided = await client.post(
            path + "/decisions", headers=headers(4, "choose"), json=DECISION
        )
        assert decided.json()["phase"] == "review_unlock"
        assert setup.binding and setup.approved
        runtime = await setup.runtime(setup.binding)
        paired_row = runtime.connections[0]
        rows = {
            "revoked": (replace(paired_row, revoked=True),),
            "expired": (replace(paired_row, expired=True),),
            "missing": (),
            "unapproved": (replace(paired_row, approved=False),),
            "replaced": (replace(paired_row, connection_id="replacement"),),
        }[change]
        other = replace(paired_row, binding=replace(setup.binding, attempt="other"))
        monkeypatch.setattr(
            setup,
            "runtime",
            AsyncMock(return_value=replace(runtime, connections=(*rows, other))),
        )
        response = await client.post(
            path + "/unlocks",
            headers=headers(5, "unlock"),
            json={"duration_seconds": 60},
        )
        assert response.status_code == 403
        setup.unlock.assert_not_awaited()
        assert tab.launch.outcome == "blocked"


@pytest.mark.parametrize(
    "mismatch",
    [
        "recipient",
        "review_expires_at",
        "expires_at",
        "missing_decline",
        "decline_expires_at",
        "classes",
    ],
)
async def test_unverified_terms_never_reach_the_browser(mismatch: str) -> None:
    setup = OfflineSetup()

    def changed_terms() -> ReviewTerms:
        terms = setup.review.review.return_value
        if mismatch == "missing_decline":
            return replace(terms, expires_at=None)
        if mismatch == "classes":
            return replace(
                terms,
                expires_at=None,
                decline_expires_at=terms.expires_at,
                classes=(DataClass.AGGREGATE,),
            )
        if mismatch == "recipient":
            return replace(terms, recipient="ChatGPT")
        return replace(terms, **{mismatch: datetime.now(UTC)})

    setup.review.review.side_effect = changed_terms
    async with open_tab(setup.routes()) as tab:
        path = await paired(tab, setup)
        page = await tab.client.post(path + "/checks", headers=headers(3, "review"))
        assert page.status_code == 403 and "terms" not in page.json()
        assert "review-token" not in page.text
        setup.review.close.assert_called_once()
        setup.review.decide.assert_not_awaited()
        assert (await tab.client.get(path)).status_code == 410


@pytest.mark.parametrize(
    "reason", ["wrong_host", "cancel", "expired", "stale", "changed", "timeout"]
)
async def test_unavailable_review_requires_fresh_attempt(
    reason: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    setup = OfflineSetup()
    async with open_tab(setup.routes()) as tab:
        path = await paired(tab, setup)
        if reason == "wrong_host":
            setup.review.review.side_effect = ReviewUnavailableError
        page = await tab.client.post(path + "/checks", headers=headers(3, "review"))
        if reason == "wrong_host":
            assert "terms" not in page.json() and page.status_code == 403
        elif reason == "cancel":
            assert (
                await tab.client.delete(path, headers=headers(4, "cancel"))
            ).status_code == 204
        else:
            if reason == "expired":
                setup.review.decide.side_effect = ReviewUnavailableError
            if reason == "timeout":
                monkeypatch.setattr("moneybin.setup_http.sessions._CHECK_SECONDS", 0.02)
                setup.review.decide.side_effect = stalled
            if reason == "changed":
                setup.generation = "b" * 32
            body = DECISION | {"revision": "old"} if reason == "stale" else DECISION
            denied = await tab.client.post(
                path + "/decisions", headers=headers(4, "choose"), json=body
            )
            assert denied.json()["next_action"] == "restart_setup"
        if reason in ("expired", "timeout"):
            setup.review.decide.assert_awaited_once()
        else:
            setup.review.decide.assert_not_awaited()
        setup.review.close.assert_called()
        assert (await tab.client.get(path)).status_code == 410
        setup.unlock.assert_not_awaited()


@pytest.mark.parametrize("standing", [False, True])
async def test_uncertain_decision_only_permits_inspection(standing: bool) -> None:
    class WithHistory(OfflineSetup):
        async def runtime(self, binding: ConnectionAttempt) -> ConnectionEvidence:
            observed = await super().runtime(binding)
            current = observed.connections[0]
            return replace(
                observed,
                connections=(
                    replace(current, connection_id="old", expired=True),
                    current,
                    replace(current, connection_id="revoked", revoked=True),
                ),
            )

    setup = WithHistory()
    setup.review.decide.side_effect = DecisionUnconfirmedError
    setup.review.inspect_decision.return_value = DecisionStatus(True, standing)
    async with open_tab(setup.routes()) as tab:
        path = await paired(tab, setup)
        client = tab.client
        await client.post(path + "/checks", headers=headers(3, "review"))
        response = await client.post(
            path + "/decisions", headers=headers(4, "choose"), json=DECISION
        )
        assert response.json()["phase"] == "decision_unconfirmed"
        assert (await client.get(path)).json() == response.json()
        setup.review.inspect_decision.assert_not_awaited()
        before = (await client.get(CONNECTIONS)).json()["items"]
        assert not before[1]["approved"]
        cursor = (await client.get(CONNECTIONS, params={"limit": 1})).json()[
            "next_cursor"
        ]
        assert cursor == before[0]["id"]
        observations = setup.calls.count("runtime")
        checked = await client.post(
            path + "/checks", headers=headers(5, "inspect-state")
        )
        assert checked.json()["decision_status"] == {
            "connection_approved": True,
            "standing_consent": standing,
        }
        assert checked.json()["phase"] == "decision_unconfirmed"
        setup.review.inspect_decision.assert_awaited_once()
        catalog = await client.get(CONNECTIONS)
        assert catalog.headers["etag"] == checked.headers["etag"]
        assert (
            await client.get(CONNECTIONS, params={"after": cursor})
        ).status_code == 404
        after = catalog.json()["items"]
        before_ids = {row.pop("id") for row in before}
        after_ids = {row.pop("id") for row in after}
        assert before_ids.isdisjoint(after_ids)
        assert after == [before[0], before[1] | {"approved": True}, before[2]]
        assert setup.calls.count("runtime") == observations
        for action, body in (
            ("decisions", DECISION),
            ("unlocks", {"duration_seconds": 60}),
        ):
            assert (
                await client.post(
                    path + "/" + action, headers=headers(6, action), json=body
                )
            ).status_code == 403
        setup.review.decide.assert_awaited_once()
        setup.unlock.assert_not_awaited()
        assert (
            await client.delete(path, headers=headers(6, "cancel"))
        ).status_code == 204
        setup.review.close.assert_called()


async def stalled(*args: object, **kwargs: object) -> None:
    await asyncio.Event().wait()


@pytest.mark.parametrize(
    "failure", ["changed", "cap", "lost", "generation", "locked", "expired", "timeout"]
)
async def test_unlock_never_infers_success_or_renews(
    failure: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    setup = OfflineSetup()
    async with open_tab(setup.routes()) as tab:
        path = await paired(tab, setup)
        client = tab.client
        await client.post(path + "/checks", headers=headers(3, "review"))
        await client.post(
            path + "/decisions", headers=headers(4, "choose"), json=DECISION
        )
        if failure == "changed":
            setup.generation = "b" * 32
        elif failure == "cap":
            setup.cap = 30
        elif failure == "lost":
            setup.unlock.side_effect = OSError("private")
        elif failure == "timeout":
            monkeypatch.setattr("moneybin.setup_http.sessions._CHECK_SECONDS", 0.02)
            setup.unlock.side_effect = stalled
        else:
            setup.unlock.return_value.update(
                {
                    "generation": {"generation": "b" * 32},
                    "locked": {"locked": True},
                    "expired": {"expires_at": datetime.now(UTC).isoformat()},
                }[failure]
            )
        for key in ("unlock", "repeat"):
            result = await client.post(
                path + "/unlocks",
                headers=headers(5, key),
                json={"duration_seconds": 60},
            )
            assert result.is_error and "private" not in result.text
        assert setup.unlock.await_count == int(failure not in ("changed", "cap"))
        assert tab.launch.outcome == "blocked"


@pytest.mark.parametrize("assistant", ["claude", "chatgpt"])
async def test_preflight_gates_preparation_and_rechecks_passkey(assistant: str) -> None:
    setup = OfflineSetup()
    setup.profile = "blocked"
    async with open_tab(setup.routes()) as tab:
        client = tab.client
        path = (await tab.create(mode="live", assistant=assistant)).headers["location"]
        blocked = await client.post(path + "/checks", headers=CHECK)
        assert setup.calls == ["inspect"]
        assert blocked.json()["phase"] == "blocked"
        assert blocked.json()["preflight"]["profile"] == "blocked"
        assert blocked.json()["launch_context"] == "cli"
        assert (
            await client.post(path + "/preparations", headers=FINISH)
        ).status_code == 403
        assert (await client.get(path)).json() == blocked.json()
        setup.profile = "pass"
        again = await client.post(path + "/checks", headers=headers(2, "again"))
        assert again.json()["phase"] == "prepare_identity"
        prepared = await client.post(path + "/preparations", headers=headers(3, "prep"))
        assert prepared.status_code == 202 and prepared.headers["location"] == path
        assert prepared.json()["phase"] == "waiting_for_passkey"
        assert prepared.json()["preflight"]["identity"]
        assert not prepared.json()["preflight"]["passkey"]
        assert not setup.owned
        setup.enrolled = True
        review = await client.post(path + "/checks", headers=headers(4, "passkey"))
        assert review.json()["phase"] == "review_publication"
        assert setup.calls.count("prepare") == 1 and not setup.published


async def test_unknown_prerequisite_and_stale_publication_do_not_publish() -> None:
    setup = OfflineSetup()
    setup.identity = setup.enrolled = True
    setup.profile = "unknown"
    async with open_tab(setup.routes()) as tab:
        client = tab.client
        path = (await tab.create(mode="live")).headers["location"]
        unknown = await client.post(path + "/checks", headers=CHECK)
        assert unknown.json()["preflight"]["profile"] == "unknown"
        assert unknown.json()["phase"] == "blocked"
        setup.profile = "pass"
        review = await client.post(path + "/checks", headers=FINISH)
        assert review.json()["phase"] == "review_publication"
        assert setup.config_revision not in review.text
        url = path + "/publication-requests"
        intent = {"profile": "example", "address": URL}
        for index, change in enumerate(({"profile": "other"}, {"address": URL + "/"})):
            denied = await client.post(
                url, headers=headers(3, str(index)), json=intent | change
            )
            assert denied.status_code == 403
        stale = await client.post(url, headers=headers(2, "stale"), json=intent)
        assert stale.status_code == 412
        setup.config_revision = "changed"
        changed = await client.post(url, headers=headers(3, "changed"), json=intent)
        assert changed.status_code == 412
        assert "publish" not in setup.calls and "prepare" not in setup.calls
        assert not setup.owned


@pytest.mark.parametrize("close", ["cancel", "expire", "owner"])
async def test_publication_releases_ownership_before_runtime_and_pairing(
    close: str,
) -> None:
    setup = OfflineSetup()
    setup.identity = setup.enrolled = True
    async with open_tab(setup.routes()) as tab:
        client = tab.client
        path = (await tab.create(mode="live")).headers["location"]
        review = await client.post(path + "/checks", headers=CHECK)
        assert review.json()["phase"] == "review_publication"
        assert (await client.get("/handoff")).status_code != 200
        url = path + "/publication-requests"
        intent = {"profile": "example", "address": URL}
        published = await client.post(url, headers=FINISH, json=intent)
        assert published.status_code == 202 and published.headers["location"] == path
        assert published.json()["phase"] == "waiting_for_runtime"
        assert (
            await client.post(url, headers=FINISH, json=intent)
        ).json() == published.json()
        assert setup.calls.count("publish") == 1 and not setup.owned
        waiting = await client.post(path + "/checks", headers=headers(3, "wait"))
        assert waiting.json()["phase"] == "waiting_for_runtime"
        setup.running = True
        ready = await client.post(path + "/checks", headers=headers(4, "run"))
        assert ready.json()["phase"] == "ready_to_pair"
        assert setup.binding and setup.binding.attempt not in ready.text
        assert GENERATION not in ready.text and "private" not in ready.text
        handoff = await client.get(
            "/handoff", headers={"Sec-Fetch-Site": "same-origin"}
        )
        assert handoff.status_code == 200 and PROOF not in handoff.text
        assert handoff.headers["referrer-policy"] == "strict-origin"
        target = URL.removesuffix("/mcp") + "/setup/pair"
        assert f"form-action {target};" in handoff.headers["content-security-policy"]
        assert "access-control-allow-origin" not in handoff.headers
        main = await client.get("/")
        assert "form-action 'none'" in main.headers["content-security-policy"]
        assert main.headers["referrer-policy"] == "no-referrer"
        assert setup.pair is None
        start = path + "/pairings"
        key = headers(5, "pair")
        pair = await client.post(start, headers=key)
        assert pair.json() == {"proof": PROOF}
        assert setup.pair == (
            setup.binding.attempt,
            GENERATION,
            "http://127.0.0.1:41200",
        )
        for duplicate in (key, headers(6, "other")):
            denied = await client.post(start, headers=duplicate)
            assert denied.is_error and PROOF not in denied.text
        assert setup.calls.count("pair") == 1
        progress = await client.post(path + "/checks", headers=headers(6, "progress"))
        assert progress.json()["phase"] == "pairing_pending"
        assert PROOF not in progress.text and "private" not in progress.text
        assert (
            await client.post(path + "/finish", headers=headers(7, "finish"))
        ).status_code == 403
        spec = app.guided_openapi()
        for reply in (published, ready, pair, progress):
            route = reply.request.url.path.replace(path, ROOT + "/{id}")
            operation = spec["paths"][route]["post"]
            schema = operation["responses"][str(reply.status_code)]["content"][
                "application/json"
            ]["schema"]
            validate(
                reply.json(),
                {"components": spec["components"], **schema},
                cls=Draft202012Validator,
            )
        tab.now = 599
        assert (await client.get(path)).json() == progress.json()
        if close == "cancel":
            assert (
                await client.delete(path, headers=headers(7, "cancel"))
            ).status_code == 204
        elif close == "expire":
            tab.now = 600
            assert (await client.get(path)).status_code == 410
        else:
            tab.launch.close("cancelled")
        await asyncio.sleep(0)
        assert setup.cancelled == [(setup.binding.attempt, GENERATION)]


async def test_changed_worker_does_not_start_or_cancel_pairing() -> None:
    setup = OfflineSetup()
    setup.identity = setup.enrolled = setup.published = setup.running = True
    async with open_tab(setup.routes()) as tab:
        client = tab.client
        path = (await tab.create(mode="live")).headers["location"]
        ready = await client.post(path + "/checks", headers=CHECK)
        assert ready.json()["phase"] == "ready_to_pair"
        setup.generation = "b" * 32
        response = await client.post(path + "/pairings", headers=FINISH)
        assert response.status_code == 412 and setup.pair is None
        assert (await client.delete(path, headers=FINISH)).status_code == 204
        await asyncio.sleep(0)
        assert setup.cancelled == []


async def test_ambiguous_pairing_recheck_abandons_the_attempt() -> None:
    setup = OfflineSetup()
    setup.identity = setup.enrolled = setup.published = setup.running = True
    async with open_tab(setup.routes()) as tab:
        client = tab.client
        path = (await tab.create(mode="live")).headers["location"]
        ready = await client.post(path + "/checks", headers=CHECK)
        assert ready.json()["phase"] == "ready_to_pair"
        setup.ambiguous = True
        denied = await client.post(path + "/pairings", headers=FINISH)
        setup.ambiguous = False
        retry = await client.post(path + "/pairings", headers=headers(2, "retry"))
        assert retry.status_code == 410
        assert (
            denied.status_code == 403
            and denied.json()["next_action"] == "restart_setup"
        )
        assert (await client.get(path)).status_code == 410
        assert setup.pair is None and not setup.cancelled


async def test_interrupted_pairing_cancels_only_the_started_attempt() -> None:
    issued = asyncio.Event()

    class Paused(OfflineSetup):
        async def begin_pairing(
            self, *, attempt: str, generation: str, origin: str
        ) -> str:
            issued.set()
            await asyncio.Event().wait()
            return PROOF

    setup = Paused()
    setup.identity = setup.enrolled = setup.published = setup.running = True
    async with open_tab(setup.routes()) as tab, asyncio.timeout(5):
        client = tab.client
        path = (await tab.create(mode="live")).headers["location"]
        await client.post(path + "/checks", headers=CHECK)
        task = asyncio.create_task(client.post(path + "/pairings", headers=FINISH))
        await issued.wait()
        busy = await client.post(path + "/pairings", headers=FINISH)
        assert busy.status_code == 409 and PROOF not in busy.text
        assert (await client.delete(path, headers=FINISH)).status_code == 204
        discarded = await task
        assert discarded.status_code == 410 and PROOF not in discarded.text
        assert setup.binding and setup.cancelled == [
            (setup.binding.attempt, GENERATION)
        ]


async def test_ambiguous_progress_requires_fresh_attempt() -> None:
    setup = OfflineSetup()
    setup.identity = setup.enrolled = setup.published = setup.running = True
    async with open_tab(setup.routes()) as tab:
        client = tab.client
        path = (await tab.create(mode="live")).headers["location"]
        await client.post(path + "/checks", headers=CHECK)
        assert (
            await client.post(path + "/pairings", headers=FINISH)
        ).status_code == 200
        setup.ambiguous = True
        progress = await client.post(path + "/checks", headers=headers(3, "progress"))
        assert progress.json()["phase"] == "ambiguous"
        assert progress.json()["next_action"] == "restart_setup"
        await asyncio.sleep(0)
        assert setup.binding and setup.cancelled == [
            (setup.binding.attempt, GENERATION)
        ]
        setup.ambiguous = False
        assert (
            await client.post(path + "/checks", headers=headers(4, "again"))
        ).status_code == 403
        assert (
            await client.delete(path, headers=headers(4, "cancel"))
        ).status_code == 204
        await asyncio.sleep(0)
        assert len(setup.cancelled) == 1


@pytest.mark.parametrize("stop", ["cancel", "expire", "timeout"])
async def test_interruption_during_recheck_cannot_publish(
    stop: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    entered, released = asyncio.Event(), asyncio.Event()

    class SlowRecheck(OfflineSetup):
        async def inspect(self, binding: ConnectionAttempt) -> connection.Preflight:
            current = await super().inspect(binding)
            if self.owned and not entered.is_set():
                entered.set()
                if stop == "expire":
                    tab.now = 600
                else:
                    try:
                        await asyncio.Event().wait()
                    except asyncio.CancelledError:
                        pass
                released.set()
            return current

    setup = SlowRecheck()
    setup.identity = setup.enrolled = True
    async with open_tab(setup.routes()) as tab, asyncio.timeout(5):
        client = tab.client
        path = (await tab.create(mode="live")).headers["location"]
        await client.post(path + "/checks", headers=CHECK)
        if stop == "timeout":
            monkeypatch.setattr("moneybin.setup_http.sessions._CHECK_SECONDS", 0.01)
        post = asyncio.create_task(
            client.post(
                path + "/publication-requests",
                headers=FINISH,
                json={"profile": "example", "address": URL},
            )
        )
        await entered.wait()
        if stop == "cancel":
            assert (await client.delete(path, headers=FINISH)).status_code == 204
        assert (await post).status_code == (503 if stop == "timeout" else 410)
        await released.wait()
        assert not setup.owned and not setup.published


@pytest.mark.parametrize("mode", ["local", "snapshot"])
@pytest.mark.parametrize("injected", [False, True])
async def test_guidance_unavailable_for_local_sessions(
    mode: str, injected: bool
) -> None:
    setup = OfflineSetup()
    routes = (
        setup.routes()
        if injected
        else app.setup_routes(profile="example", launch_context="cli")
    )
    async with open_tab(routes) as tab:
        path = (await tab.create(mode=mode)).headers["location"]
        for action, body in {
            "preparations": None,
            "publication-requests": {"profile": "example", "address": URL},
            "pairings": None,
            "decisions": DECISION,
            "unlocks": {"duration_seconds": 60},
            "verifications": None,
        }.items():
            response = await tab.client.post(
                path + "/" + action, headers=headers(1, action), json=body
            )
            assert response.status_code == (403 if injected else 404)
        for asset in ("/handoff", "/handoff.js"):
            response = await tab.client.get(
                asset, headers={"Sec-Fetch-Site": "same-origin"}
            )
            assert response.status_code == 404
        assert not setup.calls


@pytest.mark.parametrize("timeout", [False, True])
async def test_lost_pairing_reply_abandons_attempt(
    timeout: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    class LostReply(OfflineSetup):
        async def begin_pairing(
            self, *, attempt: str, generation: str, origin: str
        ) -> str:
            if timeout:
                await asyncio.Event().wait()
            raise OSError("private")

    setup = LostReply()
    setup.identity = setup.enrolled = setup.published = setup.running = True
    async with open_tab(setup.routes()) as tab, asyncio.timeout(5):
        path = (await tab.create(mode="live")).headers["location"]
        await tab.client.post(path + "/checks", headers=CHECK)
        monkeypatch.setattr("moneybin.setup_http.sessions._CHECK_SECONDS", 0.01)
        reply = await tab.client.post(path + "/pairings", headers=FINISH)
        assert reply.json()["next_action"] == "restart_setup"
        assert "private" not in reply.text and PROOF not in reply.text
        assert tab.launch.outcome == "blocked"
        assert (await tab.client.get(path)).status_code == 410
        assert setup.binding and setup.cancelled == [
            (setup.binding.attempt, GENERATION)
        ]


async def test_configured_review_never_verifies_old_report_permission() -> None:
    from moneybin.services.remote_access.models import (
        REPORT_CLASSES,
        REPORT_OPERATIONS,
        REPORT_PURPOSE,
    )

    setup = OfflineSetup()
    setup.financial = setup.remember = True
    setup.pending_probes = 0
    routes = app.setup_routes(
        profile="example", launch_context="cli", guided_setup=setup, configured=True
    )
    spec = app.guided_openapi(configured=True)
    async with open_tab(routes) as tab:
        path = await unlocked(tab, setup)
        for action in ("preparations", "publication-requests"):
            assert ROOT + "/{id}/" + action not in spec["paths"]
            result = await tab.client.post(
                path + "/" + action, headers=headers(6, action)
            )
            assert result.status_code == 404
        assert (
            setup.approval and "taxonomy.category.present" in setup.approval.operations
        )
        setup.approval = setup.approval.model_copy(
            update={
                "operations": frozenset(REPORT_OPERATIONS),
                "classes": frozenset(REPORT_CLASSES),
                "purpose": REPORT_PURPOSE,
            }
        )
        result = await tab.client.post(
            path + "/verifications", headers=headers(6, "old")
        )
        assert result.json()["phase"] == "verification_pending"
        assert (
            await tab.client.post(path + "/finish", headers=headers(7, "finish"))
        ).is_error
        assert setup.review.decide.await_count == 1
