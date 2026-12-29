"""Offline provider observations behind the authenticated setup browser."""

import asyncio
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, Mock

import pytest
from jsonschema import Draft202012Validator, validate
from starlette.routing import Route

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
                binding, self.generation, f"private-{i}", approved=self.approved
            )
            for i in range(2 if self.ambiguous else 1)
        )
        return ConnectionEvidence(
            binding, self.generation, self.running, True, rows, URL
        )

    async def approve(self, *, attempt: str, revision: str, choice: str) -> None:
        self.approved = True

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
            expires_at=datetime.now(UTC) + timedelta(hours=1),
            review_expires_at=expires_at,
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


@pytest.mark.parametrize("mismatch", ["recipient", "review_expires_at", "expires_at"])
async def test_unverified_terms_never_reach_the_browser(mismatch: str) -> None:
    setup = OfflineSetup()

    def changed_terms() -> ReviewTerms:
        terms = setup.review.review.return_value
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
