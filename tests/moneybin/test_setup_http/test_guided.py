"""Offline provider observations behind the authenticated setup browser."""

import asyncio
from collections.abc import Generator
from contextlib import contextmanager

import pytest
from jsonschema import Draft202012Validator, validate
from starlette.routing import Route

from moneybin.services.assistant_setup import connection
from moneybin.services.assistant_setup.connection import (
    ConnectionAttempt,
    ConnectionEvidence,
    ObservedConnection,
)
from moneybin.setup_http import app
from tests.moneybin.test_setup_http.test_sessions import CHECK, FINISH, ROOT, open_tab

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
            ObservedConnection(binding, self.generation, f"private-{i}")
            for i in range(2 if self.ambiguous else 1)
        )
        return ConnectionEvidence(
            binding, self.generation, self.running, True, rows, URL
        )

    async def begin_pairing(self, *, attempt: str, generation: str, origin: str) -> str:
        self.calls.append("pair")
        self.pair = attempt, generation, origin
        return PROOF

    async def cancel_pairing(self, *, attempt: str, generation: str) -> None:
        self.cancelled.append((attempt, generation))

    def routes(self) -> list[Route]:
        return app.setup_routes(
            profile="example", launch_context="cli", guided_setup=self
        )


def headers(revision: int, key: str) -> dict[str, str]:
    return {"If-Match": f'"{revision}"', "Idempotency-Key": key}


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
        for action in ("preparations", "publication-requests", "pairings"):
            body = (
                {"profile": "example", "address": URL}
                if action == "publication-requests"
                else None
            )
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
