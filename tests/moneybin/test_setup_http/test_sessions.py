"""Synthetic setup workflows behind the real launch admission checks."""

import asyncio
import json
from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path

import httpx
import pytest
from jsonschema import Draft202012Validator, validate
from starlette.routing import Route

from moneybin.services.assistant_setup.connection import (
    ConnectionAttempt,
    ConnectionEvidence,
    ObservedConnection,
)
from moneybin.setup_http import app
from moneybin.setup_http.security import SetupLaunch
from moneybin.utils.user_config import generate_profile_config

ROOT = "/api/v1/admin/setup-sessions"
CHOICE = {"assistant": "claude", "mode": "local"}
CREATE = {"Idempotency-Key": "start"}
CHECK = {"Idempotency-Key": "inspect", "If-Match": '"1"'}
FINISH = {"Idempotency-Key": "done", "If-Match": '"2"'}
CONTRACT = Path("docs/reference/localhost-setup.openapi.json")
STATUS = "/api/v1/remote-access/status"
CONNECTIONS = "/api/v1/connections"


@dataclass
class Browser:
    """A synthetic launch with a controllable clock."""

    launch: SetupLaunch
    client: httpx.AsyncClient
    now: float = 0

    async def create(self, **selection: str) -> httpx.Response:
        response = await self.client.post(
            ROOT, headers=CREATE, json={**CHOICE, **selection}
        )
        assert response.status_code == 201
        assert response.headers["location"] == f"{ROOT}/{response.json()['id']}"
        assert response.headers["etag"] == '"1"'
        return response


@asynccontextmanager
async def open_tab(routes: list[Route]) -> AsyncGenerator[Browser, None]:
    tab: Browser | None = None
    launch = SetupLaunch(41200, clock=lambda: tab.now if tab else 0)
    origin, fragment = launch.url.split("/#")
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=launch.app(routes)),
        base_url=origin,
        headers={"Origin": origin},
    ) as client:
        tab = Browser(launch, client)
        exchange = await client.post(
            "/bootstrap", headers={"X-MoneyBin-Launch": fragment}
        )
        client.headers["X-MoneyBin-Proof"] = exchange.json()["proof"]
        yield tab


@pytest.fixture
def routes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> list[Route]:
    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    monkeypatch.setenv("MONEYBIN_PROFILE", "other")
    generate_profile_config(tmp_path / "profiles" / "test-profile", "test-profile")
    return app.setup_routes(profile="Test Profile", launch_context="harness")


@pytest.fixture
async def tab(routes: list[Route]) -> AsyncIterator[Browser]:
    async with open_tab(routes) as browser:
        yield browser


async def test_profile_visible_only_to_authenticated_tab(tab: Browser) -> None:
    assert "test-profile" not in (await tab.client.get("/")).text
    response = await tab.client.get("/context")
    assert response.status_code == 200
    assert response.json() == {"profile": "test-profile", "launch_context": "harness"}
    assert (await tab.client.get("/context?profile=other")).status_code == 400
    del tab.client.headers["X-MoneyBin-Proof"]
    assert (await tab.client.get("/context")).status_code == 401


async def test_live_creation_and_polling_do_not_check_or_extend_idle() -> None:
    async def unexpected_check(binding: ConnectionAttempt) -> ConnectionEvidence:
        pytest.fail("Only explicit checks may inspect connection evidence")

    routes = app.setup_routes(
        profile="Example", launch_context="cli", connection_check=unexpected_check
    )
    async with open_tab(routes) as tab:
        created = await tab.create(mode="live")
        location = created.headers["location"]
        assert created.json()["phase"] == "pending"
        tab.now = 599
        assert (await tab.client.get(location)).json() == created.json()
        for path in (STATUS, CONNECTIONS):
            assert (await tab.client.get(path)).status_code == 404
        tab.now = 600
        assert (await tab.client.get(location)).status_code == 410


@pytest.mark.parametrize("assistant", ["claude", "chatgpt"])
async def test_only_explicit_checks_replace_private_evidence(assistant: str) -> None:
    calls: list[ConnectionAttempt] = []

    async def inspect(binding: ConnectionAttempt) -> ConnectionEvidence:
        calls.append(binding)
        rows = tuple(
            ObservedConnection(binding, "private-generation", f"raw-{i}", expired=i > 0)
            for i in range(6)
        )
        return ConnectionEvidence(binding, "private-generation", True, True, rows)

    routes = app.setup_routes(
        profile="Test Profile", launch_context="harness", connection_check=inspect
    )
    async with open_tab(routes) as tab:
        created = await tab.create(mode="live", assistant=assistant)
        location = created.headers["location"]
        client = tab.client
        checked = await client.post(location + "/checks", headers=CHECK)
        assert checked.status_code == 200 and checked.headers["etag"] == '"2"'
        assert checked.json()["phase"] == "connection_observed"
        (binding,) = calls
        assert binding.profile == "test-profile" and binding.assistant == assistant
        assert binding.launch_context == "harness"
        assert (
            await client.post(location + "/finish", headers=FINISH)
        ).status_code == 403
        tab.now = 599
        status = await client.get(STATUS)
        assert status.json() == {"revision": 2, "available": True, "locked": True}
        first = await client.get(CONNECTIONS)
        assert len(first.json()["items"]) == 5
        cursor = first.json()["next_cursor"]
        second = await client.get(CONNECTIONS, params={"after": cursor, "limit": 1})
        assert second.json()["next_cursor"] is None
        assert len(second.json()["items"]) == 1
        ids = {row["id"] for row in first.json()["items"] + second.json()["items"]}
        assert len(ids) == 6
        for response in (checked, status, first, second):
            assert response.headers["etag"] == '"2"'
            assert binding.attempt not in response.text
            assert (
                "private-generation" not in response.text
                and "raw-" not in response.text
            )
        for path in (STATUS, CONNECTIONS):
            assert (await client.get(path + "?profile=other")).status_code == 400
            assert (await client.request("GET", path, content=b"x")).status_code == 400
            assert (await client.post(path)).status_code == 404
        for query in ("limit=0", "limit=6", "limit=1&limit=2", "after=bogus"):
            assert (await client.get(CONNECTIONS + "?" + query)).status_code == 400
        async with open_tab(routes) as other:
            for path in (STATUS, CONNECTIONS):
                assert (await other.client.get(path)).status_code == 404
        assert (await client.get(location)).json() == checked.json()
        assert len(calls) == 1
        del client.headers["X-MoneyBin-Proof"]
        for path in (STATUS, CONNECTIONS):
            assert (await client.get(path)).status_code == 401
        tab.now = 600
        assert tab.launch.outcome == "expired"


async def test_check_reserves_key_and_last_slot_without_blocking_cancel() -> None:
    entered = asyncio.Event()
    cancelled = asyncio.Event()

    async def inspect(binding: ConnectionAttempt) -> ConnectionEvidence:
        entered.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()
        return ConnectionEvidence(binding, "private", True, True)

    routes = app.setup_routes(
        profile="example", launch_context="cli", connection_check=inspect
    )
    async with open_tab(routes) as tab, asyncio.timeout(5):
        client = tab.client
        location = (await tab.create(mode="live")).headers["location"]
        checks = location + "/checks"
        task = asyncio.create_task(client.post(checks, headers=CHECK))
        await entered.wait()
        assert (await client.get(location)).json()["revision"] == 1
        assert (await client.post(checks, headers=CHECK)).json()[
            "code"
        ] == "check_in_progress"
        assert (await client.post(location + "/finish", headers=CHECK)).json()[
            "code"
        ] == "key_conflict"
        for key in range(126):
            conflict = await client.post(
                checks, headers={**CHECK, "Idempotency-Key": str(key)}
            )
            assert (
                conflict.status_code == 409
                and conflict.json()["code"] == "check_in_progress"
            )
        full = await client.post(
            checks, headers={**CHECK, "Idempotency-Key": "overflow"}
        )
        assert full.json()["code"] == "retry_limit"
        assert (await client.delete(location, headers=CHECK)).status_code == 204
        await cancelled.wait()
        assert (await task).status_code == 410
        assert tab.launch.outcome == "cancelled"


@pytest.mark.parametrize("cancel", [True, False])
async def test_timeout_replays_without_accepting_late_evidence(
    monkeypatch: pytest.MonkeyPatch,
    cancel: bool,
) -> None:
    release = asyncio.Event()
    returned = asyncio.Event()
    calls = 0

    async def inspect(binding: ConnectionAttempt) -> ConnectionEvidence:
        nonlocal calls
        calls += 1
        if calls == 1:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                try:
                    await release.wait()
                finally:
                    returned.set()
        return ConnectionEvidence(binding, "private", True, True)

    routes = app.setup_routes(
        profile="example", launch_context="cli", connection_check=inspect
    )
    async with open_tab(routes) as tab, asyncio.timeout(5):
        client = tab.client
        location = (await tab.create(mode="live")).headers["location"]
        checks = location + "/checks"
        with monkeypatch.context() as patch:
            patch.setattr("moneybin.setup_http.sessions._CHECK_SECONDS", 0.01)
            failed = await client.post(checks, headers=CHECK)
        assert failed.status_code == 503
        assert failed.json() == {"code": "unavailable", "next_action": "retry"}
        assert (await client.post(checks, headers=CHECK)).status_code == 503
        busy = await client.post(checks, headers={**CHECK, "Idempotency-Key": "busy"})
        assert busy.status_code == 409
        if cancel:
            assert (await client.delete(location, headers=CHECK)).status_code == 204
            await asyncio.wait_for(returned.wait(), timeout=0.5)
            return
        release.set()
        await returned.wait()
        assert (await client.get(location)).json()["revision"] == 1
        assert (await client.get(STATUS)).status_code == 404
        retry_headers = {**CHECK, "Idempotency-Key": "retry"}
        retry = await client.post(checks, headers=retry_headers)
        assert retry.status_code == 200 and retry.json()["revision"] == 2
        assert (await client.post(checks, headers=retry_headers)).json() == retry.json()
        stale = await client.post(checks, headers={**CHECK, "Idempotency-Key": "stale"})
        assert stale.status_code == 412
        assert calls == 2


async def test_expired_launch_discards_result_at_commit() -> None:
    async def inspect(binding: ConnectionAttempt) -> ConnectionEvidence:
        tab.now = 600
        return ConnectionEvidence(binding, "private", True, True)

    routes = app.setup_routes(
        profile="example", launch_context="cli", connection_check=inspect
    )
    async with open_tab(routes) as tab:
        location = (await tab.create(mode="live")).headers["location"]
        response = await tab.client.post(location + "/checks", headers=CHECK)
        assert response.status_code == 410 and tab.launch.outcome == "expired"


async def test_injected_contract_is_distinct_and_cursors_expire() -> None:
    async def inspect(binding: ConnectionAttempt) -> ConnectionEvidence:
        rows = tuple(ObservedConnection(binding, "private", str(i)) for i in range(2))
        return ConnectionEvidence(binding, "private", True, True, rows)

    routes = app.setup_routes(
        profile="example", launch_context="cli", connection_check=inspect
    )
    spec = app.connection_openapi()
    assert set(spec["paths"]) == {*app.openapi()["paths"], STATUS, CONNECTIONS}
    installed = app.openapi()["components"]["schemas"]
    assert installed["CreateSession"]["properties"]["mode"]["enum"] == [
        "local",
        "snapshot",
    ]
    assert "CreateConnectionSession" not in installed
    async with open_tab(routes) as tab:
        client = tab.client
        created = await tab.create(mode="live")
        location = created.headers["location"]
        checked = await client.post(location + "/checks", headers=CHECK)
        assert checked.json()["phase"] == "ambiguous"
        first = await client.get(CONNECTIONS + "?limit=1")
        cursor = first.json()["next_cursor"]
        assert (
            await client.post(location + "/checks", headers=FINISH)
        ).status_code == 200
        stale = await client.get(CONNECTIONS, params={"after": cursor})
        assert stale.status_code == 404
        for reply in (created, checked, first, stale, await client.get(STATUS)):
            path = reply.request.url.path.replace(location, ROOT + "/{id}")
            operation = spec["paths"][path][reply.request.method.lower()]
            response = operation["responses"][str(reply.status_code)]
            if "$ref" in response:
                response = spec["components"]["responses"][
                    response["$ref"].rsplit("/", 1)[1]
                ]
            validate(
                reply.json(),
                {
                    "components": spec["components"],
                    **response["content"]["application/json"]["schema"],
                },
                cls=Draft202012Validator,
            )


@pytest.mark.parametrize(
    ("headers", "status", "code"),
    [({}, 401, "authentication_required"), ({"Origin": "null"}, 403, "denied")],
)
async def test_admission_errors_are_safe(
    headers: dict[str, str], status: int, code: str
) -> None:
    launch = SetupLaunch(41200)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=launch.app([])),
        base_url="http://127.0.0.1:41200",
    ) as client:
        reply = await client.get(f"{ROOT}/private", headers=headers)
        assert reply.status_code == status
        assert reply.headers.get("content-type") == "application/json"
        assert reply.json() == {"code": code, "next_action": "restart_setup"}


@pytest.mark.parametrize(
    ("assistant", "mode", "handoff"),
    [
        ("claude", "local", "claude-desktop"),
        ("chatgpt", "local", "chatgpt-desktop"),
        ("claude", "snapshot", "export_review"),
        ("chatgpt", "snapshot", "export_review"),
    ],
)
async def test_finish_acknowledges_only_the_checked_handoff(
    tab: Browser, assistant: str, mode: str, handoff: str
) -> None:
    created = await tab.create(assistant=assistant, mode=mode)
    location = created.headers["location"]
    assert "test-profile" not in location
    assert created.json()["checks"] == []
    assert created.json()["profile"] == "test-profile"
    assert created.json()["next_action"] == "run_checks"
    early = await tab.client.post(
        location + "/finish", headers={**CHECK, "Idempotency-Key": "early"}
    )
    assert early.status_code == 409 and early.json()["code"] == "checks_required"
    checked = await tab.client.post(location + "/checks", headers=CHECK)
    assert checked.status_code == 200
    assert checked.headers["etag"] == '"2"'
    assert checked.json()["launch_context"] == "harness"
    assert checked.json()["checks"][0]["result"] == "pass"
    assert checked.json()["handoff"] == handoff
    assert checked.json()["phase"] == "ready"
    read = await tab.client.get(location)
    assert read.json() == checked.json() and read.headers["etag"] == '"2"'
    assert read.json()["retry_after_seconds"] > 0
    finished = await tab.client.post(location + "/finish", headers=FINISH)
    assert finished.status_code == 200 and finished.json()["phase"] == "completed"
    assert tab.launch.outcome == "completed"
    assert (
        await tab.client.post(location + "/finish", headers=FINISH)
    ).status_code == 410


async def test_blocked_registration_can_retry_but_cannot_finish(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    async with open_tab(
        app.setup_routes(profile="absent", launch_context="cli")
    ) as tab:
        location = (await tab.create()).headers["location"]
        checked = await tab.client.post(location + "/checks", headers=CHECK)
        assert (
            checked.json()["phase"] == "blocked" and checked.json()["handoff"] is None
        )
        assert checked.json()["checks"][0]["remedy"] == "complete_first_run"
        assert (
            await tab.client.post(location + "/finish", headers=FINISH)
        ).status_code == 409
        assert tab.launch.outcome is None
        generate_profile_config(tmp_path / "profiles" / "absent", "absent")
        assert (await tab.client.get(location)).json() == checked.json()
        retry = await tab.client.post(
            location + "/checks", headers={**FINISH, "Idempotency-Key": "again"}
        )
        assert retry.json()["phase"] == "ready" and retry.json()["revision"] == 3


async def test_browser_binding_and_cancel(tab: Browser, routes: list[Route]) -> None:
    location = (await tab.create()).headers["location"]
    async with open_tab(routes) as other:
        assert (await other.client.get(location)).status_code == 404
        assert (
            await other.client.post(location + "/checks", headers=CHECK)
        ).status_code == 404
        assert (
            await other.client.post(ROOT, headers=CREATE, json=CHOICE)
        ).status_code == 404
    assert (await tab.client.delete(location)).status_code == 400
    assert (await tab.client.delete(location, headers=FINISH)).status_code == 412
    assert (await tab.client.delete(location, headers=CHECK)).status_code == 204
    assert tab.launch.outcome == "cancelled"
    assert (await tab.client.get(location)).status_code == 410


async def test_atomic_post_replay_and_revision_conflicts(tab: Browser) -> None:
    first, second = await asyncio.gather(tab.create(), tab.create())
    assert first.json() == second.json()
    location = first.headers["location"]
    conflict = await tab.client.post(
        ROOT, headers=CREATE, json={**CHOICE, "mode": "snapshot"}
    )
    assert conflict.status_code == 409 and conflict.json()["code"] == "key_conflict"
    other = await tab.client.post(
        ROOT, headers={"Idempotency-Key": "different"}, json=CHOICE
    )
    assert other.status_code == 409 and other.json()["code"] == "session_exists"
    checks = location + "/checks"
    left, right = await asyncio.gather(
        *(tab.client.post(checks, headers=CHECK) for _ in range(2))
    )
    assert left.status_code == right.status_code == 200
    assert left.json() == right.json()
    assert (await tab.create()).json() == first.json()
    assert (
        await tab.client.post(checks, headers={**CHECK, "If-Match": '"2"'})
    ).status_code == 409
    assert (
        await tab.client.post(location + "/finish", headers=CHECK)
    ).status_code == 409
    race = await asyncio.gather(
        *(
            tab.client.post(checks, headers={**FINISH, "Idempotency-Key": key})
            for key in ("a", "b")
        )
    )
    assert sorted(response.status_code for response in race) == [200, 412]
    assert (await tab.client.get(location)).json()["revision"] == 3


async def test_rechecking_same_phase_keeps_one_duration_until_close(
    tab: Browser,
) -> None:

    location = (await tab.create()).headers["location"]
    for revision in (1, 2):
        checked = await tab.client.post(
            location + "/checks",
            headers={"Idempotency-Key": str(revision), "If-Match": f'"{revision}"'},
        )
        assert checked.status_code == 200 and checked.json()["phase"] == "ready"
    cancelled = await tab.client.delete(location, headers={"If-Match": '"3"'})
    assert cancelled.status_code == 204


async def test_reads_and_replays_do_not_extend_the_idle_limit(tab: Browser) -> None:

    first = await tab.create()
    location = first.headers["location"]
    tab.now = 599
    assert (await tab.client.get(location)).json() == first.json()
    assert (await tab.create()).json() == first.json()
    tab.now = 600
    assert tab.launch.outcome == "expired"
    read = await tab.client.get(location)
    assert read.status_code == 410 and read.json()["code"] == "expired"


@pytest.mark.parametrize(
    "extra",
    [
        {"profile": "private"},
        {"launch_context": "cli"},
        {"approved": True},
        {"command": "private"},
        {"path": "private"},
        {"redirect": "private"},
        {"assistant": "private"},
        {"mode": "live"},
    ],
)
async def test_rejects_browser_supplied_authority(
    tab: Browser, extra: dict[str, object]
) -> None:
    refused = await tab.client.post(ROOT, headers=CREATE, json={**CHOICE, **extra})
    assert refused.status_code == 400
    assert refused.json() == {
        "code": "invalid_request",
        "next_action": "correct_request",
    }
    assert tab.launch.outcome is None


async def test_headers_and_bodies_fail_closed(tab: Browser) -> None:
    client = tab.client
    assert (await client.post(ROOT, json=CHOICE)).status_code == 400
    duplicated = [("Idempotency-Key", "a"), ("Idempotency-Key", "b")]
    assert (await client.post(ROOT, json=CHOICE, headers=duplicated)).status_code == 400
    assert (
        await client.post(ROOT + "?profile=other", headers=CREATE, json=CHOICE)
    ).status_code == 400
    for content in (
        b'{"assistant":"claude","mode":"live","mode":"local"}',
        b" " * 1024 + json.dumps(CHOICE).encode(),
        b"{",
    ):
        assert (
            await client.post(
                ROOT,
                content=content,
                headers={**CREATE, "Content-Type": "application/json"},
            )
        ).status_code == 400
    location = (await tab.create()).headers["location"]
    tags = [("If-Match", '"1"'), ("If-Match", '"1"')]
    assert (await client.delete(location, headers=tags)).status_code == 400
    assert (await client.delete(location, headers={"If-Match": "*"})).status_code == 400
    for suffix in ("/finish", "/checks"):
        assert (await client.post(location + suffix, headers=CREATE)).status_code == 400
        assert (
            await client.post(location + suffix, headers={"If-Match": '"1"'})
        ).status_code == 400
        assert (
            await client.post(location + suffix, headers=CHECK, json={"approved": True})
        ).status_code == 400
    assert (await client.get(location + "?profile=other")).status_code == 400
    for suffix in (
        "/operator-requests",
        "/publication-requests",
        "/preparations",
        "/verifications",
    ):
        reply = await client.post(location + suffix, headers=CHECK)
        assert reply.status_code == 404
        assert reply.headers.get("content-type") == "application/json"
        assert reply.json() == {"code": "not_found", "next_action": "restart_setup"}
    for path in (
        "/api/v1/connections",
        "/api/v1/remote-access/status",
        location + "/review",
    ):
        assert (await client.get(path)).json()["code"] == "not_found"
    assert (await client.put(location)).json()["code"] == "not_found"
    assert (await client.get(location)).json()["revision"] == 1


async def test_full_receipt_history_preserves_replay_and_cancel(tab: Browser) -> None:
    created = await tab.create()
    location = created.headers["location"]
    for revision in range(1, 128):
        result = await tab.client.post(
            location + "/checks",
            headers={"Idempotency-Key": str(revision), "If-Match": f'"{revision}"'},
        )
        assert result.status_code == 200
    headers = {"Idempotency-Key": "extra", "If-Match": '"128"'}
    limited = await tab.client.post(location + "/checks", headers=headers)
    assert limited.status_code == 409 and limited.json()["code"] == "retry_limit"
    assert (await tab.create()).json() == created.json()
    assert (await tab.client.delete(location, headers=headers)).status_code == 204
    assert tab.launch.outcome == "cancelled"


@pytest.mark.parametrize(
    ("dependency", "failure"),
    [
        ("moneybin.services.profile_service.ProfileService.is_registered", OSError),
        ("pathlib.Path.expanduser", RuntimeError),
    ],
)
async def test_unavailable_checks_are_safe_and_replayed(
    tab: Browser,
    monkeypatch: pytest.MonkeyPatch,
    dependency: str,
    failure: type[Exception],
) -> None:
    def unavailable(*args: object) -> None:
        raise failure("private")

    checks = (await tab.create()).headers["location"] + "/checks"
    with monkeypatch.context() as patch:
        patch.setattr(dependency, unavailable)
        failed = await tab.client.post(checks, headers=CHECK)
    assert failed.status_code == 503
    assert tab.launch.outcome is None
    assert failed.json() == {"code": "unavailable", "next_action": "retry"}
    replay = await tab.client.post(checks, headers=CHECK)
    assert replay.status_code == 503 and replay.json() == failed.json()
    retry = await tab.client.post(checks, headers={**CHECK, "Idempotency-Key": "retry"})
    assert retry.status_code == 200 and retry.json()["revision"] == 2


async def test_published_contract_matches_examples_and_responses(tab: Browser) -> None:
    assert CONTRACT.is_file()
    spec = json.loads(CONTRACT.read_text())
    assert spec == app.openapi()
    assert set(spec["paths"]) == {
        ROOT,
        ROOT + "/{id}",
        ROOT + "/{id}/checks",
        ROOT + "/{id}/finish",
    }
    schemas = spec["components"]["schemas"]
    for name in ("CreateSession", "SessionStatus", "SetupError"):
        schema = schemas[name]
        for example in schema["examples"]:
            validate(
                example,
                {"components": spec["components"], **schema},
                cls=Draft202012Validator,
            )
    created = await tab.create()
    location = created.headers["location"]
    for reply in (
        created,
        await tab.client.get(location),
        await tab.client.post(location + "/checks", headers=CHECK),
        await tab.client.post(location + "/finish", headers=FINISH),
        await tab.client.get(location),
    ):
        path = reply.request.url.path.replace(location, ROOT + "/{id}")
        operation = spec["paths"][path][reply.request.method.lower()]
        response = operation["responses"][str(reply.status_code)]
        if "$ref" in response:
            response = spec["components"]["responses"][
                response["$ref"].rsplit("/", 1)[1]
            ]
        schema = response["content"]["application/json"]["schema"]
        validate(
            reply.json(),
            {"components": spec["components"], **schema},
            cls=Draft202012Validator,
        )
