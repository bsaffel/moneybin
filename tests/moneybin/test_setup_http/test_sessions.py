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
from prometheus_client import REGISTRY
from starlette.routing import Route

from moneybin.setup_http import app
from moneybin.setup_http.security import SetupLaunch
from moneybin.utils.user_config import generate_profile_config

ROOT = "/api/v1/admin/setup-sessions"
CHOICE = {"assistant": "claude", "mode": "local"}
CREATE = {"Idempotency-Key": "start"}
CHECK = {"Idempotency-Key": "inspect", "If-Match": '"1"'}
FINISH = {"Idempotency-Key": "done", "If-Match": '"2"'}
CONTRACT = Path("docs/reference/localhost-setup.openapi.json")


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
    def observations(phase: str) -> float:
        return (
            REGISTRY.get_sample_value(
                "moneybin_setup_phase_seconds_count", {"phase": phase}
            )
            or 0
        )

    pending, ready = observations("pending"), observations("ready")
    location = (await tab.create()).headers["location"]
    for revision in (1, 2):
        checked = await tab.client.post(
            location + "/checks",
            headers={"Idempotency-Key": str(revision), "If-Match": f'"{revision}"'},
        )
        assert checked.status_code == 200 and checked.json()["phase"] == "ready"
        assert observations("pending") == pending + 1
        assert observations("ready") == ready
    cancelled = await tab.client.delete(location, headers={"If-Match": '"3"'})
    assert cancelled.status_code == 204
    assert observations("ready") == ready + 1


async def test_reads_and_replays_leave_idle_and_metrics_unchanged(tab: Browser) -> None:
    def count(outcome: str) -> float:
        return (
            REGISTRY.get_sample_value(
                "moneybin_setup_sessions_total", {"outcome": outcome}
            )
            or 0
        )

    started, expired = count("started"), count("expired")
    first = await tab.create()
    location = first.headers["location"]
    tab.now = 599
    assert (await tab.client.get(location)).json() == first.json()
    assert (await tab.create()).json() == first.json()
    assert count("started") == started + 1
    tab.now = 600
    assert tab.launch.outcome == "expired"
    read = await tab.client.get(location)
    assert read.status_code == 410 and read.json()["code"] == "expired"
    assert count("expired") == expired + 1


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
