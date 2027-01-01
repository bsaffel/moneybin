"""Synthetic loopback launches with a controlled browser and clock."""

import asyncio
import logging
import shutil
import socket
import subprocess  # noqa: S404  # isolated bootstrap evaluation with Node
from collections.abc import AsyncIterator
from dataclasses import dataclass
from urllib.parse import urlsplit

import httpx
import pytest
import uvicorn
from starlette.background import BackgroundTask
from starlette.requests import Request
from starlette.responses import Response
from starlette.routing import Route

from moneybin.setup_http import launch_setup
from moneybin.setup_http.security import SetupLaunch


@dataclass
class Browser:
    """One synthetic listener and an HTTP cookie jar."""

    launch: SetupLaunch
    client: httpx.AsyncClient
    now: float = 0

    async def exchange(self) -> httpx.Response:
        self.client.headers["Origin"] = str(self.client.base_url).rstrip("/")
        result = await self.client.post("/bootstrap")
        assert result.status_code == 200
        self.client.headers["X-MoneyBin-Proof"] = result.json()["proof"]
        return result


@pytest.fixture
async def browser() -> AsyncIterator[Browser]:
    async def check(request: Request) -> Response:
        async def fail() -> None:
            raise RuntimeError(request.headers["X-MoneyBin-Proof"])

        if request.url.path == "/error":
            await fail()
        if request.url.path == "/late-error":
            return Response(status_code=204, background=BackgroundTask(fail))
        if request.method == "DELETE":
            request.state.launch.close("completed")
        return Response(status_code=204, headers={"Access-Control-Allow-Origin": "*"})

    owner: Browser | None = None
    launch = SetupLaunch(40201, clock=lambda: owner.now if owner else 0)
    app = launch.app([
        Route("/check", check, methods=["GET", "POST", "DELETE"]),
        Route("/error", check),
        Route("/late-error", check),
    ])
    transport = httpx.ASGITransport(app=app)
    origin, fragment = launch.url.split("/#")
    async with httpx.AsyncClient(transport=transport, base_url=origin) as client:
        client.headers["X-MoneyBin-Launch"] = fragment
        owner = Browser(launch, client)
        yield owner


async def test_exchange_is_single_use_and_requires_both_proofs(
    browser: Browser,
) -> None:
    client = browser.client
    assert (await client.get("/check")).status_code == 401
    response = await browser.exchange()
    cookie = response.headers["set-cookie"].lower()
    assert "httponly" in cookie and "samesite=strict" in cookie
    assert "domain=" not in cookie and "expires=" not in cookie
    assert (await client.get("/check")).status_code == 204
    assert (await client.post("/bootstrap")).status_code == 401
    proof = client.headers.pop("X-MoneyBin-Proof")
    assert (await client.get("/check")).status_code == 401
    assert (await client.post("/check")).status_code == 401
    client.headers["X-MoneyBin-Proof"] = proof
    (cookie_name,) = client.cookies
    client.cookies.clear()
    assert (await client.get("/check")).status_code == 401
    assert (await client.delete("/bootstrap")).status_code == 401
    assert (await client.post("/bootstrap")).status_code == 401
    assert browser.launch.outcome is None
    other = SetupLaunch(40202)
    origin, fragment = other.url.split("/#")
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=other.app([])), base_url=origin
    ) as second:
        headers = {"Origin": origin, "X-MoneyBin-Launch": fragment}
        assert (await second.post("/bootstrap", headers=headers)).status_code == 200
        assert cookie_name not in second.cookies
        assert (
            await second.delete(
                "/bootstrap", headers={**headers, "X-MoneyBin-Proof": proof}
            )
        ).status_code == 401


@pytest.mark.parametrize("path, status", [("/error", 500), ("/late-error", 204)])
async def test_handler_failure_cannot_leak_request_authority(
    browser: Browser, path: str, status: int
) -> None:
    await browser.exchange()
    result = await browser.client.get(path)
    assert result.status_code == status
    assert result.headers["cache-control"] == "no-store"
    assert browser.client.headers["X-MoneyBin-Proof"] not in result.text
    assert browser.launch.outcome == "blocked"


async def test_workflow_completion_revokes_browser_access(browser: Browser) -> None:
    await browser.exchange()
    result = await browser.client.delete("/check")
    assert result.status_code == 204
    assert "access-control-allow-origin" not in result.headers
    assert browser.launch.outcome == "completed"
    assert (await browser.client.get("/check")).status_code == 410


@pytest.mark.parametrize("outcome", ["cancelled", "expired", "completed"])
async def test_closing_launch_stops_suspended_mutation(
    browser: Browser, outcome: str
) -> None:
    started = asyncio.Event()
    release = asyncio.Event()
    mutations: list[str] = []

    async def mutate(request: Request) -> Response:
        started.set()
        await release.wait()
        mutations.append(request.method)
        return Response(status_code=204)

    await browser.exchange()
    app = browser.launch.app([Route("/mutate", mutate, methods=["POST"])])
    async with (
        asyncio.timeout(5),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url=browser.client.base_url,
            headers=browser.client.headers,
            cookies=browser.client.cookies,
        ) as client,
        asyncio.TaskGroup() as group,
    ):
        pending = group.create_task(client.post("/mutate"))
        await started.wait()
        if outcome == "expired":
            browser.now = 600
        else:
            path = "/bootstrap" if outcome == "cancelled" else "/check"
            assert (await browser.client.delete(path)).status_code == 204
        assert browser.launch.outcome == outcome
        release.set()
        result = await pending
    assert mutations == []
    assert result.status_code == 410
    assert result.headers["cache-control"] == "no-store"
    assert browser.launch.outcome == outcome


async def test_rejects_foreign_or_ambiguous_headers(browser: Browser) -> None:
    client = browser.client
    assert (await client.post("/bootstrap")).status_code == 403
    client.headers["Origin"] = "http://127.0.0.1:40201"
    for path in ("/bootstrap", "/check"):
        for name, value in (
            ("Host", "localhost:40201"),
            ("Host", "127.0.0.1:40202"),
            ("Origin", "http://127.0.0.1:40202"),
            ("Origin", "null"),
            ("X-Forwarded-Host", "evil.invalid"),
        ):
            assert (await client.post(path, headers={name: value})).status_code == 403
        for name in (
            "Host",
            "Origin",
            "X-MoneyBin-Launch" if path == "/bootstrap" else "X-MoneyBin-Proof",
        ):
            req = client.build_request("POST", path)
            req.headers = httpx.Headers([
                *req.headers.multi_items(),
                (name, req.headers[name]),
            ])
            assert (await client.send(req)).status_code in (401, 403)
        if path == "/bootstrap":
            assert (
                await client.post(path, headers={"X-MoneyBin-Launch": "wrong"})
            ).status_code == 401
            await browser.exchange()
    assert (await client.post("/check")).status_code == 204
    duplicate = client.build_request("POST", "/check")
    duplicate.headers["cookie"] = "; ".join([duplicate.headers["cookie"]] * 2)
    assert (await client.send(duplicate)).status_code == 401
    del client.headers["Origin"]
    assert (await client.get("/check")).status_code == 204
    assert (await client.post("/check")).status_code == 403


async def test_public_assets_and_denials_are_private(browser: Browser) -> None:
    client = browser.client
    assert (await client.get("/", headers={"Host": "evil.invalid"})).status_code == 403
    assert (await client.get("/", headers={"Origin": "null"})).status_code == 403
    for path, status in (
        ("/", 200),
        ("/bootstrap.js", 200),
        ("/setup.css", 200),
        ("/check", 401),
    ):
        result = await client.get(path)
        assert result.status_code == status
        assert client.headers["X-MoneyBin-Launch"] not in result.text
        assert result.headers["cache-control"] == "no-store"
        assert result.headers["referrer-policy"] == "no-referrer"
        assert result.headers["x-frame-options"] == "DENY"
        assert result.headers["cross-origin-resource-policy"] == "same-origin"
        policy = result.headers["content-security-policy"]
        for rule in (
            "default-src 'none'",
            "frame-ancestors 'none'",
            "script-src 'self'",
            "style-src 'self'",
            "connect-src 'self'",
        ):
            assert rule in policy
        assert "http:" not in policy and "https:" not in policy
    preflight = await client.options(
        "/bootstrap", headers={"Origin": "https://evil.invalid"}
    )
    assert preflight.status_code == 403
    assert not any(k.startswith("access-control-") for k in preflight.headers)


async def test_polling_and_failed_auth_never_extend_idle(browser: Browser) -> None:
    browser.now = 59
    await browser.exchange()
    browser.now = 658
    assert (await browser.client.get("/check")).status_code == 204
    assert (
        await browser.client.post("/check", headers={"X-MoneyBin-Proof": "x"})
    ).status_code == 401
    browser.now = 659
    assert (await browser.client.post("/check")).status_code == 410
    assert browser.launch.outcome == "expired"


async def test_actions_extend_idle_but_absolute_deadline_wins(browser: Browser) -> None:
    browser.now = 30
    await browser.exchange()
    for browser.now in (500, 1000, 1500, 1799):
        assert (await browser.client.post("/check")).status_code == 204
    browser.now = 1800
    assert (await browser.client.get("/check")).status_code == 410


async def test_bootstrap_expires_at_sixty_seconds(browser: Browser) -> None:
    browser.now = 60
    browser.client.headers["Origin"] = "http://127.0.0.1:40201"
    assert (await browser.client.post("/bootstrap")).status_code == 410


async def test_fragment_scrubbed_before_fetch_or_display(browser: Browser) -> None:
    node = shutil.which("node")
    if not node:
        pytest.skip("Node is required to exercise the JavaScript bootstrap")
    page = await browser.client.get("/")
    assert '<script src="/bootstrap.js"></script>' in page.text
    script = await browser.client.get("/bootstrap.js")
    subprocess.run(  # noqa: S603  # repository JS and a synthetic browser
        [
            node,
            "-e",
            """
        const assert = require('node:assert/strict');
        const vm = require('node:vm');
        const events = [];
        const requests = [];
        const elements = {};
        const element = () => ({
          addEventListener(type, fn) { this[type] = fn; },
          set textContent(value) { events.push('render'); },
        });
        const page = {
          location: {hash: '#synthetic'},
          history: {replaceState(_, __, url) {assert.equal(url, '/'); events.push('scrub');}},
          document: {getElementById(id) {return elements[id] ??= element();}},
          async fetch(path, options) {
            events.push(options.method);
            requests.push(new Request(new URL(path, 'http://127.0.0.1:40201'), options));
            return {ok: true, json: async () => ({proof: 'private', profile: 'example'})};
          },
        };
        (async () => {
          await vm.runInNewContext(require('fs').readFileSync(0, 'utf8'), page);
          assert.deepEqual(events.slice(0, 2), ['scrub', 'POST']);
          assert.equal(page.proof, undefined);
          await elements.cancel.click();
          assert.deepEqual(requests.map(r => r.method), ['POST', 'GET', 'DELETE']);
          assert.deepEqual(requests.map(r => new URL(r.url).pathname),
            ['/bootstrap', '/context', '/bootstrap']);
          for (const request of requests) {
            assert.equal(new URL(request.url).origin, 'http://127.0.0.1:40201');
            assert.equal(request.redirect, 'error');
            assert.equal(request.mode, 'same-origin');
            assert.equal(request.referrer, '');
            assert.equal(request.referrerPolicy, 'same-origin');
          }
          assert.equal(requests[0].headers.get('X-MoneyBin-Launch'), 'synthetic');
          assert.equal(requests[1].headers.get('X-MoneyBin-Proof'), 'private');
          assert.equal(requests[2].headers.get('X-MoneyBin-Proof'), 'private');
        })();
        """,
        ],
        input=script.text,
        text=True,
        timeout=5,
        check=True,
    )


async def test_review_requires_current_ready_session(browser: Browser) -> None:
    node = shutil.which("node")
    if not node:
        pytest.skip("Node is required to exercise the JavaScript wizard")
    script = await browser.client.get("/bootstrap.js")
    subprocess.run(  # noqa: S603  # repository JS and a synthetic browser
        [
            node,
            "-e",
            """
        const assert = require('node:assert/strict');
        const script = require('fs').readFileSync(0, 'utf8');
        const ready = {phase: 'ready', handoff: 'claude-desktop', checks: [{code: 'profile'}]};
        async function exercise(outcome) {
          const elements = {};
          let releaseCheck;
          const page = {
            location: {hash: '#synthetic'}, history: {replaceState() {}},
            crypto: require('node:crypto'),
            document: {
              getElementById(id) {
                return elements[id] ??= {focus() {}, addEventListener(k, fn) {this[k] = fn;}};
              },
              querySelector(key) {return {value: key.includes('assistant') ? 'claude' : 'local'};},
            },
            async fetch(path, {method, headers}) {
              if (path === '/bootstrap') return Response.json({proof: 'private'});
              if (path === '/context') return Response.json({profile: 'example'});
              if (path.endsWith('/setup-sessions')) {
                return new Response(null, {status: 201, headers: {Location: '/session', ETag: '"1"'}});
              }
              if (path === '/session/checks') {
                await new Promise(resolve => {releaseCheck = resolve;});
                return Response.json(ready, {headers: {ETag: '"2"'}});
              }
              if (outcome === 'closed') throw new TypeError('listener stopped');
              if (path !== '/session' || method !== 'GET' || headers['X-MoneyBin-Proof'] !== 'private') {
                throw new Error();
              }
              const body = outcome === 'blocked' ? {phase: 'blocked'} : ready;
              return Response.json(body, {headers: {ETag: outcome === 'stale' ? '"3"' : '"2"'}});
            },
          };
          await require('node:vm').runInNewContext(script, page);
          await elements.next.click();
          const checking = elements.next.click();
          await new Promise(setImmediate);
          assert.equal(typeof releaseCheck, 'function');
          assert.equal(elements.cancel.disabled, true);
          assert.match(elements.status.textContent, /checking registration/i);
          releaseCheck();
          await checking;
          assert.equal(elements.cancel.disabled, false);
          assert.equal(elements.next.textContent, 'Review next steps');
          await elements.next.click();
          if (outcome === 'ready') assert.match(
            elements.command.textContent, /^moneybin --profile example mcp install .*--client claude-desktop/
          );
          else {
            assert.equal(elements.wizard.hidden, true);
            assert.match(elements.status.textContent, /start setup again/);
          }
        }
        Promise.all(['closed', 'stale', 'blocked', 'ready'].map(exercise));
        """,
        ],
        input=script.text,
        text=True,
        timeout=5,
        check=True,
    )


@pytest.mark.integration
@pytest.mark.parametrize("owner_exit", [False, True])
async def test_prebound_browser_stops_pending_work(
    owner_exit: bool,
    caplog: pytest.LogCaptureFixture,
    capsys: pytest.CaptureFixture[str],
) -> None:
    caplog.set_level(logging.DEBUG, logger="uvicorn.access")
    opened: list[str] = []
    ready = asyncio.Event()
    started = asyncio.Event()
    loop = asyncio.get_running_loop()

    async def wait_for_input(request: Request) -> Response:
        started.set()
        await asyncio.Event().wait()
        return Response(status_code=204)

    def browser(url: str) -> bool:
        address = urlsplit(url)
        assert address.hostname == "127.0.0.1" and address.port
        with socket.create_connection((address.hostname, address.port), timeout=1):
            opened.append(url)
        loop.call_soon_threadsafe(ready.set)
        return True

    async with asyncio.timeout(5), asyncio.TaskGroup() as group:
        routes = [Route("/pending", wait_for_input, methods=["POST"])]
        task = group.create_task(launch_setup(routes, open_browser=browser))
        await ready.wait()
        (url,) = opened
        origin, fragment = url.split("/#")
        assert fragment and "?" not in url
        async with httpx.AsyncClient(base_url=origin, trust_env=False) as client:
            client.headers["Origin"] = origin
            result = await client.post(
                "/bootstrap", headers={"X-MoneyBin-Launch": fragment}
            )
            assert result.status_code == 200
            proof = result.json()["proof"]
            (cookie,) = result.cookies.values()
            assert len({proof, cookie, fragment}) == 3
            client.headers["X-MoneyBin-Proof"] = proof
            pending = group.create_task(client.post("/pending"))
            await started.wait()
            if owner_exit:
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
            else:
                assert (await client.delete("/bootstrap")).status_code == 204
                assert await task == "cancelled"
            assert (await pending).status_code == 410
    assert not any(record.levelno >= logging.ERROR for record in caplog.records)
    assert len(opened) == 1
    with pytest.raises(OSError):
        await asyncio.open_connection("127.0.0.1", urlsplit(url).port)
    out, err = capsys.readouterr()
    for value in (fragment, proof, cookie):
        assert value not in out + err + caplog.text


@pytest.mark.integration
@pytest.mark.parametrize("phase", ["startup", "expiry", "owner_exit"])
async def test_server_failure_blocks_without_masking_owner_cancellation(
    phase: str,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    capsys: pytest.CaptureFixture[str],
) -> None:
    listeners: list[socket.socket] = []
    serve = uvicorn.Server.serve
    now = 0.0
    started = asyncio.Event()

    async def fail(server: uvicorn.Server, sockets: list[socket.socket]) -> None:
        listeners.extend(sockets)
        if phase != "startup":
            started.set()
            await serve(server, sockets=sockets)
        raise RuntimeError("synthetic-private-detail")

    monkeypatch.setattr(uvicorn.Server, "serve", fail)
    async with asyncio.timeout(5):
        task = asyncio.create_task(
            launch_setup(open_browser=lambda _: True, clock=lambda: now)
        )
        if phase != "startup":
            await started.wait()
        if phase == "owner_exit":
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        else:
            now = 60
            assert await task == "blocked"
    (listener,) = listeners
    assert listener.fileno() == -1
    out, err = capsys.readouterr()
    assert "synthetic-private-detail" not in out + err + caplog.text


@pytest.mark.integration
@pytest.mark.parametrize("scenario", ["failed", "exception", "expired", "owner_exit"])
async def test_listener_closes_without_a_browser_session(
    scenario: str, caplog: pytest.LogCaptureFixture, capsys: pytest.CaptureFixture[str]
) -> None:
    now = 0.0
    loop = asyncio.get_running_loop()
    opened: asyncio.Future[str] = loop.create_future()

    def browser(url: str) -> bool:
        loop.call_soon_threadsafe(opened.set_result, url)
        if scenario == "exception":
            raise OSError(url)
        return scenario != "failed"

    async with asyncio.timeout(5), asyncio.TaskGroup() as group:
        task = group.create_task(launch_setup(open_browser=browser, clock=lambda: now))
        url = await opened
        if scenario == "owner_exit":
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        elif scenario == "expired":
            now = 60
            assert await task == "expired"
        else:
            assert await task == "blocked"
    with pytest.raises(OSError):
        await asyncio.open_connection("127.0.0.1", urlsplit(url).port)
    out, err = capsys.readouterr()
    assert urlsplit(url).fragment not in out + err + caplog.text
