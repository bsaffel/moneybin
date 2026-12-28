"""Synthetic admission through heartbeat transfer, worker readiness and ingress."""

import asyncio
import os
import socket
import time
from contextlib import ExitStack, nullcontext
from dataclasses import replace
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, Mock, patch

import pytest
import yaml
from pydantic import SecretStr

from moneybin.mcp.remote.guardian_job import GuardianRequest, send_request
from moneybin.mcp.remote.node_state import SavedNodeStateError
from moneybin.mcp.remote.processes import OwnedProcess
from moneybin.mcp.remote.session import ChildPlan, SessionGuardianError
from moneybin.mcp.remote.worker import WorkerSpec
from moneybin.services.remote_access.models import ProfileDeployment
from moneybin.services.remote_access.supervisor import (
    ProfileOwnership,
    ProfileOwnershipError,
)
from tests.moneybin.test_mcp.remote.test_identity import _recipe  # pyright: ignore[reportPrivateUsage]
from tests.moneybin.test_mcp.remote.test_node_state import (
    _metadata,  # pyright: ignore[reportPrivateUsage]
    _wire,  # pyright: ignore[reportPrivateUsage]
    _write_state,  # pyright: ignore[reportPrivateUsage]
)
from tests.moneybin.test_services.test_remote_launch_gate import saved_profile


@pytest.mark.parametrize(
    "case",
    [
        "ack",
        "failed-ack",
        "unlocked-at-readback",
        "replaced-at-readback",
        "ok",
        "foreign",
        "extra-callback",
        "wrong-node",
        "drift",
        "readback",
        "occupied",
    ],
)
async def test_native_session(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    from moneybin.mcp.remote.native_session import NativeRuntime, native_session

    home = tmp_path.resolve() / "home"
    monkeypatch.setenv("MONEYBIN_HOME", str(home))
    recipe = _recipe(home)
    deployment = recipe.ingress.deployment
    assert isinstance(deployment, ProfileDeployment)
    profile, _, config, database = saved_profile(home, deployment.state_dir)
    deployment = deployment.model_copy(update={"profile_id": profile})
    config = config.model_copy(
        update={
            "resource_url": deployment.resource_url,
            "identity_issuer": deployment.identity_issuer,
        }
    )
    (home / "profiles" / profile / "config.yaml").write_text(
        yaml.safe_dump({
            "mcp": {"remote": config.model_dump(mode="json")},
            "database": {"path": str(database)},
        })
    )
    request = GuardianRequest(
        home=home,
        spec=WorkerSpec(
            deployment=deployment,
            config=config,
            database_path=database,
            approved_redirect_uris=("https://claude.ai/api/mcp/auth_callback",)
            + (
                ("https://client.example.test/callback",)
                if case == "extra-callback"
                else ()
            ),
        ),
    )
    events: list[str] = []
    status: dict[str, Any] = {}

    def resolve(owner: ProfileOwnership, spec: WorkerSpec) -> NativeRuntime:
        assert case != "extra-callback"
        assert spec == request.spec
        ingress = replace(
            recipe.ingress,
            deployment=deployment,
            generation=owner.generation if case != "foreign" else "0" * 32,
        )
        _write_state(owner, _wire(_metadata(config=ingress.expected_serve_config())))
        status.update(
            generation=owner.generation,
            profile=profile,
            deployment_digest=spec.deployment.identity_digest,
            locked=True,
            available=True,
            ready=True,
        )
        if case == "occupied":
            ingress.local_api_socket.write_text("foreign")
        return NativeRuntime(
            recipe=replace(recipe, ingress=ingress),
            node_id="other" if case == "wrong-node" else "node-a",
            encryption_key=SecretStr("synthetic-only-key"),
        )

    with ExitStack() as stack:

        def child(
            owner: ProfileOwnership,
            executable: Path,
            arguments: tuple[str, ...],
            *,
            pass_fds: tuple[int, ...],
            **kwargs: Any,
        ) -> OwnedProcess:
            if pass_fds:
                for fd in (pass_fds[0], pass_fds[2]):
                    stack.callback(os.close, os.dup(fd))
                events.append("worker")
                if case == "drift":
                    _write_state(owner, _wire())
            else:
                events.append(executable.name)
                if executable.name == "tailscaled":
                    assert (
                        arguments[-1]
                        == f"--socket=runtime-{owner.generation}/tailscale.sock"
                    )
            return Mock(spec=OwnedProcess)

        async def probe(*args: Any, **kwargs: Any) -> None:
            events.append("readback")
            assert kwargs["expected_node_id"] == "node-a"
            if case == "unlocked-at-readback":
                status["locked"] = False
            if case == "replaced-at-readback":
                status["generation"] = "f" * 32
            if case in {"readback", "failed-ack"}:
                raise ValueError

        stack.enter_context(patch.object(OwnedProcess, "launch", side_effect=child))
        record = stack.enter_context(patch.object(ProfileOwnership, "record_socket"))
        plans = tuple(
            ChildPlan(
                executable=Path("/synthetic") / name, arguments=(), healthy=AsyncMock()
            )
            for name in ("pocket", "caddy")
        )
        stack.enter_context(
            patch(
                "moneybin.mcp.remote.native_session.identity_plans",
                return_value=nullcontext(plans),
            )
        )
        stack.enter_context(
            patch(
                "moneybin.mcp.remote.native_session.verify_ingress_status",
                side_effect=probe,
            )
        )
        stack.enter_context(
            patch(
                "moneybin.services.remote_access.control_client.RemoteOperatorClient.status",
                return_value=status,
            )
        )
        lock = stack.enter_context(
            patch(
                "moneybin.services.remote_access.control_client.RemoteOperatorClient.lock",
                return_value={"locked": True},
            )
        )
        reader, writer = os.pipe()
        stack.callback(os.close, writer)
        stack.callback(os.close, reader)
        left, right = socket.socketpair()
        if case in {
            "ack",
            "failed-ack",
            "unlocked-at-readback",
            "replaced-at-readback",
        }:
            from moneybin.mcp.remote.guardian_job import HandoffError, ready_session
            from moneybin.mcp.remote.native_session import serve_guardian

            async def caller() -> None:
                async with ready_session(left, request, startup_timeout=3) as (
                    generation,
                    lost,
                ):
                    assert case == "ack"
                    assert events[-1] == "readback"
                    assert generation == status["generation"]
                    assert not lost.is_set()

            task = asyncio.create_task(caller())
            await asyncio.sleep(0)
            try:
                with (
                    nullcontext()
                    if case == "ack"
                    else pytest.raises(SessionGuardianError)
                ):
                    await asyncio.wait_for(
                        serve_guardian(
                            right, request.binding(), resolve, startup_timeout=2
                        ),
                        5,
                    )
                with nullcontext() if case == "ack" else pytest.raises(HandoffError):
                    await task
                lock.assert_awaited_once()
                assert not database.exists()
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
            return
        send_request(left, request, reader)
        os.write(writer, f"heartbeat {time.monotonic()}\n".encode())
        expected_error = {
            "wrong-node": SavedNodeStateError,
            "occupied": ProfileOwnershipError,
        }.get(case, SessionGuardianError)
        with nullcontext() if case == "ok" else pytest.raises(expected_error):
            async with native_session(
                right, request.binding(), resolve, startup_timeout=3
            ) as guardian:
                assert guardian.running
        if case in {"foreign", "wrong-node", "occupied", "extra-callback"}:
            assert not events
        else:
            expected = ["pocket", "caddy", "worker"]
            if case != "drift":
                expected.extend(["tailscaled", "readback"])
                assert {"control.sock", "mcp.sock", "tailscale.sock"} <= {
                    call.args[0].name for call in record.call_args_list
                }
            assert events == expected
            lock.assert_awaited_once()
        assert not database.exists()


def test_native_request_from_existing_profile(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin.mcp.remote.native_session import native_request

    home = tmp_path.resolve() / "home"
    monkeypatch.setenv("MONEYBIN_HOME", str(home))
    profile, deployment, config, database = saved_profile(home, home / "state")
    request = native_request(profile)
    assert request.home == home
    assert request.spec == WorkerSpec(
        deployment=deployment,
        config=config,
        database_path=database,
        approved_redirect_uris=("https://claude.ai/api/mcp/auth_callback",),
    )
    assert native_request(profile).session != request.session
    assert not database.exists()
    assert not deployment.state_dir.exists()


@pytest.mark.parametrize("profile", ["", "../outside", "missing", "synthetic-launch"])
def test_native_request_refuses_unconfigured_or_disabled_profile(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, profile: str
) -> None:
    from moneybin.mcp.remote.native_session import native_request

    home = tmp_path.resolve() / "home"
    monkeypatch.setenv("MONEYBIN_HOME", str(home))
    _, deployment, _, database = saved_profile(home, home / "state", enabled=False)
    with pytest.raises(SessionGuardianError, match="Remote profile is unavailable"):
        native_request(profile)
    assert not database.exists()
    assert not deployment.state_dir.exists()
    assert not (home / "profiles" / "missing").exists()


@pytest.mark.parametrize(
    "endpoint,binding",
    [
        ("/private/tmp/mbjob-abcdefgh/session.sock", "a" * 64),
        ("/tmp/mbjob-abcdefgh/session.sock", "a" * 64),  # noqa: S108  # rejected alias, no file access
        ("/private/tmp/mbjob-abcdefgh/../other/session.sock", "a" * 64),
        ("/private/tmp/mbjob-abcdefgh/session.sock", "not-a-digest"),
        ("/private/tmp/mbjob-abcdefgh/extra.sock", "a" * 64),
    ],
)
async def test_guardian_entry_checks_rendezvous_before_connect(
    endpoint: str, binding: str
) -> None:
    from moneybin.mcp.remote import native_session as native

    resolver = Mock()
    peer = Mock(spec=socket.socket)
    with (
        patch.object(socket, "socket", return_value=peer),
        patch.object(native, "serve_guardian", new_callable=AsyncMock) as serve,
    ):
        if (
            endpoint == "/private/tmp/mbjob-abcdefgh/session.sock"
            and binding == "a" * 64
        ):
            await native.run_guardian(endpoint, binding, resolver)
            peer.connect.assert_called_once_with(endpoint)
            serve.assert_awaited_once_with(peer, binding, resolver, startup_timeout=30)
            peer.close.assert_called_once()
        else:
            with pytest.raises(ValueError):
                await native.run_guardian(endpoint, binding, resolver)
            peer.connect.assert_not_called()
            serve.assert_not_awaited()
