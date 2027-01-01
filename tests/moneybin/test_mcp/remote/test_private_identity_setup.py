"""One-shot provisioning with real owned synthetic children and private sockets."""

from __future__ import annotations

import asyncio
import json
import os
import socket
import sys
import tempfile
from collections.abc import Iterator
from contextlib import ExitStack
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from pydantic import SecretStr

from moneybin.config import RemoteMCPConfig
from moneybin.mcp.remote import private_identity_setup
from moneybin.mcp.remote.identity import NativeIdentityRecipe
from moneybin.mcp.remote.ingress import TailscaleIngress
from moneybin.secrets import REMOTE_MCP_OIDC_CLIENT_SECRET
from moneybin.services.remote_access.identity_setup import (
    IdentitySetupError,
    IdentitySetupReceipt,
    PreparedIdentitySetup,
    create_identity_setup,
    resume_identity_setup,
)
from moneybin.services.remote_access.models import ProfileBootstrap
from moneybin.services.remote_access.pocket import PocketOwnerSpec
from moneybin.services.remote_access.supervisor import ProfileOwnership
from tests.moneybin.test_mcp.remote import SOCKET_ROOT
from tests.moneybin.test_mcp.remote.test_identity_setup import MemorySecrets
from tests.moneybin.test_mcp.remote.test_pocket import (
    CLIENT,
    KEY,
    OWNER,
    SECRET_ID,
    VALUE,
)

pytestmark = pytest.mark.unit
ENCRYPTION = "synthetic-encryption-key"


@pytest.fixture
def isolated(
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[tuple[ProfileBootstrap, Path]]:
    with tempfile.TemporaryDirectory(prefix="mb-one-", dir=SOCKET_ROOT) as name:
        root = Path(name)
        # Fixture output must not pollute the strict resumable provider namespace.
        (root / "diagnostics").mkdir(mode=0o700)
        monkeypatch.setenv("MONEYBIN_HOME", str(root / "home"))
        monkeypatch.setenv("AMBIENT_SECRET", "synthetic-must-not-inherit")
        profile = root / "home" / "profiles" / "synthetic"
        profile.mkdir(parents=True, mode=0o700)
        (profile / "config.yaml").write_text("")
        executable = root / "fake-pocket"
        helper = Path(__file__).with_name("_private_identity_child.py")
        checkout = Path(__file__).parents[4]
        executable.write_text(
            f"#!{sys.executable}\n"
            "import runpy, sys, traceback\n"
            f"sys.path.insert(0, {str(checkout)!r})\n"
            "try:\n"
            f"    runpy.run_path({str(helper)!r}, run_name='__main__')\n"
            "except BaseException:\n"
            f"    open({str(root / 'diagnostics/synthetic-child-error.txt')!r}, 'w').write(traceback.format_exc())\n"
            "    raise\n"
        )
        executable.chmod(0o700)
        yield (
            ProfileBootstrap(
                profile_id="synthetic",
                resource_url="https://synthetic.tail000.ts.net/mcp",
                identity_issuer="https://synthetic.tail000.ts.net:8443",
                state_dir=root / "state",
            ),
            executable,
        )


def recipe_for(bootstrap: ProfileBootstrap, owner: Any, executable: Path) -> Any:
    return NativeIdentityRecipe(
        ingress=TailscaleIngress(
            deployment=bootstrap,
            generation=owner.generation,
            cli_path=Path("/synthetic/tailscale"),
            daemon_path=Path("/synthetic/tailscaled"),
        ),
        pocket_path=executable,
        caddy_path=Path("/synthetic/caddy"),
        actor_port=19001,
        static_assets=("/_app/immutable/synthetic.js",),
    )


async def run_setup(
    prepared: Any,
    owner: Any,
    recipe: Any,
    store: MemorySecrets,
    *,
    startup_timeout: float = 10,
    config_override: RemoteMCPConfig | None = None,
    verify_receipt: IdentitySetupReceipt | None = None,
) -> Any:
    from moneybin.mcp.remote.private_identity_setup import provision_private_identity

    bootstrap = prepared.journal.bootstrap
    return await provision_private_identity(
        prepared,
        owner,
        recipe,
        encryption_key=SecretStr(ENCRYPTION),
        bootstrap_api_key=SecretStr(KEY),
        owner_spec=PocketOwnerSpec(
            owner_id=OWNER,
            username="synthetic-owner",
            first_name="Synthetic",
            display_name="Synthetic owner",
        ),
        config=config_override
        or RemoteMCPConfig.model_validate({
            "resource_url": bootstrap.resource_url,
            "identity_issuer": bootstrap.identity_issuer,
            "state_dir": bootstrap.state_dir,
            "upstream_client_id": CLIENT,
            "stop_grace_seconds": 0.25,
            "metadata_timeout_seconds": 5,
        }),
        store=store,
        startup_timeout=startup_timeout,
        verify_receipt=verify_receipt,
    )


def diagnostic(state: Path, name: str) -> Path:
    return state.parent / "diagnostics" / name


def assert_reaped(state: Path) -> None:
    pid = json.loads(diagnostic(state, "started.json").read_text())["pid"]
    with pytest.raises(ChildProcessError):
        os.waitpid(pid, os.WNOHANG)
    with pytest.raises(ProcessLookupError):
        os.kill(pid, 0)


async def test_check_passkeys_on_resume_reaps_private_child(
    isolated: tuple[ProfileBootstrap, Path],
) -> None:
    from moneybin.services.remote_access.identity_setup import VerifiedOwnerEnrollment

    bootstrap, executable = isolated
    store = MemorySecrets()
    with create_identity_setup(
        bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
    ) as (owner, prepared):
        receipt = await run_setup(
            prepared, owner, recipe_for(bootstrap, owner, executable), store
        )
        assert isinstance(receipt, IdentitySetupReceipt)
    store.events.clear()
    with resume_identity_setup(bootstrap=bootstrap) as (owner, prepared):
        proof = await run_setup(
            prepared,
            owner,
            recipe_for(bootstrap, owner, executable),
            store,
            verify_receipt=receipt,
        )
        assert proof == VerifiedOwnerEnrollment(receipt, 1)
        assert_reaped(bootstrap.state_dir)
    assert "write" not in store.events
    assert not (bootstrap.state_dir / "pocket.sock").exists()


@pytest.mark.parametrize("slash", [False, True])
async def test_provision_then_resume_exact_credentials_and_reap_children(
    isolated: tuple[ProfileBootstrap, Path],
    capfd: pytest.CaptureFixture[str],
    slash: bool,
) -> None:
    bootstrap, executable = isolated
    supplied = (
        bootstrap.model_copy(
            update={"identity_issuer": bootstrap.identity_issuer + "/"}
        )
        if slash
        else bootstrap
    )
    store = MemorySecrets()
    with create_identity_setup(
        bootstrap=supplied, owner_id=OWNER, client_id=CLIENT
    ) as (owner, prepared):
        journal = (
            bootstrap.state_dir / "identity-data/setup-journal.json"
        ).read_bytes()
        recipe = recipe_for(supplied, owner, executable)
        assert (
            recipe.pocket_environment(SecretStr(ENCRYPTION))["APP_URL"]
            == bootstrap.identity_issuer
        )
        try:
            receipt = await run_setup(
                prepared,
                owner,
                recipe,
                store,
                config_override=RemoteMCPConfig(
                    resource_url=supplied.resource_url,
                    identity_issuer=supplied.identity_issuer,
                    state_dir=supplied.state_dir,
                    upstream_client_id=CLIENT,
                    stop_grace_seconds=0.25,
                    metadata_timeout_seconds=5,
                ),
            )
        except IdentitySetupError:
            error_path = diagnostic(bootstrap.state_dir, "synthetic-child-error.txt")
            if error_path.exists():
                pytest.fail(error_path.read_text())
            raise
        assert (receipt.owner_id, receipt.client_id, receipt.secret_id) == (
            OWNER,
            CLIENT,
            SECRET_ID,
        )
        assert_reaped(bootstrap.state_dir)
        started = json.loads(
            diagnostic(bootstrap.state_dir, "started.json").read_text()
        )
        assert started["journal_exists"] is True
        assert started["argv"] == [str(executable)]
        assert "AMBIENT_SECRET" not in started["environment_keys"]
        assert "STATIC_API_KEY" in started["environment_keys"]
        assert (bootstrap.state_dir / "pocket.sock").exists()
    assert not (bootstrap.state_dir / "pocket.sock").exists()
    diagnostic(bootstrap.state_dir, "requests.jsonl").unlink()
    with resume_identity_setup(bootstrap=bootstrap) as (owner, prepared):
        receipt = await run_setup(
            prepared, owner, recipe_for(bootstrap, owner, executable), store
        )
        assert receipt.secret_id == SECRET_ID
        assert_reaped(bootstrap.state_dir)
        assert (
            bootstrap.state_dir / "identity-data/setup-journal.json"
        ).read_bytes() == journal
    requests = [
        json.loads(line)
        for line in diagnostic(bootstrap.state_dir, "requests.jsonl")
        .read_text()
        .splitlines()
    ]
    assert requests[0] == ["GET", "/healthz"]
    assert requests[1:3] == [
        ["GET", "/api/admin/application-configuration"],
        ["GET", "/api/application-configuration"],
    ]
    assert all(method == "GET" for method, _ in requests)
    assert store.events.count("write") == 1
    captured = capfd.readouterr()
    for secret in (ENCRYPTION, KEY, VALUE):
        assert secret not in captured.out + captured.err + repr(receipt)
    assert not (bootstrap.state_dir / "pocket.sock").exists()


@pytest.mark.parametrize("timeout", [0, -1, float("inf"), float("nan")])
async def test_invalid_startup_timeout_refuses_before_spawn(
    isolated: tuple[ProfileBootstrap, Path], timeout: float
) -> None:
    bootstrap, executable = isolated
    with create_identity_setup(
        bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
    ) as (owner, prepared):
        with pytest.raises(IdentitySetupError):
            await run_setup(
                prepared,
                owner,
                recipe_for(bootstrap, owner, executable),
                MemorySecrets(),
                startup_timeout=timeout,
            )
        assert not diagnostic(bootstrap.state_dir, "started.json").exists()


@pytest.mark.parametrize("drift", ["generation", "resource", "issuer", "state"])
async def test_mismatched_recipe_refuses_before_spawn(
    isolated: tuple[ProfileBootstrap, Path], drift: str
) -> None:
    bootstrap, executable = isolated
    with create_identity_setup(
        bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
    ) as (owner, prepared):
        recipe = recipe_for(bootstrap, owner, executable)
        if drift == "generation":
            ingress = replace(recipe.ingress, generation="a" * 32)
        else:
            values = {
                "resource": {
                    "resource_url": "https://synthetic.tail000.ts.net:10000/mcp"
                },
                "issuer": {"identity_issuer": "https://synthetic.tail000.ts.net:10000"},
                "state": {"state_dir": bootstrap.state_dir / "other"},
            }
            ingress = replace(
                recipe.ingress, deployment=bootstrap.model_copy(update=values[drift])
            )
        with pytest.raises(IdentitySetupError):
            await run_setup(
                prepared, owner, replace(recipe, ingress=ingress), MemorySecrets()
            )
        assert not diagnostic(bootstrap.state_dir, "started.json").exists()


@pytest.mark.parametrize(
    "mode",
    [
        "no-socket",
        "die-before-socket",
        "fail-provider",
        "unsafe-socket",
        "health-not-ready",
        "health-redirect",
        "die-during-health",
        "die-during-provision",
        "die-after-provision",
    ],
)
async def test_startup_and_provider_failures_reap_exact_child_keep_journal(
    isolated: tuple[ProfileBootstrap, Path], mode: str
) -> None:
    bootstrap, executable = isolated
    with create_identity_setup(
        bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
    ) as (owner, prepared):
        (bootstrap.state_dir / mode).touch()
        with pytest.raises(IdentitySetupError) as caught:
            await run_setup(
                prepared,
                owner,
                recipe_for(bootstrap, owner, executable),
                MemorySecrets(),
                startup_timeout=2,
            )
        assert KEY not in str(caught.value)
        assert_reaped(bootstrap.state_dir)
    assert (bootstrap.state_dir / "identity-data/setup-journal.json").exists()
    socket = bootstrap.state_dir / "pocket.sock"
    if mode == "unsafe-socket":
        assert socket.read_text() == "unknown synthetic endpoint"
    else:
        assert not socket.exists()


async def test_cancel_during_provision_stops_and_reaps_before_propagating(
    isolated: tuple[ProfileBootstrap, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bootstrap, executable = isolated
    entered = asyncio.Event()
    provision = PreparedIdentitySetup.provision

    async def observe_provision(self: PreparedIdentitySetup, **kwargs: Any) -> Any:
        entered.set()
        return await provision(self, **kwargs)

    monkeypatch.setattr(PreparedIdentitySetup, "provision", observe_provision)
    with create_identity_setup(
        bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
    ) as (owner, prepared):
        (bootstrap.state_dir / "delay-provider").touch()
        task = asyncio.create_task(
            run_setup(
                prepared,
                owner,
                recipe_for(bootstrap, owner, executable),
                MemorySecrets(),
            )
        )
        async with asyncio.timeout(10):
            await entered.wait()
        assert not task.done()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert_reaped(bootstrap.state_dir)
    assert not (bootstrap.state_dir / "pocket.sock").exists()


async def test_retry_only_private_readiness_before_provisioning(
    isolated: tuple[ProfileBootstrap, Path],
) -> None:
    bootstrap, executable = isolated
    with create_identity_setup(
        bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
    ) as (owner, prepared):
        (bootstrap.state_dir / "health-not-ready").touch()
        (bootstrap.state_dir / "health-eventually-ready").touch()
        await run_setup(
            prepared, owner, recipe_for(bootstrap, owner, executable), MemorySecrets()
        )
    requests = [
        json.loads(line)
        for line in diagnostic(bootstrap.state_dir, "requests.jsonl")
        .read_text()
        .splitlines()
    ]
    first_provision = requests.index(["GET", "/api/admin/application-configuration"])
    assert first_provision >= 2
    assert all(path == "/healthz" for _, path in requests[:first_provision])
    assert requests.count(["POST", "/api/admin/clients"]) == 1


@pytest.mark.parametrize("endpoint", ["file", "symlink"])
async def test_occupied_endpoint_is_preserved_without_spawning(
    isolated: tuple[ProfileBootstrap, Path], endpoint: str
) -> None:
    bootstrap, executable = isolated
    with create_identity_setup(
        bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
    ) as (owner, prepared):
        socket = bootstrap.state_dir / "pocket.sock"
        unknown = bootstrap.state_dir / "unknown"
        unknown.write_text("untouched synthetic file")
        if endpoint == "file":
            socket.write_text("unknown synthetic endpoint")
        else:
            socket.symlink_to(unknown)
        before = socket.lstat()
        with pytest.raises(IdentitySetupError):
            await run_setup(
                prepared,
                owner,
                recipe_for(bootstrap, owner, executable),
                MemorySecrets(),
            )
        assert not diagnostic(bootstrap.state_dir, "started.json").exists()
        assert socket.lstat().st_ino == before.st_ino
    assert unknown.read_text() == "untouched synthetic file"
    assert socket.is_symlink() if endpoint == "symlink" else socket.is_file()


async def test_long_absolute_transport_path_refuses_before_spawn(
    isolated: tuple[ProfileBootstrap, Path],
) -> None:
    bootstrap, executable = isolated
    bootstrap = bootstrap.model_copy(
        update={"state_dir": bootstrap.state_dir.with_name("state-" + "s" * 100)}
    )
    with create_identity_setup(
        bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
    ) as (owner, prepared):
        with pytest.raises(IdentitySetupError):
            await run_setup(
                prepared,
                owner,
                recipe_for(bootstrap, owner, executable),
                MemorySecrets(),
            )
        assert not diagnostic(bootstrap.state_dir, "started.json").exists()


@pytest.mark.parametrize(
    "binding", ["stale-prepared", "missing-lifetime", "other-owner", "borrowed"]
)
async def test_unbound_prepared_or_owner_refuses_before_spawn(
    isolated: tuple[ProfileBootstrap, Path], binding: str
) -> None:
    bootstrap, executable = isolated
    with create_identity_setup(
        bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
    ) as (_, previous):
        pass
    with ExitStack() as contexts:
        if binding == "missing-lifetime":
            owner = contexts.enter_context(ProfileOwnership(bootstrap.state_dir))
            prepared = PreparedIdentitySetup.open(bootstrap=bootstrap, ownership=owner)
        else:
            owner, prepared = contexts.enter_context(
                resume_identity_setup(bootstrap=bootstrap)
            )
        if binding == "stale-prepared":
            prepared = previous
        if binding == "borrowed":
            lifetime_fd = owner.duplicate_lifetime_fd()
            assert lifetime_fd is not None
            owner = contexts.enter_context(
                ProfileOwnership.borrow(
                    bootstrap.state_dir,
                    generation=owner.generation,
                    lock_fd=owner.duplicate_lock_fd(),
                    lifetime_fd=lifetime_fd,
                    profile_dir=owner.profile_dir,
                )
            )
            prepared = PreparedIdentitySetup.open(bootstrap=bootstrap, ownership=owner)
        if binding == "other-owner":
            with ProfileOwnership(
                bootstrap.state_dir.with_name("other-state")
            ) as other:
                with pytest.raises(IdentitySetupError):
                    await run_setup(
                        prepared,
                        other,
                        recipe_for(bootstrap, owner, executable),
                        MemorySecrets(),
                    )
        else:
            with pytest.raises(IdentitySetupError):
                await run_setup(
                    prepared,
                    owner,
                    recipe_for(bootstrap, owner, executable),
                    MemorySecrets(),
                )
        assert not diagnostic(bootstrap.state_dir, "started.json").exists()


async def test_malformed_readiness_response_fails_after_one_attempt(
    isolated: tuple[ProfileBootstrap, Path],
) -> None:
    bootstrap, executable = isolated
    with create_identity_setup(
        bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
    ) as (owner, prepared):
        (bootstrap.state_dir / "malformed-health").touch()
        with pytest.raises(IdentitySetupError):
            await run_setup(
                prepared,
                owner,
                recipe_for(bootstrap, owner, executable),
                MemorySecrets(),
                startup_timeout=2,
            )
        assert_reaped(bootstrap.state_dir)
    requests = (
        diagnostic(bootstrap.state_dir, "malformed-requests").read_text().splitlines()
    )
    assert requests == ["GET /healthz HTTP/1.1"]


async def test_caller_cancellation_survives_provider_unwind_error(
    isolated: tuple[ProfileBootstrap, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    bootstrap, executable = isolated
    entered = asyncio.Event()

    async def failing_unwind(*args: Any, **kwargs: Any) -> Any:
        entered.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            raise IdentitySetupError("synthetic-private-cleanup-detail") from None

    monkeypatch.setattr(PreparedIdentitySetup, "provision", failing_unwind)
    with create_identity_setup(
        bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
    ) as (owner, prepared):
        task = asyncio.create_task(
            run_setup(
                prepared,
                owner,
                recipe_for(bootstrap, owner, executable),
                MemorySecrets(),
            )
        )
        async with asyncio.timeout(10):
            await entered.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError) as caught:
            await task
        assert_reaped(bootstrap.state_dir)
        notes = " ".join(getattr(caught.value, "__notes__", []))
        assert "cleanup" in notes
        assert "synthetic-private-cleanup-detail" not in notes


async def test_exit_after_bind_preserves_unknown_socket_and_reports_recovery(
    isolated: tuple[ProfileBootstrap, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    bootstrap, executable = isolated
    # Delay the first observation to exercise a real child exiting after bind.
    wait_ready = private_identity_setup._wait_ready  # pyright: ignore[reportPrivateUsage]

    async def after_exit(*args: Any, **kwargs: Any) -> None:
        child = args[2]
        async with asyncio.timeout(10):
            while child.process.poll() is None:
                await asyncio.sleep(0.01)
        await wait_ready(*args, **kwargs)

    monkeypatch.setattr(private_identity_setup, "_wait_ready", after_exit)
    with create_identity_setup(
        bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
    ) as (owner, prepared):
        (bootstrap.state_dir / "exit-after-bind").touch()
        with pytest.raises(IdentitySetupError, match="[Rr]ecovery"):
            await run_setup(
                prepared,
                owner,
                recipe_for(bootstrap, owner, executable),
                MemorySecrets(),
            )
        assert_reaped(bootstrap.state_dir)
        assert (bootstrap.state_dir / "pocket.sock").is_socket()
    assert (bootstrap.state_dir / "pocket.sock").is_socket()
    assert (bootstrap.state_dir / "identity-data/setup-journal.json").is_file()


async def test_replaced_registered_endpoint_reports_recovery_without_deleting(
    isolated: tuple[ProfileBootstrap, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    bootstrap, executable = isolated
    provision = PreparedIdentitySetup.provision

    async def replace_after_provision(self: Any, **kwargs: Any) -> Any:
        receipt = await provision(self, **kwargs)
        socket = bootstrap.state_dir / "pocket.sock"
        socket.unlink()
        socket.write_text("synthetic replacement must survive")
        return receipt

    monkeypatch.setattr(PreparedIdentitySetup, "provision", replace_after_provision)
    with create_identity_setup(
        bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
    ) as (owner, prepared):
        with pytest.raises(IdentitySetupError, match="[Rr]ecovery"):
            await run_setup(
                prepared,
                owner,
                recipe_for(bootstrap, owner, executable),
                MemorySecrets(),
            )
        assert_reaped(bootstrap.state_dir)
    assert (bootstrap.state_dir / "pocket.sock").read_text() == (
        "synthetic replacement must survive"
    )


@pytest.mark.parametrize("stored", [VALUE, "{malformed-synthetic-record"])
async def test_invalid_stored_credentials_preserve_recovery_error_and_reap(
    isolated: tuple[ProfileBootstrap, Path], stored: str
) -> None:
    bootstrap, executable = isolated
    store = MemorySecrets()
    store.set_remote_key(REMOTE_MCP_OIDC_CLIENT_SECRET, stored, profile="synthetic")
    values = dict(store.values)
    with create_identity_setup(
        bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
    ) as (owner, prepared):
        with pytest.raises(IdentitySetupError) as caught:
            await run_setup(
                prepared, owner, recipe_for(bootstrap, owner, executable), store
            )
        assert (
            str(caught.value) == "Local identity credentials require explicit recovery."
        )
        assert_reaped(bootstrap.state_dir)
    assert store.values == values
    assert store.events.count("write") == 1
    assert not (bootstrap.state_dir / "pocket.sock").exists()


async def test_registration_rejects_socket_replaced_after_readiness_lstat(
    isolated: tuple[ProfileBootstrap, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    bootstrap, executable = isolated
    replacement_identity: tuple[int, int] | None = None
    with (
        ExitStack() as replacements,
        create_identity_setup(
            bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
        ) as (owner, prepared),
    ):
        record_socket = owner.record_socket

        def replace_before_registration(path: Path, **kwargs: Any) -> None:
            nonlocal replacement_identity
            if replacement_identity is None:
                path.rename(path.with_name("retired-synthetic.sock"))
                replacement = replacements.enter_context(
                    socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                )
                replacement.bind(str(path))
                path.chmod(0o600)
                info = path.lstat()
                replacement_identity = (info.st_dev, info.st_ino)
            record_socket(path, **kwargs)

        monkeypatch.setattr(owner, "record_socket", replace_before_registration)
        with pytest.raises(IdentitySetupError):
            await run_setup(
                prepared,
                owner,
                recipe_for(bootstrap, owner, executable),
                MemorySecrets(),
                startup_timeout=2,
            )
        assert_reaped(bootstrap.state_dir)
    info = (bootstrap.state_dir / "pocket.sock").lstat()
    assert (info.st_dev, info.st_ino) == replacement_identity


@pytest.mark.parametrize("timeout", [0, -1, float("nan"), float("inf")])
@pytest.mark.parametrize("method", ["copy", "construct"])
async def test_forged_stop_grace_refuses_before_spawn(
    isolated: tuple[ProfileBootstrap, Path],
    monkeypatch: pytest.MonkeyPatch,
    timeout: float,
    method: str,
) -> None:
    bootstrap, executable = isolated
    valid = RemoteMCPConfig.model_validate({
        "resource_url": bootstrap.resource_url,
        "identity_issuer": bootstrap.identity_issuer,
        "state_dir": bootstrap.state_dir,
        "upstream_client_id": CLIENT,
    })
    fields: dict[str, Any] = {**valid.model_dump(), "stop_grace_seconds": timeout}
    config = (
        valid.model_copy(update={"stop_grace_seconds": timeout})
        if method == "copy"
        else RemoteMCPConfig.model_construct(**fields)
    )

    def forbidden_launch(*args: Any, **kwargs: Any) -> Any:
        pytest.fail("Invalid shutdown configuration reached child launch.")

    monkeypatch.setattr(private_identity_setup.OwnedProcess, "launch", forbidden_launch)
    with create_identity_setup(
        bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
    ) as (owner, prepared):
        with pytest.raises(IdentitySetupError):
            await run_setup(
                prepared,
                owner,
                recipe_for(bootstrap, owner, executable),
                MemorySecrets(),
                config_override=config,
            )
        assert not diagnostic(bootstrap.state_dir, "started.json").exists()


async def test_replaced_registered_socket_survives_outer_cleanup(
    isolated: tuple[ProfileBootstrap, Path],
) -> None:
    bootstrap, executable = isolated
    with create_identity_setup(
        bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
    ) as (owner, prepared):
        await run_setup(
            prepared, owner, recipe_for(bootstrap, owner, executable), MemorySecrets()
        )
        socket = bootstrap.state_dir / "pocket.sock"
        socket.unlink()
        socket.write_text("synthetic replacement must survive")
    assert socket.read_text() == "synthetic replacement must survive"


async def test_repeated_cancellation_keeps_event_loop_live_until_child_reaped(
    isolated: tuple[ProfileBootstrap, Path],
) -> None:
    bootstrap, executable = isolated
    with create_identity_setup(
        bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
    ) as (owner, prepared):
        (bootstrap.state_dir / "no-socket").touch()
        (bootstrap.state_dir / "ignore-term").touch()
        task = asyncio.create_task(
            run_setup(
                prepared,
                owner,
                recipe_for(bootstrap, owner, executable),
                MemorySecrets(),
            )
        )
        async with asyncio.timeout(10):
            while not diagnostic(bootstrap.state_dir, "started.json").exists():
                await asyncio.sleep(0.01)
        task.cancel()
        await asyncio.sleep(0.05)
        assert not task.done()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert_reaped(bootstrap.state_dir)


async def test_enrolled_provision_and_resume_private_child(
    isolated: tuple[ProfileBootstrap, Path], capfd: pytest.CaptureFixture[str]
) -> None:
    from moneybin.services.remote_access.enrollment import load_enrollment
    from tests.moneybin.test_mcp.remote.test_node_state import (
        _metadata,  # pyright: ignore[reportPrivateUsage]  # synthetic FileStore
        _wire,  # pyright: ignore[reportPrivateUsage]  # synthetic FileStore
        _write_state,  # pyright: ignore[reportPrivateUsage]  # synthetic FileStore
    )

    bootstrap, executable = isolated
    store = MemorySecrets()
    for fresh in (True, False):
        with (
            create_identity_setup(bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT)
            if fresh
            else resume_identity_setup(bootstrap=bootstrap)
        ) as (owner, prepared):
            recipe = recipe_for(bootstrap, owner, executable)
            if fresh:
                _write_state(
                    owner,
                    _wire(
                        _metadata(
                            config=recipe.ingress.expected_private_bootstrap_config()
                        )
                    ),
                )
            result = await private_identity_setup.provision_enrolled_identity(
                prepared,
                owner,
                recipe,
                store=store,
                new_node_id="node-a" if fresh else None,
                owner_spec=PocketOwnerSpec(
                    owner_id=OWNER,
                    username="synthetic-owner",
                    first_name="Synthetic",
                    display_name="Synthetic owner",
                ),
                config=RemoteMCPConfig(
                    resource_url=bootstrap.resource_url,
                    identity_issuer=bootstrap.identity_issuer,
                    state_dir=bootstrap.state_dir,
                    upstream_client_id=CLIENT,
                ),
                startup_timeout=10,
            )
            assert isinstance(result, IdentitySetupReceipt)
            assert result.secret_id == SECRET_ID
            assert_reaped(bootstrap.state_dir)
            key = load_enrollment(store, prepared.journal).encryption_key
            captured = capfd.readouterr()
            assert key.get_secret_value() not in captured.out + captured.err + repr(
                result
            )
            assert store.events.count("write") == 2
        assert not (bootstrap.state_dir / "pocket.sock").exists()
