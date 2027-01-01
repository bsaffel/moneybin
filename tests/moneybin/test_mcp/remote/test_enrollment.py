"""Enrollment persistence without a real secret backend or a running companion."""

import json
from pathlib import Path
from unittest.mock import patch

import pytest
from pydantic import SecretStr

from moneybin.secrets import SecretUnavailableError
from moneybin.services.remote_access.identity_setup import create_identity_setup
from moneybin.services.remote_access.models import ProfileBootstrap
from tests.moneybin.test_mcp.remote.test_identity_setup import MemorySecrets
from tests.moneybin.test_mcp.remote.test_pocket import CLIENT, OWNER

NAME = "remote-mcp:enrollment"
KEY = SecretStr("synthetic-pocket-encryption-key-only")


@pytest.fixture
def bootstrap(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> ProfileBootstrap:
    home = tmp_path.resolve()
    monkeypatch.setenv("MONEYBIN_HOME", str(home))
    directory = home / "profiles" / "synthetic"
    directory.mkdir(parents=True, mode=0o700)
    (directory / "config.yaml").write_text("")
    return ProfileBootstrap(
        profile_id="synthetic",
        resource_url="https://synthetic.tail000.ts.net/mcp",
        identity_issuer="https://synthetic.tail000.ts.net:8443",
        state_dir=home / "state",
    )


def test_pocket_setup_pins_once_and_resumes_either_spelling(
    bootstrap: ProfileBootstrap,
) -> None:
    from moneybin.services.remote_access.enrollment import (
        load_enrollment,
        save_enrollment,
    )
    from moneybin.services.remote_access.identity_setup import resume_identity_setup

    supplied = bootstrap.model_copy(
        update={"identity_issuer": bootstrap.identity_issuer + "/"}
    )
    store = MemorySecrets()
    with create_identity_setup(
        bootstrap=supplied, owner_id=OWNER, client_id=CLIENT
    ) as (owner, prepared):
        assert prepared.journal.bootstrap == bootstrap
        saved = save_enrollment(
            store, owner, prepared, node_id="node-a", encryption_key=KEY
        )
    path = bootstrap.state_dir / "identity-data/setup-journal.json"
    original = path.read_bytes()
    for spelling in (bootstrap, supplied):
        with resume_identity_setup(bootstrap=spelling) as (_, resumed):
            assert resumed.journal.bootstrap == bootstrap
            assert load_enrollment(store, resumed.journal) == saved
        assert path.read_bytes() == original
    assert store.events.count("write") == 1


def test_incompatible_pocket_pin_is_not_rebound(bootstrap: ProfileBootstrap) -> None:
    from moneybin.services.remote_access.enrollment import (
        Enrollment,
        EnrollmentError,
        read_enrollment,
    )
    from moneybin.services.remote_access.identity_setup import resume_identity_setup
    from moneybin.services.remote_access.setup_journal import (
        SetupJournal,
        SetupJournalError,
    )
    from moneybin.services.remote_access.supervisor import ProfileOwnership

    old = bootstrap.model_copy(
        update={"identity_issuer": bootstrap.identity_issuer + "/"}
    )
    with ProfileOwnership(old.state_dir) as owner:
        SetupJournal.create(
            bootstrap=old, ownership=owner, owner_id=OWNER, client_id=CLIENT
        )
    path = bootstrap.state_dir / "identity-data/setup-journal.json"
    original = path.read_bytes()
    store = MemorySecrets()
    encoded = Enrollment(node_id="node-a", encryption_key=KEY).encode(
        old.finalize(owner_subject=OWNER), CLIENT
    )
    store.values[NAME] = encoded
    with pytest.raises(EnrollmentError):
        read_enrollment(store, bootstrap.finalize(owner_subject=OWNER), CLIENT)
    for spelling in (old, bootstrap):
        with pytest.raises(SetupJournalError):
            with resume_identity_setup(bootstrap=spelling):
                pytest.fail("incompatible Pocket ID issuer resumed")
        assert path.read_bytes() == original
    assert store.values == {NAME: encoded}
    assert "write" not in store.events


def test_bound_round_trip(bootstrap: ProfileBootstrap) -> None:
    from moneybin.services.remote_access.enrollment import (
        load_enrollment,
        save_enrollment,
    )

    store = MemorySecrets()
    with create_identity_setup(
        bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
    ) as (owner, prepared):
        saved = save_enrollment(
            store, owner, prepared, node_id="node-a", encryption_key=KEY
        )
        assert store.events == ["read", "write", "read"]
        assert set(store.values) == {NAME}
        assert KEY.get_secret_value() not in repr(saved)
        assert "node-a" not in repr(saved)
        assert saved.node_id == "node-a" and saved.encryption_key == KEY
        assert load_enrollment(store, prepared.journal) == saved
        assert (
            KEY.get_secret_value()
            not in (
                bootstrap.state_dir / "identity-data" / "setup-journal.json"
            ).read_text()
        )
        assert store.events.count("write") == 1


@pytest.mark.parametrize(
    "case",
    [
        "version",
        "boolean",
        "digest",
        "client",
        "secret",
        "blank",
        "node",
        "duplicate",
        "unexpected",
        "huge",
        "missing",
        "foreign",
        "legacy",
        "wrong-store",
    ],
)
def test_malformed_or_mismatched_never_repairs(
    bootstrap: ProfileBootstrap, case: str
) -> None:
    from moneybin.services.remote_access.enrollment import (
        EnrollmentError,
        load_enrollment,
        save_enrollment,
    )

    store = MemorySecrets()
    with create_identity_setup(
        bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
    ) as (owner, prepared):
        save_enrollment(store, owner, prepared, node_id="node-a", encryption_key=KEY)
        raw = store.values[NAME]
        record = json.loads(raw)
        changes = {
            "version": {"version": 2},
            "boolean": {"version": True},
            "digest": {"deployment_digest": "b" * 64},
            "client": {"client_id": OWNER},
            "secret": {"encryption_key": 123},
            "blank": {"encryption_key": " " * 32},
            "node": {"node_id": "node\na"},
            "unexpected": {"extra": True},
        }
        record.update(changes.get(case, {}))
        store.values[NAME] = json.dumps(record)
        journal = prepared.journal
        if case == "duplicate":
            store.values[NAME] = '{"version":1,' + raw[1:]
        elif case == "huge":
            store.values[NAME] = " " * 20000 + raw
        elif case == "missing":
            store.values.clear()
        elif case == "legacy":
            store.values[NAME] = KEY.get_secret_value()
        elif case == "foreign":
            from dataclasses import replace

            journal = replace(journal, owner_id=CLIENT)
        elif case == "wrong-store":
            store = MemorySecrets("foreign")
            store.values[NAME] = raw
        baseline = dict(store.values)
        store.events.clear()
        with pytest.raises(EnrollmentError) as error:
            load_enrollment(store, journal)
        assert KEY.get_secret_value() not in str(error.value)
        assert store.values == baseline and "write" not in store.events


@pytest.mark.parametrize(
    "case", ["occupied", "denied", "expired", "readback", "invalid-node", "short"]
)
def test_fresh_enrollment_refuses_unsafe_writes(
    bootstrap: ProfileBootstrap, case: str
) -> None:
    from moneybin.services.remote_access.enrollment import (
        EnrollmentError,
        save_enrollment,
    )

    store = MemorySecrets()
    with create_identity_setup(
        bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
    ) as (owner, prepared):
        if case == "occupied":
            store.values[NAME] = "foreign"
        if case == "denied":
            store.read_error = SecretUnavailableError("sensitive diagnostic")
        if case == "expired":
            owner.close()

        def corrupt(name: str, value: str) -> None:
            store.values[name] = "corrupt"
            store.events.append("write")

        with (
            patch.object(
                store,
                "set_key",
                side_effect=corrupt if case == "readback" else store.set_key,
            ),
            pytest.raises(EnrollmentError) as error,
        ):
            save_enrollment(
                store,
                owner,
                prepared,
                node_id=" " if case == "invalid-node" else "node-a",
                encryption_key=SecretStr("tiny") if case == "short" else KEY,
            )
        assert "sensitive" not in str(error.value)
        assert store.events.count("write") == int(case == "readback")


@pytest.mark.parametrize(
    "case",
    [
        "fresh",
        "resume",
        "wrong-node",
        "public",
        "missing",
        "provider-exists",
        "changed-client",
        "changed-owner",
        "wrong-generation",
    ],
)
def test_private_preparation_and_repeat_runtime(
    bootstrap: ProfileBootstrap, case: str
) -> None:
    from dataclasses import replace

    from moneybin.mcp.remote.native_session import NativeRuntime
    from moneybin.mcp.remote.private_identity_setup import prepare_enrolled_identity
    from moneybin.services.remote_access.enrollment import EnrollmentError
    from moneybin.services.remote_access.identity_setup import resume_identity_setup
    from tests.moneybin.test_mcp.remote.test_node_state import (
        _metadata,  # pyright: ignore[reportPrivateUsage]  # synthetic FileStore
        _wire,  # pyright: ignore[reportPrivateUsage]  # synthetic FileStore
        _write_state,  # pyright: ignore[reportPrivateUsage]  # synthetic FileStore
    )
    from tests.moneybin.test_mcp.remote.test_private_identity_setup import recipe_for

    store = MemorySecrets()
    with create_identity_setup(
        bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
    ) as (owner, prepared):
        recipe = recipe_for(bootstrap, owner, Path("/synthetic/pocket"))
        config = recipe.ingress.expected_private_bootstrap_config()
        if case == "public":
            config["AllowFunnel"] = {"synthetic.tail000.ts.net:8443": True}
        _write_state(owner, _wire(_metadata(config=config)))
        if case == "provider-exists":
            (bootstrap.state_dir / "identity-data" / "existing.db").touch()
        if case in {"provider-exists", "public", "wrong-node"}:
            with pytest.raises(EnrollmentError):
                prepare_enrolled_identity(
                    prepared,
                    owner,
                    recipe,
                    store,
                    new_node_id="other" if case == "wrong-node" else "node-a",
                )
            assert not store.values
            return
        first = prepare_enrolled_identity(
            prepared, owner, recipe, store, new_node_id="node-a"
        )
        assert len(first.get_secret_value()) >= 32
        assert store.events.count("write") == 1
    with resume_identity_setup(bootstrap=bootstrap) as (owner, prepared):
        current = recipe_for(bootstrap, owner, Path("/synthetic/pocket"))
        if case == "missing":
            store.values.clear()
            with pytest.raises(EnrollmentError):
                prepare_enrolled_identity(prepared, owner, current, store)
            assert store.events.count("write") == 1
            return
        assert prepare_enrolled_identity(prepared, owner, current, store) == first
        deployed = bootstrap.finalize(
            owner_subject=CLIENT if case == "changed-owner" else OWNER
        )
        runtime_recipe = replace(
            current,
            ingress=replace(
                current.ingress,
                deployment=deployed,
                generation=recipe.ingress.generation
                if case == "wrong-generation"
                else owner.generation,
            ),
        )
        with patch(
            "moneybin.mcp.remote.native_session.SecretStore.for_remote",
            return_value=store,
        ) as factory:
            if case in {"changed-client", "changed-owner", "wrong-generation"}:
                with pytest.raises(EnrollmentError):
                    NativeRuntime.from_enrollment(
                        owner,
                        runtime_recipe,
                        OWNER if case == "changed-client" else CLIENT,
                    )
                if case == "wrong-generation":
                    factory.assert_not_called()
            else:
                runtime = NativeRuntime.from_enrollment(owner, runtime_recipe, CLIENT)
                assert runtime.node_id == "node-a" and runtime.encryption_key == first
                factory.assert_called_once_with("synthetic")
                assert first.get_secret_value() not in repr(runtime)
        assert store.events.count("write") == 1


def test_resume_cannot_replace_missing_enrollment(bootstrap: ProfileBootstrap) -> None:
    from moneybin.services.remote_access.enrollment import (
        EnrollmentError,
        save_enrollment,
    )
    from moneybin.services.remote_access.identity_setup import resume_identity_setup

    store = MemorySecrets()
    with create_identity_setup(bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT):
        pass
    with (
        resume_identity_setup(bootstrap=bootstrap) as (owner, prepared),
        pytest.raises(EnrollmentError),
    ):
        save_enrollment(store, owner, prepared, node_id="node-a", encryption_key=KEY)
    assert not store.values


@pytest.mark.parametrize(
    "case",
    ["create", "resume", "verify", "verify-new", "missing", "bad-owner", "bad-timeout"],
)
async def test_provision_uses_verified_enrollment(
    bootstrap: ProfileBootstrap, case: str
) -> None:
    from moneybin.config import RemoteMCPConfig
    from moneybin.mcp.remote import private_identity_setup as setup
    from moneybin.services.remote_access.enrollment import (
        EnrollmentError,
        load_enrollment,
    )
    from moneybin.services.remote_access.identity_setup import (
        IdentitySetupError,
        IdentitySetupReceipt,
    )
    from moneybin.services.remote_access.pocket import PocketOwnerSpec
    from tests.moneybin.test_mcp.remote.test_node_state import (
        _metadata,  # pyright: ignore[reportPrivateUsage]  # synthetic FileStore
        _wire,  # pyright: ignore[reportPrivateUsage]  # synthetic FileStore
        _write_state,  # pyright: ignore[reportPrivateUsage]  # synthetic FileStore
    )
    from tests.moneybin.test_mcp.remote.test_private_identity_setup import recipe_for

    store = MemorySecrets()
    with create_identity_setup(
        bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
    ) as (owner, prepared):
        recipe = recipe_for(bootstrap, owner, Path("/synthetic/pocket"))
        _write_state(
            owner,
            _wire(_metadata(config=recipe.ingress.expected_private_bootstrap_config())),
        )
        if case in {"resume", "verify"}:
            setup.prepare_enrolled_identity(
                prepared, owner, recipe, store, new_node_id="node-a"
            )
        receipt = IdentitySetupReceipt(OWNER, CLIENT, "synthetic")
        with patch.object(
            setup, "provision_private_identity", return_value=receipt
        ) as run:
            operation = setup.provision_enrolled_identity(
                prepared,
                owner,
                recipe,
                store=store,
                new_node_id=None
                if case in {"resume", "verify", "missing"}
                else "node-a",
                verify_receipt=receipt if case in {"verify", "verify-new"} else None,
                owner_spec=PocketOwnerSpec(
                    owner_id=CLIENT if case == "bad-owner" else OWNER,
                    username="synthetic",
                ),
                config=RemoteMCPConfig(
                    resource_url=bootstrap.resource_url,
                    identity_issuer=bootstrap.identity_issuer,
                    state_dir=bootstrap.state_dir,
                ),
                startup_timeout=0 if case == "bad-timeout" else 3,
            )
            if case in {"bad-owner", "bad-timeout", "missing", "verify-new"}:
                with pytest.raises((IdentitySetupError, EnrollmentError)):
                    await operation
                run.assert_not_called()
                assert not store.values
                return
            assert await operation == receipt
            assert run.await_args is not None
            if case == "verify":
                assert run.await_args.kwargs["verify_receipt"] == receipt
            assert (
                run.await_args.kwargs["encryption_key"]
                == load_enrollment(store, prepared.journal).encryption_key
            )
            assert (
                run.await_args.kwargs["bootstrap_api_key"]
                != run.await_args.kwargs["encryption_key"]
            )
            assert store.events.count("write") == 1


@pytest.mark.parametrize(
    "case", ["ok", "bad-pin", "missing-assets", "missing-key", "udp-denied"]
)
def test_guardian_resolves_release_and_enrollment(
    bootstrap: ProfileBootstrap, case: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    import hashlib
    import socket

    from moneybin.config import RemoteMCPConfig
    from moneybin.mcp.remote import native_session as native
    from moneybin.mcp.remote.guardian_job import HandoffError
    from moneybin.mcp.remote.worker import WorkerSpec
    from moneybin.services.remote_access.enrollment import (
        EnrollmentError,
        save_enrollment,
    )

    root = bootstrap.state_dir.parent
    directory = root / "native"
    directory.mkdir()
    pins: dict[str, str] = {}
    for name in ("tailscale", "tailscaled", "pocket-id", "caddy"):
        binary = directory / name
        binary.write_bytes(name.encode())
        binary.chmod(0o700)
        pins[name] = hashlib.sha256(name.encode()).hexdigest()
    if case == "bad-pin":
        pins["caddy"] = "0" * 64
    monkeypatch.setattr(native, "__file__", str(root / "native_session.py"))
    monkeypatch.setattr(native, "COMPANION_SHA256", pins)
    monkeypatch.setattr(
        native,
        "POCKET_ASSETS",
        () if case == "missing-assets" else ("/_app/immutable/synthetic.js",),
    )
    store = MemorySecrets()
    with create_identity_setup(
        bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
    ) as (owner, prepared):
        if case != "missing-key":
            save_enrollment(
                store, owner, prepared, node_id="node-a", encryption_key=KEY
            )
        deployment = bootstrap.finalize(owner_subject=OWNER)
        spec = WorkerSpec(
            deployment=deployment,
            config=RemoteMCPConfig(
                enabled=True,
                resource_url=bootstrap.resource_url,
                identity_issuer=bootstrap.identity_issuer,
                state_dir=bootstrap.state_dir,
                owner_subject=OWNER,
                upstream_client_id=CLIENT,
            ),
            database_path=root / "unused.duckdb",
            approved_redirect_uris=("https://claude.ai/api/mcp/auth_callback",),
        )
        store.events.clear()
        with (
            patch.object(native.SecretStore, "for_remote", return_value=store),
            patch.object(socket, "socket") as udp,
        ):
            actor = udp.return_value.__enter__.return_value
            actor.getsockname.return_value = ("127.0.0.1", 23456)
            if case == "udp-denied":
                actor.bind.side_effect = PermissionError
            if case == "ok":
                runtime = native.resolve_runtime(owner, spec)
                assert runtime.recipe.ingress.generation == owner.generation
                assert runtime.recipe.ingress.cli_path == directory / "tailscale"
                assert runtime.recipe.actor_port == 23456
                udp.assert_called_once_with(socket.AF_INET, socket.SOCK_DGRAM)
                actor.bind.assert_called_once_with(("127.0.0.1", 0))
                assert runtime.encryption_key == KEY and runtime.node_id == "node-a"
                assert store.events == ["read"]
            else:
                with pytest.raises((
                    EnrollmentError,
                    HandoffError,
                    ValueError,
                    OSError,
                )):
                    native.resolve_runtime(owner, spec)
                assert store.events == (["read"] if case == "missing-key" else [])


async def test_guardian_default_resolver() -> None:
    import socket

    from moneybin.mcp.remote import native_session as native

    with (
        patch.object(socket, "socket"),
        patch.object(native, "serve_guardian") as serve,
    ):
        await native.run_guardian("/private/tmp/mbjob-synthetic/session.sock", "a" * 64)
        assert serve.await_args is not None
        assert serve.await_args.args[2] is native.resolve_runtime


@pytest.mark.parametrize("case", ["ok", "extra", "failed", "unisolated", "term"])
def test_guardian_process_entry(case: str) -> None:
    import signal
    from types import SimpleNamespace

    from moneybin.mcp.remote import native_session as native

    args = ["guardian", "/private/tmp/mbjob-private/session.sock", "a" * 64]
    if case == "extra":
        args.append("untrusted")
    previous = signal.getsignal(signal.SIGTERM)

    async def run(endpoint: str, binding: str) -> None:
        import asyncio

        if case == "failed":
            raise EnrollmentError("private diagnostic")
        if case == "term":
            asyncio.get_running_loop().call_soon(signal.raise_signal, signal.SIGTERM)
            await asyncio.wait_for(asyncio.Event().wait(), 1)

    from moneybin.services.remote_access.enrollment import EnrollmentError

    with (
        patch.object(
            native,
            "sys",
            SimpleNamespace(
                flags=SimpleNamespace(isolated=case != "unisolated"), argv=args
            ),
        ),
        patch.object(native, "run_guardian", side_effect=run) as execute,
    ):
        assert native.main() == (0 if case in {"ok", "term"} else 1)
    if case in {"extra", "unisolated"}:
        execute.assert_not_called()
    else:
        execute.assert_awaited_once_with(*args[1:])
    assert signal.getsignal(signal.SIGTERM) == previous


def test_uncertain_write_cannot_repeat_on_same_preparation(
    bootstrap: ProfileBootstrap,
) -> None:
    from moneybin.secrets import SecretStorageUnavailableError
    from moneybin.services.remote_access.enrollment import (
        EnrollmentError,
        save_enrollment,
    )

    store = MemorySecrets()
    with create_identity_setup(
        bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
    ) as (owner, prepared):
        with (
            patch.object(
                store,
                "set_key",
                side_effect=SecretStorageUnavailableError("unknown outcome"),
            ),
            pytest.raises(EnrollmentError),
        ):
            save_enrollment(
                store, owner, prepared, node_id="node-a", encryption_key=KEY
            )
        with pytest.raises(EnrollmentError):
            save_enrollment(
                store, owner, prepared, node_id="node-a", encryption_key=KEY
            )
        assert not store.values
