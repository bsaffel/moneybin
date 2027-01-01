"""Offline onboarding using the profile locks, provider and launch admission."""

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import pytest
from pydantic import SecretStr

from moneybin.config import MoneyBinSettings
from moneybin.mcp.remote import native_session, private_setup
from moneybin.mcp.remote.ingress import TailscaleIngress
from moneybin.mcp.remote.private_setup import PrivateSetup
from moneybin.services.profile_config import ProfileConfigTransaction
from moneybin.services.remote_access.identity_setup import IdentitySetupError
from moneybin.services.remote_access.launch_gate import profile_launch
from moneybin.services.remote_access.models import ProfileBootstrap
from moneybin.services.remote_access.pocket import PocketOwnerSpec
from moneybin.services.remote_access.supervisor import ProfileOwnership
from tests.moneybin.test_mcp.remote.test_identity_setup import MemorySecrets
from tests.moneybin.test_mcp.remote.test_node_state import (
    _metadata,  # pyright: ignore[reportPrivateUsage]  # synthetic FileStore
    _wire,  # pyright: ignore[reportPrivateUsage]  # synthetic FileStore
    _write_state,  # pyright: ignore[reportPrivateUsage]  # synthetic FileStore
)
from tests.moneybin.test_mcp.remote.test_pocket import CLIENT, OWNER
from tests.moneybin.test_mcp.remote.test_private_identity_setup import (
    isolated as _isolated,
)
from tests.moneybin.test_mcp.remote.test_private_identity_setup import recipe_for

isolated = _isolated
pytestmark = pytest.mark.unit


class Node:
    """Stateful substitute for an explicitly selected native setup session."""

    def __init__(self) -> None:
        """No node or forwarding rules exist on entry."""
        self.routes: dict[str, Any] = {}
        self.commands: list[tuple[str, ...]] = []
        self.running = False
        self.node_id = "node-a"
        self.save = True

    @asynccontextmanager
    async def session(
        self, owner: ProfileOwnership, ingress: TailscaleIngress
    ) -> AsyncGenerator["Node"]:
        assert not self.running
        assert ingress.generation == owner.generation
        self.running = True
        self.owner = owner
        self.ingress = ingress
        try:
            yield self
        finally:
            self.running = False

    async def status(self) -> dict[str, Any]:
        return {
            "BackendState": "Running",
            "Self": {"ID": self.node_id, "DNSName": self.ingress.hostname + "."},
        }

    async def config(self) -> dict[str, Any]:
        return self.routes

    async def run(self, argv: tuple[str, ...], *, administrator: bool) -> None:
        assert self.running and argv[:2] == self.ingress.node.cli_prefix
        assert administrator == ("--bg" in argv)
        self.commands.append(argv[2:])
        if argv[-2:] == ("serve", "reset"):
            self.routes = {}
        elif "--bg" in argv:
            port = argv[-2].split("=")[1]
            address = f"{self.ingress.hostname}:{port}"
            self.routes.setdefault("TCP", {})[port] = {"HTTPS": True}
            self.routes.setdefault("Web", {})[address] = {
                "Handlers": {"/": {"Proxy": argv[-1]}}
            }
            if "funnel" in argv:
                self.routes.setdefault("AllowFunnel", {})[address] = True
        if self.save:
            _write_state(self.owner, _wire(_metadata(config=self.routes)))


@pytest.fixture
def intent(
    isolated: tuple[ProfileBootstrap, Path], monkeypatch: pytest.MonkeyPatch
) -> PrivateSetup:
    bootstrap, binary = isolated

    def recipe(owner: ProfileOwnership, deployment: Any) -> Any:
        return recipe_for(deployment, owner, binary)

    def companion(name: str) -> Path:
        assert name in native_session.COMPANION_NAMES
        return binary

    monkeypatch.setattr(private_setup, "verified_recipe", recipe)
    monkeypatch.setattr(native_session, "verified_companion", companion)
    monkeypatch.setattr(
        native_session, "POCKET_ASSETS", ("/_app/immutable/synthetic.js",)
    )
    return PrivateSetup.inspect(
        bootstrap=bootstrap,
        owner_spec=PocketOwnerSpec(owner_id=OWNER, username="synthetic-owner"),
        client_id=CLIENT,
        store=MemorySecrets(),
    )


async def test_first_node_is_private_and_unknown_routes_are_never_reset(
    intent: PrivateSetup,
) -> None:
    node = Node()
    node_id = await intent.prepare_node(node.session)
    assert node_id == "node-a" and not node.running
    assert [cmd[0] for cmd in node.commands] == ["up", "serve", "serve"]
    assert node.commands[-1][-1] == "unix:pocket.sock"
    assert "AllowFunnel" not in node.routes
    assert not MoneyBinSettings(profile="synthetic").mcp.remote.enabled
    with pytest.raises(IdentitySetupError):
        await intent.prepare_node(node.session)
    assert len(node.commands) == 3


@pytest.mark.parametrize(
    "case", ["restart", "changed-routes", "changed-client", "lost-key", "wrong-id"]
)
async def test_restart_between_node_and_provider(
    intent: PrivateSetup, provider: Any, case: str
) -> None:
    from moneybin.secrets import REMOTE_MCP_ENROLLMENT
    from moneybin.services.remote_access.identity_setup import resume_identity_setup

    node = Node()
    await intent.prepare_node(node.session)
    with resume_identity_setup(bootstrap=intent.bootstrap) as (_, prepared):
        journal = prepared.journal
    resumed = PrivateSetup.inspect(
        bootstrap=journal.bootstrap,
        owner_spec=PocketOwnerSpec(
            owner_id=journal.owner_id, username="synthetic-owner"
        ),
        client_id="aec06ff6-f041-414c-b2fe-e3957c253c08"
        if case == "changed-client"
        else journal.client_id,
        store=intent.store,
    )
    assert isinstance(intent.store, MemorySecrets)
    saved = intent.store.values.copy()
    if case == "restart":
        await resumed.provision()
        assert (await resumed.finish()).credential_count == 1
        assert (
            intent.store.values[REMOTE_MCP_ENROLLMENT] == saved[REMOTE_MCP_ENROLLMENT]
        )
    else:
        if case == "changed-routes":
            with ProfileOwnership(intent.bootstrap.state_dir) as owner:
                _write_state(owner, _wire(_metadata(config={})))
        elif case == "lost-key":
            intent.store.values.clear()
        before = intent.store.values.copy()
        with pytest.raises(IdentitySetupError):
            await resumed.provision(new_node_id="other" if case == "wrong-id" else None)
        assert intent.store.values == before
    assert len(node.commands) == 3 and not node.running
    assert not MoneyBinSettings(profile="synthetic").mcp.remote.enabled


@pytest.mark.parametrize("case", ["wrong-node", "wrong-routes", "not-saved"])
async def test_private_readback_required(intent: PrivateSetup, case: str) -> None:
    node = Node()
    if case == "wrong-node":
        node.node_id = "other"
    elif case == "wrong-routes":
        node.routes = {"AllowFunnel": {"unexpected": True}}
    else:
        node.save = False
    with pytest.raises(IdentitySetupError):
        await intent.prepare_node(node.session)
    assert not node.running
    assert not MoneyBinSettings(profile="synthetic").mcp.remote.enabled
    if case == "wrong-routes":
        assert len(node.commands) == 1


async def test_publication_requires_passkey_and_exact_address(
    intent: PrivateSetup,
) -> None:
    node = Node()
    await intent.prepare_node(node.session)
    for address in ("https://other.tail000.ts.net/mcp", intent.bootstrap.resource_url):
        with pytest.raises(IdentitySetupError):
            await intent.publish(node.session, profile="synthetic", address=address)
    assert len(node.commands) == 3
    assert not MoneyBinSettings(profile="synthetic").mcp.remote.enabled


async def test_browser_not_called_before_provision(intent: PrivateSetup) -> None:
    node = Node()
    await intent.prepare_node(node.session)
    with pytest.raises(IdentitySetupError):
        await intent.register_passkey(node.session, lambda link: pytest.fail("opened"))


@pytest.fixture
def provider(intent: PrivateSetup, monkeypatch: pytest.MonkeyPatch) -> Any:
    """Same Pocket API fixture without requiring a local socket in restricted CI."""
    from moneybin.mcp.remote import private_identity_setup
    from moneybin.services.remote_access.pocket import (
        PocketProvisioner,
        PocketProvisioningError,
    )
    from tests.moneybin.test_mcp.remote.test_identity_setup import SetupBackend

    with ProfileOwnership(intent.bootstrap.state_dir) as owner:
        backend = SetupBackend(intent.bootstrap, owner)

    async def request(
        self: Any,
        method: str,
        path: str,
        *,
        body: Any = None,
        expected: int = 200,
        missing_code: str | None = None,
    ) -> Any:
        status, data = backend.respond(method, path, body)
        if status == 404 and missing_code and data.get("code") == missing_code:
            return None
        if status != expected:
            raise PocketProvisioningError("synthetic")
        return data

    async def provision(
        prepared: Any, owner: ProfileOwnership, recipe: Any, **kwargs: Any
    ) -> Any:
        backend.ownership = owner
        return await prepared.provision(
            **{
                key: value
                for key, value in kwargs.items()
                if key in ("owner_spec", "config", "store", "verify_receipt", "enroll")
            },
            api_key=kwargs["bootstrap_api_key"],
        )

    monkeypatch.setattr(private_identity_setup, "provision_private_identity", provision)

    def no_socket(self: object) -> None:
        pass

    monkeypatch.setattr(ProfileOwnership, "retire_provider_socket", no_socket)
    monkeypatch.setattr(PocketProvisioner, "_validate_socket", no_socket)
    monkeypatch.setattr(PocketProvisioner, "_request", request)
    return backend


@pytest.mark.parametrize("field", ["assetEnvFiles", "appearance"])
async def test_interrupted_branding_readback_retries_without_reprovisioning(
    intent: PrivateSetup, provider: Any, field: str
) -> None:
    from tests.moneybin.test_mcp.remote.test_pocket import application_configuration

    node = Node()
    await intent.prepare_node(node.session)
    key = ("GET", "/api/admin/application-configuration")
    rows = application_configuration()
    next(row for row in rows if row["key"] == field)["value"] = "{}"
    provider.overrides[key] = 200, rows
    with pytest.raises(IdentitySetupError):
        await intent.provision()
    assert not provider.users and not provider.clients and not provider.secrets
    del provider.overrides[key]
    await intent.provision()
    provider.events.clear()
    await intent.provision()
    assert provider.events and all(
        event.startswith("GET ") for event in provider.events
    )
    assert len(provider.users) == len(provider.clients) == len(provider.secrets) == 1
    assert "AllowFunnel" not in node.routes


@pytest.mark.parametrize(
    "case", ["backup", "duplicate-row", "duplicate-key", "invalid"]
)
async def test_only_distinct_registered_passkeys_count(
    intent: PrivateSetup, provider: Any, case: str
) -> None:
    node = Node()
    await intent.prepare_node(node.session)
    await intent.provision()
    key = ("GET", f"/api/admin/users/{OWNER}/webauthn-credentials")
    primary = {"id": "first", "credentialID": "synthetic-primary"}
    backup: dict[str, Any] = {"id": "second", "credentialID": "synthetic-backup"}
    if case == "duplicate-row":
        backup["id"] = primary["id"]
    elif case == "duplicate-key":
        backup["credentialID"] = primary["credentialID"]
    elif case == "invalid":
        backup["credentialID"] = True
    provider.overrides[key] = 200, [primary, backup]
    provider.events.clear()
    check = intent.register_passkey(node.session, lambda _: pytest.fail("opened"))
    if case == "backup":
        proof = await check
        assert proof.credential_count == 2
        assert "synthetic-backup" not in repr(proof)
    else:
        with pytest.raises(IdentitySetupError):
            await check
    assert provider.events and all(
        event.startswith("GET ") for event in provider.events
    )
    assert not MoneyBinSettings(profile="synthetic").mcp.remote.enabled


@pytest.mark.parametrize(
    "case",
    [
        "first",
        "resumed",
        "prefilled",
        "wrong-live-node",
        "missing-passkey",
        "lost-save",
        "failed-sync",
        "edited-profile",
    ],
)
async def test_activation_readback(
    intent: PrivateSetup, provider: Any, case: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    node = Node()
    await intent.provision(new_node_id=await intent.prepare_node(node.session))
    key = ("GET", f"/api/admin/users/{OWNER}/webauthn-credentials")
    provider.overrides[key] = 200, []

    def register(link: SecretStr) -> bool:
        assert node.running
        del provider.overrides[key]
        return True

    assert (await intent.register_passkey(node.session, register)).credential_count == 1
    replace = ProfileConfigTransaction.replace
    if case == "resumed":
        await intent.finish()
        intent = PrivateSetup.inspect(
            bootstrap=intent.bootstrap,
            owner_spec=intent.owner_spec,
            client_id=CLIENT,
            store=intent.store,
        )
    elif case == "prefilled":
        import yaml

        config = MoneyBinSettings(profile="synthetic").mcp.remote.model_dump(
            mode="json"
        )
        config.update(
            resource_url=intent.bootstrap.resource_url,
            identity_issuer=intent.bootstrap.identity_issuer,
            state_dir=str(intent.bootstrap.state_dir),
            upstream_client_id=CLIENT,
            owner_subject=OWNER,
        )
        (intent.directory / "config.yaml").write_text(
            yaml.safe_dump({"mcp": {"remote": config}})
        )
        intent = PrivateSetup.inspect(
            bootstrap=intent.bootstrap,
            owner_spec=intent.owner_spec,
            client_id=CLIENT,
            store=intent.store,
        )
    elif case == "wrong-live-node":
        node.node_id = "other"
    elif case == "missing-passkey":
        provider.overrides[key] = 200, []
    elif case == "lost-save":
        node.save = False
    elif case == "edited-profile":

        class Edited(Node):
            async def run(self, argv: tuple[str, ...], *, administrator: bool) -> None:
                await super().run(argv, administrator=administrator)
                if argv[-1] == "unix:identity.sock":
                    (intent.directory / "config.yaml").write_text("debug: true\n")

        edited = Edited()
        edited.routes = node.routes
        node = edited
    elif case == "failed-sync":

        def fail_sync(self: ProfileConfigTransaction, document: dict[str, Any]) -> None:
            replace(self, document)
            if document["mcp"]["remote"]["enabled"]:
                raise OSError("directory sync failed")

        monkeypatch.setattr(ProfileConfigTransaction, "replace", fail_sync)
    operation = intent.publish(
        node.session, profile="synthetic", address=intent.bootstrap.resource_url
    )
    if case in ("first", "resumed", "prefilled"):
        await operation
        assert native_session.native_request("synthetic").spec.config.enabled
    else:
        with pytest.raises(IdentitySetupError):
            await operation
        assert not MoneyBinSettings(profile="synthetic").mcp.remote.enabled
        if case in ("failed-sync", "edited-profile"):
            assert node.routes == node.ingress.expected_private_bootstrap_config()
        if case == "edited-profile":
            assert (intent.directory / "config.yaml").read_text() == "debug: true\n"
        if case == "failed-sync":
            monkeypatch.setattr(ProfileConfigTransaction, "replace", replace)
            retry = PrivateSetup.inspect(
                bootstrap=intent.bootstrap,
                owner_spec=intent.owner_spec,
                client_id=CLIENT,
                store=intent.store,
            )
            await retry.publish(
                node.session, profile="synthetic", address=intent.bootstrap.resource_url
            )
            assert native_session.native_request("synthetic").spec.config.enabled
    assert not node.running


async def test_clean_profile_through_separate_launch(
    intent: PrivateSetup, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        private_setup, "verified_recipe", native_session.verified_recipe
    )
    node = Node()
    bootstrap = intent.bootstrap
    await intent.provision(new_node_id=await intent.prepare_node(node.session))
    marker = bootstrap.state_dir.parent / "diagnostics/no-passkey"
    marker.touch()
    opened: list[str] = []

    def browser(link: SecretStr) -> bool:
        assert node.running and "AllowFunnel" not in node.routes
        opened.append(link.get_secret_value())
        marker.unlink()
        return True

    await intent.register_passkey(node.session, browser)
    assert opened == [bootstrap.identity_issuer + "/lc/synthetic-one-time-token"]
    assert (
        not node.running
        and not MoneyBinSettings(profile="synthetic").mcp.remote.enabled
    )
    with pytest.raises(IdentitySetupError):
        await intent.publish(
            node.session, profile="other", address=bootstrap.resource_url
        )
    assert "AllowFunnel" not in node.routes
    await intent.publish(
        node.session, profile="synthetic", address=bootstrap.resource_url
    )
    assert not node.running
    assert [cmd[-1] for cmd in node.commands[-2:]] == [
        "unix:mcp.sock",
        "unix:identity.sock",
    ]
    spec = native_session.native_request("synthetic").spec
    with profile_launch(
        "synthetic", spec.deployment, spec.config, spec.database_path
    ) as launch:
        assert launch.settings.mcp.remote.enabled
        assert launch.deployment.resource_url == bootstrap.resource_url


def test_native_browser_returns_launch_services_result(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import sys
    from unittest.mock import Mock

    from moneybin.mcp.remote.setup_ingress import open_passkey

    app, foundation = Mock(), Mock()
    monkeypatch.setitem(sys.modules, "AppKit", app)
    monkeypatch.setitem(sys.modules, "Foundation", foundation)
    workspace = app.NSWorkspace.sharedWorkspace.return_value
    workspace.openURL_.return_value = False
    link = SecretStr("https://synthetic.example/lc/test")
    assert not open_passkey(link)
    foundation.NSURL.URLWithString_.assert_called_once_with(link.get_secret_value())
    workspace.openURL_.assert_called_once_with(
        foundation.NSURL.URLWithString_.return_value
    )


@pytest.mark.parametrize("registering", [True, False])
async def test_native_adapter_uses_only_owned_daemon_and_fixed_commands(
    intent: PrivateSetup, monkeypatch: pytest.MonkeyPatch, registering: bool
) -> None:
    from unittest.mock import Mock

    from moneybin.mcp.remote import setup_ingress
    from moneybin.mcp.remote.processes import OwnedProcess

    with ProfileOwnership(
        intent.bootstrap.state_dir, profile_dir=intent.directory
    ) as owner:
        deployment = (
            intent.bootstrap
            if registering
            else intent.bootstrap.finalize(owner_subject=OWNER)
        )
        ingress = private_setup.verified_recipe(owner, deployment).ingress
        child = Mock(spec=OwnedProcess)
        spawn = Mock(return_value=child)
        monkeypatch.setattr(OwnedProcess, "launch", spawn)
        monkeypatch.setattr(owner, "record_socket", Mock())
        retire = Mock()
        monkeypatch.setattr(owner, "retire_setup_node_socket", retire)
        commands: list[tuple[str, ...]] = []

        async def execute(
            argv: tuple[str, ...], cwd: Path, *, administrator: bool
        ) -> None:
            assert cwd == owner.state_dir and administrator
            commands.append(argv)

        async with setup_ingress.native_node_session(execute)(owner, ingress) as node:
            with pytest.raises(ValueError):
                await node.run(("tailscale", "up"), administrator=True)
            with pytest.raises(ValueError):
                await node.run(ingress.private_bootstrap_argvs[0], administrator=True)
            await node.run(ingress.private_bootstrap_argvs[1], administrator=True)
        assert commands == [ingress.private_bootstrap_argvs[1]]
        spawn.assert_called_once_with(
            owner, ingress.daemon_path, ingress.daemon_argv[1:], cwd=owner.state_dir
        )
        child.stop.assert_called_once()
        if registering:
            # Pocket still owns a running child until the passkey check returns.
            retire.assert_not_called()
        else:
            retire.assert_called_once()


@pytest.mark.parametrize("failure", ["interrupt", "denied", "shutdown"])
async def test_interrupted_publication_restores_private_route(
    intent: PrivateSetup, provider: Any, failure: str
) -> None:
    import asyncio

    class Interrupted(Node):
        @asynccontextmanager
        async def session(
            self, owner: ProfileOwnership, ingress: TailscaleIngress
        ) -> AsyncGenerator["Node"]:
            async with super().session(owner, ingress) as node:
                yield node
            if failure == "shutdown" and "AllowFunnel" in self.routes:
                raise asyncio.CancelledError

        async def run(self, argv: tuple[str, ...], *, administrator: bool) -> None:
            if failure != "shutdown" and argv[-1] == "unix:identity.sock":
                if failure == "interrupt":
                    raise asyncio.CancelledError
                raise RuntimeError("private diagnostic")
            await super().run(argv, administrator=administrator)

    node = Interrupted()
    await intent.provision(new_node_id=await intent.prepare_node(node.session))
    expected = node.routes
    with pytest.raises(
        IdentitySetupError if failure == "denied" else asyncio.CancelledError
    ) as caught:
        await intent.publish(
            node.session, profile="synthetic", address=intent.bootstrap.resource_url
        )
    assert "private diagnostic" not in str(caught.value)
    assert not node.running and node.routes == expected
    assert not MoneyBinSettings(profile="synthetic").mcp.remote.enabled


async def test_wizard_only_observes_runtime_after_ownership_ends(
    intent: PrivateSetup, provider: Any
) -> None:
    from moneybin.services.assistant_setup.connection import (
        ConnectionAttempt,
        ConnectionSession,
    )
    from tests.moneybin.test_setup_http.test_guided import OfflineSetup

    node = Node()

    class Guided(OfflineSetup):
        async def prepare(self, binding: ConnectionAttempt) -> None:
            assert self.owned and binding == self.binding
            await intent.provision(new_node_id=await intent.prepare_node(node.session))
            self.identity = True

        async def publish(self, binding: ConnectionAttempt, address: str) -> None:
            assert self.owned and binding == self.binding
            await intent.publish(node.session, profile=binding.profile, address=address)
            self.published = MoneyBinSettings(
                profile=binding.profile
            ).mcp.remote.enabled

    guided = Guided()
    guided.address = intent.bootstrap.resource_url
    session = ConnectionSession(ConnectionAttempt("synthetic", "claude", "cli"))
    session = await session.inspect(guided)
    assert session.phase == "prepare_identity"
    session = await session.prepare(guided, publication=None, check_active=lambda: None)
    assert session.phase == "waiting_for_passkey"
    proof = await intent.register_passkey(
        node.session, lambda link: pytest.fail("already registered")
    )
    guided.enrolled = proof.credential_count > 0
    session = await session.inspect(guided)
    assert session.phase == "review_publication"
    session = await session.prepare(
        guided, publication=("synthetic", guided.address), check_active=lambda: None
    )
    assert (
        session.phase == "waiting_for_runtime" and not guided.owned and not node.running
    )
    with ProfileOwnership(intent.bootstrap.state_dir, profile_dir=intent.directory):
        assert (await session.inspect(guided)).phase == "waiting_for_runtime"
    assert not guided.approved and not guided.unlock.called


async def test_successful_browser_open_is_not_registration(
    intent: PrivateSetup, provider: Any
) -> None:
    import asyncio

    node = Node()
    await intent.provision(new_node_id=await intent.prepare_node(node.session))
    provider.overrides["GET", f"/api/admin/users/{OWNER}/webauthn-credentials"] = (
        200,
        [],
    )
    opened = asyncio.Event()

    def register(link: SecretStr) -> bool:
        opened.set()
        return True

    task = asyncio.create_task(intent.register_passkey(node.session, register))
    try:
        await asyncio.wait_for(opened.wait(), 3)
        assert node.running and not task.done()
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    assert (
        not node.running
        and not MoneyBinSettings(profile="synthetic").mcp.remote.enabled
    )
