"""Bound setup handoff over a real synthetic private identity socket."""

from __future__ import annotations

import asyncio
import json
import tempfile
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest
from pydantic import SecretStr

from moneybin.config import RemoteMCPConfig
from moneybin.secrets import (
    REMOTE_MCP_OIDC_CLIENT_SECRET,
    SecretNotFoundError,
    SecretStorageUnavailableError,
    SecretStore,
    SecretUnavailableError,
)
from moneybin.services.remote_access.credentials import (
    RemoteOIDCCredential,
    save_remote_oidc_credential,
)
from moneybin.services.remote_access.models import ProfileBootstrap
from moneybin.services.remote_access.pocket import PocketOwnerSpec
from moneybin.services.remote_access.setup_journal import (
    SetupJournal,
    SetupJournalError,
)
from moneybin.services.remote_access.supervisor import ProfileOwnership
from tests.moneybin.test_mcp.remote import SOCKET_ROOT
from tests.moneybin.test_mcp.remote.test_pocket import (
    CLIENT,
    ISSUER,
    KEY,
    OWNER,
    SECRET_ID,
    VALUE,
    Backend,
    application_configuration,
)

pytestmark = pytest.mark.unit


def _secret() -> dict[str, Any]:
    return {"id": SECRET_ID, "isActive": True, "expiresAt": None}


def _owner() -> dict[str, Any]:
    return {
        "id": OWNER,
        "username": "synthetic-owner",
        "firstName": "Synthetic",
        "lastName": "",
        "displayName": "Synthetic owner",
        "email": None,
        "isAdmin": True,
        "disabled": False,
    }


def _client() -> dict[str, Any]:
    return {
        "id": CLIENT,
        "name": "MoneyBin",
        "callbackURLs": ["https://mcp-synthetic.example.test/auth/callback"],
        "logoutCallbackURLs": [],
        "backchannelLogoutURL": "",
        "isPublic": False,
        "pkceEnabled": True,
        "skipConsent": False,
        "requiresReauthentication": True,
        "requiresPushedAuthorizationRequests": False,
        "disabled": False,
        "deviceCodeEnabled": False,
        "clientType": "standard",
        "credentials": {"federatedIdentities": [], "secrets": []},
    }


class MemorySecrets(SecretStore):
    """Enforce the real remote namespace while retaining only synthetic data."""

    def __init__(self, profile: str = "synthetic") -> None:
        """Bind one explicit profile without any native secret backend."""
        super().__init__(profile=profile)
        self._allow_env_fallback = False
        self.values: dict[str, str] = {}
        self.events: list[str] = []
        self.read_error: Exception | None = None

    def get_key(self, name: str) -> str:
        self.events.append("read")
        if self.read_error:
            raise self.read_error
        if name not in self.values:
            raise SecretNotFoundError("Synthetic missing")
        return self.values[name]

    def set_key(self, name: str, value: str) -> None:
        self.events.append("write")
        self.values[name] = value


@dataclass
class SetupBackend(Backend):
    """Retain generated credentials and expose interrupted responses."""

    auto_secret: bool = True
    lose_response: tuple[str, str] | None = None
    fail_client_readback: bool = False
    events: list[str] = field(default_factory=list)

    def respond(self, method: str, path: str, body: Any) -> tuple[int, Any]:
        self.events.append(f"{method} {path}")
        status, result = super().respond(method, path, body)
        if method == "POST" and path == "/api/admin/clients" and status == 201:
            if self.auto_secret:
                self.secrets.append(_secret())
            else:
                result.pop("createdSecret", None)
            if self.fail_client_readback:
                self.overrides["GET", f"/api/admin/clients/{CLIENT}"] = 500, {}
        if self.lose_response == (method, path):
            return 500, {"error": VALUE}
        return status, result


def _bootstrap(state_dir: Path) -> ProfileBootstrap:
    return ProfileBootstrap(
        profile_id="synthetic",
        resource_url="https://mcp-synthetic.example.test/mcp",
        identity_issuer=ISSUER,
        state_dir=state_dir,
    )


def _journal(bootstrap: ProfileBootstrap, ownership: ProfileOwnership) -> None:
    SetupJournal.create(
        bootstrap=bootstrap, ownership=ownership, owner_id=OWNER, client_id=CLIENT
    )


def _prepare(bootstrap: ProfileBootstrap, ownership: ProfileOwnership) -> Any:
    from moneybin.services.remote_access.identity_setup import PreparedIdentitySetup

    return PreparedIdentitySetup.open(bootstrap=bootstrap, ownership=ownership)


def _spec(**updates: Any) -> PocketOwnerSpec:
    return PocketOwnerSpec(**{
        "owner_id": OWNER,
        "username": "synthetic-owner",
        "first_name": "Synthetic",
        "display_name": "Synthetic owner",
        **updates,
    })


def _config(backend: Backend, **updates: Any) -> RemoteMCPConfig:
    return RemoteMCPConfig.model_validate({
        "resource_url": backend.bootstrap.resource_url,
        "identity_issuer": backend.bootstrap.identity_issuer,
        "state_dir": backend.bootstrap.state_dir,
        "upstream_client_id": CLIENT,
        **updates,
    })


async def _provision(
    setup: Any, backend: Backend, store: SecretStore, **kw: Any
) -> Any:
    return await setup.provision(
        owner_spec=kw.pop("owner_spec", _spec()),
        api_key=SecretStr(KEY),
        config=kw.pop("config", _config(backend)),
        store=store,
        **kw,
    )


@pytest.fixture
async def prepared() -> AsyncIterator[tuple[Any, SetupBackend, MemorySecrets]]:
    with tempfile.TemporaryDirectory(prefix="mb-setup-", dir=SOCKET_ROOT) as root:
        bootstrap = _bootstrap(Path(root) / "profile")
        with ProfileOwnership(bootstrap.state_dir) as ownership:
            _journal(bootstrap, ownership)
            setup = _prepare(bootstrap, ownership)
            instance = SetupBackend(bootstrap, ownership)
            path = bootstrap.state_dir / "pocket.sock"
            server = await asyncio.start_unix_server(instance.handle, str(path))
            path.chmod(0o600)
            try:
                yield setup, instance, MemorySecrets()
            finally:
                server.close()
                await server.wait_closed()


def test_preparation_requires_existing_durable_journal(tmp_path: Path) -> None:
    bootstrap = _bootstrap(tmp_path / "profile")
    with ProfileOwnership(bootstrap.state_dir) as ownership:
        with pytest.raises(SetupJournalError):
            _prepare(bootstrap, ownership)
        _journal(bootstrap, ownership)
        path = bootstrap.state_dir / "identity-data" / "setup-journal.json"
        before = path.read_bytes()
        setup = _prepare(bootstrap, ownership)
        assert setup.journal == SetupJournal.open(
            bootstrap=bootstrap, ownership=ownership
        )
        assert path.read_bytes() == before


async def test_new_client_auto_secret_persisted_before_receipt(prepared: Any) -> None:
    setup, backend, store = prepared
    backend.events = store.events
    receipt = await _provision(setup, backend, store)
    assert (receipt.owner_id, receipt.client_id, receipt.secret_id) == (
        OWNER,
        CLIENT,
        SECRET_ID,
    )
    assert vars(receipt) == {
        "owner_id": OWNER,
        "client_id": CLIENT,
        "secret_id": SECRET_ID,
    }
    assert VALUE not in repr(receipt)
    assert KEY not in repr(receipt)
    assert json.loads(store.values[REMOTE_MCP_OIDC_CLIENT_SECRET]) == {
        "version": 1,
        "client_id": CLIENT,
        "secret_id": SECRET_ID,
        "secret": VALUE,
    }
    assert store.events[0] == "read"
    assert store.events[:3] == [
        "read",
        "GET /api/admin/application-configuration",
        "GET /api/application-configuration",
    ]
    assert store.events.index("write") > store.events.index("POST /api/admin/clients")
    assert store.events[-1] == f"GET /api/admin/clients/{CLIENT}/secrets"
    assert "POST /api/admin/clients/" + CLIENT + "/secrets" not in store.events


def _existing(backend: SetupBackend, store: MemorySecrets) -> None:
    backend.users[OWNER] = _owner()
    backend.clients[CLIENT] = _client()
    backend.secrets = [_secret()]
    save_remote_oidc_credential(
        store,
        profile="synthetic",
        credential=RemoteOIDCCredential(
            client_id=CLIENT, secret_id=SECRET_ID, secret=SecretStr(VALUE)
        ),
    )
    store.events.clear()


@pytest.mark.parametrize(
    "case", ["registered", "empty", "missing", "changed", "inactive"]
)
async def test_passkey_check_requires_existing_exact_identity(
    prepared: Any, case: str
) -> None:
    from moneybin.services.remote_access import identity_setup

    setup, backend, store = prepared
    _existing(backend, store)
    receipt = await _provision(setup, backend, store)
    path = f"/api/admin/users/{OWNER}/webauthn-credentials"
    if case == "empty":
        backend.overrides["GET", path] = 200, []
    elif case == "missing":
        store = MemorySecrets()
    elif case == "changed":
        receipt = identity_setup.IdentitySetupReceipt(OWNER, CLIENT, "different")
    elif case == "inactive":
        backend.secrets[0]["isActive"] = False
    backend.requests.clear()
    store.events.clear()
    operation = _provision(setup, backend, store, verify_receipt=receipt)
    if case == "registered":
        proof = await operation
        assert proof == identity_setup.VerifiedOwnerEnrollment(receipt, 1)
        assert "synthetic-credential" not in repr(proof)
    else:
        with pytest.raises(identity_setup.IdentitySetupError):
            await operation
    assert "write" not in store.events
    assert all(method == "GET" for method, *_ in backend.requests)
    if case in {"missing", "changed"}:
        assert not backend.requests
    assert (path in [request[1] for request in backend.requests]) == (
        case in {"registered", "empty"}
    )


async def test_existing_binding_is_verified_with_only_reads(prepared: Any) -> None:
    setup, backend, store = prepared
    _existing(backend, store)
    receipt = await _provision(setup, backend, store)
    assert receipt.secret_id == SECRET_ID
    assert store.events == ["read", "read"]
    assert [(method, path) for method, path, _, _ in backend.requests] == [
        ("GET", "/api/admin/application-configuration"),
        ("GET", "/api/application-configuration"),
        ("GET", f"/api/admin/users/{OWNER}"),
        ("GET", "/api/signup/setup"),
        ("GET", f"/api/admin/clients/{CLIENT}"),
        ("GET", f"/api/admin/clients/{CLIENT}/secrets"),
    ]


@pytest.mark.parametrize(
    "field",
    [
        "resource_url",
        "identity_issuer",
        "state_dir",
        "upstream_client_id",
        "owner_subject",
        "owner_spec",
        "store_profile",
    ],
)
async def test_wrong_local_binding_rejects_before_provider_io(
    prepared: Any, field: str
) -> None:
    from moneybin.services.remote_access.identity_setup import IdentitySetupError

    setup, backend, store = prepared
    changes: dict[str, Any] = {}
    config_values: dict[str, Any] = {}
    if field == "owner_spec":
        changes["owner_spec"] = _spec(owner_id=SECRET_ID)
    elif field == "store_profile":
        store = MemorySecrets("different")
    elif field == "state_dir":
        config_values[field] = backend.bootstrap.state_dir / "different"
    elif field in {"resource_url", "identity_issuer"}:
        suffix = "/mcp" if field == "resource_url" else ""
        config_values[field] = f"https://different.example.test{suffix}"
    else:
        config_values[field] = SECRET_ID
    changes["config"] = _config(backend, **config_values)
    with pytest.raises(IdentitySetupError):
        await _provision(setup, backend, store, **changes)
    assert backend.requests == []
    assert "write" not in store.events


@pytest.mark.parametrize("local_failure", ["unavailable", "raw", "invalid", "wrong"])
async def test_bad_local_credential_never_touches_provider(
    prepared: Any, local_failure: str
) -> None:
    from moneybin.services.remote_access.identity_setup import IdentitySetupError

    setup, backend, store = prepared
    if local_failure == "unavailable":
        store.read_error = SecretUnavailableError(VALUE)
    elif local_failure == "raw":
        store.values[REMOTE_MCP_OIDC_CLIENT_SECRET] = VALUE
    else:
        store.values[REMOTE_MCP_OIDC_CLIENT_SECRET] = json.dumps({
            "version": 1,
            "client_id": SECRET_ID if local_failure == "wrong" else CLIENT,
            "secret_id": SECRET_ID if local_failure == "wrong" else "invalid",
            "secret": VALUE,
        })
    with pytest.raises(IdentitySetupError) as caught:
        await _provision(setup, backend, store)
    assert VALUE not in str(caught.value)
    assert backend.requests == []
    assert store.events == ["read"]


@pytest.mark.parametrize(
    "drift",
    [
        "owner_missing",
        "client_missing",
        "owner_changed",
        "client_policy",
        "open_setup",
        "secret_missing",
        "other_secret",
        "inactive",
        "expired",
        "naive_expiry",
        "duplicate",
    ],
)
async def test_existing_binding_provider_drift_is_read_only(
    prepared: Any, drift: str
) -> None:
    from moneybin.services.remote_access.identity_setup import IdentitySetupError

    setup, backend, store = prepared
    _existing(backend, store)
    if drift == "owner_missing":
        backend.users.clear()
    elif drift == "client_missing":
        backend.clients.clear()
    elif drift == "owner_changed":
        backend.users[OWNER]["username"] = "different"
    elif drift == "client_policy":
        backend.clients[CLIENT]["skipConsent"] = True
    elif drift == "open_setup":
        backend.overrides["GET", "/api/signup/setup"] = 200, {}
    elif drift == "secret_missing":
        backend.secrets.clear()
    elif drift == "other_secret":
        backend.secrets[0]["id"] = OWNER
    elif drift == "inactive":
        backend.secrets[0]["isActive"] = False
    elif drift == "expired":
        backend.secrets[0]["expiresAt"] = "2000-01-01T00:00:00Z"
    elif drift == "naive_expiry":
        backend.secrets[0]["expiresAt"] = "9999-01-01T00:00:00"
    else:
        backend.secrets.append(_secret())
    before = dict(store.values)
    with pytest.raises(IdentitySetupError):
        await _provision(setup, backend, store)
    assert all(method == "GET" for method, _, _, _ in backend.requests)
    assert store.values == before
    assert "write" not in store.events


async def test_existing_client_without_local_binding_requires_recovery(
    prepared: Any,
) -> None:
    from moneybin.services.remote_access.identity_setup import IdentitySetupError

    setup, backend, store = prepared
    backend.users[OWNER] = _owner()
    backend.clients[CLIENT] = _client()
    with pytest.raises(IdentitySetupError, match="explicit recovery"):
        await _provision(setup, backend, store)
    assert backend.secrets == []
    assert all(method == "GET" for method, _, _, _ in backend.requests)
    assert all(not path.endswith("/secrets") for _, path, _, _ in backend.requests)
    assert store.values == {}


async def test_new_client_without_auto_secret_creates_exactly_one(
    prepared: Any,
) -> None:
    setup, backend, store = prepared
    backend.auto_secret = False
    receipt = await _provision(setup, backend, store)
    assert receipt.secret_id == SECRET_ID
    assert [(method, path) for method, path, _, _ in backend.requests].count((
        "POST",
        f"/api/admin/clients/{CLIENT}/secrets",
    )) == 1
    assert store.events.count("write") == 1


@pytest.mark.parametrize("loss", ["client_post", "client_readback", "secret_post"])
async def test_interrupted_creation_refuses_retry_without_adopting(
    prepared: Any, loss: str
) -> None:
    from moneybin.services.remote_access.identity_setup import IdentitySetupError

    setup, backend, store = prepared
    backend.users[OWNER] = _owner()
    if loss == "client_readback":
        backend.fail_client_readback = True
    elif loss == "client_post":
        backend.lose_response = "POST", "/api/admin/clients"
    else:
        backend.auto_secret = False
        backend.lose_response = "POST", f"/api/admin/clients/{CLIENT}/secrets"
    with pytest.raises(IdentitySetupError) as caught:
        await _provision(setup, backend, store)
    assert VALUE not in str(caught.value)
    assert CLIENT in backend.clients
    assert store.values == {}
    backend.lose_response = None
    backend.overrides.clear()
    backend.requests.clear()
    with pytest.raises(IdentitySetupError, match="explicit recovery"):
        await _provision(setup, backend, store)
    assert all(method == "GET" for method, _, _, _ in backend.requests)
    assert len(backend.secrets) == 1
    assert store.values == {}


async def test_store_accepts_then_raises_resumes_exact_binding_read_only(
    prepared: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin.services.remote_access.identity_setup import IdentitySetupError

    setup, backend, store = prepared
    original = store.set_key

    def accepted_then_raised(name: str, value: str) -> None:
        original(name, value)
        raise SecretStorageUnavailableError(VALUE)

    monkeypatch.setattr(store, "set_key", accepted_then_raised)
    with pytest.raises(IdentitySetupError) as caught:
        await _provision(setup, backend, store)
    assert VALUE not in str(caught.value)
    assert REMOTE_MCP_OIDC_CLIENT_SECRET in store.values
    monkeypatch.setattr(store, "set_key", original)
    backend.requests.clear()
    receipt = await _provision(setup, backend, store)
    assert receipt.secret_id == SECRET_ID
    assert all(method == "GET" for method, _, _, _ in backend.requests)
    assert len(backend.secrets) == 1


async def test_prepared_object_cannot_continue_after_ownership_ends(
    prepared: Any,
) -> None:
    from moneybin.services.remote_access.identity_setup import IdentitySetupError

    setup, backend, store = prepared
    backend.ownership.close()
    with pytest.raises(IdentitySetupError):
        await _provision(setup, backend, store)
    assert backend.requests == []
    assert store.events == []


async def test_preparation_after_provider_socket_is_refused(prepared: Any) -> None:
    _, backend, _ = prepared
    with pytest.raises(SetupJournalError):
        _prepare(backend.bootstrap, backend.ownership)
    assert backend.requests == []


async def test_optional_unconfigured_owner_and_client_use_journaled_ids(
    prepared: Any,
) -> None:
    setup, backend, store = prepared
    receipt = await _provision(
        setup,
        backend,
        store,
        config=_config(backend, upstream_client_id=None, owner_subject=None),
    )
    assert receipt.owner_id == OWNER
    assert receipt.client_id == CLIENT


async def test_unknown_extra_secret_is_never_adopted_or_deleted(prepared: Any) -> None:
    setup, backend, store = prepared
    _existing(backend, store)
    backend.secrets.insert(0, {**_secret(), "id": OWNER})
    before = list(backend.secrets)
    receipt = await _provision(setup, backend, store)
    assert receipt.secret_id == SECRET_ID
    assert backend.secrets == before
    assert all(method == "GET" for method, _, _, _ in backend.requests)


async def test_changed_secure_readback_refuses_without_provider_secret_mutation(
    prepared: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin.services.remote_access.identity_setup import IdentitySetupError

    setup, backend, store = prepared
    _existing(backend, store)
    original = store.get_key
    reads = 0

    def changed_readback(name: str) -> str:
        nonlocal reads
        reads += 1
        value = original(name)
        if reads == 2:
            changed = json.loads(value)
            changed["secret"] = VALUE + "-changed"
            return json.dumps(changed)
        return value

    monkeypatch.setattr(store, "get_key", changed_readback)
    with pytest.raises(IdentitySetupError, match="explicit recovery"):
        await _provision(setup, backend, store)
    assert all(method == "GET" for method, _, _, _ in backend.requests)
    assert all(not path.endswith("/secrets") for _, path, _, _ in backend.requests)
    assert store.events == ["read", "read"]


async def test_ownership_ended_during_store_load_prevents_provider_io(
    prepared: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin.services.remote_access.identity_setup import IdentitySetupError

    setup, backend, store = prepared
    _existing(backend, store)
    original = store.get_key

    def release_after_read(name: str) -> str:
        result = original(name)
        backend.ownership.close()
        return result

    monkeypatch.setattr(store, "get_key", release_after_read)
    with pytest.raises(IdentitySetupError):
        await _provision(setup, backend, store)
    assert backend.requests == []
    assert "write" not in store.events


async def test_failed_store_write_never_recreates_or_deletes_provider_secret(
    prepared: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin.services.remote_access.identity_setup import IdentitySetupError

    setup, backend, store = prepared

    def denied_write(name: str, value: str) -> None:
        raise SecretStorageUnavailableError(VALUE)

    monkeypatch.setattr(store, "set_key", denied_write)
    with pytest.raises(IdentitySetupError) as caught:
        await _provision(setup, backend, store)
    assert VALUE not in str(caught.value)
    assert store.values == {}
    backend.requests.clear()
    with pytest.raises(IdentitySetupError, match="explicit recovery"):
        await _provision(setup, backend, store)
    assert all(method == "GET" for method, _, _, _ in backend.requests)
    assert len(backend.secrets) == 1


@pytest.mark.parametrize(
    "expires",
    [
        "9999-01-01T00:00:00Z",
        "9999-01-01T03:00:00+03:00",
    ],
)
async def test_aware_unexpired_managed_secret_is_accepted(
    prepared: Any, expires: str
) -> None:
    setup, backend, store = prepared
    _existing(backend, store)
    backend.secrets[0]["expiresAt"] = expires
    receipt = await _provision(setup, backend, store)
    assert receipt.secret_id == SECRET_ID
    assert all(method == "GET" for method, _, _, _ in backend.requests)


async def test_duplicate_provider_problem_cannot_mutate_setup_or_store(
    prepared: Any, caplog: pytest.LogCaptureFixture
) -> None:
    from moneybin.services.remote_access.identity_setup import IdentitySetupError

    setup, backend, store = prepared
    payload = json.dumps({
        "title": "Synthetic problem",
        "status": 404,
        "detail": VALUE,
        "code": "user_not_found",
        "request_id": "synthetic-request",
    }).replace(
        '"code": "user_not_found"',
        '"code": "proxy_not_found", "code": "user_not_found"',
    )
    backend.raw_responses["GET", f"/api/admin/users/{OWNER}"] = 404, payload.encode()
    with pytest.raises(IdentitySetupError) as caught:
        await _provision(setup, backend, store)
    assert VALUE not in str(caught.value)
    assert VALUE not in caplog.text
    assert [(method, path) for method, path, _, _ in backend.requests] == [
        ("GET", "/api/admin/application-configuration"),
        ("GET", "/api/application-configuration"),
        ("GET", f"/api/admin/users/{OWNER}"),
    ]
    assert store.values == {}
    assert store.events == ["read"]


@pytest.mark.parametrize("resume", [False, True])
@pytest.mark.parametrize(
    "key",
    [
        "appName",
        "appearance",
        "assetEnvFiles",
        "webauthnUserVerification",
        "allowUserSignups",
        "uiConfigDisabled",
    ],
)
async def test_effective_policy_mismatch_precedes_all_provider_and_store_mutations(
    prepared: Any, resume: bool, key: str, caplog: pytest.LogCaptureFixture
) -> None:
    from moneybin.services.remote_access.identity_setup import IdentitySetupError

    setup, backend, store = prepared
    if resume:
        _existing(backend, store)
    before = dict(store.values)
    public = key == "uiConfigDisabled"
    path = (
        "/api/application-configuration"
        if public
        else "/api/admin/application-configuration"
    )
    rows = application_configuration(public=public)
    next(row for row in rows if row["key"] == key)["value"] = VALUE
    backend.overrides["GET", path] = 200, rows
    with pytest.raises(IdentitySetupError) as caught:
        await _provision(setup, backend, store)
    assert VALUE not in str(caught.value)
    assert VALUE not in caplog.text
    assert all(method == "GET" for method, _, _, _ in backend.requests)
    assert all(
        "application-configuration" in path for _, path, _, _ in backend.requests
    )
    assert store.values == before
    assert store.events == ["read"]
