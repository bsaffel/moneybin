"""Client key ceremonies through real crypto and synthetic broker transport."""

import base64
import fcntl
import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event
from typing import Any, cast
from uuid import uuid4

import httpx
import pyrage
import pytest
from pydantic import SecretStr

from moneybin.connectors.sync_client import SyncClient
from moneybin.connectors.sync_errors import SyncAPIError, SyncAuthError
from moneybin.secrets import SecretNotFoundError, SecretStore, SecretUnavailableError

pytestmark = pytest.mark.unit
OWNER = {"issuer": "https://identity.example", "subject": "synthetic-owner"}
DATE = "2099-01-01T00:00:00Z"
# Released pyrage has no stubs; these are real native calls in the fake broker.
_native = cast(Any, pyrage)


class MemoryStore(SecretStore):
    """Synthetic secure backend; never touches the OS keychain."""

    def __init__(self) -> None:
        """Start with synthetic opaque credentials in isolated storage."""
        self.values: dict[str, str] = {
            "jwt": "opaque-access",
            "refresh_token": "opaque-refresh",
            "server": "https://broker.example/api",
        }
        self.denied = False

    def require_sync_scope(self) -> None:
        pass

    def get_key(self, name: str) -> str:
        if self.denied:
            raise SecretUnavailableError("synthetic denial")
        if name not in self.values:
            raise SecretNotFoundError("absent")
        return self.values[name]

    def set_key(self, name: str, value: str) -> None:
        self.values[name] = value

    def delete_key(self, name: str) -> None:
        self.values.pop(name, None)


class Broker:
    """Deterministic authority with native encrypted possession challenges."""

    def __init__(self) -> None:
        """Start without any staged or active key."""
        self.owner = dict(OWNER)
        self.active: dict[str, Any] | None = None
        self.registration: dict[str, Any] | None = None
        self.registration_id = str(uuid4())
        self.action_id = str(uuid4())
        self.challenge_id = str(uuid4())
        self.action_state = "confirmed"
        self.local_admin = False
        self.action_digest = "d" * 64
        self.activation_bodies: list[bytes] = []
        self.receipts: dict[bytes, dict[str, Any]] = {}
        self.refuse_replay = False
        self.stage_bodies: list[bytes] = []
        self.paths: list[str] = []
        self.lose_activation = False
        self.lose_stage = False
        self.refresh_on_stage = False
        self.refreshed_owner: dict[str, str] | None = None

    def challenge(self) -> dict[str, Any]:
        assert self.registration is not None
        plain = {
            "version": 1,
            "suite": "age-x25519-v1",
            "subject": self.owner,
            "registration_id": self.registration_id,
            "generation": self.registration["generation"],
            "expected_generation": self.registration["expected_generation"],
            "operation": self.registration["operation"],
            "challenge_id": self.challenge_id,
            "challenge_response": base64.b64encode(b"r" * 32).decode(),
        }
        encrypted: bytes = _native.encrypt(
            json.dumps(plain).encode(),
            [_native.x25519.Recipient.from_str(self.registration["recipient"])],
        )
        return {
            "version": 1,
            "suite": "age-x25519-v1",
            "registration_id": self.registration_id,
            "generation": self.registration["generation"],
            "challenge_id": self.challenge_id,
            "challenge_ciphertext": base64.b64encode(encrypted).decode(),
            "challenge_expires_at": DATE,
            "registration_expires_at": DATE,
        }

    def handle(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path.removeprefix("/api")
        self.paths.append(path)
        if path == "/auth/refresh":
            if self.refreshed_owner:
                self.owner = self.refreshed_owner
            return httpx.Response(
                200,
                json={
                    "access_token": "new-opaque",
                    "refresh_token": "new-refresh",
                    "expires_in": 3600,
                },
            )
        if path == "/sync/keys/readiness":
            return httpx.Response(
                200,
                json={
                    "version": 1,
                    "suite": "age-x25519-v1",
                    "subject": self.owner,
                    "ready": self.active is not None,
                    "active": self.active,
                    "recovery_ready": self.active is not None,
                    "current_generation": self.active["generation"]
                    if self.active
                    else None,
                },
            )
        if path == "/sync/keys/registrations":
            if self.refresh_on_stage:
                self.refresh_on_stage = False
                return httpx.Response(401)
            self.stage_bodies.append(request.content)
            incoming = json.loads(request.content)
            if (
                self.registration
                and incoming["generation"] != self.registration["generation"]
            ):
                self.registration_id, self.action_id, self.challenge_id = (
                    str(uuid4()),
                    str(uuid4()),
                    str(uuid4()),
                )
            self.registration = json.loads(request.content)
            if self.lose_stage:
                self.lose_stage = False
                raise httpx.ReadError("synthetic stage response loss")
            return httpx.Response(200, json=self.challenge())
        if path == "/sync/keys/backup":
            assert self.registration is not None
            return httpx.Response(
                200,
                content=base64.b64decode(self.registration["backup_ciphertext"]),
                headers={
                    "Content-Type": "application/octet-stream",
                    "Cache-Control": "no-store",
                },
            )
        if path == "/sync/keys/actions" or path.endswith("/restart"):
            if path.endswith("/restart"):
                self.action_id, self.challenge_id = str(uuid4()), str(uuid4())
                self.action_digest = "e" * 64
                self.action_state = "pending" if self.local_admin else "confirmed"
            return httpx.Response(
                200,
                json={
                    "version": 1,
                    "action_id": self.action_id,
                    "action_digest": self.action_digest,
                    "expires_at": 4070908800,
                    **(
                        {"authorization_method": "local_admin"}
                        if self.local_admin
                        else {
                            "authorization_url": f"https://authorize.example/auth/key_actions/{self.action_id}",
                        }
                    ),
                },
            )
        if path.endswith("/challenge"):
            return httpx.Response(200, json=self.challenge())
        if path.startswith("/sync/keys/actions/"):
            return httpx.Response(
                200,
                json={
                    "version": 1,
                    "action_id": self.action_id,
                    "action_digest": self.action_digest,
                    "state": self.action_state,
                    "expires_at": 4070908800,
                    "session_revocation": {
                        "state": "not_required",
                        "final_cutoff": None,
                    },
                    "ordinary_access_blocked": False,
                },
            )
        if path == "/sync/keys/activate":
            assert self.registration is not None
            self.activation_bodies.append(request.content)
            if self.refuse_replay:
                return httpx.Response(409, text="synthetic missing receipt")
            if request.content in self.receipts:
                return httpx.Response(200, json=self.receipts[request.content])
            assert json.loads(request.content) == {
                "challenge_id": self.challenge_id,
                "challenge_response": base64.b64encode(b"r" * 32).decode(),
                "reauth_proof": self.action_id,
            }
            if self.action_state != "confirmed":
                return httpx.Response(403, text="private provider response")
            self.active = {
                k: self.registration[k]
                for k in ("generation", "recipient", "backup_digest")
            }
            receipt = {
                "version": 1,
                "suite": "age-x25519-v1",
                **self.active,
                "expected_generation": self.registration["expected_generation"],
                "subject": self.owner,
                "registration_id": self.registration_id,
                "committed_at": DATE,
                "receipt_expires_at": DATE,
            }
            self.receipts[request.content] = receipt
            if self.lose_activation:
                self.lose_activation = False
                raise httpx.ReadError("private transport material")
            return httpx.Response(200, json=receipt)
        raise AssertionError(path)


def context(tmp_path: Path) -> tuple[Any, MemoryStore, Broker]:
    from moneybin.services.sync_key_service import SyncKeyService

    store, broker = MemoryStore(), Broker()
    client = SyncClient("https://broker.example/api", secret_store=store)
    client._client = httpx.Client(transport=httpx.MockTransport(broker.handle))  # type: ignore[reportPrivateUsage]
    service = SyncKeyService(client, secrets=store, lock_path=tmp_path / "keys.lock")
    return service, store, broker


def terminal(*, wrong: bool = False, interactive: bool = True) -> Any:
    from moneybin.services.sync_key_service import KeyInteraction

    shown: list[SecretStr] = []
    return KeyInteraction(
        interactive=interactive,
        show_secret=shown.append,
        read_secret=lambda: SecretStr("wrong") if wrong else shown[-1],
        authorize=lambda _: None,
    )


def test_setup_uses_native_crypto_and_persists_usable_identity(tmp_path: Path) -> None:
    service, store, broker = context(tmp_path)
    result = service.setup(terminal())
    assert result.ready and result.recovery_ready
    assert broker.active is not None
    assert any(k.startswith("delivery_identity:") for k in store.values)
    assert service.status().ready
    assert all(path.startswith(("/sync/keys/", "/auth/")) for path in broker.paths)


def test_status_does_not_pin_first_inspection(tmp_path: Path) -> None:
    service, store, _ = context(tmp_path)
    before = dict(store.values)
    assert not service.status().ready
    assert store.values == before


def test_status_rejects_active_recipient_outside_current_generation(
    tmp_path: Path,
) -> None:
    service, store, broker = context(tmp_path)
    assert service.setup(terminal()).ready
    before = dict(store.values)

    def handle(request: httpx.Request) -> httpx.Response:
        response = broker.handle(request)
        if request.url.path.endswith("/readiness"):
            return httpx.Response(
                200, json={**response.json(), "current_generation": str(uuid4())}
            )
        return response

    service._client._client = httpx.Client(transport=httpx.MockTransport(handle))
    with pytest.raises(SyncAPIError, match="generation"):
        service.status()
    assert store.values == before


@pytest.mark.parametrize("mode", ["setup", "recover"])
def test_noninteractive_refuses_before_network_or_storage(
    tmp_path: Path, mode: str
) -> None:
    service, store, broker = context(tmp_path)
    before = dict(store.values)
    with pytest.raises(SyncAPIError, match="interactive"):
        getattr(service, mode)(terminal(interactive=False))
    assert not broker.paths and store.values == before


def test_wrong_reentry_prevents_remote_mutation(tmp_path: Path) -> None:
    service, _, broker = context(tmp_path)
    with pytest.raises(ValueError, match="Recovery failed"):
        service.setup(terminal(wrong=True))
    assert not broker.stage_bodies and not broker.activation_bodies


def test_changed_owner_refuses_before_private_key_use(tmp_path: Path) -> None:
    service, store, broker = context(tmp_path)
    service.setup(terminal())
    before = dict(store.values)
    broker.owner = {**OWNER, "subject": "other-owner"}
    with pytest.raises(SyncAPIError, match="identity"):
        service.recover(terminal())
    assert store.values == before


def test_changed_owner_after_refresh_cannot_retry_stage(tmp_path: Path) -> None:
    service, _, broker = context(tmp_path)
    broker.refresh_on_stage = True
    broker.refreshed_owner = {**OWNER, "subject": "other-owner"}
    with pytest.raises(SyncAPIError, match="identity"):
        service.setup(terminal())
    assert not broker.stage_bodies


def test_activation_loss_replays_exact_body_and_original_generation(
    tmp_path: Path,
) -> None:
    service, _, broker = context(tmp_path)
    broker.lose_activation = True
    with pytest.raises(SyncAPIError):
        service.setup(terminal())
    generation = broker.active and broker.active["generation"]
    assert service.setup(terminal()).ready
    assert broker.active and broker.active["generation"] == generation
    assert len(broker.stage_bodies) == 1
    assert broker.activation_bodies[0] == broker.activation_bodies[1]


def test_authentication_without_confirmation_cannot_activate(tmp_path: Path) -> None:
    service, _, broker = context(tmp_path)
    broker.action_state = "authenticated"
    result = service.setup(terminal())
    assert not result.ready and result.action
    assert not broker.activation_bodies


def test_explicit_restart_preserves_staged_backup(tmp_path: Path) -> None:
    service, _, broker = context(tmp_path)
    broker.action_state = "expired"
    assert not service.setup(terminal()).ready
    original = broker.stage_bodies[0]
    assert service.setup(terminal(), restart=True).ready
    assert broker.stage_bodies == [original]


@pytest.mark.parametrize("field", ["action_id", "action_digest"])
def test_local_approval_must_match_retained_action(tmp_path: Path, field: str) -> None:
    service, _, broker = context(tmp_path)
    broker.local_admin = True
    broker.action_state = "pending"
    assert not service.setup(terminal()).ready
    setattr(broker, field, str(uuid4()) if field == "action_id" else "f" * 64)
    broker.action_state = "confirmed"
    with pytest.raises(SyncAPIError, match="authorization changed"):
        service.setup(terminal())
    assert not broker.activation_bodies


def test_local_restart_cannot_switch_to_cloud(tmp_path: Path) -> None:
    service, store, broker = context(tmp_path)
    broker.local_admin = True
    broker.action_state = "expired"
    assert not service.setup(terminal()).ready
    before = dict(store.values)
    broker.local_admin = False
    with pytest.raises(SyncAPIError, match="authorization changed"):
        service.setup(terminal(), restart=True)
    assert store.values == before and not broker.activation_bodies


@pytest.mark.parametrize("abandon", [False, True])
def test_restart_never_restarts_a_fresh_action(tmp_path: Path, abandon: bool) -> None:
    from dataclasses import replace

    service, _, broker = context(tmp_path)
    if abandon:
        broker.action_state = "expired"
        assert not service.setup(terminal()).ready
        broker.action_state = "confirmed"
    interaction = replace(terminal(), restart_unfinished=lambda: abandon)
    assert service.setup(interaction, restart=True).ready
    assert not any(path.endswith("/restart") for path in broker.paths)


def test_denied_storage_is_not_first_use(tmp_path: Path) -> None:
    service, store, broker = context(tmp_path)
    store.denied = True
    with pytest.raises(SecretUnavailableError):
        service.setup(terminal())
    assert not broker.paths


def test_conflicting_concurrent_first_pins_have_one_winner(tmp_path: Path) -> None:
    first, store, _ = context(tmp_path)
    second, _, broker = context(tmp_path)
    second._secrets = store
    broker.owner = {**OWNER, "subject": "other-owner"}
    with ThreadPoolExecutor(max_workers=2) as pool:
        outcomes = list(pool.map(_attempt_setup, [first, second]))
    assert sum(outcomes) == 1


def _attempt_setup(service: Any) -> bool:
    try:
        return bool(service.setup(terminal()).ready)
    except SyncAPIError:
        return False


def test_wrong_recovery_preserves_existing_generation_keys(tmp_path: Path) -> None:
    service, store, _ = context(tmp_path)
    service.setup(terminal())
    before = dict(store.values)
    with pytest.raises(ValueError, match="Recovery failed"):
        service.recover(terminal(wrong=True))
    assert store.values == before and service.status().ready


def test_new_profile_recovers_authenticated_backup(tmp_path: Path) -> None:
    from moneybin.services.sync_key_service import KeyInteraction, SyncKeyService

    service, _, broker = context(tmp_path)
    saved: list[SecretStr] = []
    interaction = KeyInteraction(True, saved.append, lambda: saved[-1], lambda _: None)
    service.setup(interaction)
    fresh = MemoryStore()
    client = SyncClient("https://broker.example/api", secret_store=fresh)
    client._client = httpx.Client(transport=httpx.MockTransport(broker.handle))  # type: ignore[reportPrivateUsage]
    recovered = SyncKeyService(client, secrets=fresh, lock_path=tmp_path / "fresh.lock")
    assert not recovered.status().ready
    assert recovered.recover(interaction).ready
    assert any(k.startswith("delivery_identity:") for k in fresh.values)


@pytest.mark.parametrize("recover", [False, True])
def test_local_key_status_after_pairing_again(tmp_path: Path, recover: bool) -> None:
    service, store, broker = context(tmp_path)
    broker.local_admin = True
    interaction = terminal()
    original = service.setup(interaction)
    assert original.ready
    retained = store.values["key_lifecycle:v1"]
    assert json.loads(retained)["last_action"]["action_id"] == broker.action_id
    store.values.update({"jwt": "paired-again", "refresh_token": "new-refresh"})
    requests: list[str] = []

    def handle(request: httpx.Request) -> httpx.Response:
        assert request.headers["Authorization"] == "Bearer paired-again"
        requests.append(request.url.path)
        if request.url.path.endswith(f"/actions/{broker.action_id}"):
            return httpx.Response(409)
        return broker.handle(request)

    service._client._client = httpx.Client(transport=httpx.MockTransport(handle))
    if recover:
        identity = next(k for k in store.values if k.startswith("delivery_identity:"))
        store.values.pop(identity)
        assert service.recover(interaction).ready
    status = service.status()
    assert status.ready and status.recovery_ready
    assert status.generation == original.generation
    assert requests[-1].endswith("/readiness")
    assert store.values["key_lifecycle:v1"] == retained
    broker.owner = {**OWNER, "subject": "another-owner"}
    with pytest.raises(SyncAPIError, match="identity"):
        service.status()


def test_cloud_key_status_retains_session_revocation_warning(tmp_path: Path) -> None:
    service, _, broker = context(tmp_path)
    assert service.setup(terminal()).ready

    def handle(request: httpx.Request) -> httpx.Response:
        response = broker.handle(request)
        if request.url.path.endswith(f"/actions/{broker.action_id}"):
            return httpx.Response(
                200,
                json={
                    **response.json(),
                    "ordinary_access_blocked": True,
                    "session_revocation": {"state": "pending", "final_cutoff": None},
                },
            )
        return response

    service._client._client = httpx.Client(transport=httpx.MockTransport(handle))
    status = service.status()
    assert status.action and "ordinary access remains blocked" in status.action


def test_setup_and_recovery_lock_identity_check_write_and_readback(
    tmp_path: Path,
) -> None:
    from moneybin.services.sync_key_service import KeyInteraction, SyncKeyService

    class CheckedStore(MemoryStore):
        def __init__(self, lock: Path) -> None:
            super().__init__()
            self.lock = lock
            self.events: list[str] = []

        def check(self, name: str, event: str) -> None:
            if not name.startswith("delivery_identity:") or len(self.events) >= 3:
                return
            with self.lock.open("a") as handle, pytest.raises(BlockingIOError):
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.events.append(event)

        def get_key(self, name: str) -> str:
            self.check(name, "read")
            return super().get_key(name)

        def set_key(self, name: str, value: str) -> None:
            self.check(name, "write")
            super().set_key(name, value)

    broker = Broker()
    saved: list[SecretStr] = []
    interaction = KeyInteraction(True, saved.append, lambda: saved[-1], lambda _: None)
    for operation in ("setup", "recover"):
        store = CheckedStore(tmp_path / f"{operation}.lock")
        client = SyncClient("https://broker.example/api", secret_store=store)
        client._client = httpx.Client(transport=httpx.MockTransport(broker.handle))  # type: ignore[reportPrivateUsage]
        service = SyncKeyService(client, secrets=store, lock_path=store.lock)
        assert getattr(service, operation)(interaction).ready
        assert store.events == ["read", "write", "read"]


def test_changed_selected_base_prefix_refuses_before_network(tmp_path: Path) -> None:
    service, store, broker = context(tmp_path)
    service.setup(terminal())
    broker.paths.clear()
    service._client = SyncClient("https://broker.example/other", secret_store=store)
    with pytest.raises(SyncAPIError, match="identity"):
        service.status()
    assert not broker.paths


def test_malformed_secure_record_is_not_absence(tmp_path: Path) -> None:
    from moneybin.secrets import SecretStorageUnavailableError

    service, store, broker = context(tmp_path)
    store.values["key_lifecycle:v1"] = '{"version":true}'
    with pytest.raises(SecretStorageUnavailableError, match="state is invalid"):
        service.setup(terminal())
    assert not broker.paths


@pytest.mark.parametrize("command", ["setup", "recover"])
def test_expired_session_asks_for_a_new_login(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    command: str,
) -> None:

    monkeypatch.setenv("HOME", str(tmp_path))
    service, _, _ = context(tmp_path)
    paths: list[str] = []

    def expired(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path)
        return httpx.Response(401, text="private-response")

    service._client._client = httpx.Client(transport=httpx.MockTransport(expired))
    with pytest.raises(SyncAuthError, match="moneybin sync login") as raised:
        getattr(service, command)(terminal())
    assert paths == ["/api/sync/keys/readiness", "/api/auth/refresh"]
    for marker in ("opaque-access", "opaque-refresh", "private-response"):
        assert marker not in str(raised.value)
        assert marker not in caplog.text


def test_explicit_unfinished_reset_retains_generation_key(tmp_path: Path) -> None:
    from moneybin.services.sync_key_service import KeyInteraction

    service, store, broker = context(tmp_path)

    def interrupted() -> SecretStr:
        raise KeyboardInterrupt

    first = KeyInteraction(True, lambda _: None, interrupted, lambda _: None)
    with pytest.raises(KeyboardInterrupt):
        service.setup(first)
    keys = {k: v for k, v in store.values.items() if k.startswith("delivery_identity:")}
    shown: list[SecretStr] = []
    reset = KeyInteraction(
        True,
        shown.append,
        lambda: shown[-1],
        lambda _: None,
        restart_unfinished=lambda: True,
    )
    assert service.setup(reset).ready
    assert all(store.values[k] == v for k, v in keys.items())
    assert len([k for k in store.values if k.startswith("delivery_identity:")]) == 2
    assert len(broker.stage_bodies) == 1


@pytest.mark.parametrize("pause", ["abandon", "resume", "secret"])
def test_changed_owner_at_local_prompt_preserves_pending_before_use(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, pause: str
) -> None:
    from moneybin.services import sync_key_service
    from moneybin.services.sync_key_service import KeyInteraction

    service, store, broker = context(tmp_path)
    saved: list[SecretStr] = []

    def interrupted() -> SecretStr:
        raise KeyboardInterrupt

    first = KeyInteraction(True, saved.append, interrupted, lambda _: None)
    with pytest.raises(KeyboardInterrupt):
        service.setup(first)
    before = dict(store.values)

    def confirm() -> bool:
        if pause != "secret":
            broker.owner = {**OWNER, "subject": "other-owner"}
        return pause == "abandon"

    def reenter() -> SecretStr:
        assert pause == "secret", "the owner changed before reentry"
        broker.owner = {**OWNER, "subject": "other-owner"}
        return saved[-1]

    def forbidden(*args: object, **kwargs: object) -> None:
        pytest.fail("owner change allowed private key use or generation")

    monkeypatch.setattr(sync_key_service, "generate_identity", forbidden)
    monkeypatch.setattr(sync_key_service, "unwrap_recovery", forbidden)
    retry = KeyInteraction(True, saved.append, reenter, lambda _: None, confirm)
    with pytest.raises(SyncAPIError, match="identity"):
        service.setup(retry)
    assert store.values == before
    assert len(saved) == 1
    assert not broker.stage_bodies and not broker.activation_bodies


def test_ambiguous_stage_defaults_to_exact_resume(tmp_path: Path) -> None:
    from moneybin.services.sync_key_service import KeyInteraction

    service, _, broker = context(tmp_path)
    saved: list[SecretStr] = []

    interaction = KeyInteraction(
        True,
        saved.append,
        lambda: saved[-1],
        lambda _: None,
        restart_unfinished=lambda: False,
    )
    broker.lose_stage = True
    with pytest.raises(SyncAPIError):
        service.setup(interaction)
    assert service.setup(interaction).ready
    assert broker.stage_bodies[0] == broker.stage_bodies[1]


@pytest.mark.parametrize("interruption", ["expired_action", "lost_stage_response"])
def test_explicit_restart_of_uploaded_unactivated_operation(
    tmp_path: Path, interruption: str
) -> None:
    from moneybin.services.sync_key_service import KeyInteraction

    service, store, broker = context(tmp_path)
    saved: list[SecretStr] = []
    first = KeyInteraction(True, saved.append, lambda: saved[-1], lambda _: None)
    if interruption == "expired_action":
        broker.action_state = "expired"
        assert not service.setup(first).ready
    else:
        broker.lose_stage = True
        with pytest.raises(SyncAPIError):
            service.setup(first)
    original = json.loads(broker.stage_bodies[0])
    retained = {
        k: v for k, v in store.values.items() if k.startswith("delivery_identity:")
    }
    broker.action_state = "confirmed"
    reset = KeyInteraction(
        True,
        saved.append,
        lambda: saved[-1],
        lambda _: None,
        restart_unfinished=lambda: True,
    )
    assert service.setup(reset).ready
    assert broker.active and broker.active["generation"] != original["generation"]
    assert (
        json.loads(broker.stage_bodies[-1])["backup_ciphertext"]
        != original["backup_ciphertext"]
    )
    assert all(store.values[k] == value for k, value in retained.items())


@pytest.mark.parametrize("winner", ["activation", "reset"])
def test_reset_cas_races_against_activation_publication(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, winner: str
) -> None:
    from moneybin.services.sync_key_service import KeyInteraction, SyncKeyService

    active, store, broker = context(tmp_path)
    broker.action_state = "pending"
    assert not active.setup(terminal()).ready
    original_generation = broker.registration and broker.registration["generation"]
    original_challenge = broker.challenge_id
    broker.action_state = "confirmed"
    other = SyncKeyService(
        active._client, secrets=store, lock_path=tmp_path / "keys.lock"
    )
    gate, allow, published = Event(), Event(), Event()
    original_save = active._save

    def pause_publication(previous: Any, record: Any) -> Any:
        if record.pending and record.pending.activation_bytes is not None:
            gate.set()
            assert allow.wait(10)
            result = original_save(previous, record)
            published.set()
            return result
        return original_save(previous, record)

    monkeypatch.setattr(active, "_save", pause_publication)
    saved: list[SecretStr] = []

    def confirm_reset() -> bool:
        if winner == "activation":
            allow.set()
            assert published.wait(10)
        return True

    interaction = KeyInteraction(
        True,
        saved.append,
        lambda: saved[-1],
        lambda _: None,
        restart_unfinished=confirm_reset,
    )
    with ThreadPoolExecutor(max_workers=1) as pool:
        publication = pool.submit(active.setup, terminal())
        assert gate.wait(10)
        try:
            if winner == "activation":
                with pytest.raises(SyncAPIError, match="changed"):
                    other.setup(interaction)
                assert publication.result(timeout=10).ready
                assert (
                    broker.active and broker.active["generation"] == original_generation
                )
                assert len(broker.stage_bodies) == 1
            else:
                assert other.setup(interaction).ready
                allow.set()
                with pytest.raises(SyncAPIError, match="changed"):
                    publication.result(timeout=10)
                assert (
                    broker.active and broker.active["generation"] != original_generation
                )
                assert all(
                    json.loads(body)["challenge_id"] != original_challenge
                    for body in broker.activation_bodies
                )
        finally:
            allow.set()


def test_failed_pin_readback_stops_before_generation_or_upload(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin.secrets import SecretStorageUnavailableError

    service, store, broker = context(tmp_path)
    original = store.set_key

    def corrupt(name: str, value: str) -> None:
        original(name, value + "corruption" if name == "key_lifecycle:v1" else value)

    monkeypatch.setattr(store, "set_key", corrupt)
    with pytest.raises(SecretStorageUnavailableError, match="readback"):
        service.setup(terminal())
    assert not broker.stage_bodies
    assert not any(k.startswith("delivery_identity:") for k in store.values)


def test_canceled_unfinished_resume_preserves_all_state(tmp_path: Path) -> None:
    from moneybin.services.sync_key_service import KeyInteraction

    service, store, broker = context(tmp_path)

    def canceled() -> SecretStr:
        raise KeyboardInterrupt

    interaction = KeyInteraction(True, lambda _: None, canceled, lambda _: None)
    with pytest.raises(KeyboardInterrupt):
        service.setup(interaction)
    before = dict(store.values)
    with pytest.raises(KeyboardInterrupt):
        service.setup(interaction)
    assert store.values == before and not broker.stage_bodies


@pytest.mark.parametrize("field", ["version", "pending", "last_action"])
def test_truncated_secure_record_refuses_before_network(
    tmp_path: Path, field: str
) -> None:
    from moneybin.secrets import SecretStorageUnavailableError

    service, store, broker = context(tmp_path)
    service.setup(terminal())
    record = json.loads(store.values["key_lifecycle:v1"])
    del record[field]
    store.values["key_lifecycle:v1"] = json.dumps(record)
    broker.paths.clear()
    with pytest.raises(SecretStorageUnavailableError):
        service.status()
    assert not broker.paths


def test_missing_pending_progress_cannot_reclassify_upload_as_unfinished(
    tmp_path: Path,
) -> None:
    from moneybin.secrets import SecretStorageUnavailableError

    service, store, broker = context(tmp_path)
    broker.lose_stage = True
    with pytest.raises(SyncAPIError):
        service.setup(terminal())
    record = json.loads(store.values["key_lifecycle:v1"])
    del record["pending"]["recovery_verified"]
    store.values["key_lifecycle:v1"] = json.dumps(record)
    broker.paths.clear()
    with pytest.raises(SecretStorageUnavailableError):
        service.status()
    assert not broker.paths


@pytest.mark.parametrize(
    "field",
    [
        "owner",
        "subject",
        "pending",
        "recovery_verified",
        "registration_bytes",
        "activation_bytes",
    ],
)
def test_duplicate_secure_fields_refuse_before_effects(
    tmp_path: Path, field: str
) -> None:
    from moneybin.secrets import SecretStorageUnavailableError

    service, store, broker = context(tmp_path)
    broker.lose_activation = True
    with pytest.raises(SyncAPIError):
        service.setup(terminal())
    raw = store.values["key_lifecycle:v1"]
    if field == "owner":
        raw = '{"owner":{"issuer":"other","subject":"other"},' + raw[1:]
    elif field == "subject":
        raw = raw.replace('"subject":', r'"sub\u006aect":"other","subject":', 1)
    elif field == "pending":
        raw = raw[:-1] + ',"pending":null}'
    elif field == "recovery_verified":
        raw = raw.replace(
            '"recovery_verified":', '"recovery_verified":false,"recovery_verified":', 1
        )
    else:
        record = json.loads(raw)
        pending = record["pending"]
        key = "generation" if field == "registration_bytes" else "reauth_proof"
        pending[field] = '{"' + key + '":"other",' + pending[field][1:]
        raw = json.dumps(record)
    store.values["key_lifecycle:v1"] = raw
    before = dict(store.values)
    broker.paths.clear()
    with pytest.raises(SecretStorageUnavailableError, match="state is invalid"):
        service.setup(terminal())
    assert not broker.paths and store.values == before


@pytest.mark.parametrize("field", ["registration_bytes", "activation_bytes"])
def test_resume_preserves_exact_retained_json_bytes(tmp_path: Path, field: str) -> None:
    from moneybin.services.sync_key_service import KeyInteraction

    service, store, broker = context(tmp_path)
    broker.lose_stage = field == "registration_bytes"
    broker.lose_activation = field == "activation_bytes"
    saved: list[SecretStr] = []
    interaction = KeyInteraction(True, saved.append, lambda: saved[-1], lambda _: None)
    with pytest.raises(SyncAPIError):
        service.setup(interaction)
    record = json.loads(store.values["key_lifecycle:v1"])
    exact = " " + record["pending"][field] + "\n"
    record["pending"][field] = exact
    store.values["key_lifecycle:v1"] = json.dumps(record)
    assert service.setup(interaction).ready
    bodies = (
        broker.stage_bodies
        if field == "registration_bytes"
        else broker.activation_bodies
    )
    assert bodies[-1] == exact.encode()


def test_missing_historical_receipt_reconciles_only_exact_current_tuple(
    tmp_path: Path,
) -> None:
    service, store, broker = context(tmp_path)
    broker.lose_activation = True
    with pytest.raises(SyncAPIError):
        service.setup(terminal())
    original = broker.activation_bodies[0]
    broker.refuse_replay = True
    result = service.setup(terminal())
    assert result.ready and result.action and "readiness" in result.action
    assert broker.activation_bodies == [original, original]
    assert json.loads(store.values["key_lifecycle:v1"])["pending"] is None


def test_missing_receipt_with_different_current_tuple_preserves_pending(
    tmp_path: Path,
) -> None:
    service, store, broker = context(tmp_path)
    broker.lose_activation = True
    with pytest.raises(SyncAPIError):
        service.setup(terminal())
    before = dict(store.values)
    assert broker.active is not None
    broker.active = {**broker.active, "generation": str(uuid4())}
    broker.refuse_replay = True
    with pytest.raises(SyncAPIError):
        service.setup(terminal())
    assert store.values == before


def test_activation_receipt_replays_after_authority_expiry_without_abandon_choice(
    tmp_path: Path,
) -> None:
    from moneybin.services.sync_key_service import KeyInteraction

    service, _, broker = context(tmp_path)
    broker.lose_activation = True
    with pytest.raises(SyncAPIError):
        service.setup(terminal())
    broker.action_state = "expired"

    def forbidden() -> bool:
        pytest.fail("activation receipt replay offered abandon")

    interaction = KeyInteraction(
        True,
        lambda _: None,
        lambda: SecretStr("unused"),
        lambda _: None,
        restart_unfinished=forbidden,
    )
    assert service.setup(interaction).ready
    assert broker.activation_bodies[0] == broker.activation_bodies[1]


def test_receipt_reconciliation_does_not_swallow_denied_storage(tmp_path: Path) -> None:
    service, store, broker = context(tmp_path)
    broker.lose_activation = True
    with pytest.raises(SyncAPIError):
        service.setup(terminal())
    pending = store.values["key_lifecycle:v1"]
    broker.refuse_replay = True

    def handle(request: httpx.Request) -> httpx.Response:
        response = broker.handle(request)
        if request.url.path.endswith("/activate"):
            store.denied = True
        return response

    service._client._client = httpx.Client(transport=httpx.MockTransport(handle))
    with pytest.raises(SecretUnavailableError):
        service.setup(terminal())
    assert store.values["key_lifecycle:v1"] == pending


@pytest.mark.parametrize("slot", ["pending", "last_action"])
def test_malformed_saved_action_url_has_static_classified_refusal(
    tmp_path: Path, slot: str
) -> None:
    from moneybin.errors import classify_user_error
    from moneybin.secrets import SecretStorageUnavailableError

    service, store, broker = context(tmp_path)
    if slot == "pending":
        broker.action_state = "pending"
    service.setup(terminal())
    record = json.loads(store.values["key_lifecycle:v1"])
    action = record["pending"]["action"] if slot == "pending" else record["last_action"]
    marker = "synthetic-private-port-marker"
    action["authorization_url"] = (
        f"https://authorize.example:{marker}/auth/key_actions/{action['action_id']}"
    )
    store.values["key_lifecycle:v1"] = json.dumps(record)
    before = dict(store.values)
    broker.paths.clear()
    with pytest.raises(SecretStorageUnavailableError) as raised:
        service.status()
    assert (
        str(raised.value) == "Sync key state is invalid; retained keys were preserved."
    )
    assert marker not in str(raised.value)
    assert raised.value.__cause__ is None
    assert raised.value.__suppress_context__
    classified = classify_user_error(raised.value)
    assert classified is not None and marker not in str(classified)
    assert not broker.paths and store.values == before


def test_delivery_status_projects_only_verified_profile_without_mutation(
    tmp_path: Path,
) -> None:
    service, store, broker = context(tmp_path)
    assert service.setup(terminal()).ready
    assert broker.active
    generation = broker.active["generation"]
    before = dict(store.values)

    def handle(request: httpx.Request) -> httpx.Response:
        assert request.method == "GET"
        assert request.url.params["include_delivery"] == "true"
        response = broker.handle(request)
        return httpx.Response(
            200, json={**response.json(), "pending_generations": [generation]}
        )

    service._client._client = httpx.Client(transport=httpx.MockTransport(handle))
    result = service.delivery_status()
    assert result.ready and result.recovery_ready
    assert str(result.generation) == generation == str(result.pending_generation)
    assert broker.active["recipient"] not in repr(result)
    assert store.values == before
    broker.owner = {**OWNER, "subject": "other"}
    with pytest.raises(SyncAPIError):
        service.delivery_status()


@pytest.mark.parametrize("revoked", [False, True])
def test_unpinned_status_does_not_recommend_duplicate_enrollment(
    tmp_path: Path, revoked: bool
) -> None:
    from moneybin.adapters.sync_adapters import sync_key_actions

    service, store, broker = context(tmp_path)
    service.setup(terminal())
    assert broker.active
    generation = broker.active["generation"]
    store.values.pop("key_lifecycle:v1")
    if revoked:
        broker.active = None
    before = dict(store.values)

    def handle(request: httpx.Request) -> httpx.Response:
        response = broker.handle(request)
        return httpx.Response(
            200,
            json={
                **response.json(),
                "current_generation": generation,
                "pending_generations": [],
            },
        )

    service._client._client = httpx.Client(transport=httpx.MockTransport(handle))
    result = service.delivery_status()
    assert not result.ready and str(result.generation) == generation
    assert result.recovery_ready == (not revoked)
    assert ("revoked" if revoked else "key recover") in sync_key_actions(result)[0]
    assert store.values == before
