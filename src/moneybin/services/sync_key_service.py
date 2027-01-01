"""Local recipient custody and resumable broker key ceremonies."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
from collections.abc import Callable, Generator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from pathlib import Path
from typing import TYPE_CHECKING, Literal, Self
from uuid import UUID, uuid4

from pydantic import Field, SecretStr, ValidationError, model_validator

from moneybin.connectors.sync_client import SyncClient
from moneybin.connectors.sync_encryption_models import (
    ActivationRequest,
    ChallengePlaintext,
    DeliveryLimits,
    KeyReadiness,
    LocalKeyReadiness,
    RegistrationRequest,
    Subject,
)
from moneybin.connectors.sync_errors import SyncAPIError, SyncError
from moneybin.connectors.sync_key_models import (
    KeyActionStart,
    KeyActionStatus,
    KeyModel,
    parse_key_json,
)
from moneybin.privacy.sync_crypto import (
    SyncCryptoError,
    SyncKeyBinding,
    decrypt_fragment,
    generate_identity,
    generate_recovery_secret,
    load_identity,
    recipient_for,
    store_identity,
    unwrap_recovery,
    wrap_recovery,
)
from moneybin.secrets import (
    SecretNotFoundError,
    SecretStorageUnavailableError,
    SecretStore,
    SecretUnavailableError,
)

if TYPE_CHECKING:
    from moneybin.connectors.sync_models import SyncConnectionView
    from moneybin.services.sync_service import SyncService


_RECORD_KEY = "key_lifecycle:v1"
_RECORD_MAX_BYTES = 160000


@dataclass(frozen=True)
class LocalKeyApproval:
    """Public values the administrator can compare at the broker console."""

    action_id: str
    action_digest: str
    recipient_fingerprint: str


@dataclass(frozen=True, repr=False)
class KeyInteraction:
    """Local trusted terminal capability; secrets never become return values."""

    interactive: bool
    show_secret: Callable[[SecretStr], None]
    read_secret: Callable[[], SecretStr]
    authorize: Callable[[str | LocalKeyApproval], None]
    restart_unfinished: Callable[[], bool] = lambda: False


class _Pending(KeyModel):
    registration: RegistrationRequest = Field(repr=False)
    registration_bytes: str = Field(max_length=100000, repr=False)
    recovery_verified: bool
    backup_verified: bool
    registration_id: str | None = Field(max_length=36)
    action: KeyActionStart | None
    activation_bytes: str | None = Field(max_length=2048, repr=False)

    @model_validator(mode="after")
    def _progress(self) -> Self:
        if not self.recovery_verified and (
            self.registration_id is not None
            or self.backup_verified
            or self.action is not None
            or self.activation_bytes is not None
        ):
            raise ValueError("Invalid key operation progress")
        if (
            self.backup_verified or self.action is not None
        ) and self.registration_id is None:
            raise ValueError("Invalid key operation progress")
        if self.activation_bytes is not None and (
            self.action is None or not self.backup_verified
        ):
            raise ValueError("Invalid key operation progress")
        return self


class _Record(KeyModel):
    version: Literal[1]
    server_url: str = Field(min_length=1, max_length=4096, repr=False)
    owner: Subject = Field(repr=False)
    pending: _Pending | None
    last_action: KeyActionStart | None


def read_sync_status(
    service: SyncService,
) -> tuple[list[SyncConnectionView] | None, LocalKeyReadiness | None]:
    """Paired devices can check custody but cannot use legacy inventory."""
    try:
        connections = service.list_connections()
    except SyncAPIError as error:
        if error.status_code != 403:
            raise
        readiness = read_delivery_status(service.client)
        if readiness is None:
            raise
        return None, readiness
    return connections, read_delivery_status(service.client)


def read_delivery_status(client: SyncClient) -> LocalKeyReadiness | None:
    """Keep connection status available when custody cannot be verified."""
    try:
        profile = client.consumer_id
        if type(profile) is not str or not profile:
            return None
        try:
            store = SecretStore.for_sync(profile)
        except ValueError:
            return None
        return SyncKeyService(client, secrets=store).delivery_status()
    except (
        SyncError,
        SecretNotFoundError,
        SecretStorageUnavailableError,
        SyncCryptoError,
    ):
        return None


class SyncKeyService:
    """Pin broker ownership before any private key use or lifecycle mutation."""

    def __init__(
        self, client: SyncClient, *, secrets: SecretStore, lock_path: Path | None = None
    ) -> None:
        """Bind profile-scoped secure custody to the selected sync transport."""
        self._client = client
        self._secrets = secrets
        if lock_path is None:
            from moneybin.config import get_settings

            lock_path = get_settings().profile_dir / ".sync-keys.lock"
        self._lock_path = lock_path

    @contextmanager
    def _lock(self) -> Generator[None, None, None]:
        import fcntl

        self._lock_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        fd = os.open(self._lock_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)

    def _read(self) -> _Record | None:
        self._secrets.require_sync_scope()
        try:
            value = self._secrets.get_key(_RECORD_KEY)
        except SecretUnavailableError:
            raise
        except SecretNotFoundError:
            return None
        try:
            if len(value.encode("utf-8")) > _RECORD_MAX_BYTES:
                raise ValueError
            record = _Record.model_validate(parse_key_json(value))
            if record.server_url != self._client.server_url:
                raise SyncAPIError(
                    "Sync server identity pin does not match the selected server."
                )
            pending = record.pending
            if pending is not None:
                if (
                    RegistrationRequest.model_validate(
                        parse_key_json(pending.registration_bytes)
                    )
                    != pending.registration
                ):
                    raise ValueError
                if pending.registration_id is not None:
                    if str(UUID(pending.registration_id)) != pending.registration_id:
                        raise ValueError
                if pending.activation_bytes is not None:
                    activation = ActivationRequest.model_validate(
                        parse_key_json(pending.activation_bytes)
                    )
                    if (
                        pending.action is None
                        or activation.reauth_proof != pending.action.action_id
                    ):
                        raise ValueError
            return record
        except (ValueError, ValidationError, UnicodeError, RecursionError):
            raise SecretStorageUnavailableError(
                "Sync key state is invalid; retained keys were preserved."
            ) from None

    def _save(self, previous: _Record | None, record: _Record) -> _Record:
        # Keep the unused authorization branch absent, including on resume.
        encoded = record.model_dump_json(exclude_unset=True)
        if len(encoded.encode()) > _RECORD_MAX_BYTES:
            raise SecretStorageUnavailableError(
                "Sync key state exceeds its storage limit."
            )
        with self._lock():
            current = self._read()
            if current != previous:
                raise SyncAPIError(
                    "Sync key identity or pending operation changed; retry safely."
                )
            self._secrets.set_key(_RECORD_KEY, encoded)
            if self._secrets.get_key(_RECORD_KEY) != encoded:
                raise SecretStorageUnavailableError("Sync key state readback failed.")
        return record

    def _entry(self, *, enroll: bool) -> tuple[_Record | None, KeyReadiness]:
        self._client.key_origin()
        record = self._read()
        readiness = self._client.key_readiness(
            expected=record.owner if record else None
        )
        if record is None and enroll:
            record = self._save(
                None,
                _Record(
                    version=1,
                    server_url=self._client.server_url,
                    owner=readiness.subject,
                    pending=None,
                    last_action=None,
                ),
            )
        return record, readiness

    def _binding(self, record: _Record, generation: str) -> SyncKeyBinding:
        return SyncKeyBinding(
            record.owner.issuer,
            record.owner.subject,
            self._client.key_origin(),
            UUID(generation),
        )

    @staticmethod
    def _interactive(interaction: KeyInteraction) -> None:
        if not interaction.interactive:
            raise SyncAPIError(
                "Sync key changes require a local interactive text terminal."
            )

    def _local(
        self,
        record: _Record | None,
        readiness: KeyReadiness,
        *,
        action: str | None = None,
    ) -> LocalKeyReadiness:
        active = readiness.active
        if record is None or active is None:
            return LocalKeyReadiness(
                False, None, False, action or "Run sync key setup at a local terminal."
            )
        try:
            identity = load_identity(
                self._secrets, self._binding(record, active.generation)
            )
        except SecretUnavailableError:
            raise
        except SecretNotFoundError:
            return LocalKeyReadiness(
                False,
                UUID(active.generation),
                False,
                action or "Run sync key recover at a local terminal.",
            )
        if recipient_for(identity) != active.recipient:
            raise SyncAPIError("Local sync key does not match the active recipient.")
        return LocalKeyReadiness(
            True, UUID(active.generation), readiness.recovery_ready, action
        )

    def _action_status(self, action: KeyActionStart, owner: Subject) -> KeyActionStatus:
        status = self._client.key_action_status(action.action_id, expected=owner)
        if (
            status.action_id != action.action_id
            or status.action_digest != action.action_digest
            or status.expires_at != action.expires_at
        ):
            raise SyncAPIError("Sync key authorization changed. Activation refused.")
        return status

    def delivery_status(self) -> LocalKeyReadiness:
        """Inspect current custody and outstanding delivery without enrolling."""
        self._client.key_origin()
        record = self._read()
        state = self._client.delivery_readiness(
            expected=record.owner if record else None
        )
        local = self._local(
            record,
            state,
            action="Resume local setup." if record and record.pending else None,
        )
        return replace(
            local,
            generation=UUID(state.current_generation)
            if state.current_generation
            else None,
            recovery_ready=state.recovery_ready,
            pending_generation=UUID(state.pending_generations[0])
            if state.pending_generations
            else None,
        )

    def status(self) -> LocalKeyReadiness:
        """Read status without enrolling a pin or reconciling remote state."""
        record, readiness = self._entry(enroll=False)
        action = None
        if record and record.pending:
            action = "A retained key operation needs local resumption."
        # Completed local actions belong to the original pairing. A new pairing
        # can verify current key custody but cannot read the old approval.
        if (
            record
            and record.last_action
            and record.last_action.authorization_method != "local_admin"
        ):
            remote = self._action_status(record.last_action, record.owner)
            if remote.ordinary_access_blocked:
                action = (
                    "Key activated; ordinary access remains blocked. Session revocation is "
                    + remote.session_revocation.state
                    + "."
                )
        return self._local(record, readiness, action=action)

    def delivery_owner(self) -> Subject:
        """Require the pinned personal profile. The broker verifies sole ownership."""
        record = self._read()
        profile = self._client.consumer_id
        if (
            not profile
            or record is None
            or record.owner.issuer != "moneybin-sync-self-hosted"
            or record.owner.subject != f"self-hosted-user:{profile}"
        ):
            raise SyncAPIError("Encrypted delivery requires a paired personal profile.")
        return record.owner

    def delivery_identity(
        self, generation: str, *, committed_recipient: str | None = None
    ) -> SecretStr:
        """Recheck the live profile and active recipient before decryption."""
        owner = self.delivery_owner()
        record, readiness = self._entry(enroll=False)
        if record is None or record.owner != owner:
            raise SyncAPIError("Encrypted delivery profile mismatch.")
        # Only a durable import may replay a historical ACK after revocation.
        if committed_recipient is None:
            active = readiness.active
            if active is None or active.generation != generation:
                raise SyncAPIError("Encrypted delivery key is unavailable.")
            committed_recipient = active.recipient
        identity = load_identity(self._secrets, self._binding(record, generation))
        if recipient_for(identity) != committed_recipient:
            raise SyncAPIError("Local sync key does not match the active recipient.")
        return identity

    def recover(self, interaction: KeyInteraction) -> LocalKeyReadiness:
        """Recover only the independently authenticated active owner tuple."""
        return self._recover(interaction)

    def _recover(self, interaction: KeyInteraction) -> LocalKeyReadiness:
        self._interactive(interaction)
        record, readiness = self._entry(enroll=True)
        if record is None:
            raise SyncAPIError("Sync identity pin is unavailable.")
        active = readiness.active
        if active is None:
            raise SyncAPIError("No active recovery backup is available.")
        backup = self._client.key_backup(expected=record.owner)
        secret = interaction.read_secret()
        self._client.key_readiness(expected=record.owner)
        identity = unwrap_recovery(
            backup,
            secret,
            expected=self._binding(record, active.generation),
            expected_recipient=active.recipient,
            expected_backup_digest=active.backup_digest,
        )
        fresh = self._client.key_readiness(expected=record.owner)
        if fresh.active != active:
            raise SyncAPIError("Active sync generation changed; recovery was refused.")
        with self._lock():
            if self._read() != record:
                raise SyncAPIError("Sync key identity changed; recovery was refused.")
            store_identity(
                self._secrets, self._binding(record, active.generation), identity
            )
        return self._local(record, fresh)

    def setup(
        self, interaction: KeyInteraction, *, restart: bool = False
    ) -> LocalKeyReadiness:
        """Enroll or resume the exact retained initial recipient."""
        return self._setup(interaction, restart=restart)

    def _setup(
        self, interaction: KeyInteraction, *, restart: bool
    ) -> LocalKeyReadiness:
        self._interactive(interaction)
        record, readiness = self._entry(enroll=True)
        if record is None:
            raise SyncAPIError("Sync identity pin is unavailable.")
        pending = record.pending
        secret: SecretStr | None = None
        if pending is not None and pending.registration.operation != "enroll":
            raise SyncAPIError("A different key operation is already pending.")
        if pending is not None and pending.activation_bytes is None:
            abandon = interaction.restart_unfinished()
            readiness = self._client.key_readiness(expected=record.owner)
            if abandon:
                # Activation publication must win this CAS before any activation send.
                record = self._save(record, record.model_copy(update={"pending": None}))
                pending = None
        if pending is None:
            if readiness.current_generation is not None:
                return self._local(record, readiness)
            generation = str(uuid4())
            binding = self._binding(record, generation)
            identity, secret = generate_identity(), generate_recovery_secret()
            backup = wrap_recovery(identity, binding, secret)
            registration = RegistrationRequest(
                version=1,
                suite="age-x25519-v1",
                expected_generation=readiness.current_generation,
                generation=generation,
                recipient=recipient_for(identity),
                backup_ciphertext=base64.b64encode(backup).decode(),
                backup_digest=hashlib.sha256(backup).hexdigest(),
                operation="enroll",
            )
            with self._lock():
                if self._read() != record:
                    raise SyncAPIError(
                        "Sync key identity or pending operation changed; retry safely."
                    )
                store_identity(self._secrets, binding, identity)
            pending = _Pending(
                registration=registration,
                registration_bytes=registration.model_dump_json(),
                recovery_verified=False,
                backup_verified=False,
                registration_id=None,
                action=None,
                activation_bytes=None,
            )
            record = self._save(record, record.model_copy(update={"pending": pending}))
            interaction.show_secret(secret)
        registration = pending.registration
        binding = self._binding(record, registration.generation)
        if not pending.recovery_verified:
            secret = interaction.read_secret()
            self._client.key_readiness(expected=record.owner)
            unwrap_recovery(
                base64.b64decode(registration.backup_ciphertext),
                secret,
                expected=binding,
                expected_recipient=registration.recipient,
                expected_backup_digest=registration.backup_digest,
            )
            pending = pending.model_copy(update={"recovery_verified": True})
            record = self._save(record, record.model_copy(update={"pending": pending}))
        # Replay a committed receipt before checking authority expiry or fetching a challenge.
        if pending.activation_bytes is not None:
            return self._activate(record, pending, replay=True)
        if pending.registration_id is None:
            challenge = self._client.key_stage(
                pending.registration_bytes.encode(), expected=record.owner
            )
            if challenge.generation != registration.generation:
                raise SyncAPIError(
                    "Sync registration response changed its retained generation."
                )
            pending = pending.model_copy(
                update={"registration_id": challenge.registration_id}
            )
            record = self._save(record, record.model_copy(update={"pending": pending}))
        if not pending.backup_verified:
            backup = self._client.key_backup(
                expected=record.owner, registration_id=pending.registration_id
            )
            if not hmac.compare_digest(
                backup, base64.b64decode(registration.backup_ciphertext)
            ):
                raise SyncAPIError(
                    "Sync backup readback did not match the retained backup."
                )
            secret = secret or interaction.read_secret()
            self._client.key_readiness(expected=record.owner)
            unwrap_recovery(
                backup,
                secret,
                expected=binding,
                expected_recipient=registration.recipient,
                expected_backup_digest=registration.backup_digest,
            )
            pending = pending.model_copy(update={"backup_verified": True})
            record = self._save(record, record.model_copy(update={"pending": pending}))
        action = pending.action
        if action is None:
            body = json.dumps(
                {
                    "operation": "enroll",
                    "registration_id": pending.registration_id,
                    "revoked_generation": None,
                },
                separators=(",", ":"),
            ).encode()
            action = self._client.key_action_start(body, expected=record.owner)
            pending = pending.model_copy(update={"action": action})
            record = self._save(record, record.model_copy(update={"pending": pending}))
        elif restart:
            previous = action
            action = self._client.key_action_restart(
                action.action_id, expected=record.owner
            )
            if (
                action.authorization_method != previous.authorization_method
                or action.action_id == previous.action_id
                or action.action_digest == previous.action_digest
            ):
                raise SyncAPIError("Sync key authorization changed. Restart refused.")
            pending = pending.model_copy(update={"action": action})
            record = self._save(record, record.model_copy(update={"pending": pending}))
        # A resumed local approval can already be confirmed or expired.
        status = (
            self._action_status(action, record.owner)
            if action.authorization_method == "local_admin"
            else None
        )
        if status is None or status.state == "pending":
            interaction.authorize(
                action.authorization_url
                or LocalKeyApproval(
                    action.action_id,
                    action.action_digest,
                    hashlib.sha256(registration.recipient.encode()).hexdigest(),
                )
            )
            status = self._action_status(action, record.owner)
        if status.state != "confirmed":
            return self._local(
                record,
                readiness,
                action="Key action is "
                + status.state
                + "; resume locally, or explicitly restart expired/canceled authority.",
            )
        challenge = self._client.key_action_challenge(
            action.action_id, expected=record.owner
        )
        self._client.key_readiness(expected=record.owner)
        identity = load_identity(self._secrets, binding)
        try:
            plain = ChallengePlaintext.model_validate_json(
                decrypt_fragment(
                    base64.b64decode(challenge.challenge_ciphertext, validate=True),
                    identity,
                    DeliveryLimits(),
                )
            )
        except (ValueError, ValidationError):
            raise SyncAPIError("Sync possession challenge refused.") from None
        if (
            plain.subject != record.owner
            or plain.generation != registration.generation
            or plain.registration_id != pending.registration_id
            or challenge.registration_id != pending.registration_id
            or challenge.generation != registration.generation
            or plain.challenge_id != challenge.challenge_id
            or plain.operation != "enroll"
            or plain.expected_generation != registration.expected_generation
        ):
            raise SyncAPIError("Sync possession challenge binding changed.")
        activation = ActivationRequest(
            challenge_id=plain.challenge_id,
            challenge_response=plain.challenge_response,
            reauth_proof=action.action_id,
        )
        pending = pending.model_copy(
            update={"activation_bytes": activation.model_dump_json()}
        )
        record = self._save(record, record.model_copy(update={"pending": pending}))
        return self._activate(record, pending)

    def _reconcile_current(
        self, record: _Record, pending: _Pending
    ) -> LocalKeyReadiness | None:
        readiness = self._client.key_readiness(expected=record.owner)
        active = readiness.active
        registration = pending.registration
        if (
            active is None
            or readiness.current_generation != registration.generation
            or active.generation != registration.generation
            or active.recipient != registration.recipient
            or active.backup_digest != registration.backup_digest
        ):
            return None
        if not self._local(record, readiness).ready:
            return None
        self._save(
            record,
            record.model_copy(update={"pending": None, "last_action": pending.action}),
        )
        result = self.status()
        return LocalKeyReadiness(
            result.ready,
            result.generation,
            result.recovery_ready,
            result.action
            or "Current key readiness verified; the original activation receipt is unavailable.",
        )

    def _activate(
        self, record: _Record, pending: _Pending, *, replay: bool = False
    ) -> LocalKeyReadiness:
        if pending.activation_bytes is None or pending.action is None:
            raise SyncAPIError("Sync key activation is unavailable.")
        try:
            receipt = self._client.key_activate(
                pending.activation_bytes.encode(), expected=record.owner
            )
        except SyncAPIError:
            # Only a retained replay may reconcile current state, never infer a receipt.
            if replay:
                reconciled = self._reconcile_current(record, pending)
                if reconciled is not None:
                    return reconciled
            raise
        registration = pending.registration
        if (
            receipt.subject != record.owner
            or receipt.registration_id != pending.registration_id
            or receipt.generation != registration.generation
            or receipt.recipient != registration.recipient
            or receipt.backup_digest != registration.backup_digest
            or receipt.expected_generation != registration.expected_generation
        ):
            raise SyncAPIError(
                "Sync activation receipt changed its retained key tuple."
            )
        record = self._save(
            record,
            record.model_copy(update={"pending": None, "last_action": pending.action}),
        )
        return self.status()
