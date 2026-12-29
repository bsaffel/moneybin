"""Bounded native age delivery and authenticated local recovery custody."""

import base64
import binascii
import hashlib
import hmac
import json
import re
import secrets
from dataclasses import dataclass
from time import monotonic
from typing import Protocol, cast
from uuid import UUID

import httpx
import pyrage
from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from pydantic import SecretStr, ValidationError

from moneybin.connectors.sync_encryption_models import DeliveryLimits, RecoveryPlaintext
from moneybin.secrets import (
    SecretNotFoundError,
    SecretStorageUnavailableError,
    SecretStore,
    SecretUnavailableError,
)

_AGE_MAGIC = b"age-encryption.org/v1\n"
_IDENTITY_LENGTH = 74
_RECIPIENT_LENGTH = 62
_MAX_ORIGIN_LENGTH = 2048
_RECOVERY_HEADER = b"MBKR\x01"
_RECOVERY_KEY_BYTES = 32
_RECOVERY_NONCE_BYTES = 12
_RECOVERY_TAG_BYTES = 16
_RECOVERY_MAX_BYTES = DeliveryLimits().recovery_backup_bytes
_RECOVERY_OVERHEAD = len(_RECOVERY_HEADER) + _RECOVERY_NONCE_BYTES + _RECOVERY_TAG_BYTES
_RECOVERY_AAD_PREFIX = b"moneybin-sync-recovery\x00"


class _NativeKey(Protocol):
    def to_public(self) -> "_NativeKey": ...
    def __str__(self) -> str: ...


class _KeyFactory(Protocol):
    def generate(self) -> _NativeKey: ...
    def from_str(self, value: str) -> _NativeKey: ...


class _X25519(Protocol):
    Identity: _KeyFactory
    Recipient: _KeyFactory


class _Age(Protocol):
    x25519: _X25519
    IdentityError: type[Exception]
    DecryptError: type[Exception]

    def decrypt(self, data: bytes, identities: list[_NativeKey]) -> bytes: ...


# Released bindings ship without stubs. Keep their narrow native API typed here.
_age = cast(_Age, pyrage)


class SyncCryptoError(ValueError):
    """Sanitized crypto refusal, with no supplied or recovered material."""


def canonical_server_origin(value: str) -> str:
    """Canonicalize a trusted configured origin using the HTTP transport parser."""
    try:
        if (
            type(value) is not str
            or not 1 <= len(value) <= _MAX_ORIGIN_LENGTH
            or not value.isascii()
            or any(ord(c) <= 32 for c in value)
            # HTTPX normalizes away empty userinfo and dot segments.
            or any(c in value for c in "\\%?#@")
            or "/" in value.partition("://")[2]
        ):
            raise ValueError
        url = httpx.URL(value)
        if (
            url.scheme not in {"http", "https"}
            or not url.host
            or b"%" in url.raw_host
            or url.userinfo
            or url.raw_path != b"/"
            or value.endswith(("/", ":"))
        ):
            raise ValueError
        host = url.raw_host.decode("ascii").lower()
        if ":" in host:
            host = f"[{host}]"
        default = 443 if url.scheme == "https" else 80
        port = url.port if url.port is not None else default
        if not 1 <= port <= 65535:
            raise ValueError
        origin = f"{url.scheme}://{host}" + (f":{port}" if port != default else "")
        if len(origin) > _MAX_ORIGIN_LENGTH:
            raise ValueError
        return origin
    except (ValueError, httpx.InvalidURL, UnicodeError):
        raise SyncCryptoError("Invalid configured server origin") from None


@dataclass(frozen=True, repr=False)
class SyncKeyBinding:
    """Trusted verified owner and configured origin for one key generation."""

    issuer: str
    subject: str
    server_origin: str
    generation: UUID

    def __post_init__(self) -> None:
        """Validate verified identity text and normalize configured origin once."""
        for value in (self.issuer, self.subject):
            if type(value) is not str or not 1 <= len(value) <= 2048:
                raise SyncCryptoError("Invalid key binding")
            try:
                value.encode("utf-8")
            except UnicodeError:
                raise SyncCryptoError("Invalid key binding") from None
        if type(self.generation) is not UUID:
            raise SyncCryptoError("Invalid key binding")
        object.__setattr__(
            self, "server_origin", canonical_server_origin(self.server_origin)
        )


def _identity(identity: SecretStr) -> _NativeKey:
    value = identity.get_secret_value()
    if (
        len(value) != _IDENTITY_LENGTH
        or not value.startswith("AGE-SECRET-KEY-1")
        or not value.isascii()
    ):
        raise SyncCryptoError("Invalid native identity")
    try:
        return _age.x25519.Identity.from_str(value)
    except (ValueError, _age.IdentityError):
        raise SyncCryptoError("Invalid native identity") from None


def generate_identity() -> SecretStr:
    """Generate one native X25519 identity without emitting private material."""
    return SecretStr(str(_age.x25519.Identity.generate()))


def recipient_for(identity: SecretStr) -> str:
    """Derive the checksum-validated public native recipient."""
    return str(_identity(identity).to_public())


def _preflight(ciphertext: bytes, limits: DeliveryLimits) -> None:
    if (
        type(ciphertext) is not bytes
        or len(ciphertext) > limits.ciphertext_fragment_bytes
        or not ciphertext.startswith(_AGE_MAGIC)
    ):
        raise ValueError
    prefix = ciphertext[: limits.native_age_header_bytes]
    offset = len(_AGE_MAGIC)
    count = native = 0
    stanza = False
    previous_body_length: int | None = None
    empty_terminated = False
    while offset < len(prefix):
        end = prefix.find(b"\n", offset)
        if end < 0:
            raise ValueError
        line = prefix[offset:end]
        offset = end + 1
        if any(c < 32 or c > 126 for c in line):
            raise ValueError
        if not line:
            # Native GREASE bodies end with a short line, empty after full lines.
            if not stanza or empty_terminated or previous_body_length not in (None, 64):
                raise ValueError
            empty_terminated = True
            continue
        if line.startswith(b"--- "):
            if len(line) != 47 or b" " in line[4:] or count == 0 or native != 1:
                raise ValueError
            return
        if line.startswith(b"-> "):
            tokens = line[3:].split(b" ")
            if not tokens or any(not token for token in tokens):
                raise ValueError
            tag = tokens[0]
            if tag == b"X25519":
                native += 1
            elif not tag.endswith(b"-grease"):
                raise ValueError
            count += 1
            if native > 1 or count > limits.native_age_recipient_stanzas:
                raise ValueError
            stanza = True
            previous_body_length = None
            empty_terminated = False
        elif (
            not stanza
            or line.startswith((b"->", b"---"))
            or b" " in line
            or empty_terminated
        ):
            raise ValueError
        else:
            previous_body_length = len(line)
    raise ValueError


def decrypt_fragment(
    ciphertext: bytes, identity: SecretStr, limits: DeliveryLimits
) -> bytes:
    """Return bytes only after native whole-message authentication succeeds."""
    from moneybin.metrics.registry import (
        SYNC_DECRYPTION_DURATION_SECONDS,
        SYNC_DECRYPTION_OUTCOMES_TOTAL,
    )

    start = monotonic()
    outcome = "failed"
    try:
        _preflight(ciphertext, limits)
        key = _identity(identity)
        plaintext = _age.decrypt(ciphertext, [key])
        if len(plaintext) > limits.plaintext_fragment_bytes:
            raise ValueError
        outcome = "success"
        return plaintext
    except (ValueError, _age.DecryptError):
        raise SyncCryptoError("Encrypted delivery refused") from None
    finally:
        SYNC_DECRYPTION_DURATION_SECONDS.labels(outcome=outcome).observe(
            monotonic() - start
        )
        SYNC_DECRYPTION_OUTCOMES_TOTAL.labels(outcome=outcome).inc()


def generate_recovery_secret() -> SecretStr:
    """Generate an independent 256-bit recovery key for one immutable backup."""
    return SecretStr(
        base64
        .urlsafe_b64encode(secrets.token_bytes(_RECOVERY_KEY_BYTES))
        .decode("ascii")
        .rstrip("=")
    )


def _recovery_key(secret: SecretStr) -> bytes:
    value = secret.get_secret_value()
    if re.fullmatch(r"[A-Za-z0-9_-]{43}", value, flags=re.ASCII) is None:
        raise ValueError
    key = base64.b64decode(value + "=", altchars=b"-_", validate=True)
    if (
        len(key) != _RECOVERY_KEY_BYTES
        or base64.urlsafe_b64encode(key).decode("ascii").rstrip("=") != value
    ):
        raise ValueError
    return key


def _json_bytes(value: object) -> bytes:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False
    ).encode("ascii")


def recovery_aad(binding: SyncKeyBinding) -> bytes:
    """Serialize only the reviewed flat MBKR authenticated context."""
    return (
        _RECOVERY_AAD_PREFIX
        + _RECOVERY_HEADER
        + _json_bytes({
            "broker_origin": binding.server_origin,
            "generation": str(binding.generation),
            "issuer": binding.issuer,
            "subject": binding.subject,
            "recovery_suite": "aes-256-gcm-v1",
            "recipient_suite": "age-x25519-v1",
            "version": 1,
        })
    )


def wrap_recovery(
    identity: SecretStr, binding: SyncKeyBinding, secret: SecretStr
) -> bytes:
    """Create a fresh MBKR envelope; callers retain exact bytes for retries."""
    try:
        recipient = recipient_for(identity)
        plaintext = _json_bytes({
            "version": 1,
            "suite": "age-x25519-v1",
            "broker_origin": binding.server_origin,
            "subject": {"issuer": binding.issuer, "subject": binding.subject},
            "generation": str(binding.generation),
            "recipient": recipient,
            "private_key": identity.get_secret_value(),
        })
        if len(plaintext) > _RECOVERY_MAX_BYTES - _RECOVERY_OVERHEAD:
            raise ValueError
        key = _recovery_key(secret)
        nonce = secrets.token_bytes(_RECOVERY_NONCE_BYTES)
        return (
            _RECOVERY_HEADER
            + nonce
            + AESGCM(key).encrypt(nonce, plaintext, recovery_aad(binding))
        )
    except (ValueError, UnicodeError, binascii.Error):
        raise SyncCryptoError("Recovery failed") from None


def _unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError
        result[key] = value
    return result


def _reject_constant(value: str) -> object:
    raise ValueError


def unwrap_recovery(
    ciphertext: bytes,
    secret: SecretStr,
    expected: SyncKeyBinding,
    *,
    expected_recipient: str,
    expected_backup_digest: str,
) -> SecretStr:
    """Release an identity only after AEAD, context, digest and recipient checks."""
    try:
        if (
            type(ciphertext) is not bytes
            or not _RECOVERY_OVERHEAD <= len(ciphertext) <= _RECOVERY_MAX_BYTES
            or not ciphertext.startswith(_RECOVERY_HEADER)
        ):
            raise ValueError
        if re.fullmatch(
            r"[0-9a-f]{64}", expected_backup_digest, flags=re.ASCII
        ) is None or not hmac.compare_digest(
            hashlib.sha256(ciphertext).hexdigest(), expected_backup_digest
        ):
            raise ValueError
        if (
            len(expected_recipient) != _RECIPIENT_LENGTH
            or not expected_recipient.isascii()
        ):
            raise ValueError
        nonce_end = len(_RECOVERY_HEADER) + _RECOVERY_NONCE_BYTES
        plaintext = AESGCM(_recovery_key(secret)).decrypt(
            ciphertext[len(_RECOVERY_HEADER) : nonce_end],
            ciphertext[nonce_end:],
            recovery_aad(expected),
        )
        value = json.loads(
            plaintext.decode("utf-8"),
            object_pairs_hook=_unique_object,
            parse_constant=_reject_constant,
        )
        backup = RecoveryPlaintext.model_validate(value)
        if (
            backup.broker_origin != expected.server_origin
            or backup.subject.issuer != expected.issuer
            or backup.subject.subject != expected.subject
            or backup.generation != str(expected.generation)
        ):
            raise ValueError
        identity = SecretStr(backup.private_key)
        recipient = recipient_for(identity)
        if recipient != backup.recipient or recipient != expected_recipient:
            raise ValueError
        return identity
    except (
        ValueError,
        InvalidTag,
        UnicodeError,
        binascii.Error,
        ValidationError,
        RecursionError,
    ):
        raise SyncCryptoError("Recovery failed") from None


def _identity_name(binding: SyncKeyBinding) -> str:
    context = _json_bytes({
        "issuer": binding.issuer,
        "subject": binding.subject,
        "origin": binding.server_origin,
        "generation": str(binding.generation),
    })
    return "delivery_identity:" + hashlib.sha256(context).hexdigest()


def load_identity(store: SecretStore, binding: SyncKeyBinding) -> SecretStr:
    """Load one generation from the existing sync-only keychain namespace."""
    store.require_sync_scope()
    identity = SecretStr(store.get_key(_identity_name(binding)))
    recipient_for(identity)
    return identity


def store_identity(
    store: SecretStore, binding: SyncKeyBinding, identity: SecretStr
) -> None:
    """Preserve existing identities and require exact keychain readback.

    Callers must hold the shared profile lock throughout this call to ensure
    a single writer. Readback cannot prevent concurrent overwrites.
    """
    store.require_sync_scope()
    recipient_for(identity)
    name = _identity_name(binding)
    try:
        existing = store.get_key(name)
    except SecretUnavailableError:
        raise SecretStorageUnavailableError(
            "Sync identity storage could not be checked."
        ) from None
    except SecretNotFoundError:
        existing = None
    if existing is not None:
        if not existing.isascii() or not hmac.compare_digest(
            existing, identity.get_secret_value()
        ):
            raise SecretStorageUnavailableError(
                "Existing sync identity cannot be replaced."
            )
        return
    store.set_key(name, identity.get_secret_value())
    try:
        stored = store.get_key(name)
    except (SecretNotFoundError, SecretStorageUnavailableError):
        raise SecretStorageUnavailableError(
            "Sync identity persistence could not be verified."
        ) from None
    if not stored.isascii() or not hmac.compare_digest(
        stored, identity.get_secret_value()
    ):
        raise SecretStorageUnavailableError(
            "Sync identity persistence could not be verified."
        )
