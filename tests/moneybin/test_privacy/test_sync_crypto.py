"""Synthetic crypto profile and key-custody regression tests."""

import base64
import hashlib
import importlib
import json
from dataclasses import replace
from pathlib import Path
from typing import cast
from uuid import UUID

import pytest
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from pydantic import SecretStr, ValidationError

from moneybin.connectors.sync_encryption_models import (
    DeliveryLimits,
    RegistrationRequest,
)
from moneybin.privacy import sync_crypto as crypto
from moneybin.secrets import (
    SecretNotFoundError,
    SecretStorageUnavailableError,
    SecretStore,
)

pyrage = importlib.import_module("pyrage")

FIXTURES = Path(__file__).parents[2] / "fixtures" / "sync_encryption"
BINDING = crypto.SyncKeyBinding(
    "https://identity.example.invalid/",
    "synthetic-profile",
    "https://broker.example.invalid",
    UUID("22222222-2222-4222-8222-222222222222"),
)


def encrypt(data: bytes, identity: SecretStr) -> bytes:
    return pyrage.encrypt(
        data,
        [pyrage.x25519.Recipient.from_str(crypto.recipient_for(identity))],
        armored=False,
    )


def test_age_fixture_interoperability() -> None:
    identity = crypto.generate_identity()
    plaintext = (FIXTURES / "fragment.accepted.json").read_bytes()
    assert (
        crypto.decrypt_fragment(
            encrypt(plaintext, identity), identity, DeliveryLimits()
        )
        == plaintext
    )
    assert "AGE-SECRET" not in repr(identity)


def test_wrong_identity_or_modified_ciphertext_refuses(
    capsys: pytest.CaptureFixture[str],
) -> None:
    identity = crypto.generate_identity()
    data = encrypt(b"synthetic exact bytes\x00", identity)
    for bad, key in [
        (data, crypto.generate_identity()),
        (data[:-1], identity),
        (data[:-1] + bytes([data[-1] ^ 1]), identity),
    ]:
        with pytest.raises(crypto.SyncCryptoError, match="Encrypted delivery refused"):
            crypto.decrypt_fragment(bad, key, DeliveryLimits())
    assert not capsys.readouterr().out


def header(stanzas: list[bytes], size: int | None = None) -> bytes:
    value = b"age-encryption.org/v1\n" + b"".join(
        b"-> " + tag + b" arg\nAA\n" for tag in stanzas
    )
    if size is not None:
        value += b"A" * (size - len(value) - 49) + b"\n"
    return value + b"--- " + b"A" * 43 + b"\n" + b"payload"


@pytest.mark.parametrize(
    "data",
    [
        header([]),
        header([b"X25519", b"X25519"]),
        header([b"X25519"] + [b"x-grease"] * 32),
        header([b"scrypt"]),
        header([b"ssh-rsa"]),
        header([b"plugin"]),
        header([b"unknown"]),
        header([b"X25519"], 4097),
        header([b"X25519"]).replace(b"\n", b"\r\n"),
        header([b"X25519"]).replace(b"-> ", b"->\t"),
        header([b"X25519"]).replace(b"-> ", b"->\xc2\xa0"),
        header([b"X25519"]).split(b"---")[0] + b"--- " + b"A" * 43,
        b"-----BEGIN AGE ENCRYPTED FILE-----",
        b"age-encryption.org/v1\n" + b"A" * 5000,
    ],
)
def test_excluded_age_inputs_never_reach_binding(
    data: bytes, monkeypatch: pytest.MonkeyPatch
) -> None:
    def forbidden(*args: object, **kwargs: object) -> bytes:
        pytest.fail("excluded input reached native decrypt")

    monkeypatch.setattr(pyrage, "decrypt", forbidden)
    with pytest.raises(crypto.SyncCryptoError):
        crypto.decrypt_fragment(data, crypto.generate_identity(), DeliveryLimits())


@pytest.mark.parametrize(
    "data", [header([b"X25519"], 4096), header([b"X25519"] + [b"x-grease"] * 31)]
)
def test_profile_inclusive_boundaries_reach_crypto(
    data: bytes, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[bytes] = []

    def decrypt_spy(ciphertext: bytes, identities: object) -> bytes:
        calls.append(ciphertext)
        return b"authenticated synthetic test sentinel"

    monkeypatch.setattr(pyrage, "decrypt", decrypt_spy)
    assert (
        crypto.decrypt_fragment(data, crypto.generate_identity(), DeliveryLimits())
        == b"authenticated synthetic test sentinel"
    )
    assert calls == [data]


def test_delivery_caps_and_native_identity_gate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    identity = crypto.generate_identity()
    data = encrypt(b"abc", identity)
    with pytest.raises(crypto.SyncCryptoError):
        crypto.decrypt_fragment(
            data, identity, DeliveryLimits(ciphertext_fragment_bytes=len(data) - 1)
        )
    with pytest.raises(crypto.SyncCryptoError):
        crypto.decrypt_fragment(
            data, identity, DeliveryLimits(plaintext_fragment_bytes=2)
        )
    for bad in ["password", "AGE-SECRET-KEY-" + "Q" * 100000, "ssh-rsa synthetic"]:
        with pytest.raises(crypto.SyncCryptoError):
            crypto.decrypt_fragment(data, SecretStr(bad), DeliveryLimits())


def test_recovery_binding_mismatch_refuses() -> None:
    identity = crypto.generate_identity()
    secret = crypto.generate_recovery_secret()
    ciphertext = crypto.wrap_recovery(identity, BINDING, secret)
    kwargs = {
        "expected_recipient": crypto.recipient_for(identity),
        "expected_backup_digest": hashlib.sha256(ciphertext).hexdigest(),
    }
    assert crypto.unwrap_recovery(ciphertext, secret, BINDING, **kwargs) == identity
    for changed in [
        replace(BINDING, issuer="https://other.invalid"),
        replace(BINDING, subject="another"),
        replace(BINDING, server_origin="https://other.invalid"),
        replace(BINDING, generation=UUID(int=1)),
    ]:
        with pytest.raises(crypto.SyncCryptoError, match="Recovery failed"):
            crypto.unwrap_recovery(ciphertext, secret, changed, **kwargs)
    for bad_secret in [
        crypto.generate_recovery_secret(),
        SecretStr("password"),
        SecretStr(secret.get_secret_value() + "="),
    ]:
        with pytest.raises(crypto.SyncCryptoError, match="Recovery failed"):
            crypto.unwrap_recovery(ciphertext, bad_secret, BINDING, **kwargs)
    with pytest.raises(crypto.SyncCryptoError):
        crypto.unwrap_recovery(
            ciphertext,
            secret,
            BINDING,
            expected_recipient=crypto.recipient_for(crypto.generate_identity()),
            expected_backup_digest=kwargs["expected_backup_digest"],
        )


def test_recovery_format_and_size_refuse_before_decryption(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def forbidden(*args: object, **kwargs: object) -> bytes:
        pytest.fail("invalid envelope reached AES")

    monkeypatch.setattr(AESGCM, "decrypt", forbidden)
    recipient = crypto.recipient_for(crypto.generate_identity())
    for data in [
        b"",
        b"MBKR\x01" + b"0" * 27,
        b"MBKR\x02" + b"0" * 40,
        b"MBKR\x01" + b"0" * 65532,
    ]:
        with pytest.raises(crypto.SyncCryptoError, match="Recovery failed"):
            crypto.unwrap_recovery(
                data,
                crypto.generate_recovery_secret(),
                BINDING,
                expected_recipient=recipient,
                expected_backup_digest=hashlib.sha256(data).hexdigest(),
            )


def test_reviewed_aes_vectors_and_aad() -> None:
    for vector in json.loads((FIXTURES / "recovery-byte-vectors.json").read_text()):
        context = vector["aad_context"]
        binding = replace(BINDING, issuer=context["issuer"], subject=context["subject"])
        aad = crypto.recovery_aad(binding)
        assert aad.hex() == vector["aad_hex"]
        envelope = bytes.fromhex(vector["envelope_hex"])
        assert (
            AESGCM(bytes.fromhex(vector["test_key_hex"]))
            .decrypt(envelope[5:17], envelope[17:], aad)
            .hex()
            == vector["plaintext_hex"]
        )
        # The frozen private-key checksum is intentionally invalid.
        with pytest.raises(crypto.SyncCryptoError):
            crypto.unwrap_recovery(
                envelope,
                SecretStr(
                    base64
                    .urlsafe_b64encode(bytes.fromhex(vector["test_key_hex"]))
                    .decode()
                    .rstrip("=")
                ),
                binding,
                expected_recipient=json.loads(bytes.fromhex(vector["plaintext_hex"]))[
                    "recipient"
                ],
                expected_backup_digest=vector["backup_digest"],
            )


def test_new_recovery_secrets_nonces_and_safe_errors(
    capsys: pytest.CaptureFixture[str],
) -> None:
    identity = crypto.generate_identity()
    a, b = crypto.generate_recovery_secret(), crypto.generate_recovery_secret()
    assert a != b and len(a.get_secret_value()) == 43
    x, y = (
        crypto.wrap_recovery(identity, BINDING, a),
        crypto.wrap_recovery(identity, BINDING, b),
    )
    assert x[5:17] != y[5:17]
    assert identity.get_secret_value().encode() not in x
    assert not capsys.readouterr().out


def test_origin_transport_canonicalization_and_refusal() -> None:
    assert (
        crypto.canonical_server_origin("HTTPS://EXAMPLE.invalid:443")
        == "https://example.invalid"
    )
    assert crypto.canonical_server_origin("http://[::1]:8000") == "http://[::1]:8000"
    for bad in [
        "https://user@example.invalid",
        "https://@example.invalid",
        "https://example.invalid/path/..",
        "https://example.invalid/path",
        "https://example.invalid?x",
        "https://example.invalid#x",
        " https://example.invalid",
        "https://example.invalid\\evil",
        "https://example.invalid:99999",
        "ftp://example.invalid",
        "https://",
    ]:
        with pytest.raises(crypto.SyncCryptoError):
            crypto.canonical_server_origin(bad)


def test_keychain_failure_has_no_file_fallback(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from keyring.errors import KeyringError

    import moneybin.secrets as secrets_module

    values: dict[tuple[str, str], str] = {}

    def get_password(service: str, name: str) -> str | None:
        return values.get((service, name))

    def set_password(service: str, name: str, value: str) -> None:
        values[(service, name)] = value

    monkeypatch.setattr(secrets_module.keyring, "get_password", get_password)
    monkeypatch.setattr(secrets_module.keyring, "set_password", set_password)
    identity = crypto.generate_identity()
    store = SecretStore.for_sync("synthetic")
    crypto.store_identity(store, BINDING, identity)
    assert crypto.load_identity(store, BINDING) == identity

    def refuse(service: str, name: str, value: str) -> None:
        raise KeyringError("synthetic refusal")

    monkeypatch.setattr(secrets_module.keyring, "set_password", refuse)
    with pytest.raises(SecretStorageUnavailableError):
        crypto.store_identity(store, BINDING, crypto.generate_identity())
    assert crypto.load_identity(store, BINDING) == identity
    assert list(tmp_path.iterdir()) == []
    with pytest.raises(SecretNotFoundError):
        crypto.load_identity(store, replace(BINDING, subject="other"))


def test_registration_strict_types_and_fixture() -> None:
    data = json.loads((FIXTURES / "registration.accepted.json").read_text())
    assert RegistrationRequest.model_validate(data).model_dump(mode="json") == data
    for version in [True, 1.0, "1", 2]:
        with pytest.raises(ValidationError):
            RegistrationRequest.model_validate({**data, "version": version})


@pytest.mark.parametrize(
    "case",
    json.loads((FIXTURES / "cases.json").read_text()),
    ids=lambda case: case["name"],
)
def test_frozen_wire_fixture_parity(case: dict[str, object]) -> None:
    from moneybin.connectors import sync_encryption_models as models

    mapping = {
        "registration": models.RegistrationRequest,
        "delivery": models.DeliveryDescriptor,
        "fragment": models.Fragment,
        "manifest": models.Manifest,
    }
    definitions = {
        "readiness": models.KeyReadiness,
        "challenge": models.RegistrationChallenge,
        "challenge_plaintext": models.ChallengePlaintext,
        "activation": models.ActivationRequest,
        "revoke": models.RevokeRequest,
        "backup_plaintext": models.RecoveryPlaintext,
        "activation_result": models.ActivationResult,
        "entry": models.ManifestEntry,
        "connection": models.ManifestConnection,
        "outcome": models.DomainOutcome,
        "error": models.DeliveryError,
        "ack": models.AckRequest,
        "ack_response": models.AckResponse,
        "status": models.DeliveryStatus,
        "admission": models.DeliveryAdmission,
        "trigger": models.TriggerRequest,
    }
    model = (
        definitions[str(case["definition"])]
        if "definition" in case
        else mapping[str(case["schema"])]
    )
    if case["accepted"]:
        model.model_validate(case["payload"])
    else:
        with pytest.raises(ValidationError):
            model.model_validate(case["payload"])


@pytest.mark.parametrize(
    "mutation",
    [
        "duplicate",
        "extra",
        "bool",
        "float",
        "constant",
        "surrogate",
        "null",
        "key",
        "recipient",
        "origin",
        "subject",
    ],
)
def test_authenticated_invalid_recovery_json_refuses(mutation: str) -> None:
    identity = crypto.generate_identity()
    secret = crypto.generate_recovery_secret()
    original = crypto.wrap_recovery(identity, BINDING, secret)
    key = base64.urlsafe_b64decode(secret.get_secret_value() + "=")
    value = json.loads(
        AESGCM(key).decrypt(original[5:17], original[17:], crypto.recovery_aad(BINDING))
    )
    if mutation == "duplicate":
        raw = json.dumps(value)[:-1] + ', "version": 1}'
    elif mutation == "constant":
        raw = json.dumps(value).replace('"version": 1', '"version": NaN')
    else:
        if mutation == "extra":
            value["extra"] = "synthetic"
        elif mutation == "bool":
            value["version"] = True
        elif mutation == "float":
            value["version"] = 1.0
        elif mutation == "surrogate":
            value["subject"]["subject"] = "\ud800"
        elif mutation == "null":
            value["private_key"] = None
        elif mutation == "key":
            value["private_key"] = "AGE-SECRET-KEY-1" + "Q" * 59
        elif mutation == "recipient":
            value["recipient"] = crypto.recipient_for(crypto.generate_identity())
        elif mutation == "origin":
            value["broker_origin"] = "https://other.invalid"
        elif mutation == "subject":
            value["subject"]["subject"] = "other"
        raw = json.dumps(value)
    nonce = bytes(range(12))  # Synthetic test-only AES vector input.
    ciphertext = (
        b"MBKR\x01"
        + nonce
        + AESGCM(key).encrypt(nonce, raw.encode("utf-8"), crypto.recovery_aad(BINDING))
    )
    with pytest.raises(crypto.SyncCryptoError, match="Recovery failed") as caught:
        crypto.unwrap_recovery(
            ciphertext,
            secret,
            BINDING,
            expected_recipient=crypto.recipient_for(identity),
            expected_backup_digest=hashlib.sha256(ciphertext).hexdigest(),
        )
    assert identity.get_secret_value() not in str(caught.value)
    assert secret.get_secret_value() not in str(caught.value)
    assert caught.value.__suppress_context__


def test_recovery_full_envelope_bound_and_digest() -> None:
    identity = crypto.generate_identity()
    secret = crypto.generate_recovery_secret()
    key = base64.urlsafe_b64decode(secret.get_secret_value() + "=")
    original = crypto.wrap_recovery(identity, BINDING, secret)
    plaintext = AESGCM(key).decrypt(
        original[5:17], original[17:], crypto.recovery_aad(BINDING)
    )
    plaintext += b" " * (65503 - len(plaintext))
    nonce = bytes(range(12))  # Synthetic test-only AES vector input.
    ciphertext = (
        b"MBKR\x01"
        + nonce
        + AESGCM(key).encrypt(nonce, plaintext, crypto.recovery_aad(BINDING))
    )
    assert len(ciphertext) == 65536
    digest = hashlib.sha256(ciphertext).hexdigest()
    assert (
        crypto.unwrap_recovery(
            ciphertext,
            secret,
            BINDING,
            expected_recipient=crypto.recipient_for(identity),
            expected_backup_digest=digest,
        )
        == identity
    )
    for bad, expected in [
        (ciphertext + b"x", hashlib.sha256(ciphertext + b"x").hexdigest()),
        (ciphertext, "0" * 64),
        (ciphertext[:-1], hashlib.sha256(ciphertext[:-1]).hexdigest()),
    ]:
        with pytest.raises(crypto.SyncCryptoError):
            crypto.unwrap_recovery(
                bad,
                secret,
                BINDING,
                expected_recipient=crypto.recipient_for(identity),
                expected_backup_digest=expected,
            )


@pytest.mark.parametrize(
    "name", list(json.loads((FIXTURES / "limits.json").read_text()))
)
def test_limits_cannot_raise_frozen_caps(name: str) -> None:
    cap = json.loads((FIXTURES / "limits.json").read_text())[name]
    for value in [cap + 1, True, 1.0, "1", 0]:
        with pytest.raises(ValueError):
            DeliveryLimits(**{name: cast(int, value)})


def test_origin_invalid_effective_port_refuses() -> None:
    for value in ["https://example.invalid:0", "https://example.invalid:"]:
        with pytest.raises(crypto.SyncCryptoError):
            crypto.canonical_server_origin(value)


@pytest.mark.parametrize("existing", [True, False])
def test_corrupt_identity_refuses_without_replacement(
    existing: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin import secrets as secrets_module

    values = iter(["☃"] if existing else [None, "☃"])
    writes: list[str] = []

    def get_password(service: str, name: str) -> str | None:
        return next(values)

    def set_password(service: str, name: str, value: str) -> None:
        writes.append(name)

    monkeypatch.setattr(secrets_module.keyring, "get_password", get_password)
    monkeypatch.setattr(secrets_module.keyring, "set_password", set_password)
    with pytest.raises(SecretStorageUnavailableError):
        crypto.store_identity(
            SecretStore.for_sync("synthetic"), BINDING, crypto.generate_identity()
        )
    assert len(writes) == (0 if existing else 1)


def test_keychain_write_and_readback_failure_preserve_old_generation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from keyring.errors import KeyringError

    import moneybin.secrets as secrets_module

    values: dict[tuple[str, str], str] = {}

    def get_password(service: str, name: str) -> str | None:
        return values.get((service, name))

    def set_password(service: str, name: str, value: str) -> None:
        values[(service, name)] = value

    monkeypatch.setattr(secrets_module.keyring, "get_password", get_password)
    monkeypatch.setattr(secrets_module.keyring, "set_password", set_password)
    store = SecretStore.for_sync("synthetic")
    identity = crypto.generate_identity()
    crypto.store_identity(store, BINDING, identity)
    new_binding = replace(BINDING, generation=UUID(int=10))

    def refuse(service: str, name: str, value: str) -> None:
        raise KeyringError("synthetic refusal")

    monkeypatch.setattr(secrets_module.keyring, "set_password", refuse)
    with pytest.raises(SecretStorageUnavailableError):
        crypto.store_identity(store, new_binding, crypto.generate_identity())
    assert crypto.load_identity(store, BINDING) == identity

    def discard_write(service: str, name: str, value: str) -> None:
        return None

    monkeypatch.setattr(secrets_module.keyring, "set_password", discard_write)
    with pytest.raises(SecretStorageUnavailableError):
        crypto.store_identity(store, new_binding, crypto.generate_identity())
    assert crypto.load_identity(store, BINDING) == identity
    # A denied read is not absence and must never authorize a write.

    def denied(service: str, name: str) -> str:
        raise KeyringError("synthetic denial")

    monkeypatch.setattr(secrets_module.keyring, "get_password", denied)

    def forbidden_write(service: str, name: str, value: str) -> None:
        pytest.fail("write after denied read")

    monkeypatch.setattr(secrets_module.keyring, "set_password", forbidden_write)
    with pytest.raises(SecretStorageUnavailableError):
        crypto.store_identity(store, new_binding, crypto.generate_identity())


def test_wire_actual_datetime_and_optional_types_refuse() -> None:
    from moneybin.connectors.sync_encryption_models import (
        DeliveryDescriptor,
        DomainOutcome,
        TriggerRequest,
    )

    delivery = json.loads((FIXTURES / "delivery.accepted.json").read_text())
    with pytest.raises(ValidationError):
        DeliveryDescriptor.model_validate({
            **delivery,
            "expires_at": "2026-02-31T00:00:00Z",
        })
    with pytest.raises(ValidationError):
        TriggerRequest.model_validate({"provider_item_id": None})
    with pytest.raises(ValidationError):
        DomainOutcome.model_validate({
            "connection_id": "33333333-3333-4333-8333-333333333333",
            "provider": "plaid",
            "domain": "investments",
            "state": "complete",
            "error": None,
            "holdings_fetched": True,
            "transactions_window_start": None,
        })


@pytest.mark.parametrize(
    "name", ["ack_receipt_minimum_seconds", "activation_receipt_minimum_seconds"]
)
def test_receipt_retention_floors_cannot_be_lowered(name: str) -> None:
    with pytest.raises(ValueError):
        DeliveryLimits(**{name: 86399})


@pytest.mark.parametrize(
    "field", ["native_age_header_bytes", "native_age_recipient_stanzas"]
)
def test_tightened_preflight_limits_refuse_before_native(
    field: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    data = header([b"X25519", b"x-grease"])
    # Complete synthetic header through the footer's terminating LF.
    header_length = len(data) - len(b"payload")
    value = header_length - 1 if field == "native_age_header_bytes" else 1
    limits = DeliveryLimits(**{field: value})

    def forbidden(*args: object, **kwargs: object) -> bytes:
        pytest.fail("tightened profile limit reached native decrypt")

    monkeypatch.setattr(pyrage, "decrypt", forbidden)
    with pytest.raises(crypto.SyncCryptoError):
        crypto.decrypt_fragment(data, crypto.generate_identity(), limits)


def test_tightened_preflight_inclusive_boundaries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    data = header([b"X25519", b"x-grease"])
    limits = DeliveryLimits(
        native_age_header_bytes=len(data) - len(b"payload"),
        native_age_recipient_stanzas=2,
    )

    def authenticated(ciphertext: bytes, identities: object) -> bytes:
        return b"authenticated synthetic test sentinel"

    monkeypatch.setattr(pyrage, "decrypt", authenticated)
    assert (
        crypto.decrypt_fragment(data, crypto.generate_identity(), limits)
        == b"authenticated synthetic test sentinel"
    )


def test_local_readiness_is_independent_of_server_active_registration() -> None:
    from moneybin.connectors.sync_encryption_models import (
        KeyReadiness,
        LocalKeyReadiness,
    )

    server = KeyReadiness.model_validate({
        "version": 1,
        "suite": "age-x25519-v1",
        "subject": {"issuer": BINDING.issuer, "subject": BINDING.subject},
        "ready": True,
        "active": {
            "generation": str(BINDING.generation),
            "recipient": crypto.recipient_for(crypto.generate_identity()),
            "backup_digest": "0" * 64,
        },
        "recovery_ready": True,
        "current_generation": str(BINDING.generation),
    })
    local = LocalKeyReadiness(
        ready=False,
        generation=BINDING.generation,
        recovery_ready=True,
        action="Recover the active delivery key on this device",
    )
    assert server.ready and not local.ready
    assert local.generation == BINDING.generation
    assert local.recovery_ready and local.action is not None


# Disposable, public synthetic identity/ciphertext sampled independently by the reviewer.
# This is a pinned pyrage 1.4.0 native message, never an operational credential.
_NATIVE_GREASE_VECTOR = {
    "provenance": "Fresh synthetic disposable native pyrage 1.4.0 identity. Public test-only key material; never use operationally.",
    "identity": "AGE-SECRET-KEY-1430WN5ZFSW0M0NM9NRQ70H4U0UE59FW78HX05X79UCXVAJZTWJJSPMQV6T",
    "ciphertext_base64": "YWdlLWVuY3J5cHRpb24ub3JnL3YxCi0+IFgyNTUxOSBocWsvT0I3M210aTZxVGxHY290Vi9tNXhiK0FUZWk4UVROK29FdnZLbVdjCktTRjg5WlpmWGNtL3NEaVJpMnJ3YWpnS0J2QmM3YjRUVko4aWRiNVI0VlEKLT4gM1g9UUhtLWdyZWFzZSBWaUpCTGUvIEIsCmdBWC9pRHhjdzl1SUM1b0ZWc3grUXpycWhYV0FCUktYYlZqVEg1VmVlQk5BZ3pHY2VTYXM1NFk0Wm1NYmcrT0wKCi0tLSBGR0lYNE5DNWFaaWhHSzdtRDN3c2JJM0RvOTJzWWpJVVpVakN4QjczR2hNCnSjNAW/SwAwTrNp1ozBk/7iVLYOSIR4XqdpceuPyrs7Bfa9iEkg77dcdvQUWG3v4JW/R7kh10TATBzu",
    "plaintext_base64": "c3ludGhldGljLWdyZWFzZS1yZWdyZXNzaW9u",
}


def test_authenticated_native_grease_empty_terminator_interoperability() -> None:
    vector = _NATIVE_GREASE_VECTOR
    ciphertext = base64.b64decode(vector["ciphertext_base64"], validate=True)
    plaintext = base64.b64decode(vector["plaintext_base64"], validate=True)
    identity = SecretStr(vector["identity"])
    assert b"\n\n" in ciphertext[: ciphertext.find(b"--- ")]
    native_identity = pyrage.x25519.Identity.from_str(identity.get_secret_value())
    assert pyrage.decrypt(ciphertext, [native_identity]) == plaintext
    assert crypto.decrypt_fragment(ciphertext, identity, DeliveryLimits()) == plaintext


@pytest.mark.parametrize(
    "body", [b"", b"A" * 64 + b"\n", b"A" * 64 + b"\n" + b"B" * 64 + b"\n"]
)
def test_grease_empty_or_full_base64_line_terminator_reaches_native(
    body: bytes, monkeypatch: pytest.MonkeyPatch
) -> None:
    ciphertext = (
        b"age-encryption.org/v1\n-> X25519 arg\nAA\n-> synthetic-grease arg\n"
        + body
        + b"\n--- "
        + b"A" * 43
        + b"\npayload"
    )

    def authenticated(data: bytes, identities: object) -> bytes:
        return b"authenticated synthetic test sentinel"

    monkeypatch.setattr(pyrage, "decrypt", authenticated)
    assert (
        crypto.decrypt_fragment(
            ciphertext, crypto.generate_identity(), DeliveryLimits()
        )
        == b"authenticated synthetic test sentinel"
    )


def test_authenticated_deep_recovery_json_refuses_uniformly() -> None:
    identity = crypto.generate_identity()
    secret = crypto.generate_recovery_secret()
    key = base64.urlsafe_b64decode(secret.get_secret_value() + "=")
    plaintext = b"[" * 30000 + b"0" + b"]" * 30000
    nonce = bytes(range(12))  # Synthetic test-only AES vector input.
    ciphertext = (
        b"MBKR\x01"
        + nonce
        + AESGCM(key).encrypt(nonce, plaintext, crypto.recovery_aad(BINDING))
    )
    assert len(ciphertext) <= 65536
    with pytest.raises(crypto.SyncCryptoError, match="^Recovery failed$") as caught:
        crypto.unwrap_recovery(
            ciphertext,
            secret,
            BINDING,
            expected_recipient=crypto.recipient_for(identity),
            expected_backup_digest=hashlib.sha256(ciphertext).hexdigest(),
        )
    assert caught.value.__suppress_context__


@pytest.mark.parametrize("host_length", [1, 2040])
def test_origin_refuses_hosts_escaped_by_transport(host_length: int) -> None:
    with pytest.raises(crypto.SyncCryptoError):
        crypto.canonical_server_origin("https://" + "^" * host_length)


def test_origin_binding_maximum_recovers_and_oversize_refuses() -> None:
    origin = "https://" + "a." * 1012 + "example.invalidx"
    assert len(origin) == 2048
    binding = replace(BINDING, server_origin=origin)
    identity = crypto.generate_identity()
    secret = crypto.generate_recovery_secret()
    ciphertext = crypto.wrap_recovery(identity, binding, secret)
    assert (
        crypto.unwrap_recovery(
            ciphertext,
            secret,
            binding,
            expected_recipient=crypto.recipient_for(identity),
            expected_backup_digest=hashlib.sha256(ciphertext).hexdigest(),
        )
        == identity
    )
    for bad in [origin + "x", "https://" + "a." * 1020 + "example.invalid"]:
        with pytest.raises(crypto.SyncCryptoError):
            replace(BINDING, server_origin=bad)


@pytest.mark.parametrize("field", ["expires_at", "transactions_window_start"])
def test_wire_date_errors_hide_supplied_text_and_preserve_calendar_validation(
    field: str,
) -> None:
    from moneybin.connectors.sync_encryption_models import (
        DeliveryDescriptor,
        DomainOutcome,
    )

    marker = "SYNTHETIC_PRIVATE_MARKER"
    if field == "expires_at":
        model = DeliveryDescriptor
        payload = json.loads((FIXTURES / "delivery.accepted.json").read_text())
        invalid_calendar = "2026-02-31T00:00:00Z"
    else:
        model = DomainOutcome
        payload = {
            "connection_id": "33333333-3333-4333-8333-333333333333",
            "provider": "plaid",
            "domain": "investments",
            "state": "complete",
            "error": None,
            "holdings_fetched": True,
            "transactions_window_start": "2026-02-01",
        }
        invalid_calendar = "2026-02-31"
    for malformed in [marker, invalid_calendar]:
        with pytest.raises(ValidationError) as caught:
            model.model_validate({**payload, field: malformed})
        assert malformed not in str(caught.value)
        errors = caught.value.errors(include_input=False)
        context = errors[0].get("ctx")
        assert context is not None
        cause = context["error"]
        assert str(cause) == "Invalid wire date"
        assert cause.__suppress_context__


@pytest.mark.parametrize(
    "stanzas",
    [
        b"\n-> X25519 arg\nAA\n",
        b"-> X25519 arg\nAA\n\n",
        b"-> X25519 arg\nAA\n-> synthetic-grease arg\n\n\n",
        b"-> X25519 arg\nAA\n-> synthetic-grease arg\n\nAA\n",
    ],
)
def test_misplaced_empty_header_lines_refuse_before_native(
    stanzas: bytes, monkeypatch: pytest.MonkeyPatch
) -> None:
    data = b"age-encryption.org/v1\n" + stanzas + b"--- " + b"A" * 43 + b"\npayload"

    def forbidden(*args: object, **kwargs: object) -> bytes:
        pytest.fail("malformed empty line reached native decrypt")

    monkeypatch.setattr(pyrage, "decrypt", forbidden)
    with pytest.raises(crypto.SyncCryptoError):
        crypto.decrypt_fragment(data, crypto.generate_identity(), DeliveryLimits())
