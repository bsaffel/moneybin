"""Synthetic wire schemas; runtime cryptography and custody need separate tests."""

import base64
import copy
import hashlib
import json
from pathlib import Path
from typing import Any, Protocol, cast

import pytest
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from jsonschema import Draft202012Validator, FormatChecker
from pydantic import ValidationError

from moneybin.connectors.sync_encryption_models import (
    ActivationRequest,
    DeliveryDescriptor,
    DomainOutcome,
    Fragment,
    Manifest,
    ManifestEntry,
    RegistrationChallenge,
    RegistrationRequest,
    RevokeRequest,
    TriggerRequest,
)

_FIXTURES = Path(__file__).resolve().parents[2] / "fixtures" / "sync_encryption"
_SCHEMAS = ("delivery", "manifest", "fragment", "registration")
_LIMITS = {
    "plaintext_fragment_bytes": 1_048_576,
    "ciphertext_fragment_bytes": 2_097_152,
    "provider_response_bytes": 16_777_216,
    "fragments_per_job": 256,
    "plaintext_job_bytes": 134_217_728,
    "manifest_ciphertext_bytes": 1_048_576,
    "recovery_backup_bytes": 65_536,
    "recovery_plaintext_bytes": 65_503,
    "native_age_header_bytes": 4_096,
    "native_age_recipient_stanzas": 32,
    "native_age_x25519_stanzas": 1,
    "job_deadline_seconds": 900,
    "delivery_ttl_seconds": 3_600,
    "sweep_interval_seconds": 300,
    "active_jobs_per_user": 1,
    "active_workers": 4,
    "staged_registration_ttl_seconds": 900,
    "challenge_ttl_seconds": 300,
    "staged_registration_cleanup_seconds": 300,
    "ack_receipt_minimum_seconds": 86_400,
    "activation_receipt_minimum_seconds": 86_400,
}
_ERRORS = {
    "upgrade_required",
    "encryption_not_ready",
    "step_up_required",
    "step_up_unavailable",
    "generation_conflict",
    "delivery_expired",
    "delivery_invalid",
    "payload_limit_exceeded",
    "busy",
}


class _SchemaValidator(Protocol):
    # jsonschema's deprecated second overload leaves its input type unknown.
    def is_valid(self, instance: object) -> bool: ...


def _read(name: str) -> Any:
    path = _FIXTURES / name
    assert path.is_file(), f"Missing frozen protocol fixture: {name}"
    return json.loads(path.read_text())


def _validator(name: str, definition: str | None = None) -> _SchemaValidator:
    schema = _read(f"{name}.schema.json")
    Draft202012Validator.check_schema(schema)
    if definition:
        schema = {**schema, "$ref": f"#/$defs/{definition}"}
        schema.pop("type", None)
        schema.pop("properties", None)
        schema.pop("required", None)
        schema.pop("additionalProperties", None)
        schema.pop("allOf", None)
    return cast(
        _SchemaValidator,
        Draft202012Validator(schema, format_checker=FormatChecker()),
    )


@pytest.mark.parametrize("name", _SCHEMAS)
def test_schema_exists_and_is_valid(name: str) -> None:
    _validator(name)


def test_accepted_and_refused_examples() -> None:
    cases = _read("cases.json")
    assert {case["schema"] for case in cases} == set(_SCHEMAS)
    assert {case["accepted"] for case in cases} == {True, False}
    for case in cases:
        validator = _validator(case["schema"], case.get("definition"))
        assert validator.is_valid(case["payload"]) is case["accepted"], case["name"]


def test_runtime_envelopes_round_trip_synthetic_wire_examples() -> None:
    for name, model in (
        ("delivery", DeliveryDescriptor),
        ("fragment", Fragment),
        ("manifest", Manifest),
        ("registration", RegistrationRequest),
    ):
        payload = _read(f"{name}.accepted.json")
        parsed = model.model_validate_json(json.dumps(payload))
        assert parsed.model_dump(exclude_unset=True) == payload
        with pytest.raises(ValidationError):
            model.model_validate(dict(payload, unexpected=True))


@pytest.mark.parametrize("definition", ["activation", "revoke"])
def test_key_changes_require_a_canonical_action_reference(definition: str) -> None:
    validator = _validator("registration", definition)
    action_id = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
    if definition == "activation":
        model = ActivationRequest
        field = "reauth_proof"
        payload = {
            "challenge_id": "55555555-5555-4555-8555-555555555555",
            "challenge_response": "A" * 43 + "=",
            field: action_id,
        }
    else:
        model = RevokeRequest
        field = "action_id"
        payload = {field: action_id}
    assert validator.is_valid(payload)
    assert model.model_validate(payload).model_dump() == payload
    for invalid in (
        "opaque-proof",
        action_id.upper(),
        action_id.replace("-", ""),
        None,
    ):
        changed = {**payload, field: invalid}
        with pytest.raises(ValidationError):
            model.model_validate(changed)
        assert not validator.is_valid(changed)


def test_revoke_rejects_client_supplied_targets() -> None:
    target = {
        "operation": "revoke",
        "generation": "22222222-2222-4222-8222-222222222222",
        "reauth_proof": "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
    }
    for payload in (target, dict(target, action_id=target["reauth_proof"])):
        with pytest.raises(ValidationError):
            RevokeRequest.model_validate(payload)
        assert not _validator("registration", "revoke").is_valid(payload)


@pytest.mark.parametrize("provider", ["simplefin", "unknown"])
def test_standalone_payloads_refuse_unsupported_providers(provider: str) -> None:
    manifest = _read("manifest.accepted.json")
    for model, validator, payload in (
        (Fragment, _validator("fragment"), _read("fragment.accepted.json")),
        (ManifestEntry, _validator("manifest", "entry"), manifest["fragments"][0]),
        (DomainOutcome, _validator("manifest", "outcome"), manifest["outcomes"][0]),
    ):
        changed = dict(payload, provider=provider)
        with pytest.raises(ValidationError):
            model.model_validate(changed)
        assert not validator.is_valid(changed)


def test_manifest_maps_empty_domains_and_preserves_exact_item_ids() -> None:
    payload = _read("manifest.accepted.json")
    other_id = "44444444-4444-4444-8444-444444444444"
    connection = dict(
        payload["connections"][0],
        connection_id=other_id,
        provider_item_id=" AbC " + "x" * 250,
        institution_name="a" * 255,
    )
    payload["connections"].append(connection)
    payload["outcomes"] += [
        dict(o, connection_id=other_id) for o in payload["outcomes"]
    ]
    assert _validator("manifest").is_valid(payload)
    parsed = Manifest.model_validate(payload)
    assert parsed.connections[1].model_dump() == connection
    payload["connections"].pop()
    with pytest.raises(ValidationError):
        Manifest.model_validate(payload)


@pytest.mark.parametrize(
    "field,value",
    [
        ("provider_item_id", ""),
        ("provider_item_id", " \t"),
        ("provider_item_id", "x" * 256),
        ("provider_item_id", None),
        ("institution_name", "a" * 256),
        ("provider", "unknown"),
        ("broker_origin", "https://example.invalid"),
    ],
)
def test_manifest_refuses_invalid_connections(field: str, value: object) -> None:
    payload = _read("manifest.accepted.json")
    payload["connections"][0][field] = value
    assert not _validator("manifest").is_valid(payload)
    with pytest.raises(ValidationError):
        Manifest.model_validate(payload)


def test_manifest_requires_exactly_one_mapping_per_connection_and_item() -> None:
    payload = _read("manifest.accepted.json")
    first = payload["connections"][0]
    other_id = "44444444-4444-4444-8444-444444444444"
    second = dict(first, connection_id=other_id, provider_item_id="another-item")
    for rows in (
        [],
        [first, first],
        [first, second],
        [first, dict(first, provider_item_id="other")],
    ):
        with pytest.raises(ValidationError):
            Manifest.model_validate(dict(payload, connections=rows))
    payload["outcomes"] += [
        dict(o, connection_id=other_id) for o in payload["outcomes"]
    ]
    payload["connections"].append(dict(first, connection_id=other_id))
    with pytest.raises(ValidationError):
        Manifest.model_validate(payload)


def test_manifest_requires_an_unambiguous_delivered_domain_per_fragment() -> None:
    payload = _read("manifest.accepted.json")
    cash, investments = payload["outcomes"]
    for outcomes in (
        [cash, cash],
        [cash],
        [investments],
        [dict(cash, provider="unknown"), investments],
        [dict(investments, state="failed", error="PROVIDER_ERROR"), cash, investments],
    ):
        with pytest.raises(ValidationError):
            Manifest.model_validate(dict(payload, outcomes=outcomes))
    for state, error in (("failed", "PROVIDER_ERROR"), ("not_requested", None)):
        outcome = dict(cash, state=state, error=error)
        outcome.pop("transactions_update_status")
        with pytest.raises(ValidationError):
            Manifest.model_validate(dict(payload, outcomes=[outcome, investments]))
        Manifest.model_validate(
            dict(payload, outcomes=[outcome, investments], fragments=[])
        )
    for change in (
        {"provider": "unknown"},
        {"connection_id": "44444444-4444-4444-8444-444444444444"},
    ):
        with pytest.raises(ValidationError):
            Manifest.model_validate(
                dict(payload, fragments=[{**payload["fragments"][0], **change}])
            )


@pytest.mark.parametrize("sequences", [(1,), (0, 2), (0, 0), (1, 0)])
def test_manifest_requires_ordered_dense_sequences(sequences: tuple[int, ...]) -> None:
    payload = _read("manifest.accepted.json")
    entry = payload["fragments"][0]
    payload["fragments"] = [dict(entry, sequence=i) for i in sequences]
    with pytest.raises(ValidationError):
        Manifest.model_validate(payload)


def test_manifest_connection_metadata_stays_out_of_public_descriptors() -> None:
    payload = _read("delivery.accepted.json")
    connection = _read("manifest.accepted.json")["connections"][0]
    for field, value in {**connection, "connections": [connection]}.items():
        with pytest.raises(ValidationError):
            DeliveryDescriptor.model_validate({**payload, field: value})


@pytest.mark.parametrize("name", _SCHEMAS)
def test_envelopes_refuse_unknown_fields_and_missing_required_fields(name: str) -> None:
    sample = _read(f"{name}.accepted.json")
    validator = _validator(name)
    assert validator.is_valid(sample)
    extra = {**sample, "unexpected": "refuse"}
    assert not validator.is_valid(extra)
    for field in sample:
        missing = {key: value for key, value in sample.items() if key != field}
        assert not validator.is_valid(missing), field


@pytest.mark.parametrize("name", _SCHEMAS)
@pytest.mark.parametrize("field,value", [("version", 2), ("suite", "unknown")])
def test_envelopes_refuse_unknown_version_or_suite(
    name: str, field: str, value: object
) -> None:
    payload = _read(f"{name}.accepted.json")
    payload[field] = value
    assert not _validator(name).is_valid(payload)


def test_native_records_preserve_provider_extensions_and_value_shapes() -> None:
    payload = _read("fragment.accepted.json")
    payload["records"] = [
        {
            "amount": "-1.2300",
            "currency": "XYZ",
            "available": None,
            "provider_extension": {"unknown_future_field": [False, 0, "001", 1.25]},
        }
    ]
    assert _validator("fragment").is_valid(payload)
    fragment = Fragment.model_validate(payload)
    assert fragment.records == payload["records"]
    encoded = fragment.model_dump_json(exclude_unset=True)
    assert json.loads(encoded)["records"] == payload["records"]
    assert Fragment.model_validate_json(encoded).records == payload["records"]


@pytest.mark.parametrize("number", [float("nan"), float("inf"), float("-inf")])
@pytest.mark.parametrize("as_json", [False, True])
def test_fragment_refuses_nested_nonfinite_numbers(
    number: float, as_json: bool
) -> None:
    payload = _read("fragment.accepted.json")
    payload["records"] = [{"provider_extension": [{"amount": number}]}]
    with pytest.raises(ValidationError):
        if as_json:
            Fragment.model_validate_json(json.dumps(payload))
        else:
            Fragment.model_validate(payload)


def test_wire_json_preserves_required_nulls_and_omitted_fields() -> None:
    for model, payload in (
        (Manifest, _read("manifest.accepted.json")),
        (TriggerRequest, {}),
        (TriggerRequest, {"reset_cursor": False}),
    ):
        wire = model.model_validate(payload).model_dump_json(exclude_unset=True)
        assert json.loads(wire) == payload
        assert model.model_validate_json(wire).model_dump(exclude_unset=True) == payload


def test_descriptor_exact_fields_and_ciphertext_limit() -> None:
    payload = _read("delivery.accepted.json")
    assert set(payload) == {
        "version",
        "suite",
        "job_id",
        "generation",
        "manifest_digest",
        "manifest_bytes",
        "expires_at",
    }
    validator = _validator("delivery")
    payload["manifest_bytes"] = _LIMITS["manifest_ciphertext_bytes"]
    assert validator.is_valid(payload)
    payload["manifest_bytes"] += 1
    assert not validator.is_valid(payload)
    for value in (0, -1, True):
        payload["manifest_bytes"] = value
        assert not validator.is_valid(payload)


def test_manifest_fragment_count_and_ciphertext_boundaries() -> None:
    payload = _read("manifest.accepted.json")
    entry = payload["fragments"][0]
    entry["ciphertext_bytes"] = _LIMITS["ciphertext_fragment_bytes"]
    validator = _validator("manifest")
    assert validator.is_valid(payload)
    entry["ciphertext_bytes"] += 1
    assert not validator.is_valid(payload)
    entry["ciphertext_bytes"] -= 1
    payload["fragments"] = [dict(entry, sequence=i) for i in range(256)]
    assert validator.is_valid(payload)
    payload["fragments"].append(dict(entry, sequence=255))
    assert not validator.is_valid(payload)


def test_sequence_uuid_digest_and_utc_validation() -> None:
    fragment = _read("fragment.accepted.json")
    for field, value in (
        ("sequence", -1),
        ("sequence", True),
        ("sequence", 256),
        ("job_id", "not-a-uuid"),
        ("connection_id", "not-a-uuid"),
    ):
        changed = {**fragment, field: value}
        assert not _validator("fragment").is_valid(changed)
    delivery = _read("delivery.accepted.json")
    for field, value in (
        ("manifest_digest", "A" * 64),
        ("manifest_digest", "a" * 63),
        ("expires_at", "2026-10-14T12:00:00+01:00"),
        ("expires_at", "2026-10-14T12:00:00"),
    ):
        assert not _validator("delivery").is_valid({**delivery, field: value})


def test_malformed_utc_timestamps_are_refused() -> None:
    payload = _read("delivery.accepted.json")
    validator = _validator("delivery")
    assert validator.is_valid(dict(payload, expires_at="2024-02-29T12:00:00Z"))
    for timestamp in ("not-a-dateZ", "2026-02-30T12:00:00Z"):
        assert not validator.is_valid(dict(payload, expires_at=timestamp)), timestamp


@pytest.mark.parametrize("name", _SCHEMAS)
def test_definition_examples_refuse_extra_and_missing_fields(name: str) -> None:
    definitions = _read(f"{name}.schema.json").get("$defs", {})
    examples = {
        case["definition"]: case["payload"]
        for case in _read("cases.json")
        if case["schema"] == name and case["accepted"] and "definition" in case
    }
    assert set(examples) == set(definitions)
    for definition, payload in examples.items():
        validator = _validator(name, definition)
        assert validator.is_valid(payload), definition
        assert not validator.is_valid({**payload, "unexpected": "refuse"}), definition
        for field in payload:
            missing = {key: value for key, value in payload.items() if key != field}
            assert not validator.is_valid(missing), (definition, field)


def test_domain_outcomes_and_snapshot_metadata() -> None:
    validator = _validator("manifest", "outcome")
    sample = _read("manifest.accepted.json")["outcomes"][0]
    for state in ("complete", "partial_resumable", "failed", "not_requested"):
        outcome = dict(
            sample, state=state, error="PROVIDER_ERROR" if state == "failed" else None
        )
        if state in ("failed", "not_requested"):
            outcome.pop("transactions_update_status")
        assert validator.is_valid(outcome)
    assert not validator.is_valid(dict(sample, state="success"))
    investment = {
        **sample,
        "domain": "investments",
        "state": "complete",
        "transactions_window_start": "2026-01-01",
        "holdings_fetched": True,
    }
    investment.pop("transactions_update_status")
    assert validator.is_valid(investment)
    assert not validator.is_valid(dict(investment, state="partial_resumable"))
    assert not validator.is_valid(dict(investment, holdings_fetched=False))
    assert not validator.is_valid(
        dict(investment, state="failed", error="PROVIDER_ERROR")
    )


def test_domain_kinds_and_binding_are_required() -> None:
    fragment = _read("fragment.accepted.json")
    for kind in ("securities", "investment_holdings", "investment_transactions"):
        assert not _validator("fragment").is_valid(dict(fragment, kind=kind))
        assert _validator("fragment").is_valid(
            dict(fragment, kind=kind, domain="investments")
        )
    for name in ("fragment", "manifest"):
        payload = _read(f"{name}.accepted.json")
        target = payload if name == "fragment" else payload["fragments"][0]
        for key in ("connection_id", "provider", "domain"):
            changed = copy.deepcopy(payload)
            target_changed = changed if name == "fragment" else changed["fragments"][0]
            target_changed.pop(key)
            assert not _validator(name).is_valid(changed), key
        assert target["connection_id"]


@pytest.mark.parametrize(
    "size,accepted", [(65_536, True), (65_537, False), (65_538, False)]
)
def test_registration_challenge_byte_limit(size: int, accepted: bool) -> None:
    payload = next(
        case["payload"]
        for case in _read("cases.json")
        if case.get("definition") == "challenge" and case["accepted"]
    )
    encoded = base64.b64encode(b"x" * size).decode()
    payload["challenge_ciphertext"] = encoded
    assert _validator("registration", "challenge").is_valid(payload) is accepted
    if accepted:
        assert (
            RegistrationChallenge.model_validate(payload).challenge_ciphertext
            == encoded
        )
    else:
        with pytest.raises(ValidationError):
            RegistrationChallenge.model_validate(payload)


def test_registration_backup_and_expected_generation_fields() -> None:
    payload = _read("registration.accepted.json")
    validator = _validator("registration")
    for size in (33, 65_535, 65_536):
        payload["backup_ciphertext"] = base64.b64encode(b"x" * size).decode()
        assert validator.is_valid(payload)
    payload["backup_ciphertext"] = base64.b64encode(b"x" * 65_537).decode()
    assert not validator.is_valid(payload)
    payload["backup_ciphertext"] = base64.b64encode(b"x" * 32).decode()
    assert not validator.is_valid(payload)
    payload = _read("registration.accepted.json")
    assert payload["expected_generation"] is None
    assert not validator.is_valid(dict(payload, operation="rotate"))
    assert not validator.is_valid(dict(payload, operation="replace_compromised"))
    assert not validator.is_valid(dict(payload, backup_ciphertext="not-base64"))


def test_safe_error_vocabulary_and_ack_digest_fields() -> None:
    validator = _validator("delivery", "error")
    assert (
        set(
            _read("delivery.schema.json")["$defs"]["error"]["properties"]["details"][
                "properties"
            ]["code"]["enum"]
        )
        == _ERRORS
    )
    for code in _ERRORS:
        assert validator.is_valid({
            "error": "Sync request refused",
            "details": {"code": code},
        })
        assert not validator.is_valid({"code": code})
    assert not validator.is_valid({"code": "provider_body", "excerpt": "private"})
    ack = _read("delivery.accepted.json")
    ack_payload = {key: ack[key] for key in ("job_id", "manifest_digest")}
    assert _validator("delivery", "ack").is_valid(ack_payload)
    assert not _validator("delivery", "ack").is_valid({"job_id": ack["job_id"]})


def test_all_public_limits_have_boundary_cases() -> None:
    assert _read("limits.json") == _LIMITS
    boundaries = _read("boundaries.json")
    assert {case["limit"] for case in boundaries} == set(_LIMITS)
    for case in boundaries:
        maximum = _LIMITS[case["limit"]]
        assert case["accepted"] == maximum
        delta = -1 if case.get("direction") == "minimum" else 1
        assert case["refused"] == maximum + delta


def test_fixture_digest_inventory() -> None:
    inventory = _read("sha256.json")
    actual = {
        path.name: hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(_FIXTURES.glob("*.json"))
        if path.name != "sha256.json"
    }
    assert actual == inventory


def test_recovery_binary_contract_and_boundaries() -> None:
    contract = _read("recovery-format.json")
    assert contract == {
        "recovery_suite": "aes-256-gcm-v1",
        "recipient_suite": "age-x25519-v1",
        "header_hex": "4d424b5201",
        "nonce_bytes": 12,
        "tag_bytes": 16,
        "key_bytes": 32,
        "envelope_min_bytes": 33,
        "envelope_max_bytes": 65_536,
        "plaintext_max_bytes": 65_503,
        "carrier_max_characters": 87_384,
        "secret_characters": 43,
        "aad_prefix_hex": "6d6f6e657962696e2d73796e632d7265636f76657279004d424b5201",
    }
    overhead = len(bytes.fromhex(contract["header_hex"])) + 12 + 16
    assert overhead == contract["envelope_min_bytes"]
    assert contract["plaintext_max_bytes"] + overhead == contract["envelope_max_bytes"]


def test_recovery_expected_context_is_independent_and_strict() -> None:
    validator = _validator("recovery")
    expected = _read("recovery.expected.json")
    assert set(expected) == {
        "broker_origin",
        "subject",
        "generation",
        "recipient",
        "backup_digest",
    }
    assert validator.is_valid(expected)
    assert not validator.is_valid(dict(expected, unexpected=True))
    for field in expected:
        changed = dict(expected)
        changed.pop(field)
        assert not validator.is_valid(changed), field
    for field in ("recipient", "backup_digest"):
        assert not validator.is_valid(dict(expected, **{field: "invalid"}))
    assert not validator.is_valid(
        dict(expected, subject={"issuer": "x", "subject": "\ud800"})
    )


def test_recovery_aad_bytes_are_frozen_for_unicode_and_escaping() -> None:
    contract = _read("recovery-format.json")
    vectors = _read("recovery-byte-vectors.json")
    assert {vector["name"] for vector in vectors} == {"ascii", "unicode_and_escaping"}
    validator = _validator("recovery", "aad")
    for vector in vectors:
        context = vector["aad_context"]
        assert validator.is_valid(context)
        encoded = json.dumps(
            context,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        ).encode("ascii")
        aad = bytes.fromhex(contract["aad_prefix_hex"]) + encoded
        assert aad.hex() == vector["aad_hex"]
        assert not validator.is_valid(dict(context, unexpected=True))
        for field in context:
            changed = dict(context)
            changed.pop(field)
            assert not validator.is_valid(changed), field
        for field, value in (
            ("version", True),
            ("version", 1.5),
            ("version", None),
            ("recovery_suite", "age-passphrase"),
            ("recipient_suite", "other"),
            ("issuer", "\ud800"),
            ("subject", "\udfff"),
        ):
            assert not validator.is_valid(dict(context, **{field: value}))
    escaped = bytes.fromhex(vectors[1]["aad_hex"])
    assert b"\\u00e9" in escaped
    assert b"\\ud83d\\ude80" in escaped
    assert b"\\n" in escaped and b"\\t" in escaped and b'\\"' in escaped


def test_recovery_synthetic_aesgcm_byte_vectors() -> None:
    for vector in _read("recovery-byte-vectors.json"):
        key = bytes.fromhex(vector["test_key_hex"])
        nonce = bytes.fromhex(vector["nonce_hex"])
        aad = bytes.fromhex(vector["aad_hex"])
        plaintext = bytes.fromhex(vector["plaintext_hex"])
        envelope = bytes.fromhex(vector["envelope_hex"])
        assert len(key) == 32 and len(nonce) == 12
        assert envelope[:5] == b"MBKR\x01"
        assert envelope[5:17] == nonce
        assert envelope[17:] == AESGCM(key).encrypt(nonce, plaintext, aad)
        assert AESGCM(key).decrypt(nonce, envelope[17:], aad) == plaintext
        assert hashlib.sha256(envelope).hexdigest() == vector["backup_digest"]
        assert len(envelope) == len(plaintext) + 33


def test_recovery_secret_exact_canonical_base64url() -> None:
    validator = _validator("recovery", "secret")
    cases = _read("recovery-secret-vectors.json")
    assert {case["accepted"] for case in cases} == {True, False}
    assert {case["name"] for case in cases} >= {
        "canonical",
        "padding",
        "whitespace",
        "standard_alphabet",
        "nonzero_padding_bits",
    }
    for case in cases:
        value = case["value"]
        assert validator.is_valid(value) is case["accepted"], case["name"]
        if case["accepted"]:
            assert value.isascii() and len(value) == 43
            decoded = base64.urlsafe_b64decode(value + "=")
            assert len(decoded) == 32
            assert base64.urlsafe_b64encode(decoded).decode().rstrip("=") == value


def test_native_age_acceptance_profile_is_bounded_and_preserves_grease() -> None:
    assert _read("native-age-profile.json") == {
        "suite": "age-x25519-v1",
        "binary_magic_hex": b"age-encryption.org/v1\n".hex(),
        "header_including_hmac_max_bytes": 4_096,
        "recipient_stanzas_max": 32,
        "x25519_stanzas_exact": 1,
        "other_stanza_tag_suffix": "-grease",
        "armored": False,
        "refused_recipient_classes": ["scrypt", "SSH", "plugin", "unknown"],
    }
