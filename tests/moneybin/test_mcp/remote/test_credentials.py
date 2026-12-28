"""Bound remote OIDC records use only synthetic secure storage."""

import json
import warnings
from typing import Any

import pytest
from pydantic import SecretStr, ValidationError

from moneybin.secrets import (
    REMOTE_MCP_OIDC_CLIENT_SECRET,
    SecretNotFoundError,
    SecretStorageUnavailableError,
    SecretStore,
    SecretUnavailableError,
)
from moneybin.services.remote_access.credentials import (
    RemoteOIDCCredential,
    RemoteOIDCCredentialError,
    load_remote_oidc_credential,
    save_remote_oidc_credential,
)

CLIENT = "upstream-app"
SECRET_ID = "a162764f-c0f5-4dda-8488-02b20909f103"  # noqa: S105  # synthetic provider ID
SECRET = "synthetic-private-sentinel"  # noqa: S105  # synthetic credential sentinel


class MemorySecrets(SecretStore):
    """Exercise namespace enforcement without calling an OS keychain."""

    def __init__(self) -> None:
        """Keep all operations in memory under one explicit remote profile."""
        super().__init__(profile="demo-a")
        self._allow_env_fallback = False
        self.values: dict[str, str] = {}
        self.writes: list[tuple[str, str]] = []
        self.reads: list[str] = []
        self.read_error: Exception | None = None
        self.write_error: Exception | None = None
        self.readback: str | None = None

    def get_key(self, name: str) -> str:
        self.reads.append(name)
        if self.read_error is not None:
            raise self.read_error
        if self.readback is not None:
            return self.readback
        if name not in self.values:
            raise SecretNotFoundError("Synthetic missing entry")
        return self.values[name]

    def set_key(self, name: str, value: str) -> None:
        self.writes.append((name, value))
        if self.write_error is not None:
            raise self.write_error
        self.values[name] = value


def record(**updates: Any) -> RemoteOIDCCredential:
    values = {"client_id": CLIENT, "secret_id": SECRET_ID, "secret": SecretStr(SECRET)}
    values.update(updates)
    return RemoteOIDCCredential(**values)


def document(**updates: Any) -> str:
    values = {
        "version": 1,
        "client_id": CLIENT,
        "secret_id": SECRET_ID,
        "secret": SECRET,
    }
    values.update(updates)
    return json.dumps(values)


def test_save_and_load_bind_all_fields_in_one_profile_scoped_item() -> None:
    store = MemorySecrets()
    save_remote_oidc_credential(store, profile="demo-a", credential=record())

    assert list(store.values) == ["remote-mcp:oidc-client"]
    assert len(store.writes) == 1
    assert store.reads == ["remote-mcp:oidc-client"]
    assert json.loads(store.values[REMOTE_MCP_OIDC_CLIENT_SECRET]) == {
        "version": 1,
        "client_id": CLIENT,
        "secret_id": SECRET_ID,
        "secret": SECRET,
    }
    loaded = load_remote_oidc_credential(
        store, profile="demo-a", expected_client_id=CLIENT
    )
    assert loaded.version == 1
    assert loaded.client_id == CLIENT
    assert loaded.secret_id == SECRET_ID
    assert loaded.secret.get_secret_value() == SECRET


def test_record_is_immutable_and_redacts_normal_serialization() -> None:
    credential = record()
    assert SECRET not in repr(credential)
    assert SECRET not in credential.model_dump_json()
    with pytest.raises(ValidationError):
        credential.secret = SecretStr("synthetic-replacement")


@pytest.mark.parametrize(
    "updates",
    [
        {"version": True},
        {"version": "1"},
        {"version": 1.0},
        {"version": 2},
        {"client_id": " "},
        {"client_id": "x" * 2049},
        {"client_id": 1},
        {"secret_id": "00000000-0000-0000-0000-000000000000"},
        {"secret_id": SECRET_ID.upper()},
        {"secret_id": SECRET_ID.replace("-", "")},
        {"secret_id": 1},
        {"secret_id": "invalid"},
        {"secret": ""},
        {"secret": "x" * 8193},
        {"secret": 1},
        {"secret": b"synthetic-private-sentinel"},
        {"unknown": SECRET},
    ],
)
def test_record_rejects_invalid_values_without_echoing_input(
    updates: dict[str, Any],
) -> None:
    with pytest.raises(RemoteOIDCCredentialError) as error:
        record(**updates)
    assert SECRET not in str(error.value)
    assert error.value.__cause__ is None


@pytest.mark.parametrize(
    "stored",
    [
        SECRET,
        json.dumps(SECRET),
        "null",
        "[]",
        "{}",
        "{",
        document(version=2),
        document(version=True),
        document(secret=None),
        document(unknown=SECRET),
        document().replace('"version": 1', '"version": 1, "version": 1'),
        document().replace('"version": 1', '"version": NaN'),
        document().replace('"version": 1', '"version": Infinity'),
        document(secret="x" * 16385),
        document(secret="\u2603" * 6000),
    ],
)
def test_loader_rejects_legacy_and_malformed_records_without_rewriting(
    stored: str,
) -> None:
    store = MemorySecrets()
    store.values[REMOTE_MCP_OIDC_CLIENT_SECRET] = stored
    with pytest.raises(RemoteOIDCCredentialError) as error:
        load_remote_oidc_credential(store, profile="demo-a", expected_client_id=CLIENT)
    assert SECRET not in str(error.value)
    assert store.writes == []
    assert store.values[REMOTE_MCP_OIDC_CLIENT_SECRET] == stored


def test_loader_rejects_a_different_client_without_rewriting() -> None:
    store = MemorySecrets()
    store.values[REMOTE_MCP_OIDC_CLIENT_SECRET] = document()
    with pytest.raises(RemoteOIDCCredentialError):
        load_remote_oidc_credential(store, profile="demo-a", expected_client_id="other")
    assert store.writes == []


@pytest.mark.parametrize(
    "error_type",
    [SecretNotFoundError, SecretUnavailableError, SecretStorageUnavailableError],
)
def test_loader_preserves_missing_and_unavailable_errors(
    error_type: type[Exception],
) -> None:
    store = MemorySecrets()
    failure = error_type("Synthetic secure-store failure")
    store.read_error = failure
    with pytest.raises(error_type) as error:
        load_remote_oidc_credential(store, profile="demo-a", expected_client_id=CLIENT)
    assert error.value is failure


def test_failed_write_never_claims_success_or_attempts_readback() -> None:
    store = MemorySecrets()
    store.write_error = SecretStorageUnavailableError("Synthetic unavailable store")
    with pytest.raises(SecretStorageUnavailableError):
        save_remote_oidc_credential(store, profile="demo-a", credential=record())
    assert store.values == {}
    assert store.reads == []


@pytest.mark.parametrize(
    "readback",
    ["", SECRET, document(secret="different"), document()],  # noqa: S106  # synthetic mismatch
)
def test_save_requires_exact_serialized_readback(readback: str) -> None:
    store = MemorySecrets()
    store.readback = readback
    with pytest.raises(RemoteOIDCCredentialError):
        save_remote_oidc_credential(store, profile="demo-a", credential=record())
    assert len(store.writes) == 1


def test_failed_readback_preserves_secure_store_failure() -> None:
    store = MemorySecrets()
    store.read_error = SecretUnavailableError("Synthetic denied read")
    with pytest.raises(SecretUnavailableError):
        save_remote_oidc_credential(store, profile="demo-a", credential=record())
    assert len(store.writes) == 1


@pytest.mark.parametrize("mutation", ["profile", "service", "prefix", "environment"])
def test_namespace_is_validated_before_any_write_or_read(mutation: str) -> None:
    store = MemorySecrets()
    if mutation == "service":
        store._service = "moneybin-sync"  # pyright: ignore[reportPrivateUsage]  # corrupt namespace boundary
    elif mutation == "prefix":
        store._username_prefix = "other:"  # pyright: ignore[reportPrivateUsage]  # corrupt namespace boundary
    elif mutation == "environment":
        store._allow_env_fallback = True  # pyright: ignore[reportPrivateUsage]  # corrupt namespace boundary
    profile = "demo-b" if mutation == "profile" else "demo-a"
    with pytest.raises(ValueError, match="namespace"):
        save_remote_oidc_credential(store, profile=profile, credential=record())
    assert store.writes == []
    assert store.reads == []


def test_oversized_serialized_record_is_rejected_before_write() -> None:
    store = MemorySecrets()
    with pytest.raises(RemoteOIDCCredentialError):
        save_remote_oidc_credential(
            store, profile="demo-a", credential=record(secret="\u2603" * 8192)
        )
    assert store.writes == []


def test_unknown_remote_name_is_rejected_before_write() -> None:
    store = MemorySecrets()
    with pytest.raises(ValueError, match="Unknown"):
        store.set_remote_key("unknown", "synthetic", profile="demo-a")  # type: ignore[arg-type]  # exercise runtime boundary
    assert store.writes == []


@pytest.mark.parametrize(
    "mutation",
    [
        {"version": SECRET},
        {"secret": SECRET},
        {"client_id": [SECRET]},
        {"secret_id": [SECRET]},
        {"unknown": SECRET},
    ],
)
def test_save_revalidates_copied_fields_before_serialization_without_warnings(
    mutation: dict[str, Any], caplog: pytest.LogCaptureFixture
) -> None:
    store = MemorySecrets()
    invalid = record().model_copy(update=mutation)
    with warnings.catch_warnings(record=True) as captured:
        warnings.simplefilter("always")
        with pytest.raises(RemoteOIDCCredentialError) as error:
            save_remote_oidc_credential(store, profile="demo-a", credential=invalid)
    assert captured == []
    assert SECRET not in str(error.value)
    assert caplog.records == []
    assert store.writes == []
    assert store.reads == []


@pytest.mark.parametrize("missing", ["client_id", "secret_id", "secret"])
def test_save_rejects_unvalidated_constructed_records_with_missing_fields(
    missing: str,
) -> None:
    store = MemorySecrets()
    values: dict[str, Any] = {
        "client_id": CLIENT,
        "secret_id": SECRET_ID,
        "secret": SecretStr(SECRET),
    }
    values.pop(missing)
    invalid = RemoteOIDCCredential.model_construct(**values)
    with warnings.catch_warnings(record=True) as captured:
        warnings.simplefilter("always")
        with pytest.raises(RemoteOIDCCredentialError) as error:
            save_remote_oidc_credential(store, profile="demo-a", credential=invalid)
    assert captured == []
    assert SECRET not in str(error.value)
    assert store.writes == []
    assert store.reads == []


@pytest.mark.parametrize("payload", [b"synthetic-private-sentinel", [SECRET]])
def test_record_rejects_secret_wrappers_containing_non_text(payload: Any) -> None:
    with pytest.raises(RemoteOIDCCredentialError) as error:
        record(secret=SecretStr(payload))
    assert SECRET not in str(error.value)


@pytest.mark.parametrize("field", ["client_id", "secret"])
def test_record_rejects_unpaired_unicode_surrogates(field: str) -> None:
    with pytest.raises(RemoteOIDCCredentialError) as error:
        record(**{field: "\ud800"})
    assert SECRET not in str(error.value)


@pytest.mark.parametrize("field", ["client_id", "secret"])
def test_loader_rejects_json_escaped_unpaired_surrogates(field: str) -> None:
    store = MemorySecrets()
    store.values[REMOTE_MCP_OIDC_CLIENT_SECRET] = document(**{field: "\ud800"})
    with pytest.raises(RemoteOIDCCredentialError) as error:
        load_remote_oidc_credential(
            store,
            profile="demo-a",
            expected_client_id="\ud800" if field == "client_id" else CLIENT,
        )
    assert SECRET not in str(error.value)
    assert store.writes == []
