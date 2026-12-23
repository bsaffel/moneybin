"""Tests for SecretStore — centralized secret management."""

import logging
from unittest.mock import patch

import pytest
from keyring.errors import KeyringLocked, NoKeyringError, PasswordDeleteError

from moneybin.secrets import (
    SecretNotFoundError,
    SecretStorageUnavailableError,
    SecretStore,
    SecretUnavailableError,
)


def test_sync_identity_requires_a_store_without_environment_fallback() -> None:
    # A database profile named "sync" shares the service name.
    with pytest.raises(SecretStorageUnavailableError):
        SecretStore(profile="sync").require_sync_scope()
    SecretStore.for_sync("synthetic").require_sync_scope()


class TestGetKey:
    """SecretStore.get_key() — keychain → env var → error."""

    def test_returns_key_from_keychain(self) -> None:
        """Keychain contains the secret — returns it directly."""
        store = SecretStore(profile="alice")
        with patch("moneybin.secrets.keyring") as mock_kr:
            mock_kr.get_password.return_value = "secret-from-keychain"
            result = store.get_key("DATABASE__ENCRYPTION_KEY")

        assert result == "secret-from-keychain"
        mock_kr.get_password.assert_called_once_with(
            "moneybin-alice", "DATABASE__ENCRYPTION_KEY"
        )

    def test_falls_back_to_env_var(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Keychain miss + env var set — returns env var value."""
        monkeypatch.setenv(
            "MONEYBIN_PROFILE__TEST__DATABASE__ENCRYPTION_KEY", "secret-from-env"
        )
        store = SecretStore()
        with patch("moneybin.secrets.keyring") as mock_kr:
            mock_kr.get_password.return_value = None
            result = store.get_key("DATABASE__ENCRYPTION_KEY")

        assert result == "secret-from-env"

    def test_raises_when_both_miss(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Both keychain and env var miss — raises SecretNotFoundError."""
        monkeypatch.delenv(
            "MONEYBIN_PROFILE__TEST__DATABASE__ENCRYPTION_KEY", raising=False
        )
        store = SecretStore()
        with patch("moneybin.secrets.keyring") as mock_kr:
            mock_kr.get_password.return_value = None
            with pytest.raises(SecretNotFoundError, match="DATABASE__ENCRYPTION_KEY"):
                store.get_key("DATABASE__ENCRYPTION_KEY")

    def test_raises_secret_unavailable_when_keychain_locked(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Keychain reports the read as denied (not a miss) — a distinct error.

        A locked/restricted keychain is not the same condition as a routine
        miss: the OS is telling us the secret may well exist. See #419.
        """
        monkeypatch.delenv(
            "MONEYBIN_PROFILE__TEST__DATABASE__ENCRYPTION_KEY", raising=False
        )
        store = SecretStore()
        with patch("moneybin.secrets.keyring") as mock_kr:
            mock_kr.get_password.side_effect = KeyringLocked("denied")
            with pytest.raises(SecretUnavailableError, match="denied"):
                store.get_key("DATABASE__ENCRYPTION_KEY")

    def test_secret_unavailable_error_is_a_secret_not_found_error(self) -> None:
        """Subclassing keeps every existing `except SecretNotFoundError:` working."""
        assert issubclass(SecretUnavailableError, SecretNotFoundError)

    def test_falls_back_to_env_var_when_keychain_locked(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A locked keychain doesn't block a working env var fallback."""
        monkeypatch.setenv(
            "MONEYBIN_PROFILE__TEST__DATABASE__ENCRYPTION_KEY", "secret-from-env"
        )
        store = SecretStore()
        with patch("moneybin.secrets.keyring") as mock_kr:
            mock_kr.get_password.side_effect = KeyringLocked("denied")
            result = store.get_key("DATABASE__ENCRYPTION_KEY")

        assert result == "secret-from-env"


class TestGetEnv:
    """SecretStore.get_env() — env var only, no keychain."""

    def test_returns_env_var(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("MONEYBIN_SYNC__API_KEY", "api-key-123")
        store = SecretStore()
        assert store.get_env("SYNC__API_KEY") == "api-key-123"

    def test_raises_when_missing(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.delenv("MONEYBIN_SYNC__API_KEY", raising=False)
        store = SecretStore()
        with pytest.raises(SecretNotFoundError, match="SYNC__API_KEY"):
            store.get_env("SYNC__API_KEY")


class TestSetAndDeleteKey:
    """SecretStore.set_key() and delete_key() — keychain writes."""

    def test_set_key_writes_to_keychain(self) -> None:
        store = SecretStore(profile="alice")
        with patch("moneybin.secrets.keyring") as mock_kr:
            store.set_key("DATABASE__ENCRYPTION_KEY", "new-key-value")

        mock_kr.set_password.assert_called_once_with(
            "moneybin-alice", "DATABASE__ENCRYPTION_KEY", "new-key-value"
        )

    @pytest.mark.parametrize("operation", ["store", "remove"])
    def test_keychain_operations_do_not_log_secret_names_or_values(
        self, caplog: pytest.LogCaptureFixture, operation: str
    ) -> None:
        name = "synthetic:private_lookup_name"
        value = "synthetic-private-value"
        store = SecretStore(profile="alice")
        with (
            patch("moneybin.secrets.keyring"),
            caplog.at_level(logging.DEBUG, logger="moneybin.secrets"),
        ):
            if operation == "store":
                store.set_key(name, value)
            else:
                store.delete_key(name)

        messages = [
            record.getMessage()
            for record in caplog.records
            if record.name == "moneybin.secrets"
        ]
        assert messages
        assert all(name not in message and value not in message for message in messages)

    def test_delete_key_clears_from_keychain(self) -> None:
        store = SecretStore(profile="alice")
        with patch("moneybin.secrets.keyring") as mock_kr:
            store.delete_key("DATABASE__ENCRYPTION_KEY")

        mock_kr.delete_password.assert_called_once_with(
            "moneybin-alice", "DATABASE__ENCRYPTION_KEY"
        )

    def test_two_profiles_use_distinct_service_names(self) -> None:
        """Different profiles must hit different keychain services."""
        alice = SecretStore(profile="alice")
        bob = SecretStore(profile="bob")
        with patch("moneybin.secrets.keyring") as mock_kr:
            alice.set_key("DATABASE__ENCRYPTION_KEY", "alice-key")
            bob.set_key("DATABASE__ENCRYPTION_KEY", "bob-key")

        services = {call.args[0] for call in mock_kr.set_password.call_args_list}
        assert services == {"moneybin-alice", "moneybin-bob"}

    def test_get_key_falls_back_to_env_when_no_keyring_backend(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """No keyring backend + env var set — env var satisfies the read."""
        monkeypatch.setenv(
            "MONEYBIN_PROFILE__TEST__DATABASE__ENCRYPTION_KEY", "env-key"
        )
        store = SecretStore()
        with patch("moneybin.secrets.keyring") as mock_kr:
            mock_kr.get_password.side_effect = NoKeyringError("no backend")
            assert store.get_key("DATABASE__ENCRYPTION_KEY") == "env-key"

    def test_set_key_raises_storage_unavailable_when_no_keyring_backend(
        self,
    ) -> None:
        """No keyring backend on a write — surface a clear error, do not silently no-op."""
        store = SecretStore(profile="alice")
        with patch("moneybin.secrets.keyring") as mock_kr:
            mock_kr.set_password.side_effect = NoKeyringError("no backend")
            with pytest.raises(
                SecretStorageUnavailableError,
                match="MONEYBIN_PROFILE__ALICE__DATABASE__ENCRYPTION_KEY",
            ):
                store.set_key("DATABASE__ENCRYPTION_KEY", "any-value")

    def test_delete_key_raises_secret_not_found_when_absent(self) -> None:
        """PasswordDeleteError from keyring backend is wrapped as SecretNotFoundError."""
        store = SecretStore(profile="alice")
        with patch("moneybin.secrets.keyring") as mock_kr:
            mock_kr.get_password.return_value = None
            mock_kr.delete_password.side_effect = PasswordDeleteError("not found")
            with pytest.raises(SecretNotFoundError, match="not found in keychain"):
                store.delete_key("DATABASE__ENCRYPTION_KEY")


class TestHasKeychainEntry:
    """SecretStore.has_keychain_entry() — existence check, ignores env vars."""

    def test_returns_true_when_entry_present(self) -> None:
        store = SecretStore(profile="alice")
        with patch("moneybin.secrets.keyring") as mock_kr:
            mock_kr.get_password.return_value = "existing-value"
            assert store.has_keychain_entry("DATABASE__ENCRYPTION_KEY") is True

    def test_returns_false_when_no_keyring_backend(self) -> None:
        store = SecretStore(profile="alice")
        with patch("moneybin.secrets.keyring") as mock_kr:
            mock_kr.get_password.side_effect = NoKeyringError("no backend")
            assert store.has_keychain_entry("DATABASE__ENCRYPTION_KEY") is False

    def test_raises_secret_unavailable_when_keychain_locked(self) -> None:
        """A denied read is distinct from "no entry" (see #419).

        The caller must not treat it as absence, since doing so risks
        overwriting an entry that merely couldn't be read.
        """
        store = SecretStore(profile="alice")
        with patch("moneybin.secrets.keyring") as mock_kr:
            mock_kr.get_password.side_effect = KeyringLocked("denied")
            with pytest.raises(SecretUnavailableError, match="denied"):
                store.has_keychain_entry("DATABASE__ENCRYPTION_KEY")
