"""Financial mutations require process quiescence, never a stop acknowledgement."""

import asyncio
from pathlib import Path
from typing import BinaryIO
from unittest.mock import AsyncMock, MagicMock, Mock

import pytest

from moneybin.config import MoneyBinSettings, RemoteMCPConfig
from moneybin.secrets import SecretStore
from moneybin.services.remote_access import quiescence
from moneybin.services.remote_access.control_client import RemoteOperatorClient
from moneybin.services.remote_access.state import RemoteStateStore
from moneybin.services.remote_access.supervisor import (
    ProfileOwnership,
    ProfileOwnershipError,
)
from tests.moneybin.test_mcp.remote.test_state import MemorySecrets, make_deployment

pytestmark = pytest.mark.unit


def state_directory(settings: MoneyBinSettings) -> Path:
    directory = settings.mcp.remote.state_dir
    assert directory is not None
    return directory


def settings_for(tmp_path: Path, remote: RemoteMCPConfig) -> MoneyBinSettings:
    settings = MoneyBinSettings(profile="alpha")
    return settings.model_copy(
        update={
            "database": settings.database.model_copy(
                update={"path": tmp_path / "ledger.duckdb"}
            ),
            "mcp": settings.mcp.model_copy(update={"remote": remote}),
        }
    )


@pytest.fixture
def configured(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> MoneyBinSettings:
    deployment = make_deployment(tmp_path)
    remote = RemoteMCPConfig(
        stop_grace_seconds=0.05, **deployment.model_dump(exclude={"profile_id"})
    )
    secrets = MemorySecrets()

    async def initialize() -> None:
        with ProfileOwnership(deployment.state_dir) as ownership:
            store = await RemoteStateStore.initialize(
                deployment,
                secrets,
                max_size_bytes=remote.max_auth_storage_bytes,
                ownership=ownership,
            )
            await store.close()

    asyncio.run(initialize())
    monkeypatch.setattr(SecretStore, "for_remote", Mock(return_value=secrets))
    monkeypatch.setattr(
        RemoteOperatorClient,
        "stop",
        AsyncMock(side_effect=RuntimeError("offline")),
    )
    return settings_for(tmp_path, remote)


def test_absent_remote_never_reads_remote_secrets(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        SecretStore,
        "for_remote",
        Mock(side_effect=AssertionError("unexpected secret read")),
    )
    settings = settings_for(tmp_path, RemoteMCPConfig())
    with quiescence.quiesce_remote_mutation(
        settings=settings, database_path=settings.database.path
    ):
        pass


def test_partial_disabled_deployment_fails_closed(tmp_path: Path) -> None:
    settings = settings_for(
        tmp_path, RemoteMCPConfig(enabled=False, state_dir=tmp_path / "missing")
    )
    with pytest.raises(quiescence.RemoteQuiescenceError):
        with quiescence.quiesce_remote_mutation(
            settings=settings, database_path=settings.database.path
        ):
            pytest.fail("mutation reached")
    assert not (tmp_path / "missing").exists()


def test_offline_validation_holds_exclusive_lock_through_mutation(
    configured: MoneyBinSettings,
) -> None:
    with quiescence.quiesce_remote_mutation(
        settings=configured, database_path=configured.database.path
    ):
        with pytest.raises(ProfileOwnershipError):
            ProfileOwnership(state_directory(configured))
        # A nested service composes with the existing guard instead of stopping twice.
        with quiescence.quiesce_remote_mutation(
            settings=configured, database_path=configured.database.path
        ):
            pass
    with ProfileOwnership(state_directory(configured)):
        pass


def test_stop_acknowledgement_does_not_replace_exclusive_lock(
    configured: MoneyBinSettings, monkeypatch: pytest.MonkeyPatch
) -> None:
    stop = AsyncMock(return_value={"stopping": True})
    monkeypatch.setattr(RemoteOperatorClient, "stop", stop)
    with ProfileOwnership(state_directory(configured)):
        with pytest.raises(quiescence.RemoteQuiescenceError):
            with quiescence.quiesce_remote_mutation(
                settings=configured, database_path=configured.database.path
            ):
                pytest.fail("mutation reached while worker owns profile")
    stop.assert_awaited_once()


def test_database_mismatch_fails_before_stop(
    configured: MoneyBinSettings, monkeypatch: pytest.MonkeyPatch
) -> None:
    stop = AsyncMock()
    monkeypatch.setattr(RemoteOperatorClient, "stop", stop)
    with pytest.raises(quiescence.RemoteQuiescenceError):
        with quiescence.quiesce_remote_mutation(
            settings=configured,
            database_path=configured.database.path.with_name("wrong.duckdb"),
        ):
            pytest.fail("wrong database reached")
    stop.assert_not_awaited()


def test_missing_authority_cannot_be_initialized(
    configured: MoneyBinSettings, monkeypatch: pytest.MonkeyPatch
) -> None:
    missing = state_directory(configured).with_name("missing")
    remote = configured.mcp.remote.model_copy(update={"state_dir": missing})
    settings = configured.model_copy(
        update={"mcp": configured.mcp.model_copy(update={"remote": remote})}
    )
    with pytest.raises(quiescence.RemoteQuiescenceError):
        with quiescence.quiesce_remote_mutation(
            settings=settings, database_path=settings.database.path
        ):
            pytest.fail("unvalidated authority reached")
    assert not missing.exists()


def test_bad_existing_authority_blocks_mutation(configured: MoneyBinSettings) -> None:
    monkey_secret = MemorySecrets()
    from unittest.mock import patch

    with patch.object(SecretStore, "for_remote", return_value=monkey_secret):
        with pytest.raises(quiescence.RemoteQuiescenceError):
            with quiescence.quiesce_remote_mutation(
                settings=configured, database_path=configured.database.path
            ):
                pytest.fail("missing authority keys reached mutation")


@pytest.mark.parametrize("command", ["db_lock", "db_unlock", "db_key_rotate"])
def test_actual_cli_mutations_refuse_busy_remote_before_secrets(
    configured: MoneyBinSettings,
    monkeypatch: pytest.MonkeyPatch,
    command: str,
) -> None:
    import importlib

    from moneybin.crypto_constants import KEY_NAME

    commands = importlib.import_module("moneybin.cli.commands.db")
    financial = MemorySecrets()
    financial.values[KEY_NAME] = "synthetic-retained-key"
    monkeypatch.setattr(quiescence, "get_settings", lambda: configured)
    monkeypatch.setattr("moneybin.config.get_settings", lambda: configured)
    monkeypatch.setattr("moneybin.secrets.SecretStore", lambda: financial)
    configured.database.path.write_bytes(b"synthetic-database")
    with ProfileOwnership(state_directory(configured)):
        with pytest.raises(quiescence.RemoteQuiescenceError):
            if command == "db_key_rotate":
                commands.db_key_rotate(yes=True)
            else:
                getattr(commands, command)()
    assert financial.values[KEY_NAME] == "synthetic-retained-key"
    assert configured.database.path.read_bytes() == b"synthetic-database"


@pytest.mark.parametrize("operation", ["restore", "recover"])
def test_direct_restore_services_refuse_busy_remote_before_database(
    configured: MoneyBinSettings,
    monkeypatch: pytest.MonkeyPatch,
    operation: str,
) -> None:
    from moneybin.services import database_restore_service as service

    monkeypatch.setattr(quiescence, "mutation_settings", Mock(return_value=configured))
    monkeypatch.setattr(
        service,
        "Database",
        Mock(side_effect=AssertionError("financial DB opened before quiescence")),
    )
    source = configured.database.path.with_name("source.duckdb")
    source.write_bytes(b"source-retained")
    configured.database.path.write_bytes(b"destination-retained")
    with ProfileOwnership(state_directory(configured)):
        with pytest.raises(quiescence.RemoteQuiescenceError):
            if operation == "restore":
                service.restore_encrypted_database(
                    source,
                    configured.database.path,
                    secret_store=MemorySecrets(),
                    backup_path=source.with_name("backup.duckdb"),
                )
            else:
                service.recover_restore(configured.database.path)
    assert source.read_bytes() == b"source-retained"
    assert configured.database.path.read_bytes() == b"destination-retained"


def test_profile_delete_refuses_configured_remote_before_credentials_or_data(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import yaml

    from moneybin.services.profile_service import ProfileService

    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    monkeypatch.setattr(
        "moneybin.services.profile_service.get_default_profile", lambda: "other"
    )
    profile = tmp_path / "profiles" / "alpha"
    profile.mkdir(parents=True)
    config = profile / "config.yaml"
    config.write_text(
        yaml.safe_dump({"mcp": {"remote": {"state_dir": str(profile / "remote")}}})
    )
    sentinel = profile / "moneybin.duckdb"
    sentinel.write_bytes(b"retained")
    financial = MemorySecrets()
    monkeypatch.setattr("moneybin.secrets.SecretStore", Mock(return_value=financial))
    with pytest.raises(quiescence.RemoteQuiescenceError):
        ProfileService().delete("alpha")
    assert sentinel.read_bytes() == b"retained"
    assert config.exists()


def test_offline_lock_mutates_key_only_while_ownership_is_held(
    configured: MoneyBinSettings,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import importlib

    from moneybin.crypto_constants import KEY_NAME

    commands = importlib.import_module("moneybin.cli.commands.db")
    financial = MemorySecrets()
    financial.values[KEY_NAME] = "synthetic-retained-key"
    monkeypatch.setattr(quiescence, "get_settings", lambda: configured)

    def delete(name: str) -> None:
        with pytest.raises(ProfileOwnershipError):
            ProfileOwnership(state_directory(configured))
        del financial.values[name]

    monkeypatch.setattr(financial, "delete_key", delete)
    monkeypatch.setattr("moneybin.secrets.SecretStore", lambda: financial)
    commands.db_lock()
    assert KEY_NAME not in financial.values


def test_actual_restore_holds_process_ownership_during_file_mutation(
    configured: MoneyBinSettings,
    monkeypatch: pytest.MonkeyPatch,
    mock_secret_store: MagicMock,
) -> None:
    from moneybin.database import Database
    from moneybin.services import database_restore_service as service

    source = configured.database.path.with_name("source.duckdb")
    for path in (source, configured.database.path):
        with Database(
            path, secret_store=mock_secret_store, read_only=False, no_auto_upgrade=True
        ):
            pass
    monkeypatch.setattr(quiescence, "mutation_settings", Mock(return_value=configured))
    original_copy = service.shutil.copyfileobj
    copies: list[bool] = []

    def copy_while_owned(source: BinaryIO, target: BinaryIO) -> None:
        with pytest.raises(ProfileOwnershipError):
            ProfileOwnership(state_directory(configured))
        copies.append(True)
        original_copy(source, target)

    monkeypatch.setattr(service.shutil, "copyfileobj", copy_while_owned)
    backup = source.with_name("original.duckdb")
    assert (
        service.restore_encrypted_database(
            source,
            configured.database.path,
            secret_store=mock_secret_store,
            backup_path=backup,
        )
        == backup
    )
    assert len(copies) == 2
    assert backup.exists()


async def test_synchronous_guard_works_inside_running_event_loop(
    configured: MoneyBinSettings,
) -> None:
    with quiescence.quiesce_remote_mutation(
        settings=configured, database_path=configured.database.path
    ):
        with pytest.raises(ProfileOwnershipError):
            ProfileOwnership(state_directory(configured))


def test_other_process_ownership_blocks_mutation(configured: MoneyBinSettings) -> None:
    import subprocess  # noqa: S404  # controlled synthetic lock-holder child
    import sys

    script = """import sys
from pathlib import Path
from moneybin.services.remote_access.supervisor import ProfileOwnership
with ProfileOwnership(Path(sys.argv[1])):
    print('owned', flush=True)
    sys.stdin.readline()
"""
    with subprocess.Popen(  # noqa: S603  # fixed synthetic Python child, no shell
        [sys.executable, "-c", script, str(configured.mcp.remote.state_dir)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    ) as child:
        try:
            assert child.stdout is not None
            assert child.stdout.readline().strip() == "owned"
            with pytest.raises(quiescence.RemoteQuiescenceError):
                with quiescence.quiesce_remote_mutation(
                    settings=configured, database_path=configured.database.path
                ):
                    pytest.fail("other process still owns remote profile")
        finally:
            child.communicate("release\n", timeout=5)
    assert child.returncode == 0


def test_mutation_exception_is_preserved_and_ownership_released(
    configured: MoneyBinSettings,
) -> None:
    with pytest.raises(ValueError, match="mutation-specific"):
        with quiescence.quiesce_remote_mutation(
            settings=configured, database_path=configured.database.path
        ):
            raise ValueError("mutation-specific")
    with ProfileOwnership(state_directory(configured)):
        pass


def test_selected_remote_profile_cannot_be_bypassed_by_other_secret_profile(
    configured: MoneyBinSettings,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(quiescence, "get_settings", lambda: configured)
    with pytest.raises(quiescence.RemoteQuiescenceError):
        quiescence.mutation_settings(profile="beta")


def test_default_database_cli_import_does_not_require_remote_extras(
    tmp_path: Path,
) -> None:
    import subprocess  # noqa: S404  # isolated import-only synthetic child
    import sys

    script = """import importlib.abc
import sys
class BlockRemote(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.startswith(('moneybin.mcp.remote.', 'moneybin.services.remote_access.')) and fullname != 'moneybin.services.remote_access.quiescence':
            raise ImportError('optional remote dependency imported: ' + fullname)
sys.meta_path.insert(0, BlockRemote())
from moneybin.cli.commands.db import app, db_lock
from typer.testing import CliRunner
from moneybin.config import MoneyBinSettings, RemoteMCPConfig
from moneybin.services.remote_access import quiescence
from pathlib import Path
settings = MoneyBinSettings(profile='synthetic')
settings = settings.model_copy(update={'mcp': settings.mcp.model_copy(update={'remote': RemoteMCPConfig()})})
quiescence.get_settings = lambda: settings
@quiescence.guard_database_mutation
def mutation():
    return 'local mutation reached'
assert mutation() == 'local mutation reached'
assert CliRunner().invoke(app, ['--help']).exit_code == 0
import moneybin.secrets
class MemorySecrets:
    deleted = False
    def delete_key(self, name):
        self.deleted = True
financial = MemorySecrets()
moneybin.secrets.SecretStore = lambda: financial
db_lock()
assert financial.deleted
"""
    result = subprocess.run(  # noqa: S603  # fixed import-only child, no shell
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert result.returncode == 0, result.stderr


def test_existing_empty_remote_directory_does_not_initialize_authority_or_lock(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    deployment = make_deployment(tmp_path)
    deployment.state_dir.mkdir(mode=0o700)
    remote = RemoteMCPConfig(
        stop_grace_seconds=0.05, **deployment.model_dump(exclude={"profile_id"})
    )
    settings = settings_for(tmp_path, remote)
    monkeypatch.setattr(SecretStore, "for_remote", Mock(return_value=MemorySecrets()))
    with pytest.raises(quiescence.RemoteQuiescenceError):
        with quiescence.quiesce_remote_mutation(
            settings=settings, database_path=settings.database.path
        ):
            pytest.fail("uninitialized authority reached mutation")
    assert list(deployment.state_dir.iterdir()) == []


def test_nested_service_cannot_drop_the_held_deployment(
    configured: MoneyBinSettings,
) -> None:
    unconfigured = configured.model_copy(
        update={"mcp": configured.mcp.model_copy(update={"remote": RemoteMCPConfig()})}
    )
    with quiescence.quiesce_remote_mutation(
        settings=configured, database_path=configured.database.path
    ):
        with pytest.raises(quiescence.RemoteQuiescenceError):
            with quiescence.quiesce_remote_mutation(
                settings=unconfigured, database_path=configured.database.path
            ):
                pytest.fail("nested service dropped held deployment")
