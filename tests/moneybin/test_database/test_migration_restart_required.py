"""A running process refuses migrations that arrived after it started."""

from __future__ import annotations

import json
import subprocess  # noqa: S404  # clean-interpreter import check
import sys
from pathlib import Path
from unittest.mock import MagicMock

import pytest
import typer
from typer.testing import CliRunner

import moneybin.database as db_module
import moneybin.schema as schema_module
from moneybin.cli.commands.accounts import app as accounts_app
from moneybin.cli.commands.db import app as db_app
from moneybin.cli.commands.migrate import app as migrate_app
from moneybin.cli.utils import handle_cli_errors
from moneybin.database import Database, get_database, init_db
from moneybin.errors import classify_user_error
from moneybin.mcp.server import check_schema_at_boot
from moneybin.mcp.tools.accounts import accounts_coarse
from moneybin.mcp.tools.import_tools import import_status_coarse
from moneybin.migrations import MigrationRestartRequiredError, short_hash
from moneybin.orchestration.model_rebuild import rebuild_outdated_models
from moneybin.secrets import SecretNotFoundError
from tests.moneybin.db_helpers import start_with_migrations

_FILENAME = "V900__arrived_later.py"
# What the running code lacks, as in the reported failure.
_NEEDS_NEW_CODE = """
from moneybin.tables import NAME_ONLY_NEWER_CODE_HAS

def migrate(conn):
    conn.execute("CREATE TABLE app.arrived_later (id INTEGER)")
"""
_WORKS = """
def migrate(conn):
    conn.execute("CREATE TABLE app.arrived_later (id INTEGER)")
"""


@pytest.fixture
def ladder(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """An empty migrations directory, as this process found it at startup."""
    directory = tmp_path / "ladder"
    directory.mkdir()
    start_with_migrations(monkeypatch, directory)
    return directory


@pytest.fixture
def settings(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, ladder: Path
) -> MagicMock:
    """Point ``get_database()`` at a database that does not exist yet."""
    store = MagicMock()
    store.get_key.return_value = "migration-restart-test-key"
    mock_settings = MagicMock()
    mock_settings.database.path = tmp_path / "profile" / "restart.duckdb"
    mock_settings.database.no_auto_upgrade = False
    monkeypatch.setattr(db_module, "get_settings", lambda: mock_settings)
    monkeypatch.setattr(db_module, "SecretStore", lambda: store)
    monkeypatch.setattr(
        "moneybin.privacy.log._resolve_privacy_log_dir", lambda: tmp_path / "log"
    )
    return mock_settings


@pytest.fixture
def db_path(settings: MagicMock) -> Path:
    """A current database, opened once by an earlier process."""
    with get_database(read_only=False):
        pass
    db_module._migration_check_done.clear()  # pyright: ignore[reportPrivateUsage]
    return settings.database.path


def _recorded(version: int = 900) -> list[tuple[bool]]:
    with get_database(read_only=True, migrations="skip") as db:
        return db.execute(
            "SELECT success FROM app.schema_migrations WHERE version = ?", [version]
        ).fetchall()


def _record_failure(content: str) -> None:
    with get_database(read_only=False) as db:
        db.execute(
            "INSERT INTO app.schema_migrations "
            "(version, filename, checksum, success, content_hash) "
            "VALUES (900, ?, 'x', FALSE, ?)",
            [_FILENAME, short_hash(content.encode())],
        )
    db_module._migration_check_done.clear()  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize("no_auto_upgrade", [False, True])
@pytest.mark.parametrize("read_only", [False, True])
def test_added_migration_is_refused_before_any_write(
    settings: MagicMock,
    db_path: Path,
    ladder: Path,
    monkeypatch: pytest.MonkeyPatch,
    read_only: bool,
    no_auto_upgrade: bool,
) -> None:
    settings.database.no_auto_upgrade = no_auto_upgrade
    before = db_path.read_bytes()
    init_schemas = MagicMock()
    monkeypatch.setattr(schema_module, "init_schemas", init_schemas)
    (ladder / _FILENAME).write_text(_NEEDS_NEW_CODE)

    with pytest.raises(MigrationRestartRequiredError) as caught:
        get_database(read_only=read_only)

    assert caught.value.migration == _FILENAME
    init_schemas.assert_not_called()
    assert db_path.read_bytes() == before
    assert _recorded() == []


def test_refusal_releases_the_database(db_path: Path, ladder: Path) -> None:
    """A refused open must not block the restarted process."""
    (ladder / _FILENAME).write_text(_WORKS)
    for read_only in (True, False):
        with pytest.raises(MigrationRestartRequiredError):
            get_database(read_only=read_only)
    (ladder / _FILENAME).unlink()
    with get_database(read_only=False, max_wait=0) as db:
        assert db.execute("SELECT 1").fetchone() == (1,)


@pytest.mark.parametrize("read_only", [False, True])
def test_restarted_process_applies_the_migration(
    db_path: Path, ladder: Path, monkeypatch: pytest.MonkeyPatch, read_only: bool
) -> None:
    (ladder / _FILENAME).write_text(_WORKS)
    with pytest.raises(MigrationRestartRequiredError):
        get_database(read_only=read_only)

    start_with_migrations(monkeypatch, ladder)
    with get_database(read_only=read_only) as db:
        assert db.execute("SELECT count(*) FROM app.arrived_later").fetchone() == (0,)
    assert _recorded() == [(True,)]


def test_migration_edited_since_startup_is_refused(
    db_path: Path, ladder: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (ladder / _FILENAME).write_text(_WORKS)
    start_with_migrations(monkeypatch, ladder)
    (ladder / _FILENAME).write_text(_NEEDS_NEW_CODE)
    with pytest.raises(MigrationRestartRequiredError):
        get_database(read_only=False)
    assert _recorded() == []


def test_second_write_open_in_one_process_is_refused(
    settings: MagicMock, ladder: Path
) -> None:
    """A long-running process stops upgrading after its first write open."""
    with get_database(read_only=False):
        pass
    (ladder / _FILENAME).write_text(_WORKS)
    with pytest.raises(MigrationRestartRequiredError):
        get_database(read_only=False)


@pytest.mark.parametrize("read_only", [False, True])
def test_failed_record_still_counts_as_needed(
    db_path: Path, ladder: Path, read_only: bool
) -> None:
    _record_failure(_WORKS)
    (ladder / _FILENAME).write_text(_WORKS)
    with pytest.raises(MigrationRestartRequiredError):
        get_database(read_only=read_only)
    assert _recorded() == [(False,)]


@pytest.mark.parametrize("no_auto_upgrade", [False, True])
def test_missing_database_is_refused_and_not_created(
    settings: MagicMock, ladder: Path, no_auto_upgrade: bool
) -> None:
    settings.database.no_auto_upgrade = no_auto_upgrade
    (ladder / _FILENAME).write_text(_WORKS)
    with pytest.raises(MigrationRestartRequiredError):
        get_database(read_only=False)
    assert not settings.database.path.exists()


def test_empty_database_file_is_refused_and_stays_empty(
    settings: MagicMock, ladder: Path
) -> None:
    path = settings.database.path
    path.parent.mkdir()
    db_module.duckdb.connect().execute(
        f"ATTACH '{path}' AS empty (TYPE DUCKDB, "  # test-owned path
        "ENCRYPTION_KEY 'migration-restart-test-key')"
    ).close()
    (ladder / _FILENAME).write_text(_WORKS)
    with pytest.raises(MigrationRestartRequiredError):
        get_database(read_only=False)
    # Still empty: a process started now sees a database with no history.
    (ladder / _FILENAME).unlink()
    with get_database(read_only=False) as db:
        assert db.execute("SELECT version FROM app.schema_migrations").fetchall() == [
            (82,)
        ]


@pytest.mark.parametrize("passphrase", [None, "a test passphrase"])
def test_refused_init_leaves_no_file_and_no_key(
    tmp_path: Path, ladder: Path, passphrase: str | None
) -> None:
    keys: dict[str, str] = {}

    def get_key(name: str) -> str:
        if name not in keys:
            raise SecretNotFoundError(name)
        return keys[name]

    store = MagicMock()
    store.has_keychain_entry.side_effect = keys.__contains__
    store.get_key.side_effect = get_key
    store.set_key.side_effect = keys.__setitem__
    store.delete_key.side_effect = keys.__delitem__
    (ladder / _FILENAME).write_text(_WORKS)
    path = tmp_path / "new" / "moneybin.duckdb"

    with pytest.raises(MigrationRestartRequiredError):
        init_db(path, secret_store=store, passphrase=passphrase)

    store.set_key.assert_called()
    assert keys == {}
    assert not path.exists()


@pytest.mark.parametrize("read_only", [False, True])
def test_edited_applied_migration_and_unrelated_file_are_not_refused(
    db_path: Path, ladder: Path, monkeypatch: pytest.MonkeyPatch, read_only: bool
) -> None:
    (ladder / _FILENAME).write_text(_WORKS)
    start_with_migrations(monkeypatch, ladder)
    with get_database(read_only=False):
        pass
    db_module._migration_check_done.clear()  # pyright: ignore[reportPrivateUsage]

    (ladder / _FILENAME).write_text(_NEEDS_NEW_CODE)
    (ladder / "notes.py").write_text("unrelated = True")
    with get_database(read_only=read_only) as db:
        assert db.execute("SELECT 1").fetchone() == (1,)


def test_migration_edited_after_the_check_runs_as_checked(
    db_path: Path, ladder: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The bytes compared are the bytes run, even if the file changes between."""
    (ladder / _FILENAME).write_text(_WORKS)
    start_with_migrations(monkeypatch, ladder)
    real_init_schemas = schema_module.init_schemas

    def update_lands_now(conn: db_module.duckdb.DuckDBPyConnection) -> None:
        (ladder / _FILENAME).write_text(_NEEDS_NEW_CODE)
        (ladder / "V901__also_new.sql").write_text("CREATE TABLE app.v901 (i INT);")
        real_init_schemas(conn)

    monkeypatch.setattr(schema_module, "init_schemas", update_lands_now)
    with get_database(read_only=False) as db:
        db.execute("SELECT * FROM app.arrived_later")
    assert _recorded(900) == [(True,)]
    assert _recorded(901) == []


def test_migrate_apply_refuses_a_migration_that_lands_during_its_open(
    db_path: Path, ladder: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The command scans the directory again after the open it was checked on."""
    real_init_schemas = schema_module.init_schemas

    def update_lands_now(conn: db_module.duckdb.DuckDBPyConnection) -> None:
        (ladder / "V901__also_new.py").write_text(_NEEDS_NEW_CODE)
        real_init_schemas(conn)

    monkeypatch.setattr(schema_module, "init_schemas", update_lands_now)
    (ladder / _FILENAME).write_text(_WORKS)
    start_with_migrations(monkeypatch, ladder)

    result = CliRunner().invoke(migrate_app, ["apply"])

    assert result.exit_code == 1
    assert isinstance(result.exception, SystemExit)
    assert "V901__also_new.py" in result.stderr
    _assert_restart_advice(result.output)
    # The open had already applied V900, so the refusal must not deny it.
    assert _recorded(900) == [(True,)]
    assert "nothing was changed" not in result.output.lower()
    assert _recorded(901) == []


def test_db_init_does_not_advise_deleting_a_healthy_database(
    settings: MagicMock, db_path: Path, ladder: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("moneybin.config.get_settings", lambda: settings)
    monkeypatch.setattr("moneybin.secrets.SecretStore", db_module.SecretStore)
    before = db_path.read_bytes()
    (ladder / _FILENAME).write_text(_WORKS)

    result = CliRunner().invoke(db_app, ["init", "--yes"])

    assert result.exit_code == 1
    assert "Delete the file" not in result.output
    _assert_restart_advice(result.stderr)
    assert db_path.read_bytes() == before


async def test_mcp_format_list_reports_restart_instead_of_only_built_ins(
    db_path: Path, ladder: Path
) -> None:
    (ladder / _FILENAME).write_text(_WORKS)
    response = import_status_coarse(sections=["formats"])
    error = (await response).to_dict()["error"]
    assert error["code"] == "infra_restart_required"


def test_refusal_passes_through_the_model_rebuild_hook(
    db_path: Path, ladder: Path
) -> None:
    """Called directly: ``get_database`` would refuse even if the hook swallowed it."""
    (ladder / _FILENAME).write_text(_WORKS)
    with pytest.raises(MigrationRestartRequiredError):
        rebuild_outdated_models()


def _assert_restart_advice(text: str) -> None:
    assert "restart" in text.lower()
    assert "migrate apply" not in text


def test_error_is_classified_with_restart_advice() -> None:
    error = classify_user_error(MigrationRestartRequiredError(_FILENAME))
    assert error is not None
    assert error.code == "infra_restart_required"
    _assert_restart_advice(f"{error.message} {error.hint}")
    assert "restart" in error.message.lower()


def test_cli_reports_restart(db_path: Path, ladder: Path) -> None:
    (ladder / _FILENAME).write_text(_WORKS)
    text = CliRunner().invoke(accounts_app, ["list"])
    assert text.exit_code == 1
    _assert_restart_advice(text.output)

    result = CliRunner().invoke(accounts_app, ["list", "--output", "json"])
    assert result.exit_code == 1
    assert json.loads(result.stdout)["error"]["code"] == "infra_restart_required"
    _assert_restart_advice(result.stdout)


async def test_mcp_tool_reports_restart_after_a_clean_boot(
    db_path: Path, ladder: Path
) -> None:
    check_schema_at_boot()
    (ladder / _FILENAME).write_text(_WORKS)

    error = (await accounts_coarse()).to_dict()["error"]

    assert error["code"] == "infra_restart_required"
    _assert_restart_advice(json.dumps(error))


def test_mcp_boot_reports_restart(
    db_path: Path, ladder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    (ladder / _FILENAME).write_text(_WORKS)
    with pytest.raises(typer.Exit), handle_cli_errors():
        check_schema_at_boot()
    _assert_restart_advice(capsys.readouterr().err)


def test_migrate_status_still_reads_the_database(db_path: Path, ladder: Path) -> None:
    (ladder / _FILENAME).write_text(_WORKS)
    result = CliRunner().invoke(migrate_app, ["status", "--output", "json"])
    assert result.exit_code == 0
    assert json.loads(result.stdout)["pending"] == [
        {"filename": _FILENAME, "file_type": "py"}
    ]


@pytest.mark.parametrize("module", ["moneybin.cli.main", "moneybin.database"])
def test_snapshot_is_taken_when_the_process_starts(module: str) -> None:
    """Every entry point imports one of these before it opens a database."""
    probe = (
        f"import sys, {module}; "
        "print(len(sys.modules['moneybin.migrations']._startup_checksums))"
    )
    result = subprocess.run(  # noqa: S603  # fixed argv, no shell, no user input
        [sys.executable, "-c", probe], capture_output=True, text=True, check=False
    )
    assert result.returncode == 0, result.stderr[-500:]
    assert int(result.stdout) > 0


def test_missing_migrations_directory_gives_an_empty_snapshot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    start_with_migrations(monkeypatch, tmp_path / "absent")
    store = MagicMock()
    store.get_key.return_value = "k"
    Database(tmp_path / "ok.duckdb", read_only=False, secret_store=store).close()
