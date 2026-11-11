"""Remote request opens cannot initialize or maintain the warehouse."""

from __future__ import annotations

import shutil
import sys
from contextlib import nullcontext
from pathlib import Path
from unittest.mock import MagicMock

import duckdb
import pytest

import moneybin.database as db_module
from moneybin.database import (
    Database,
    DatabaseNotInitializedError,
    DatabaseUpgradeRequiredError,
    _load_crypto_extension,  # pyright: ignore[reportPrivateUsage]  # cache-only boundary under test
    get_database,
)
from moneybin.services.request_lifetime import publication_authority_scope
from moneybin.tables import SCHEMA_MIGRATIONS, VERSIONS


@pytest.fixture(scope="module")
def current_template(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Build a real migrated encrypted synthetic database once, locally."""
    path = tmp_path_factory.mktemp("remote-maintenance") / "template.duckdb"
    store = MagicMock()
    store.get_key.return_value = "synthetic-remote-maintenance-key"
    with Database(path, read_only=False, secret_store=store, no_auto_upgrade=False):
        pass
    return path


@pytest.fixture
def configured_db(
    tmp_path: Path, current_template: Path, monkeypatch: pytest.MonkeyPatch
) -> tuple[Path, MagicMock]:
    path = tmp_path / "remote.duckdb"
    shutil.copy2(current_template, path)
    store = MagicMock()
    store.get_key.return_value = "synthetic-remote-maintenance-key"
    settings = MagicMock()
    settings.database.path = path
    settings.database.no_auto_upgrade = False
    monkeypatch.setattr(db_module, "get_settings", lambda: settings)
    monkeypatch.setattr(db_module, "SecretStore", lambda: store)
    monkeypatch.setattr(db_module, "_cached_encryption_key", None)
    monkeypatch.setattr(db_module, "_migration_check_done", set[Path]())
    return path, store


@pytest.mark.parametrize("read_only", [True, False])
@pytest.mark.parametrize(
    "damage",
    ["version", "missing_stamp", "missing_migration", "failed", "checksum", "legacy"],
)
def test_remote_open_refuses_unready_database_without_repair(
    configured_db: tuple[Path, MagicMock], read_only: bool, damage: str
) -> None:
    """A remote open must refuse each readiness defect without changing bytes."""
    path, store = configured_db
    with Database(
        path, read_only=False, secret_store=store, assume_initialized=True
    ) as db:
        if damage == "version":
            db.execute(
                f"""
                UPDATE {VERSIONS.full_name} SET version = ? WHERE component = 'moneybin'
                """,  # noqa: S608  # TableRef constants; synthetic values
                ["0.0.1"],
            )
        elif damage == "missing_stamp":
            db.execute(
                f"""
                DELETE FROM {VERSIONS.full_name} WHERE component = 'moneybin'
                """,  # noqa: S608  # TableRef constants; synthetic values
            )
        elif damage == "missing_migration":
            db.execute(
                f"""
                DELETE FROM {SCHEMA_MIGRATIONS.full_name}
                WHERE version = (SELECT MAX(version) FROM {SCHEMA_MIGRATIONS.full_name})
                """,  # noqa: S608  # TableRef constants; synthetic values
            )
        elif damage == "failed":
            db.execute(
                f"""
                UPDATE {SCHEMA_MIGRATIONS.full_name} SET success = FALSE
                """,  # noqa: S608  # TableRef constants; synthetic values
            )
        elif damage == "checksum":
            db.execute(
                f"""
                UPDATE {SCHEMA_MIGRATIONS.full_name} SET checksum = ?
                """,  # noqa: S608  # TableRef constants; synthetic values
                ["changed"],
            )
        else:
            db.execute(
                f"""
                ALTER TABLE {SCHEMA_MIGRATIONS.full_name} DROP COLUMN content_hash
                """,
            )
    before = path.read_bytes()

    with publication_authority_scope(nullcontext):
        with pytest.raises(DatabaseUpgradeRequiredError, match="local"):
            with get_database(read_only=read_only):
                pytest.fail("Unready remote database was served")

    assert path.read_bytes() == before


@pytest.mark.parametrize("read_only", [True, False])
@pytest.mark.parametrize("direct", [True, False])
def test_remote_missing_database_stays_missing(
    configured_db: tuple[Path, MagicMock], read_only: bool, direct: bool
) -> None:
    path, store = configured_db
    path.unlink()
    with publication_authority_scope(nullcontext):
        with pytest.raises(DatabaseNotInitializedError):
            if direct:
                Database(path, read_only=read_only, secret_store=store)
            else:
                get_database(read_only=read_only)
    assert not path.exists()


@pytest.mark.parametrize("read_only", [True, False])
def test_remote_current_open_skips_all_maintenance(
    configured_db: tuple[Path, MagicMock],
    monkeypatch: pytest.MonkeyPatch,
    read_only: bool,
) -> None:
    """Current remote opens never enter startup routines with write side effects."""
    import moneybin.migrations as migrations
    import moneybin.schema as schema
    import moneybin.seeds as seeds

    def forbidden(*_args: object, **_kwargs: object) -> None:
        pytest.fail("Remote request entered local database maintenance")

    monkeypatch.setattr(schema, "init_schemas", forbidden)
    monkeypatch.setattr(migrations.MigrationRunner, "pending", forbidden)
    monkeypatch.setattr(Database, "migrate_sqlmesh_state", forbidden)
    monkeypatch.setattr(seeds, "refresh_views", forbidden)
    path, _store = configured_db
    before = path.read_bytes()
    with publication_authority_scope(nullcontext):
        with get_database(read_only=read_only) as db:
            assert db.execute("SELECT 1").fetchone() == (1,)
    assert path.read_bytes() == before


def test_remote_writer_loads_cached_crypto_without_installing() -> None:
    conn = MagicMock()
    with publication_authority_scope(nullcontext):
        _load_crypto_extension(conn)
    assert [call.args[0] for call in conn.execute.call_args_list] == ["LOAD httpfs"]


def test_remote_missing_crypto_refuses_without_installing() -> None:
    conn = MagicMock()
    conn.execute.side_effect = duckdb.IOException("synthetic cache miss")
    with publication_authority_scope(nullcontext):
        with pytest.raises(DatabaseUpgradeRequiredError, match="local"):
            _load_crypto_extension(conn)
    assert [call.args[0] for call in conn.execute.call_args_list] == ["LOAD httpfs"]


def test_remote_prepared_writer_preserves_audited_category_mutations(
    configured_db: tuple[Path, MagicMock],
) -> None:
    """Refusing maintenance must still allow an admitted audited domain write."""
    from moneybin.repositories.user_categories_repo import UserCategoriesRepo
    from moneybin.tables import AUDIT_LOG, USER_CATEGORIES

    with publication_authority_scope(nullcontext):
        with get_database(read_only=False) as db:
            event = UserCategoriesRepo(db).insert(
                category="Synthetic remote category", actor="remote-test"
            )
            category_id = event.target_id

    with get_database(read_only=True) as db:
        assert db.execute(
            f"""
                SELECT category FROM {USER_CATEGORIES.full_name} WHERE category_id = ?
                """,  # noqa: S608  # TableRef constants; synthetic values
            [category_id],
        ).fetchone() == ("Synthetic remote category",)
        assert db.execute(
            f"""
                SELECT action, actor FROM {AUDIT_LOG.full_name} WHERE target_id = ?
                """,  # noqa: S608  # TableRef constants; synthetic values
            [category_id],
        ).fetchall() == [("user_category.insert", "remote-test")]


def test_remote_assume_initialized_cannot_bypass_readiness(
    configured_db: tuple[Path, MagicMock],
) -> None:
    path, store = configured_db
    with Database(
        path, read_only=False, secret_store=store, assume_initialized=True
    ) as db:
        db.execute(
            f"""
                DELETE FROM {VERSIONS.full_name} WHERE component = 'moneybin'
                """,  # noqa: S608  # TableRef constants; synthetic values
        )
    before = path.read_bytes()
    with publication_authority_scope(nullcontext):
        with pytest.raises(DatabaseUpgradeRequiredError, match="local"):
            Database(path, read_only=False, secret_store=store, assume_initialized=True)
    assert path.read_bytes() == before


@pytest.mark.parametrize("read_only", [True, False])
def test_remote_missing_migration_assets_refuse_without_writes(
    configured_db: tuple[Path, MagicMock],
    monkeypatch: pytest.MonkeyPatch,
    read_only: bool,
) -> None:
    """An incomplete installation cannot certify a remote database as current."""
    import moneybin.migrations as migrations

    path, _store = configured_db

    def missing_assets() -> list[migrations.Migration]:
        return []

    monkeypatch.setattr(migrations, "discover_migrations", missing_assets)
    before = path.read_bytes()
    with publication_authority_scope(nullcontext):
        with pytest.raises(DatabaseUpgradeRequiredError, match="local"):
            with get_database(read_only=read_only):
                pass
    assert path.read_bytes() == before


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX permission warning")
def test_remote_existing_writer_checks_database_permissions(
    configured_db: tuple[Path, MagicMock], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The remote startup shortcut preserves the existing local file warning."""
    path, _store = configured_db
    checked_paths: list[Path] = []

    def check_permissions(_self: Database, db_path: Path) -> None:
        checked_paths.append(db_path)

    monkeypatch.setattr(Database, "_check_permissions", check_permissions)
    with publication_authority_scope(nullcontext):
        with get_database(read_only=False):
            pass
    assert checked_paths == [path]
