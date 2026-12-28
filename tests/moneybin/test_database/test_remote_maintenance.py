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
from moneybin import DISTRIBUTION_NAME
from moneybin.database import (
    Database,
    DatabaseNotInitializedError,
    DatabaseUpgradeRequiredError,
    _load_crypto_extension,  # pyright: ignore[reportPrivateUsage]  # cache-only boundary under test
    get_database,
)
from moneybin.migrations import (
    MigrationRunner,
    UnsupportedDatabaseError,
    load_alpha_baseline,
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


@pytest.fixture
def shipped_incremental(
    configured_db: tuple[Path, MagicMock],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> Path:
    """Ship and apply a real post-baseline migration in the synthetic package."""
    import moneybin.migrations as migrations

    directory = tmp_path / "migrations"
    directory.mkdir()
    migration = directory / "V998__remote_readiness_probe.sql"
    migration.write_text(
        "ALTER TABLE app.user_categories ADD COLUMN remote_probe INTEGER;"
    )
    monkeypatch.setattr(migrations, "_MIGRATIONS_DIR", directory)
    path, store = configured_db
    with Database(
        path, read_only=False, secret_store=store, assume_initialized=True
    ) as db:
        result = MigrationRunner(db).apply_all()
        assert not result.failed
        assert (
            db.execute(
                "SELECT remote_probe FROM app.user_categories LIMIT 0"
            ).fetchall()
            == []
        )
    return migration


@pytest.mark.parametrize("read_only", [True, False])
@pytest.mark.parametrize(
    "damage",
    [
        "version",
        "missing_stamp",
        "missing_migration",
        "failed",
        "checksum",
        "filename",
        "content_hash",
        "legacy",
        "future_failed",
        "stale_package_file",
    ],
)
def test_remote_open_refuses_unready_database_without_repair(
    configured_db: tuple[Path, MagicMock],
    shipped_incremental: Path,
    read_only: bool,
    damage: str,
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
                WHERE version = 998
                """,  # noqa: S608  # TableRef constants; synthetic values
            )
        elif damage == "failed":
            db.execute(
                f"""
                UPDATE {SCHEMA_MIGRATIONS.full_name} SET success = FALSE WHERE version = 998
                """,  # noqa: S608  # TableRef constants; synthetic values
            )
        elif damage == "checksum":
            db.execute(
                f"""
                UPDATE {SCHEMA_MIGRATIONS.full_name} SET checksum = ? WHERE version = 998
                """,  # noqa: S608  # TableRef constants; synthetic values
                ["changed"],
            )
        elif damage in {"filename", "content_hash"}:
            if damage == "filename":
                db.execute(
                    "UPDATE app.schema_migrations SET filename = ? WHERE version = 998",
                    ["V998__different.sql"],
                )
            else:
                db.execute(
                    "UPDATE app.schema_migrations SET content_hash = ? WHERE version = 998",
                    ["changed"],
                )
        elif damage == "legacy":
            db.execute(
                f"""
                ALTER TABLE {SCHEMA_MIGRATIONS.full_name} DROP COLUMN content_hash
                """,
            )
        elif damage == "future_failed":
            db.execute(
                "INSERT INTO app.schema_migrations "
                "(version, filename, checksum, success) VALUES (999, ?, ?, FALSE)",
                ["V999__unshipped.sql", "synthetic"],
            )
        else:
            shipped_incremental.write_text(
                "ALTER TABLE app.user_categories ADD COLUMN different_probe INTEGER;"
            )
    before = path.read_bytes()

    with publication_authority_scope(nullcontext):
        with pytest.raises(DatabaseUpgradeRequiredError, match="local"):
            with get_database(read_only=read_only):
                pytest.fail("Unready remote database was served")

    assert path.read_bytes() == before


@pytest.mark.parametrize("read_only", [True, False])
@pytest.mark.parametrize(
    "history",
    [
        "fresh",
        "ladder",
        "retired",
        "historical_drift",
        "stamp_drift",
        "unknown_success",
    ],
)
def test_remote_accepts_supported_baseline_with_current_incrementals(
    configured_db: tuple[Path, MagicMock], read_only: bool, history: str
) -> None:
    """Historical warning-only drift cannot become a remote support-policy refusal."""
    path, store = configured_db
    baseline = load_alpha_baseline()
    with Database(
        path, read_only=False, secret_store=store, assume_initialized=True
    ) as db:
        if history in {"ladder", "retired", "historical_drift"}:
            db.execute("DELETE FROM app.schema_migrations WHERE version <= 82")
            db.executemany(
                "INSERT INTO app.schema_migrations (version, filename, checksum) "
                "VALUES (?, ?, ?)",
                [
                    [version, filename, checksum]
                    for version, (filename, checksum) in baseline.absorbed.items()
                ],
            )
        if history == "retired":
            db.execute(
                "INSERT INTO app.schema_migrations (version, filename, checksum) "
                "VALUES (71, ?, 'historical')",
                [baseline.retired[71]],
            )
        elif history == "historical_drift":
            db.execute(
                "UPDATE app.schema_migrations SET checksum = 'edited', "
                "content_hash = 'historical' WHERE version = 40"
            )
        elif history == "stamp_drift":
            db.execute(
                "UPDATE app.schema_migrations SET checksum = 'edited', "
                "content_hash = 'historical' WHERE version = 82"
            )
        elif history == "unknown_success":
            db.execute(
                "INSERT INTO app.schema_migrations (version, filename, checksum) "
                "VALUES (999, 'V999__unshipped.sql', 'historical')"
            )
    before = path.read_bytes()
    with publication_authority_scope(nullcontext):
        with get_database(read_only=read_only) as db:
            assert db.execute("SELECT 1").fetchone() == (1,)
    assert path.read_bytes() == before


@pytest.mark.parametrize("read_only", [True, False])
@pytest.mark.parametrize("damage", ["missing", "failed", "filename"])
def test_remote_refuses_unsupported_baseline_without_repair(
    configured_db: tuple[Path, MagicMock],
    monkeypatch: pytest.MonkeyPatch,
    read_only: bool,
    damage: str,
) -> None:
    path, store = configured_db
    with Database(
        path, read_only=False, secret_store=store, assume_initialized=True
    ) as db:
        if damage == "missing":
            db.execute("DELETE FROM app.schema_migrations WHERE version <= 82")
        elif damage == "failed":
            db.execute("UPDATE app.schema_migrations SET success = FALSE")
        else:
            db.execute("UPDATE app.schema_migrations SET filename = 'unknown.sql'")

    def forbidden(*_args: object, **_kwargs: object) -> None:
        pytest.fail("Unsupported history reached readiness or initialization")

    monkeypatch.setattr(Database, "_check_remote_readiness", forbidden)
    monkeypatch.setattr("moneybin.schema.init_schemas", forbidden)
    before = path.read_bytes()
    with publication_authority_scope(nullcontext):
        with pytest.raises(UnsupportedDatabaseError, match="Nothing was changed"):
            with get_database(read_only=read_only):
                pytest.fail("Unsupported baseline was served")
    assert path.read_bytes() == before


@pytest.mark.parametrize("read_only", [True, False])
def test_local_open_preserves_main_baseline_guard_order(
    configured_db: tuple[Path, MagicMock],
    monkeypatch: pytest.MonkeyPatch,
    read_only: bool,
) -> None:
    """The remote alignment cannot move or duplicate main's local baseline guard."""
    import moneybin.schema as schema

    path, store = configured_db
    checked: list[str] = []
    check_temporal = Database._check_temporal_contract  # pyright: ignore[reportPrivateUsage]  # observe the real guard ordering
    check_baseline = Database._check_baseline_support  # pyright: ignore[reportPrivateUsage]  # observe the real guard ordering
    init_schemas = schema.init_schemas

    def temporal(db: Database, *, allow_empty: bool) -> str:
        checked.append("utc")
        return check_temporal(db, allow_empty=allow_empty)

    def baseline(db: Database) -> None:
        checked.append("baseline")
        check_baseline(db)

    def initialize(conn: duckdb.DuckDBPyConnection) -> None:
        checked.append("init")
        init_schemas(conn)

    monkeypatch.setattr(Database, "_check_temporal_contract", temporal)
    monkeypatch.setattr(Database, "_check_baseline_support", baseline)
    monkeypatch.setattr(schema, "init_schemas", initialize)
    with Database(
        path, read_only=read_only, secret_store=store, no_auto_upgrade=True
    ) as db:
        assert db.execute("SELECT 1").fetchone() == (1,)
    assert checked == (
        ["utc", "baseline"] if read_only else ["utc", "baseline", "init"]
    )


@pytest.mark.parametrize("read_only", [True, False])
def test_remote_version_lookup_uses_installed_distribution_and_stored_component(
    configured_db: tuple[Path, MagicMock],
    monkeypatch: pytest.MonkeyPatch,
    read_only: bool,
) -> None:
    """Distribution renaming must not rename the durable moneybin component key."""
    installed = db_module.importlib.metadata.version(DISTRIBUTION_NAME)

    def installed_version(distribution: str) -> str:
        return installed if distribution == DISTRIBUTION_NAME else "wrong-distribution"

    monkeypatch.setattr(db_module.importlib.metadata, "version", installed_version)
    path, _store = configured_db
    before = path.read_bytes()
    with publication_authority_scope(nullcontext):
        with get_database(read_only=read_only) as db:
            assert db.execute(
                "SELECT version FROM app.versions WHERE component = 'moneybin'"
            ).fetchone() == (installed,)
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
@pytest.mark.parametrize("direct", [True, False])
def test_remote_current_open_skips_all_maintenance(
    configured_db: tuple[Path, MagicMock],
    monkeypatch: pytest.MonkeyPatch,
    read_only: bool,
    direct: bool,
) -> None:
    """Current remote opens never enter startup routines with write side effects."""
    import moneybin.migrations as migrations
    import moneybin.schema as schema
    import moneybin.seeds as seeds

    def forbidden(*_args: object, **_kwargs: object) -> None:
        pytest.fail("Remote request entered local database maintenance")

    checked: list[str] = []
    check_temporal = Database._check_temporal_contract  # pyright: ignore[reportPrivateUsage]  # observe the real guard ordering
    check_baseline = Database._check_baseline_support  # pyright: ignore[reportPrivateUsage]  # observe the real guard ordering

    def temporal(db: Database, *, allow_empty: bool) -> str:
        checked.append("utc")
        return check_temporal(db, allow_empty=allow_empty)

    def baseline(db: Database) -> None:
        checked.append("baseline")
        check_baseline(db)

    monkeypatch.setattr(Database, "_check_temporal_contract", temporal)
    monkeypatch.setattr(Database, "_check_baseline_support", baseline)
    monkeypatch.setattr(schema, "init_schemas", forbidden)
    monkeypatch.setattr(migrations.MigrationRunner, "pending", forbidden)
    monkeypatch.setattr(migrations.MigrationRunner, "check_stuck", forbidden)
    monkeypatch.setattr(migrations.MigrationRunner, "_record_migration", forbidden)
    monkeypatch.setattr(db_module, "_read_only_ladder_is_behind", forbidden)
    monkeypatch.setattr(db_module, "_run_model_rebuild_hook", forbidden)
    monkeypatch.setattr(db_module, "_upgrade_then_reopen_read_only", forbidden)
    monkeypatch.setattr(Database, "migrate_sqlmesh_state", forbidden)
    monkeypatch.setattr(seeds, "refresh_views", forbidden)
    monkeypatch.setattr(Path, "mkdir", forbidden)
    path, store = configured_db
    before = path.read_bytes()
    with publication_authority_scope(nullcontext):
        opened = (
            Database(
                path,
                read_only=read_only,
                secret_store=store,
                assume_initialized=not read_only,
            )
            if direct
            else get_database(read_only=read_only)
        )
        with opened as db:
            assert db.execute("SELECT 1").fetchone() == (1,)
    assert checked == ["utc", "baseline"]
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

    monkeypatch.setattr(migrations, "_BASELINE_MANIFEST", path.parent / "missing.json")
    migrations.load_alpha_baseline.cache_clear()
    before = path.read_bytes()
    try:
        with publication_authority_scope(nullcontext):
            with pytest.raises(DatabaseUpgradeRequiredError, match="local"):
                with get_database(read_only=read_only):
                    pass
    finally:
        migrations.load_alpha_baseline.cache_clear()
    assert path.read_bytes() == before


@pytest.mark.parametrize("read_only", [True, False])
def test_local_missing_baseline_asset_preserves_main_error(
    configured_db: tuple[Path, MagicMock],
    monkeypatch: pytest.MonkeyPatch,
    read_only: bool,
) -> None:
    """Remote error translation must not change main's local installation error."""
    import moneybin.migrations as migrations

    path, store = configured_db
    monkeypatch.setattr(migrations, "_BASELINE_MANIFEST", path.parent / "missing.json")
    migrations.load_alpha_baseline.cache_clear()
    before = path.read_bytes()
    try:
        with pytest.raises(FileNotFoundError):
            with Database(path, read_only=read_only, secret_store=store):
                pytest.fail("Missing baseline asset was served locally")
    finally:
        migrations.load_alpha_baseline.cache_clear()
    assert path.read_bytes() == before


@pytest.mark.parametrize("assume_initialized", [True, False])
def test_remote_missing_parent_never_created(
    configured_db: tuple[Path, MagicMock], assume_initialized: bool
) -> None:
    path, store = configured_db
    absent_parent = path.parent / "absent-profile"
    absent_path = absent_parent / "missing.duckdb"
    with publication_authority_scope(nullcontext):
        with pytest.raises(DatabaseNotInitializedError):
            Database(
                absent_path,
                read_only=False,
                secret_store=store,
                assume_initialized=assume_initialized,
            )
    assert not absent_parent.exists()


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
