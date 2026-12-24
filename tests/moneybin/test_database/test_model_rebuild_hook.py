"""Opening a database brings its models and a failed migration to a known state."""

from __future__ import annotations

import ast
from collections.abc import Generator
from pathlib import Path
from unittest.mock import MagicMock

import pytest

import moneybin.database as db_module
from moneybin import sqlmesh_registry
from moneybin.database import (
    Database,
    MigrationMode,
    SchemaDriftError,
    get_database,
)
from moneybin.errors import classify_user_error
from moneybin.migrations import (
    TRANSFORMS_COMPONENT,
    MigrationError,
    discover_migrations,
    record_version,
    short_hash,
)
from moneybin.orchestration.model_rebuild import models_outdated


@pytest.fixture
def configured_db(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Generator[MagicMock, None, None]:
    db_path = tmp_path / "hook.duckdb"
    store = MagicMock()
    store.get_key.return_value = "model-rebuild-hook-test-key"
    settings = MagicMock()
    settings.database.path = db_path
    settings.database.no_auto_upgrade = False
    monkeypatch.setattr(db_module, "get_settings", lambda: settings)
    monkeypatch.setattr(db_module, "SecretStore", lambda: store)
    with Database(db_path, read_only=False, secret_store=store):
        pass
    yield settings


@pytest.mark.unit
def test_hook_runs_before_the_first_open_only(configured_db: MagicMock) -> None:
    calls: list[int] = []

    def hook() -> None:
        calls.append(1)
        # The real hook opens the same database; that must not call it again.
        with get_database(read_only=False):
            pass

    db_module.register_model_rebuild_hook(hook)
    for read_only in (True, False, True):
        with get_database(read_only=read_only):
            assert calls == [1]


@pytest.mark.unit
def test_failed_rebuild_stops_every_open(configured_db: MagicMock) -> None:
    db_module.register_model_rebuild_hook(
        MagicMock(side_effect=SchemaDriftError("failed"))
    )
    for _ in range(2):
        with pytest.raises(SchemaDriftError):
            get_database(read_only=True)


@pytest.mark.unit
def test_opt_out_of_upgrades_skips_the_rebuild(configured_db: MagicMock) -> None:
    configured_db.database.no_auto_upgrade = True
    hook = MagicMock()
    db_module.register_model_rebuild_hook(hook)
    with get_database(read_only=True):
        pass
    hook.assert_not_called()


@pytest.mark.unit
def test_models_are_outdated_only_when_built_from_other_definitions(
    configured_db: MagicMock,
) -> None:
    with get_database(read_only=False) as db:
        assert not models_outdated(db)  # never built

        db.execute("INSERT INTO sqlmesh._environments (name) VALUES ('prod')")
        assert models_outdated(db)  # built before the definitions were recorded

        record_version(db, TRANSFORMS_COMPONENT, sqlmesh_registry.project_fingerprint())
        assert not models_outdated(db)

        record_version(db, TRANSFORMS_COMPONENT, "older")
        assert models_outdated(db)


@pytest.mark.unit
def test_fingerprint_covers_the_code_python_models_compute_with() -> None:
    """A model importing a package outside the hash could change unnoticed."""
    # Neither decides a computed value: metrics, and the engine's own settings.
    exempt = {"metrics", "config"}
    package = Path(sqlmesh_registry.__file__).parent
    covered = {
        root.name
        for root in sqlmesh_registry._DEFINITION_DIRS  # pyright: ignore[reportPrivateUsage]
    }
    imported: set[str] = set()
    for path in (package / "sqlmesh").rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.ImportFrom) and (node.module or "").startswith(
                "moneybin."
            ):
                imported.add((node.module or "").split(".")[1])
    assert imported
    assert imported <= covered | exempt


def _fail_migration() -> str:
    migration = next(m for m in discover_migrations() if m.version == 83)
    with get_database(read_only=False) as db:
        db.execute(
            "UPDATE app.schema_migrations SET success = FALSE, content_hash = ? "
            "WHERE version = 83",
            [short_hash(migration.content)],
        )
    db_module._migration_check_done.clear()  # pyright: ignore[reportPrivateUsage]
    return migration.filename


@pytest.mark.unit
@pytest.mark.parametrize("read_only", [True, False])
def test_failed_migration_names_itself_and_the_next_step(
    configured_db: MagicMock, read_only: bool
) -> None:
    filename = _fail_migration()
    with pytest.raises(MigrationError) as caught:
        get_database(read_only=read_only)
    error = classify_user_error(caught.value)
    assert error is not None
    assert error.code == "infra_migration_failed"
    assert filename in error.message
    assert "moneybin db migrate apply" in (error.hint or "")


@pytest.mark.unit
def test_failed_migration_can_be_read_and_retried(configured_db: MagicMock) -> None:
    _fail_migration()
    failed = "SELECT count(*) FROM app.schema_migrations WHERE NOT success"

    with get_database(read_only=True, migrations="skip") as db:
        assert db.execute(failed).fetchone() == (1,)

    with get_database(read_only=False, migrations="retry_failed") as db:
        assert db.execute(failed).fetchone() == (0,)
        assert db.execute(
            "SELECT success FROM app.schema_migrations WHERE version = 83"
        ).fetchone() == (True,)


@pytest.mark.unit
@pytest.mark.parametrize("migrations", ["auto", "retry_failed"])
def test_failure_whose_file_is_gone_does_not_suggest_a_retry(
    configured_db: MagicMock, migrations: MigrationMode
) -> None:
    """`db migrate apply` cannot run a file this install does not have."""
    with get_database(read_only=False) as db:
        db.execute(
            "INSERT INTO app.schema_migrations "
            "(version, filename, checksum, success, content_hash) "
            "VALUES (999, 'V999__gone.sql', 'abc', FALSE, 'deadbeefdeadbeef')"
        )
    db_module._migration_check_done.clear()  # pyright: ignore[reportPrivateUsage]

    with pytest.raises(MigrationError) as caught:
        get_database(read_only=False, migrations=migrations)

    error = classify_user_error(caught.value)
    assert error is not None
    assert "V999__gone.sql" in error.message
    assert "migrate apply" not in (error.hint or "")
    assert "newest version" in (error.hint or "")
