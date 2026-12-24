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
        assert not models_outdated(db)  # only the seeds, as `profile create` leaves it

        db.execute("CREATE TABLE core.fct_transactions (transaction_id VARCHAR)")
        assert models_outdated(db)  # built before the definitions were recorded

        record_version(db, TRANSFORMS_COMPONENT, sqlmesh_registry.project_fingerprint())
        assert not models_outdated(db)

        record_version(db, TRANSFORMS_COMPONENT, "older")
        assert models_outdated(db)


def _runtime_imports(path: Path, source_root: Path) -> Generator[Path]:
    """Files of the ``moneybin`` modules *path* imports outside TYPE_CHECKING."""
    pending: list[ast.AST] = [ast.parse(path.read_text())]
    while pending:
        node = pending.pop()
        if isinstance(node, ast.If) and "TYPE_CHECKING" in ast.unparse(node.test):
            continue
        pending.extend(ast.iter_child_nodes(node))
        names: list[str] = []
        if isinstance(node, ast.Import):
            names = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            assert node.level == 0, f"{path} uses a relative import"
            names = [f"{node.module}.{alias.name}" for alias in node.names]
            names.append(node.module or "")
        for name in names:
            module = source_root / name.replace(".", "/")
            if name.startswith("moneybin.") and module.with_suffix(".py").exists():
                yield module.with_suffix(".py")


@pytest.mark.unit
def test_fingerprint_covers_the_code_python_models_compute_with() -> None:
    """A model taking values from an unhashed module could change unnoticed.

    Follows imports from the SQLMesh project through every hashed module, so it
    stops one step past them: what those outside modules import is not checked.
    """
    package = Path(sqlmesh_registry.__file__).parent
    # None decides a computed value: metrics, settings, table names, error text.
    exempt = {
        package / name
        for name in (
            "metrics/registry.py",
            "config.py",
            "tables.py",
            "errors.py",
            "error_codes.py",
        )
    }
    dirs = sqlmesh_registry._DEFINITION_DIRS  # pyright: ignore[reportPrivateUsage]
    files = set(sqlmesh_registry._DEFINITION_FILES)  # pyright: ignore[reportPrivateUsage]

    reached: set[Path] = set()
    unhashed: set[str] = set()
    pending = list((package / "sqlmesh").rglob("*.py"))
    while pending:
        path = pending.pop()
        if path in reached or path in exempt:
            continue
        reached.add(path)
        if any(path.is_relative_to(root) for root in dirs):
            pending.extend(_runtime_imports(path, package.parent))
        elif path not in files:
            unhashed.add(path.relative_to(package).as_posix())

    assert not unhashed
    assert files <= reached, "a listed module is no longer used by any model"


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
