"""Tests for schema initialization and inline-comment application."""

import importlib
import inspect
import os
import pkgutil
from pathlib import Path
from typing import cast
from unittest.mock import MagicMock, patch

import moneybin.extractors as extractors
import moneybin.schema as schema
from moneybin.database import Database
from moneybin.extractors._protocol import Provider


def test_comment_plan_cache_matches_uncached_derivation(tmp_path: Path) -> None:
    """A cached schema plan must preserve every derived catalog comment."""
    sql_path = tmp_path / "comments.sql"
    sql_path.write_text(
        """
        /* Account settings. */
        CREATE TABLE app.account_settings (
            account_id TEXT, -- Canonical account identifier.
            display_name TEXT -- User-facing account name.
        );
        """
    )
    schema._COMMENT_PLAN_CACHE.clear()  # pyright: ignore[reportPrivateUsage]  # cache internals under test

    uncached = schema._derive_comment_plan(  # pyright: ignore[reportPrivateUsage]  # derivation baseline under test
        sql_path.read_text()
    )
    with patch.object(schema.sqlglot, "parse", wraps=schema.sqlglot.parse) as parse:
        first_cached = schema._comment_plan(sql_path)  # pyright: ignore[reportPrivateUsage]  # cache behavior under test
        second_cached = schema._comment_plan(sql_path)  # pyright: ignore[reportPrivateUsage]  # cache behavior under test

    assert first_cached == uncached
    assert second_cached == uncached
    assert parse.call_count == 1


def test_comment_plan_cache_reparses_when_schema_file_changes(tmp_path: Path) -> None:
    """A changed schema file must not reuse its prior comment plan."""
    sql_path = tmp_path / "comments.sql"
    sql_path.write_text(
        "CREATE TABLE app.first_table (\n  id TEXT -- First identifier.\n);\n"
    )
    schema._COMMENT_PLAN_CACHE.clear()  # pyright: ignore[reportPrivateUsage]  # cache internals under test

    first = schema._comment_plan(sql_path)  # pyright: ignore[reportPrivateUsage]  # cache invalidation under test
    sql_path.write_text(
        "CREATE TABLE app.second_table (\n  id TEXT -- Second identifier.\n);\n"
    )
    sql_path.touch()
    second = schema._comment_plan(sql_path)  # pyright: ignore[reportPrivateUsage]  # cache invalidation under test

    assert first != second
    assert second[0].table_name == "second_table"


def test_comment_plan_cache_reparses_when_content_changes_with_same_mtime(
    tmp_path: Path,
) -> None:
    """Metadata-preserving schema replacement must not retain stale comments."""
    sql_path = tmp_path / "comments.sql"
    sql_path.write_text("CREATE TABLE app.first_table (\n  id TEXT\n);\n")
    schema._COMMENT_PLAN_CACHE.clear()  # pyright: ignore[reportPrivateUsage]  # cache internals under test
    first = schema._comment_plan(sql_path)  # pyright: ignore[reportPrivateUsage]  # cache invalidation under test
    stat = sql_path.stat()
    sql_path.write_text("CREATE TABLE app.second_table (\n  id TEXT\n);\n")
    os.utime(sql_path, ns=(stat.st_atime_ns, stat.st_mtime_ns))

    second = schema._comment_plan(sql_path)  # pyright: ignore[reportPrivateUsage]  # cache invalidation under test

    assert first != second
    assert second[0].table_name == "second_table"


def test_reopen_reuses_schema_comment_plans(
    tmp_path: Path, mock_secret_store: MagicMock
) -> None:
    """Writable opens apply comments from shipped plans without parsing schema DDL."""
    db_path = tmp_path / "moneybin.duckdb"
    schema._COMMENT_PLAN_CACHE.clear()  # pyright: ignore[reportPrivateUsage]  # cache internals under test

    with patch.object(
        schema,
        "_derive_comment_plan",
        wraps=schema._derive_comment_plan,  # pyright: ignore[reportPrivateUsage]  # isolate comment parsing from the independently cached UTC inventory
    ) as derive:
        db = Database(
            db_path,
            secret_store=mock_secret_store,
            no_auto_upgrade=True,
            read_only=False,
        )
        db.close()
        # Shipped plans cover every core DDL file, so a fresh open parses none.
        first_open_count = derive.call_count
        assert first_open_count == 0
        db = Database(
            db_path,
            secret_store=mock_secret_store,
            no_auto_upgrade=True,
            read_only=False,
        )
        db.close()

    assert derive.call_count == first_open_count


def _provider_classes_by_schema_dir() -> dict[Path, type[Provider]]:
    """Map each ``schema/`` dir to the class implementing ``schema_files()`` for it.

    Discovered by walking ``moneybin.extractors`` rather than listed, so a new
    provider is covered without anyone remembering to add it here.
    """
    by_dir: dict[Path, type[Provider]] = {}
    for info in pkgutil.walk_packages(extractors.__path__, f"{extractors.__name__}."):
        module = importlib.import_module(info.name)
        for _, cls in inspect.getmembers(module, inspect.isclass):
            if cls.__module__ != module.__name__ or cls is Provider:
                continue
            if not callable(getattr(cls, "schema_files", None)):
                continue
            schema_dir = Path(inspect.getfile(cls)).resolve().parent / "schema"
            assert schema_dir not in by_dir, (
                f"{cls.__name__} and {by_dir[schema_dir].__name__} share {schema_dir}"
            )
            by_dir[schema_dir] = cast(type[Provider], cls)
    return by_dir


def test_provider_schema_dirs_match_discovered_providers() -> None:
    """The hand-listed provider dirs are exactly the providers that exist.

    ``schema.py`` lists the directories instead of importing the providers, so
    nothing but this test notices a provider whose DDL is never executed.
    """
    listed = {p.resolve() for p in schema._PROVIDER_SCHEMA_DIRS}  # pyright: ignore[reportPrivateUsage]  # hand-maintained list under test
    extractors_dir = schema._EXTRACTORS_DIR.resolve()  # pyright: ignore[reportPrivateUsage]  # discovery root under test
    on_disk = {p for p in extractors_dir.glob("*/schema") if p.is_dir()}

    assert set(_provider_classes_by_schema_dir()) == listed
    assert on_disk == listed


def test_provider_schema_files_match_schema_discovery() -> None:
    """Each provider claims exactly the DDL ``schema.py`` executes from its dir.

    The two sides glob independently (``raw_<name>_*.sql`` vs ``raw_*.sql``).
    A file only ``schema.py`` matches becomes a table no provider owns; a file
    only the provider matches is a table that is never created.
    """
    executed = [p.resolve() for p in schema._all_schema_files()]  # pyright: ignore[reportPrivateUsage]  # source list under test
    by_dir = _provider_classes_by_schema_dir()
    assert by_dir

    for schema_dir, cls in by_dir.items():
        # schema_files() reads only the package location, so skip __init__
        # and its per-provider Database argument.
        claimed = {p.resolve() for p in cls.__new__(cls).schema_files()}
        created = {p for p in executed if p.parent == schema_dir}

        assert claimed, f"{cls.__name__}.schema_files() returned nothing"
        assert claimed == created, (
            f"{cls.__name__}: only in schema_files() "
            f"{sorted(p.name for p in claimed - created)}; only in schema.py "
            f"{sorted(p.name for p in created - claimed)}"
        )
