"""Tests for Database class — centralized encrypted connection management."""

import sys
from collections.abc import Generator
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import duckdb
import pytest
from pytest_mock import MockerFixture

from moneybin.database import (
    SQLMESH_ROOT,
    Database,
    DatabaseKeyError,
    DatabaseLockError,
    DatabaseNotInitializedError,
    get_database,
)


@pytest.fixture()
def db_dir(tmp_path: Path) -> Path:
    """Provide a temporary directory for test databases."""
    d = tmp_path / "data" / "test"
    d.mkdir(parents=True)
    return d


@pytest.fixture()
def encryption_key() -> str:
    """Provide a test encryption key string."""
    return "test-encryption-key-256bit-placeholder"


@pytest.fixture()
def mock_secret_store(encryption_key: str) -> MagicMock:
    """Mock SecretStore that returns a test encryption key."""
    store = MagicMock()
    store.get_key.return_value = encryption_key
    return store


class TestBuildAttachSql:
    """build_attach_sql() — ATTACH statement construction."""

    def test_default_has_no_read_only(self) -> None:
        from moneybin.database import build_attach_sql

        sql = build_attach_sql(Path("/tmp/db.duckdb"), "key123")  # noqa: S108  # hardcoded path for SQL string test, not an actual file
        assert "READ_ONLY" not in sql

    def test_read_only_true_appends_flag(self) -> None:
        from moneybin.database import build_attach_sql

        sql = build_attach_sql(Path("/tmp/db.duckdb"), "key123", read_only=True)  # noqa: S108  # hardcoded path for SQL string test, not an actual file
        assert "READ_ONLY" in sql
        # Verify it's inside the options parens, after ENCRYPTION_KEY
        assert "(TYPE DUCKDB, ENCRYPTION_KEY 'key123', READ_ONLY)" in sql


class TestNewExceptions:
    """New exception classes introduced for writer coordination."""

    def test_database_lock_error_is_exception(self) -> None:
        from moneybin.database import DatabaseLockError

        err = DatabaseLockError("lock held")
        assert isinstance(err, Exception)
        assert str(err) == "lock held"

    def test_database_not_initialized_error_is_exception(self) -> None:
        from moneybin.database import DatabaseNotInitializedError

        err = DatabaseNotInitializedError("db missing")
        assert isinstance(err, Exception)
        assert str(err) == "db missing"


class TestDatabaseInit:
    """Database initialization and encrypted attachment."""

    def test_explicit_secret_store_overrides_cached_key(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An explicit secret_store wins over a stale process key cache.

        The process caches the encryption key to skip repeat keyring lookups,
        but that cache must never override a key a caller passes explicitly:
        a key cached in one context would otherwise corrupt an encrypted DB
        opened with a different explicit key in another (the cross-category
        ``_db_template`` test contamination this guards against).
        """
        import moneybin.database as db_module

        store = MagicMock()
        store.get_key.return_value = "explicit-store-key-aaaaaaaaaaaaaaaa"
        db_path = tmp_path / "explicit.duckdb"

        # Create the encrypted DB with the explicit store's key.
        Database(
            db_path, secret_store=store, no_auto_upgrade=True, read_only=False
        ).close()

        # Simulate a different key cached by a prior open in this process.
        # monkeypatch restores the prior value on teardown — no module-state leak.
        monkeypatch.setattr(
            db_module, "_cached_encryption_key", "leaked-from-another-context-bbbbbb"
        )

        # Reopening with the SAME explicit store must succeed — honoring the
        # store, not the leaked cache. (Wrong key -> InvalidInputException.)
        Database(
            db_path,
            secret_store=store,
            no_auto_upgrade=True,
            assume_initialized=True,
            read_only=False,
        ).close()

        # Both opens consulted the explicit store, never the leaked cache.
        assert store.get_key.call_count == 2

    def test_creates_encrypted_database(
        self, db_dir: Path, mock_secret_store: MagicMock, encryption_key: str
    ) -> None:
        """New database file is created and encrypted."""
        db_path = db_dir / "moneybin.duckdb"
        db = Database(
            db_path,
            secret_store=mock_secret_store,
            no_auto_upgrade=True,
            read_only=False,
        )
        try:
            assert db_path.exists()
            mock_secret_store.get_key.assert_called_once_with(
                "DATABASE__ENCRYPTION_KEY"
            )
        finally:
            db.close()

    def test_sets_file_permissions_0600(
        self, db_dir: Path, mock_secret_store: MagicMock
    ) -> None:
        """Database file is created with owner-only permissions."""
        if sys.platform == "win32":
            pytest.skip("File permissions not enforced on Windows")
        db_path = db_dir / "moneybin.duckdb"
        db = Database(
            db_path,
            secret_store=mock_secret_store,
            no_auto_upgrade=True,
            read_only=False,
        )
        try:
            mode = db_path.stat().st_mode & 0o777
            assert mode == 0o600
        finally:
            db.close()

    def test_encrypted_file_unreadable_without_key(
        self, db_dir: Path, mock_secret_store: MagicMock
    ) -> None:
        """Database file cannot be opened without the encryption key."""
        db_path = db_dir / "moneybin.duckdb"
        db = Database(
            db_path,
            secret_store=mock_secret_store,
            no_auto_upgrade=True,
            read_only=False,
        )
        db.execute("CREATE TABLE test_data (id INTEGER, name VARCHAR)")
        db.execute("INSERT INTO test_data VALUES (1, 'Alice')")
        db.close()

        # Try to open without key — should fail.
        # DuckDB raises CatalogException when opening an encrypted file without a key.
        with pytest.raises(duckdb.CatalogException):
            bad_conn = duckdb.connect(str(db_path))
            bad_conn.execute("SELECT * FROM test_data")

    def test_runs_init_schemas(
        self, db_dir: Path, mock_secret_store: MagicMock
    ) -> None:
        """Schema initialization runs on first open."""
        db_path = db_dir / "moneybin.duckdb"
        db = Database(
            db_path,
            secret_store=mock_secret_store,
            no_auto_upgrade=True,
            read_only=False,
        )
        try:
            # init_schemas creates the raw, core, and app schemas
            result = db.execute(
                "SELECT schema_name FROM information_schema.schemata "
                "WHERE schema_name IN ('raw', 'core', 'app') ORDER BY schema_name"
            ).fetchall()
            schemas = [r[0] for r in result]
            assert "app" in schemas
            assert "raw" in schemas
        finally:
            db.close()

    def test_raises_database_key_error_when_no_key(
        self, db_dir: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """DatabaseKeyError raised when SecretStore cannot find the key."""
        import moneybin.database as db_module

        # Clear the key cache so the store is actually consulted.
        monkeypatch.setattr(db_module, "_cached_encryption_key", None)
        store = MagicMock()
        from moneybin.secrets import SecretNotFoundError

        store.get_key.side_effect = SecretNotFoundError("not found")
        db_path = db_dir / "moneybin.duckdb"
        with pytest.raises(DatabaseKeyError, match="encryption key"):
            Database(db_path, secret_store=store, read_only=False)

    def test_raises_database_key_error_with_denied_message_when_keychain_denied(
        self, db_dir: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A denied keychain read gets a confident message, not a generic miss.

        Distinguishes the two exceptions SecretStore can raise (see #419):
        SecretUnavailableError means the OS reported the read as denied, so
        the message says so instead of implying the key is simply absent.
        """
        import moneybin.database as db_module
        from moneybin.secrets import SecretUnavailableError

        monkeypatch.setattr(db_module, "_cached_encryption_key", None)
        store = MagicMock()
        store.get_key.side_effect = SecretUnavailableError("denied")
        db_path = db_dir / "moneybin.duckdb"
        with pytest.raises(DatabaseKeyError, match="denied"):
            Database(db_path, secret_store=store, read_only=False)

    def test_read_only_missing_file_does_not_consult_secret_store(
        self, db_dir: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Missing read-only DB reports initialization state before key lookup."""
        import moneybin.database as db_module

        monkeypatch.setattr(db_module, "_cached_encryption_key", None)
        store = MagicMock()
        db_path = db_dir / "missing.duckdb"

        with pytest.raises(DatabaseNotInitializedError, match="Database not found"):
            Database(db_path, read_only=True, secret_store=store)

        store.get_key.assert_not_called()


class TestDatabaseKeyErrorHint:
    """database_key_error_hint() — existence-aware recovery hint (see #419)."""

    def test_fresh_install_points_at_db_init_only(
        self, tmp_path: Path, mocker: MockerFixture
    ) -> None:
        """No database file at all — the only unambiguous case: run db init."""
        from moneybin.database import database_key_error_hint

        settings = MagicMock()
        settings.database.path = tmp_path / "never-created.duckdb"
        mocker.patch("moneybin.database.get_settings", return_value=settings)

        hint = database_key_error_hint()

        assert "db init" in hint
        assert "keychain" not in hint

    def test_existing_database_hints_both_keychain_and_env_var_never_db_init(
        self, tmp_path: Path, mocker: MockerFixture
    ) -> None:
        """File exists — ambiguous: offer the keychain AND the keychain-free env var.

        Never leads with db init against a database that already holds data
        (the dangerous suggestion #419 was filed about), and always includes a
        path that works even when this environment denies keychain access
        outright.
        """
        from moneybin.database import database_key_error_hint

        existing = tmp_path / "moneybin.duckdb"
        existing.write_bytes(b"")
        settings = MagicMock()
        settings.database.path = existing
        mocker.patch("moneybin.database.get_settings", return_value=settings)

        hint = database_key_error_hint()

        assert "Unlock the OS keychain" in hint
        assert "MONEYBIN_PROFILE__TEST__DATABASE__ENCRYPTION_KEY" in hint
        assert "db init" not in hint

    def test_settings_load_failure_falls_back_to_db_init(
        self, mocker: MockerFixture
    ) -> None:
        """Settings can't load at all — degrade to the safest default."""
        from moneybin.database import database_key_error_hint

        mocker.patch(
            "moneybin.database.get_settings", side_effect=RuntimeError("no profile")
        )

        assert "db init" in database_key_error_hint()

    def test_explicit_db_path_overrides_profile_settings(
        self, tmp_path: Path, mocker: MockerFixture
    ) -> None:
        """An explicit db_path wins over the profile's configured path.

        A caller that resolved its own path (e.g. a `--database` override)
        must not have the hint re-derive a different, possibly-nonexistent
        path from settings and wrongly recommend db init (see #419).
        """
        from moneybin.database import database_key_error_hint

        settings = MagicMock()
        settings.database.path = tmp_path / "never-created.duckdb"
        mocker.patch("moneybin.database.get_settings", return_value=settings)

        selected = tmp_path / "explicit.duckdb"
        selected.write_bytes(b"")

        hint = database_key_error_hint(selected)

        assert "Unlock the OS keychain" in hint
        assert "db init" not in hint


class TestInitDb:
    """init_db() — refuses to overwrite an ambiguously-unreadable secret (see #419)."""

    def test_refuses_when_existence_check_denied(self, db_dir: Path) -> None:
        """has_keychain_entry() reporting denial must not read as "absent".

        Proceeding would mint and persist a fresh random key over one that
        couldn't be read, then delete it on rollback.
        """
        from moneybin.database import init_db
        from moneybin.secrets import SecretUnavailableError

        store = MagicMock()
        store.has_keychain_entry.side_effect = SecretUnavailableError("denied")
        db_path = db_dir / "moneybin.duckdb"
        db_path.write_bytes(b"pre-existing-encrypted-content")

        with pytest.raises(DatabaseKeyError, match="denied"):
            init_db(db_path, secret_store=store)

        store.set_key.assert_not_called()

    def test_refuses_when_key_read_denied_after_absent_check(
        self, db_dir: Path
    ) -> None:
        """A denial surfacing only on the get_key() fallback still refuses."""
        from moneybin.database import init_db
        from moneybin.secrets import SecretUnavailableError

        store = MagicMock()
        store.has_keychain_entry.return_value = False
        store.get_key.side_effect = SecretUnavailableError("denied")
        db_path = db_dir / "moneybin.duckdb"
        db_path.write_bytes(b"pre-existing-encrypted-content")

        with pytest.raises(DatabaseKeyError, match="denied"):
            init_db(db_path, secret_store=store)

        store.set_key.assert_not_called()


class TestDatabaseOperations:
    """Database.execute(), .sql(), .conn property."""

    @pytest.fixture()
    def db(
        self, db_dir: Path, mock_secret_store: MagicMock
    ) -> Generator[Database, None, None]:
        db_path = db_dir / "moneybin.duckdb"
        database = Database(
            db_path,
            secret_store=mock_secret_store,
            no_auto_upgrade=True,
            read_only=False,
        )
        yield database
        database.close()

    def test_execute_with_params(self, db: Database) -> None:
        """Parameterized query works on attached encrypted database."""
        db.execute("CREATE TABLE test (id INTEGER, val VARCHAR)")
        db.execute("INSERT INTO test VALUES (?, ?)", [1, "hello"])
        result = db.execute("SELECT val FROM test WHERE id = ?", [1]).fetchone()
        assert result is not None
        assert result[0] == "hello"

    def test_sql_convenience(self, db: Database) -> None:
        """sql() method works for parameter-free queries."""
        db.execute("CREATE TABLE test2 (id INTEGER)")
        db.execute("INSERT INTO test2 VALUES (42)")
        assert db.sql("SELECT * FROM test2").fetchall() == [(42,)]

    def test_conn_property(self, db: Database) -> None:
        """Conn property exposes the underlying DuckDB connection."""
        conn = db.conn
        assert isinstance(conn, duckdb.DuckDBPyConnection)

    def test_close_releases_resources(
        self, db_dir: Path, mock_secret_store: MagicMock
    ) -> None:
        """After close(), conn access raises."""
        db_path = db_dir / "moneybin.duckdb"
        db = Database(
            db_path,
            secret_store=mock_secret_store,
            no_auto_upgrade=True,
            read_only=False,
        )
        db.close()
        with pytest.raises(RuntimeError, match="closed"):
            _ = db.conn


class TestIngestDataframe:
    """Database.ingest_dataframe() — Arrow-based batch loading."""

    @pytest.fixture()
    def db(
        self, db_dir: Path, mock_secret_store: MagicMock
    ) -> Generator[Database, None, None]:
        db_path = db_dir / "moneybin.duckdb"
        database = Database(
            db_path,
            secret_store=mock_secret_store,
            no_auto_upgrade=True,
            read_only=False,
        )
        database.execute(
            "CREATE TABLE test_items (id INTEGER, name VARCHAR, score DECIMAL(5,2))"
        )
        yield database
        database.close()

    def test_insert_mode_loads_rows(self, db: Database) -> None:
        """Insert mode appends rows to the target table."""
        import polars as pl

        df = pl.DataFrame({"id": [1, 2], "name": ["alice", "bob"], "score": [9.5, 8.0]})
        db.ingest_dataframe("test_items", df, on_conflict="insert")

        result = db.execute("SELECT COUNT(*) FROM test_items").fetchone()
        assert result is not None
        assert result[0] == 2

    def test_replace_mode_recreates_table(self, db: Database) -> None:
        """Replace mode drops and recreates the table from the DataFrame."""
        import polars as pl

        db.execute("INSERT INTO test_items VALUES (1, 'old', 1.0)")
        df = pl.DataFrame({
            "id": [2, 3],
            "name": ["new_a", "new_b"],
            "score": [5.0, 6.0],
        })
        db.ingest_dataframe("test_items", df, on_conflict="replace")

        result = db.execute("SELECT COUNT(*) FROM test_items").fetchone()
        assert result is not None
        assert result[0] == 2
        ids = [
            r[0] for r in db.execute("SELECT id FROM test_items ORDER BY id").fetchall()
        ]
        assert ids == [2, 3]

    def test_upsert_mode_replaces_conflicting_rows(self, db: Database) -> None:
        """Upsert mode replaces conflicting rows (INSERT OR REPLACE) and appends new ones."""
        import polars as pl

        db.execute("CREATE TABLE upsert_items (id INTEGER PRIMARY KEY, val VARCHAR)")
        db.execute("INSERT INTO upsert_items VALUES (1, 'original')")

        df = pl.DataFrame({"id": [1, 2], "val": ["updated", "new"]})
        db.ingest_dataframe("upsert_items", df, on_conflict="upsert")

        rows = db.execute("SELECT id, val FROM upsert_items ORDER BY id").fetchall()
        assert rows == [(1, "updated"), (2, "new")]

    def test_by_name_matching_ignores_column_order(self, db: Database) -> None:
        """Columns are matched by name, so DataFrame column order need not match table order."""
        import polars as pl

        # DataFrame has columns in reverse order
        df = pl.DataFrame({"score": [7.5], "name": ["carol"], "id": [3]})
        db.ingest_dataframe("test_items", df, on_conflict="insert")

        row = db.execute("SELECT id, name, score FROM test_items").fetchone()
        assert row == (3, "carol", 7.5)

    def test_default_columns_receive_defaults(self, db: Database) -> None:
        """Columns absent from the DataFrame receive their DEFAULT values."""
        import polars as pl

        db.execute(
            "CREATE TABLE timed_items "
            "(id INTEGER PRIMARY KEY, val VARCHAR, ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP)"
        )
        df = pl.DataFrame({"id": [1], "val": ["hello"]})
        db.ingest_dataframe("timed_items", df, on_conflict="insert")

        row = db.execute("SELECT id, val, ts FROM timed_items").fetchone()
        assert row is not None
        assert row[0] == 1
        assert row[1] == "hello"
        assert row[2] is not None  # DEFAULT applied

    def test_table_frame_takes_its_types_from_the_table(self, db: Database) -> None:
        """Rows are typed and rounded by the table; unsupplied columns stay out."""
        import polars as pl

        rows = [{"id": 1, "score": Decimal("1.005")}, {"id": 2, "score": None}]
        frame = db.table_frame("test_items", rows)

        assert frame.schema == {"id": pl.Int32, "score": pl.Decimal(5, 2)}
        assert frame["score"].to_list() == [Decimal("1.00"), None]
        assert db.table_frame("test_items", []).columns == ["id", "name", "score"]

    def test_table_frame_refuses_a_column_the_table_lacks(self, db: Database) -> None:
        """A misspelled key must not vanish on its way to the table."""
        with pytest.raises(ValueError, match="no column named scroe"):
            db.table_frame("test_items", [{"id": 1}, {"id": 2, "scroe": 1}])

    def test_table_frame_refuses_an_instant_without_an_offset(
        self, db: Database
    ) -> None:
        """Polars alone would label the naive value UTC and shift nothing."""
        db.execute("CREATE TABLE instants (seen_at TIMESTAMPTZ)")

        with pytest.raises(ValueError, match="explicit UTC offset"):
            db.table_frame("instants", [{"seen_at": datetime(2026, 1, 1)}])

    def test_returns_rows_written_per_mode(self, db: Database) -> None:
        """Every mode reports what the database wrote, so callers can count it."""
        import polars as pl

        df = pl.DataFrame({"id": [1, 2], "name": ["alice", "bob"], "score": [9.5, 8.0]})
        assert db.ingest_dataframe("test_items", df, on_conflict="insert") == 2
        assert db.ingest_dataframe("test_items", df, on_conflict="replace") == 2

        db.execute("CREATE TABLE keyed_items (id INTEGER PRIMARY KEY, val VARCHAR)")
        keyed = pl.DataFrame({"id": [1, 2], "val": ["a", "b"]})
        assert db.ingest_dataframe("keyed_items", keyed, on_conflict="upsert") == 2

    def test_ignore_mode_returns_only_the_rows_it_actually_wrote(
        self, db: Database
    ) -> None:
        """The conflicting rows INSERT OR IGNORE drops must not be counted.

        This is the whole reason the method reports a count: raw.security_prices
        is append-only, so a re-offered batch writes nothing. A caller using
        len(df) for its metric would report a healthy write rate while the
        upstream price feed sat completely stalled.
        """
        import polars as pl

        db.execute("CREATE TABLE ignore_items (id INTEGER PRIMARY KEY, val VARCHAR)")
        first = pl.DataFrame({"id": [1, 2], "val": ["a", "b"]})
        assert db.ingest_dataframe("ignore_items", first, on_conflict="ignore") == 2

        assert db.ingest_dataframe("ignore_items", first, on_conflict="ignore") == 0, (
            "a fully re-offered batch writes nothing"
        )

        overlapping = pl.DataFrame({"id": [2, 3], "val": ["b", "c"]})
        assert (
            db.ingest_dataframe("ignore_items", overlapping, on_conflict="ignore") == 1
        ), "only the genuinely new row counts"

        rows = db.execute("SELECT COUNT(*) FROM ignore_items").fetchone()
        assert rows == (3,)

    def test_invalid_on_conflict_raises(self, db: Database) -> None:
        """ValueError raised for unknown on_conflict value."""
        import polars as pl

        df = pl.DataFrame({"id": [1]})
        with pytest.raises(ValueError, match="on_conflict"):
            db.ingest_dataframe("test_items", df, on_conflict="bad")  # type: ignore[arg-type]  # negative test: intentionally invalid value to verify the runtime ValueError


class TestRunSqlmeshMigrate:
    """Database.migrate_sqlmesh_state() — in-process SQLMesh state migration."""

    @pytest.fixture()
    def db(
        self, db_dir: Path, mock_secret_store: MagicMock
    ) -> Generator[Database, None, None]:
        db_path = db_dir / "moneybin.duckdb"
        database = Database(
            db_path,
            secret_store=mock_secret_store,
            no_auto_upgrade=True,
            read_only=False,
        )
        yield database
        database.close()

    def test_skips_when_no_sqlmesh_dir(
        self, db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Returns True immediately when sqlmesh project dir doesn't exist."""
        monkeypatch.setattr("moneybin.database.Path.is_dir", lambda self: False)  # type: ignore[reportUnknownLambdaType]
        assert db.migrate_sqlmesh_state() is True

    def test_skips_when_sqlmesh_not_installed(
        self, db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Returns True and skips when sqlmesh is not importable."""
        # Ensure sqlmesh_root exists so we get past the dir check
        sqlmesh_root = SQLMESH_ROOT
        assert sqlmesh_root.is_dir()  # project has sqlmesh dir

        # Evict sqlmesh from module cache so __import__ is actually called.
        # Without this, cached modules bypass fake_import entirely and the
        # real migrate path runs — passing for the wrong reason.
        import builtins

        for key in [k for k in sys.modules if k.startswith("sqlmesh")]:
            monkeypatch.delitem(sys.modules, key)

        real_import = builtins.__import__

        def fake_import(name: str, *args: Any, **kwargs: Any) -> Any:
            if name.startswith("sqlmesh"):
                raise ImportError("mocked")
            return real_import(name, *args, **kwargs)

        monkeypatch.setattr(builtins, "__import__", fake_import)
        assert db.migrate_sqlmesh_state() is True

    def test_success_calls_migrate_and_cleans_cache(
        self, db: Database, mocker: MockerFixture
    ) -> None:
        """Successful path: adapter injected, ctx.migrate() called, cache cleaned."""
        mock_ctx_class = mocker.patch("sqlmesh.Context")
        mock_ctx = mock_ctx_class.return_value
        from sqlmesh.core.config.connection import BaseDuckDBConnectionConfig

        cache = BaseDuckDBConnectionConfig._data_file_to_adapter  # type: ignore[reportPrivateUsage]
        cache_key = str(db.path)

        # Verify adapter is in cache when migrate() is called
        injected_during_migrate: list[bool] = []
        mock_ctx.migrate.side_effect = lambda: injected_during_migrate.append(
            cache_key in cache
        )

        result = db.migrate_sqlmesh_state()

        assert result is True
        mock_ctx.migrate.assert_called_once()
        assert injected_during_migrate == [True]  # adapter was present during migrate
        # Cache should be cleaned up in finally
        assert cache_key not in cache

    def test_failure_logs_warning_and_returns_false(
        self, db: Database, mocker: MockerFixture, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Failure path: exception caught, warning logged with traceback, False returned."""
        mock_ctx_class = mocker.patch("sqlmesh.Context")
        mock_ctx_class.return_value.migrate.side_effect = RuntimeError("boom")
        from sqlmesh.core.config.connection import BaseDuckDBConnectionConfig

        cache = BaseDuckDBConnectionConfig._data_file_to_adapter  # type: ignore[reportPrivateUsage]
        cache_key = str(db.path)

        import logging

        with caplog.at_level(logging.WARNING):
            result = db.migrate_sqlmesh_state()

        assert result is False
        assert "Transform state migration failed" in caplog.text
        # Cache should still be cleaned up in finally
        assert cache_key not in cache


# Note: get_database() no longer returns a singleton. See TestGetDatabaseNew.


class TestDatabaseReadOnly:
    """Database read_only=True path — missing file detection and schema skip."""

    def test_raises_not_initialized_when_path_missing(
        self, tmp_path: Path, mock_secret_store: MagicMock
    ) -> None:
        from moneybin.database import DatabaseNotInitializedError

        db_path = tmp_path / "nonexistent.duckdb"
        assert not db_path.exists()
        with pytest.raises(DatabaseNotInitializedError, match="db init"):
            Database(db_path, read_only=True, secret_store=mock_secret_store)

    def test_skips_init_schemas_on_read_only(
        self, tmp_path: Path, mock_secret_store: MagicMock, mocker: MockerFixture
    ) -> None:
        db_path = tmp_path / "ro.duckdb"
        # Create a real DB first (write mode)
        db = Database(
            db_path,
            secret_store=mock_secret_store,
            no_auto_upgrade=True,
            read_only=False,
        )
        db.close()
        # Open read-only; init_schemas should NOT be called
        mock_init = mocker.patch("moneybin.schema.init_schemas")
        with Database(db_path, read_only=True, secret_store=mock_secret_store):
            pass
        mock_init.assert_not_called()

    def test_read_only_can_query_existing_table(
        self, tmp_path: Path, mock_secret_store: MagicMock
    ) -> None:
        db_path = tmp_path / "rw.duckdb"
        with Database(
            db_path,
            secret_store=mock_secret_store,
            no_auto_upgrade=True,
            read_only=False,
        ) as db:
            db.execute("CREATE TABLE test_ro (id INTEGER)")
            db.execute("INSERT INTO test_ro VALUES (42)")
        with Database(db_path, read_only=True, secret_store=mock_secret_store) as ro_db:
            result = ro_db.execute("SELECT id FROM test_ro").fetchone()
        assert result == (42,)


class TestEncryptionKeyCache:
    """_cached_encryption_key module-level cache avoids repeated SecretStore lookups."""

    def test_second_init_skips_store_get_key(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """The default (secret_store=None) path caches the key across opens.

        The cache only short-circuits the default path — an explicit
        secret_store is always read fresh (see
        ``test_explicit_secret_store_overrides_cached_key``).
        """
        import moneybin.database as db_module

        store = MagicMock()
        store.get_key.return_value = "test-encryption-key-256bit-placeholder"
        # The default path constructs SecretStore() internally; patch it to spy.
        monkeypatch.setattr(db_module, "SecretStore", lambda: store)
        monkeypatch.setattr(db_module, "_cached_encryption_key", None)
        db_path = tmp_path / "cached.duckdb"
        # First open (no explicit store) — calls store.get_key once and caches.
        Database(db_path, no_auto_upgrade=True, read_only=False).close()
        call_count_after_first = store.get_key.call_count
        assert call_count_after_first >= 1
        # Second open (no explicit store) — key is cached; get_key NOT called again.
        Database(db_path, no_auto_upgrade=True, read_only=False).close()
        assert store.get_key.call_count == call_count_after_first
        # Cleanup cache
        monkeypatch.setattr(db_module, "_cached_encryption_key", None)

    def test_profile_switch_does_not_reuse_another_profiles_key(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A cached key must never cross profile boundaries within one process."""
        import moneybin.database as db_module

        keys = {
            "alice": "alice-encryption-key-aaaaaaaaaaaaaaaa",
            "bob": "bob-encryption-key-bbbbbbbbbbbbbbbbbb",
        }
        active_profile = "alice"
        reads: list[str] = []

        class ProfileStore:
            def __init__(self, profile: str) -> None:
                self.profile = profile

            def get_key(self, name: str) -> str:
                assert name == "DATABASE__ENCRYPTION_KEY"
                reads.append(self.profile)
                return keys[self.profile]

        for profile in ("alice", "bob"):
            Database(
                tmp_path / f"{profile}.duckdb",
                secret_store=ProfileStore(profile),  # pyright: ignore[reportArgumentType]  # narrow fake for key retrieval
                no_auto_upgrade=True,
                read_only=False,
            ).close()
        reads.clear()

        monkeypatch.setattr(
            db_module, "SecretStore", lambda: ProfileStore(active_profile)
        )
        monkeypatch.setattr(db_module, "_cached_encryption_key", None)
        for profile in ("alice", "bob", "alice"):
            active_profile = profile
            Database(
                tmp_path / f"{profile}.duckdb",
                no_auto_upgrade=True,
                read_only=False,
            ).close()

        assert reads == ["alice", "bob", "alice"]


class TestActiveWriteSlot:
    """Database.close() deregistration from the _active_write_conn slot."""

    def test_close_deregisters_active_write_conn(
        self,
        tmp_path: Path,
        mock_secret_store: MagicMock,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        import moneybin.database as db_module

        monkeypatch.setattr(db_module, "_active_write_conn", None)
        db_path = tmp_path / "wslot.duckdb"
        db = Database(
            db_path,
            secret_store=mock_secret_store,
            no_auto_upgrade=True,
            read_only=False,
        )
        # Manually register (get_database() will do this; testing close() cleanup)
        with db_module._active_write_lock:  # pyright: ignore[reportPrivateUsage]  # test-only: verify deregistration
            db_module._active_write_conn = db  # type: ignore[reportPrivateUsage]  # test-only
        assert db_module._active_write_conn is db  # type: ignore[reportPrivateUsage]  # test-only
        db.close()
        assert db_module._active_write_conn is None  # type: ignore[reportPrivateUsage]  # test-only

    def test_close_does_not_deregister_different_conn(
        self,
        tmp_path: Path,
        mock_secret_store: MagicMock,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        import moneybin.database as db_module

        other = MagicMock(name="other_conn")
        monkeypatch.setattr(db_module, "_active_write_conn", other)
        db_path = tmp_path / "wslot2.duckdb"
        db = Database(
            db_path,
            secret_store=mock_secret_store,
            no_auto_upgrade=True,
            read_only=False,
        )
        db.close()
        # Some other conn was registered — our close() shouldn't clear it
        assert db_module._active_write_conn is other  # type: ignore[reportPrivateUsage]  # test-only
        # Cleanup
        monkeypatch.setattr(db_module, "_active_write_conn", None)


class TestSqlmeshContext:
    """sqlmesh_context() — explicit db parameter and connection check."""

    def test_accepts_explicit_db_parameter(
        self, tmp_path: Path, mock_secret_store: MagicMock
    ) -> None:
        """sqlmesh_context() signature accepts (db, ...) without TypeError."""
        import inspect

        import moneybin.database as db_module

        sig = inspect.signature(db_module.sqlmesh_context)
        params = list(sig.parameters)
        # First parameter must be named "db", not "sqlmesh_root"
        assert params[0] == "db", f"Expected first param to be 'db', got '{params[0]}'"

        db_path = tmp_path / "sqm.duckdb"
        db = Database(
            db_path,
            secret_store=mock_secret_store,
            no_auto_upgrade=True,
            read_only=False,
        )
        # Verify the new signature doesn't raise TypeError — that's the key assertion.
        # We don't actually run SQLMesh (no config); just check the call shape.
        try:
            ctx_mgr = db_module.sqlmesh_context(db)
            # Attempting to enter the context will fail (no sqlmesh config), but
            # calling sqlmesh_context(db) itself must not raise TypeError.
            with ctx_mgr:
                pass
        except TypeError as e:
            pytest.fail(f"sqlmesh_context signature mismatch: {e}")
        except Exception:  # noqa: S110  # expected: no sqlmesh project in test env
            pass
        finally:
            db.close()


class TestGetDatabaseNew:
    """get_database() per-call factory with retry logic."""

    def test_returns_new_instance_each_call(
        self,
        tmp_path: Path,
        mock_secret_store: MagicMock,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        import moneybin.database as db_module

        monkeypatch.setattr(db_module, "_migration_check_done", set[Path]())
        monkeypatch.setattr(db_module, "_cached_encryption_key", None)

        db_path = tmp_path / "each.duckdb"
        mock_settings = MagicMock()
        mock_settings.database.path = db_path
        monkeypatch.setattr("moneybin.database.get_settings", lambda: mock_settings)
        monkeypatch.setattr("moneybin.database.SecretStore", lambda: mock_secret_store)

        db1 = get_database(read_only=False)
        db1.close()  # close before opening second to avoid DuckDB single-writer conflict
        db2 = get_database(read_only=False)
        assert db1 is not db2  # no singleton — each call creates a new instance
        db2.close()

    def test_retries_on_lock_error_and_succeeds(
        self,
        tmp_path: Path,
        mock_secret_store: MagicMock,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        import moneybin.database as db_module

        db_path = tmp_path / "retry.duckdb"
        # Set _migration_check_done with db_path so the successful third attempt uses
        # no_auto_upgrade=True and avoids migrations.py calling time.monotonic,
        # which would exhaust the patched iterator prematurely.
        monkeypatch.setattr(db_module, "_migration_check_done", {db_path})
        monkeypatch.setattr(db_module, "_cached_encryption_key", None)
        mock_settings = MagicMock()
        mock_settings.database.path = db_path
        monkeypatch.setattr("moneybin.database.get_settings", lambda: mock_settings)
        monkeypatch.setattr("moneybin.database.SecretStore", lambda: mock_secret_store)

        # write_lock resolves the holder's command via `_process_command`, which
        # runs `subprocess.run(["ps", ...], timeout=3)`. With a timeout, CPython
        # reaps the child in `Popen._wait()` by polling `time.sleep(delay)`
        # (doubling from 0.001) against a REAL monotonic deadline. Because the
        # test below monkeypatches the *global* `time.sleep` into a no-op
        # recorder, that reap loop spins without delay and records one sleep per
        # iteration until the OS reaps `ps` — 0 locally (instant reap) but tens
        # on a loaded CI runner, which inflated `sleep_calls` and made this test
        # flake (`assert 28/53/78 == 2`). Stub `_process_command` so no
        # subprocess runs and only the attach-retry loop's sleeps are recorded.
        def fake_process_command(_pid: int) -> str:
            return "pytest"

        monkeypatch.setattr(
            "moneybin.db_lock.lock._process_command", fake_process_command
        )

        call_count = 0
        original_database_cls = Database

        def mock_database_cls(*args: object, **kwargs: object) -> Database:
            nonlocal call_count
            call_count += 1
            if call_count < 3:
                raise DatabaseLockError("lock")
            return original_database_cls(*args, **kwargs)  # pyright: ignore[reportArgumentType]

        monkeypatch.setattr("moneybin.database.Database", mock_database_cls)
        sleep_calls: list[float] = []
        monkeypatch.setattr(
            "moneybin.database.time.sleep",
            lambda d: sleep_calls.append(d),  # pyright: ignore[reportUnknownArgumentType, reportUnknownLambdaType]
        )
        monkeypatch.setattr(
            "moneybin.database.time.monotonic", iter([0.0, 0.1, 0.2, 1.0]).__next__
        )

        db = get_database(read_only=False, max_wait=5.0)
        assert call_count == 3
        assert len(sleep_calls) == 2
        # Exponential backoff: 0.05 then 0.075
        assert abs(sleep_calls[0] - 0.05) < 0.001
        assert abs(sleep_calls[1] - 0.075) < 0.001
        db.close()

    def test_exhausts_max_wait_and_raises_lock_error(
        self,
        tmp_path: Path,
        mock_secret_store: MagicMock,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        import moneybin.database as db_module

        monkeypatch.setattr(db_module, "_migration_check_done", set[Path]())
        monkeypatch.setattr(db_module, "_cached_encryption_key", None)

        db_path = tmp_path / "exhaust.duckdb"
        mock_settings = MagicMock()
        mock_settings.database.path = db_path
        monkeypatch.setattr("moneybin.database.get_settings", lambda: mock_settings)
        monkeypatch.setattr("moneybin.database.SecretStore", lambda: mock_secret_store)
        monkeypatch.setattr(
            "moneybin.database.Database",
            lambda *a, **kw: (_ for _ in ()).throw(DatabaseLockError("lock")),  # pyright: ignore[reportUnknownArgumentType, reportUnknownLambdaType]
        )

        call_count = 0

        def mock_monotonic() -> float:
            nonlocal call_count
            call_count += 1
            return float(call_count * 10)  # each call returns 10s later

        monkeypatch.setattr("moneybin.database.time.monotonic", mock_monotonic)
        monkeypatch.setattr("moneybin.database.time.sleep", lambda d: None)  # pyright: ignore[reportUnknownArgumentType, reportUnknownLambdaType]

        with pytest.raises(DatabaseLockError, match="Could not acquire"):
            get_database(read_only=False, max_wait=5.0)

    def test_registers_active_write_conn(
        self,
        tmp_path: Path,
        mock_secret_store: MagicMock,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        import moneybin.database as db_module

        monkeypatch.setattr(db_module, "_migration_check_done", set[Path]())
        monkeypatch.setattr(db_module, "_active_write_conn", None)
        monkeypatch.setattr(db_module, "_cached_encryption_key", None)

        db_path = tmp_path / "slot.duckdb"
        mock_settings = MagicMock()
        mock_settings.database.path = db_path
        monkeypatch.setattr("moneybin.database.get_settings", lambda: mock_settings)
        monkeypatch.setattr("moneybin.database.SecretStore", lambda: mock_secret_store)

        db = get_database(read_only=False)
        assert db_module._active_write_conn is db  # pyright: ignore[reportPrivateUsage]
        db.close()
        assert db_module._active_write_conn is None  # pyright: ignore[reportPrivateUsage]

    def test_read_only_does_not_register_active_write_conn(
        self,
        tmp_path: Path,
        mock_secret_store: MagicMock,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        import moneybin.database as db_module

        # First create the DB in write mode
        db_path = tmp_path / "ro_slot.duckdb"
        monkeypatch.setattr(db_module, "_cached_encryption_key", None)
        Database(
            db_path,
            secret_store=mock_secret_store,
            no_auto_upgrade=True,
            read_only=False,
        ).close()

        monkeypatch.setattr(db_module, "_active_write_conn", None)
        mock_settings = MagicMock()
        mock_settings.database.path = db_path
        monkeypatch.setattr("moneybin.database.get_settings", lambda: mock_settings)
        monkeypatch.setattr("moneybin.database.SecretStore", lambda: mock_secret_store)

        db = get_database(read_only=True)
        assert db_module._active_write_conn is None  # pyright: ignore[reportPrivateUsage]
        db.close()


@pytest.mark.fresh_db
class TestCheckCoreSchemaDrift:
    """check_core_schema_drift() — detect missing columns on FULL core tables."""

    def test_check_core_schema_drift_returns_empty_for_healthy_schema(
        self, db: Database
    ) -> None:
        """No drift when all expected columns are present."""
        from moneybin.database import check_core_schema_drift
        from tests.moneybin.db_helpers import create_core_tables_raw

        create_core_tables_raw(db.conn)
        drift = check_core_schema_drift(db)
        assert drift == {}

    def test_check_core_schema_drift_returns_empty_on_pre_first_transform_db(
        self, db: Database
    ) -> None:
        """A fresh DB with no materialized core tables must not register drift.

        Regression guard: an earlier version reported every expected column
        as missing when core.dim_accounts didn't exist yet, blocking
        ``moneybin mcp serve`` from booting on a freshly initialized profile.
        """
        from moneybin.database import check_core_schema_drift

        assert check_core_schema_drift(db) == {}

    def test_check_core_schema_drift_detects_missing_columns(
        self, db: Database
    ) -> None:
        """Drift report names the table and which columns are missing."""
        from moneybin.database import check_core_schema_drift
        from tests.moneybin.db_helpers import create_core_tables_raw

        create_core_tables_raw(db.conn)
        db.execute("ALTER TABLE core.dim_accounts DROP COLUMN account_name")

        drift = check_core_schema_drift(db)
        assert "core.dim_accounts" in drift
        assert "account_name" in drift["core.dim_accounts"]

    def test_check_core_schema_drift_perf(self, db: Database) -> None:
        """Drift check is fast enough to run at every server boot."""
        import time

        from moneybin.database import check_core_schema_drift
        from tests.moneybin.db_helpers import create_core_tables_raw

        create_core_tables_raw(db.conn)

        check_core_schema_drift(db)  # warm catalog
        t0 = time.perf_counter()
        check_core_schema_drift(db)
        warm_ms = (time.perf_counter() - t0) * 1000
        # Bound is generous (~50 ms) to absorb xdist + CI contention while
        # still failing if someone replaces the single duckdb_columns() query
        # with per-table catalog reads.
        assert warm_ms < 50.0, f"Warm drift check took {warm_ms:.2f}ms"


@pytest.mark.integration
class TestDatabaseIntegration:
    """Integration tests with a real encrypted DuckDB file."""

    def test_read_only_can_query_existing_table(
        self, tmp_path: Path, mock_secret_store: MagicMock
    ) -> None:
        """read_only=True opens successfully and can query existing tables."""
        db_path = tmp_path / "int_ro.duckdb"
        # Create DB and add data
        with Database(
            db_path,
            secret_store=mock_secret_store,
            no_auto_upgrade=True,
            read_only=False,
        ) as db:
            db.execute("CREATE TABLE test_int (id INTEGER, val VARCHAR)")
            db.execute("INSERT INTO test_int VALUES (1, 'hello')")

        # Read-only access
        with Database(db_path, read_only=True, secret_store=mock_secret_store) as ro_db:
            row = ro_db.execute("SELECT val FROM test_int WHERE id = ?", [1]).fetchone()
        assert row == ("hello",)

    def test_write_then_read_sees_change(
        self, tmp_path: Path, mock_secret_store: MagicMock
    ) -> None:
        """Write connection writes; subsequent read-only connection sees the change."""
        db_path = tmp_path / "int_rw.duckdb"
        with Database(
            db_path,
            secret_store=mock_secret_store,
            no_auto_upgrade=True,
            read_only=False,
        ) as db:
            db.execute("CREATE TABLE tracked (n INTEGER)")

        with Database(
            db_path,
            secret_store=mock_secret_store,
            no_auto_upgrade=True,
            read_only=False,
        ) as db:
            db.execute("INSERT INTO tracked VALUES (42)")

        with Database(db_path, read_only=True, secret_store=mock_secret_store) as ro:
            row = ro.execute("SELECT n FROM tracked").fetchone()
        assert row == (42,)

    def test_context_manager_releases_write_lock(
        self, tmp_path: Path, mock_secret_store: MagicMock
    ) -> None:
        """After 'with Database(...) as db: pass', opening a new write connection succeeds."""
        db_path = tmp_path / "int_ctx.duckdb"
        with Database(
            db_path,
            secret_store=mock_secret_store,
            no_auto_upgrade=True,
            read_only=False,
        ):
            pass

        # Open and close via context manager
        with Database(
            db_path,
            secret_store=mock_secret_store,
            no_auto_upgrade=True,
            read_only=False,
        ) as db1:
            pass
        assert db1._closed  # pyright: ignore[reportPrivateUsage]

        # Second write connection opens immediately (no lock held)
        db2 = Database(
            db_path,
            secret_store=mock_secret_store,
            no_auto_upgrade=True,
            read_only=False,
        )
        db2.close()

    def test_read_only_on_missing_file_raises_not_initialized(
        self, tmp_path: Path, mock_secret_store: MagicMock
    ) -> None:
        """DatabaseNotInitializedError before DuckDB connect when file is absent."""
        from moneybin.database import DatabaseNotInitializedError

        db_path = tmp_path / "nonexistent_int.duckdb"
        assert not db_path.exists()
        with pytest.raises(DatabaseNotInitializedError):
            Database(db_path, read_only=True, secret_store=mock_secret_store)


def test_init_db_without_a_keychain_prints_the_command_that_sets_a_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from keyring.errors import NoKeyringError

    from moneybin.database import init_db
    from moneybin.secrets import NoKeychainError, SecretStore

    monkeypatch.delenv(
        "MONEYBIN_PROFILE__ALICE__DATABASE__ENCRYPTION_KEY", raising=False
    )
    path = tmp_path / "moneybin.duckdb"
    with patch("moneybin.secrets.keyring") as keyring:
        keyring.get_password.side_effect = NoKeyringError("no backend")
        keyring.set_password.side_effect = NoKeyringError("no backend")
        with pytest.raises(NoKeychainError) as refused:
            init_db(path, secret_store=SecretStore(profile="alice"))

    assert (
        "export MONEYBIN_PROFILE__ALICE__DATABASE__ENCRYPTION_KEY="
        '"$(openssl rand -hex 32)"'
    ) in str(refused.value)
    assert not path.exists()
