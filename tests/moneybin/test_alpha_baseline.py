"""The V082 alpha baseline: stamping, adoption, refusal, drift, next migration."""

from __future__ import annotations

import hashlib
import os
import subprocess  # noqa: S404  # the interruption test kills a real child process
import sys
import textwrap
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from moneybin.database import Database
from moneybin.migrations import (
    MigrationRunner,
    UnsupportedDatabaseError,
    discover_migrations,
    load_alpha_baseline,
)
from tests.moneybin.db_helpers import start_with_migrations

KEY = "alpha-baseline-test-key"


def _open(
    path: Path, store: MagicMock, *, read_only: bool = False, upgrade: bool = False
) -> Database:
    return Database(
        path, secret_store=store, read_only=read_only, no_auto_upgrade=not upgrade
    )


def _as_ladder(db: Database) -> None:
    """Rewrite the fresh stamp into the history a V082 ladder database holds."""
    baseline = load_alpha_baseline()
    db.execute("DELETE FROM app.schema_migrations")
    db.executemany(
        "INSERT INTO app.schema_migrations (version, filename, checksum) "
        "VALUES (?, ?, ?)",
        [
            [version, filename, checksum]
            for version, (filename, checksum) in baseline.absorbed.items()
        ],
    )


def _populate(db: Database) -> None:
    """Retained raw data and app state, in realistic shapes."""
    db.execute(
        """
        INSERT INTO app.user_merchants (merchant_id, canonical_name, match_type, created_by)
        VALUES ('m00000000001', 'Corner Coffee', 'contains', 'user'),
               ('m00000000002', 'Grocer', 'exact', 'user'),
               ('m00000000003', 'Transit', 'contains', 'user')
        """
    )
    db.execute(
        """
        INSERT INTO raw.ofx_accounts
            (source_account_key, account_type, institution_org, source_file, extracted_at,
             source_type, source_origin)
        VALUES ('acct-1', 'CHECKING', 'Synthetic', 'a.qfx', CURRENT_TIMESTAMP, 'ofx', 'origin'),
               ('acct-2', 'SAVINGS', 'Synthetic', 'a.qfx', CURRENT_TIMESTAMP, 'ofx', 'origin'),
               ('acct-3', 'CREDITLINE', 'Synthetic', 'b.qfx', CURRENT_TIMESTAMP, 'ofx', 'origin')
        """
    )


def _content(db: Database) -> list[tuple[object, ...]]:
    return [
        *db.execute(
            "SELECT merchant_id, canonical_name, match_type FROM app.user_merchants "
            "ORDER BY 1"
        ).fetchall(),
        *db.execute(
            "SELECT source_account_key, account_type, source_origin FROM raw.ofx_accounts "
            "ORDER BY 1"
        ).fetchall(),
    ]


def _catalog(db: Database) -> dict[str, set[tuple[object, ...]]]:
    queries = {
        "columns": """SELECT schema_name, table_name, column_name, data_type,
            column_default, is_nullable FROM duckdb_columns()
            WHERE database_name = current_database() AND NOT internal""",
        "constraints": """SELECT schema_name, table_name, constraint_type,
            constraint_text FROM duckdb_constraints()
            WHERE database_name = current_database()""",
        "indexes": """SELECT schema_name, table_name, index_name, is_unique, sql
            FROM duckdb_indexes() WHERE database_name = current_database()""",
    }
    return {name: set(db.execute(sql).fetchall()) for name, sql in queries.items()}


@pytest.fixture()
def store() -> MagicMock:
    secret_store = MagicMock()
    secret_store.get_key.return_value = KEY
    return secret_store


@pytest.fixture()
def ladder_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """An empty post-baseline ladder the runner reads instead of the shipped one."""
    directory = tmp_path / "ladder"
    directory.mkdir()
    start_with_migrations(monkeypatch, directory)
    return directory


@pytest.fixture()
def ladder_db_path(tmp_path: Path, store: MagicMock) -> Path:
    path = tmp_path / "ladder.duckdb"
    db = _open(path, store)
    _as_ladder(db)
    _populate(db)
    db.close()
    return path


def test_manifest_records_the_alpha_endpoint() -> None:
    baseline = load_alpha_baseline()
    assert baseline.version == 82
    assert baseline.source_revision == "713e192812d1bb4e5e20b33b52d9ed01b8fda827"
    assert max(baseline.absorbed) == 82
    assert len(baseline.absorbed) == 79
    # Never-shipped gaps stay gaps; the renumbered file is history, not absorbed.
    assert {4, 5, 71}.isdisjoint(baseline.absorbed)
    assert set(baseline.retired) == {71}


def test_shipped_ladder_stays_above_the_baseline() -> None:
    baseline = load_alpha_baseline()
    assert all(m.version > baseline.version for m in discover_migrations())


def test_fresh_database_stamps_one_row_and_reopens_unchanged(
    tmp_path: Path, store: MagicMock, ladder_dir: Path
) -> None:
    # ladder_dir empties the post-baseline ladder, so pending() isolates the stamp.
    path = tmp_path / "fresh.duckdb"
    query = "SELECT version, filename, checksum, applied_at FROM app.schema_migrations"
    db = _open(path, store)
    stamped = db.execute(query).fetchall()
    baseline = load_alpha_baseline()
    assert [row[:3] for row in stamped] == [
        (baseline.version, baseline.filename, baseline.checksum)
    ]
    db.close()

    for _ in range(2):
        db = _open(path, store)
        assert db.execute(query).fetchall() == stamped
        runner = MigrationRunner(db)
        assert runner.pending() == []
        assert runner.check_drift() == []
        db.close()


def test_ladder_database_opens_with_content_history_and_schema_intact(
    tmp_path: Path, store: MagicMock, ladder_db_path: Path
) -> None:
    fresh = _open(tmp_path / "fresh.duckdb", store)
    expected_catalog = _catalog(fresh)
    fresh.close()

    db = _open(ladder_db_path, store)
    before = _content(db)
    history = db.execute(
        "SELECT version, filename, checksum, applied_at FROM app.schema_migrations "
        "ORDER BY version"
    ).fetchall()
    db.close()

    db = _open(ladder_db_path, store)
    try:
        assert _content(db) == before
        assert (
            db.execute(
                "SELECT version, filename, checksum, applied_at "
                "FROM app.schema_migrations ORDER BY version"
            ).fetchall()
            == history
        )
        assert len(history) == 79
        assert _catalog(db) == expected_catalog
        assert MigrationRunner(db).check_drift() == []
    finally:
        db.close()


@pytest.mark.parametrize(
    "damage,missing,unknown",
    [
        ("DELETE FROM app.schema_migrations WHERE version = 82", 1, 0),
        ("DELETE FROM app.schema_migrations WHERE version >= 3", 77, 0),
        ("UPDATE app.schema_migrations SET success = FALSE WHERE version = 40", 0, 1),
        # The retired UTC converter once shipped under this number.
        (
            "UPDATE app.schema_migrations SET filename = "
            "'V080__normalize_utc_instants.py' WHERE version = 80",
            0,
            1,
        ),
        (
            "INSERT INTO app.schema_migrations (version, filename, checksum) "
            "VALUES (4, 'V004__unrecognized.sql', 'x')",
            0,
            1,
        ),
    ],
    ids=["missing-last", "behind", "failed-row", "reused-number", "unknown-row"],
)
@pytest.mark.parametrize("read_only", [False, True], ids=["write", "read-only"])
def test_unsupported_history_refused_without_changing_the_file(
    ladder_db_path: Path,
    store: MagicMock,
    damage: str,
    missing: int,
    unknown: int,
    read_only: bool,
) -> None:
    db = _open(ladder_db_path, store)
    db.execute(damage)
    db.close()
    digest = hashlib.sha256(ladder_db_path.read_bytes()).hexdigest()

    with patch("moneybin.schema.init_schemas") as init_schemas:
        with pytest.raises(UnsupportedDatabaseError) as refused:
            _open(ladder_db_path, store, read_only=read_only)
    init_schemas.assert_not_called()

    message = str(refused.value)
    assert f"{missing} absorbed migration(s) not recorded" in message
    assert f"{unknown} recorded row(s)" in message
    assert "fresh profile" in message
    # The old ladder can only add absent rows, so only that history is sent to it.
    revision = load_alpha_baseline().source_revision[:12]
    assert (revision in message) == (unknown == 0)
    assert hashlib.sha256(ladder_db_path.read_bytes()).hexdigest() == digest


def test_refusal_classifies_as_user_error_with_recovery() -> None:
    from moneybin.error_codes import INFRA_DATABASE_BASELINE_UNSUPPORTED
    from moneybin.errors import classify_user_error

    error = classify_user_error(UnsupportedDatabaseError("predates"))
    assert error is not None
    assert error.code == INFRA_DATABASE_BASELINE_UNSUPPORTED
    assert error.hint is not None


def test_retired_filename_is_accepted_and_not_drift(
    ladder_db_path: Path, store: MagicMock
) -> None:
    baseline = load_alpha_baseline()
    db = _open(ladder_db_path, store)
    db.execute(
        "INSERT INTO app.schema_migrations (version, filename, checksum) "
        "VALUES (71, ?, 'historical')",
        [baseline.retired[71]],
    )
    db.close()

    db = _open(ladder_db_path, store)
    try:
        assert MigrationRunner(db).check_drift() == []
    finally:
        db.close()


def test_changed_checksum_warns_without_refusing(
    ladder_db_path: Path, store: MagicMock
) -> None:
    db = _open(ladder_db_path, store)
    db.execute(
        "UPDATE app.schema_migrations SET checksum = 'edited' WHERE version = 40"
    )
    db.close()

    db = _open(ladder_db_path, store)
    try:
        [warning] = MigrationRunner(db).check_drift()
        assert warning.version == 40
        assert "Checksum mismatch" in warning.reason
    finally:
        db.close()


def test_altered_fresh_stamp_warns(tmp_path: Path, store: MagicMock) -> None:
    path = tmp_path / "fresh.duckdb"
    db = _open(path, store)
    db.execute("UPDATE app.schema_migrations SET checksum = 'edited'")
    db.close()

    db = _open(path, store)
    try:
        [warning] = MigrationRunner(db).check_drift()
        assert "Checksum mismatch" in warning.reason
    finally:
        db.close()


def test_post_baseline_file_missing_still_warns(
    tmp_path: Path,
    store: MagicMock,
    ladder_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    next_migration = ladder_dir / "V083__add_probe.sql"
    next_migration.write_text(
        "ALTER TABLE app.user_merchants ADD COLUMN probe INTEGER;"
    )
    start_with_migrations(monkeypatch, ladder_dir)
    path = tmp_path / "fresh.duckdb"
    _open(path, store, upgrade=True).close()
    next_migration.unlink()

    db = _open(path, store)
    try:
        [warning] = MigrationRunner(db).check_drift()
        assert warning.version == 83
        assert "File missing" in warning.reason
    finally:
        db.close()


@pytest.mark.parametrize("path_kind", ["fresh", "ladder"])
def test_next_migration_applies_on_both_paths_and_preserves_content(
    tmp_path: Path,
    store: MagicMock,
    ladder_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
    path_kind: str,
) -> None:
    path = tmp_path / f"{path_kind}.duckdb"
    db = _open(path, store)
    if path_kind == "ladder":
        _as_ladder(db)
    _populate(db)
    before = _content(db)
    db.close()

    (ladder_dir / "V083__add_probe.sql").write_text(
        "ALTER TABLE app.user_merchants ADD COLUMN probe INTEGER DEFAULT 7;"
    )
    start_with_migrations(monkeypatch, ladder_dir)
    for _ in range(2):
        db = _open(path, store, upgrade=True)
        try:
            assert _content(db) == before
            assert db.execute(
                "SELECT DISTINCT probe FROM app.user_merchants"
            ).fetchall() == [(7,)]
            assert db.execute(
                "SELECT count(*) FROM app.schema_migrations WHERE version = 83"
            ).fetchone() == (1,)
        finally:
            db.close()


def test_interrupted_next_migration_rolls_back_and_retries(
    tmp_path: Path,
    store: MagicMock,
    ladder_db_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A process killed mid-migration leaves no trace; the next open applies it."""
    ladder = tmp_path / "killed"
    ladder.mkdir()
    (ladder / "V083__killed_midway.py").write_text(
        textwrap.dedent(
            """
            import os

            def migrate(conn):
                conn.execute("ALTER TABLE app.user_merchants ADD COLUMN probe INTEGER")
                conn.execute("UPDATE app.user_merchants SET probe = 7")
                if os.environ.get("BASELINE_TEST_KILL") == "1":
                    os._exit(9)
            """
        )
    )
    db = _open(ladder_db_path, store)
    before = _content(db)
    db.close()

    child = textwrap.dedent(
        f"""
        import sys
        from pathlib import Path
        from unittest.mock import MagicMock, patch
        from moneybin import migrations
        from moneybin.database import Database

        store = MagicMock()
        store.get_key.return_value = {KEY!r}
        ladder = Path(sys.argv[1])
        with patch.multiple(
            migrations,
            _MIGRATIONS_DIR=ladder,
            _startup_checksums=migrations.snapshot_checksums(ladder),
        ):
            Database(Path(sys.argv[2]), read_only=False, secret_store=store, no_auto_upgrade=False)
        """
    )
    killed = subprocess.run(  # noqa: S603  # fixed interpreter and test-owned arguments
        [sys.executable, "-c", child, str(ladder), str(ladder_db_path)],
        env={**os.environ, "BASELINE_TEST_KILL": "1"},
        capture_output=True,
        timeout=120,
        check=False,
    )
    assert killed.returncode == 9, killed.stderr.decode()[-500:]

    start_with_migrations(monkeypatch, ladder)
    db = _open(ladder_db_path, store, upgrade=True)
    try:
        assert _content(db) == before
        assert db.execute(
            "SELECT success FROM app.schema_migrations WHERE version = 83"
        ).fetchone() == (True,)
        assert db.execute(
            "SELECT DISTINCT probe FROM app.user_merchants"
        ).fetchall() == [(7,)]
    finally:
        db.close()


def test_failed_fresh_stamp_leaves_no_certified_database(
    tmp_path: Path, store: MagicMock
) -> None:
    """Interrupted first creation holds no user data and is refused, not trusted."""
    path = tmp_path / "interrupted.duckdb"
    with patch("moneybin.migrations.stamp_alpha_baseline", side_effect=OSError("kill")):
        with pytest.raises(OSError, match="kill"):
            _open(path, store)

    from moneybin.temporal_contract import UTCUpgradeRequiredError

    with pytest.raises(UTCUpgradeRequiredError):
        _open(path, store)


def test_failed_retired_row_is_refused(ladder_db_path: Path, store: MagicMock) -> None:
    db = _open(ladder_db_path, store)
    db.execute(
        "INSERT INTO app.schema_migrations (version, filename, checksum, success) "
        "VALUES (71, ?, 'historical', FALSE)",
        [load_alpha_baseline().retired[71]],
    )
    db.close()

    with pytest.raises(UnsupportedDatabaseError, match="1 recorded row"):
        _open(ladder_db_path, store)


def test_baseline_instants_stay_within_current_ddl() -> None:
    from moneybin.temporal_contract import (
        _expected_instant_columns,  # pyright: ignore[reportPrivateUsage]  # the guarded inventory
    )

    assert load_alpha_baseline().instant_columns <= _expected_instant_columns()


def test_instant_added_by_next_migration_reaches_the_runner(
    ladder_db_path: Path,
    store: MagicMock,
    ladder_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A schema file gaining an instant must not lock out the database it migrates."""
    from moneybin.temporal_contract import (
        _expected_instant_columns,  # pyright: ignore[reportPrivateUsage]  # the guarded inventory
    )

    added = ("app", "user_merchants", "probe_at")
    (ladder_dir / "V083__add_probe_at.sql").write_text(
        "ALTER TABLE app.user_merchants ADD COLUMN probe_at TIMESTAMPTZ;"
    )
    start_with_migrations(monkeypatch, ladder_dir)
    with patch(
        "moneybin.temporal_contract._expected_instant_columns",
        return_value=_expected_instant_columns() | {added},
    ):
        db = _open(ladder_db_path, store, upgrade=True)
    try:
        assert db.execute(
            "SELECT success FROM app.schema_migrations WHERE version = 83"
        ).fetchone() == (True,)
    finally:
        db.close()


def test_failed_migration_with_unchanged_code_blocks_the_open(
    ladder_db_path: Path,
    store: MagicMock,
    ladder_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from moneybin.migrations import MigrationError

    (ladder_dir / "V083__broken.sql").write_text("THIS IS NOT SQL;")
    start_with_migrations(monkeypatch, ladder_dir)
    for _ in range(2):
        with pytest.raises(MigrationError):
            _open(ladder_db_path, store, upgrade=True)


def test_supported_backup_restores_with_content_intact(
    tmp_path: Path, store: MagicMock, ladder_db_path: Path
) -> None:
    from moneybin.migrations import check_baseline_support
    from moneybin.services.database_restore_service import restore_encrypted_database

    db = _open(ladder_db_path, store)
    expected = _content(db)
    db.close()
    destination = tmp_path / "destination.duckdb"
    _open(destination, store).close()

    restore_encrypted_database(
        ladder_db_path,
        destination,
        secret_store=store,
        backup_path=tmp_path / "original.duckdb",
    )

    db = _open(destination, store)
    try:
        assert _content(db) == expected
        assert check_baseline_support(db) == "absorbed-ladder"
    finally:
        db.close()
