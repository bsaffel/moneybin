"""Database migration system — discovery, tracking, and execution.

Migrations are versioned SQL or Python files that apply schema changes to
MoneyBin's DuckDB database. The MigrationRunner receives an open database
connection from Database.__init__() and is encryption-unaware.

Migration files live in src/moneybin/sql/migrations/ and follow Flyway
naming: V<NNN>__<snake_case>.{sql,py} (3+ digit version, double underscore).
"""

from __future__ import annotations

import hashlib
import importlib.metadata
import importlib.util
import json
import logging
import re
import time
from dataclasses import dataclass
from functools import cache
from pathlib import Path
from typing import TYPE_CHECKING, Literal

import duckdb

from moneybin.errors import exception_origin
from moneybin.tables import SCHEMA_MIGRATIONS, VERSIONS

if TYPE_CHECKING:
    from datetime import datetime

    from moneybin.database import Database


logger = logging.getLogger(__name__)

_MIGRATIONS_DIR = Path(__file__).resolve().parent / "sql" / "migrations"
_BASELINE_MANIFEST = _MIGRATIONS_DIR / "alpha_baseline.json"

# V<3+ digits>__<snake_case>.<sql|py>
_MIGRATION_PATTERN = re.compile(r"^V(\d{3,})__(\w+)\.(sql|py)$")


def snapshot_checksums(directory: Path) -> dict[str, str]:
    """Map each migration filename in *directory* to its SHA-256."""
    return {
        path.name: hashlib.sha256(path.read_bytes()).hexdigest()
        for path in directory.glob("V*")
        if _MIGRATION_PATTERN.match(path.name)
    }


# The migrations this process's code was written against, read once at import.
_startup_checksums = snapshot_checksums(_MIGRATIONS_DIR)

# Truncated SHA-256 length used for content_hash. 16 hex chars (64 bits) per
# .claude/rules/identifiers.md "Content Hashes" — readable in logs, ample
# collision margin across the small migration ladder.
_CONTENT_HASH_LEN = 16


def short_hash(content: bytes) -> str:
    """Return the 16-hex-char truncated SHA-256 used for content_hash."""
    return hashlib.sha256(content).hexdigest()[:_CONTENT_HASH_LEN]


@dataclass(frozen=True)
class Migration:
    """A single migration file with parsed metadata.

    Attributes:
        version: Monotonic integer parsed from filename prefix.
        name: Snake-case description parsed from filename.
        filename: Full filename including extension.
        checksum: Lowercase hex SHA-256 of file contents.
        content: Raw file bytes (cached from discovery to avoid re-reads).
        path: Absolute path to the migration file.
        file_type: File extension — "sql" or "py".
    """

    version: int
    name: str
    filename: str
    checksum: str
    content: bytes
    path: Path
    file_type: str

    @classmethod
    def from_file(cls, path: Path) -> Migration:
        """Parse a migration file path into a Migration instance.

        Args:
            path: Path to a migration file.

        Returns:
            Parsed Migration with computed checksum.

        Raises:
            ValueError: If the filename doesn't match the expected pattern.
        """
        match = _MIGRATION_PATTERN.match(path.name)
        if not match:
            raise ValueError(
                f"Migration filename '{path.name}' does not match "
                f"expected pattern V<NNN>__<snake_case>.{{sql,py}}"
            )
        version = int(match.group(1))
        name = match.group(2)
        file_type = match.group(3)
        content = path.read_bytes()
        checksum = hashlib.sha256(content).hexdigest()
        return cls(
            version=version,
            name=name,
            filename=path.name,
            checksum=checksum,
            content=content,
            path=path,
            file_type=file_type,
        )


def discover_migrations(migrations_dir: Path | None = None) -> list[Migration]:
    """Discover and parse all migration files in the migrations directory.

    Args:
        migrations_dir: Directory to scan. Defaults to the built-in
            sql/migrations/ directory.

    Returns:
        List of Migration objects sorted by version number.

    Raises:
        ValueError: If duplicate version numbers are found.
    """
    directory = migrations_dir or _MIGRATIONS_DIR
    if not directory.exists():
        return []

    migrations: list[Migration] = []
    for path in directory.iterdir():
        if not path.is_file():
            continue
        if not _MIGRATION_PATTERN.match(path.name):
            continue
        migrations.append(Migration.from_file(path))

    seen: dict[int, str] = {}
    for m in migrations:
        if m.version in seen:
            raise ValueError(
                f"Duplicate migration version {m.version}: "
                f"'{seen[m.version]}' and '{m.filename}'"
            )
        seen[m.version] = m.filename

    migrations.sort(key=lambda m: m.version)
    return migrations


class MigrationError(Exception):
    """Raised when a migration fails to apply.

    ``migration`` is the file that failed. ``str()`` can carry engine text, so
    a user-facing surface builds its message from the filename. ``retryable`` is
    False when this install has no such file, so only another version can help.
    """

    def __init__(
        self, message: str, *, migration: str | None = None, retryable: bool = True
    ) -> None:
        """Store the message, the failed file's name and whether it can be retried."""
        super().__init__(message)
        self.migration = migration
        self.retryable = retryable


class MigrationRestartRequiredError(Exception):
    """The database needs a migration that arrived after this process started."""

    def __init__(self, migration: str) -> None:
        """Store the filename of the migration this process must not run."""
        super().__init__(
            "MoneyBin was updated while this process was running, so it did not "
            f"apply the new database update {migration}. "
            "Restart the app or server that is running MoneyBin, then try again."
        )
        self.migration = migration


BaselineOrigin = Literal["fresh-baseline", "absorbed-ladder"]


class UnsupportedDatabaseError(Exception):
    """The database did not reach the alpha endpoint this install can adopt."""


@dataclass(frozen=True)
class AlphaBaseline:
    """The recorded alpha endpoint: what the baseline DDL absorbed.

    Attributes:
        version: Baseline version, the last absorbed migration.
        filename: Tracking-row name stamped on fresh databases.
        source_revision: Last commit that still shipped the absorbed files.
        checksum: SHA-256 of the manifest, stored on the fresh stamp row.
        absorbed: Absorbed version to its ``(filename, sha256)``.
        retired: Renumbered version to the filename old rows may still carry.
        instant_columns: ``(schema, table, column)`` instants the baseline requires.
    """

    version: int
    filename: str
    source_revision: str
    checksum: str
    absorbed: dict[int, tuple[str, str]]
    retired: dict[int, str]
    instant_columns: frozenset[tuple[str, str, str]]


@cache
def load_alpha_baseline() -> AlphaBaseline:
    """Read the alpha endpoint manifest shipped beside the migrations."""
    raw = _BASELINE_MANIFEST.read_bytes()
    manifest = json.loads(raw)
    return AlphaBaseline(
        version=manifest["version"],
        filename=manifest["filename"],
        source_revision=manifest["source_revision"],
        checksum=hashlib.sha256(raw).hexdigest(),
        absorbed={
            entry["version"]: (entry["filename"], entry["sha256"])
            for entry in manifest["absorbed"]
        },
        retired={entry["version"]: entry["filename"] for entry in manifest["retired"]},
        instant_columns=frozenset(
            (schema, table, column)
            for schema, table, column in manifest["instant_columns"]
        ),
    )


def check_baseline_support(db: Database) -> BaselineOrigin:
    """Refuse a database outside the alpha endpoint, using reads only.

    Filenames are compared as well as versions: alpha numbers were reassigned
    during development, so a row at a version can record a different migration.

    Returns:
        ``"fresh-baseline"`` or ``"absorbed-ladder"``.

    Raises:
        UnsupportedDatabaseError: The history doesn't prove the alpha endpoint.
    """
    baseline = load_alpha_baseline()
    try:
        rows = db.execute(
            f"SELECT version, filename, success FROM {SCHEMA_MIGRATIONS.full_name} "  # noqa: S608  # TableRef constant
            "WHERE version <= ?",
            [baseline.version],
        ).fetchall()
    except duckdb.CatalogException:
        rows = []
    if [tuple(row) for row in rows] == [(baseline.version, baseline.filename, True)]:
        return "fresh-baseline"

    recorded = {version: (filename, success) for version, filename, success in rows}
    absent = [version for version in baseline.absorbed if version not in recorded]
    conflicting = [
        version
        for version, row in recorded.items()
        if row
        != (
            (baseline.absorbed[version][0], True)
            if version in baseline.absorbed
            else (baseline.retired.get(version), True)
        )
    ]
    if not absent and not conflicting:
        return "absorbed-ladder"
    # The old ladder only adds absent rows; it can't repair a row that disagrees.
    bring_forward = (
        f"open a copy with revision {baseline.source_revision[:12]} so its "
        f"migrations reach V{baseline.version:03d} and retry, or "
        if not conflicting
        else ""
    )
    raise UnsupportedDatabaseError(
        f"This database predates or differs from the V{baseline.version:03d} alpha "
        f"baseline ({len(absent)} absorbed migration(s) not recorded, "
        f"{len(conflicting)} recorded row(s) failed or unrecognized). Nothing was "
        f"changed. Restore a backup taken at the baseline, {bring_forward}create a "
        "fresh profile."
    )


def stamp_alpha_baseline(db: Database) -> None:
    """Record that a just-created schema already contains the baseline."""
    baseline = load_alpha_baseline()
    db.execute(
        f"INSERT INTO {SCHEMA_MIGRATIONS.full_name} "  # noqa: S608  # TableRef constant, values parameterized
        "(version, filename, checksum, success, execution_ms, content_hash) "
        "VALUES (?, ?, ?, TRUE, 0, ?)",
        [
            baseline.version,
            baseline.filename,
            baseline.checksum,
            baseline.checksum[:_CONTENT_HASH_LEN],
        ],
    )


@dataclass
class MigrationResult:
    """Summary of a migration batch run.

    Attributes:
        applied_count: Number of migrations successfully applied.
        failed_migration: Filename of the failed migration, if any.
        error_message: Human-readable details for display to the user. Can
            carry engine error text, so it is never logged.
        log_message: The same failure in a form that is safe to log.
        retryable: False when this install lacks the failed migration's file.
    """

    applied_count: int = 0
    failed_migration: str | None = None
    error_message: str | None = None
    log_message: str | None = None
    retryable: bool = True

    @property
    def failed(self) -> bool:
        """Whether any migration failed."""
        return self.failed_migration is not None or self.error_message is not None

    def log_failure(self) -> None:
        """Log the failure details with standard icon formatting."""
        name = self.failed_migration or "stuck migration"
        msg = self.log_message or f"Migration {name} failed"
        logger.error(f"❌ {msg}")
        logger.info("💡 See logs for details")
        logger.error("🐛 Report issues at https://github.com/bsaffel/moneybin/issues")


@dataclass(frozen=True)
class DriftWarning:
    """Warning about a migration file that has changed since it was applied.

    Attributes:
        version: Migration version number.
        filename: Migration filename.
        reason: Human-readable explanation of the drift.
    """

    version: int
    filename: str
    reason: str


@dataclass(frozen=True)
class AppliedMigration:
    """A migration record from the tracking table.

    Attributes:
        version: Migration version number.
        filename: Migration filename.
        success: Whether the migration succeeded.
        execution_ms: Execution time in milliseconds (may be None).
        applied_at: Timestamp when the migration was applied.
    """

    version: int
    filename: str
    success: bool
    execution_ms: int | None
    applied_at: datetime


class MigrationRunner:
    """Discovers and applies database migrations.

    Receives an open Database instance — encryption-unaware. Follows
    the service pattern: business logic only, no connection management.

    Args:
        db: Open Database instance.
        migrations_dir: Directory containing migration files. Defaults
            to the built-in sql/migrations/ directory.
    """

    def __init__(
        self,
        db: Database,
        *,
        migrations_dir: Path | None = None,
    ) -> None:
        """Initialize the runner."""
        self._db = db
        self._migrations_dir = migrations_dir or _MIGRATIONS_DIR
        # The manifest describes only the shipped ladder, not a custom directory.
        self._baseline = None if migrations_dir else load_alpha_baseline()
        self._cached_migrations: list[Migration] | None = None

    @property
    def _migrations(self) -> list[Migration]:
        """Lazily discover and cache migration files."""
        if self._cached_migrations is None:
            self._cached_migrations = discover_migrations(self._migrations_dir)
        return self._cached_migrations

    def check_drift(self) -> list[DriftWarning]:
        """Check for checksum drift between applied migrations and current files.

        Returns:
            List of DriftWarning for files that have changed or gone missing.
        """
        applied_rows = self._db.execute(
            f"SELECT version, filename, checksum FROM {SCHEMA_MIGRATIONS.full_name} "  # noqa: S608  # TableRef constant
            "WHERE success = TRUE"
        ).fetchall()
        if not applied_rows:
            return []

        current_files: dict[int, Migration] = {m.version: m for m in self._migrations}

        warnings: list[DriftWarning] = []
        for version, filename, stored_checksum in applied_rows:
            if self._baseline is not None and version <= self._baseline.version:
                warning = self._baseline_drift(version, filename, stored_checksum)
                if warning is not None:
                    warnings.append(warning)
            elif version not in current_files:
                warnings.append(
                    DriftWarning(
                        version=version,
                        filename=filename,
                        reason=(
                            f"File missing — {filename} was applied but no longer"
                            " exists on disk"
                        ),
                    )
                )
            elif current_files[version].checksum != stored_checksum:
                warnings.append(
                    DriftWarning(
                        version=version,
                        filename=filename,
                        reason=(
                            f"Checksum mismatch — {filename} has been modified"
                            " since it was applied"
                        ),
                    )
                )

        return warnings

    def _baseline_drift(
        self, version: int, filename: str, stored_checksum: str
    ) -> DriftWarning | None:
        """Compare a row at or below the baseline with the recorded manifest."""
        baseline = self._baseline
        assert baseline is not None  # noqa: S101  # only called when a baseline is set
        if baseline.retired.get(version) == filename:
            return None
        if filename == baseline.filename:
            expected: str | None = baseline.checksum
        else:
            absorbed = baseline.absorbed.get(version)
            expected = absorbed[1] if absorbed and absorbed[0] == filename else None
        if expected is None:
            return DriftWarning(
                version=version,
                filename=filename,
                reason=f"Unknown history — {filename} is not in the alpha baseline",
            )
        if expected != stored_checksum:
            return DriftWarning(
                version=version,
                filename=filename,
                reason=(
                    f"Checksum mismatch — {filename} differs from the version"
                    " absorbed by the alpha baseline"
                ),
            )
        return None

    def _stuck_blocker(
        self,
        *,
        version: int,
        filename: str,
        stored_hash: str | None,
        migration: Migration | None,
    ) -> MigrationError | None:
        """Classify a stuck (success=false) row.

        Returns ``None`` when the row is self-heal-eligible (a migration body
        whose hash no longer matches the recorded failure). Returns a ready-to-
        raise ``MigrationError`` for the unrecoverable cases: matching hash,
        NULL hash (pre-V013), and missing file.
        """
        if migration is None:
            return MigrationError(
                f"Stuck migration: {filename} (version {version}) failed "
                f"previously and the migration file no longer exists on disk. "
                f"Delete the row from app.schema_migrations or restore the file.",
                migration=filename,
                retryable=False,
            )
        if stored_hash is None:
            return MigrationError(
                f"Stuck migration: {filename} (version {version}) failed "
                f"previously (existing row has no content_hash; pre-dates "
                f"self-heal). Manually clear the row if the code has been fixed.",
                migration=filename,
            )
        if stored_hash == short_hash(migration.content):
            return MigrationError(
                f"Stuck migration: {filename} (version {version}) failed "
                f"previously with the same code (hash {stored_hash}). Run "
                "'moneybin db migrate apply' to try it again.",
                migration=filename,
            )
        return None

    def check_restart_required(self, *, fresh: bool = False) -> None:
        """Refuse needed migrations this process's code was not started with.

        Reads only. ``pending()`` can't stand in: it hides a failed row whose
        file is unchanged. ``fresh`` means the database has no history yet, so
        only the baseline it is about to be stamped with counts as applied.

        The startup snapshot covers the shipped directory only, so a custom
        ``migrations_dir`` with files of its own is always refused.

        Raises:
            MigrationRestartRequiredError: A migration without a success row was
                added or changed after startup.
        """
        if fresh:
            applied = {load_alpha_baseline().version}
        else:
            rows = self._db.execute(
                f"SELECT version FROM {SCHEMA_MIGRATIONS.full_name} WHERE success"  # noqa: S608  # TableRef constant
            ).fetchall()
            applied = {version for (version,) in rows}
        for migration in self._migrations:
            if (
                migration.version not in applied
                and _startup_checksums.get(migration.filename) != migration.checksum
            ):
                raise MigrationRestartRequiredError(migration.filename)

    def check_stuck(self) -> None:
        """Raise for stuck rows the runner can't self-heal.

        Self-heal-eligible rows are skipped — ``apply_one`` clears them on
        retry.
        """
        rows = self._db.execute(
            f"SELECT version, filename, content_hash FROM {SCHEMA_MIGRATIONS.full_name} "  # noqa: S608  # TableRef constant
            "WHERE success = FALSE ORDER BY version"
        ).fetchall()
        if not rows:
            return

        files_by_version = {m.version: m for m in self._migrations}
        for version, filename, stored_hash in rows:
            blocker = self._stuck_blocker(
                version=version,
                filename=filename,
                stored_hash=stored_hash,
                migration=files_by_version.get(version),
            )
            if blocker is not None:
                raise blocker

    def clear_failures(self) -> None:
        """Forget recorded failures so the next run retries them.

        Safe because a failed migration rolled back: the row is all it left. A
        failure whose file is gone keeps its row, since nothing would retry it.
        """
        self._db.execute(
            f"DELETE FROM {SCHEMA_MIGRATIONS.full_name} "  # noqa: S608  # TableRef constant
            "WHERE success = FALSE AND list_contains(?, version)",
            [[m.version for m in self._migrations]],
        )

    def can_retry(self, version: int) -> bool:
        """Whether this install has the file for migration *version*."""
        return any(m.version == version for m in self._migrations)

    def has_failed_rows(self) -> bool:
        """Whether a failed attempt must be surfaced or healed on this open."""
        row = self._db.execute(
            f"SELECT 1 FROM {SCHEMA_MIGRATIONS.full_name} WHERE success = FALSE LIMIT 1"  # noqa: S608  # TableRef constant
        ).fetchone()
        return row is not None

    def applied_details(self) -> list[AppliedMigration]:
        """Return full details of all applied migrations, ordered by version.

        Returns:
            List of AppliedMigration records.
        """
        rows = self._db.execute(
            "SELECT version, filename, success, execution_ms, applied_at "  # noqa: S608  # TableRef constant
            f"FROM {SCHEMA_MIGRATIONS.full_name} ORDER BY version"
        ).fetchall()
        return [
            AppliedMigration(
                version=row[0],
                filename=row[1],
                success=row[2],
                execution_ms=row[3],
                applied_at=row[4],
            )
            for row in rows
        ]

    def pending(self) -> list[Migration]:
        """Return migrations needing application, sorted by version.

        Includes never-applied migrations and self-heal-eligible stuck
        migrations (failure row present with a content_hash that no longer
        matches the file body). Excludes successful runs and unrecoverable
        stuck rows — check_stuck() raises for those before apply_all gets
        here.
        """
        rows = self._db.execute(
            f"SELECT version, success, content_hash FROM {SCHEMA_MIGRATIONS.full_name}"  # noqa: S608  # TableRef constant
        ).fetchall()
        state_by_version: dict[int, tuple[bool, str | None]] = {
            row[0]: (row[1], row[2]) for row in rows
        }

        result: list[Migration] = []
        for migration in self._migrations:
            state = state_by_version.get(migration.version)
            if state is None:
                result.append(migration)
                continue
            success, stored_hash = state
            if success:
                continue
            # Stuck row — include only when self-heal can clear it. Conservative
            # for standalone callers; apply_one re-validates before clearing.
            if stored_hash is not None and stored_hash != short_hash(migration.content):
                result.append(migration)
        return result

    def _record_migration(
        self,
        migration: Migration,
        *,
        success: bool,
        elapsed_ms: int,
    ) -> None:
        """Write a row to the migration tracking table.

        Args:
            migration: The migration being recorded.
            success: Whether the migration succeeded.
            elapsed_ms: Execution time in milliseconds.
        """
        self._db.execute(
            f"INSERT INTO {SCHEMA_MIGRATIONS.full_name} "  # noqa: S608  # TableRef constant, values parameterized
            "(version, filename, checksum, success, execution_ms, content_hash) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            [
                migration.version,
                migration.filename,
                migration.checksum,
                success,
                elapsed_ms,
                short_hash(migration.content),
            ],
        )

    def apply_one(self, migration: Migration) -> None:
        """Apply a single migration within a transaction.

        Idempotent on success: a recorded success row makes this a no-op.
        Self-healing on failure: if a previous attempt left a success=false
        row but the migration body has changed since that failure, the
        stale row is cleared and the migration is retried once. A matching
        hash (or a legacy NULL hash) preserves the guard and raises
        MigrationError so a human can decide.

        Args:
            migration: The migration to apply.

        Raises:
            MigrationError: If a stuck row blocks the retry, or if the
                migration itself fails.
        """
        existing = self._db.execute(
            f"SELECT success, content_hash FROM {SCHEMA_MIGRATIONS.full_name} WHERE version = ?",  # noqa: S608  # TableRef constant
            [migration.version],
        ).fetchone()
        if existing is not None:
            success, stored_hash = existing
            if success:
                logger.debug(
                    f"Migration V{migration.version:03d} already applied, skipping"
                )
                return
            blocker = self._stuck_blocker(
                version=migration.version,
                filename=migration.filename,
                stored_hash=stored_hash,
                migration=migration,
            )
            if blocker is not None:
                raise blocker
            # Hash mismatch — maintainer has shipped a fix since the failure.
            # Clear the stale row outside the migration transaction so the
            # retry sees a clean slate. A failed retry records a fresh
            # success=false row with the new hash; the next attempt against
            # newer code will self-heal again.
            logger.info(
                f"Migration V{migration.version:03d} previously failed but body "
                f"has changed (old hash {stored_hash} → new "
                f"{short_hash(migration.content)}); clearing failure record "
                f"and retrying."
            )
            self._db.execute(
                f"DELETE FROM {SCHEMA_MIGRATIONS.full_name} WHERE version = ?",  # noqa: S608  # TableRef constant
                [migration.version],
            )

        logger.debug(f"Applying migration {migration.filename}")
        start = time.monotonic()

        try:
            self._db.execute("BEGIN TRANSACTION")

            if migration.file_type == "sql":
                self._db.execute(migration.content.decode())
            else:
                self._execute_python_migration(migration)

            elapsed_ms = int((time.monotonic() - start) * 1000)

            # Record success inside the transaction so DDL and tracking
            # are committed atomically — prevents orphaned DDL on crash.
            self._record_migration(migration, success=True, elapsed_ms=elapsed_ms)
            self._db.execute("COMMIT")
            logger.debug(f"Applied {migration.filename} in {elapsed_ms}ms")

        except (
            Exception
        ) as exc:  # must catch all to record failure and re-raise as MigrationError
            elapsed_ms = int((time.monotonic() - start) * 1000)
            try:
                self._db.execute("ROLLBACK")
            except Exception:  # noqa: S110  # rollback is best-effort; original exc re-raised below
                pass

            try:
                self._record_migration(migration, success=False, elapsed_ms=elapsed_ms)
            except (
                Exception
            ):  # failure tracking is best-effort; original exc re-raised below
                logger.warning("Failed to record migration failure in tracking table")
            raise MigrationError(
                f"Migration {migration.filename} failed: {exc}"
            ) from exc

    def apply_all(self) -> MigrationResult:
        """Apply all pending migrations in version order.

        Returns:
            MigrationResult with counts and failure info.
        """
        try:
            self.check_stuck()
        except MigrationError as exc:
            # Stuck-row messages are written here and carry no engine text.
            return MigrationResult(
                failed_migration=exc.migration,
                error_message=str(exc),
                log_message=str(exc),
                retryable=exc.retryable,
            )

        pending = self.pending()
        if not pending:
            logger.debug("No pending migrations")
            return MigrationResult()

        result = MigrationResult()
        for migration in pending:
            try:
                self.apply_one(migration)
                result.applied_count += 1
            except MigrationError as exc:
                result.failed_migration = migration.filename
                result.error_message = str(exc)
                cause = exc.__cause__ or exc
                result.log_message = (
                    f"Migration {migration.filename} failed: "
                    f"{type(cause).__name__} at {exception_origin(cause)}"
                )
                break

        return result

    def _execute_python_migration(self, migration: Migration) -> None:
        """Import and execute a Python migration's migrate() function.

        Args:
            migration: A Python migration file.

        Raises:
            MigrationError: If the module lacks a migrate() function or cannot
                be loaded.
        """
        spec = importlib.util.spec_from_file_location(
            f"migration_v{migration.version}", migration.path
        )
        if spec is None:
            raise MigrationError(f"Cannot load Python migration {migration.filename}")
        module = importlib.util.module_from_spec(spec)
        # Run the bytes check_restart_required() compared; the file may have
        # changed since.
        code = compile(
            migration.content, str(migration.path), "exec", dont_inherit=True
        )
        exec(code, module.__dict__)  # noqa: S102  # shipped migration file, not user input

        migrate_fn = getattr(module, "migrate", None)
        if migrate_fn is None:
            raise MigrationError(
                f"Python migration {migration.filename} has no migrate() function"
            )
        migrate_fn(self._db.conn)


# app.versions component holding the model definitions last built in full.
TRANSFORMS_COMPONENT = "transforms"


def get_current_versions(db: Database) -> dict[str, str]:
    """Read all component versions from app.versions.

    Args:
        db: Open Database instance.

    Returns:
        Dict mapping component name to version string.
    """
    rows = db.execute(
        f"SELECT component, version FROM {VERSIONS.full_name}"  # noqa: S608  # TableRef constant
    ).fetchall()
    return {row[0]: row[1] for row in rows}


def record_version(db: Database, component: str, version: str) -> None:
    """Record or update a component version in app.versions.

    If the component already has the same version, this is a no-op.
    If the version has changed, previous_version is updated.

    Args:
        db: Open Database instance.
        component: Component identifier (e.g. 'moneybin', 'sqlmesh').
        version: Current version string.
    """
    existing = db.execute(
        f"SELECT version FROM {VERSIONS.full_name} WHERE component = ?",  # noqa: S608  # TableRef constant
        [component],
    ).fetchone()

    if existing is None:
        db.execute(
            f"INSERT INTO {VERSIONS.full_name} (component, version) VALUES (?, ?)",  # noqa: S608  # TableRef constant
            [component, version],
        )
        logger.debug(f"Recorded {component} version {version} (first install)")
    elif existing[0] != version:
        db.execute(
            f"UPDATE {VERSIONS.full_name} SET previous_version = version, "  # noqa: S608  # TableRef constant
            "version = ?, updated_at = CURRENT_TIMESTAMP WHERE component = ?",
            [version, component],
        )
        logger.debug(f"Updated {component} version {existing[0]} -> {version}")


def _read_sqlmesh_state_versions(
    db: Database,
) -> tuple[int, str | None, str | None] | None:
    """Read SQLMesh's durable state versions, or None if state is uninitialized.

    Reads the persistent ``moneybin.sqlmesh._versions`` table with a plain
    SELECT (read-only safe) rather than constructing a SQLMesh ``Context`` —
    status must stay cheap and must not fork a worker pool. Returns
    ``(schema_version, sqlmesh_version, sqlglot_version)``; ``None`` when no
    SQLMesh plan has ever populated the state.
    """
    # Scope the existence probe to the current (moneybin) catalog: an in-process
    # memory.sqlmesh._versions can otherwise satisfy the probe while the SELECT
    # below reads the persistent table — the exact catalog split this guards.
    exists = db.execute(
        "SELECT 1 FROM information_schema.tables "
        "WHERE table_catalog = current_database() "
        "AND table_schema = 'sqlmesh' AND table_name = '_versions'"
    ).fetchone()
    if not exists:
        return None
    row = db.execute(
        "SELECT schema_version, sqlmesh_version, sqlglot_version FROM sqlmesh._versions"
    ).fetchone()
    if row is None or row[0] is None:
        return None
    return int(row[0]), row[1], row[2]


def sqlmesh_state_assessment(db: Database) -> tuple[str | None, bool]:
    """Assess SQLMesh's durable state against the installed package.

    Returns ``(drift_message, needs_migration)``. ``needs_migration`` is True
    only when the state is *behind* the package (a migrate can advance it) —
    never when it is *ahead* (that needs a package upgrade, not a migration), so
    ``db migrate apply`` must gate on ``needs_migration``, not on the message.

    The state read happens first so a database with no SQLMesh state (the common
    case) short-circuits before importing sqlmesh — keeping ``db migrate status``
    cheap and cold-start-clean. sqlmesh being unimportable (or lacking installed
    distribution metadata) degrades to "no drift" rather than raising into the CLI.
    """
    state = _read_sqlmesh_state_versions(db)
    if state is None:
        return None, False
    try:
        from sqlmesh.core.state_sync.base import SCHEMA_VERSION
        from sqlmesh.utils import major_minor

        installed_pkg = importlib.metadata.version("sqlmesh")
        installed_sqlglot = importlib.metadata.version("sqlglot")
    except (ImportError, importlib.metadata.PackageNotFoundError):
        return None, False

    schema_version, sqlmesh_version, sqlglot_version = state
    if schema_version < SCHEMA_VERSION:
        return (
            f"Transform state schema (v{schema_version}) is behind the schema "
            f"this install supports (v{SCHEMA_VERSION}). "
            "Run `moneybin db migrate apply` to migrate the state.",
            True,
        )
    if schema_version > SCHEMA_VERSION:
        return (
            f"Transform state schema (v{schema_version}) is ahead of the schema "
            f"this install supports (v{SCHEMA_VERSION}). Upgrade MoneyBin to match.",
            False,
        )

    # Schema is current. Mirror SQLMesh's own get_versions(validate=True), which
    # also fails transforms on any SQLMesh *or* SQLGlot major/minor mismatch
    # (either direction) — a sqlglot-only bump breaks refresh while the schema
    # number is unchanged. With the schema current, ctx.migrate() re-stamps the
    # version row (StateMigrator._apply_migrations counts a SQLGlot mismatch as
    # work, so migrate() skips its early-return and calls update_versions), so
    # any such drift is repairable via `db migrate apply`.
    sqlmesh_mismatch = sqlmesh_version is not None and major_minor(
        sqlmesh_version
    ) != major_minor(installed_pkg)
    sqlglot_mismatch = sqlglot_version is not None and major_minor(
        sqlglot_version
    ) != major_minor(installed_sqlglot)
    if sqlmesh_mismatch or sqlglot_mismatch:
        # The engine/parser split is diagnostic, so the versions stay. Their
        # vendor names do not: the user's action is the same either way, and
        # requirement 17 keeps a dependency the user never chose out of the
        # message they read.
        parts: list[str] = []
        if sqlmesh_mismatch:
            parts.append(
                f"transform engine state {sqlmesh_version} vs installed {installed_pkg}"
            )
        if sqlglot_mismatch:
            parts.append(
                f"SQL parser state {sqlglot_version} vs installed {installed_sqlglot}"
            )
        return (
            f"Transform state library version drift ({'; '.join(parts)}). "
            "Run `moneybin db migrate apply` to migrate the state.",
            True,
        )
    return None, False


def sqlmesh_state_drift(db: Database) -> str | None:
    """Return a drift message when SQLMesh's durable state is out of sync.

    The SQLMesh analogue of ``check_drift()`` for MoneyBin migrations: a
    dependency bump can advance the installed sqlmesh package past the schema
    version recorded in the database's SQLMesh state, at which point every
    refresh/transform fails validation until the state is migrated.
    ``moneybin db migrate status`` surfaces this; ``moneybin db migrate apply``
    repairs it (``Database.repair_sqlmesh_state()``). Returns ``None`` when the
    state is current or has not been initialized.
    """
    return sqlmesh_state_assessment(db)[0]
