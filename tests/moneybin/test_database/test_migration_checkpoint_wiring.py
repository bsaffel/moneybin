"""Verify Database wiring emits a checkpoint after migrations apply.

Pins the wiring between MigrationRunner.apply_all() and
Database.checkpoint("post_migration") on the write-mode init path. A
no-op open (already-migrated DB) must NOT increment the counter — that
would dilute the dashboard signal for "a real migration ran here."
"""

from __future__ import annotations

from pathlib import Path
from unittest.mock import MagicMock

import pytest

from moneybin.database import Database
from moneybin.db_lock import CheckpointReason
from moneybin.metrics.registry import DB_CHECKPOINT_TOTAL
from tests.moneybin.db_helpers import start_with_migrations


def test_checkpoint_fires_after_migrations_apply(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The post_migration checkpoint fires after applying pending migrations.

    Verifies the counter increments at least once after a first-init write
    open that runs the migration runner.
    """
    before = DB_CHECKPOINT_TOTAL.labels(reason="post_migration")._value.get()  # type: ignore[reportPrivateUsage,reportUnknownMemberType]  # testing prometheus internals
    mock_store = MagicMock()
    mock_store.get_key.return_value = "mig-checkpoint-key"
    # A fresh baseline applies nothing, so a post-baseline migration must exist.
    ladder = tmp_path / "ladder"
    ladder.mkdir()
    (ladder / "V999__checkpoint_probe.sql").write_text("SELECT 1;")
    start_with_migrations(monkeypatch, ladder)
    database = Database(
        tmp_path / "mig.duckdb",
        read_only=False,
        secret_store=mock_store,
        no_auto_upgrade=False,
    )
    try:
        after = DB_CHECKPOINT_TOTAL.labels(reason="post_migration")._value.get()  # type: ignore[reportPrivateUsage,reportUnknownMemberType]  # testing prometheus internals
        assert after >= before + 1, (
            "Post-migration checkpoint did not fire after Database init "
            "with migrations enabled."
        )
    finally:
        database.close()


def test_checkpoint_does_not_fire_when_no_migrations_pending(
    tmp_path: Path,
) -> None:
    """Re-opening a fully-migrated DB must not increment the counter."""
    mock_store = MagicMock()
    mock_store.get_key.return_value = "mig-checkpoint-key"
    # First open: runs migrations.
    db1 = Database(
        tmp_path / "mig.duckdb",
        read_only=False,
        secret_store=mock_store,
        no_auto_upgrade=False,
    )
    db1.close()
    before = DB_CHECKPOINT_TOTAL.labels(reason="post_migration")._value.get()  # type: ignore[reportPrivateUsage,reportUnknownMemberType]  # testing prometheus internals
    # Second open: nothing to migrate.
    db2 = Database(
        tmp_path / "mig.duckdb",
        read_only=False,
        secret_store=mock_store,
        no_auto_upgrade=False,
    )
    try:
        after = DB_CHECKPOINT_TOTAL.labels(reason="post_migration")._value.get()  # type: ignore[reportPrivateUsage,reportUnknownMemberType]  # testing prometheus internals
        assert after == before
    finally:
        db2.close()


def test_checkpoint_failure_during_init_does_not_fail_open(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A post_migration checkpoint failure is logged, not propagated.

    The migrations have already committed by the time the checkpoint runs, so a
    CHECKPOINT failure must not tear down the connection and surface a spurious
    migration-failed error to the caller — same durability-hint contract as
    TransformService.apply.
    """
    mock_store = MagicMock()
    mock_store.get_key.return_value = "mig-checkpoint-key"

    real_checkpoint = Database.checkpoint

    def flaky_checkpoint(self: Database, reason: CheckpointReason) -> None:
        if reason == "post_migration":
            raise RuntimeError("CHECKPOINT blew up")
        real_checkpoint(self, reason)

    monkeypatch.setattr(Database, "checkpoint", flaky_checkpoint)

    # no_auto_upgrade=False -> migrations run -> post_migration checkpoint fires
    # and raises -> the failure must be swallowed so init still returns a usable
    # connection rather than raising.
    database = Database(
        tmp_path / "mig.duckdb",
        read_only=False,
        secret_store=mock_store,
        no_auto_upgrade=False,
    )
    try:
        assert database.execute("SELECT 1").fetchone() == (1,)
    finally:
        database.close()
