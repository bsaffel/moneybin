"""A write open checkpoints after migrations apply, and only then."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import MagicMock

import pytest

from moneybin.database import Database
from moneybin.db_lock import CheckpointReason
from tests.moneybin.db_helpers import start_with_migrations


@pytest.fixture
def checkpoints(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Record the reason of every checkpoint while still running it."""
    reasons: list[str] = []
    real_checkpoint = Database.checkpoint

    def spy(self: Database, reason: CheckpointReason) -> None:
        reasons.append(reason)
        real_checkpoint(self, reason)

    monkeypatch.setattr(Database, "checkpoint", spy)
    return reasons


def test_checkpoint_fires_after_migrations_apply(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, checkpoints: list[str]
) -> None:
    """The post_migration checkpoint fires after applying pending migrations."""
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
    database.close()
    assert "post_migration" in checkpoints


def test_checkpoint_does_not_fire_when_no_migrations_pending(
    tmp_path: Path, checkpoints: list[str]
) -> None:
    """Re-opening a fully migrated database applies nothing to checkpoint."""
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
    checkpoints.clear()
    # Second open: nothing to migrate.
    db2 = Database(
        tmp_path / "mig.duckdb",
        read_only=False,
        secret_store=mock_store,
        no_auto_upgrade=False,
    )
    db2.close()
    assert "post_migration" not in checkpoints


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
