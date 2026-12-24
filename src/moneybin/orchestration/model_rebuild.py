"""Rebuild the calculated tables when an upgrade changed how they are built.

Migrations bring stored tables current on open; nothing there rebuilds the
SQLMesh models. :func:`rebuild_outdated_models` is registered with
``register_model_rebuild_hook``, so it runs on a process's first database open
whichever surface opened it.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING

from moneybin import database
from moneybin.database import (
    DatabaseLockError,
    DatabaseNotInitializedError,
    SchemaDriftError,
)

if TYPE_CHECKING:
    from moneybin.database import Database

logger = logging.getLogger(__name__)

# How long to wait for another process that is already rebuilding this profile.
# Must stay under the MCP host's initialize timeout: the MCP TypeScript SDK's
# default request timeout, which Claude Desktop uses, is 60 s. Deliberately not
# a setting, for the reason the 10 s write-lock ceiling isn't one
# (database-writer-coordination.md): the bound comes from the host's protocol
# timeout rather than from anything a user tunes, so a host shipping a shorter
# one is a change to this line, not a knob to turn.
_PEER_REBUILD_WAIT_SECONDS = 45.0
_PEER_REBUILD_POLL_SECONDS = 0.5


def models_outdated(db: Database) -> bool:
    """Whether the built models predate the definitions this install ships.

    A profile that was never built is not outdated: its first refresh builds it.
    Creating a profile plans the seeds, so a prod environment alone is no build.
    """
    from moneybin.migrations import TRANSFORMS_COMPONENT, get_current_versions
    from moneybin.services.restate import has_prod_environment
    from moneybin.sqlmesh_registry import model_presence, project_fingerprint

    if database.check_core_schema_drift(db):
        return True
    if get_current_versions(db).get(TRANSFORMS_COMPONENT) == project_fingerprint():
        return False
    return has_prod_environment(db) and not model_presence(db).never_built


def rebuild_outdated_models(*, announce: Callable[[str], None] = logger.info) -> None:
    """Rebuild this profile's models if an upgrade left them outdated.

    ``announce`` tells the user why the command is about to pause.

    MCP hosts routinely start several servers on one profile at once, and a
    rebuild holds the database read-write, which blocks the others' reads too.
    A process that finds another one rebuilding waits for it and re-checks
    instead of failing at the default lock wait. Any other lock holder still
    fails at the default wait.

    Raises:
        SchemaDriftError: The rebuild failed, or left the tables outdated.
        DatabaseLockError: Another process held the database for too long.
    """
    db_path = database.get_settings().database.path
    deadline = time.monotonic() + _PEER_REBUILD_WAIT_SECONDS
    while True:
        if not _wait_out_peer_rebuild(db_path, deadline, announce):
            raise DatabaseLockError(
                "Another MoneyBin process was still updating the database "
                f"after {_PEER_REBUILD_WAIT_SECONDS:.0f}s. Retry once it "
                "finishes; run 'moneybin db ps' for details."
            )
        try:
            _check_and_rebuild(announce)
            return
        except DatabaseLockError:
            # A rebuild that started after the wait above blocked this open;
            # loop back to wait it out. Any other holder fails fast.
            if not _peer_rebuild_running(db_path):
                raise


def _peer_rebuild_running(db_path: Path) -> bool:
    from moneybin.db_lock import live_writer

    writer = live_writer(db_path)
    return writer is not None and writer["operation_type"] == "transform_apply"


def _wait_out_peer_rebuild(
    db_path: Path, deadline: float, announce: Callable[[str], None]
) -> bool:
    """Poll until no peer rebuild holds the lock; False if ``deadline`` passes."""
    waiting = False
    while _peer_rebuild_running(db_path):
        if not waiting:
            announce(
                "⏳ Another MoneyBin process is updating this profile's database; "
                "waiting for it to finish."
            )
            waiting = True
        if time.monotonic() >= deadline:
            return False
        time.sleep(_PEER_REBUILD_POLL_SECONDS)
    return True


def _check_and_rebuild(announce: Callable[[str], None]) -> None:
    try:
        with database.get_database(read_only=True) as db:
            if not models_outdated(db):
                return
    except DatabaseNotInitializedError:
        # The caller's own open reports a missing database with better advice.
        return

    from moneybin.orchestration.refresh import refresh

    with database.get_database(read_only=False, operation_type="transform_apply") as db:
        # A peer may have rebuilt between the check above and this lock.
        if not models_outdated(db):
            return
        announce(
            "⚙️  MoneyBin was updated. Rebuilding your calculated tables; "
            "this can take a minute."
        )
        result = refresh(db, steps=["transform"], actor="system:model_rebuild")
    if not result.applied:
        failure = result.error or next(
            (f"{stage.step}: {stage.error}" for stage in result.stages if stage.error),
            "transform did not run",
        )
        raise SchemaDriftError(f"Rebuild after an update failed: {failure}")

    with database.get_database(read_only=True) as db:
        if models_outdated(db):
            tables = ", ".join(sorted(database.check_core_schema_drift(db))) or "all"
            raise SchemaDriftError(
                f"Tables are still outdated after a rebuild: {tables}"
            )
    announce("✅ Calculated tables are up to date")
