"""Validate and atomically restore encrypted databases with retained recovery evidence."""

from __future__ import annotations

import json
import os
import shutil
import tempfile
import time
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path

import duckdb

from moneybin.config import DEFAULT_WRITE_LOCK_MAX_WAIT_SECONDS
from moneybin.crypto_constants import KEY_NAME
from moneybin.database import Database, copy_database_with_new_key, is_wrong_key_error
from moneybin.db_lock import write_lock
from moneybin.secrets import SecretStore


class BackupKeyMismatchError(Exception):
    """The key that was tried does not decrypt the backup."""


def _fingerprint(path: Path) -> str:
    from moneybin.services.database_restore_lock import fingerprint_file

    return fingerprint_file(path)


def _require_snapshot(path: Path) -> None:
    if Path(str(path) + ".wal").exists():
        raise ValueError(
            "checkpoint_required: close the profile in a compatible MoneyBin "
            "version after a successful checkpoint, then inspect again"
        )


def _unlink_owned(path: Path, identity: os.stat_result) -> None:
    try:
        current = path.lstat()
    except FileNotFoundError:
        return
    if (current.st_dev, current.st_ino) == (identity.st_dev, identity.st_ino):
        path.unlink()
        _sync_directory(path.parent)


def _copy_exclusive(
    source: Path, target: Path, *, remove_on_failure: bool = False
) -> os.stat_result:
    fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    identity = os.fstat(fd)
    try:
        with os.fdopen(fd, "wb") as output, source.open("rb") as input_file:
            shutil.copyfileobj(input_file, output)
            output.flush()
            os.fsync(output.fileno())
        _sync_directory(target.parent)
    except BaseException:
        if remove_on_failure:
            _unlink_owned(target, identity)
        raise
    return identity


def _sync_directory(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _write_journal(path: Path, payload: dict[str, object]) -> None:
    fd, temporary_name = tempfile.mkstemp(
        dir=path.parent, prefix=f".{path.name}-", suffix=".tmp"
    )
    temporary = Path(temporary_name)
    identity = os.fstat(fd)
    try:
        with os.fdopen(fd, "w") as output:
            json.dump(payload, output)
            output.flush()
            os.fsync(output.fileno())
        # Publish complete evidence without replacing another actor's journal.
        os.link(temporary, path)
        _sync_directory(path.parent)
    finally:
        # Published evidence survives even when directory syncing fails.
        _unlink_owned(temporary, identity)


def restore_encrypted_database(
    source: Path,
    destination: Path,
    *,
    secret_store: SecretStore,
    backup_path: Path,
    backup_key: str | None = None,
) -> Path | None:
    """Quiesce the explicitly scoped remote owner before inspecting or replacing data.

    ``backup_key`` decrypts a backup made under another key; the restored data is
    encrypted with the profile's current key.
    """
    from moneybin.services.remote_access.quiescence import (
        mutation_settings,
        quiesce_remote_mutation,
    )

    settings = mutation_settings(profile=secret_store.profile, profile_required=True)
    with quiesce_remote_mutation(settings=settings, database_path=destination):
        if backup_key is None:
            return _restore_encrypted_database(
                source, destination, secret_store=secret_store, backup_path=backup_path
            )
        with _rekeyed_copy(source, backup_key, secret_store) as rekeyed:
            return _restore_encrypted_database(
                rekeyed, destination, secret_store=secret_store, backup_path=backup_path
            )


@contextmanager
def _rekeyed_copy(
    source: Path, backup_key: str, secret_store: SecretStore
) -> Generator[Path, None, None]:
    """Yield a private copy of the backup, re-encrypted with the current key."""
    from moneybin.services.database_restore_lock import encrypted_inspection_snapshot

    _require_snapshot(source)
    with encrypted_inspection_snapshot(source) as (snapshot, _lease):
        rekeyed = snapshot.with_name("rekeyed.duckdb")
        try:
            copy_database_with_new_key(
                snapshot, backup_key, rekeyed, secret_store.get_key(KEY_NAME)
            )
        except duckdb.Error as e:
            if is_wrong_key_error(e):
                raise BackupKeyMismatchError from None
            raise
        yield rekeyed


def _restore_encrypted_database(
    source: Path,
    destination: Path,
    *,
    secret_store: SecretStore,
    backup_path: Path,
) -> Path | None:
    """Validate the backup before retaining/replacing an exclusively held target."""
    from contextlib import ExitStack

    from moneybin.services.database_restore_lock import (
        encrypted_inspection_snapshot,
        exclusive_source,
    )

    source, destination = source.resolve(), destination.resolve()
    if source == destination:
        raise ValueError("restore_source_is_destination")
    _require_snapshot(source)
    with encrypted_inspection_snapshot(source) as (inspection_path, inspection_lease):
        source_fingerprint = inspection_lease.fingerprint
        try:
            with Database(inspection_path, read_only=True, secret_store=secret_store):
                pass
        except duckdb.Error as e:
            if is_wrong_key_error(e):
                raise BackupKeyMismatchError from None
            raise
    candidate = destination.with_name(
        f"{destination.stem}.restore-{source_fingerprint[:16]}.duckdb"
    )
    journal = destination.with_name(destination.name + ".restore-promotion.json")
    with ExitStack() as stack:
        # Consistent ordering avoids inverted cross-profile writer locks.
        for path in sorted({source, destination}):
            stack.enter_context(
                write_lock(
                    path,
                    deadline=time.monotonic() + DEFAULT_WRITE_LOCK_MAX_WAIT_SECONDS,
                    operation_type="backup",
                )
            )
        source_lease = stack.enter_context(exclusive_source(source))
        if source_lease.fingerprint != source_fingerprint:
            raise ValueError("stale_preflight")
        if candidate.exists() or journal.exists():
            raise ValueError("recovery_required")
        destination_lease = (
            stack.enter_context(exclusive_source(destination))
            if destination.exists()
            else None
        )
        candidate_identity = _copy_exclusive(source, candidate, remove_on_failure=True)
        try:
            with Database(candidate, read_only=True, secret_store=secret_store):
                pass
            if _fingerprint(candidate) != source_fingerprint:
                raise ValueError("copy_verification_failed")
            if destination_lease is None:
                # link is an atomic create-if-absent: a concurrent creator wins
                # without its bytes being overwritten.
                with exclusive_source(candidate) as candidate_lease:
                    candidate_lease.publish(destination)
                return None
            backup_path.parent.mkdir(parents=True, exist_ok=True)
            _copy_exclusive(destination, backup_path, remove_on_failure=True)
            if _fingerprint(backup_path) != destination_lease.fingerprint:
                raise ValueError("copy_verification_failed")
            _write_journal(
                journal,
                {
                    "source_fingerprint": destination_lease.fingerprint,
                    "candidate_fingerprint": source_fingerprint,
                    "backup_path": str(backup_path.resolve()),
                },
            )
            destination_lease.promote(candidate, fingerprint=source_fingerprint)
            journal.unlink()
            _sync_directory(destination.parent)
            return backup_path
        finally:
            # Once journaled, the candidate belongs to the recovery protocol.
            if not journal.exists():
                _unlink_owned(candidate, candidate_identity)


def recover_restore(destination: Path) -> None:
    """Quiesce the selected remote owner before changing retained recovery evidence."""
    from moneybin.services.remote_access.quiescence import (
        mutation_settings,
        quiesce_remote_mutation,
    )

    settings = mutation_settings()
    with quiesce_remote_mutation(settings=settings, database_path=destination):
        _recover_restore(destination)


def _recover_restore(destination: Path) -> None:
    """Acknowledge an interrupted completed restore only with matching evidence."""
    from moneybin.services.database_restore_lock import exclusive_source

    destination = destination.resolve()
    journal = destination.with_name(destination.name + ".restore-promotion.json")
    payload = json.loads(journal.read_text())
    with (
        write_lock(
            destination,
            deadline=time.monotonic() + DEFAULT_WRITE_LOCK_MAX_WAIT_SECONDS,
            operation_type="backup",
        ),
        exclusive_source(destination) as lease,
    ):
        if lease.fingerprint != payload.get("candidate_fingerprint"):
            raise ValueError("promotion_not_completed_original_retained")
        backup = Path(payload["backup_path"])
        if _fingerprint(backup) != payload.get("source_fingerprint"):
            raise ValueError("recovery_evidence_mismatch")
        journal.unlink()
        _sync_directory(destination.parent)
