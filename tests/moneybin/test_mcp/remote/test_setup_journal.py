"""Local setup retains exact intended IDs without adopting provider authority."""

from __future__ import annotations

import json
import os
import stat
import subprocess  # noqa: S404  # synthetic crash boundary, no shell
import sys
from pathlib import Path
from typing import Any

import pytest

from moneybin.services.remote_access.models import ProfileBootstrap
from moneybin.services.remote_access.setup_journal import (
    SetupJournal,
    SetupJournalError,
)
from moneybin.services.remote_access.supervisor import ProfileOwnership

pytestmark = pytest.mark.unit

OWNER_ID = "11111111-1111-4111-8111-111111111111"
CLIENT_ID = "22222222-2222-4222-8222-222222222222"


def bootstrap(state_dir: Path, **changes: object) -> ProfileBootstrap:
    return ProfileBootstrap.model_validate({
        "profile_id": "alpha",
        "resource_url": "https://mb-alpha.tailtest.ts.net/mcp",
        "identity_issuer": "https://mb-alpha.tailtest.ts.net:8443",
        "state_dir": state_dir,
        **changes,
    })


def journal_path(state_dir: Path) -> Path:
    return state_dir / "identity-data" / "setup-journal.json"


def create(owner: ProfileOwnership) -> SetupJournal:
    return SetupJournal.create(
        bootstrap=bootstrap(owner.state_dir),
        ownership=owner,
        owner_id=OWNER_ID,
        client_id=CLIENT_ID,
    )


def reopen(owner: ProfileOwnership, **changes: object) -> SetupJournal:
    return SetupJournal.open(
        bootstrap=bootstrap(owner.state_dir, **changes),
        ownership=owner,
    )


def test_restart_reopens_exact_durable_ids_without_authority(tmp_path: Path) -> None:
    state_dir = tmp_path / "alpha"
    with ProfileOwnership(state_dir) as owner:
        record = create(owner)
        assert record.owner_id == OWNER_ID
        assert record.client_id == CLIENT_ID
        assert record.bootstrap == bootstrap(state_dir)
        with pytest.raises((AttributeError, ValueError)):
            record.owner_id = CLIENT_ID  # pyright: ignore[reportAttributeAccessIssue] -- verify frozen record
        assert not hasattr(record, "finalize")
        assert not hasattr(record, "ready")
        contents = journal_path(state_dir).read_bytes()
        assert json.loads(contents) == {
            "version": 1,
            "bootstrap": {
                "profile_id": "alpha",
                "resource_url": "https://mb-alpha.tailtest.ts.net/mcp",
                "identity_issuer": "https://mb-alpha.tailtest.ts.net:8443",
                "state_dir": str(state_dir),
            },
            "owner_id": OWNER_ID,
            "client_id": CLIENT_ID,
        }
        assert journal_path(state_dir).stat().st_mode & 0o777 == 0o600
        assert journal_path(state_dir).stat().st_nlink == 1
        assert journal_path(state_dir).parent.stat().st_mode & 0o777 == 0o700
    with ProfileOwnership(state_dir) as owner:
        resumed = reopen(owner)
        assert resumed == record
        assert journal_path(state_dir).read_bytes() == contents


@pytest.mark.parametrize(
    "changes",
    [
        {"profile_id": "beta"},
        {"resource_url": "https://mb-other.tailtest.ts.net/mcp"},
        {"identity_issuer": "https://mb-other.tailtest.ts.net:8443"},
    ],
)
def test_reopen_refuses_changed_bootstrap_without_rewriting(
    tmp_path: Path, changes: dict[str, object]
) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        create(owner)
        contents = journal_path(owner.state_dir).read_bytes()
        with pytest.raises(SetupJournalError):
            reopen(owner, **changes)
        assert journal_path(owner.state_dir).read_bytes() == contents


@pytest.mark.parametrize("field", ["owner_id", "client_id"])
@pytest.mark.parametrize(
    "value",
    [
        "00000000-0000-0000-0000-000000000000",
        "alias",
        "{11111111-1111-4111-8111-111111111111}",
    ],
)
def test_create_requires_exact_nonzero_uuid_without_writing(
    tmp_path: Path, field: str, value: str
) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        ids = {"owner_id": OWNER_ID, "client_id": CLIENT_ID, field: value}
        with pytest.raises(SetupJournalError):
            SetupJournal.create(
                bootstrap=bootstrap(owner.state_dir), ownership=owner, **ids
            )
        assert not journal_path(owner.state_dir).parent.exists()


@pytest.mark.parametrize("field", ["owner_id", "client_id"])
def test_reopen_refuses_invalid_persisted_id(tmp_path: Path, field: str) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        create(owner)
        path = journal_path(owner.state_dir)
        document = json.loads(path.read_bytes())
        document[field] = "00000000-0000-0000-0000-000000000000"
        contents = json.dumps(document).encode()
        path.write_bytes(contents)
        with pytest.raises(SetupJournalError):
            reopen(owner)
        assert path.read_bytes() == contents


def test_create_coexists_with_private_tailscale_enrollment(tmp_path: Path) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        tailscale = owner.state_dir / "tailscale"
        tailscale.mkdir(mode=0o700)
        enrollment = tailscale / "synthetic-enrollment"
        enrollment.write_text("synthetic provider state")
        create(owner)
        assert reopen(owner).client_id == CLIENT_ID
        assert enrollment.read_text() == "synthetic provider state"


def test_create_retries_exactly_empty_private_identity_directory(
    tmp_path: Path,
) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        journal_path(owner.state_dir).parent.mkdir(mode=0o700)
        create(owner)
        assert reopen(owner).owner_id == OWNER_ID


def test_create_never_adopts_unjournaled_identity_data(tmp_path: Path) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        identity = journal_path(owner.state_dir).parent
        identity.mkdir(mode=0o700)
        unknown = identity / "provider.db"
        unknown.write_bytes(b"synthetic existing provider state")
        with pytest.raises(SetupJournalError):
            create(owner)
        assert unknown.read_bytes() == b"synthetic existing provider state"
        assert not journal_path(owner.state_dir).exists()


def test_create_refuses_unknown_top_level_state(tmp_path: Path) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        unknown = owner.state_dir / "unknown"
        unknown.write_bytes(b"preserve")
        with pytest.raises(SetupJournalError):
            create(owner)
        assert unknown.read_bytes() == b"preserve"
        assert not journal_path(owner.state_dir).parent.exists()


def test_create_refuses_bootstrap_outside_held_ownership(tmp_path: Path) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        with pytest.raises(SetupJournalError):
            SetupJournal.create(
                bootstrap=bootstrap(tmp_path / "beta"),
                ownership=owner,
                owner_id=OWNER_ID,
                client_id=CLIENT_ID,
            )
        assert not journal_path(owner.state_dir).parent.exists()
        assert not (tmp_path / "beta").exists()


def test_create_never_overwrites_existing_journal(tmp_path: Path) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        create(owner)
        contents = journal_path(owner.state_dir).read_bytes()
        with pytest.raises(SetupJournalError):
            create(owner)
        assert journal_path(owner.state_dir).read_bytes() == contents


@pytest.mark.parametrize(
    "contents",
    [
        b"",
        b"{",
        b"null",
        b"[]",
        b'{"version":1,"version":1}',
        b'{"version":NaN}',
        b"\xff",
        b" " * 65537,
        b"[" * 7000 + b"]" * 7000,
    ],
)
def test_corrupt_journal_is_never_replaced(tmp_path: Path, contents: bytes) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        create(owner)
        path = journal_path(owner.state_dir)
        path.write_bytes(contents)
        with pytest.raises(SetupJournalError):
            reopen(owner)
        with pytest.raises(SetupJournalError):
            create(owner)
        assert path.read_bytes() == contents


def test_deep_json_refuses_cleanly_without_rewriting(tmp_path: Path) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        create(owner)
        path = journal_path(owner.state_dir)
        contents = b"[" * 2000 + b"]" * 2000
        path.write_bytes(contents)
        limit = sys.getrecursionlimit()
        try:
            sys.setrecursionlimit(1000)
            with pytest.raises(SetupJournalError):
                reopen(owner)
        finally:
            sys.setrecursionlimit(limit)
        assert path.read_bytes() == contents


def test_reopen_requires_utf8_json(tmp_path: Path) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        create(owner)
        path = journal_path(owner.state_dir)
        contents = path.read_text().encode("utf-16")
        path.write_bytes(contents)
        with pytest.raises(SetupJournalError):
            reopen(owner)
        assert path.read_bytes() == contents


@pytest.mark.parametrize(
    "change",
    [
        {"version": True},
        {"version": 2},
        {"owner_id": 1},
        {"client_id": None},
        {"ready": True},
        {"secret": "synthetic forbidden material"},
    ],
)
def test_reopen_rejects_unknown_or_coerced_document_fields(
    tmp_path: Path, change: dict[str, object]
) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        create(owner)
        path = journal_path(owner.state_dir)
        document = json.loads(path.read_bytes())
        contents = json.dumps({**document, **change}).encode()
        path.write_bytes(contents)
        with pytest.raises(SetupJournalError):
            reopen(owner)
        assert path.read_bytes() == contents


@pytest.mark.parametrize("mode", [0o644, 0o400, 0o660])
def test_reopen_refuses_nonprivate_or_unwritable_file(
    tmp_path: Path, mode: int
) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        create(owner)
        path = journal_path(owner.state_dir)
        contents = path.read_bytes()
        path.chmod(mode)
        with pytest.raises(SetupJournalError):
            reopen(owner)
        assert path.read_bytes() == contents
        assert path.stat().st_mode & 0o777 == mode


def test_reopen_refuses_hardlink_without_changing_either_name(tmp_path: Path) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        create(owner)
        path = journal_path(owner.state_dir)
        other = tmp_path / "other"
        os.link(path, other)
        contents = path.read_bytes()
        with pytest.raises(SetupJournalError):
            reopen(owner)
        assert path.read_bytes() == other.read_bytes() == contents


def test_reopen_refuses_symlink_without_touching_target(tmp_path: Path) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        create(owner)
        path = journal_path(owner.state_dir)
        target = tmp_path / "other"
        path.rename(target)
        path.symlink_to(target)
        contents = target.read_bytes()
        with pytest.raises(SetupJournalError):
            reopen(owner)
        assert target.read_bytes() == contents
        assert path.is_symlink()


def test_reopen_refuses_permissive_parent_without_repair(tmp_path: Path) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        create(owner)
        path = journal_path(owner.state_dir)
        contents = path.read_bytes()
        path.parent.chmod(0o755)
        with pytest.raises(SetupJournalError):
            reopen(owner)
        assert path.read_bytes() == contents
        assert path.parent.stat().st_mode & 0o777 == 0o755


def test_create_refuses_identity_directory_symlink(tmp_path: Path) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        target = tmp_path / "foreign-identity"
        target.mkdir(mode=0o700)
        journal_path(owner.state_dir).parent.symlink_to(
            target, target_is_directory=True
        )
        with pytest.raises(SetupJournalError):
            create(owner)
        assert not list(target.iterdir())
        assert journal_path(owner.state_dir).parent.is_symlink()


def test_failed_file_sync_publishes_nothing_and_retry_retains_intended_ids(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    original_fsync = os.fsync

    def fail_file_sync(descriptor: int) -> None:
        if stat.S_ISREG(os.fstat(descriptor).st_mode):
            raise OSError("synthetic write failure")
        original_fsync(descriptor)

    with ProfileOwnership(tmp_path / "alpha") as owner:
        with monkeypatch.context() as patch:
            patch.setattr(os, "fsync", fail_file_sync)
            with pytest.raises(SetupJournalError):
                create(owner)
        assert not journal_path(owner.state_dir).exists()
        assert not list(journal_path(owner.state_dir).parent.iterdir())
        create(owner)
        resumed = reopen(owner)
        assert (resumed.owner_id, resumed.client_id) == (OWNER_ID, CLIENT_ID)


def test_failed_directory_sync_leaves_only_complete_binding(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    original_fsync = os.fsync

    def fail_published_directory_sync(descriptor: int) -> None:
        if (
            stat.S_ISDIR(os.fstat(descriptor).st_mode)
            and journal_path(tmp_path / "alpha").exists()
        ):
            raise OSError("synthetic directory sync failure")
        original_fsync(descriptor)

    with ProfileOwnership(tmp_path / "alpha") as owner:
        with monkeypatch.context() as patch:
            patch.setattr(os, "fsync", fail_published_directory_sync)
            with pytest.raises(SetupJournalError):
                create(owner)
        record = reopen(owner)
        assert (record.owner_id, record.client_id) == (OWNER_ID, CLIENT_ID)
        assert journal_path(owner.state_dir).stat().st_nlink == 1


def test_interrupted_write_preserves_replacement_temporary_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    original_fsync = os.fsync
    replacement: Path | None = None

    def replace_temporary(descriptor: int) -> None:
        nonlocal replacement
        if stat.S_ISREG(os.fstat(descriptor).st_mode):
            temporary = next(journal_path(tmp_path / "alpha").parent.iterdir())
            temporary.unlink()
            temporary.write_bytes(b"foreign replacement")
            replacement = temporary
            raise OSError("synthetic interrupted write")
        original_fsync(descriptor)

    with ProfileOwnership(tmp_path / "alpha") as owner:
        with monkeypatch.context() as patch:
            patch.setattr(os, "fsync", replace_temporary)
            with pytest.raises(SetupJournalError):
                create(owner)
        assert replacement is not None
        assert replacement.read_bytes() == b"foreign replacement"
        assert not journal_path(owner.state_dir).exists()


def test_ended_ownership_cannot_create_journal(tmp_path: Path) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        pass
    with pytest.raises(SetupJournalError):
        create(owner)
    assert not journal_path(owner.state_dir).parent.exists()


def test_reopen_refuses_foreign_uid_on_actual_journal_handle(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        create(owner)
        path = journal_path(owner.state_dir)
        contents = path.read_bytes()
        inode = path.stat().st_ino
        original_fstat = os.fstat

        def foreign_uid(descriptor: int) -> os.stat_result:
            info = original_fstat(descriptor)
            if info.st_ino != inode:
                return info
            values = list(info)
            values[4] = os.geteuid() + 1
            return os.stat_result(values)

        with monkeypatch.context() as patch:
            patch.setattr(os, "fstat", foreign_uid)
            with pytest.raises(SetupJournalError):
                reopen(owner)
        assert path.read_bytes() == contents


def test_process_exit_after_link_preserves_partial_publication_for_recovery(
    tmp_path: Path,
) -> None:
    program = """
import os, sys
from pathlib import Path
from moneybin.services.remote_access.models import ProfileBootstrap
from moneybin.services.remote_access.setup_journal import SetupJournal
from moneybin.services.remote_access.supervisor import ProfileOwnership
owner = ProfileOwnership.borrow(Path(sys.argv[1]), generation=sys.argv[2], lock_fd=int(sys.argv[3]))
original_link = os.link
def crash_after_link(*args, **kwargs):
    original_link(*args, **kwargs)
    os._exit(73)
os.link = crash_after_link
SetupJournal.create(
    bootstrap=ProfileBootstrap(profile_id="alpha", resource_url="https://mb-alpha.tailtest.ts.net/mcp", identity_issuer="https://mb-alpha.tailtest.ts.net:8443", state_dir=owner.state_dir),
    ownership=owner,
    owner_id="11111111-1111-4111-8111-111111111111",
    client_id="22222222-2222-4222-8222-222222222222",
)
"""
    with ProfileOwnership(tmp_path / "alpha") as owner:
        descriptor = owner.duplicate_lock_fd()
        try:
            result = subprocess.run(  # noqa: S603  # fixed synthetic program and temporary paths
                [
                    sys.executable,
                    "-c",
                    program,
                    str(owner.state_dir),
                    owner.generation,
                    str(descriptor),
                ],
                pass_fds=(descriptor,),
                capture_output=True,
                timeout=10,
                check=False,
            )
        finally:
            os.close(descriptor)
        assert result.returncode == 73, result.stderr
        path = journal_path(owner.state_dir)
        contents = path.read_bytes()
        assert path.stat().st_nlink == 2
        assert json.loads(contents)["owner_id"] == OWNER_ID
        names = set(path.parent.iterdir())
        with pytest.raises(SetupJournalError):
            reopen(owner)
        with pytest.raises(SetupJournalError):
            create(owner)
        assert set(path.parent.iterdir()) == names
        assert path.read_bytes() == contents
        assert path.stat().st_nlink == 2


@pytest.mark.parametrize("target", ["file", "identity", "state"])
def test_reopen_refuses_failed_durability_repair_then_retries_same_ids(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, target: str
) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        create(owner)
        path = journal_path(owner.state_dir)
        contents = path.read_bytes()
        identities = {
            "file": path.stat().st_ino,
            "identity": path.parent.stat().st_ino,
            "state": owner.state_dir.stat().st_ino,
        }
        original_fsync = os.fsync

        def fail_repair(descriptor: int) -> None:
            if os.fstat(descriptor).st_ino == identities[target]:
                raise OSError("synthetic uncertain durability")
            original_fsync(descriptor)

        with monkeypatch.context() as patch:
            patch.setattr(os, "fsync", fail_repair)
            with pytest.raises(SetupJournalError):
                reopen(owner)
        assert path.read_bytes() == contents
        record = reopen(owner)
        assert (record.owner_id, record.client_id) == (OWNER_ID, CLIENT_ID)


def test_empty_identity_retry_requires_state_parent_sync(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        path = journal_path(owner.state_dir)
        path.parent.mkdir(mode=0o700)
        state_inode = owner.state_dir.stat().st_ino
        original_fsync = os.fsync

        def fail_state_sync(descriptor: int) -> None:
            if os.fstat(descriptor).st_ino == state_inode:
                raise OSError("synthetic directory persistence failure")
            original_fsync(descriptor)

        with monkeypatch.context() as patch:
            patch.setattr(os, "fsync", fail_state_sync)
            with pytest.raises(SetupJournalError):
                create(owner)
        assert not path.exists()
        create(owner)
        assert reopen(owner).owner_id == OWNER_ID


def test_reopen_accepts_only_access_time_change_during_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        create(owner)
        path = journal_path(owner.state_dir)
        expected = path.read_bytes()
        inode = path.stat().st_ino
        original_fstat = os.fstat
        calls = 0

        def changing_atime(descriptor: int) -> os.stat_result:
            nonlocal calls
            info = original_fstat(descriptor)
            if info.st_ino != inode:
                return info
            calls += 1
            if calls == 1:
                return info
            values = list(info)
            values[7] = info.st_atime + 1
            return os.stat_result(
                values,
                {"st_mtime_ns": info.st_mtime_ns, "st_ctime_ns": info.st_ctime_ns},
            )

        with monkeypatch.context() as patch:
            patch.setattr(os, "fstat", changing_atime)
            assert reopen(owner).owner_id == OWNER_ID
        assert path.read_bytes() == expected


def test_decoder_recursion_failure_refuses_without_rewriting(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        create(owner)
        path = journal_path(owner.state_dir)
        contents = path.read_bytes()

        def exhausted_decoder(*args: Any, **kwargs: Any) -> Any:
            raise RecursionError("synthetic decoder exhaustion")

        with monkeypatch.context() as patch:
            patch.setattr(json, "loads", exhausted_decoder)
            with pytest.raises(SetupJournalError):
                reopen(owner)
        assert path.read_bytes() == contents


@pytest.mark.parametrize("stage", ["fstat", "fdopen"])
def test_initial_temporary_failure_closes_descriptor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, stage: str
) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        original_fstat = os.fstat
        descriptor: int | None = None

        def fail_fstat(candidate: int) -> os.stat_result:
            nonlocal descriptor
            info = original_fstat(candidate)
            if stat.S_ISREG(info.st_mode) and info.st_size == 0:
                descriptor = candidate
                raise OSError("synthetic fstat failure")
            return info

        def fail_fdopen(candidate: int, *args: Any, **kwargs: Any) -> Any:
            nonlocal descriptor
            descriptor = candidate
            raise OSError("synthetic fdopen failure")

        with monkeypatch.context() as patch:
            patch.setattr(os, stage, fail_fstat if stage == "fstat" else fail_fdopen)
            with pytest.raises(SetupJournalError):
                create(owner)
        assert descriptor is not None
        try:
            with pytest.raises(OSError):
                original_fstat(descriptor)
        finally:
            try:
                os.close(descriptor)
            except OSError:
                pass


def test_temporary_descriptor_stays_open_through_own_name_cleanup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        original_fdopen = os.fdopen
        original_unlink = os.unlink
        descriptor: int | None = None
        checked = False

        def capture_fd(candidate: int, *args: Any, **kwargs: Any) -> Any:
            nonlocal descriptor
            descriptor = candidate
            return original_fdopen(candidate, *args, **kwargs)

        def check_unlink(name: str, *, dir_fd: int | None = None) -> None:
            nonlocal checked
            assert descriptor is not None
            assert (
                os.fstat(descriptor).st_ino
                == os.stat(name, dir_fd=dir_fd, follow_symlinks=False).st_ino
            )
            checked = True
            original_unlink(name, dir_fd=dir_fd)

        with monkeypatch.context() as patch:
            patch.setattr(os, "fdopen", capture_fd)
            patch.setattr(os, "unlink", check_unlink)
            create(owner)
        assert checked
        assert reopen(owner).owner_id == OWNER_ID


@pytest.mark.parametrize("operation", ["create", "open"])
def test_state_parent_sync_failure_preserves_binding_for_durable_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, operation: str
) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        if operation == "open":
            create(owner)
        parent_inode = tmp_path.stat().st_ino
        original_fsync = os.fsync
        parent_descriptor: int | None = None

        def fail_parent_sync(descriptor: int) -> None:
            nonlocal parent_descriptor
            if os.fstat(descriptor).st_ino == parent_inode:
                parent_descriptor = descriptor
                raise OSError("synthetic state name durability failure")
            original_fsync(descriptor)

        with monkeypatch.context() as patch:
            patch.setattr(os, "fsync", fail_parent_sync)
            with pytest.raises(SetupJournalError):
                create(owner) if operation == "create" else reopen(owner)
        assert parent_descriptor is not None
        with pytest.raises(OSError):
            os.fstat(parent_descriptor)
        path = journal_path(owner.state_dir)
        contents = path.read_bytes()
        assert json.loads(contents)["owner_id"] == OWNER_ID
        record = reopen(owner)
        assert (record.owner_id, record.client_id) == (OWNER_ID, CLIENT_ID)
        assert path.read_bytes() == contents


@pytest.mark.parametrize("operation", ["create", "open"])
def test_state_parent_requires_exact_named_state_entry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, operation: str
) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        if operation == "open":
            create(owner)
        unrelated = tmp_path / "other-state"
        unrelated.mkdir(mode=0o700)
        foreign_info = unrelated.stat()
        parent_inode = tmp_path.stat().st_ino
        original_stat = os.stat

        def mismatched_entry(path: Any, *args: Any, **kwargs: Any) -> os.stat_result:
            descriptor = kwargs.get("dir_fd")
            if (
                path == "alpha"
                and descriptor is not None
                and os.fstat(descriptor).st_ino == parent_inode
            ):
                return foreign_info
            return original_stat(path, *args, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(os, "stat", mismatched_entry)
            with pytest.raises(SetupJournalError):
                create(owner) if operation == "create" else reopen(owner)
        path = journal_path(owner.state_dir)
        contents = path.read_bytes()
        assert reopen(owner).client_id == CLIENT_ID
        assert path.read_bytes() == contents
        assert not list(unrelated.iterdir())
