"""Profile ownership excludes competing processes and unsafe runtime paths."""

from __future__ import annotations

import fcntl
import os
import subprocess  # noqa: S404  # fixed synthetic child programs, no shell
import sys
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path

import pytest

from moneybin.services.remote_access.supervisor import (
    ProfileOwnership,
    ProfileOwnershipError,
)

pytestmark = pytest.mark.unit

_HOLD = """
import sys
from pathlib import Path
from moneybin.services.remote_access.supervisor import ProfileOwnership
with ProfileOwnership(Path(sys.argv[1])):
    print('owned', flush=True)
    sys.stdin.readline()
"""


@contextmanager
def holding_process(state_dir: Path) -> Generator[subprocess.Popen[str]]:
    child = subprocess.Popen(  # noqa: S603  # fixed Python program and synthetic path
        [sys.executable, "-c", _HOLD, str(state_dir)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert child.stdout is not None
        assert child.stdout.readline().strip() == "owned"
        yield child
    finally:
        if child.poll() is None:
            child.kill()
        child.communicate(timeout=5)


def bind_socket(directory: Path, name: str) -> None:
    subprocess.run(  # noqa: S603  # fixed synthetic program and owned test paths
        [
            sys.executable,
            "-c",
            "import os,socket,sys; os.chdir(sys.argv[1]); "
            "endpoint=socket.socket(socket.AF_UNIX); endpoint.bind(sys.argv[2])",
            str(directory),
            name,
        ],
        check=True,
    )


def test_duplicate_profile_process_is_denied(tmp_path: Path) -> None:
    state = tmp_path / "alpha"
    with holding_process(state):
        with pytest.raises(ProfileOwnershipError):
            with ProfileOwnership(state):
                pytest.fail("A second process acquired the same profile")


def test_different_profile_processes_are_independent(tmp_path: Path) -> None:
    with holding_process(tmp_path / "alpha"):
        with ProfileOwnership(tmp_path / "beta") as owner:
            assert owner.runtime_dir.parent == tmp_path / "beta"


def test_owner_crash_releases_os_lock(tmp_path: Path) -> None:
    state = tmp_path / "alpha"
    with holding_process(state) as child:
        child.kill()
        child.wait(timeout=5)
        with ProfileOwnership(state):
            pass


def test_private_runtime_paths_and_permissions(tmp_path: Path) -> None:
    state = tmp_path / "alpha"
    with ProfileOwnership(state) as owner:
        runtime = owner.runtime_dir
        assert runtime.parent == state
        assert runtime.name.startswith("runtime-")
        assert state.stat().st_uid == os.geteuid()
        assert state.stat().st_mode & 0o777 == 0o700
        assert runtime.stat().st_mode & 0o777 == 0o700
        assert (state / "ownership.lock").stat().st_mode & 0o777 == 0o600
        assert owner.endpoint_path("mcp.sock") == runtime / "mcp.sock"
    assert not runtime.exists()
    assert (state / "ownership.lock").is_file()


def test_existing_state_ownership_never_creates_a_missing_root(tmp_path: Path) -> None:
    state = tmp_path / "missing"
    with pytest.raises(ProfileOwnershipError):
        ProfileOwnership(state, create=False)
    assert not state.exists()
    state.mkdir(mode=0o700)
    with ProfileOwnership(state, create=False) as owner:
        assert owner.runtime_dir.is_dir()
    assert not owner.runtime_dir.exists()


@pytest.mark.parametrize(
    "name", ["../escape", "/absolute/escape", ".", "..", "a/b", ""]
)
def test_endpoint_path_rejects_traversal(tmp_path: Path, name: str) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        with pytest.raises(ProfileOwnershipError):
            owner.endpoint_path(name)


def test_endpoint_path_refuses_existing_symlink(tmp_path: Path) -> None:
    target = tmp_path / "keep"
    target.write_text("unrelated")
    with ProfileOwnership(tmp_path / "alpha") as owner:
        (owner.runtime_dir / "mcp.sock").symlink_to(target)
        with pytest.raises(ProfileOwnershipError):
            owner.endpoint_path("mcp.sock")
    assert target.read_text() == "unrelated"


def test_owned_socket_cleanup_preserves_other_generation(tmp_path: Path) -> None:
    state = tmp_path / "alpha"
    unrelated = state / "runtime-unrelated"
    with ProfileOwnership(state) as owner:
        unrelated.mkdir(mode=0o700)
        keep = unrelated / "keep"
        keep.write_text("unrelated")
        path = owner.endpoint_path("mcp.sock")
        bind_socket(path.parent, path.name)
    assert keep.read_text() == "unrelated"


def test_stale_cleanup_preserves_replacement_generation(tmp_path: Path) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        original = owner.runtime_dir
        renamed = original.with_name("retired")
        original.rename(renamed)
        original.mkdir(mode=0o700)
        replacement = original / "keep"
        replacement.write_text("replacement")
    assert replacement.read_text() == "replacement"
    assert renamed.exists()


@pytest.mark.parametrize("location", ["ancestor", "final"])
def test_symlink_directories_are_rejected(tmp_path: Path, location: str) -> None:
    actual = tmp_path / "actual"
    actual.mkdir(mode=0o700)
    link = tmp_path / "link"
    link.symlink_to(actual, target_is_directory=True)
    state = link / "alpha" if location == "ancestor" else link
    with pytest.raises(ProfileOwnershipError):
        with ProfileOwnership(state):
            pass
    assert list(actual.iterdir()) == []


@pytest.mark.parametrize("location", ["ancestor", "final"])
def test_unsafe_directory_permissions_are_rejected(
    tmp_path: Path, location: str
) -> None:
    unsafe = tmp_path / "unsafe"
    unsafe.mkdir(mode=0o777)
    unsafe.chmod(0o777)
    state = unsafe / "alpha" if location == "ancestor" else unsafe
    with pytest.raises(ProfileOwnershipError):
        with ProfileOwnership(state):
            pass


@pytest.mark.parametrize("kind", ["symlink", "hardlink", "fifo", "directory", "socket"])
def test_unsafe_lock_files_are_rejected(tmp_path: Path, kind: str) -> None:
    state = tmp_path / "alpha"
    state.mkdir(mode=0o700)
    lock = state / "ownership.lock"
    target = tmp_path / "keep"
    target.write_text("unrelated")
    target.chmod(0o600)
    if kind == "symlink":
        lock.symlink_to(target)
    elif kind == "hardlink":
        os.link(target, lock)
    elif kind == "fifo":
        os.mkfifo(lock)
    elif kind == "directory":
        lock.mkdir()
    else:
        bind_socket(lock.parent, lock.name)
    with pytest.raises(ProfileOwnershipError):
        with ProfileOwnership(state):
            pass
    assert target.read_text() == "unrelated"


def test_lock_inode_is_retained_and_only_exclusive_owner_updates_generation(
    tmp_path: Path,
) -> None:
    state = tmp_path / "alpha"
    state.mkdir(mode=0o700)
    lock = state / "ownership.lock"
    previous = "retained lock inode with prior metadata longer than the generation"
    lock.write_text(previous)
    lock.chmod(0o600)
    inode = lock.stat().st_ino
    descriptor = os.open(lock, os.O_RDWR)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(ProfileOwnershipError):
            ProfileOwnership(state)
        assert lock.read_text() == previous
        assert lock.stat().st_ino == inode
    finally:
        os.close(descriptor)
    with ProfileOwnership(state) as first:
        first_record = first.generation.encode("ascii") + b"\n"
        assert lock.read_bytes() == first_record
        assert lock.stat().st_ino == inode
        with pytest.raises(ProfileOwnershipError):
            ProfileOwnership(state)
        assert lock.read_bytes() == first_record
        assert lock.stat().st_ino == inode
    assert lock.stat().st_ino == inode
    assert lock.read_bytes() == first_record
    with ProfileOwnership(state) as second:
        assert second.generation != first.generation
        assert lock.read_bytes() == second.generation.encode("ascii") + b"\n"
        assert lock.stat().st_ino == inode
    assert lock.stat().st_ino == inode


def test_release_requires_owned_children_to_be_reaped(tmp_path: Path) -> None:
    owner = ProfileOwnership(tmp_path / "alpha")
    with holding_process(tmp_path / "beta") as child:
        owner.register_child(child)
        with pytest.raises(ProfileOwnershipError, match="children"):
            owner.close()
        with pytest.raises(ProfileOwnershipError):
            with ProfileOwnership(tmp_path / "alpha"):
                pass
        child.kill()
        child.wait(timeout=5)
        owner.close()
    with ProfileOwnership(tmp_path / "alpha"):
        pass


def test_state_directory_must_be_absolute() -> None:
    with pytest.raises(ProfileOwnershipError):
        ProfileOwnership(Path("relative-state"))


def test_replaced_state_directory_cannot_redirect_endpoint(tmp_path: Path) -> None:
    state = tmp_path / "alpha"
    with ProfileOwnership(state) as owner:
        state.rename(tmp_path / "retired-state")
        state.mkdir(mode=0o700)
        owner.runtime_dir.mkdir(mode=0o700)
        with pytest.raises(ProfileOwnershipError):
            owner.endpoint_path("mcp.sock")
    assert owner.runtime_dir.exists()


def test_runtime_symlink_replacement_is_never_followed(tmp_path: Path) -> None:
    target = tmp_path / "unrelated"
    target.mkdir(mode=0o700)
    keep = target / "keep"
    keep.write_text("unrelated")
    with ProfileOwnership(tmp_path / "alpha") as owner:
        runtime = owner.runtime_dir
        runtime.rename(runtime.with_name("retired"))
        runtime.symlink_to(target, target_is_directory=True)
        with pytest.raises(ProfileOwnershipError):
            owner.endpoint_path("mcp.sock")
    assert keep.read_text() == "unrelated"
    assert runtime.is_symlink()


@pytest.mark.parametrize(
    "name", ["mcp.sock", "identity.sock", "pocket.sock", "control.sock"]
)
@pytest.mark.parametrize("kind", ["socket", "symlink", "file"])
def test_stable_backend_collision_fails_closed(
    tmp_path: Path, name: str, kind: str
) -> None:
    state = tmp_path / "alpha"
    state.mkdir(mode=0o700)
    path = state / name
    if kind == "socket":
        bind_socket(state, name)
    elif kind == "symlink":
        path.symlink_to(tmp_path / "unrelated")
    else:
        path.write_text("unowned")
    inode = path.lstat().st_ino
    with pytest.raises(ProfileOwnershipError):
        ProfileOwnership(state)
    assert path.lstat().st_ino == inode


def test_private_registration_retires_both_endpoints_after_shutdown(
    tmp_path: Path,
) -> None:
    with ProfileOwnership(tmp_path / "registration") as owner:
        provider = owner.backend_path("pocket.sock")
        node = owner.endpoint_path("tailscale.sock")
        for path in (provider, node):
            bind_socket(path.parent, path.name)
            owner.record_socket(path)
        owner.retire_provider_socket()
        assert not provider.exists() and not node.exists()
        owner.assert_authority_bootstrap()


def test_owned_stable_socket_is_removed_after_shutdown(tmp_path: Path) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        path = owner.backend_path("mcp.sock")
        assert path == tmp_path / "alpha" / "mcp.sock"
        bind_socket(path.parent, path.name)
        owner.record_socket(path)
    assert not path.exists()


def test_socket_cleanup_preserves_replaced_inode(tmp_path: Path) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        path = owner.backend_path("identity.sock")
        bind_socket(path.parent, path.name)
        owner.record_socket(path)
        path.rename(path.with_name("retired.sock"))
        bind_socket(path.parent, path.name)
        replacement = path.lstat().st_ino
    assert path.lstat().st_ino == replacement


def test_unknown_runtime_entry_is_never_unlinked(tmp_path: Path) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        path = owner.runtime_dir / "unowned.sock"
        bind_socket(path.parent, path.name)
        inode = path.lstat().st_ino
    assert path.lstat().st_ino == inode


def test_duplicate_lock_fd_remains_exclusive_until_last_close(tmp_path: Path) -> None:
    state = tmp_path / "alpha"
    owner = ProfileOwnership(state)
    descriptor = owner.duplicate_lock_fd()
    try:
        owner.close()
        with pytest.raises(ProfileOwnershipError):
            ProfileOwnership(state)
    finally:
        os.close(descriptor)
    with ProfileOwnership(state):
        pass


def test_bootstrap_allows_only_current_empty_runtime_and_lock(tmp_path: Path) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        owner.assert_bootstrap_empty()


@pytest.mark.parametrize("location", ["state", "runtime"])
def test_bootstrap_rejects_unknown_files(tmp_path: Path, location: str) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        directory = owner.state_dir if location == "state" else owner.runtime_dir
        keep = directory / "unrelated"
        keep.write_text("unrelated")
        with pytest.raises(ProfileOwnershipError):
            owner.assert_bootstrap_empty()
    assert keep.read_text() == "unrelated"


def test_replaced_lock_file_invalidates_owner_operations(tmp_path: Path) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        lock = owner.state_dir / "ownership.lock"
        lock.rename(lock.with_name("retired.lock"))
        lock.touch(mode=0o600)
        with pytest.raises(ProfileOwnershipError):
            owner.duplicate_lock_fd()


def test_operator_socket_validation_does_not_claim_or_mutate(tmp_path: Path) -> None:
    from moneybin.services.remote_access.supervisor import validate_control_socket

    with ProfileOwnership(tmp_path / "alpha") as owner:
        path = owner.backend_path("control.sock")
        bind_socket(path.parent, path.name)
        owner.record_socket(path)
        assert validate_control_socket(owner.state_dir) == path
        with pytest.raises(ProfileOwnershipError):
            ProfileOwnership(owner.state_dir)


@pytest.mark.parametrize("kind", ["file", "symlink", "absent"])
def test_operator_socket_validation_rejects_non_socket(
    tmp_path: Path, kind: str
) -> None:
    from moneybin.services.remote_access.supervisor import validate_control_socket

    state = tmp_path / "alpha"
    state.mkdir(mode=0o700)
    path = state / "control.sock"
    if kind == "file":
        path.touch()
    elif kind == "symlink":
        path.symlink_to(tmp_path / "elsewhere")
    with pytest.raises(ProfileOwnershipError):
        validate_control_socket(state)


def test_read_only_state_validation_does_not_create_directory(tmp_path: Path) -> None:
    from moneybin.services.remote_access.supervisor import validate_state_directory

    state = tmp_path / "alpha"
    with pytest.raises(ProfileOwnershipError):
        validate_state_directory(state)
    assert not state.exists()
    state.mkdir(mode=0o700)
    validate_state_directory(state)
    assert list(state.iterdir()) == []


def test_read_only_state_validation_rejects_unsafe_directory(tmp_path: Path) -> None:
    from moneybin.services.remote_access.supervisor import validate_state_directory

    state = tmp_path / "alpha"
    state.mkdir(mode=0o755)
    state.chmod(0o755)
    with pytest.raises(ProfileOwnershipError):
        validate_state_directory(state)


def test_borrowed_close_preserves_primary_runtime_and_socket(tmp_path: Path) -> None:
    with ProfileOwnership(tmp_path / "alpha") as primary:
        path = primary.endpoint_path("identity.sock")
        bind_socket(path.parent, path.name)
        primary.record_socket(path)
        borrowed = ProfileOwnership.borrow(
            primary.state_dir,
            generation=primary.generation,
            lock_fd=primary.duplicate_lock_fd(),
        )
        borrowed.record_socket(path)
        assert (
            borrowed.endpoint_path("worker.sock") == primary.runtime_dir / "worker.sock"
        )
        borrowed.close()
        assert path.is_socket()
        assert primary.runtime_dir.is_dir()
        with pytest.raises(ProfileOwnershipError):
            ProfileOwnership(primary.state_dir)
    assert not path.exists()


def test_borrow_rejects_existing_runtime_from_an_older_generation(
    tmp_path: Path,
) -> None:
    with ProfileOwnership(tmp_path / "alpha") as primary:
        stale_generation = "b" * 32
        (primary.state_dir / f"runtime-{stale_generation}").mkdir(mode=0o700)
        with pytest.raises(ProfileOwnershipError):
            ProfileOwnership.borrow(
                primary.state_dir,
                generation=stale_generation,
                lock_fd=primary.duplicate_lock_fd(),
            )


@pytest.mark.parametrize("record", [b"", b"b" * 32 + b"\n", b"x" * 100, b"\x00"])
def test_borrow_rejects_corrupted_generation_record(
    tmp_path: Path, record: bytes
) -> None:
    with ProfileOwnership(tmp_path / "alpha") as primary:
        (primary.state_dir / "ownership.lock").write_bytes(record)
        with pytest.raises(ProfileOwnershipError):
            ProfileOwnership.borrow(
                primary.state_dir,
                generation=primary.generation,
                lock_fd=primary.duplicate_lock_fd(),
            )


def test_generation_record_preserves_shared_descriptor_offset_and_lock_inode(
    tmp_path: Path,
) -> None:
    with ProfileOwnership(tmp_path / "alpha") as primary:
        lock = primary.state_dir / "ownership.lock"
        inode = lock.stat().st_ino
        assert lock.read_bytes() == primary.generation.encode("ascii") + b"\n"
        descriptor = primary.duplicate_lock_fd()
        os.lseek(descriptor, 7, os.SEEK_SET)
        borrowed = ProfileOwnership.borrow(
            primary.state_dir, generation=primary.generation, lock_fd=descriptor
        )
        assert os.lseek(descriptor, 0, os.SEEK_CUR) == 7
        borrowed.close()
        assert lock.stat().st_ino == inode


@pytest.mark.parametrize("operation", ["pwrite", "short_write", "ftruncate", "fsync"])
def test_generation_write_failure_releases_lock_and_refuses_startup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, operation: str
) -> None:
    def fail(*_: object) -> int:
        if operation == "short_write":
            return 1
        raise OSError("synthetic disk failure")

    state = tmp_path / "alpha"
    with monkeypatch.context() as patch:
        patch.setattr(os, "pwrite" if operation == "short_write" else operation, fail)
        with pytest.raises(ProfileOwnershipError):
            ProfileOwnership(state)
        assert not list(state.glob("runtime-*"))
        assert {path.name for path in state.iterdir()} == {"ownership.lock"}
        descriptor = os.open(state / "ownership.lock", os.O_RDWR)
        generation = (state / "ownership.lock").read_text().strip() or "a" * 32
        with pytest.raises(ProfileOwnershipError):
            ProfileOwnership.borrow(state, generation=generation, lock_fd=descriptor)
        with pytest.raises(OSError):
            os.fstat(descriptor)
    with ProfileOwnership(state):
        pass


def test_authority_bootstrap_admits_only_known_private_provider_directories(
    tmp_path: Path,
) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        owner.assert_authority_bootstrap()
        for name in ("tailscale", "identity-data", "authority"):
            (owner.state_dir / name).mkdir(mode=0o700)
        (owner.state_dir / "tailscale" / "tailscaled.state").write_text("synthetic")
        (owner.state_dir / "identity-data" / "identity.db").write_text("synthetic")
        owner.assert_authority_bootstrap()
        with pytest.raises(ProfileOwnershipError):
            owner.assert_bootstrap_empty()


@pytest.mark.parametrize(
    "kind",
    ["unknown", "legacy", "symlink", "mode", "authority", "runtime", "socket", "lock"],
)
def test_authority_bootstrap_rejects_unsafe_or_occupied_namespaces(
    tmp_path: Path, kind: str
) -> None:
    with ProfileOwnership(tmp_path / "alpha") as owner:
        if kind == "unknown":
            (owner.state_dir / "config.json").write_text("synthetic")
        elif kind == "legacy":
            (owner.state_dir / "cache.db").touch()
        elif kind == "symlink":
            (owner.state_dir / "tailscale").symlink_to(
                owner.runtime_dir, target_is_directory=True
            )
        elif kind == "mode":
            (owner.state_dir / "identity-data").mkdir(mode=0o755)
            (owner.state_dir / "identity-data").chmod(0o755)
        elif kind == "authority":
            directory = owner.state_dir / "authority"
            directory.mkdir(mode=0o700)
            (directory / "cache.db").touch()
        elif kind == "runtime":
            (owner.runtime_dir / "unknown").touch()
        elif kind == "socket":
            path = owner.backend_path("control.sock")
            bind_socket(path.parent, path.name)
            owner.record_socket(path)
        else:
            lock = owner.state_dir / "ownership.lock"
            lock.rename(lock.with_name("retired.lock"))
            lock.touch(mode=0o600)
        with pytest.raises(ProfileOwnershipError):
            owner.assert_authority_bootstrap()


def test_authority_bootstrap_rejects_live_registered_children(tmp_path: Path) -> None:
    from moneybin.mcp.remote.processes import OwnedProcess

    with ProfileOwnership(tmp_path / "alpha") as owner:
        child = OwnedProcess.launch(
            owner, Path(sys.executable), ("-c", "import time;time.sleep(60)")
        )
        try:
            with pytest.raises(ProfileOwnershipError):
                owner.assert_authority_bootstrap()
        finally:
            child.stop(timeout=0.1)
        owner.assert_authority_bootstrap()


@pytest.mark.parametrize(
    "kind", ["closed", "reopened", "profile", "generation", "unlocked"]
)
def test_borrow_rejects_forged_or_mismatched_capability(
    tmp_path: Path, kind: str
) -> None:
    with ProfileOwnership(tmp_path / "alpha") as primary:
        descriptor = primary.duplicate_lock_fd()
        state, generation = primary.state_dir, primary.generation
        if kind == "closed":
            os.close(descriptor)
        elif kind in {"reopened", "unlocked"}:
            os.close(descriptor)
            if kind == "unlocked":
                primary.close()
                # Keep an otherwise valid runtime so rejection proves that a
                # fresh lock acquisition cannot manufacture inherited authority.
                primary.runtime_dir.mkdir(mode=0o700)
            descriptor = os.open(state / "ownership.lock", os.O_RDWR)
        elif kind == "profile":
            state = tmp_path / "beta"
            state.mkdir(mode=0o700)
        else:
            generation = "b" * 32
        with pytest.raises(ProfileOwnershipError):
            ProfileOwnership.borrow(state, generation=generation, lock_fd=descriptor)
        # Failed adoption consumes its descriptor as well.
        with pytest.raises(OSError):
            os.fstat(descriptor)


def test_subprocess_borrow_holds_lock_after_original_owner_exit(tmp_path: Path) -> None:
    state = tmp_path / "alpha"
    worker = """
import os,sys
from pathlib import Path
from moneybin.services.remote_access.supervisor import ProfileOwnership
state=Path(sys.argv[1])
owner=ProfileOwnership.borrow(state,generation=sys.argv[2],lock_fd=int(sys.argv[3]))
(state/'ready').touch()
sys.stdin.readline()
owner.close()
(state/'closed').touch()
"""
    script = """
import os,subprocess,sys,time
from pathlib import Path
from moneybin.services.remote_access.supervisor import ProfileOwnership
owner=ProfileOwnership(Path(sys.argv[1]))
fd=owner.duplicate_lock_fd()
child=subprocess.Popen([sys.executable,'-c',sys.argv[2],str(owner.state_dir),owner.generation,str(fd)],pass_fds=(fd,))
while not (owner.state_dir/'ready').exists():
    if child.poll() is not None:
        sys.exit(child.returncode)
    time.sleep(.01)
os._exit(0)
"""
    original = subprocess.Popen(  # noqa: S603  # fixed synthetic ownership handoff
        [sys.executable, "-c", script, str(state), worker],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert original.wait(timeout=5) == 0
        assert (state / "ready").exists()
        with pytest.raises(ProfileOwnershipError):
            ProfileOwnership(state)
        runtime = list(state.glob("runtime-*"))
        stdout, _ = original.communicate(input="close\n", timeout=5)
        assert stdout == ""
        assert (state / "closed").exists()
        assert len(runtime) == 1 and runtime[0].is_dir()
        with ProfileOwnership(state):
            pass
    finally:
        if original.poll() is None:
            original.kill()
        if original.stdin is not None:
            original.stdin.close()
        original.wait(timeout=5)
