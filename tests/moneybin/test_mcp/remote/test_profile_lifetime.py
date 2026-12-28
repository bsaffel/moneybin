"""Stable profile exclusion survives configured state and profile leaf changes."""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from moneybin.services.remote_access.supervisor import (
    ProfileOwnership,
    ProfileOwnershipError,
)

_ALPHA_LOCK_NAME = (
    ".remote-8ed3f6ad685b959ead7022518e1af76cd816f8e8ec7ccdda1ed4018e8f2223f8.lock"
)


def _profile(tmp_path: Path, name: str = "alpha") -> Path:
    parent = tmp_path / "profiles"
    parent.mkdir(mode=0o755, exist_ok=True)
    profile = parent / name
    profile.mkdir(mode=0o700)
    return profile


def test_changed_state_directory_cannot_bypass_running_profile(tmp_path: Path) -> None:
    profile = _profile(tmp_path)
    with ProfileOwnership(tmp_path / "old-state", profile_dir=profile):
        with pytest.raises(ProfileOwnershipError):
            ProfileOwnership(tmp_path / "new-state", profile_dir=profile)
        assert not (tmp_path / "new-state").exists()


def test_other_profile_retains_independent_lifetime(tmp_path: Path) -> None:
    alpha = _profile(tmp_path)
    beta = _profile(tmp_path, "beta")
    with ProfileOwnership(tmp_path / "a", profile_dir=alpha):
        with ProfileOwnership(tmp_path / "b", profile_dir=beta):
            pass


def test_profile_recreation_preserves_lifetime_lock_inode(tmp_path: Path) -> None:
    profile = _profile(tmp_path)
    with ProfileOwnership(tmp_path / "old-state", profile_dir=profile):
        lock = profile.parent / _ALPHA_LOCK_NAME
        inode = lock.stat().st_ino
        profile.rmdir()
        profile.mkdir(mode=0o700)
        with pytest.raises(ProfileOwnershipError):
            ProfileOwnership(tmp_path / "new-state", profile_dir=profile)
        assert lock.stat().st_ino == inode
    with ProfileOwnership(tmp_path / "new-state", profile_dir=profile):
        assert lock.stat().st_ino == inode


def test_failed_state_acquisition_releases_lifetime(tmp_path: Path) -> None:
    profile = _profile(tmp_path)
    with pytest.raises(ProfileOwnershipError):
        ProfileOwnership(tmp_path / "missing", create=False, profile_dir=profile)
    with ProfileOwnership(tmp_path / "new-state", profile_dir=profile):
        pass


@pytest.mark.parametrize("kind", ["symlink", "hardlink", "fifo", "directory", "public"])
def test_unsafe_lifetime_lock_is_rejected_without_mutation(
    tmp_path: Path, kind: str
) -> None:
    profile = _profile(tmp_path)
    lock = profile.parent / _ALPHA_LOCK_NAME
    keep = tmp_path / "keep"
    keep.write_text("keep")
    keep.chmod(0o600)
    if kind == "symlink":
        lock.symlink_to(keep)
    elif kind == "hardlink":
        os.link(keep, lock)
    elif kind == "fifo":
        os.mkfifo(lock)
    elif kind == "directory":
        lock.mkdir()
    else:
        lock.write_text("untouched")
        lock.chmod(0o644)
    before = lock.lstat()
    with pytest.raises(ProfileOwnershipError):
        ProfileOwnership(tmp_path / "state", profile_dir=profile)
    assert lock.lstat() == before
    assert keep.read_text() == "keep"
    assert not (tmp_path / "state").exists()


def test_profile_parent_alias_uses_same_fence(tmp_path: Path) -> None:
    profile = _profile(tmp_path)
    alias = tmp_path / "alias"
    alias.symlink_to(profile.parent, target_is_directory=True)
    with ProfileOwnership(tmp_path / "a", profile_dir=profile) as owner:
        assert owner.profile_dir == profile
        with pytest.raises(ProfileOwnershipError):
            ProfileOwnership(tmp_path / "b", profile_dir=alias / "alpha")


def test_profile_leaf_symlink_is_rejected(tmp_path: Path) -> None:
    profile = _profile(tmp_path)
    alias = profile.parent / "alias"
    alias.symlink_to(profile, target_is_directory=True)
    with pytest.raises(ProfileOwnershipError):
        ProfileOwnership(tmp_path / "state", profile_dir=alias)
    assert not (tmp_path / "state").exists()
    assert not any(
        path.name.startswith(".remote-") for path in profile.parent.iterdir()
    )


def test_unconfigured_profile_can_claim_lifetime_without_state(tmp_path: Path) -> None:
    from moneybin.services.remote_access.supervisor import ProfileLifetimeFence

    profile = _profile(tmp_path)
    with ProfileLifetimeFence(profile) as fence:
        fence.require_profile(profile)
        assert fence.profile_dir == profile
        with pytest.raises(ProfileOwnershipError):
            ProfileOwnership(tmp_path / "state", profile_dir=profile)
    assert not (tmp_path / "state").exists()
    with ProfileLifetimeFence(profile):
        pass


def test_duplicate_keeps_fence_until_last_close(tmp_path: Path) -> None:
    from moneybin.services.remote_access.supervisor import ProfileLifetimeFence

    profile = _profile(tmp_path)
    with ProfileLifetimeFence(profile) as fence:
        duplicate = fence.duplicate_fd()
    try:
        with pytest.raises(ProfileOwnershipError):
            ProfileLifetimeFence(profile)
    finally:
        os.close(duplicate)
    with ProfileLifetimeFence(profile):
        pass


def test_fence_detects_replaced_lock_before_duplication(tmp_path: Path) -> None:
    from moneybin.services.remote_access.supervisor import ProfileLifetimeFence

    profile = _profile(tmp_path)
    with ProfileLifetimeFence(profile) as fence:
        lock = profile.parent / _ALPHA_LOCK_NAME
        lock.rename(profile.parent / "retired")
        lock.touch(mode=0o600)
        with pytest.raises(ProfileOwnershipError):
            fence.duplicate_fd()


def test_fence_borrow_rejects_reopened_descriptor(tmp_path: Path) -> None:
    from moneybin.services.remote_access.supervisor import ProfileLifetimeFence

    profile = _profile(tmp_path)
    with ProfileLifetimeFence(profile):
        fd = os.open(profile.parent / _ALPHA_LOCK_NAME, os.O_RDWR)
        with pytest.raises(ProfileOwnershipError):
            ProfileLifetimeFence.borrow(profile, fd=fd)
    with ProfileLifetimeFence(profile):
        pass


def test_borrowed_owner_keeps_both_locks_after_original_closes(tmp_path: Path) -> None:
    profile = _profile(tmp_path)
    owner = ProfileOwnership(tmp_path / "state", profile_dir=profile)
    lifetime_fd = owner.duplicate_lifetime_fd()
    assert lifetime_fd is not None
    borrowed = ProfileOwnership.borrow(
        owner.state_dir,
        generation=owner.generation,
        lock_fd=owner.duplicate_lock_fd(),
        profile_dir=profile,
        lifetime_fd=lifetime_fd,
    )
    try:
        owner.close()
        with pytest.raises(ProfileOwnershipError):
            ProfileOwnership(tmp_path / "other-state", profile_dir=profile)
    finally:
        borrowed.close()
        owner.close()
    with ProfileOwnership(tmp_path / "other-state", profile_dir=profile):
        pass


def test_borrow_rejects_lifetime_descriptor_for_different_profile(
    tmp_path: Path,
) -> None:
    from moneybin.services.remote_access.supervisor import ProfileLifetimeFence

    profile = _profile(tmp_path)
    beta = _profile(tmp_path, "beta")
    with ProfileOwnership(tmp_path / "state", profile_dir=profile) as owner:
        with ProfileLifetimeFence(beta) as fence:
            with pytest.raises(ProfileOwnershipError):
                ProfileOwnership.borrow(
                    owner.state_dir,
                    generation=owner.generation,
                    lock_fd=owner.duplicate_lock_fd(),
                    profile_dir=profile,
                    lifetime_fd=fence.duplicate_fd(),
                )
        with pytest.raises(ProfileOwnershipError):
            ProfileOwnership(tmp_path / "other-state", profile_dir=profile)


def test_cancelled_state_initialization_releases_lifetime(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    profile = _profile(tmp_path)
    original = os.mkdir

    def cancel_runtime(
        path: str | bytes | Path, mode: int = 0o777, *, dir_fd: int | None = None
    ) -> None:
        if str(path).startswith("runtime-"):
            raise KeyboardInterrupt
        original(path, mode=mode, dir_fd=dir_fd)

    with monkeypatch.context() as patch:
        patch.setattr(os, "mkdir", cancel_runtime)
        with pytest.raises(KeyboardInterrupt):
            ProfileOwnership(tmp_path / "state", profile_dir=profile)
    with ProfileOwnership(tmp_path / "other-state", profile_dir=profile):
        pass


def test_absent_profile_leaf_keeps_fixed_fence_without_creating_leaf(
    tmp_path: Path,
) -> None:
    from moneybin.services.remote_access.supervisor import ProfileLifetimeFence

    profile = _profile(tmp_path)
    with ProfileLifetimeFence(profile):
        profile.rmdir()
        with pytest.raises(ProfileOwnershipError):
            ProfileLifetimeFence(profile)
    with ProfileLifetimeFence(profile) as fence:
        fence.require_profile(profile)
        assert not profile.exists()
    assert not profile.exists()


@pytest.mark.parametrize("invalid_state", [False, True])
def test_failed_borrow_closes_unclaimed_lifetime_reference(
    tmp_path: Path, invalid_state: bool
) -> None:
    profile = _profile(tmp_path)
    with ProfileOwnership(tmp_path / "state", profile_dir=profile) as owner:
        lifetime = owner.duplicate_lifetime_fd()
        lock = owner.duplicate_lock_fd()
        assert lifetime is not None
        if invalid_state:
            os.close(lock)
        with pytest.raises(ProfileOwnershipError):
            ProfileOwnership.borrow(
                owner.state_dir,
                generation=owner.generation,
                lock_fd=lock,
                lifetime_fd=lifetime,
            )
        with pytest.raises(OSError):
            os.fstat(lifetime)
    with ProfileOwnership(tmp_path / "other-state", profile_dir=profile):
        pass


@pytest.mark.parametrize("change", ["replaced-lock", "symlink-leaf"])
def test_failed_context_entry_releases_original_lifetime_lock(
    tmp_path: Path, change: str
) -> None:
    import fcntl

    from moneybin.services.remote_access.supervisor import ProfileLifetimeFence

    profile = _profile(tmp_path)
    fence = ProfileLifetimeFence(profile)
    lock = profile.parent / _ALPHA_LOCK_NAME
    probe = os.open(lock, os.O_RDWR)
    try:
        if change == "replaced-lock":
            lock.rename(profile.parent / "retired-lock")
            lock.touch(mode=0o600)
        else:
            retired = profile.parent / "retired-profile"
            profile.rename(retired)
            profile.symlink_to(retired, target_is_directory=True)
        with pytest.raises(ProfileOwnershipError):
            with fence:
                pytest.fail("Changed lifetime authority was admitted")
        fcntl.flock(probe, fcntl.LOCK_EX | fcntl.LOCK_NB)
    finally:
        fence.close()
        os.close(probe)


def test_long_profile_name_retains_exclusion_and_releases(tmp_path: Path) -> None:
    from moneybin.services.remote_access.supervisor import ProfileLifetimeFence

    profile = _profile(tmp_path, "a" * 250)
    with ProfileLifetimeFence(profile):
        with pytest.raises(ProfileOwnershipError):
            ProfileLifetimeFence(profile)
    with ProfileLifetimeFence(profile):
        pass


def test_distinct_long_profile_names_have_independent_lifetimes(tmp_path: Path) -> None:
    from moneybin.services.remote_access.supervisor import ProfileLifetimeFence

    first = _profile(tmp_path, "a" * 249 + "b")
    second = _profile(tmp_path, "a" * 249 + "c")
    with ProfileLifetimeFence(first):
        with ProfileLifetimeFence(second):
            pass
