"""Prepare setup intentions using only isolated profile and ownership state."""

import json
import os
from pathlib import Path

import pytest

from moneybin.services.remote_access import identity_setup
from moneybin.services.remote_access.models import ProfileBootstrap
from moneybin.services.remote_access.setup_journal import (
    SetupJournal,
    SetupJournalError,
)
from moneybin.services.remote_access.supervisor import (
    ProfileOwnership,
    ProfileOwnershipError,
)

OWNER = "00000000-0000-4000-8000-000000000001"
CLIENT = "00000000-0000-4000-8000-000000000002"


@pytest.fixture(autouse=True)
def isolated_home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path / "home"))


def _registered(tmp_path: Path, profile: str = "synthetic") -> ProfileBootstrap:
    directory = tmp_path / "home" / "profiles" / profile
    directory.mkdir(parents=True, mode=0o700)
    (directory / "config.yaml").write_text("", encoding="utf-8")
    return ProfileBootstrap(
        profile_id=profile,
        resource_url="https://mcp-synthetic.example.test/mcp",
        identity_issuer="https://identity-synthetic.example.test",
        state_dir=tmp_path / f"state-{profile}",
    )


def _journal_path(bootstrap: ProfileBootstrap) -> Path:
    return bootstrap.state_dir / "identity-data" / "setup-journal.json"


@pytest.mark.parametrize("config_text", ["", "null\n", "{}\n"])
def test_create_and_resume_keep_exact_ids_and_release_ownership(
    tmp_path: Path, config_text: str
) -> None:
    bootstrap = _registered(tmp_path)
    (tmp_path / "home" / "profiles" / "synthetic" / "config.yaml").write_text(
        config_text
    )
    with identity_setup.create_identity_setup(
        bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
    ) as (owner, prepared):
        assert owner.profile_dir == tmp_path / "home" / "profiles" / "synthetic"
        assert prepared.journal.owner_id == OWNER
        assert prepared.journal.client_id == CLIENT
        assert prepared.journal.bootstrap == bootstrap
        with pytest.raises(ProfileOwnershipError):
            ProfileOwnership(bootstrap.state_dir, profile_dir=owner.profile_dir)
        before = _journal_path(bootstrap).read_bytes()

    with pytest.raises(ProfileOwnershipError):
        owner.duplicate_lock_fd()
    with identity_setup.resume_identity_setup(bootstrap=bootstrap) as (owner, prepared):
        assert prepared.journal.owner_id == OWNER
        assert prepared.journal.client_id == CLIENT
        assert _journal_path(bootstrap).read_bytes() == before


@pytest.mark.parametrize("resume", [False, True])
@pytest.mark.parametrize("method", ["construct", "copy"])
@pytest.mark.parametrize(
    "field,value",
    [
        ("profile_id", "../outside"),
        ("resource_url", "http://mcp-synthetic.example.test/mcp"),
        ("state_dir", Path("relative-state")),
    ],
)
def test_invalid_bootstrap_is_revalidated_before_any_writes(
    tmp_path: Path, resume: bool, method: str, field: str, value: object
) -> None:
    valid = _registered(tmp_path)
    fields = valid.model_dump()
    fields[field] = value
    bootstrap = (
        ProfileBootstrap.model_construct(**fields)
        if method == "construct"
        else valid.model_copy(update={field: value})
    )
    profiles = tmp_path / "home" / "profiles"
    before = set(profiles.iterdir())
    with pytest.raises(identity_setup.IdentitySetupError):
        with (
            identity_setup.resume_identity_setup(bootstrap=bootstrap)
            if resume
            else identity_setup.create_identity_setup(
                bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
            )
        ):
            pytest.fail("Invalid bootstrap was admitted")
    assert not valid.state_dir.exists()
    assert set(profiles.iterdir()) == before


@pytest.mark.parametrize("resume", [False, True])
@pytest.mark.parametrize(
    "problem",
    [
        "missing-profile",
        "symlink-profile",
        "unsafe-profile",
        "missing-config",
        "symlink-config",
        "unsafe-config",
        "malformed-config",
        "nonmapping-config",
    ],
)
def test_refuse_unregistered_or_unsafe_profile_before_state_writes(
    tmp_path: Path, resume: bool, problem: str
) -> None:
    bootstrap = _registered(tmp_path)
    profile = tmp_path / "home" / "profiles" / "synthetic"
    config = profile / "config.yaml"
    if problem == "missing-profile":
        config.unlink()
        profile.rmdir()
    elif problem == "symlink-profile":
        target = profile.with_name("redirected")
        profile.rename(target)
        profile.symlink_to(target, target_is_directory=True)
    elif problem == "unsafe-profile":
        profile.chmod(0o777)
    elif problem == "missing-config":
        config.unlink()
    elif problem == "symlink-config":
        target = profile / "other.yaml"
        config.rename(target)
        config.symlink_to(target)
    elif problem == "unsafe-config":
        config.chmod(0o666)
    else:
        config.write_text("[broken" if problem == "malformed-config" else "[]")
    with pytest.raises(identity_setup.IdentitySetupError):
        with (
            identity_setup.resume_identity_setup(bootstrap=bootstrap)
            if resume
            else identity_setup.create_identity_setup(
                bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
            )
        ):
            pytest.fail("Unsafe profile was admitted")
    assert not bootstrap.state_dir.exists()


def test_resume_missing_state_does_not_create_state(tmp_path: Path) -> None:
    bootstrap = _registered(tmp_path)
    with pytest.raises(ProfileOwnershipError):
        with identity_setup.resume_identity_setup(bootstrap=bootstrap):
            pytest.fail("Missing state was adopted")
    assert not bootstrap.state_dir.exists()


def test_resume_missing_journal_never_creates_one(tmp_path: Path) -> None:
    bootstrap = _registered(tmp_path)
    bootstrap.state_dir.mkdir(mode=0o700)
    with pytest.raises(SetupJournalError):
        with identity_setup.resume_identity_setup(bootstrap=bootstrap):
            pytest.fail("Missing journal was adopted")
    assert not (bootstrap.state_dir / "identity-data").exists()


@pytest.mark.parametrize("resume", [False, True])
@pytest.mark.parametrize("document", ["existing", "corrupt", "mismatched"])
def test_existing_journal_is_never_replaced(
    tmp_path: Path, resume: bool, document: str
) -> None:
    bootstrap = _registered(tmp_path)
    with identity_setup.create_identity_setup(
        bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
    ):
        pass
    path = _journal_path(bootstrap)
    if document == "corrupt":
        path.write_text("{broken")
    elif document == "mismatched":
        bootstrap = bootstrap.model_copy(
            update={"resource_url": "https://different-synthetic.example.test/mcp"}
        )
    before = path.read_bytes()
    if resume and document == "existing":
        with identity_setup.resume_identity_setup(bootstrap=bootstrap) as (_, setup):
            assert setup.journal.owner_id == OWNER
            assert setup.journal.client_id == CLIENT
    else:
        with pytest.raises(SetupJournalError):
            with (
                identity_setup.resume_identity_setup(bootstrap=bootstrap)
                if resume
                else identity_setup.create_identity_setup(
                    bootstrap=bootstrap, owner_id=CLIENT, client_id=OWNER
                )
            ):
                pytest.fail("Existing journal was replaced or adopted")
    assert path.read_bytes() == before


@pytest.mark.parametrize(
    "owner_id,client_id", [("invalid", CLIENT), (OWNER, "invalid")]
)
def test_create_rejects_invalid_ids_without_journal(
    tmp_path: Path, owner_id: str, client_id: str
) -> None:
    bootstrap = _registered(tmp_path)
    with pytest.raises(SetupJournalError):
        with identity_setup.create_identity_setup(
            bootstrap=bootstrap, owner_id=owner_id, client_id=client_id
        ):
            pytest.fail("Invalid identifiers were journaled")
    assert not _journal_path(bootstrap).exists()
    with ProfileOwnership(bootstrap.state_dir):
        pass


def test_same_profile_owner_blocks_new_state_before_it_is_created(
    tmp_path: Path,
) -> None:
    bootstrap = _registered(tmp_path)
    profile = tmp_path / "home" / "profiles" / "synthetic"
    with ProfileOwnership(tmp_path / "old-state", profile_dir=profile):
        with pytest.raises(ProfileOwnershipError):
            with identity_setup.create_identity_setup(
                bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
            ):
                pytest.fail("A second state directory bypassed profile ownership")
        assert not bootstrap.state_dir.exists()


def test_independent_profiles_can_prepare_together(tmp_path: Path) -> None:
    first = _registered(tmp_path)
    second = _registered(tmp_path, "other-synthetic")
    with identity_setup.create_identity_setup(
        bootstrap=first, owner_id=OWNER, client_id=CLIENT
    ) as (first_owner, _):
        with identity_setup.create_identity_setup(
            bootstrap=second, owner_id=CLIENT, client_id=OWNER
        ) as (second_owner, prepared):
            assert first_owner.profile_dir != second_owner.profile_dir
            assert prepared.journal.client_id == OWNER


def test_caller_exception_releases_owner_and_retains_journal(tmp_path: Path) -> None:
    bootstrap = _registered(tmp_path)
    with pytest.raises(LookupError, match="synthetic caller failure"):
        with identity_setup.create_identity_setup(
            bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
        ):
            raise LookupError("synthetic caller failure")
    with identity_setup.resume_identity_setup(bootstrap=bootstrap) as (_, setup):
        assert setup.journal.owner_id == OWNER


@pytest.mark.parametrize(
    "change", ["missing-marker", "replaced-marker", "replaced-profile"]
)
def test_recheck_registration_under_ownership_before_journal_writes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, change: str
) -> None:
    bootstrap = _registered(tmp_path)
    profile = tmp_path / "home" / "profiles" / "synthetic"

    class ChangedRegistration(ProfileOwnership):
        def __enter__(self) -> ProfileOwnership:
            owner = super().__enter__()
            if change == "replaced-profile":
                profile.rename(profile.with_name("previous"))
                profile.mkdir(mode=0o700)
                (profile / "config.yaml").write_text("")
            else:
                config = profile / "config.yaml"
                config.rename(profile / "previous.yaml")
                if change == "replaced-marker":
                    config.write_text("")
            return owner

    monkeypatch.setattr(identity_setup, "ProfileOwnership", ChangedRegistration)
    with pytest.raises(identity_setup.IdentitySetupError):
        with identity_setup.create_identity_setup(
            bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
        ):
            pytest.fail("Changed registration was admitted")
    assert not _journal_path(bootstrap).exists()


def test_preparation_does_not_start_provider_or_open_secret_store(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    bootstrap = _registered(tmp_path)

    def forbidden(*args: object, **kwargs: object) -> None:
        pytest.fail("Preparation touched a provider or credential backend")

    monkeypatch.setattr(identity_setup, "PocketProvisioner", forbidden)
    monkeypatch.setattr(identity_setup.SecretStore, "__init__", forbidden)
    for name in ("load_remote_oidc_credential", "save_remote_oidc_credential"):
        monkeypatch.setattr(identity_setup, name, forbidden)
    with identity_setup.create_identity_setup(
        bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
    ):
        pass
    with identity_setup.resume_identity_setup(bootstrap=bootstrap):
        pass


@pytest.mark.parametrize(
    "readback_owner,readback_client", [(CLIENT, CLIENT), (OWNER, OWNER)]
)
def test_create_rejects_readback_ids_differing_from_created_intentions(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    readback_owner: str,
    readback_client: str,
) -> None:
    bootstrap = _registered(tmp_path)
    real_open = SetupJournal.open

    def changed_readback(
        cls: type[SetupJournal],
        *,
        bootstrap: ProfileBootstrap,
        ownership: ProfileOwnership,
        existing_authority: bool = False,
    ) -> SetupJournal:
        assert not existing_authority
        original = real_open(bootstrap=bootstrap, ownership=ownership)
        return cls(
            original.bootstrap, owner_id=readback_owner, client_id=readback_client
        )

    def forbidden(*args: object, **kwargs: object) -> None:
        pytest.fail("Preparation touched a provider or credential backend")

    monkeypatch.setattr(SetupJournal, "open", classmethod(changed_readback))
    monkeypatch.setattr(identity_setup, "PocketProvisioner", forbidden)
    monkeypatch.setattr(identity_setup.SecretStore, "__init__", forbidden)
    with pytest.raises(identity_setup.IdentitySetupError):
        with identity_setup.create_identity_setup(
            bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
        ):
            pytest.fail("Different readback intentions were silently adopted")
    document = json.loads(_journal_path(bootstrap).read_bytes())
    assert document["owner_id"] == OWNER
    assert document["client_id"] == CLIENT
    with ProfileOwnership(bootstrap.state_dir):
        pass


def test_lifetime_capability_accepts_new_and_resumed_setup(tmp_path: Path) -> None:
    bootstrap = _registered(tmp_path)
    with identity_setup.create_identity_setup(
        bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
    ) as (owner, prepared):
        assert prepared.require_owned_lifetime(owner) is None
    with identity_setup.resume_identity_setup(bootstrap=bootstrap) as (owner, prepared):
        assert prepared.require_owned_lifetime(owner) is None


def test_lifetime_capability_rejects_another_owner_of_same_generation(
    tmp_path: Path,
) -> None:
    bootstrap = _registered(tmp_path)
    with identity_setup.create_identity_setup(
        bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
    ) as (owner, prepared):
        lifetime_fd = owner.duplicate_lifetime_fd()
        assert lifetime_fd is not None
        with ProfileOwnership.borrow(
            bootstrap.state_dir,
            generation=owner.generation,
            lock_fd=owner.duplicate_lock_fd(),
            lifetime_fd=lifetime_fd,
            profile_dir=owner.profile_dir,
        ) as borrowed:
            with pytest.raises(identity_setup.IdentitySetupError):
                prepared.require_owned_lifetime(borrowed)


def test_lifetime_capability_rejects_new_owner_of_same_state(tmp_path: Path) -> None:
    bootstrap = _registered(tmp_path)
    with identity_setup.create_identity_setup(
        bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
    ) as (_, prepared):
        pass
    with identity_setup.resume_identity_setup(bootstrap=bootstrap) as (owner, _):
        with pytest.raises(identity_setup.IdentitySetupError):
            prepared.require_owned_lifetime(owner)


def test_lifetime_capability_rejects_preparation_retaining_borrowed_owner(
    tmp_path: Path,
) -> None:
    bootstrap = _registered(tmp_path)
    with identity_setup.create_identity_setup(
        bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
    ) as (owner, _):
        lifetime_fd = owner.duplicate_lifetime_fd()
        assert lifetime_fd is not None
        with ProfileOwnership.borrow(
            bootstrap.state_dir,
            generation=owner.generation,
            lock_fd=owner.duplicate_lock_fd(),
            lifetime_fd=lifetime_fd,
            profile_dir=owner.profile_dir,
        ) as borrowed:
            prepared = identity_setup.PreparedIdentitySetup.open(
                bootstrap=bootstrap, ownership=borrowed
            )
            with pytest.raises(identity_setup.IdentitySetupError):
                prepared.require_owned_lifetime(borrowed)


@pytest.mark.parametrize("property_name", ["generation", "state_dir"])
def test_lifetime_capability_rejects_changed_retained_owner_binding(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, property_name: str
) -> None:
    bootstrap = _registered(tmp_path)
    with identity_setup.create_identity_setup(
        bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
    ) as (owner, prepared):
        replacement = "0" * 32 if property_name == "generation" else tmp_path / "other"
        with monkeypatch.context() as patch:
            patch.setattr(
                ProfileOwnership, property_name, property(lambda _: replacement)
            )
            with pytest.raises(identity_setup.IdentitySetupError):
                prepared.require_owned_lifetime(owner)


def test_lifetime_capability_rejects_owner_without_profile_lifetime(
    tmp_path: Path,
) -> None:
    bootstrap = _registered(tmp_path)
    with ProfileOwnership(bootstrap.state_dir) as owner:
        SetupJournal.create(
            bootstrap=bootstrap, ownership=owner, owner_id=OWNER, client_id=CLIENT
        )
        prepared = identity_setup.PreparedIdentitySetup.open(
            bootstrap=bootstrap, ownership=owner
        )
        with pytest.raises(identity_setup.IdentitySetupError):
            prepared.require_owned_lifetime(owner)


def test_lifetime_capability_rejects_another_canonical_profile(tmp_path: Path) -> None:
    bootstrap = _registered(tmp_path)
    _registered(tmp_path, "other-synthetic")
    with ProfileOwnership(
        bootstrap.state_dir,
        profile_dir=tmp_path / "home" / "profiles" / "other-synthetic",
    ) as owner:
        SetupJournal.create(
            bootstrap=bootstrap, ownership=owner, owner_id=OWNER, client_id=CLIENT
        )
        prepared = identity_setup.PreparedIdentitySetup.open(
            bootstrap=bootstrap, ownership=owner
        )
        with pytest.raises(identity_setup.IdentitySetupError):
            prepared.require_owned_lifetime(owner)


def test_lifetime_capability_rejects_home_drift(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    bootstrap = _registered(tmp_path)
    _registered(tmp_path / "alternative")
    with identity_setup.create_identity_setup(
        bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
    ) as (owner, prepared):
        monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path / "alternative" / "home"))
        with pytest.raises(identity_setup.IdentitySetupError):
            prepared.require_owned_lifetime(owner)


def test_lifetime_capability_accepts_parent_alias_to_same_home(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    bootstrap = _registered(tmp_path)
    alias = tmp_path / "home-alias"
    alias.symlink_to(tmp_path / "home", target_is_directory=True)
    with identity_setup.create_identity_setup(
        bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
    ) as (owner, prepared):
        monkeypatch.setenv("MONEYBIN_HOME", str(alias))
        assert prepared.require_owned_lifetime(owner) is None


def test_lifetime_capability_rejects_redirected_profile(tmp_path: Path) -> None:
    bootstrap = _registered(tmp_path)
    profile = tmp_path / "home" / "profiles" / "synthetic"
    with identity_setup.create_identity_setup(
        bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
    ) as (owner, prepared):
        previous = profile.with_name("previous")
        profile.rename(previous)
        profile.symlink_to(previous, target_is_directory=True)
        with pytest.raises(identity_setup.IdentitySetupError):
            prepared.require_owned_lifetime(owner)
        profile.unlink()
        previous.rename(profile)


def test_lifetime_capability_revalidates_bootstrap_from_low_level_open(
    tmp_path: Path,
) -> None:
    valid = _registered(tmp_path)
    bootstrap = valid.model_copy(
        update={"resource_url": "http://mcp-synthetic.example.test/mcp"}
    )
    with ProfileOwnership(
        bootstrap.state_dir, profile_dir=tmp_path / "home" / "profiles" / "synthetic"
    ) as owner:
        SetupJournal.create(
            bootstrap=bootstrap, ownership=owner, owner_id=OWNER, client_id=CLIENT
        )
        prepared = identity_setup.PreparedIdentitySetup.open(
            bootstrap=bootstrap, ownership=owner
        )
        with pytest.raises(identity_setup.IdentitySetupError):
            prepared.require_owned_lifetime(owner)


def test_lifetime_capability_rejects_closed_ownership(tmp_path: Path) -> None:
    bootstrap = _registered(tmp_path)
    with identity_setup.create_identity_setup(
        bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
    ) as (owner, prepared):
        pass
    with pytest.raises(identity_setup.IdentitySetupError):
        prepared.require_owned_lifetime(owner)


@pytest.mark.parametrize("unavailable", ["state", "lifetime", "missing-lifetime"])
def test_lifetime_capability_requires_live_state_and_lifetime_descriptors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, unavailable: str
) -> None:
    bootstrap = _registered(tmp_path)
    with identity_setup.create_identity_setup(
        bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
    ) as (owner, prepared):

        def failed_descriptor() -> int | None:
            if unavailable == "missing-lifetime":
                return None
            raise ProfileOwnershipError("Synthetic descriptor is closed")

        method = (
            "duplicate_lock_fd" if unavailable == "state" else "duplicate_lifetime_fd"
        )
        monkeypatch.setattr(owner, method, failed_descriptor)
        with pytest.raises(identity_setup.IdentitySetupError):
            prepared.require_owned_lifetime(owner)


def test_lifetime_capability_closes_both_healthcheck_descriptors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    bootstrap = _registered(tmp_path)
    with identity_setup.create_identity_setup(
        bootstrap=bootstrap, owner_id=OWNER, client_id=CLIENT
    ) as (owner, prepared):
        descriptors: dict[str, int] = {}
        real_lock = owner.duplicate_lock_fd
        real_lifetime = owner.duplicate_lifetime_fd

        def tracked_lock() -> int:
            descriptor = real_lock()
            descriptors["state"] = descriptor
            return descriptor

        def tracked_lifetime() -> int | None:
            descriptor = real_lifetime()
            assert descriptor is not None
            descriptors["lifetime"] = descriptor
            return descriptor

        monkeypatch.setattr(owner, "duplicate_lock_fd", tracked_lock)
        monkeypatch.setattr(owner, "duplicate_lifetime_fd", tracked_lifetime)
        assert prepared.require_owned_lifetime(owner) is None
        assert set(descriptors) == {"state", "lifetime"}
        for descriptor in descriptors.values():
            with pytest.raises(OSError):
                os.fstat(descriptor)
