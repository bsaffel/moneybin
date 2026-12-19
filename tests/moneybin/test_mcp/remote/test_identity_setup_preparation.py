"""Prepare setup intentions using only isolated profile and ownership state."""

import json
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
    ) -> SetupJournal:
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
