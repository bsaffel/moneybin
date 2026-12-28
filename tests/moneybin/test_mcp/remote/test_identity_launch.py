"""Ordinary identity launch uses private files and synthetic socket evidence."""

import asyncio
import json
import os
import stat
from collections.abc import Iterator
from dataclasses import replace
from pathlib import Path
from unittest.mock import Mock

import pytest
from pydantic import SecretStr

from moneybin.mcp.remote.identity import NativeIdentityRecipe
from moneybin.mcp.remote.identity_launch import identity_plans
from moneybin.mcp.remote.ingress import TailscaleIngress
from moneybin.mcp.remote.processes import OwnedProcess
from moneybin.services.remote_access.models import ProfileBootstrap
from moneybin.services.remote_access.supervisor import (
    ProfileOwnership,
    ProfileOwnershipError,
)

_KEY = SecretStr("synthetic-identity-value")


@pytest.fixture
def owned(tmp_path: Path) -> Iterator[tuple[ProfileOwnership, NativeIdentityRecipe]]:
    with ProfileOwnership(tmp_path / "state") as owner:
        deployment = ProfileBootstrap(
            profile_id="synthetic",
            resource_url="https://node.tail123.ts.net/mcp",
            identity_issuer="https://node.tail123.ts.net:8443",
            state_dir=owner.state_dir,
        ).finalize(owner_subject="synthetic-owner")
        yield (
            owner,
            NativeIdentityRecipe(
                ingress=TailscaleIngress(
                    deployment=deployment,
                    generation=owner.generation,
                    cli_path=Path("/synthetic/tailscale"),
                    daemon_path=Path("/synthetic/tailscaled"),
                ),
                pocket_path=Path("/synthetic/pocket"),
                caddy_path=Path("/synthetic/caddy"),
                actor_port=12345,
                static_assets=("/_app/immutable/synthetic.js",),
            ),
        )


def test_ordinary_plans_keep_secrets_out_of_config_and_cleanup_after_guardian(
    owned: tuple[ProfileOwnership, NativeIdentityRecipe],
) -> None:
    owner, recipe = owned
    (owner.state_dir / "identity-data").mkdir(mode=0o700)
    with identity_plans(owner, recipe, _KEY) as (pocket, caddy):
        config = Path(caddy.arguments[-1])
        assert config.parent == owner.state_dir and owner.generation in config.name
        assert stat.S_IMODE(config.stat().st_mode) == 0o600
        assert json.loads(config.read_bytes()) == recipe.caddy_config()
        assert (str(pocket.executable), *pocket.arguments) == recipe.pocket_argv
        assert (str(caddy.executable), *caddy.arguments) == recipe.caddy_argv(config)
        assert pocket.cwd == caddy.cwd == owner.state_dir
        assert pocket.environment == recipe.pocket_environment(_KEY)
        assert "STATIC_API_KEY" not in pocket.environment
        assert caddy.environment == recipe.caddy_environment
        assert _KEY.get_secret_value() not in repr((pocket, caddy)) + config.read_text()
        owner.close()
    assert not config.exists()


@pytest.mark.parametrize(
    "invalid",
    [
        "generation",
        "state",
        "bootstrap",
        "missing",
        "public",
        "link",
        "pocket.sock",
        "identity.sock",
    ],
)
def test_refuses_unowned_or_unprepared_launch(
    owned: tuple[ProfileOwnership, NativeIdentityRecipe], invalid: str
) -> None:
    owner, recipe = owned
    data = owner.state_dir / "identity-data"
    if invalid == "link":
        data.symlink_to(owner.state_dir)
    elif invalid != "missing":
        data.mkdir(mode=0o700)
    ingress = recipe.ingress
    if invalid == "generation":
        ingress = replace(ingress, generation="b" * 32)
    elif invalid == "state":
        ingress = replace(
            ingress,
            deployment=ingress.deployment.model_copy(
                update={"state_dir": owner.state_dir / "other"}
            ),
        )
    elif invalid == "bootstrap":
        ingress = replace(
            ingress,
            deployment=ProfileBootstrap.model_validate(
                ingress.deployment.model_dump(exclude={"owner_subject"})
            ),
        )
    elif invalid == "public":
        data.chmod(0o755)
    elif invalid.endswith(".sock"):
        (owner.state_dir / invalid).touch()
    with (
        pytest.raises(ProfileOwnershipError),
        identity_plans(owner, replace(recipe, ingress=ingress), _KEY),
    ):
        pytest.fail("Unsafe launch was admitted")
    assert not list(owner.state_dir.glob("*.json"))


def test_config_is_exclusive_and_cleanup_never_unlinks_a_replacement(
    owned: tuple[ProfileOwnership, NativeIdentityRecipe],
) -> None:
    owner, recipe = owned
    (owner.state_dir / "identity-data").mkdir(mode=0o700)
    with identity_plans(owner, recipe, _KEY) as (_, caddy):
        config = Path(caddy.arguments[-1])
        with pytest.raises(FileExistsError), identity_plans(owner, recipe, _KEY):
            pytest.fail("Another plan reused a live config")
        config.rename(config.with_suffix(".original"))
        config.write_text("replacement")
    assert config.read_text() == "replacement"


@pytest.mark.parametrize("index,name", [(0, "pocket.sock"), (1, "identity.sock")])
async def test_probe_polls_then_registers_the_observed_socket(
    owned: tuple[ProfileOwnership, NativeIdentityRecipe],
    monkeypatch: pytest.MonkeyPatch,
    index: int,
    name: str,
) -> None:
    owner, recipe = owned
    (owner.state_dir / "identity-data").mkdir(mode=0o700)
    child = Mock(spec=OwnedProcess)
    register = Mock()
    monkeypatch.setattr(owner, "record_socket", register)
    with identity_plans(owner, recipe, _KEY) as plans:
        info = os.stat_result((
            stat.S_IFSOCK | 0o600,
            99,
            23,
            1,
            os.geteuid(),
            0,
            0,
            0,
            0,
            0,
        ))
        monkeypatch.setattr(Path, "lstat", Mock(side_effect=[FileNotFoundError, info]))
        await plans[index].healthy(child)
        assert child.check_running.call_count >= 2
        register.assert_called_once_with(
            owner.state_dir / name, expected_identity=(23, 99)
        )


async def test_probe_rejects_non_socket_and_cleans_config_on_failure(
    owned: tuple[ProfileOwnership, NativeIdentityRecipe],
) -> None:
    owner, recipe = owned
    (owner.state_dir / "identity-data").mkdir(mode=0o700)
    config: Path | None = None
    with (
        pytest.raises(ProfileOwnershipError, match="socket is not private"),
        identity_plans(owner, recipe, _KEY) as (pocket, caddy),
    ):
        config = Path(caddy.arguments[-1])
        (owner.state_dir / "pocket.sock").touch(mode=0o600)
        await pocket.healthy(Mock(spec=OwnedProcess))
    assert config is not None and not config.exists()


async def test_guardian_timeout_interrupts_pending_socket_probe(
    owned: tuple[ProfileOwnership, NativeIdentityRecipe],
) -> None:
    owner, recipe = owned
    (owner.state_dir / "identity-data").mkdir(mode=0o700)
    with identity_plans(owner, recipe, _KEY) as (pocket, _):
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0):
                await pocket.healthy(Mock(spec=OwnedProcess))
